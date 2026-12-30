//! The writer's WAL file, written with one call per frame instead of two.
//!
//! SQLite writes a frame of the WAL as a page and then the 24 bytes of its header, which lie before the page in the file.
//! [`file_layer`] names a VFS that is SQLite's own but for the WAL: there the page is held back until its header comes, and
//! both go out in one write.
//!
//! What it relies on:
//! - **Held for one call only.** A page is held if it is the append after the frame written last ([`GkFrameJoin`]). SQLite
//!   follows such a page with its header at once, so nothing is held when a write to the WAL returns to the pager. A page
//!   written over an earlier frame of its transaction has no header after it: held, it could go out once another process
//!   had the lock, over that process's frame. It is written as it comes.
//! - **A torn write is found.** SQLite writes the page first so that a process that dies in between leaves no new header
//!   before an old page. In one write it can. The header holds a checksum of the page and of every frame before it, and
//!   recovery stops at the first frame that does not match, as it does after a power loss, where the order of the two
//!   writes never held (`tests/writer/wal_frames.rs` cuts a commit at every byte).
//! - **An error is told in time.** The write that carries the header answers for both, before the commit is published.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use rusqlite::ffi::{
    SQLITE_ERROR, SQLITE_IOERR, SQLITE_OK, SQLITE_OPEN_WAL, sqlite3_file, sqlite3_filename,
    sqlite3_int64, sqlite3_io_methods, sqlite3_vfs, sqlite3_vfs_find, sqlite3_vfs_register,
};
use std::cell::UnsafeCell;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::ptr;
use std::sync::OnceLock;

// ============================================================================
// Frame Definition
// ============================================================================

/// The header of a frame, before its page.
const FRAME_HEADER: usize = 24;
/// The header of the file, before its first frame.
const FILE_HEADER: usize = 32;

/// Joins the two writes of a frame. It knows the file only by the calls it sees.
#[derive(Default)]
pub(crate) struct GkFrameJoin {
    /// Room for a header, and the page held.
    frame: Vec<u8>,
    /// Offset and length of the page the call before wrote.
    page: Option<(i64, i64)>,
    /// Where the page held belongs.
    pub(crate) held: Option<i64>,
    /// Where the frame appended last ends, if that is known: the next one starts there.
    end: Option<i64>,
}

impl GkFrameJoin {
    fn is_page(len: usize) -> bool {
        len.is_power_of_two() && (512..=65536).contains(&len)
    }

    /// Takes a write. `out` writes to the file and answers with SQLite's code.
    pub(crate) fn write(
        &mut self,
        data: &[u8],
        at: i64,
        mut out: impl FnMut(&[u8], i64) -> c_int,
    ) -> c_int {
        let before = self.page.take();
        if let Some(page_at) = self.held {
            let whole = data.len() == FRAME_HEADER
                && page_at.checked_sub(at) == Some(FRAME_HEADER as i64)
                && self.frame.len() > FRAME_HEADER;
            if whole {
                self.held = None;
                self.end = None;
                let (header, page) = self.frame.split_at_mut(FRAME_HEADER);
                header.copy_from_slice(data);
                let end = page_at.saturating_add(page.len() as i64);
                let code = out(&self.frame, at);
                if code == SQLITE_OK {
                    self.end = Some(end);
                }
                return code;
            }
            // BRANCH: not the header: not how SQLite writes, but right all the same
            let code = self.settle(&mut out);
            if code != SQLITE_OK {
                return code;
            }
        }
        let page_len = Self::is_page(data.len()).then_some(data.len() as i64);
        // BRANCH: the page of the frame after the last: its header is the next call
        if page_len.is_some()
            && self.end.and_then(|end| at.checked_sub(end)) == Some(FRAME_HEADER as i64)
            && self.hold(data)
        {
            self.held = Some(at);
            return SQLITE_OK;
        }
        let code = out(data, at);
        // BRANCH: what is in the file now is not known
        if code != SQLITE_OK {
            self.end = None;
            return code;
        }
        if let Some(len) = page_len {
            self.page = Some((at, len));
        } else {
            self.end = match before {
                // BRANCH: the header of the page just written: a frame, and the next one follows it
                Some((page_at, len))
                    if data.len() == FRAME_HEADER
                        && page_at.checked_sub(at) == Some(FRAME_HEADER as i64) =>
                {
                    page_at.checked_add(len)
                }
                // BRANCH: the file starts again
                _ if data.len() == FILE_HEADER && at == 0 => Some(FILE_HEADER as i64),
                _ => None,
            };
        }
        SQLITE_OK
    }

    /// Before any other call: writes what is held, which is nothing as SQLite works today.
    pub(crate) fn settle(&mut self, mut out: impl FnMut(&[u8], i64) -> c_int) -> c_int {
        self.page = None;
        let Some(at) = self.held.take() else {
            return SQLITE_OK;
        };
        self.end = None;
        self.frame
            .get(FRAME_HEADER..)
            .map_or(SQLITE_IOERR, |page| out(page, at))
    }

    /// Copies the page, since SQLite's own is only lent for the call. `false`: no memory for it.
    fn hold(&mut self, page: &[u8]) -> bool {
        self.frame.clear();
        if self
            .frame
            .try_reserve_exact(FRAME_HEADER + page.len())
            .is_err()
        {
            return false;
        }
        self.frame.extend_from_slice(&[0; FRAME_HEADER]);
        self.frame.extend_from_slice(page);
        true
    }
}

// ============================================================================
// File Definition
// ============================================================================

/// The WAL file as SQLite holds it. The file of the VFS below lies behind it in the same memory, `FILE_SIZE` bytes in.
#[repr(C)]
pub(crate) struct GkWalFile {
    /// First, as in every `sqlite3_file`.
    methods: *const sqlite3_io_methods,
    base: *mut sqlite3_file,
    pub(crate) join: GkFrameJoin,
}

/// Rounded up to what SQLite aligns a file to.
pub(crate) const FILE_SIZE: usize = size_of::<GkWalFile>().next_multiple_of(8);
const _: () = assert!(align_of::<GkWalFile>() <= 8);

/// Version 1: the later methods are for the database file only.
static METHODS: sqlite3_io_methods = sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(close),
    xRead: Some(read),
    xWrite: Some(write),
    xTruncate: Some(truncate),
    xSync: Some(sync),
    xFileSize: Some(file_size),
    xLock: Some(lock),
    xUnlock: Some(unlock),
    xCheckReservedLock: Some(check_reserved_lock),
    xFileControl: Some(file_control),
    xSectorSize: Some(sector_size),
    xDeviceCharacteristics: Some(device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

/// Calls a method of the file below, or gives `$none` if it has no such method.
///
/// SAFETY, for each use: `$base` is a file its VFS opened, so its methods are set and stay for as long as it is open.
macro_rules! below {
    ($base:expr, $method:ident ( $($arg:expr),* ), $none:expr) => {{
        let base: *mut sqlite3_file = $base;
        match (*(*base).pMethods).$method {
            Some(method) => method(base $(, $arg)*),
            None => $none,
        }
    }};
}

/// Writes to the file below.
///
/// # Safety
/// `base` is an open file.
unsafe fn write_below(base: *mut sqlite3_file, data: &[u8], at: i64) -> c_int {
    let Ok(len) = c_int::try_from(data.len()) else {
        return SQLITE_IOERR;
    };
    // SAFETY: as the caller states; `data` is `len` readable bytes.
    unsafe { below!(base, xWrite(data.as_ptr().cast(), len, at), SQLITE_IOERR) }
}

/// The file below, with nothing held any more, or the code of the write that failed.
///
/// # Safety
/// `file` was opened by [`open`] as a WAL and is not closed. SQLite makes one call on a file at a time.
unsafe fn settled(file: *mut sqlite3_file) -> Result<*mut sqlite3_file, c_int> {
    // SAFETY: `open` put a `GkWalFile` there, and no other call uses it now.
    let wal = unsafe { &mut *file.cast::<GkWalFile>() };
    let base = wal.base;
    // SAFETY: the file below is open for as long as this one.
    let out = |data: &[u8], at| unsafe { write_below(base, data, at) };
    match wal.join.settle(out) {
        SQLITE_OK => Ok(base),
        code => Err(code),
    }
}

/// The file below.
///
/// # Safety
/// As [`settled`].
unsafe fn base_of(file: *mut sqlite3_file) -> *mut sqlite3_file {
    // SAFETY: as the caller states.
    unsafe { (*file.cast::<GkWalFile>()).base }
}

// SQLite calls each of these on a file `open` gave it, one call at a time, and gives pointers that are good for the call:
// the contract of `sqlite3_io_methods`, which every SAFETY comment below means by "SQLite's contract". None can panic.

unsafe extern "C" fn close(file: *mut sqlite3_file) -> c_int {
    // SAFETY: SQLite's contract. The memory is SQLite's: what `open` wrote there is moved out, and not used again.
    let wal = unsafe { ptr::read(file.cast::<GkWalFile>()) };
    // A page still held is dropped: the lock may be another's by now, and without its header it is no frame.
    drop(wal.join);
    // SAFETY: the file below is open until this call.
    unsafe { below!(wal.base, xClose(), SQLITE_OK) }
}

unsafe extern "C" fn write(
    file: *mut sqlite3_file,
    data: *const c_void,
    len: c_int,
    at: sqlite3_int64,
) -> c_int {
    let Ok(len) = usize::try_from(len) else {
        return SQLITE_IOERR;
    };
    // SAFETY: SQLite's contract: `data` is `len` readable bytes, and no other call uses the file now.
    let (wal, data) = unsafe {
        (
            &mut *file.cast::<GkWalFile>(),
            std::slice::from_raw_parts(data.cast::<u8>(), len),
        )
    };
    let base = wal.base;
    // SAFETY: the file below is open for as long as this one.
    wal.join
        .write(data, at, |data, at| unsafe { write_below(base, data, at) })
}

unsafe extern "C" fn read(
    file: *mut sqlite3_file,
    data: *mut c_void,
    len: c_int,
    at: sqlite3_int64,
) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe {
        match settled(file) {
            Ok(base) => below!(base, xRead(data, len, at), SQLITE_IOERR),
            Err(code) => code,
        }
    }
}

unsafe extern "C" fn truncate(file: *mut sqlite3_file, size: sqlite3_int64) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe {
        match settled(file) {
            Ok(base) => below!(base, xTruncate(size), SQLITE_IOERR),
            Err(code) => code,
        }
    }
}

unsafe extern "C" fn sync(file: *mut sqlite3_file, flags: c_int) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe {
        match settled(file) {
            Ok(base) => below!(base, xSync(flags), SQLITE_IOERR),
            Err(code) => code,
        }
    }
}

unsafe extern "C" fn file_size(file: *mut sqlite3_file, size: *mut sqlite3_int64) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe {
        match settled(file) {
            Ok(base) => below!(base, xFileSize(size), SQLITE_IOERR),
            Err(code) => code,
        }
    }
}

unsafe extern "C" fn file_control(
    file: *mut sqlite3_file,
    op: c_int,
    argument: *mut c_void,
) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe {
        match settled(file) {
            Ok(base) => below!(
                base,
                xFileControl(op, argument),
                rusqlite::ffi::SQLITE_NOTFOUND
            ),
            Err(code) => code,
        }
    }
}

unsafe extern "C" fn lock(file: *mut sqlite3_file, level: c_int) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { below!(base_of(file), xLock(level), SQLITE_IOERR) }
}

unsafe extern "C" fn unlock(file: *mut sqlite3_file, level: c_int) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { below!(base_of(file), xUnlock(level), SQLITE_IOERR) }
}

unsafe extern "C" fn check_reserved_lock(file: *mut sqlite3_file, held: *mut c_int) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { below!(base_of(file), xCheckReservedLock(held), SQLITE_IOERR) }
}

unsafe extern "C" fn sector_size(file: *mut sqlite3_file) -> c_int {
    // SAFETY: SQLite's contract. 0: SQLite takes its default.
    unsafe { below!(base_of(file), xSectorSize(), 0) }
}

unsafe extern "C" fn device_characteristics(file: *mut sqlite3_file) -> c_int {
    // SAFETY: SQLite's contract. 0: nothing is promised.
    unsafe { below!(base_of(file), xDeviceCharacteristics(), 0) }
}

// ============================================================================
// VFS Definition
// ============================================================================

/// The VFS, in a static for SQLite to keep a pointer to. `pAppData` is the VFS below.
struct GkFileLayer(UnsafeCell<sqlite3_vfs>);

// SAFETY: only SQLite writes to it once it is in the static (`pNext`), under its own lock. The rest is read only.
unsafe impl Sync for GkFileLayer {}
// SAFETY: its pointers are to statics of SQLite, good on every thread.
unsafe impl Send for GkFileLayer {}

/// The name of the VFS that joins the writes, over SQLite's default one. `None`: there is no default, or it is another than
/// when this was first asked, and is left alone.
pub(crate) fn file_layer() -> Option<&'static CStr> {
    // Waited for only when two threads open their first databases at once.
    static LAYER: OnceLock<GkFileLayer> = OnceLock::new();
    // SAFETY: a null name asks for the default.
    let base = unsafe { sqlite3_vfs_find(ptr::null()) };
    if base.is_null() {
        return None;
    }
    // SAFETY: a VFS SQLite has registered stays in place.
    let layer = LAYER
        .get_or_init(|| GkFileLayer(UnsafeCell::new(unsafe { over(base) })))
        .0
        .get();
    // SAFETY: `layer` is in a static, with every field set. Registering the same one again does nothing.
    let ready =
        unsafe { (*layer).pAppData == base.cast() && sqlite3_vfs_register(layer, 0) == SQLITE_OK };
    ready.then_some(constants::WAL_FRAMES_VFS)
}

/// The VFS over `base`.
///
/// # Safety
/// `base` is a VFS that stays in place.
pub(crate) unsafe fn over(base: *mut sqlite3_vfs) -> sqlite3_vfs {
    // SAFETY: as the caller states. No reference is kept: SQLite writes to `pNext`.
    let (version, file_size, path_max, load_extensions) = unsafe {
        (
            (*base).iVersion,
            (*base).szOsFile,
            (*base).mxPathname,
            (*base).xDlOpen.is_some(),
        )
    };
    sqlite3_vfs {
        // Version 3 adds system calls to replace, for SQLite's own tests.
        iVersion: version.min(2),
        szOsFile: file_size.saturating_add(FILE_SIZE as c_int),
        mxPathname: path_max,
        pNext: ptr::null_mut(),
        zName: constants::WAL_FRAMES_VFS.as_ptr(),
        pAppData: base.cast(),
        xOpen: Some(open),
        xDelete: Some(delete),
        xAccess: Some(access),
        xFullPathname: Some(full_pathname),
        // BRANCH: SQLite asks whether these are there
        xDlOpen: load_extensions.then_some(dl_open),
        xDlError: load_extensions.then_some(dl_error),
        xDlSym: load_extensions.then_some(dl_sym),
        xDlClose: load_extensions.then_some(dl_close),
        xRandomness: Some(randomness),
        xSleep: Some(sleep),
        xCurrentTime: Some(current_time),
        xGetLastError: Some(get_last_error),
        xCurrentTimeInt64: Some(current_time_int64),
        xSetSystemCall: None,
        xGetSystemCall: None,
        xNextSystemCall: None,
    }
}

/// Calls a method of the VFS below, or gives `$none` if it has no such method.
///
/// SAFETY, for each use: `$vfs` is the one [`over`] made, so `pAppData` is a VFS that stays in place.
macro_rules! base_vfs {
    ($vfs:expr, $method:ident ( $($arg:expr),* ), $none:expr) => {{
        let base: *mut sqlite3_vfs = (*$vfs).pAppData.cast();
        match (*base).$method {
            Some(method) => method(base $(, $arg)*),
            None => $none,
        }
    }};
}

// SQLite calls each of these on the VFS it was given, with pointers that are good for the call: the contract of
// `sqlite3_vfs`, which every SAFETY comment below means by "SQLite's contract". None can panic.

unsafe extern "C" fn open(
    vfs: *mut sqlite3_vfs,
    name: sqlite3_filename,
    file: *mut sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    // BRANCH: any other file is the VFS's below, with no layer between
    if flags & SQLITE_OPEN_WAL == 0 {
        // SAFETY: SQLite's contract; the memory at `file` is larger than the VFS below asks for.
        return unsafe { base_vfs!(vfs, xOpen(name, file, flags, out_flags), SQLITE_ERROR) };
    }
    // SAFETY: SQLite's contract: at `file` are `szOsFile` bytes, `FILE_SIZE` more than the VFS below asks for, aligned to 8.
    unsafe {
        let base = file.cast::<u8>().add(FILE_SIZE).cast::<sqlite3_file>();
        (*base).pMethods = ptr::null();
        let code = base_vfs!(vfs, xOpen(name, base, flags, out_flags), SQLITE_ERROR);
        // BRANCH: it did not open: SQLite closes a file only if its methods are set
        if (*base).pMethods.is_null() {
            (*file).pMethods = ptr::null();
        } else {
            ptr::write(
                file.cast::<GkWalFile>(),
                GkWalFile {
                    methods: &raw const METHODS,
                    base,
                    join: GkFrameJoin::default(),
                },
            );
        }
        code
    }
}

unsafe extern "C" fn delete(vfs: *mut sqlite3_vfs, name: *const c_char, sync: c_int) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xDelete(name, sync), SQLITE_ERROR) }
}

unsafe extern "C" fn access(
    vfs: *mut sqlite3_vfs,
    name: *const c_char,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xAccess(name, flags, out), SQLITE_ERROR) }
}

unsafe extern "C" fn full_pathname(
    vfs: *mut sqlite3_vfs,
    name: *const c_char,
    len: c_int,
    out: *mut c_char,
) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xFullPathname(name, len, out), SQLITE_ERROR) }
}

unsafe extern "C" fn dl_open(vfs: *mut sqlite3_vfs, name: *const c_char) -> *mut c_void {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xDlOpen(name), ptr::null_mut()) }
}

unsafe extern "C" fn dl_error(vfs: *mut sqlite3_vfs, len: c_int, out: *mut c_char) {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xDlError(len, out), ()) }
}

/// What a library's symbol is, by SQLite's declaration.
type GkSymbol = Option<unsafe extern "C" fn(*mut sqlite3_vfs, *mut c_void, *const c_char)>;

unsafe extern "C" fn dl_sym(
    vfs: *mut sqlite3_vfs,
    library: *mut c_void,
    symbol: *const c_char,
) -> GkSymbol {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xDlSym(library, symbol), None) }
}

unsafe extern "C" fn dl_close(vfs: *mut sqlite3_vfs, library: *mut c_void) {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xDlClose(library), ()) }
}

unsafe extern "C" fn randomness(vfs: *mut sqlite3_vfs, len: c_int, out: *mut c_char) -> c_int {
    // SAFETY: SQLite's contract. 0: no byte of it is random.
    unsafe { base_vfs!(vfs, xRandomness(len, out), 0) }
}

unsafe extern "C" fn sleep(vfs: *mut sqlite3_vfs, microseconds: c_int) -> c_int {
    // SAFETY: SQLite's contract. 0: it did not sleep.
    unsafe { base_vfs!(vfs, xSleep(microseconds), 0) }
}

unsafe extern "C" fn current_time(vfs: *mut sqlite3_vfs, out: *mut f64) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xCurrentTime(out), SQLITE_ERROR) }
}

unsafe extern "C" fn get_last_error(vfs: *mut sqlite3_vfs, len: c_int, out: *mut c_char) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xGetLastError(len, out), 0) }
}

/// Only asked of a VFS of version 2, which the one below is then too.
unsafe extern "C" fn current_time_int64(vfs: *mut sqlite3_vfs, out: *mut sqlite3_int64) -> c_int {
    // SAFETY: SQLite's contract.
    unsafe { base_vfs!(vfs, xCurrentTimeInt64(out), SQLITE_ERROR) }
}
