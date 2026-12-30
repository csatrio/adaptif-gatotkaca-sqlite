//! `src/writing/wal_file.rs`: what is joined, what is not, and the calls SQLite makes. The tests without SQLite run under
//! miri too: `just miri-wal-file`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::writing::wal_file::{FILE_SIZE, GkFrameJoin, over};
#[cfg(not(miri))]
use crate::writing::wal_file::{GkWalFile, file_layer};
use rusqlite::ffi::{
    SQLITE_CANTOPEN, SQLITE_FULL, SQLITE_IOERR, SQLITE_OK, SQLITE_OPEN_MAIN_DB, SQLITE_OPEN_WAL,
    sqlite3_file, sqlite3_filename, sqlite3_int64, sqlite3_io_methods, sqlite3_vfs,
};
use std::ffi::{c_int, c_void};
use std::ptr;

// ============================================================================
// Joining
// ============================================================================

const PAGE: i64 = 512;
const FRAME: i64 = 24 + PAGE;

/// Where frame `n` starts, from 1.
fn frame(n: i64) -> i64 {
    32 + (n - 1) * FRAME
}

/// A file, and the writes that reached it.
#[derive(Default)]
struct GkFile {
    join: GkFrameJoin,
    bytes: Vec<u8>,
    writes: Vec<(i64, usize)>,
    /// What each write is answered with.
    code: c_int,
}

impl GkFile {
    fn put(bytes: &mut Vec<u8>, data: &[u8], at: i64) {
        let at = usize::try_from(at).unwrap();
        bytes.resize(bytes.len().max(at + data.len()), 0);
        bytes[at..at + data.len()].copy_from_slice(data);
    }

    fn write(&mut self, len: i64, fill: u8, at: i64) -> c_int {
        let Self {
            join,
            bytes,
            writes,
            code,
        } = self;
        let data = vec![fill; usize::try_from(len).unwrap()];
        join.write(&data, at, |data, at| {
            writes.push((at, data.len()));
            Self::put(bytes, data, at);
            *code
        })
    }

    /// As SQLite appends a frame.
    fn append(&mut self, n: i64, fill: u8) {
        assert_eq!(self.write(PAGE, fill, frame(n) + 24), SQLITE_OK);
        assert_eq!(self.write(24, fill ^ 0xff, frame(n)), SQLITE_OK);
        assert!(!self.join.held.is_some());
    }

    fn settle(&mut self) -> c_int {
        let Self {
            join,
            bytes,
            writes,
            code,
        } = self;
        join.settle(|data, at| {
            writes.push((at, data.len()));
            Self::put(bytes, data, at);
            *code
        })
    }

    fn take_writes(&mut self) -> Vec<(i64, usize)> {
        std::mem::take(&mut self.writes)
    }

    /// One that has written the file's header and a frame.
    fn started() -> Self {
        let mut file = Self::default();
        assert_eq!(file.write(32, 1, 0), SQLITE_OK);
        file.append(1, 2);
        file.take_writes();
        file
    }
}

const WHOLE: usize = FRAME as usize;
const ALONE: usize = PAGE as usize;

#[test]
fn an_appended_frame_is_one_write_from_the_first_on() {
    let mut file = GkFile::default();
    assert_eq!(file.write(32, 1, 0), SQLITE_OK);
    file.append(1, 2);
    file.append(2, 3);
    assert_eq!(
        file.take_writes(),
        [(0, 32), (frame(1), WHOLE), (frame(2), WHOLE)]
    );
    assert_eq!(file.bytes[frame(2) as usize], 3 ^ 0xff);
    assert_eq!(file.bytes[frame(2) as usize + 24], 3);
}

/// A connection that opens a WAL others wrote, or whose place moved (another process wrote, or a rollback), does not know
/// where the last frame ends: its first is written as SQLite does.
#[test]
fn a_frame_that_does_not_follow_the_last_is_two_writes_and_the_next_is_one() {
    for first in [1, 3, 9] {
        let mut file = GkFile::started();
        file.append(first, 5);
        file.append(first + 1, 6);
        assert_eq!(
            file.take_writes(),
            [
                (frame(first) + 24, ALONE),
                (frame(first), 24),
                (frame(first + 1), WHOLE)
            ]
        );
    }
}

/// The page SQLite writes over an earlier frame of a transaction has no header behind it.
#[test]
fn a_page_written_over_an_earlier_frame_is_never_held() {
    let mut file = GkFile::started();
    file.append(2, 3);
    file.append(3, 3);
    file.take_writes();
    for n in 1..=3 {
        assert_eq!(file.write(PAGE, 9, frame(n) + 24), SQLITE_OK);
        assert!(!file.join.held.is_some());
        assert_eq!(file.take_writes(), [(frame(n) + 24, ALONE)]);
    }
    // At the commit it reads each frame and writes its header again. That appends nothing.
    for n in 1..=3 {
        assert_eq!(file.settle(), SQLITE_OK);
        assert_eq!(file.write(24, 7, frame(n)), SQLITE_OK);
        assert_eq!(file.take_writes(), [(frame(n), 24)]);
        assert_eq!(file.write(PAGE, 9, frame(n + 1) + 24), SQLITE_OK);
        assert!(!file.join.held.is_some());
        file.take_writes();
    }
}

/// The frame that pads a sector is written header first, and its page perhaps in two parts.
#[test]
fn a_header_before_its_page_is_written_as_it_comes() {
    let mut file = GkFile::started();
    assert_eq!(file.write(24, 4, frame(2)), SQLITE_OK);
    assert_eq!(file.write(PAGE, 4, frame(2) + 24), SQLITE_OK);
    assert!(!file.join.held.is_some());
    assert_eq!(file.take_writes(), [(frame(2), 24), (frame(2) + 24, ALONE)]);
}

#[test]
fn a_failed_write_is_told_by_the_call_that_carries_the_header() {
    let mut file = GkFile::started();
    file.code = SQLITE_FULL;
    assert_eq!(file.write(PAGE, 5, frame(2) + 24), SQLITE_OK);
    assert_eq!(file.write(24, 5, frame(2)), SQLITE_FULL);
    assert!(!file.join.held.is_some());
    // Nothing is taken for known after it.
    file.code = SQLITE_OK;
    file.take_writes();
    file.append(2, 6);
    assert_eq!(file.take_writes().len(), 2);
}

/// Not as SQLite writes today: whatever follows a page that is held, the page goes out first, or its failure is told.
#[test]
fn what_is_held_goes_out_before_anything_else() {
    let mut file = GkFile::started();
    assert_eq!(file.write(PAGE, 5, frame(2) + 24), SQLITE_OK);
    assert!(file.join.held.is_some());
    assert_eq!(file.write(PAGE, 6, frame(3) + 24), SQLITE_OK);
    assert_eq!(
        file.take_writes(),
        [(frame(2) + 24, ALONE), (frame(3) + 24, ALONE)]
    );

    let mut file = GkFile::started();
    assert_eq!(file.write(PAGE, 5, frame(2) + 24), SQLITE_OK);
    assert_eq!(file.settle(), SQLITE_OK);
    assert_eq!(file.take_writes(), [(frame(2) + 24, ALONE)]);
    assert_eq!(file.settle(), SQLITE_OK);
    assert_eq!(file.take_writes(), []);

    let mut file = GkFile::started();
    assert_eq!(file.write(PAGE, 5, frame(2) + 24), SQLITE_OK);
    file.code = SQLITE_IOERR;
    assert_eq!(file.settle(), SQLITE_IOERR);
    assert!(!file.join.held.is_some());
}

/// Any sequence of writes leaves the bytes it would leave without the layer.
#[test]
fn the_file_is_the_same_whatever_is_written() {
    let rounds: u64 = if cfg!(miri) { 4 } else { 400 };
    for seed in 1..=rounds {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            i64::try_from(state % below).unwrap()
        };
        let (mut file, mut plain) = (GkFile::default(), Vec::new());
        for step in 0..60_u8 {
            let n = 1 + next(5);
            let (len, at) = match next(6) {
                0 => (32, 0),
                1 | 2 => (PAGE, frame(n) + 24),
                3 | 4 => (24, frame(n)),
                _ => {
                    assert_eq!(file.settle(), SQLITE_OK);
                    assert_eq!(file.bytes, plain, "seed {seed}");
                    continue;
                }
            };
            assert_eq!(file.write(len, step, at), SQLITE_OK);
            GkFile::put(&mut plain, &vec![step; usize::try_from(len).unwrap()], at);
        }
        assert_eq!(file.settle(), SQLITE_OK);
        assert_eq!(file.bytes, plain, "seed {seed}");
    }
}

// ============================================================================
// The Calls Of SQLite, On A VFS Of The Test's
// ============================================================================

/// A file of the VFS below: its bytes are the test's.
#[repr(C)]
struct GkFakeFile {
    methods: *const sqlite3_io_methods,
    disk: *mut GkDisk,
}

#[derive(Default)]
struct GkDisk {
    bytes: Vec<u8>,
    calls: Vec<&'static str>,
    refuses: bool,
}

unsafe fn disk<'a>(file: *mut sqlite3_file, call: &'static str) -> &'a mut GkDisk {
    // SAFETY: `fake_open` put a `GkFakeFile` there, and the test looks at its disk only between calls.
    let disk = unsafe { &mut *(*file.cast::<GkFakeFile>()).disk };
    disk.calls.push(call);
    disk
}

unsafe extern "C" fn fake_close(file: *mut sqlite3_file) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "close") };
    SQLITE_OK
}
unsafe extern "C" fn fake_read(
    file: *mut sqlite3_file,
    out: *mut c_void,
    len: c_int,
    at: sqlite3_int64,
) -> c_int {
    let (len, at) = (usize::try_from(len).unwrap(), usize::try_from(at).unwrap());
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    let from = &unsafe { disk(file, "read") }.bytes[at..at + len];
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { ptr::copy_nonoverlapping(from.as_ptr(), out.cast(), len) };
    SQLITE_OK
}
unsafe extern "C" fn fake_write(
    file: *mut sqlite3_file,
    data: *const c_void,
    len: c_int,
    at: sqlite3_int64,
) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    let data = unsafe { std::slice::from_raw_parts(data.cast(), usize::try_from(len).unwrap()) };
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    GkFile::put(&mut unsafe { disk(file, "write") }.bytes, data, at);
    SQLITE_OK
}
unsafe extern "C" fn fake_truncate(file: *mut sqlite3_file, size: sqlite3_int64) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "truncate") }
        .bytes
        .truncate(usize::try_from(size).unwrap());
    SQLITE_OK
}
unsafe extern "C" fn fake_sync(file: *mut sqlite3_file, _: c_int) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "sync") };
    SQLITE_OK
}
unsafe extern "C" fn fake_size(file: *mut sqlite3_file, out: *mut sqlite3_int64) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    let len = unsafe { disk(file, "size") }.bytes.len();
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { *out = i64::try_from(len).unwrap() };
    SQLITE_OK
}
unsafe extern "C" fn fake_level(file: *mut sqlite3_file, _: c_int) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "lock") };
    SQLITE_OK
}
unsafe extern "C" fn fake_reserved(file: *mut sqlite3_file, out: *mut c_int) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "reserved") };
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { *out = 1 };
    SQLITE_OK
}
unsafe extern "C" fn fake_control(file: *mut sqlite3_file, _: c_int, _: *mut c_void) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "control") };
    SQLITE_OK
}
unsafe extern "C" fn fake_number(file: *mut sqlite3_file) -> c_int {
    // SAFETY: the layer calls with an open file and pointers that are good for the call.
    unsafe { disk(file, "number") };
    4096
}

static FAKE: sqlite3_io_methods = sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(fake_close),
    xRead: Some(fake_read),
    xWrite: Some(fake_write),
    xTruncate: Some(fake_truncate),
    xSync: Some(fake_sync),
    xFileSize: Some(fake_size),
    xLock: Some(fake_level),
    xUnlock: Some(fake_level),
    xCheckReservedLock: Some(fake_reserved),
    xFileControl: Some(fake_control),
    xSectorSize: Some(fake_number),
    xDeviceCharacteristics: Some(fake_number),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

unsafe extern "C" fn fake_open(
    vfs: *mut sqlite3_vfs,
    _: sqlite3_filename,
    file: *mut sqlite3_file,
    _: c_int,
    _: *mut c_int,
) -> c_int {
    // SAFETY: the layer passes the VFS it lies over, whose data is the test's disk.
    let disk = unsafe { (*vfs).pAppData }.cast::<GkDisk>();
    // SAFETY: the disk outlives every file.
    if unsafe { (*disk).refuses } {
        return SQLITE_CANTOPEN;
    }
    let opened = GkFakeFile {
        methods: &raw const FAKE,
        disk,
    };
    // SAFETY: at `file` is room for one: `szOsFile` says so.
    unsafe { ptr::write(file.cast(), opened) };
    SQLITE_OK
}
unsafe extern "C" fn fake_sleep(_: *mut sqlite3_vfs, microseconds: c_int) -> c_int {
    microseconds
}

/// Opens a file of `flags` through the layer over a VFS of the test's, and gives it to `use_it` with the disk.
fn with_file(
    flags: c_int,
    refuses: bool,
    use_it: impl FnOnce(c_int, *mut sqlite3_file, *mut GkDisk),
) {
    let mut held = GkDisk {
        refuses,
        ..GkDisk::default()
    };
    let disk = &raw mut held;
    // SAFETY: null pointers, zeros and `None` are what an empty `sqlite3_vfs` is made of.
    let mut below: sqlite3_vfs = unsafe { std::mem::zeroed() };
    below.iVersion = 3;
    below.szOsFile = c_int::try_from(size_of::<GkFakeFile>()).unwrap();
    below.pAppData = disk.cast();
    below.xOpen = Some(fake_open);
    below.xSleep = Some(fake_sleep);
    // SAFETY: `below` outlives every use of the layer.
    let mut layer = unsafe { over(&raw mut below) };
    let layer = &raw mut layer;
    // SAFETY: `layer` is the VFS just made.
    let size = usize::try_from(unsafe { (*layer).szOsFile }).unwrap();
    assert_eq!(size, FILE_SIZE + size_of::<GkFakeFile>());
    let mut memory = vec![0_u64; size.div_ceil(8)];
    let file = memory.as_mut_ptr().cast::<sqlite3_file>();
    // SAFETY: as SQLite calls it.
    let code = unsafe {
        (*layer).xOpen.unwrap()(layer, ptr::null(), file, flags, ptr::null_mut::<c_int>())
    };
    use_it(code, file, disk);
    // What is there of the rest goes to the VFS below; what it lacks is answered, or is not offered.
    // SAFETY: as SQLite calls it.
    unsafe {
        assert_eq!((*layer).xSleep.unwrap()(layer, 7), 7);
        assert_ne!(
            (*layer).xCurrentTime.unwrap()(layer, ptr::null_mut()),
            SQLITE_OK
        );
        assert!((*layer).xDlOpen.is_none());
        assert_eq!((*layer).iVersion, 2);
    }
}

#[test]
fn every_call_on_a_wal_reaches_the_file_below() {
    with_file(SQLITE_OPEN_WAL, false, |code, file, disk| {
        assert_eq!(code, SQLITE_OK);
        // SAFETY: as SQLite calls them: on an open file, with pointers that are good for the call.
        unsafe {
            let methods = &*(*file).pMethods;
            let write = |data: &[u8], at| {
                let len = c_int::try_from(data.len()).unwrap();
                methods.xWrite.unwrap()(file, data.as_ptr().cast(), len, at)
            };
            assert_eq!(write(&[1; 32], 0), SQLITE_OK);
            assert_eq!(write(&[2; 512], frame(1) + 24), SQLITE_OK);
            assert_eq!((*disk).calls, ["write"], "the page waits for its header");
            assert_eq!(write(&[3; 24], frame(1)), SQLITE_OK);
            assert_eq!((*disk).calls, ["write", "write"]);
            let mut back = [0_u8; 536];
            let len = c_int::try_from(back.len()).unwrap();
            assert_eq!(
                methods.xRead.unwrap()(file, back.as_mut_ptr().cast(), len, frame(1)),
                SQLITE_OK
            );
            assert!(back[..24].iter().all(|b| *b == 3) && back[24..].iter().all(|b| *b == 2));
            let mut size = 0;
            assert_eq!(methods.xFileSize.unwrap()(file, &raw mut size), SQLITE_OK);
            assert_eq!(size, frame(2));
            let mut reserved = 0;
            assert_eq!(
                methods.xCheckReservedLock.unwrap()(file, &raw mut reserved),
                SQLITE_OK
            );
            assert_eq!(reserved, 1);
            assert_eq!(methods.xLock.unwrap()(file, 1), SQLITE_OK);
            assert_eq!(methods.xUnlock.unwrap()(file, 0), SQLITE_OK);
            assert_eq!(methods.xSectorSize.unwrap()(file), 4096);
            assert_eq!(methods.xDeviceCharacteristics.unwrap()(file), 4096);
            assert_eq!(
                methods.xFileControl.unwrap()(file, 1, ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(methods.xSync.unwrap()(file, 0), SQLITE_OK);
            assert_eq!(methods.xTruncate.unwrap()(file, 32), SQLITE_OK);
            assert_eq!((*disk).bytes.len(), 32);
            // A page held as the file closes is dropped with its memory.
            assert_eq!(write(&[1; 32], 0), SQLITE_OK);
            assert_eq!(write(&[2; 512], frame(1) + 24), SQLITE_OK);
            assert_eq!(methods.xClose.unwrap()(file), SQLITE_OK);
            assert_eq!((*disk).calls.last(), Some(&"close"));
            assert_eq!((*disk).bytes.len(), 32);
        }
    });
}

#[test]
fn a_file_that_does_not_open_has_no_methods_and_any_other_file_has_those_below() {
    with_file(SQLITE_OPEN_WAL, true, |code, file, _| {
        assert_eq!(code, SQLITE_CANTOPEN);
        // SAFETY: the memory is there until `use_it` returns.
        assert!(unsafe { (*file).pMethods }.is_null());
    });
    with_file(SQLITE_OPEN_MAIN_DB, false, |code, file, _| {
        assert_eq!(code, SQLITE_OK);
        // SAFETY: the memory is there until `use_it` returns.
        assert!(ptr::eq(unsafe { (*file).pMethods }, &raw const FAKE));
    });
}

// ============================================================================
// SQLite Itself
// ============================================================================

/// The database's WAL file, as SQLite holds it.
#[cfg(not(miri))]
fn wal_of(conn: &rusqlite::Connection) -> *mut GkWalFile {
    let mut file: *mut sqlite3_file = ptr::null_mut();
    // SAFETY: the connection is open, and this call answers with a pointer to a file.
    let code = unsafe {
        rusqlite::ffi::sqlite3_file_control(
            conn.handle(),
            c"main".as_ptr(),
            rusqlite::ffi::SQLITE_FCNTL_JOURNAL_POINTER,
            (&raw mut file).cast(),
        )
    };
    assert_eq!(code, SQLITE_OK);
    assert!(!file.is_null());
    file.cast()
}

#[cfg(not(miri))]
fn open(path: &std::path::Path) -> rusqlite::Connection {
    let layer = file_layer().expect("SQLite has a default VFS");
    let conn =
        rusqlite::Connection::open_with_flags_and_vfs(path, rusqlite::OpenFlags::default(), layer)
            .unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
         CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB);",
    )
    .unwrap();
    conn
}

/// What the layer takes for granted of SQLite, asked of the SQLite the crate is built with: no statement returns with a page
/// held, not even one whose transaction no longer fits the cache, where pages go to the WAL early and are written again over
/// their frames.
#[cfg(not(miri))]
#[test]
fn sqlite_never_leaves_a_page_held() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spill.db");
    for synchronous in ["NORMAL", "FULL"] {
        let _ = std::fs::remove_file(&path);
        let conn = open(&path);
        conn.execute_batch(&format!(
            "PRAGMA synchronous = {synchronous}; PRAGMA cache_size = 5; PRAGMA wal_autocheckpoint = 50;"
        ))
        .unwrap();
        // SAFETY: the file is open as long as the connection, and no call of SQLite's runs while it is looked at.
        let holds = |wal: *mut GkWalFile| unsafe { (*wal).join.held.is_some() };
        let wal = wal_of(&conn);
        for round in 0..12_i64 {
            conn.execute_batch("BEGIN").unwrap();
            for i in 0..60_i64 {
                conn.execute(
                    "INSERT OR REPLACE INTO t VALUES (?1, randomblob(1500))",
                    [i % 40],
                )
                .unwrap();
                assert!(!holds(wal), "{synchronous}, round {round}, row {i}");
                conn.execute(
                    "UPDATE t SET v = randomblob(1500) WHERE id % 13 = ?1",
                    [i % 13],
                )
                .unwrap();
                assert!(!holds(wal), "{synchronous}, round {round}, row {i}");
                // New pages push those just changed out of the cache, over their frames, and nothing is read after them.
                conn.execute(
                    "INSERT OR REPLACE INTO t VALUES (?1, randomblob(30000))",
                    [100 + i],
                )
                .unwrap();
                assert!(!holds(wal), "{synchronous}, round {round}, row {i}");
            }
            let end = if round % 3 == 0 { "ROLLBACK" } else { "COMMIT" };
            conn.execute_batch(end).unwrap();
            assert!(!holds(wal), "{synchronous}, after {end}");
        }
        drop(conn);
        // As plain SQLite reads it.
        let conn = rusqlite::Connection::open(&path).unwrap();
        let (rows, check): (i64, String) = conn
            .query_row(
                "SELECT count(*), (SELECT integrity_check FROM pragma_integrity_check) FROM t",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((rows, check.as_str()), (100, "ok"));
    }
}

/// SQLite's order of writes is the one that is joined: with another, the layer would be right and useless.
#[cfg(all(target_os = "linux", not(miri)))]
#[test]
fn a_commit_of_one_page_is_one_write() {
    /// The writes this thread has made.
    fn writes() -> u64 {
        std::fs::read_to_string("/proc/thread-self/io")
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("syscw: "))
            .unwrap()
            .parse()
            .unwrap()
    }
    let dir = tempfile::tempdir().unwrap();
    let conn = open(&dir.path().join("count.db"));
    let mut insert = conn.prepare("INSERT INTO t VALUES (NULL, 'x')").unwrap();
    insert.execute([]).unwrap();
    let before = writes();
    for _ in 0..50 {
        insert.execute([]).unwrap();
    }
    let made = writes() - before;
    // BRANCH: the system's SQLite, of any version: an older one writes the header first, and nothing is joined
    if cfg!(feature = "bundled") {
        assert_eq!(made, 50);
    } else {
        assert!(made == 50 || made == 100, "{made}");
    }
}
