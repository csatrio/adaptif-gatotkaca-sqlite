// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::helpers::{contain::contain, refcount::intrusive_refcount};
use crate::{GkArc, GkCount};
use std::{
    borrow::Cow,
    cell::UnsafeCell,
    error::Error,
    fmt,
    io::{self, ErrorKind},
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
};

// ============================================================================
// Messages Definition
// ============================================================================

// Every fixed text that says why, constant, never built; what the error is, `error_codes.rs` says. One with a value in it is
// put together where it is shown, from a prefix kept here where there is one.
pub(crate) const POOLED_READ_IN_TRANSACTION: &str = "this thread holds a transaction, which a pooled read cannot see; use query_records_async, \
     which reads inside it";
pub(crate) const POOLED_READ_NOT_IN_A_GKARC: &str =
    "this database was taken out of its GkArc; a pooled read needs it in one";
pub(crate) const ASYNC_READ_IN_TRANSACTION: &str =
    "this thread holds a transaction; use query_records_async, which reads inside it";
pub(crate) const ASYNC_QUERY_NOT_READ_ONLY: &str =
    "async query needs a read-only statement; use execute_async or query_records_async";
pub(crate) const TRANSACTION_NOT_IN_A_GKARC: &str =
    "this database was taken out of its GkArc; an async transaction needs it in one";
pub(crate) const BUSY_TIMEOUT_TOO_LONG: &str = "busy_timeout must be at most i32::MAX milliseconds";
pub(crate) const IDLE_TIMEOUT_OUT_OF_RANGE: &str =
    "idle_transaction_timeout must be more than 0 and at most i32::MAX milliseconds";
pub(crate) const WRITER_QUEUE_EMPTY: &str = "writer_queue_size must be at least 1";
pub(crate) const WRITER_STACK_TOO_SMALL: &str =
    "the writer thread's stack must be at least 128 KiB";
pub(crate) const MAX_AUTO_CACHE_OUT_OF_RANGE: &str =
    "max_auto_cache_kib must be from 1 to i32::MAX";
pub(crate) const WRITER_LOCKING_EXCLUSIVE: &str =
    "writer locking_mode EXCLUSIVE locks out the readers";
pub(crate) const WRITER_QUERY_ONLY: &str = "writer query_only refuses every write";
pub(crate) const READER_LOCKING_EXCLUSIVE: &str =
    "reader locking_mode EXCLUSIVE locks out the writer";
pub(crate) const SETTING_CHANGED_TRANSACTION: &str =
    "a connection setting must neither end nor leave open a transaction";
pub(crate) const INVALID_PRAGMA_PREFIX: &str = "Invalid pragma \"";
#[cfg(any(feature = "backup", feature = "serialize"))]
pub(crate) const TEMP_SCHEMA_NOT_COPIED: &str =
    "the temp schema is each connection's own and cannot be copied";
#[cfg(any(feature = "backup", feature = "blob"))]
pub(crate) const SCHEMA_NOT_ON_READER: &str = "this schema is not one a reader has (a database attached on the writer is the writer's \
     alone); use writer_connection, or attach it for every connection with apply_to_connections";
#[cfg(feature = "backup")]
pub(crate) const BACKUP_ONTO_ITSELF: &str = "the backup's destination is the database itself";
pub(crate) const PARAMETER_IS_A_POINTER: &str =
    "this parameter is a pointer, not a plain SQL value";
pub(crate) const WRITE_IN_ROW_CALLBACK: &str = "a row callback cannot use the writer on a database without WAL: the writer would wait for \
     the callback's own read to end";
pub(crate) const PATH_IS_PRIVATE: &str =
    "the path gives every connection a database of its own; use \":memory:\"";
/// What a read is told when a read of the same thread and database is under way: its row callback called back.
pub(crate) const READ_IN_CALLBACK: &str = "a read callback must not read from the database again";
pub(crate) const MEMORY_CHANGE_IN_CALLBACK: &str =
    "a read callback must not change its own reader's memory";
pub(crate) const REAL_NOT_FINITE: &str = "a real that is not finite has no SQL literal";
pub(crate) const THREAD_NAME_HAS_NUL: &str = "a thread name cannot contain a NUL byte";
pub(crate) const TRANSACTION_DROPPED: &str = "a transaction was dropped unexpectedly";
pub(crate) const SAVEPOINT_DROPPED: &str = "a savepoint was dropped unexpectedly";
pub(crate) const NO_SUCH_SAVEPOINT_PREFIX: &str = "no such savepoint: ";
pub(crate) const CHECKPOINT_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before a checkpoint";
pub(crate) const HOOK_LEFT_TRANSACTION_OPEN: &str =
    "the on_connection_open hook must not leave a transaction open";
pub(crate) const SETTING_LEFT_TRANSACTION_OPEN: &str =
    "a connection setting left a transaction open; it was rolled back";
pub(crate) const SETTING_ENDED_TRANSACTION: &str =
    "a connection setting ended the open transaction";
pub(crate) const CLOSURE_LEFT_TRANSACTION_OPEN: &str =
    "the closure left a transaction open; it was rolled back";
pub(crate) const FOREIGN_KEY_FAILED: &str = "FOREIGN KEY constraint failed";
pub(crate) const SLOTLESS_TRANSACTION: &str = "the transaction this left open was rolled back: its thread is exiting, or has never used \
     this database, and could not be followed";
pub(crate) const SESSION_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before beginning a session";
pub(crate) const CONTROL_UNKNOWN: &str = "Unknown control command";
pub(crate) const SESSION_INVALID: &str = "Invalid or expired session ID";
pub(crate) const SESSION_ABANDONED: &str = "the session was abandoned before it started";
pub(crate) const COMMIT_WITHOUT_TRANSACTION: &str = "cannot commit - no transaction is active";
pub(crate) const ROLLBACK_WITHOUT_TRANSACTION: &str = "cannot rollback - no transaction is active";

impl fmt::Display for GkPointerParameter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(PARAMETER_IS_A_POINTER)
    }
}

impl Error for GkPointerParameter {}

impl fmt::Display for GkThreadNameHasNul {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(THREAD_NAME_HAS_NUL)
    }
}

impl Error for GkThreadNameHasNul {}

// ============================================================================
// Error Definition
// ============================================================================

// An error of this crate is a `std::io::Error`. Inside is rusqlite's own error, for one of SQLite's or of rusqlite's, or a
// `GkFault`: a code and its cause. The kind is the one the table has for the code.

impl fmt::Display for GkFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.code.is_background() {
            f.write_str("An earlier failure, which no call had returned: ")?;
        }
        f.write_str(self.code.message())?;
        let cause: &dyn fmt::Display = match &self.cause {
            GkErrorCause::None => return Ok(()),
            GkErrorCause::Text(text) => text,
            GkErrorCause::Message(text) => text,
            GkErrorCause::Io(e) => e,
        };
        f.write_str(constants::COLON_SPACE)?;
        cause.fmt(f)
    }
}

impl Error for GkFault {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.cause {
            GkErrorCause::None | GkErrorCause::Text(_) | GkErrorCause::Message(_) => None,
            GkErrorCause::Io(e) => Some(e),
        }
    }
}

impl GkSqliteErrorCode {
    /// The error of this code alone. It allocates, as every error with a message does in std: not for a value that is made
    /// before it is known to be needed (`ok_or`, `unwrap_or`).
    #[cold]
    pub(crate) fn error(self) -> GkSqliteError {
        self.because(GkErrorCause::None)
    }

    /// The error of this code, for the reason `cause`.
    #[cold]
    pub(crate) fn because(self, cause: GkErrorCause) -> GkSqliteError {
        let kind = match (self.row().kind, &cause) {
            // BRANCH: the code has no kind of its own: as the cause
            (ErrorKind::Other, GkErrorCause::Io(e)) => e.kind(),
            (kind, _) => kind,
        };
        GkSqliteError(io::Error::new(kind, GkFault { cause, code: self }))
    }
}

impl GkErrorInfo for io::Error {
    fn error_code(&self) -> GkSqliteErrorCode {
        match (self.sqlite_error(), fault_of(self)) {
            (Some(error), _) => GkSqliteErrorCode::of(error),
            (None, Some(fault)) => fault.code,
            (None, None) => GkSqliteErrorCode::IO,
        }
    }

    fn sqlite_error(&self) -> Option<&rusqlite::Error> {
        self.get_ref()?.downcast_ref()
    }

    fn is_background(&self) -> bool {
        fault_of(self).is_some_and(|fault| fault.code.is_background())
    }
}

fn fault_of(error: &io::Error) -> Option<&GkFault> {
    error.get_ref()?.downcast_ref()
}

impl<T> GkOptionalExtension<T> for io::Result<T> {
    fn optional(self) -> io::Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(e) if e.error_code() == GkSqliteErrorCode::NO_ROWS => Ok(None),
            Err(e) => Err(e),
        }
    }
}

// ============================================================================
// Error On Its Way Definition
// ============================================================================

impl GkSqliteError {
    /// An argument or a configuration the crate refuses.
    pub(crate) fn invalid(why: &'static str) -> Self {
        GkSqliteErrorCode::INVALID_INPUT.because(GkErrorCause::Text(why))
    }

    /// Whether this is [`invalid`](Self::invalid) for the reason `why`.
    pub(crate) fn is_invalid(&self, why: &str) -> bool {
        matches!(fault_of(&self.0), Some(GkFault { cause: GkErrorCause::Text(text), .. }) if *text == why)
    }

    /// Whether this is SQLite's answer about a savepoint it does not have.
    pub(crate) fn is_no_savepoint(&self) -> bool {
        matches!(self.sqlite_error(), Some(rusqlite::Error::SqliteFailure(_, Some(message)))
            if message.starts_with(NO_SUCH_SAVEPOINT_PREFIX))
    }
}

impl GkErrorInfo for GkSqliteError {
    fn error_code(&self) -> GkSqliteErrorCode {
        self.0.error_code()
    }

    fn sqlite_error(&self) -> Option<&rusqlite::Error> {
        self.0.sqlite_error()
    }

    fn is_background(&self) -> bool {
        self.0.is_background()
    }
}

impl fmt::Debug for GkSqliteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for GkSqliteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for GkSqliteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

impl From<rusqlite::Error> for GkSqliteError {
    /// Every error of SQLite's goes through here: `SQLITE_BUSY`, which the writer thread exists to keep from callers,
    /// becomes [`TIMEOUT`](GkSqliteErrorCode::TIMEOUT).
    #[cold]
    fn from(error: rusqlite::Error) -> Self {
        let code = GkSqliteErrorCode::of(&error);
        if code.0 & 0xff == rusqlite::ffi::SQLITE_BUSY && code.0 > 0 {
            return GkSqliteErrorCode::TIMEOUT.error();
        }
        Self(io::Error::new(code.row().kind, error))
    }
}

impl From<io::Error> for GkSqliteError {
    fn from(error: io::Error) -> Self {
        Self(error)
    }
}

impl From<GkSqliteError> for io::Error {
    #[inline(always)]
    fn from(error: GkSqliteError) -> Self {
        error.0
    }
}

impl From<GkSqliteErrorCode> for GkSqliteError {
    fn from(code: GkSqliteErrorCode) -> Self {
        code.error()
    }
}

impl From<GkSqliteErrorCode> for io::Error {
    fn from(code: GkSqliteErrorCode) -> Self {
        code.error().0
    }
}

impl From<GkSqliteError> for GkErrorCause {
    fn from(error: GkSqliteError) -> Self {
        Self::Io(error.0)
    }
}

impl From<String> for GkErrorCause {
    fn from(message: String) -> Self {
        Self::Message(message)
    }
}

impl From<Cow<'static, str>> for GkErrorCause {
    /// The message of a panic.
    fn from(message: Cow<'static, str>) -> Self {
        match message {
            Cow::Borrowed(text) => Self::Text(text),
            Cow::Owned(text) => Self::Message(text),
        }
    }
}

// The small errors of the crate's parts, as a call returns them.

impl From<GkReplyError> for GkSqliteError {
    /// Why the writer's answer never came.
    fn from(error: GkReplyError) -> Self {
        match error {
            GkReplyError::PANICKED => GkSqliteErrorCode::PANIC_WRITER.error(),
            GkReplyError::TIMEOUT => GkSqliteErrorCode::TIMEOUT.error(),
            _ => GkSqliteErrorCode::WRITER_DEAD.error(),
        }
    }
}

impl From<GkPragmaError> for GkSqliteError {
    /// A pragma value that does not validate is the caller's invalid input.
    fn from(error: GkPragmaError) -> Self {
        Self::invalid(error.message())
    }
}

impl From<GkReplyError> for io::Error {
    fn from(error: GkReplyError) -> Self {
        GkSqliteError::from(error).0
    }
}

impl From<GkPragmaError> for io::Error {
    fn from(error: GkPragmaError) -> Self {
        GkSqliteError::from(error).0
    }
}

impl From<GkQueueError> for io::Error {
    fn from(error: GkQueueError) -> Self {
        GkSqliteErrorCode(error.0).error().0
    }
}

// ============================================================================
// Shelf Definition
// ============================================================================

/// A list one thread at a time may touch, for a rare and short look: the others yield meanwhile. Not for a path that is
/// taken often: ask an atomic first whether there is anything on it.
pub(crate) struct GkShelf<T> {
    items: UnsafeCell<Vec<T>>,
    busy: AtomicBool,
}

// SAFETY: `items` is touched only inside `with`, by the thread that won `busy`; the `Release` that ends its turn is seen by
// the `Acquire` that starts the next. The items move between threads, hence `T: Send`.
unsafe impl<T: Send> Sync for GkShelf<T> {}

/// Ends a turn, one that a panic cut short included.
struct GkTurn<'a>(&'a AtomicBool);

impl Drop for GkTurn<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl<T> GkShelf<T> {
    pub(crate) const fn new() -> Self {
        Self {
            items: UnsafeCell::new(Vec::new()),
            busy: AtomicBool::new(false),
        }
    }

    /// Runs `f` on the items, alone. `f` is short, runs no code of the application's (so it drops no item), and does not
    /// come back here.
    pub(crate) fn with<R>(&self, f: impl FnOnce(&mut Vec<T>) -> R) -> R {
        while self
            .busy
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::thread::yield_now();
        }
        let _turn = GkTurn(&self.busy);
        // SAFETY: this thread won `busy`, and holds it until `_turn` drops, after the reference is gone.
        f(unsafe { &mut *self.items.get() })
    }

    /// The items, for the one owner.
    pub(crate) fn get_mut(&mut self) -> &mut Vec<T> {
        self.items.get_mut()
    }
}

// ============================================================================
// Background Errors Definition
// ============================================================================

intrusive_refcount!(GkBackgroundErrors);

/// Background errors kept for a database at once. With this many untaken, one more says nothing new.
const MAX_REPORTS: usize = 64;

impl GkBackgroundErrors {
    pub(crate) fn new() -> GkArc<Self> {
        Self {
            reports: GkShelf::new(),
            refs: GkCount::new(),
            owed: AtomicU32::new(0),
        }
        .into_counted()
    }

    /// Keeps an error until a call of `to` returns it, or someone takes it. It does not panic: destructors and the writer
    /// thread call it.
    pub(crate) fn report(&self, to: u64, code: GkSqliteErrorCode, cause: GkErrorCause) {
        let report = GkReport {
            error: code.because(cause),
            to,
        };
        // At most one of each: they are kept however many others there are.
        let last_word =
            code == GkSqliteErrorCode::WRITER_DIED || code == GkSqliteErrorCode::WRITER_STATE_GONE;
        let refused = self.reports.with(|reports| {
            if reports.len() >= MAX_REPORTS && !last_word {
                return Some(report);
            }
            if report.to != TO_NOBODY {
                self.owed.fetch_add(1, Ordering::Release);
            }
            reports.push(report);
            None
        });
        // The cause may be the application's, and panic as it drops.
        contain(|| drop(refused));
    }

    /// Whether a call is still to return one.
    #[inline(always)]
    pub(crate) fn any_owed(&self) -> bool {
        self.owed.load(Ordering::Acquire) != 0
    }

    /// The oldest error a call of the thread `caller` is to return.
    pub(crate) fn owed_to(&self, caller: u64) -> Option<GkSqliteError> {
        self.take_first(|report| report.to == caller || report.to == TO_ANYONE)
    }

    /// The oldest error nobody has heard of, in a call or otherwise: for the database's end.
    pub(crate) fn unheard(&self) -> Option<GkSqliteError> {
        self.take_first(|report| {
            report.to != TO_NOBODY
                || report.error.error_code() == GkSqliteErrorCode::TRANSACTION_ABANDONED
                || report.error.error_code() == GkSqliteErrorCode::TRANSACTION_LOST_UNTOLD
        })
    }

    /// The thread `caller` has exited: what it was to be told waits for the database's end.
    pub(crate) fn disown(&self, caller: impl Fn(u64) -> bool) {
        if !self.any_owed() {
            return;
        }
        self.reports.with(|reports| {
            for report in reports {
                if report.to != TO_ANYONE && report.to != TO_NOBODY && caller(report.to) {
                    report.to = TO_NOBODY;
                    self.owed.fetch_sub(1, Ordering::Release);
                }
            }
        });
    }

    fn take_first(&self, wanted: impl Fn(&GkReport) -> bool) -> Option<GkSqliteError> {
        self.reports.with(|reports| {
            let report = reports.remove(reports.iter().position(wanted)?);
            if report.to != TO_NOBODY {
                self.owed.fetch_sub(1, Ordering::Release);
            }
            Some(report.error)
        })
    }
}

impl GkErrorInbox for GkBackgroundErrors {
    fn take(&self) -> Option<io::Error> {
        self.take_first(|_| true).map(Into::into)
    }
}

impl Drop for GkBackgroundErrors {
    fn drop(&mut self) {
        // This may be the writer thread, and a cause the application's.
        for report in self.reports.get_mut().drain(..) {
            contain(move || drop(report));
        }
    }
}

/// Why SQLite kept another journal mode, and what to do about it.
pub(crate) fn journal_mode_refused(kept: &str, requested: GkJournalMode) -> GkSqliteError {
    let why = match requested {
        // BRANCH: WAL asked of an in-memory database
        GkJournalMode::Wal if kept.eq_ignore_ascii_case(constants::MEMORY_LOWER) => {
            ", because this is an in-memory database. WAL needs a database file with a `-wal` log \
             and a `-shm` shared-memory file beside it, and an in-memory database has neither: it \
             can only keep its rollback journal in memory. `GkSqliteDb::open(\":memory:\")` and \
             `open_in_memory` ask for MEMORY by themselves; for another in-memory path (a \
             `file:...?mode=memory` URI with `cache=shared`, or a `vfs=memdb` one whose name \
             starts with `/`), set the `journal_mode` of `writer_pragmas` (or of \
             `reader_pragmas`, if set there) to `Some(GkJournalMode::Memory)` or `None`. Know \
             what that gives up: without WAL, a read waits for the write in progress (an open \
             session or transaction included) up to `busy_timeout` instead of reading beside it, \
             so readers and the writer take turns. For reads that run beside writes, use a \
             database file."
        }
        // BRANCH: WAL asked of a file that cannot have it
        GkJournalMode::Wal => {
            ". WAL needs shared memory beside the database file (the `-wal` and `-shm` files), so \
             SQLite refuses it on a network filesystem (NFS, SMB), in a directory where the \
             process cannot create files, on a read-only medium, with a VFS that has no shared \
             memory, or while another connection holds the database in exclusive locking mode. \
             Without WAL, readers and the writer block each other, which this crate is built to \
             avoid. Put the database on a local filesystem the process can write to; if a \
             rollback journal is what you want, set the `journal_mode` of `writer_pragmas` to \
             DELETE, TRUNCATE or PERSIST knowingly."
        }
        // BRANCH: another mode refused: what an in-memory database cannot have, or what this VFS or file keeps
        _ => {
            ". An in-memory database keeps its journal in memory and cannot have a journal on \
             disk or WAL; a VFS may support only some modes. (Leaving WAL while another \
             connection is open is not this: that waits for it, and ends in `Timeout`.) Set the \
             `journal_mode` of the pragmas (`writer_pragmas`, or `reader_pragmas` if set there) \
             to a mode this database can have, or leave it unset to keep the mode it has."
        }
    };
    let text = [
        "SQLite kept `",
        kept,
        "` instead of ",
        requested.as_str(),
        why,
    ]
    .concat();
    GkSqliteErrorCode::JOURNAL_MODE_REFUSED.because(text.into())
}
