//! The errors of the crate: `std::io::Error`, made of a code and what it is about. How one is made, read and converted, and
//! every fixed text that is a cause.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{
    GkErrorCode, GkJournalMode, GkPragmaError, GkPragmaKeyword, GkQueueError, GkReplyError,
    GkSqliteErrorCode, constants,
};
use std::{
    borrow::Cow,
    error::Error,
    fmt,
    io::{self, ErrorKind},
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

// ============================================================================
// Type Definition
// ============================================================================

/// A `std::io::Error` where `?` meets rusqlite: what a closure on a connection returns. Every call of the crate returns
/// `std::io::Result`; nobody but std may write what turns a `rusqlite::Error` into a `std::io::Error`, so this does, one
/// field and nothing else.
///
/// `?` makes it of a `rusqlite::Error` (a busy database is [`TIMEOUT`](GkSqliteErrorCode::TIMEOUT)) and of a `std::io::Error`,
/// and turns it into a `std::io::Error`.
///
/// ```
/// use adaptif_gatotkaca_sqlite::{GkSqliteDb, GkSqliteError, GkSqliteErrorCode, contracts::*};
///
/// fn load(db: &GkSqliteDb, path: &str) -> std::io::Result<usize> {
///     let path = path.to_owned();
///     db.transaction(move |conn| {
///         let text = std::fs::read_to_string(path)?; // std's error
///         Ok(conn.execute("INSERT INTO t VALUES (?1)", [text])?) // rusqlite's
///     })
/// }
///
/// let db = GkSqliteDb::open_in_memory()?;
/// assert_eq!(load(&db, "/no/such/file").unwrap_err().kind(), std::io::ErrorKind::NotFound);
///
/// // Beside the crate, for what is rusqlite's alone.
/// fn version(conn: &rusqlite::Connection) -> std::io::Result<String> {
///     Ok(conn.query_row("SELECT sqlite_version()", (), |row| row.get(0)).map_err(GkSqliteError::from)?)
/// }
/// # version(&rusqlite::Connection::open_in_memory().unwrap())?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[repr(transparent)]
pub struct GkSqliteError(pub(crate) io::Error);

/// What is inside a `std::io::Error` of the crate's own.
#[derive(Debug)]
pub(crate) struct GkFault {
    pub(crate) cause: GkErrorCause,
    pub(crate) code: GkSqliteErrorCode,
}

/// Why it happened.
#[derive(Debug)]
pub(crate) enum GkErrorCause {
    /// The code says it all.
    None,
    /// A fixed text.
    Text(&'static str),
    /// A text that was put together, or taken over: a name, the message of a panic.
    Message(String),
    /// Another error: the [`source`](std::error::Error::source).
    Io(io::Error),
}

/// The refusal of a parameter that is a pointer, for rusqlite's boxed error: with no size, boxing it allocates nothing.
#[derive(Debug)]
pub(crate) struct GkPointerParameter;

/// The refusal of a thread name, for `std::io::Error`: with no size, as above.
#[derive(Debug)]
pub(crate) struct GkThreadNameHasNul;

// ============================================================================
// Contract Definition
// ============================================================================

/// What the crate knows of a `std::io::Error`.
///
/// ```
/// use adaptif_gatotkaca_sqlite::{GkSqliteDb, GkSqliteErrorCode, contracts::*, rusqlite::ffi};
///
/// let db = GkSqliteDb::open_in_memory()?;
/// db.execute_batch("CREATE TABLE t (x UNIQUE); INSERT INTO t VALUES (1)")?;
///
/// let error = db.execute("INSERT INTO t VALUES (1)", ()).unwrap_err();
/// assert_eq!(error.error_code().code(), ffi::SQLITE_CONSTRAINT_UNIQUE);
/// assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
/// assert_eq!(error.to_string(), "UNIQUE constraint failed: t.x");
/// # Ok::<(), std::io::Error>(())
/// ```
pub trait GkErrorInfo {
    /// Which error it is. [`IO`](GkSqliteErrorCode::IO): neither SQLite's nor the crate's.
    fn error_code(&self) -> GkSqliteErrorCode;

    /// The error of SQLite's or of rusqlite's this is, if it is one. `downcast` takes it out.
    fn sqlite_error(&self) -> Option<&rusqlite::Error>;

    /// Whether something failed earlier with no call to return it, and this call returned it, once.
    ///
    /// **The call was not run**, so it may be made again; an open transaction is still open. But a `commit`, `finish` or
    /// `end_session` rolled its transaction back instead of committing it, `close` closed the database, and a pooled read
    /// ran and closed it.
    fn is_background(&self) -> bool;
}

/// `optional()` on a result of this crate, as rusqlite's `OptionalExtension` gives on one of its own: no row becomes
/// `Ok(None)`.
pub trait GkOptionalExtension<T> {
    /// `Ok(None)` for no row; every other error stays.
    fn optional(self) -> io::Result<Option<T>>;
}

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
// Error On Its Way Definition
// ============================================================================

impl GkSqliteError {
    /// An argument or a configuration the crate refuses.
    pub(crate) fn invalid(why: &'static str) -> Self {
        GkSqliteErrorCode::INVALID_INPUT.because(GkErrorCause::Text(why))
    }

    /// An error in SQLite's own form, for an answer the crate gives in its place: its code, and its message or `None` for
    /// the text SQLite has for the code.
    pub(crate) fn sqlite(code: i32, message: Option<String>) -> Self {
        rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), message).into()
    }

    /// SQLite's own answer about a savepoint it does not have.
    pub(crate) fn no_savepoint(name: &str) -> Self {
        Self::sqlite(
            rusqlite::ffi::SQLITE_ERROR,
            Some([NO_SUCH_SAVEPOINT_PREFIX, name].concat()),
        )
    }

    /// Whether this is [`invalid`](Self::invalid) for the reason `why`.
    pub(crate) fn is_invalid(&self, why: &str) -> bool {
        matches!(fault_of(&self.0), Some(GkFault { cause: GkErrorCause::Text(text), .. }) if *text == why)
    }

    /// Whether this is [`no_savepoint`](Self::no_savepoint), or SQLite's own.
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
