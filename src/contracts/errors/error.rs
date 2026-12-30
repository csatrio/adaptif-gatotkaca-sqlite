//! The errors of the crate: `std::io::Error`, made of a code and what it is about.

// ============================================================================
// Import Definition
// ============================================================================

use std::io;

// ============================================================================
// Type Definition
// ============================================================================

/// What went wrong: a number, with a name, a fixed message ([`GkErrorCode`](crate::GkErrorCode)) and a kind of std's. SQLite's
/// own codes are here as they are, the extended ones too (`SQLITE_CONSTRAINT_UNIQUE` is 2067, as in `rusqlite::ffi`); the
/// crate's are the constants below, all negative, so that no number means two things.
///
/// [`GkErrorInfo::error_code`] reads it from an error.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkSqliteErrorCode(pub(crate) i32);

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
