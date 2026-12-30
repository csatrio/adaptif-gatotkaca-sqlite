//! The error every call of the crate can end in.

// ============================================================================
// Import Definition
// ============================================================================

use std::io;

// ============================================================================
// Type Definition
// ============================================================================

/// What went wrong: a constant, with a fixed message ([`GkErrorCode`](crate::GkErrorCode)). Plain data: to make one, copy it
/// and compare it costs nothing.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkSqliteErrorCode(pub(crate) u8);

/// The error of the crate: a constant, and its cause. Making one of the crate's own allocates nothing.
///
/// `?` makes it of a `rusqlite::Error` (a busy database is [`TIMEOUT`](GkSqliteErrorCode::TIMEOUT)) and of a
/// `std::io::Error`, and turns it into a `std::io::Error` in a function that returns `std::io::Result`: the kind fits, and this
/// is inside.
///
/// ```
/// use adaptif_gatotkaca_sqlite::{GkSqliteDb, GkSqliteError, GkSqliteErrorCode, contracts::*};
///
/// fn count(db: &GkSqliteDb) -> std::io::Result<i64> {
///     Ok(db.query_row("SELECT count(*) FROM t", (), |row| row.get(0))?)
/// }
///
/// let db = GkSqliteDb::open_in_memory()?;
/// let error = count(&db).unwrap_err().downcast::<GkSqliteError>().unwrap();
/// assert_eq!(error.code, GkSqliteErrorCode::SQLITE);
/// assert!(error.to_string().contains("no such table: t"));
/// # Ok::<(), GkSqliteError>(())
/// ```
#[derive(Debug)]
pub struct GkSqliteError {
    /// Why. It is the [`source`](std::error::Error::source) too, and printed after the code's message.
    pub cause: GkErrorCause,
    /// What.
    pub code: GkSqliteErrorCode,
}

/// Why a [`GkSqliteError`] happened.
#[derive(Debug)]
pub enum GkErrorCause {
    /// The code says it all.
    None,
    /// A fixed text: it allocated nothing.
    Text(&'static str),
    /// A text that was put together, or taken over: a name, the message of a panic.
    Message(String),
    /// Another error of the crate's, which had no more to say.
    Code(GkSqliteErrorCode),
    /// An error of SQLite or of rusqlite.
    Sqlite(rusqlite::Error),
    /// An error of the system, or another of the crate's with a cause of its own (`get_ref`, `downcast`).
    Io(io::Error),
}

// ============================================================================
// Contract Definition
// ============================================================================

/// `optional()` on a result of this crate, as rusqlite's `OptionalExtension` gives on one of its own: no row becomes
/// `Ok(None)`.
pub trait GkOptionalExtension<T> {
    /// `Ok(None)` for no row; every other error stays.
    fn optional(self) -> Result<Option<T>, GkSqliteError>;
}

/// Where an error comes from.
pub trait GkErrorOrigin {
    /// Whether something failed earlier with no call to return it, and this call returned it, once.
    ///
    /// **The call was not run**, so it may be made again; an open transaction is still open. But a `commit`, `finish` or
    /// `end_session` rolled its transaction back instead of committing it, `close` closed the database, and a pooled read
    /// ran and closed it.
    fn is_background(&self) -> bool;
}
