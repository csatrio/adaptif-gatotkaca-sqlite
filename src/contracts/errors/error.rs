//! The error every call of the crate can end in.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{GkCompactStr, GkJournalMode, GkPanicError};

// ============================================================================
// Type Definition
// ============================================================================

/// The error of the crate. One of SQLite becomes it through `From<rusqlite::Error>`, which makes a busy database
/// [`Timeout`](Self::Timeout).
#[derive(Debug)]
pub enum GkSqliteErrorEnum {
    /// An error of SQLite or of rusqlite, as it came.
    SqliteError(rusqlite::Error),
    /// The writer has stopped. From a future, also: the call was lost to a panic the writer caught and survived.
    WriterDead,
    /// `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or `RELEASE` was given to a method that cannot run it: use
    /// `execute` or `execute_batch`.
    UseTransactionApi,
    /// A wait for another's transaction or file lock lasted longer than `busy_timeout`. SQLite's own `SQLITE_BUSY` is
    /// never handed to a caller: it is this.
    Timeout,
    /// A read left a transaction open on the reader; it was rolled back.
    NotAutocommit,
    /// An argument or a configuration the crate refuses, with the reason.
    InvalidInput(&'static str),
    /// Code that would have panicked, reported instead.
    Panic(GkPanicError),
    /// The transaction this thread opened was rolled back without its asking: it went unused for longer than
    /// `idle_transaction_timeout`, when one is set. Send `ROLLBACK` (or `BEGIN`) to go on.
    TransactionAborted,
    /// SQLite would not set the journal mode the pragmas ask for (the writer's, or the readers' if they set one), and
    /// kept another: `WAL` on an in-memory database, which has no file to keep a log beside, or on a filesystem
    /// without shared memory. Its message says why, and what to do.
    JournalModeRefused {
        /// The mode SQLite kept, as it names it (`memory`, `delete`, ...).
        kept: GkCompactStr,
        /// The mode asked for.
        requested: GkJournalMode,
    },
    /// The operating system would not start the writer thread (too many threads, no memory for its stack): the cause.
    WriterSpawn(std::io::Error),
    /// A read handed to a `GkDbAsyncRead` was dropped without being run: the pool was shut down, or refused it.
    ReadNotRun,
}

/// The short name of [`GkSqliteErrorEnum`].
pub type GkSqliteError = GkSqliteErrorEnum;

// ============================================================================
// Contract Definition
// ============================================================================

/// `optional()` on a result of this crate, as rusqlite's `OptionalExtension` gives on one of its own: no row becomes
/// `Ok(None)`.
pub trait GkOptionalExtension<T> {
    /// `Ok(None)` for no row; every other error stays.
    fn optional(self) -> Result<Option<T>, GkSqliteErrorEnum>;
}
