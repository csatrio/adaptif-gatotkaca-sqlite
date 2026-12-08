// ============================================================================
// Import Definition
// ============================================================================

use std::fmt;

// ============================================================================
// Error Definition
// ============================================================================

#[derive(Debug)]
pub enum GkSqliteErrorEnum {
    SqliteError(rusqlite::Error),
    WriterDead,
    UseTransactionApi,
    Timeout,
    NotAutocommit,
    InvalidInput(&'static str),
    /// Code that would have panicked, reported instead.
    Panic(GkPanicError),
    /// The transaction this thread opened was rolled back without its asking: it went unused for longer than
    /// `idle_transaction_timeout`, or SQLite rolled it back. Send `ROLLBACK` (or `BEGIN`) to go on.
    TransactionAborted,
}

pub type GkSqliteError = GkSqliteErrorEnum;

/// `optional()` on a result of this crate, as rusqlite's `OptionalExtension` gives on one of its own: no row becomes
/// `Ok(None)`.
pub trait GkOptionalExtension<T> {
    fn optional(self) -> Result<Option<T>, GkSqliteErrorEnum>;
}

impl<T> GkOptionalExtension<T> for Result<T, GkSqliteErrorEnum> {
    fn optional(self) -> Result<Option<T>, GkSqliteErrorEnum> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(GkSqliteErrorEnum::SqliteError(rusqlite::Error::QueryReturnedNoRows)) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// Where a panic was caught or avoided: one byte, no allocation. The panic's own message went to the panic hook.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkPanicError(u8);

impl GkPanicError {
    /// A `transaction` closure panicked. Its writes were rolled back.
    pub const TRANSACTION_BODY: Self = Self(1);
    /// The `on_connection_open` hook panicked. The connection was closed.
    pub const CONNECTION_HOOK: Self = Self(2);
    /// A `GkSqliteFuture` was polled after it had completed.
    pub const FUTURE_POLLED_AGAIN: Self = Self(3);
    /// The calling thread is exiting and its thread-local readers are gone.
    pub const THREAD_EXITING: Self = Self(4);
    /// The writer thread panicked before it opened the database: in its `on_start` hook, for one.
    pub const WRITER_START: Self = Self(5);

    /// The numeric code.
    #[inline(always)]
    pub const fn code(self) -> u8 {
        self.0
    }

    /// A short description.
    pub const fn message(self) -> &'static str {
        // BRANCH: one arm per named constant
        match self.0 {
            1 => "a transaction closure panicked",
            2 => "the connection hook panicked",
            3 => "a future was polled after it completed",
            4 => "the calling thread is exiting",
            5 => "the writer thread panicked while starting",
            _ => "unknown panic",
        }
    }
}

impl fmt::Display for GkSqliteErrorEnum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // BRANCH: Format error variant
        match self {
            Self::SqliteError(err) => write!(f, "SQLite error: {}", err),
            Self::WriterDead => write!(f, "SQLite writer thread has disconnected or terminated"),
            Self::UseTransactionApi => write!(
                f,
                "This method cannot run transaction control (BEGIN, COMMIT, END, ROLLBACK, SAVEPOINT, RELEASE); use execute or execute_batch"
            ),
            Self::Timeout => write!(f, "Operation timed out"),
            Self::NotAutocommit => {
                write!(
                    f,
                    "Reader connection is unexpectedly not in autocommit mode"
                )
            }
            Self::InvalidInput(msg) => write!(f, "Invalid input: {}", msg),
            Self::Panic(panic) => write!(f, "Panic avoided: {}", panic.message()),
            Self::TransactionAborted => write!(
                f,
                "The transaction was rolled back (idle longer than idle_transaction_timeout, or by SQLite); send ROLLBACK or BEGIN to continue"
            ),
        }
    }
}

impl std::error::Error for GkSqliteErrorEnum {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // BRANCH: Return underlying source if Sqlite variant
        match self {
            Self::SqliteError(err) => Some(err),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for GkSqliteErrorEnum {
    fn from(err: rusqlite::Error) -> Self {
        Self::SqliteError(err)
    }
}
