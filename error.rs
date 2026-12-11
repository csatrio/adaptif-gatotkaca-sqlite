// ============================================================================
// Import Definition
// ============================================================================

use crate::counter::GkCompactStr;
use crate::pragma::{GkJournalMode, GkPragmaError};
use std::fmt;

// ============================================================================
// Error Definition
// ============================================================================

#[derive(Debug)]
pub enum GkSqliteErrorEnum {
    SqliteError(rusqlite::Error),
    /// The writer has stopped. From a future, also: the call was lost to a panic the writer caught and survived.
    WriterDead,
    UseTransactionApi,
    /// A wait for another's transaction or file lock lasted longer than `busy_timeout`. SQLite's own `SQLITE_BUSY` is
    /// never handed to a caller: it is this.
    Timeout,
    NotAutocommit,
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
    /// The writer thread panicked before it opened the database.
    pub const WRITER_START: Self = Self(5);
    /// A registration made with `apply_to_connections` (or a function, collation or hook registered at run time)
    /// panicked while a reader applied it.
    pub const REGISTRATION: Self = Self(6);
    /// A read run through a `GkDbAsyncRead` panicked on the thread that ran it.
    pub const POOLED_READ: Self = Self(7);
    /// A closure run on a connection (`writer_connection`, `apply_to_connections` and the methods built on them)
    /// panicked. It runs in no transaction of the crate's: what it had written may remain.
    pub const CONNECTION_CLOSURE: Self = Self(8);
    /// Something on the writer thread panicked that was none of the above. The writer caught it and goes on; the call
    /// it was running is lost, and a transaction open on the writer was rolled back.
    pub const WRITER: Self = Self(9);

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
            6 => "a registration for every connection panicked on a reader",
            7 => "a pooled read panicked",
            8 => "a closure on a connection panicked; what it had written may remain",
            9 => "the writer thread caught a panic and goes on",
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
                "The transaction was rolled back (idle longer than idle_transaction_timeout); send ROLLBACK or BEGIN to continue"
            ),
            Self::JournalModeRefused { kept, requested } => {
                journal_mode_refused(f, kept, *requested)
            }
            Self::WriterSpawn(err) => {
                write!(f, "The SQLite writer thread could not be started: {err}")
            }
            Self::ReadNotRun => write!(
                f,
                "The read was dropped by the pool it was handed to without being run (shut down, or refused)"
            ),
        }
    }
}

/// Why SQLite kept another journal mode, and what to do about it.
fn journal_mode_refused(
    f: &mut fmt::Formatter<'_>,
    kept: &str,
    requested: GkJournalMode,
) -> fmt::Result {
    let asked = requested.as_str();
    match requested {
        // BRANCH: WAL asked of an in-memory database
        GkJournalMode::Wal if kept.eq_ignore_ascii_case("memory") => write!(
            f,
            "journal_mode {asked} refused: SQLite kept `{kept}`, because this is an in-memory database. WAL needs a \
             database file with a `-wal` log and a `-shm` shared-memory file beside it, and an in-memory database has \
             neither: it can only keep its rollback journal in memory. `GkSqliteDb::open(\":memory:\")` and \
             `open_in_memory` ask for MEMORY by themselves; for another in-memory path (a `file:...?mode=memory` URI \
             with `cache=shared`, or a `vfs=memdb` one whose name starts with `/`), set the `journal_mode` of \
             `writer_pragmas` (or of `reader_pragmas`, if set there) to `Some(GkJournalMode::Memory)` or `None`. Know what that gives up: without WAL, a read waits for the write \
             in progress (an open session or transaction included) up to `busy_timeout` instead of reading beside it, \
             so readers and the writer take turns. For reads that run beside writes, use a database file."
        ),
        // BRANCH: WAL asked of a file that cannot have it
        GkJournalMode::Wal => write!(
            f,
            "journal_mode {asked} refused: SQLite kept `{kept}`. WAL needs shared memory beside the database file (the \
             `-wal` and `-shm` files), so SQLite refuses it on a network filesystem (NFS, SMB), in a directory where \
             the process cannot create files, on a read-only medium, with a VFS that has no shared memory, or while \
             another connection holds the database in exclusive locking mode. Without WAL, readers and the writer \
             block each other, which this crate is built to avoid. Put the database on a local filesystem the process \
             can write to; if a rollback journal is what you want, set the `journal_mode` of `writer_pragmas` to \
             DELETE, TRUNCATE or PERSIST knowingly."
        ),
        // BRANCH: another mode refused: what an in-memory database cannot have, or what this VFS or file keeps
        _ => write!(
            f,
            "journal_mode {asked} refused: SQLite kept `{kept}`. An in-memory database keeps its journal in memory \
             and cannot have a journal on disk or WAL; a VFS may support only some modes. (Leaving WAL while another \
             connection is open is not this: that waits for it, and ends in `Timeout`.) Set the `journal_mode` of the \
             pragmas (`writer_pragmas`, or `reader_pragmas` if set there) to a mode this database can have, or leave \
             it unset to keep the mode it has."
        ),
    }
}

impl std::error::Error for GkSqliteErrorEnum {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // BRANCH: Return underlying source if Sqlite variant
        match self {
            Self::SqliteError(err) => Some(err),
            Self::WriterSpawn(err) => Some(err),
            _ => None,
        }
    }
}

/// A pragma value that does not validate is the caller's invalid input.
impl From<GkPragmaError> for GkSqliteErrorEnum {
    fn from(err: GkPragmaError) -> Self {
        Self::InvalidInput(err.message())
    }
}

impl From<rusqlite::Error> for GkSqliteErrorEnum {
    /// Every error of SQLite's goes through here: `SQLITE_BUSY`, which the writer thread exists to keep from callers,
    /// becomes [`Timeout`](Self::Timeout).
    fn from(err: rusqlite::Error) -> Self {
        match &err {
            rusqlite::Error::SqliteFailure(failure, _)
                if failure.code == rusqlite::ErrorCode::DatabaseBusy =>
            {
                Self::Timeout
            }
            _ => Self::SqliteError(err),
        }
    }
}
