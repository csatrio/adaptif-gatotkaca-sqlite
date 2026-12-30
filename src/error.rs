// ============================================================================
// Import Definition
// ============================================================================

use crate::counter::GkCompactStr;
use crate::helpers::constants;
use crate::helpers::text::write_all;
use crate::pragma::{GkJournalMode, GkPragmaError};
use std::fmt;

// ============================================================================
// Messages Definition
// ============================================================================

// Every fixed message of the crate, for a caller or for the log: constant text, never built. A message with a value in
// it is written where it is shown, from a prefix kept here where there is one.
pub(crate) const POOLED_READ_IN_TRANSACTION: &str = "this thread holds a transaction, which a pooled read cannot see; use query_records_async, \
     which reads inside it";
pub(crate) const POOLED_READ_NOT_IN_A_GKARC: &str =
    "this database was taken out of its GkArc; a pooled read needs it in one";
pub(crate) const PANIC_NOT_A_STRING: &str = "(not a string)";
pub(crate) const POOL_THREAD_PANICKED: &str = "a read pool thread caught a panic after a read";
pub(crate) const ASYNC_READ_IN_TRANSACTION: &str =
    "this thread holds a transaction; use query_records_async, which reads inside it";
pub(crate) const ASYNC_QUERY_NOT_READ_ONLY: &str =
    "async query needs a read-only statement; use execute_async or query_records_async";
pub(crate) const BEGIN_NOT_SENT: &str = "sent above";
pub(crate) const BEGIN_WITHOUT_DATABASE: &str = "a BEGIN was sent without a database";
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
pub(crate) const PRAGMA_NAME_INVALID: &str = "invalid pragma name";
pub(crate) const PRAGMA_VALUE_INVALID: &str = "invalid pragma value";
pub(crate) const PRAGMA_HAS_A_FIELD: &str =
    "pragma is configured through a typed field and cannot be an extra";
pub(crate) const PRAGMA_ERROR_UNKNOWN: &str = "unknown pragma error";
pub(crate) const PRAGMA_NOT_KNOWN: &str =
    "an extra pragma is not one SQLite knows (see the log for its name); check its spelling";
pub(crate) const QUEUE_CLOSED: &str = "the receiver is gone";
pub(crate) const QUEUE_DISCONNECTED: &str = "every sender is gone and the queue is empty";
pub(crate) const QUEUE_TIMEOUT: &str = "the receive timed out";
pub(crate) const QUEUE_OUT_OF_MEMORY: &str = "the channel has no memory left";
pub(crate) const QUEUE_CONFIG_INVALID: &str = "invalid queue configuration";
pub(crate) const QUEUE_ERROR_UNKNOWN: &str = "unknown queue error";
/// What a read is told when a read of the same thread and database is under way: its row callback called back.
pub(crate) const READ_IN_CALLBACK: &str = "a read callback must not read from the database again";
pub(crate) const MEMORY_CHANGE_IN_CALLBACK: &str =
    "a read callback must not change its own reader's memory";
pub(crate) const REPLY_DISCONNECTED: &str = "reply sender disconnected without sending a value";
pub(crate) const REPLY_TIMEOUT: &str = "timed out waiting for the reply";
pub(crate) const REPLY_ERROR_UNKNOWN: &str = "unknown reply error";
pub(crate) const WAIT_LEFT_BY_PANIC: &str =
    "a wait that another thread writes into was left by a panic; aborting";
pub(crate) const REGISTRATION_DROP_PANICKED: &str =
    "a replaced SQLite registration panicked while it was dropped";
pub(crate) const REAL_NOT_FINITE: &str = "a real that is not finite has no SQL literal";
pub(crate) const THREAD_NAME_HAS_NUL: &str = "a thread name cannot contain a NUL byte";
pub(crate) const TRANSACTION_DROPPED: &str = "a transaction was dropped unexpectedly";
pub(crate) const SAVEPOINT_DROPPED: &str = "a savepoint was dropped unexpectedly";
pub(crate) const NO_SUCH_SAVEPOINT_PREFIX: &str = "no such savepoint: ";
pub(crate) const TRANSACTION_BODY_DROP_PANICKED: &str =
    "SQLite transaction body panicked while it was dropped";
pub(crate) const WRITER_OPEN_PANICKED: &str =
    "SQLite writer thread panicked while opening the database";
pub(crate) const CHECKPOINT_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before a checkpoint";
pub(crate) const WRITER_PANICKED: &str = "SQLite writer thread panicked";
pub(crate) const HOOK_LEFT_TRANSACTION_OPEN: &str =
    "the on_connection_open hook must not leave a transaction open";
pub(crate) const WRITER_ROLLBACK_REFUSED: &str = "the writer could not roll back a failed transaction (an authorizer or a progress handler \
     refused its ROLLBACK), and runs nothing until it can";
pub(crate) const SETTING_LEFT_TRANSACTION_OPEN: &str =
    "a connection setting left a transaction open; it was rolled back";
pub(crate) const SETTING_ENDED_TRANSACTION: &str =
    "a connection setting ended the open transaction";
pub(crate) const CLOSURE_LEFT_TRANSACTION_OPEN: &str =
    "the closure left a transaction open; it was rolled back";
pub(crate) const FOREIGN_KEY_FAILED: &str = "FOREIGN KEY constraint failed";
pub(crate) const SLOTLESS_TRANSACTION_ROLLED_BACK: &str =
    "SQLite transaction of a thread with no slot (it exited); rolling back";
pub(crate) const SLOTLESS_TRANSACTION: &str = "the transaction this left open was rolled back: its thread is exiting, or has never used \
     this database, and could not be followed";
pub(crate) const SLOTLESS_TRANSACTION_LOST: &str =
    "SQLite transaction of a thread with no slot was lost; its next writes are not refused";
pub(crate) const DEPARTED_TRANSACTION_ROLLED_BACK: &str =
    "SQLite transaction of a thread that exited; rolling back";
pub(crate) const SESSION_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before beginning a session";
pub(crate) const CONTROL_UNKNOWN: &str = "Unknown control command";
pub(crate) const SESSION_INVALID: &str = "Invalid or expired session ID";
pub(crate) const SESSION_ABANDONED: &str = "the session was abandoned before it started";
pub(crate) const COMMIT_WITHOUT_TRANSACTION: &str = "cannot commit - no transaction is active";
pub(crate) const ROLLBACK_WITHOUT_TRANSACTION: &str = "cannot rollback - no transaction is active";
pub(crate) const WRITER_STATE_GONE: &str =
    "the writer's state is gone from its seat; the writer stops";
pub(crate) const WRITER_CAUGHT_PANIC: &str = "SQLite writer caught a panic, and goes on";
pub(crate) const COLUMN_NAME_NOT_UTF8: &str = "a column name is not UTF-8";

/// The refusal of a parameter that is a pointer, for rusqlite's boxed error: with no size, boxing it allocates nothing.
#[derive(Debug)]
pub(crate) struct GkPointerParameter;

impl fmt::Display for GkPointerParameter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(PARAMETER_IS_A_POINTER)
    }
}

impl std::error::Error for GkPointerParameter {}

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
            Self::SqliteError(err) => {
                f.write_str("SQLite error: ")?;
                fmt::Display::fmt(err, f)
            }
            Self::WriterDead => f.write_str("SQLite writer thread has disconnected or terminated"),
            Self::UseTransactionApi => f.write_str(
                "This method cannot run transaction control (BEGIN, COMMIT, END, ROLLBACK, \
                 SAVEPOINT, RELEASE); use execute or execute_batch",
            ),
            Self::Timeout => f.write_str("Operation timed out"),
            Self::NotAutocommit => {
                f.write_str("Reader connection is unexpectedly not in autocommit mode")
            }
            Self::InvalidInput(msg) => write_all(f, &["Invalid input: ", msg]),
            Self::Panic(panic) => write_all(f, &["Panic avoided: ", panic.message()]),
            Self::TransactionAborted => f.write_str(
                "The transaction was rolled back (idle longer than idle_transaction_timeout); \
                 send ROLLBACK or BEGIN to continue",
            ),
            Self::JournalModeRefused { kept, requested } => {
                journal_mode_refused(f, kept, *requested)
            }
            Self::WriterSpawn(err) => {
                f.write_str("The SQLite writer thread could not be started: ")?;
                fmt::Display::fmt(err, f)
            }
            Self::ReadNotRun => f.write_str(
                "The read was dropped by the pool it was handed to without being run (shut down, \
                 or refused)",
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
    write_all(
        f,
        &[
            "journal_mode ",
            requested.as_str(),
            " refused: SQLite kept `",
            kept,
            "`",
        ],
    )?;
    match requested {
        // BRANCH: WAL asked of an in-memory database
        GkJournalMode::Wal if kept.eq_ignore_ascii_case(constants::MEMORY_LOWER) => f.write_str(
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
             database file.",
        ),
        // BRANCH: WAL asked of a file that cannot have it
        GkJournalMode::Wal => f.write_str(
            ". WAL needs shared memory beside the database file (the `-wal` and `-shm` files), so \
             SQLite refuses it on a network filesystem (NFS, SMB), in a directory where the \
             process cannot create files, on a read-only medium, with a VFS that has no shared \
             memory, or while another connection holds the database in exclusive locking mode. \
             Without WAL, readers and the writer block each other, which this crate is built to \
             avoid. Put the database on a local filesystem the process can write to; if a \
             rollback journal is what you want, set the `journal_mode` of `writer_pragmas` to \
             DELETE, TRUNCATE or PERSIST knowingly.",
        ),
        // BRANCH: another mode refused: what an in-memory database cannot have, or what this VFS or file keeps
        _ => f.write_str(
            ". An in-memory database keeps its journal in memory and cannot have a journal on \
             disk or WAL; a VFS may support only some modes. (Leaving WAL while another \
             connection is open is not this: that waits for it, and ends in `Timeout`.) Set the \
             `journal_mode` of the pragmas (`writer_pragmas`, or `reader_pragmas` if set there) \
             to a mode this database can have, or leave it unset to keep the mode it has.",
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
