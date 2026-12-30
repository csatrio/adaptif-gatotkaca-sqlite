// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::helpers::{connection::sqlite_kind, contain::contain, refcount::intrusive_refcount};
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

// Every fixed message of the crate, constant text, never built. A message with a value in
// it is written where it is shown, from a prefix kept here where there is one.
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
pub(crate) const PRAGMA_NAME_INVALID: &str = "invalid pragma name";
pub(crate) const PRAGMA_VALUE_INVALID: &str = "invalid pragma value";
pub(crate) const PRAGMA_HAS_A_FIELD: &str =
    "pragma is configured through a typed field and cannot be an extra";
pub(crate) const PRAGMA_ERROR_UNKNOWN: &str = "unknown pragma error";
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
pub(crate) const REPLY_PANICKED: &str = "the reply was lost to a panic, which was caught";
pub(crate) const REPLY_ERROR_UNKNOWN: &str = "unknown reply error";
pub(crate) const REAL_NOT_FINITE: &str = "a real that is not finite has no SQL literal";
pub(crate) const THREAD_NAME_HAS_NUL: &str = "a thread name cannot contain a NUL byte";
pub(crate) const TRANSACTION_DROPPED: &str = "a transaction was dropped unexpectedly";
pub(crate) const SAVEPOINT_DROPPED: &str = "a savepoint was dropped unexpectedly";
pub(crate) const NO_SUCH_SAVEPOINT_PREFIX: &str = "no such savepoint: ";
pub(crate) const CHECKPOINT_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before a checkpoint";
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
pub(crate) const SLOTLESS_TRANSACTION: &str = "the transaction this left open was rolled back: its thread is exiting, or has never used \
     this database, and could not be followed";
pub(crate) const SESSION_IN_TRANSACTION: &str =
    "this thread holds a transaction; end it before beginning a session";
pub(crate) const CONTROL_UNKNOWN: &str = "Unknown control command";
pub(crate) const SESSION_INVALID: &str = "Invalid or expired session ID";
pub(crate) const SESSION_ABANDONED: &str = "the session was abandoned before it started";
pub(crate) const COMMIT_WITHOUT_TRANSACTION: &str = "cannot commit - no transaction is active";
pub(crate) const ROLLBACK_WITHOUT_TRANSACTION: &str = "cannot rollback - no transaction is active";
pub(crate) const COLUMN_NAME_NOT_UTF8: &str = "a column name is not UTF-8";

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

impl<T> GkOptionalExtension<T> for Result<T, GkSqliteError> {
    fn optional(self) -> Result<Option<T>, GkSqliteError> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(GkSqliteError {
                cause: GkErrorCause::Sqlite(rusqlite::Error::QueryReturnedNoRows),
                ..
            }) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl GkSqliteErrorCode {
    /// An error of SQLite or of rusqlite: the cause, as it came.
    pub const SQLITE: Self = Self(1);

    /// The writer has stopped.
    pub const WRITER_DEAD: Self = Self(2);

    /// `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or `RELEASE` was given to a method that cannot run it: use
    /// `execute` or `execute_batch`.
    pub const USE_TRANSACTION_API: Self = Self(3);

    /// A wait for another's transaction or file lock lasted longer than `busy_timeout`. SQLite's own `SQLITE_BUSY` is
    /// never handed to a caller: it is this.
    pub const TIMEOUT: Self = Self(4);

    /// A read left a transaction open on the reader; it was rolled back.
    pub const NOT_AUTOCOMMIT: Self = Self(5);

    /// An argument or a configuration the crate refuses: the cause says why.
    pub const INVALID_INPUT: Self = Self(6);

    /// The transaction this thread opened was rolled back without its asking: it went unused for longer than
    /// `idle_transaction_timeout`, when one is set. Send `ROLLBACK` (or `BEGIN`) to go on.
    pub const TRANSACTION_ABORTED: Self = Self(7);

    /// SQLite would not set the journal mode the pragmas ask for (the writer's, or the readers' if they set one), and
    /// kept another: `WAL` on an in-memory database, which has no file to keep a log beside, or on a filesystem
    /// without shared memory. The cause names both, and says why and what to do.
    pub const JOURNAL_MODE_REFUSED: Self = Self(8);

    /// The operating system would not start the writer thread (too many threads, no memory for its stack): the cause.
    pub const WRITER_SPAWN: Self = Self(9);

    /// A read handed to a `GkDbAsyncRead` was dropped without being run: the pool was shut down, or refused it.
    pub const READ_NOT_RUN: Self = Self(10);

    /// An extra pragma SQLite does not know: it would ignore it without a word. The cause has its name.
    pub const UNKNOWN_PRAGMA: Self = Self(11);

    /// The size of the database file could not be read, which `open` needs to size its memory: the cause.
    pub const FILE_UNREADABLE: Self = Self(12);

    /// An error of std's that a closure of the application's returned.
    pub const IO: Self = Self(13);

    // A panic, caught where it happened. Its own message went to the panic hook.

    /// A `transaction` closure panicked. Its writes were rolled back.
    pub const PANIC_TRANSACTION_BODY: Self = Self(21);

    /// The `on_connection_open` hook panicked. The connection was closed.
    pub const PANIC_CONNECTION_HOOK: Self = Self(22);

    /// A `GkSqliteFuture` was polled after it had completed.
    pub const PANIC_FUTURE_POLLED_AGAIN: Self = Self(23);

    /// The calling thread is exiting and its thread-local readers are gone.
    pub const PANIC_THREAD_EXITING: Self = Self(24);

    /// The writer thread panicked before it opened the database.
    pub const PANIC_WRITER_START: Self = Self(25);

    /// A registration made with `apply_to_connections` (or a function, collation or hook registered at run time)
    /// panicked while a reader applied it.
    pub const PANIC_REGISTRATION: Self = Self(26);

    /// A read run through a `GkDbAsyncRead` panicked on the thread that ran it.
    pub const PANIC_POOLED_READ: Self = Self(27);

    /// A closure run on a connection (`writer_connection`, `apply_to_connections` and the methods built on them)
    /// panicked. It runs in no transaction of the crate's: what it had written may remain.
    pub const PANIC_CONNECTION_CLOSURE: Self = Self(28);

    /// Something on the writer thread panicked that was none of the above. The writer caught it and goes on; the call
    /// it was running is lost, and a transaction open on the writer was rolled back.
    pub const PANIC_WRITER: Self = Self(29);

    // What failed with no call to answer. A later call returns it: see `GkErrorOrigin::is_background`.

    /// The writer thread ended in a panic: every later call answers `WRITER_DEAD`.
    pub const WRITER_DIED: Self = Self(41);

    /// The writer found its connection gone and stopped: every later call answers `WRITER_DEAD`.
    pub const WRITER_STATE_GONE: Self = Self(42);

    /// The writer could not roll a transaction back, tried twice (an authorizer refused it). It runs nothing until it can.
    pub const ROLLBACK_FAILED: Self = Self(43);

    /// A transaction guard that was dropped could not end its transaction as asked: with `DropBehavior::Commit`, its writes are
    /// lost.
    pub const TRANSACTION_NOT_ENDED: Self = Self(44);

    /// A savepoint guard that was dropped could not end its savepoint as asked: with `DropBehavior::Commit`, its writes are lost.
    pub const SAVEPOINT_NOT_ENDED: Self = Self(45);

    /// A write failed part of the way and could not be undone on its own, so the whole transaction was rolled back.
    pub const WRITE_NOT_UNDONE_ALONE: Self = Self(46);

    /// A transaction was rolled back whose thread cannot be told: it has never used this database through `GkSqliteDb`.
    pub const TRANSACTION_LOST_UNTOLD: Self = Self(47);

    /// A transaction or session was rolled back for being idle longer than `idle_transaction_timeout`. Its holder is told too, if it comes back.
    pub const TRANSACTION_IDLE: Self = Self(48);

    /// A transaction was rolled back because the thread that held it has exited.
    pub const TRANSACTION_ABANDONED: Self = Self(49);

    /// The writer caught a panic outside any closure and went on; an open transaction was rolled back.
    pub const WRITER_PANICKED: Self = Self(50);

    /// A `wal_hook` returned an error. The commit it ran after stands.
    pub const WAL_HOOK_FAILED: Self = Self(51);

    /// The database closed on a pool's thread, after a read there, and something in it panicked. The read itself had worked.
    pub const CLOSE_PANICKED: Self = Self(52);

    /// A closure that was not run panicked while it was dropped.
    pub const CLOSURE_DROP_PANICKED: Self = Self(53);

    /// A registration that another replaced panicked while it was dropped.
    pub const REGISTRATION_DROP_PANICKED: Self = Self(54);

    /// A statement may have set `PRAGMA busy_timeout`, and what it set could not be read: waits for a transaction keep the time they had.
    pub const BUSY_TIMEOUT_NOT_READ: Self = Self(55);

    /// The first code of a background error; every later one is one too.
    const FIRST_BACKGROUND: u8 = 41;

    /// The error of this code alone.
    pub(crate) const fn error(self) -> GkSqliteError {
        GkSqliteError {
            cause: GkErrorCause::None,
            code: self,
        }
    }

    /// The error of this code, for the reason `cause`.
    pub(crate) const fn because(self, cause: GkErrorCause) -> GkSqliteError {
        GkSqliteError { cause, code: self }
    }
}

impl GkErrorCode for GkSqliteErrorCode {
    #[inline(always)]
    fn code(self) -> u8 {
        self.0
    }

    fn message(self) -> &'static str {
        // BRANCH: one arm per named constant
        match self {
            Self::SQLITE => "SQLite error",
            Self::WRITER_DEAD => "SQLite writer thread has disconnected or terminated",
            Self::USE_TRANSACTION_API => {
                "This method cannot run transaction control (BEGIN, COMMIT, END, ROLLBACK, SAVEPOINT, RELEASE); use execute or execute_batch"
            }
            Self::TIMEOUT => "Operation timed out",
            Self::NOT_AUTOCOMMIT => "Reader connection is unexpectedly not in autocommit mode",
            Self::INVALID_INPUT => "Invalid input",
            Self::TRANSACTION_ABORTED => {
                "The transaction was rolled back (idle longer than idle_transaction_timeout); send ROLLBACK or BEGIN to continue"
            }
            Self::JOURNAL_MODE_REFUSED => "The journal mode was refused",
            Self::WRITER_SPAWN => "The SQLite writer thread could not be started",
            Self::READ_NOT_RUN => {
                "The read was dropped by the pool it was handed to without being run (shut down, or refused)"
            }
            Self::UNKNOWN_PRAGMA => "SQLite does not know this pragma; check its spelling",
            Self::FILE_UNREADABLE => "The size of the database file could not be read",
            Self::IO => "I/O error",
            Self::PANIC_TRANSACTION_BODY => "a transaction closure panicked",
            Self::PANIC_CONNECTION_HOOK => "the connection hook panicked",
            Self::PANIC_FUTURE_POLLED_AGAIN => "a future was polled after it completed",
            Self::PANIC_THREAD_EXITING => "the calling thread is exiting",
            Self::PANIC_WRITER_START => "the writer thread panicked while starting",
            Self::PANIC_REGISTRATION => "a registration for every connection panicked on a reader",
            Self::PANIC_POOLED_READ => "a pooled read panicked",
            Self::PANIC_CONNECTION_CLOSURE => {
                "a closure on a connection panicked; what it had written may remain"
            }
            Self::PANIC_WRITER => "the writer thread caught a panic and goes on",
            Self::WRITER_DIED => "the writer thread ended in a panic",
            Self::WRITER_STATE_GONE => {
                "the writer's state was gone from its seat, and the writer stopped"
            }
            Self::ROLLBACK_FAILED => "the writer could not roll a transaction back",
            Self::TRANSACTION_NOT_ENDED => {
                "a dropped transaction guard could not end its transaction as asked"
            }
            Self::SAVEPOINT_NOT_ENDED => {
                "a dropped savepoint guard could not end its savepoint as asked"
            }
            Self::WRITE_NOT_UNDONE_ALONE => {
                "a failed write could not be undone on its own; its whole transaction was rolled back"
            }
            Self::TRANSACTION_LOST_UNTOLD => {
                "a transaction was rolled back, and its thread cannot be told"
            }
            Self::TRANSACTION_IDLE => {
                "a transaction was idle for longer than idle_transaction_timeout, and was rolled back"
            }
            Self::TRANSACTION_ABANDONED => {
                "a transaction was rolled back: the thread that held it has exited"
            }
            Self::WRITER_PANICKED => "the writer thread caught a panic and went on",
            Self::WAL_HOOK_FAILED => "the wal_hook returned an error; the commit stands",
            Self::CLOSE_PANICKED => "closing the database after a pooled read panicked",
            Self::CLOSURE_DROP_PANICKED => {
                "a closure that was not run panicked while it was dropped"
            }
            Self::REGISTRATION_DROP_PANICKED => {
                "a replaced registration panicked while it was dropped"
            }
            Self::BUSY_TIMEOUT_NOT_READ => {
                "the busy_timeout a statement set could not be read back"
            }
            _ => "unknown error",
        }
    }
}

impl fmt::Debug for GkSqliteErrorCode {
    /// The constant's name: what to look for in the source.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            Self::SQLITE => "SQLITE",
            Self::WRITER_DEAD => "WRITER_DEAD",
            Self::USE_TRANSACTION_API => "USE_TRANSACTION_API",
            Self::TIMEOUT => "TIMEOUT",
            Self::NOT_AUTOCOMMIT => "NOT_AUTOCOMMIT",
            Self::INVALID_INPUT => "INVALID_INPUT",
            Self::TRANSACTION_ABORTED => "TRANSACTION_ABORTED",
            Self::JOURNAL_MODE_REFUSED => "JOURNAL_MODE_REFUSED",
            Self::WRITER_SPAWN => "WRITER_SPAWN",
            Self::READ_NOT_RUN => "READ_NOT_RUN",
            Self::UNKNOWN_PRAGMA => "UNKNOWN_PRAGMA",
            Self::FILE_UNREADABLE => "FILE_UNREADABLE",
            Self::IO => "IO",
            Self::PANIC_TRANSACTION_BODY => "PANIC_TRANSACTION_BODY",
            Self::PANIC_CONNECTION_HOOK => "PANIC_CONNECTION_HOOK",
            Self::PANIC_FUTURE_POLLED_AGAIN => "PANIC_FUTURE_POLLED_AGAIN",
            Self::PANIC_THREAD_EXITING => "PANIC_THREAD_EXITING",
            Self::PANIC_WRITER_START => "PANIC_WRITER_START",
            Self::PANIC_REGISTRATION => "PANIC_REGISTRATION",
            Self::PANIC_POOLED_READ => "PANIC_POOLED_READ",
            Self::PANIC_CONNECTION_CLOSURE => "PANIC_CONNECTION_CLOSURE",
            Self::PANIC_WRITER => "PANIC_WRITER",
            Self::WRITER_DIED => "WRITER_DIED",
            Self::WRITER_STATE_GONE => "WRITER_STATE_GONE",
            Self::ROLLBACK_FAILED => "ROLLBACK_FAILED",
            Self::TRANSACTION_NOT_ENDED => "TRANSACTION_NOT_ENDED",
            Self::SAVEPOINT_NOT_ENDED => "SAVEPOINT_NOT_ENDED",
            Self::WRITE_NOT_UNDONE_ALONE => "WRITE_NOT_UNDONE_ALONE",
            Self::TRANSACTION_LOST_UNTOLD => "TRANSACTION_LOST_UNTOLD",
            Self::TRANSACTION_IDLE => "TRANSACTION_IDLE",
            Self::TRANSACTION_ABANDONED => "TRANSACTION_ABANDONED",
            Self::WRITER_PANICKED => "WRITER_PANICKED",
            Self::WAL_HOOK_FAILED => "WAL_HOOK_FAILED",
            Self::CLOSE_PANICKED => "CLOSE_PANICKED",
            Self::CLOSURE_DROP_PANICKED => "CLOSURE_DROP_PANICKED",
            Self::REGISTRATION_DROP_PANICKED => "REGISTRATION_DROP_PANICKED",
            Self::BUSY_TIMEOUT_NOT_READ => "BUSY_TIMEOUT_NOT_READ",
            _ => "UNKNOWN",
        })
    }
}

impl fmt::Display for GkSqliteErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl Error for GkSqliteErrorCode {}

impl From<GkSqliteErrorCode> for GkSqliteError {
    fn from(code: GkSqliteErrorCode) -> Self {
        code.error()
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
                || report.error.code == GkSqliteErrorCode::TRANSACTION_ABANDONED
                || report.error.code == GkSqliteErrorCode::TRANSACTION_LOST_UNTOLD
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
    fn take(&self) -> Option<GkSqliteError> {
        self.take_first(|_| true)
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

impl GkSqliteError {
    /// An argument or a configuration the crate refuses.
    pub(crate) const fn invalid(why: &'static str) -> Self {
        GkSqliteErrorCode::INVALID_INPUT.because(GkErrorCause::Text(why))
    }

    /// Whether this is SQLite's answer about a savepoint it does not have.
    pub(crate) fn is_no_savepoint(&self) -> bool {
        matches!(&self.cause, GkErrorCause::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message)))
            if message.starts_with(NO_SUCH_SAVEPOINT_PREFIX))
    }
}

impl GkErrorOrigin for GkSqliteError {
    fn is_background(&self) -> bool {
        self.code.0 >= GkSqliteErrorCode::FIRST_BACKGROUND
    }
}

impl fmt::Display for GkSqliteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_background() {
            f.write_str("An earlier failure, which no call had returned: ")?;
        }
        f.write_str(self.code.message())?;
        let cause: &dyn fmt::Display = match &self.cause {
            GkErrorCause::None => return Ok(()),
            GkErrorCause::Text(text) => text,
            GkErrorCause::Message(text) => text,
            GkErrorCause::Code(code) => code,
            GkErrorCause::Sqlite(e) => e,
            GkErrorCause::Io(e) => e,
        };
        f.write_str(constants::COLON_SPACE)?;
        cause.fmt(f)
    }
}

impl Error for GkSqliteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.cause {
            GkErrorCause::None | GkErrorCause::Text(_) | GkErrorCause::Message(_) => None,
            GkErrorCause::Code(code) => Some(code),
            GkErrorCause::Sqlite(e) => Some(e),
            GkErrorCause::Io(e) => Some(e),
        }
    }
}

impl From<rusqlite::Error> for GkSqliteError {
    /// Every error of SQLite's goes through here: `SQLITE_BUSY`, which the writer thread exists to keep from callers,
    /// becomes [`TIMEOUT`](GkSqliteErrorCode::TIMEOUT).
    fn from(err: rusqlite::Error) -> Self {
        match &err {
            rusqlite::Error::SqliteFailure(failure, _)
                if failure.code == rusqlite::ErrorCode::DatabaseBusy =>
            {
                GkSqliteErrorCode::TIMEOUT.error()
            }
            _ => GkSqliteErrorCode::SQLITE.because(GkErrorCause::Sqlite(err)),
        }
    }
}

impl From<GkSqliteError> for GkErrorCause {
    /// SQLite's own error where there is one, the code where that is all there is, else the whole error (only this last
    /// allocates).
    fn from(error: GkSqliteError) -> Self {
        match error {
            GkSqliteError {
                code: GkSqliteErrorCode::SQLITE,
                cause,
            } => cause,
            GkSqliteError {
                code,
                cause: GkErrorCause::None,
            } => Self::Code(code),
            error => Self::Io(error.into()),
        }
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

// ============================================================================
// Conversion From And To Std's Error
// ============================================================================

impl From<io::Error> for GkSqliteError {
    /// For a closure that uses std beside SQLite. An error of this crate's that had become one of std's is itself again.
    fn from(error: io::Error) -> Self {
        match error.downcast::<Self>() {
            Ok(own) => own,
            Err(error) => GkSqliteErrorCode::IO.because(GkErrorCause::Io(error)),
        }
    }
}

impl From<GkSqliteError> for io::Error {
    /// For a caller that speaks `io::Result`. The kind says what sort of failure it is; the error itself is inside, with its
    /// message and its cause (`get_ref`, `downcast`).
    #[cold]
    fn from(error: GkSqliteError) -> Self {
        io::Error::new(kind_of(error.code, &error.cause), error)
    }
}

fn kind_of(code: GkSqliteErrorCode, cause: &GkErrorCause) -> ErrorKind {
    match code {
        GkSqliteErrorCode::WRITER_DEAD | GkSqliteErrorCode::READ_NOT_RUN => ErrorKind::NotConnected,
        GkSqliteErrorCode::TIMEOUT => ErrorKind::TimedOut,
        GkSqliteErrorCode::USE_TRANSACTION_API
        | GkSqliteErrorCode::NOT_AUTOCOMMIT
        | GkSqliteErrorCode::INVALID_INPUT
        | GkSqliteErrorCode::UNKNOWN_PRAGMA => ErrorKind::InvalidInput,
        GkSqliteErrorCode::TRANSACTION_ABORTED => ErrorKind::ConnectionAborted,
        GkSqliteErrorCode::JOURNAL_MODE_REFUSED => ErrorKind::Unsupported,
        // BRANCH: SQLite's, the system's or a background error: as the cause
        _ => match cause {
            GkErrorCause::Sqlite(e) => sqlite_kind(e),
            GkErrorCause::Io(e) => e.kind(),
            GkErrorCause::Code(code) => kind_of(*code, &GkErrorCause::None),
            GkErrorCause::None | GkErrorCause::Text(_) | GkErrorCause::Message(_) => {
                ErrorKind::Other
            }
        },
    }
}

// The errors that are a number become a kind alone, which allocates nothing.

impl From<GkPragmaError> for io::Error {
    fn from(_: GkPragmaError) -> Self {
        ErrorKind::InvalidInput.into()
    }
}

impl From<GkReplyError> for io::Error {
    fn from(error: GkReplyError) -> Self {
        // BRANCH: the deadline, a panic, or a sender that is gone
        match error {
            GkReplyError::TIMEOUT => ErrorKind::TimedOut.into(),
            GkReplyError::PANICKED => ErrorKind::Other.into(),
            _ => ErrorKind::NotConnected.into(),
        }
    }
}

impl From<GkQueueError> for io::Error {
    fn from(error: GkQueueError) -> Self {
        match error {
            GkQueueError::TIMEOUT => ErrorKind::TimedOut.into(),
            GkQueueError::OUT_OF_MEMORY => ErrorKind::OutOfMemory.into(),
            GkQueueError::INVALID_CONFIG => ErrorKind::InvalidInput.into(),
            _ => ErrorKind::NotConnected.into(),
        }
    }
}
