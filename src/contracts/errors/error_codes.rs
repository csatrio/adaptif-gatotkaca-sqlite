//! The table of errors: every code of SQLite's and of the crate's, an `i32`, with its name, its kind and its message.

// ============================================================================
// Import Definition
// ============================================================================

use std::{error::Error, fmt, io::ErrorKind};

// ============================================================================
// Type Definition
// ============================================================================

/// What went wrong: a number, with a name, a fixed message ([`GkErrorCode`](crate::GkErrorCode)) and a kind of std's. SQLite's
/// own codes are here as they are, the extended ones too (`SQLITE_CONSTRAINT_UNIQUE` is 2067, as in `rusqlite::ffi`); the
/// crate's are the constants below, all negative, so that no number means two things.
///
/// [`GkErrorInfo::error_code`](crate::GkErrorInfo::error_code) reads it from an error.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkSqliteErrorCode(pub(crate) i32);

// ============================================================================
// Contract Definition
// ============================================================================

/// An error that is a number, with a fixed message.
pub trait GkErrorCode {
    /// The number. No two errors of the crate have the same, and none has one of SQLite's.
    fn code(self) -> i32;

    /// A static, human readable description of the error.
    fn message(self) -> &'static str;
}

// ============================================================================
// Table Definition
// ============================================================================

/// What a `std::io::Error` of one code is made of. That error itself cannot be kept: it has no copy, and std makes none with
/// a message in a constant.
pub(crate) struct GkErrorRow {
    pub(crate) name: &'static str,
    pub(crate) message: &'static str,
    pub(crate) code: i32,
    pub(crate) kind: ErrorKind,
}

/// Makes a table, one row to a line.
macro_rules! rows {
    ($($name:ident = $code:literal, $kind:ident, $message:literal;)*) => {
        [$(GkErrorRow {
            name: stringify!($name),
            message: $message,
            code: $code,
            kind: ErrorKind::$kind,
        }),*]
    };
}

/// The crate's own codes: a constant and a row for each.
macro_rules! own_codes {
    ($($(#[$doc:meta])* $name:ident = $code:literal, $kind:ident, $message:literal;)*) => {
        impl GkSqliteErrorCode {
            $($(#[$doc])* pub const $name: Self = Self($code);)*
        }

        const OWN: &[GkErrorRow] = &rows! { $($name = $code, $kind, $message;)* };
    };
}

/// SQLite's result codes, the extended ones too, and what `sqlite3_errstr` says of each, where it has words. A code a newer SQLite adds is taken
/// for its primary one.
///
/// The kinds: `Other` where std has none that fits. So is an interrupted statement: `Interrupted` tells a reader to try again.
const SQLITE: &[GkErrorRow] = &rows! {
    SQLITE_ERROR = 1, Other, "SQL logic error";
    SQLITE_INTERNAL = 2, Other, "unknown error";
    SQLITE_PERM = 3, PermissionDenied, "access permission denied";
    SQLITE_ABORT = 4, Other, "query aborted";
    SQLITE_BUSY = 5, ResourceBusy, "database is locked";
    SQLITE_LOCKED = 6, ResourceBusy, "database table is locked";
    SQLITE_NOMEM = 7, OutOfMemory, "out of memory";
    SQLITE_READONLY = 8, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_INTERRUPT = 9, Other, "interrupted";
    SQLITE_IOERR = 10, Other, "disk I/O error";
    SQLITE_CORRUPT = 11, InvalidData, "database disk image is malformed";
    SQLITE_NOTFOUND = 12, Other, "unknown operation";
    SQLITE_FULL = 13, StorageFull, "database or disk is full";
    SQLITE_CANTOPEN = 14, Other, "unable to open database file";
    SQLITE_PROTOCOL = 15, Other, "locking protocol";
    SQLITE_EMPTY = 16, Other, "unknown error";
    SQLITE_SCHEMA = 17, Other, "database schema has changed";
    SQLITE_TOOBIG = 18, Other, "string or blob too big";
    SQLITE_CONSTRAINT = 19, Other, "constraint failed";
    SQLITE_MISMATCH = 20, Other, "datatype mismatch";
    SQLITE_MISUSE = 21, InvalidInput, "bad parameter or other API misuse";
    SQLITE_NOLFS = 22, Unsupported, "large file support is disabled";
    SQLITE_AUTH = 23, PermissionDenied, "authorization denied";
    SQLITE_FORMAT = 24, Other, "unknown error";
    SQLITE_RANGE = 25, InvalidInput, "column index out of range";
    SQLITE_NOTADB = 26, InvalidData, "file is not a database";
    SQLITE_NOTICE = 27, Other, "notification message";
    SQLITE_WARNING = 28, Other, "warning message";
    SQLITE_MOVED = 29, Other, "unknown error";
    SQLITE_ROW = 100, Other, "another row available";
    SQLITE_DONE = 101, Other, "no more rows available";
    SQLITE_ERROR_MISSING_COLLSEQ = 257, Other, "SQL logic error";
    SQLITE_BUSY_RECOVERY = 261, ResourceBusy, "database is locked";
    SQLITE_LOCKED_SHAREDCACHE = 262, ResourceBusy, "database table is locked";
    SQLITE_READONLY_RECOVERY = 264, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_READ = 266, Other, "disk I/O error";
    SQLITE_CORRUPT_VTAB = 267, InvalidData, "database disk image is malformed";
    SQLITE_CANTOPEN_NOTEMPDIR = 270, Other, "unable to open database file";
    SQLITE_CONSTRAINT_CHECK = 275, Other, "constraint failed";
    SQLITE_AUTH_USER = 279, PermissionDenied, "authorization denied";
    SQLITE_NOTICE_RECOVER_WAL = 283, Other, "notification message";
    SQLITE_WARNING_AUTOINDEX = 284, Other, "warning message";
    SQLITE_ERROR_RETRY = 513, Other, "SQL logic error";
    SQLITE_ABORT_ROLLBACK = 516, Other, "abort due to ROLLBACK";
    SQLITE_BUSY_SNAPSHOT = 517, ResourceBusy, "database is locked";
    SQLITE_LOCKED_VTAB = 518, ResourceBusy, "database table is locked";
    SQLITE_READONLY_CANTLOCK = 520, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_SHORT_READ = 522, Other, "disk I/O error";
    SQLITE_CORRUPT_SEQUENCE = 523, InvalidData, "database disk image is malformed";
    SQLITE_CANTOPEN_ISDIR = 526, Other, "unable to open database file";
    SQLITE_CONSTRAINT_COMMITHOOK = 531, Other, "constraint failed";
    SQLITE_NOTICE_RECOVER_ROLLBACK = 539, Other, "notification message";
    SQLITE_ERROR_SNAPSHOT = 769, Other, "SQL logic error";
    SQLITE_BUSY_TIMEOUT = 773, ResourceBusy, "database is locked";
    SQLITE_READONLY_ROLLBACK = 776, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_WRITE = 778, Other, "disk I/O error";
    SQLITE_CORRUPT_INDEX = 779, InvalidData, "database disk image is malformed";
    SQLITE_CANTOPEN_FULLPATH = 782, Other, "unable to open database file";
    SQLITE_CONSTRAINT_FOREIGNKEY = 787, Other, "constraint failed";
    SQLITE_NOTICE_RBU = 795, Other, "notification message";
    SQLITE_ERROR_RESERVESIZE = 1025, Other, "SQL logic error";
    SQLITE_READONLY_DBMOVED = 1032, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_FSYNC = 1034, Other, "disk I/O error";
    SQLITE_CANTOPEN_CONVPATH = 1038, Other, "unable to open database file";
    SQLITE_CONSTRAINT_FUNCTION = 1043, Other, "constraint failed";
    SQLITE_ERROR_KEY = 1281, Other, "SQL logic error";
    SQLITE_READONLY_CANTINIT = 1288, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_DIR_FSYNC = 1290, Other, "disk I/O error";
    SQLITE_CANTOPEN_DIRTYWAL = 1294, Other, "unable to open database file";
    SQLITE_CONSTRAINT_NOTNULL = 1299, Other, "constraint failed";
    SQLITE_ERROR_UNABLE = 1537, Other, "SQL logic error";
    SQLITE_READONLY_DIRECTORY = 1544, ReadOnlyFilesystem, "attempt to write a readonly database";
    SQLITE_IOERR_TRUNCATE = 1546, Other, "disk I/O error";
    SQLITE_CANTOPEN_SYMLINK = 1550, Other, "unable to open database file";
    SQLITE_CONSTRAINT_PRIMARYKEY = 1555, AlreadyExists, "constraint failed";
    SQLITE_IOERR_FSTAT = 1802, Other, "disk I/O error";
    SQLITE_CONSTRAINT_TRIGGER = 1811, Other, "constraint failed";
    SQLITE_IOERR_UNLOCK = 2058, Other, "disk I/O error";
    SQLITE_CONSTRAINT_UNIQUE = 2067, AlreadyExists, "constraint failed";
    SQLITE_IOERR_RDLOCK = 2314, Other, "disk I/O error";
    SQLITE_CONSTRAINT_VTAB = 2323, Other, "constraint failed";
    SQLITE_IOERR_DELETE = 2570, Other, "disk I/O error";
    SQLITE_CONSTRAINT_ROWID = 2579, AlreadyExists, "constraint failed";
    SQLITE_IOERR_BLOCKED = 2826, Other, "disk I/O error";
    SQLITE_CONSTRAINT_PINNED = 2835, Other, "constraint failed";
    SQLITE_IOERR_NOMEM = 3082, OutOfMemory, "disk I/O error";
    SQLITE_CONSTRAINT_DATATYPE = 3091, Other, "constraint failed";
    SQLITE_IOERR_ACCESS = 3338, Other, "disk I/O error";
    SQLITE_IOERR_CHECKRESERVEDLOCK = 3594, Other, "disk I/O error";
    SQLITE_IOERR_LOCK = 3850, Other, "disk I/O error";
    SQLITE_IOERR_CLOSE = 4106, Other, "disk I/O error";
    SQLITE_IOERR_DIR_CLOSE = 4362, Other, "disk I/O error";
    SQLITE_IOERR_SHMOPEN = 4618, Other, "disk I/O error";
    SQLITE_IOERR_SHMSIZE = 4874, Other, "disk I/O error";
    SQLITE_IOERR_SHMLOCK = 5130, Other, "disk I/O error";
    SQLITE_IOERR_SHMMAP = 5386, Other, "disk I/O error";
    SQLITE_IOERR_SEEK = 5642, Other, "disk I/O error";
    SQLITE_IOERR_DELETE_NOENT = 5898, Other, "disk I/O error";
    SQLITE_IOERR_MMAP = 6154, Other, "disk I/O error";
    SQLITE_IOERR_GETTEMPPATH = 6410, Other, "disk I/O error";
    SQLITE_IOERR_CONVPATH = 6666, Other, "disk I/O error";
    SQLITE_IOERR_VNODE = 6922, Other, "disk I/O error";
    SQLITE_IOERR_AUTH = 7178, Other, "disk I/O error";
    SQLITE_IOERR_BEGIN_ATOMIC = 7434, Other, "disk I/O error";
    SQLITE_IOERR_COMMIT_ATOMIC = 7690, Other, "disk I/O error";
    SQLITE_IOERR_ROLLBACK_ATOMIC = 7946, Other, "disk I/O error";
    SQLITE_IOERR_DATA = 8202, Other, "disk I/O error";
    SQLITE_IOERR_CORRUPTFS = 8458, Other, "disk I/O error";
    SQLITE_IOERR_IN_PAGE = 8714, Other, "disk I/O error";
    SQLITE_IOERR_BADKEY = 8970, Other, "disk I/O error";
    SQLITE_IOERR_CODEC = 9226, Other, "disk I/O error";
};

// Negative, as no code of SQLite's is. A number is never given to another error.
own_codes! {
    /// An error of rusqlite's that has no number of SQLite's: a column of another type, a wrong count of parameters. The error
    /// itself says which.
    RUSQLITE = -1, Other, "rusqlite error";
    /// The writer has stopped.
    WRITER_DEAD = -2, NotConnected, "SQLite writer thread has disconnected or terminated";
    /// `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or `RELEASE` was given to a method that cannot run it: use
    /// `execute` or `execute_batch`.
    USE_TRANSACTION_API = -3, InvalidInput, "This method cannot run transaction control (BEGIN, COMMIT, END, ROLLBACK, SAVEPOINT, RELEASE); use execute or execute_batch";
    /// A wait for another's transaction or file lock lasted longer than `busy_timeout`. SQLite's own `SQLITE_BUSY` is
    /// never handed to a caller: it is this.
    TIMEOUT = -4, TimedOut, "Operation timed out";
    /// A read left a transaction open on the reader; it was rolled back.
    NOT_AUTOCOMMIT = -5, InvalidInput, "Reader connection is unexpectedly not in autocommit mode";
    /// An argument or a configuration the crate refuses: the cause says why.
    INVALID_INPUT = -6, InvalidInput, "Invalid input";
    /// The transaction this thread opened was rolled back without its asking: it went unused for longer than
    /// `idle_transaction_timeout`, when one is set. Send `ROLLBACK` (or `BEGIN`) to go on.
    TRANSACTION_ABORTED = -7, ConnectionAborted, "The transaction was rolled back (idle longer than idle_transaction_timeout); send ROLLBACK or BEGIN to continue";
    /// SQLite would not set the journal mode the pragmas ask for (the writer's, or the readers' if they set one), and
    /// kept another: `WAL` on an in-memory database, which has no file to keep a log beside, or on a filesystem
    /// without shared memory. The cause names both, and says why and what to do.
    JOURNAL_MODE_REFUSED = -8, Unsupported, "The journal mode was refused";
    /// The operating system would not start the writer thread (too many threads, no memory for its stack): the cause.
    WRITER_SPAWN = -9, Other, "The SQLite writer thread could not be started";
    /// A read handed to a `GkDbAsyncRead` was dropped without being run: the pool was shut down, or refused it.
    READ_NOT_RUN = -10, NotConnected, "The read was dropped by the pool it was handed to without being run (shut down, or refused)";
    /// An extra pragma SQLite does not know: it would ignore it without a word. The cause has its name.
    UNKNOWN_PRAGMA = -11, InvalidInput, "SQLite does not know this pragma; check its spelling";
    /// The size of the database file could not be read, which `open` needs to size its memory: the cause.
    FILE_UNREADABLE = -12, Other, "The size of the database file could not be read";
    /// An error of std's that a closure of the application's returned.
    IO = -13, Other, "I/O error";
    /// The query returned no row: see [`optional`](crate::GkOptionalExtension::optional).
    NO_ROWS = -14, NotFound, "Query returned no rows";
    /// The query returned more than the one row asked for.
    MORE_THAN_ONE_ROW = -15, Other, "Query returned more than one row";
    /// The writer still holds a failed transaction it could not roll back, and runs nothing until it can.
    ROLLBACK_REFUSED = -16, Other, "the writer could not roll back a failed transaction (an authorizer or a progress handler refused its ROLLBACK), and runs nothing until it can";
    /// A column's name is not UTF-8.
    COLUMN_NAME_NOT_UTF8 = -17, InvalidData, "a column name is not UTF-8";

    // A panic, caught where it happened. Its message is the cause.

    /// A `transaction` closure panicked. Its writes were rolled back.
    PANIC_TRANSACTION_BODY = -21, Other, "a transaction closure panicked";
    /// The `on_connection_open` hook panicked. The connection was closed.
    PANIC_CONNECTION_HOOK = -22, Other, "the connection hook panicked";
    /// A `GkSqliteFuture` was polled after it had completed.
    PANIC_FUTURE_POLLED_AGAIN = -23, Other, "a future was polled after it completed";
    /// The calling thread is exiting and its thread-local readers are gone.
    PANIC_THREAD_EXITING = -24, Other, "the calling thread is exiting";
    /// The writer thread panicked before it opened the database.
    PANIC_WRITER_START = -25, Other, "the writer thread panicked while starting";
    /// A registration made with `apply_to_connections` (or a function, collation or hook registered at run time)
    /// panicked while a reader applied it.
    PANIC_REGISTRATION = -26, Other, "a registration for every connection panicked on a reader";
    /// A read run through a `GkDbAsyncRead` panicked on the thread that ran it.
    PANIC_POOLED_READ = -27, Other, "a pooled read panicked";
    /// A closure run on a connection (`writer_connection`, `apply_to_connections` and the methods built on them)
    /// panicked. It runs in no transaction of the crate's: what it had written may remain.
    PANIC_CONNECTION_CLOSURE = -28, Other, "a closure on a connection panicked; what it had written may remain";
    /// Something on the writer thread panicked that was none of the above. The writer caught it and goes on; the call
    /// it was running is lost, and a transaction open on the writer was rolled back.
    PANIC_WRITER = -29, Other, "the writer thread caught a panic and goes on";

    // What failed with no call to answer, from here to `LAST_BACKGROUND`. A later call returns it: see
    // `GkErrorInfo::is_background`.

    /// The writer thread ended in a panic: every later call answers `WRITER_DEAD`.
    WRITER_DIED = -41, Other, "the writer thread ended in a panic";
    /// The writer found its connection gone and stopped: every later call answers `WRITER_DEAD`.
    WRITER_STATE_GONE = -42, Other, "the writer's state was gone from its seat, and the writer stopped";
    /// The writer could not roll a transaction back, tried twice (an authorizer refused it). It runs nothing until it can.
    ROLLBACK_FAILED = -43, Other, "the writer could not roll a transaction back";
    /// A transaction guard that was dropped could not end its transaction as asked: with `DropBehavior::Commit`, its writes are
    /// lost.
    TRANSACTION_NOT_ENDED = -44, Other, "a dropped transaction guard could not end its transaction as asked";
    /// A savepoint guard that was dropped could not end its savepoint as asked: with `DropBehavior::Commit`, its writes are lost.
    SAVEPOINT_NOT_ENDED = -45, Other, "a dropped savepoint guard could not end its savepoint as asked";
    /// A write failed part of the way and could not be undone on its own, so the whole transaction was rolled back.
    WRITE_NOT_UNDONE_ALONE = -46, Other, "a failed write could not be undone on its own; its whole transaction was rolled back";
    /// A transaction was rolled back whose thread cannot be told: it has never used this database through `GkSqliteDb`.
    TRANSACTION_LOST_UNTOLD = -47, Other, "a transaction was rolled back, and its thread cannot be told";
    /// A transaction or session was rolled back for being idle longer than `idle_transaction_timeout`. Its holder is told too, if it comes back.
    TRANSACTION_IDLE = -48, Other, "a transaction was idle for longer than idle_transaction_timeout, and was rolled back";
    /// A transaction was rolled back because the thread that held it has exited.
    TRANSACTION_ABANDONED = -49, Other, "a transaction was rolled back: the thread that held it has exited";
    /// The writer caught a panic outside any closure and went on; an open transaction was rolled back.
    WRITER_PANICKED = -50, Other, "the writer thread caught a panic and went on";
    /// A `wal_hook` returned an error. The commit it ran after stands.
    WAL_HOOK_FAILED = -51, Other, "the wal_hook returned an error; the commit stands";
    /// The database closed on a pool's thread, after a read there, and something in it panicked. The read itself had worked.
    CLOSE_PANICKED = -52, Other, "closing the database after a pooled read panicked";
    /// A closure that was not run panicked while it was dropped.
    CLOSURE_DROP_PANICKED = -53, Other, "a closure that was not run panicked while it was dropped";
    /// A registration that another replaced panicked while it was dropped.
    REGISTRATION_DROP_PANICKED = -54, Other, "a replaced registration panicked while it was dropped";
    /// A statement may have set `PRAGMA busy_timeout`, and what it set could not be read: waits for a transaction keep the time they had.
    BUSY_TIMEOUT_NOT_READ = -55, Other, "the busy_timeout a statement set could not be read back";

    // Errors that never leave the crate as they are, or only from its queue: `GkPragmaError`, `GkReplyError`, `GkQueueError`.

    /// See [`GkPragmaError::INVALID_NAME`](crate::GkPragmaError::INVALID_NAME).
    PRAGMA_INVALID_NAME = -61, InvalidInput, "invalid pragma name";
    /// See [`GkPragmaError::INVALID_VALUE`](crate::GkPragmaError::INVALID_VALUE).
    PRAGMA_INVALID_VALUE = -62, InvalidInput, "invalid pragma value";
    /// See [`GkPragmaError::FORBIDDEN`](crate::GkPragmaError::FORBIDDEN).
    PRAGMA_FORBIDDEN = -63, InvalidInput, "pragma is configured through a typed field and cannot be an extra";
    /// See [`GkReplyError::DISCONNECTED`](crate::GkReplyError::DISCONNECTED).
    REPLY_DISCONNECTED = -71, NotConnected, "reply sender disconnected without sending a value";
    /// See [`GkReplyError::TIMEOUT`](crate::GkReplyError::TIMEOUT).
    REPLY_TIMEOUT = -72, TimedOut, "timed out waiting for the reply";
    /// See [`GkReplyError::PANICKED`](crate::GkReplyError::PANICKED).
    REPLY_PANICKED = -73, Other, "the reply was lost to a panic, which was caught";
    /// See [`GkQueueError::CLOSED`](crate::GkQueueError::CLOSED).
    QUEUE_CLOSED = -81, NotConnected, "the receiver is gone";
    /// See [`GkQueueError::DISCONNECTED`](crate::GkQueueError::DISCONNECTED).
    QUEUE_DISCONNECTED = -82, NotConnected, "every sender is gone and the queue is empty";
    /// See [`GkQueueError::TIMEOUT`](crate::GkQueueError::TIMEOUT).
    QUEUE_TIMEOUT = -83, TimedOut, "the receive timed out";
    /// See [`GkQueueError::OUT_OF_MEMORY`](crate::GkQueueError::OUT_OF_MEMORY).
    QUEUE_OUT_OF_MEMORY = -84, OutOfMemory, "the channel has no memory left";
    /// See [`GkQueueError::INVALID_CONFIG`](crate::GkQueueError::INVALID_CONFIG).
    QUEUE_INVALID_CONFIG = -85, InvalidInput, "invalid queue configuration";
}

/// For a number that is in no table.
const UNKNOWN: GkErrorRow = GkErrorRow {
    name: "UNKNOWN",
    message: "unknown error",
    code: 0,
    kind: ErrorKind::Other,
};

/// Whether every code of `table` has the sign of `sign`, and they go away from zero without a double: what the search needs,
/// and why no code of the crate's is one of SQLite's.
const fn in_order(table: &[GkErrorRow], sign: i32) -> bool {
    let (mut index, mut last) = (0, 0);
    while index < table.len() {
        let size = table[index].code * sign;
        if size <= last {
            return false;
        }
        last = size;
        index += 1;
    }
    true
}

const _: () = assert!(in_order(SQLITE, 1) && in_order(OWN, -1));

fn find(code: i32) -> Option<&'static GkErrorRow> {
    let table = if code < 0 { OWN } else { SQLITE };
    let row = table.binary_search_by_key(&code.unsigned_abs(), |row| row.code.unsigned_abs());
    row.ok().and_then(|index| table.get(index))
}

// ============================================================================
// Code Definition
// ============================================================================

const FIRST_BACKGROUND: i32 = GkSqliteErrorCode::WRITER_DIED.0;
const LAST_BACKGROUND: i32 = GkSqliteErrorCode::BUSY_TIMEOUT_NOT_READ.0;

impl GkSqliteErrorCode {
    pub(crate) fn row(self) -> &'static GkErrorRow {
        find(self.0)
            // BRANCH: an extended code newer than the table: its low byte is the primary one
            .or_else(|| (self.0 > 0).then(|| find(self.0 & 0xff)).flatten())
            .unwrap_or(&UNKNOWN)
    }

    pub(crate) const fn is_background(self) -> bool {
        LAST_BACKGROUND <= self.0 && self.0 <= FIRST_BACKGROUND
    }

    /// The code of an error of rusqlite's: SQLite's extended one where there is one.
    pub(crate) fn of(error: &rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::SqliteFailure(failure, _)
            | rusqlite::Error::SqlInputError { error: failure, .. } => {
                Self(failure.extended_code.get())
            }
            rusqlite::Error::QueryReturnedNoRows => Self::NO_ROWS,
            rusqlite::Error::QueryReturnedMoreThanOneRow => Self::MORE_THAN_ONE_ROW,
            _ => Self::RUSQLITE,
        }
    }
}

impl GkErrorCode for GkSqliteErrorCode {
    #[inline(always)]
    fn code(self) -> i32 {
        self.0
    }

    fn message(self) -> &'static str {
        self.row().message
    }
}

impl fmt::Debug for GkSqliteErrorCode {
    /// The constant's name, the crate's or SQLite's: what to look for in the source.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.row().name)
    }
}

impl fmt::Display for GkSqliteErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl Error for GkSqliteErrorCode {}
