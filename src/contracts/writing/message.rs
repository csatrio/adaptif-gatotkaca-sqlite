//! What the writer is sent.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkCount;
use crate::contracts::{
    GkCallerId, GkReplySender, GkSqliteError, GkSqliteParams, GkSqliteRows, GkSqliteWriteOutcome,
};
use crate::writer::GkInternal;
use rusqlite::{Connection, TransactionBehavior};
use std::borrow::Cow;
use std::sync::atomic::{AtomicU8, AtomicU64};

// ============================================================================
// Type Definition
// ============================================================================

/// A `cmd` of [`GkSqliteMsg::Control`]: commits the open batch, and answers with the settled sequence number.
pub const CTL_COMMIT: u32 = 1;
/// Turns autocommit mode on (`arg` 1) or off (0): see `GkSqliteConfig::autocommit_mode`.
pub const CTL_SET_AUTOCOMMIT: u32 = 2;
/// Sets the most writes one batch holds to `arg`, at least 1.
pub const CTL_SET_BATCH: u32 = 3;
/// Runs a passive WAL checkpoint.
pub const CTL_CHECKPOINT: u32 = 4;
/// Stops the writer after what is queued.
pub const CTL_SHUTDOWN: u32 = 5;
/// Turns batching on (`arg` 1) or off (0): see `GkSqliteConfig::autobatch`.
pub const CTL_SET_AUTOBATCH: u32 = 6;

/// Where the writer answers with the commit counter.
pub(crate) type GkCounterReply = GkReplySender<Result<u64, GkSqliteError>>;

/// The closure in a [`GkTransactionBody`].
pub(crate) type GkBodyFn = dyn FnOnce(&mut Connection) -> Result<(), GkSqliteError> + Send;

/// A write transaction body run on the writer thread.
pub struct GkTransactionBody(pub(crate) Box<GkBodyFn>);

/// A write, as the writer is sent it.
#[derive(Debug, Clone)]
pub enum GkSqliteWriteCommand {
    /// Single parameterized execution
    Execute {
        /// The statement.
        sql: Cow<'static, str>,
        /// Its parameters.
        params: GkSqliteParams,
    },
    /// Raw batch execution
    ExecuteBatch {
        /// The statement.
        sql: Cow<'static, str>,
    },
    /// One statement run for each row of parameters: all of them or none. Nothing runs without a row.
    ExecuteMany {
        /// The statement.
        sql: Cow<'static, str>,
        /// The parameters of each run, in order.
        rows: Vec<GkSqliteParams>,
    },
}

/// A query run on the writer.
#[derive(Debug, Clone)]
pub enum GkSqliteReadCommand {
    /// The first row only.
    QueryRow {
        /// The statement.
        sql: Cow<'static, str>,
        /// Its parameters.
        params: GkSqliteParams,
    },
    /// Every row.
    QueryAll {
        /// The statement.
        sql: Cow<'static, str>,
        /// Its parameters.
        params: GkSqliteParams,
    },
}

/// What to do with a savepoint, named by its unquoted name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GkSavepointAction {
    /// Opens it.
    Savepoint(String),
    /// Undoes what was done since it was opened; it stays open.
    RollbackTo(String),
    /// Ends it and keeps what was done since.
    Release(String),
}

/// A message to the writer thread, sent through its queue ([`GkWriterTx`](crate::GkWriterTx)).
pub enum GkSqliteMsg {
    /// Zero-allocation structured write task
    Write {
        /// Who sends it.
        caller: GkCallerId,
        /// The write.
        cmd: GkSqliteWriteCommand,
        /// Where the answer goes.
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteError>>,
    },
    /// A statement that returns rows and has to run on the writer
    ReadFallback {
        /// Who sends it.
        caller: GkCallerId,
        /// The query.
        cmd: GkSqliteReadCommand,
        /// Where the answer goes.
        reply: GkReplySender<Result<GkSqliteRows, GkSqliteError>>,
    },
    /// Programmatic transaction closure.
    /// STRICT REQUIREMENT: Closures MUST NOT perform external network/disk I/O
    /// or acquire synchronization locks, preventing worker thread stalls.
    TransactionClosure {
        /// Who sends it.
        caller: GkCallerId,
        /// What to run.
        closure: GkTransactionBody,
        /// Where the answer goes.
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteError>>,
    },
    /// Session transaction begin (leases writer thread for async transactions)
    BeginSession {
        /// Who sends it.
        caller: GkCallerId,
        /// `IMMEDIATE` for `begin_session`.
        behavior: TransactionBehavior,
        /// Where the answer goes.
        reply: GkCounterReply,
    },
    /// Session write command execution
    SessionExecute {
        /// The session, as `BeginSession` answered it.
        session_id: u64,
        /// The write.
        cmd: GkSqliteWriteCommand,
        /// Where the answer goes.
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteError>>,
    },
    /// Session query execution (runs on writer connection to see uncommitted writes). The reply says what it wrote,
    /// if it wrote (`INSERT ... RETURNING`).
    SessionQuery {
        /// The session, as `BeginSession` answered it.
        session_id: u64,
        /// The query.
        cmd: GkSqliteReadCommand,
        /// Where the answer goes.
        reply: GkReplySender<Result<GkSqliteRows, GkSqliteError>>,
    },
    /// Session savepoint operations (nested transactions)
    SessionSavepoint {
        /// The session, as `BeginSession` answered it.
        session_id: u64,
        /// What to do.
        action: GkSavepointAction,
        /// Where the answer goes.
        reply: GkReplySender<Result<(), GkSqliteError>>,
    },
    /// Session end (commit or rollback). Reply is optional for fire-and-forget on Drop.
    EndSession {
        /// The session, as `BeginSession` answered it.
        session_id: u64,
        /// Whether to commit; otherwise it is rolled back.
        commit: bool,
        /// Where the answer goes.
        reply: Option<GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteError>>>,
    },
    /// A closure on the writer's connection, outside any transaction but the caller's own: settings, registrations,
    /// a restore. It waits for a transaction another thread holds.
    Connection {
        /// Who sends it.
        caller: GkCallerId,
        /// What to run.
        closure: GkTransactionBody,
        /// Where the answer goes.
        reply: GkCounterReply,
        /// It only reads or changes settings of the connection (a registration, a limit, a counter): it runs at once,
        /// inside whatever transaction is open, and must touch no rows.
        setting: bool,
    },
    /// A command of the crate's own, which only it can build.
    Internal(GkInternalMsg),
    /// Low-overhead control command
    Control {
        /// One of the `CTL_*` numbers.
        cmd: u32,
        /// Its argument, 0 where it takes none.
        arg: u64,
        /// Where the answer goes.
        reply: Option<GkCounterReply>,
    },
}

/// A command only the crate sends: what it holds is private to the crate, so it cannot be built outside the crate.
pub struct GkInternalMsg(pub(crate) GkInternal);

/// Settles a session begun for a future that may be dropped before it is answered. Whichever side moves first decides:
/// the writer, once the session has started, marks it so; the future, when dropped, marks it abandoned. A session
/// started and then abandoned is the future's to end; one abandoned before it started is never begun, or is rolled
/// back by the writer at once.
pub(crate) struct GkBeginTicket {
    /// The session's id, once started.
    pub(crate) id: AtomicU64,
    pub(crate) refs: GkCount,
    pub(crate) state: AtomicU8,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// The body of a write transaction: a closure sent to the writer thread.
pub trait GkWriterBody: Sized {
    /// Stores `f`.
    fn new<F>(f: F) -> Self
    where
        F: FnOnce(&mut Connection) -> Result<(), GkSqliteError> + Send + 'static;

    /// Runs it on `conn`.
    fn call(self, conn: &mut Connection) -> Result<(), GkSqliteError>;
}
