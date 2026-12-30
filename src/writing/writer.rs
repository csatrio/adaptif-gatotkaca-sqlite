// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::error;
use crate::helpers::constants;
use crate::reader::{GkSlotRegistry, GkThreadSlot};
use crate::refcount::intrusive_refcount;
use crate::reply::{GkPooledReply, GkReplyReceiver, GkReplySender, reply_channel};
use crate::setup::GkSetupList;
use crate::{
    config::{GkConnectionOptions, GkSpinOptions},
    contain::contain,
    counter::{
        GkCompactStr, GkSqliteCommitCounter, GkSqliteParams, GkSqliteValue, GkSqliteWriteOutcome,
    },
    erased::erased_closure,
    error::{GkPanicError, GkSqliteErrorEnum},
    queue::{GkQueueError, GkWriterQueueConfig, GkWriterRx, GkWriterTx, writer_queue},
    router::{
        GkTxnVerb, batch_may_control_transactions, batch_may_create_private_schema,
        batch_needs_a_look, changes_by_text, creates_private_schema, is_deferred_begin,
        is_explicit_transaction_sql, may_change_journal_mode, may_defer_foreign_keys,
        may_set_busy_timeout, needs_autocommit, reads_writer_setting, runs_outside_a_transaction,
        savepoint_named, transaction_verb,
    },
    spin::{WRITER_WINDOW, wait_awake},
    sqlscan::{push_quoted_identifier, skip_blank},
    sqltext::GkSqlText,
    thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use adaptif_gatotkaca_utils::{Backoff, gk_allow_blocking};
use rusqlite::{
    Batch, CachedStatement, Connection, InterruptHandle, OpenFlags, Row, Statement,
    TransactionBehavior, fallible_iterator::FallibleIterator,
};
use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    fmt,
    ops::Deref,
    ptr::NonNull,
    sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering},
    thread::{JoinHandle, Thread},
    time::{Duration, Instant},
};

// ============================================================================
// Control Constants Definition
// ============================================================================

/// The statement that starts a transaction of `behavior`.
pub(crate) fn begin_sql(behavior: TransactionBehavior) -> &'static str {
    match behavior {
        // `Deferred` too: a transaction that reads and then writes can lose the write lock to another connection in
        // between, and SQLite answers that `SQLITE_BUSY` without waiting.
        TransactionBehavior::Deferred => constants::SQL_BEGIN_IMMEDIATE,
        TransactionBehavior::Exclusive => constants::SQL_BEGIN_EXCLUSIVE,
        // A future kind starts as the writer's own transactions do.
        _ => constants::SQL_BEGIN_IMMEDIATE,
    }
}

pub const CTL_COMMIT: u32 = 1;
pub const CTL_SET_AUTOCOMMIT: u32 = 2;
pub const CTL_SET_BATCH: u32 = 3;
pub const CTL_CHECKPOINT: u32 = 4;
pub const CTL_SHUTDOWN: u32 = 5;
/// Turns batching on (`arg` 1) or off (0): see `GkSqliteConfig::autobatch`.
pub const CTL_SET_AUTOBATCH: u32 = 6;
/// A command only the crate sends: its fields are private, so it cannot be built outside the crate.
pub struct GkInternalMsg(GkInternal);

enum GkInternal {
    /// Unlinks the slots of threads that exited (see `GkSlotRegistry`), and forgets those threads. Sent by a thread
    /// that finds some while the writer sleeps.
    Prune,
    /// Closes every thread's slot of the database, and with them their readers: the database is dropping. Crate-only:
    /// closing the slots of a database in use would take readers away from threads using them.
    CloseSlots(GkCounterReply),
    /// A session begun by a future, which may be dropped before it is answered: the ticket settles who ends it.
    BeginSession {
        caller: GkCallerId,
        behavior: TransactionBehavior,
        ticket: GkArc<GkBeginTicket>,
        reply: GkCounterReply,
    },
    /// Savepoints of a session whose guards were dropped unended: each is rolled back to and released, innermost
    /// first, before the message sent after this one. The first that fails stops the rest, as rusqlite's do.
    SessionUnwind {
        names: Vec<GkCompactStr>,
        session_id: u64,
    },
    /// The `commit` of an async savepoint guard: `RELEASE`, and when that fails, the undo the guard can no longer ask
    /// for. (A `RELEASE` sent through the session API is a plain one: `SessionSavepoint`.)
    GuardRelease {
        name: GkCompactStr,
        session_id: u64,
        reply: GkReplySender<Result<(), GkSqliteErrorEnum>>,
    },
}

impl GkInternalMsg {
    /// Begins a session for a future, settled through `ticket`.
    pub(crate) fn begin_session(
        caller: GkCallerId,
        behavior: TransactionBehavior,
        ticket: GkArc<GkBeginTicket>,
        reply: GkCounterReply,
    ) -> Self {
        Self(GkInternal::BeginSession {
            caller,
            behavior,
            ticket,
            reply,
        })
    }

    /// Releases the savepoint `name` of session `session_id` for a guard's `commit`: one that cannot be released is
    /// rolled back to, since the guard is gone and cannot be asked again.
    pub(crate) fn guard_release(
        session_id: u64,
        name: GkCompactStr,
        reply: GkReplySender<Result<(), GkSqliteErrorEnum>>,
    ) -> Self {
        Self(GkInternal::GuardRelease {
            name,
            session_id,
            reply,
        })
    }

    /// Undoes and releases the savepoints `names` (innermost first) of session `session_id`.
    pub(crate) fn session_unwind(session_id: u64, names: Vec<GkCompactStr>) -> Self {
        Self(GkInternal::SessionUnwind { names, session_id })
    }
}

/// Settles a session begun for a future that may be dropped before it is answered. Whichever side moves first decides:
/// the writer, once the session has started, marks it so; the future, when dropped, marks it abandoned. A session
/// started and then abandoned is the future's to end; one abandoned before it started is never begun, or is rolled
/// back by the writer at once.
pub(crate) struct GkBeginTicket {
    /// The session's id, once started.
    id: AtomicU64,
    refs: GkCount,
    state: AtomicU8,
}

intrusive_refcount!(GkBeginTicket);

const TICKET_WAITING: u8 = 0;
const TICKET_STARTED: u8 = 1;
const TICKET_ABANDONED: u8 = 2;

impl GkBeginTicket {
    pub(crate) fn new() -> GkArc<Self> {
        Self {
            id: AtomicU64::new(0),
            refs: GkCount::new(),
            state: AtomicU8::new(TICKET_WAITING),
        }
        .into_counted()
    }

    /// The future gives up on the session. `Some(id)`: it had started, and is now the caller's to end.
    pub(crate) fn abandon(&self) -> Option<u64> {
        // Acquire: the id stored before the writer marked it started.
        (self.state.swap(TICKET_ABANDONED, Ordering::AcqRel) == TICKET_STARTED)
            .then(|| self.id.load(Ordering::Relaxed))
    }

    fn abandoned(&self) -> bool {
        self.state.load(Ordering::Acquire) == TICKET_ABANDONED
    }

    /// The writer has started session `id`. `false`: the future gave up first, and the writer must end it.
    fn started(&self, id: u64) -> bool {
        self.id.store(id, Ordering::Relaxed);
        // Release: the id is seen by an `abandon` that sees the session started.
        self.state
            .compare_exchange(
                TICKET_WAITING,
                TICKET_STARTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

// ============================================================================
// Message & Command Definitions
// ============================================================================

/// The column names of one result set, shared by its rows as `GkArc<GkColumnNames>`.
pub struct GkColumnNames {
    names: Box<[GkCompactStr]>,
    refs: GkCount,
}

intrusive_refcount!(GkColumnNames);

impl GkColumns for GkColumnNames {
    fn new(names: Box<[GkCompactStr]>) -> GkArc<Self> {
        Self {
            refs: GkCount::new(),
            names,
        }
        .into_counted()
    }
}

impl Deref for GkColumnNames {
    type Target = [GkCompactStr];
    #[inline]
    fn deref(&self) -> &[GkCompactStr] {
        &self.names
    }
}

impl fmt::Debug for GkColumnNames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.names, f)
    }
}

/// What a statement run on the writer through `query_*` gave back: its rows, and, when it wrote (`INSERT ...
/// RETURNING`), what `execute` would have reported.
#[derive(Debug, Clone)]
pub struct GkSqliteRows {
    /// The write, as an `execute` of it reports it; `None` for a statement that only read.
    pub write: Option<GkSqliteWriteOutcome>,
    pub records: Vec<GkSqliteRowRecord>,
}

#[derive(Clone)]
pub struct GkSqliteRowRecord {
    pub values: Vec<GkSqliteValue>,
    pub column_names: GkArc<GkColumnNames>,
}

impl fmt::Debug for GkSqliteRowRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(constants::GK_SQLITE_ROW_RECORD)
            .field(constants::COLUMN_NAMES, &*self.column_names)
            .field(constants::VALUES, &self.values)
            .finish()
    }
}

erased_closure!(
    /// A write transaction body run on the writer thread.
    pub struct GkTransactionBody: FnOnce(conn: &mut Connection) -> Result<(), GkSqliteErrorEnum>
);

// The holder's own methods, which are the crate's, under the names of the contract.
impl GkWriterBody for GkTransactionBody {
    fn new<F>(f: F) -> Self
    where
        F: FnOnce(&mut Connection) -> Result<(), GkSqliteErrorEnum> + Send + 'static,
    {
        Self::new(f)
    }

    fn call(self, conn: &mut Connection) -> Result<(), GkSqliteErrorEnum> {
        self.call(conn)
    }
}

/// Where the writer reports the outcome of one write.
type GkWriteReply = GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>;
/// Where the writer returns the rows of one statement.
type GkRowsReply = GkReplySender<Result<GkSqliteRows, GkSqliteErrorEnum>>;
/// A session waiting for the writer: id, reply channel, time queued, the `BEGIN` it starts with, and the ticket of a
/// future that began it.
type GkPendingSession = (
    u64,
    GkCounterReply,
    Instant,
    &'static str,
    Option<GkArc<GkBeginTicket>>,
);

/// Identifies the thread a message comes from. A transaction opened with `BEGIN` or `SAVEPOINT` belongs to it, as it
/// would to a connection of its own.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkCallerId(u64);

impl GkCallerId {
    /// No thread: work that comes from no caller. It never holds a transaction.
    pub(crate) const NOBODY: Self = Self(0);

    /// The number.
    pub(crate) const fn raw(self) -> u64 {
        self.0
    }
}

impl GkCaller for GkCallerId {
    fn current() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        thread_local! {
            static ID: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
        }
        // A thread whose locals are gone gets a one-off id: it cannot hold a transaction across calls.
        Self(
            ID.try_with(|id| *id)
                .unwrap_or_else(|_| NEXT.fetch_add(1, Ordering::Relaxed)),
        )
    }
}

/// Who holds the writer while a transaction is open.
#[derive(Clone, Copy)]
enum GkHolder {
    /// A session, by its id.
    Session(u64),
    /// The thread that sent `BEGIN` or `SAVEPOINT`.
    Caller(GkCallerId),
}

/// Where the writer answers with the commit counter.
type GkCounterReply = GkReplySender<Result<u64, GkSqliteErrorEnum>>;

/// Work from one caller that may have to wait for a transaction to end.
enum GkJob {
    /// A write command.
    Command(GkSqliteWriteCommand, GkWriteReply),
    /// A transaction body.
    Closure(GkTransactionBody, GkWriteReply),
    /// A statement that returns rows (`INSERT ... RETURNING`, a read inside a transaction, some `PRAGMA`s).
    Rows(GkSqliteReadCommand, GkRowsReply),
    /// A checkpoint, which cannot run inside a transaction.
    Checkpoint(Option<GkCounterReply>),
    /// A closure on the writer's connection, outside any transaction but the caller's own.
    Connection(GkTransactionBody, GkCounterReply),
    /// A closure that only reads or changes settings of the connection: it runs at once, whatever transaction is open.
    Setting(GkTransactionBody, GkCounterReply),
}

impl GkJob {
    /// Answers with `error` without running.
    fn fail(self, error: GkSqliteErrorEnum) {
        match self {
            Self::Command(_, reply) => reply.send(Err(error)),
            Self::Closure(body, reply) => {
                discard(body);
                reply.send(Err(error));
            }
            Self::Rows(_, reply) => reply.send(Err(error)),
            Self::Checkpoint(reply) => {
                if let Some(reply) = reply {
                    reply.send(Err(error));
                }
            }
            Self::Connection(body, reply) | Self::Setting(body, reply) => {
                discard(body);
                reply.send(Err(error));
            }
        }
    }

    /// The transaction-control statement a command starts with.
    fn verb(&self) -> Option<GkTxnVerb> {
        match self {
            Self::Command(
                GkSqliteWriteCommand::Execute { sql, .. }
                | GkSqliteWriteCommand::ExecuteBatch { sql },
                _,
            ) => transaction_verb(sql),
            _ => None,
        }
    }
}

/// Whether a command runs as written, with no transaction of the writer's around it.
fn starts_outside_a_transaction(cmd: &GkSqliteWriteCommand) -> bool {
    match cmd {
        GkSqliteWriteCommand::Execute { sql, .. } | GkSqliteWriteCommand::ExecuteBatch { sql } => {
            runs_outside_a_transaction(sql)
        }
        GkSqliteWriteCommand::TransactionStatements { .. } => false,
    }
}

/// The text of a write; that of `execute_many` is one statement repeated, and sets no pragma.
fn write_text(cmd: &GkSqliteWriteCommand) -> &str {
    match cmd {
        GkSqliteWriteCommand::Execute { sql, .. } | GkSqliteWriteCommand::ExecuteBatch { sql } => {
            sql
        }
        GkSqliteWriteCommand::TransactionStatements { .. } => "",
    }
}

fn sql_of(cmd: &GkSqliteReadCommand) -> &str {
    let (GkSqliteReadCommand::QueryRow { sql, .. } | GkSqliteReadCommand::QueryAll { sql, .. }) =
        cmd;
    sql
}

/// Runs a transaction body. A panic in it stops here, so the writer thread lives on; the caller of this undoes what
/// the body wrote. (With `panic = "abort"` the process ends before this can act.)
/// `on_panic` says what the closure was, and so what the caller may assume of its writes.
fn run_body(
    body: GkTransactionBody,
    conn: &mut Connection,
    on_panic: GkPanicError,
) -> Result<(), GkSqliteErrorEnum> {
    contain(|| body.call(conn)).unwrap_or_else(|| {
        log::error!("SQLite: {}", on_panic.message());
        Err(GkSqliteErrorEnum::Panic(on_panic))
    })
}

/// Drops a body that will not run. What it captured may panic when dropped.
fn discard(body: GkTransactionBody) {
    if contain(|| drop(body)).is_none() {
        log::error!("{}", error::TRANSACTION_BODY_DROP_PANICKED);
    }
}

/// Non-autocommit mode: a batch open this long is committed even though more writes are queued.
const MAX_BATCH_AGE: Duration = Duration::from_millis(5);

#[derive(Debug, Clone)]
pub enum GkSqliteWriteCommand {
    /// Single parameterized execution
    Execute {
        sql: GkSqlText,
        params: GkSqliteParams,
    },
    /// Raw batch execution
    ExecuteBatch { sql: GkSqlText },
    /// Multi-statement batch transaction
    TransactionStatements {
        statements: Vec<(GkSqlText, GkSqliteParams)>,
    },
}

#[derive(Debug, Clone)]
pub enum GkSqliteReadCommand {
    QueryRow {
        sql: GkSqlText,
        params: GkSqliteParams,
    },
    QueryAll {
        sql: GkSqlText,
        params: GkSqliteParams,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GkSavepointAction {
    Savepoint(GkCompactStr),
    RollbackTo(GkCompactStr),
    Release(GkCompactStr),
}

pub enum GkSqliteMsg {
    /// Zero-allocation structured write task
    Write {
        caller: GkCallerId,
        cmd: GkSqliteWriteCommand,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// A statement that returns rows and has to run on the writer
    ReadFallback {
        caller: GkCallerId,
        cmd: GkSqliteReadCommand,
        reply: GkReplySender<Result<GkSqliteRows, GkSqliteErrorEnum>>,
    },
    /// Programmatic transaction closure.
    /// STRICT REQUIREMENT: Closures MUST NOT perform external network/disk I/O
    /// or acquire synchronization locks, preventing worker thread stalls.
    TransactionClosure {
        caller: GkCallerId,
        closure: GkTransactionBody,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// Session transaction begin (leases writer thread for async transactions)
    BeginSession {
        caller: GkCallerId,
        /// `IMMEDIATE` for `begin_session`.
        behavior: TransactionBehavior,
        reply: GkCounterReply,
    },
    /// Session write command execution
    SessionExecute {
        session_id: u64,
        cmd: GkSqliteWriteCommand,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// Session query execution (runs on writer connection to see uncommitted writes). The reply says what it wrote,
    /// if it wrote (`INSERT ... RETURNING`).
    SessionQuery {
        session_id: u64,
        cmd: GkSqliteReadCommand,
        reply: GkReplySender<Result<GkSqliteRows, GkSqliteErrorEnum>>,
    },
    /// Session savepoint operations (nested transactions)
    SessionSavepoint {
        session_id: u64,
        action: GkSavepointAction,
        reply: GkReplySender<Result<(), GkSqliteErrorEnum>>,
    },
    /// Session end (commit or rollback). Reply is optional for fire-and-forget on Drop.
    EndSession {
        session_id: u64,
        commit: bool,
        reply: Option<GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>>,
    },
    /// A closure on the writer's connection, outside any transaction but the caller's own: settings, registrations,
    /// a restore. It waits for a transaction another thread holds.
    Connection {
        caller: GkCallerId,
        closure: GkTransactionBody,
        reply: GkCounterReply,
        /// It only reads or changes settings of the connection (a registration, a limit, a counter): it runs at once,
        /// inside whatever transaction is open, and must touch no rows.
        setting: bool,
    },
    /// A command of the crate's own, which only it can build.
    Internal(GkInternalMsg),
    /// Low-overhead control command
    Control {
        cmd: u32,
        arg: u64,
        reply: Option<GkCounterReply>,
    },
}

// ============================================================================
// Writer Worker Thread
// ============================================================================

/// What the writer thread publishes for the handle to read, and the one setting the handle publishes for it.
pub(crate) struct GkWriterFlags {
    /// The [`GkCallerId`] holding a transaction, or 0.
    holder: AtomicU64,
    /// `busy_timeout` in nanoseconds: how long queued work may wait behind a held transaction. Stored on the writer
    /// thread alone, by the registration that sets it.
    busy_timeout: AtomicU64,
    refs: GkCount,
    /// How many threads have a transaction that was rolled back without their asking and have not been told yet.
    lost: AtomicU32,
    /// Autocommit mode: 1 on, 0 off.
    autocommit: AtomicU8,
    /// Whether writes of different callers may share a transaction: 1 yes, 0 no.
    autobatch: AtomicU8,
    /// 1 once the writer connection may hold an attached database or a temporary object, which readers lack.
    private_schema: AtomicU8,
    /// 1 while the database is in WAL: a commit then waits for no reader.
    wal: AtomicU8,
}

intrusive_refcount!(GkWriterFlags);

impl GkWriterFlags {
    pub(crate) fn set_busy_timeout(&self, timeout: Duration) {
        // Fits: `check_busy_timeout` allows no more than `i32::MAX` milliseconds.
        let nanos = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        self.busy_timeout.store(nanos, Ordering::Relaxed);
    }

    fn busy_timeout(&self) -> Duration {
        Duration::from_nanos(self.busy_timeout.load(Ordering::Relaxed))
    }
}

// Who holds the writer's state (`GkWriterSeat::owner`).
/// The writer thread, working or about to.
const SEAT_WRITER: u8 = 0;
/// Nobody: the writer thread sleeps with nothing to do, and a calling thread may take the seat.
const SEAT_IDLE: u8 = 1;
/// A calling thread, running one statement as rusqlite would.
const SEAT_CALLER: u8 = 2;
/// The writer has stopped; nobody takes the seat again.
const SEAT_CLOSED: u8 = 3;
/// A calling thread holds it, and the writer thread sleeps until that thread hands it back.
const SEAT_AWAITED: u8 = 4;

/// The writer's state and connection, lent to a calling thread while the writer thread sleeps with nothing to do. A
/// write then runs on the caller's thread, as with rusqlite, instead of travelling to the writer thread and back: two
/// wake-ups saved, which on a busy machine cost more than the statement.
///
/// `owner` says who may touch `writer`: only the thread that set it to [`SEAT_WRITER`] or [`SEAT_CALLER`].
struct GkWriterSeat {
    writer: UnsafeCell<Option<GkWriter>>,
    /// The writer thread, for a caller to wake. Written once, by `install`, before the first `lend`.
    thread: UnsafeCell<Option<Thread>>,
    refs: GkCount,
    owner: AtomicU8,
}

intrusive_refcount!(GkWriterSeat);

// SAFETY: `writer` is touched only by the thread that holds the seat. The writer thread holds it from `new` until it
// lends it, and again once `reclaim` has won it back; a caller holds it from a won `try_claim` until its guard drops.
// Each hand-over is a `Release` store matched by an `Acquire` exchange, so every touch happens after the last one.
// `thread` is not written once the seat has been lent, so callers only ever read it.
unsafe impl Sync for GkWriterSeat {}

impl GkWriterSeat {
    /// Held by the writer thread, which fills it.
    fn new() -> GkArc<Self> {
        Self {
            writer: UnsafeCell::new(None),
            thread: UnsafeCell::new(None),
            refs: GkCount::new(),
            owner: AtomicU8::new(SEAT_WRITER),
        }
        .into_counted()
    }

    /// Puts the writer's state in the seat.
    ///
    /// # Safety
    /// Called by the writer thread, which holds the seat, before it first lends it.
    unsafe fn install(&self, writer: GkWriter) -> NonNull<GkWriter> {
        // SAFETY: as below; no caller reads it before the first `lend`, which comes after.
        unsafe { *self.thread.get() = Some(std::thread::current()) };
        // SAFETY: from the contract, this thread holds the seat: nothing else touches the cell.
        NonNull::from(unsafe { (*self.writer.get()).insert(writer) })
    }

    /// The writer thread lets callers take the seat while it sleeps. It must not touch the state until `reclaim`.
    fn lend(&self) {
        self.owner.store(SEAT_IDLE, Ordering::Release);
    }

    /// The writer thread takes the seat back, waiting for a caller that holds it to finish its statement: awake for a
    /// moment if `spin` is set, as most statements are over by then, and asleep after that.
    ///
    /// # Safety
    /// Called by the writer thread after `lend`; a reference to the state it had before is not used again.
    ///
    /// `None`: the seat is empty, and the writer has nothing left to run. It does not happen: `install` filled the seat
    /// before the first `lend`, and only `close` empties it.
    unsafe fn reclaim(&self, spin: bool) -> Option<NonNull<GkWriter>> {
        let backoff = Backoff::new();
        while let Err(held) = self.owner.compare_exchange(
            SEAT_IDLE,
            SEAT_WRITER,
            Ordering::Acquire,
            Ordering::Relaxed,
        ) {
            if spin && !backoff.is_completed() {
                backoff.snooze();
                continue;
            }
            // BRANCH: the caller is still at it, and now knows to wake this thread. `Err`: it handed the seat back
            // meanwhile. A wake-up that comes before the park ends it at once, and a stray one is looked past.
            if held == SEAT_AWAITED
                || self
                    .owner
                    .compare_exchange(
                        SEAT_CALLER,
                        SEAT_AWAITED,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                std::thread::park();
            }
        }
        // SAFETY: this thread holds the seat again, and the `Acquire` above orders it after the caller's last touch.
        unsafe { (*self.writer.get()).as_mut() }.map(NonNull::from)
    }

    /// A caller takes the seat if the writer thread has lent it. `None`: the writer thread holds it, or another caller.
    fn try_claim(&self) -> Option<GkSeatGuard<'_>> {
        self.owner
            .compare_exchange(SEAT_IDLE, SEAT_CALLER, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| GkSeatGuard { seat: self })
    }

    /// Whether the writer has stopped.
    fn is_closed(&self) -> bool {
        self.owner.load(Ordering::Acquire) == SEAT_CLOSED
    }

    /// The writer stops: nobody takes the seat again, and the state (with the connection) is dropped on this thread.
    ///
    /// # Safety
    /// Called by the writer thread, which holds the seat; its references to the state are not used again.
    unsafe fn close(&self) {
        self.owner.store(SEAT_CLOSED, Ordering::Release);
        // SAFETY: from the contract, this thread holds the seat, and `SEAT_CLOSED` keeps callers out.
        drop(unsafe { (*self.writer.get()).take() });
    }
}

/// Closes the seat when the writer thread unwinds while holding it. The state, with the reply senders of every write,
/// session and job still waiting in it, is dropped there: their callers get `WriterDead` instead of waiting forever.
struct GkSeatCloser<'a> {
    seat: &'a GkWriterSeat,
    /// The writer thread holds the seat (it is not lent). A `Cell`: read after a panic out of the loop that sets it.
    held: Cell<bool>,
}

impl Drop for GkSeatCloser<'_> {
    fn drop(&mut self) {
        // BRANCH: unwinding with the seat held (a normal exit closes it itself)
        if self.held.get() && std::thread::panicking() {
            // SAFETY: the writer thread holds the seat (`held`), and no reference to the state is used after this:
            // the loop that held one is unwinding.
            unsafe { self.seat.close() };
        }
    }
}

/// A caller's hold on the seat. Dropping it hands the seat back, also when the statement panics.
struct GkSeatGuard<'a> {
    seat: &'a GkWriterSeat,
}

impl GkSeatGuard<'_> {
    /// The writer's state, while this guard holds the seat.
    fn writer(&mut self) -> Option<&mut GkWriter> {
        // SAFETY: this guard won the seat with an `Acquire` exchange and holds it until it drops; the reference borrows
        // the guard, so it ends first.
        unsafe { (*self.seat.writer.get()).as_mut() }
    }
}

impl Drop for GkSeatGuard<'_> {
    fn drop(&mut self) {
        // BRANCH: the writer sleeps until this seat is back
        if self.seat.owner.swap(SEAT_IDLE, Ordering::Release) == SEAT_AWAITED {
            // SAFETY: written before the seat was first lent, never since.
            if let Some(writer) = unsafe { (*self.seat.thread.get()).as_ref() } {
                writer.unpark();
            }
        }
    }
}

pub struct GkSqliteWriterHandle {
    thread: Option<JoinHandle<()>>,
    /// Interrupts what the writer connection is running.
    interrupt: InterruptHandle,
    sender: GkArc<GkWriterTx<GkSqliteMsg>>,
    committed: GkArc<GkSqliteCommitCounter>,
    flags: GkArc<GkWriterFlags>,
    seat: GkArc<GkWriterSeat>,
    /// Whether a blocked caller waits awake for its reply before it sleeps.
    caller_spin: bool,
}

/// What the writer shares with the database that owns it.
pub(crate) struct GkWriterShared {
    pub(crate) committed: GkArc<GkSqliteCommitCounter>,
    /// The slots of the threads that use the database: the writer unlinks those of threads that exited.
    pub(crate) slots: GkArc<GkSlotRegistry>,
    /// The run-time registrations: the writer frees the ones replaced.
    pub(crate) setup: GkArc<GkSetupList>,
}

impl GkSqliteWriterHandle {
    pub(crate) fn new(
        path: &str,
        queue: &GkWriterQueueConfig,
        options: GkConnectionOptions,
        thread_options: &GkThreadOptions,
        idle_limit: Duration,
        spin: GkSpinOptions,
        shared: GkWriterShared,
    ) -> Result<Self, GkSqliteErrorEnum> {
        let (sender, receiver) = writer_queue::<GkSqliteMsg>(queue)
            .map_err(|e| GkSqliteErrorEnum::InvalidInput(e.message()))?;
        let path_string = path.to_string();
        let committed = shared.committed.clone();
        let flags = GkWriterFlags {
            refs: GkCount::new(),
            autocommit: AtomicU8::new(1),
            autobatch: AtomicU8::new(1),
            holder: AtomicU64::new(0),
            private_schema: AtomicU8::new(0),
            busy_timeout: AtomicU64::new(0),
            lost: AtomicU32::new(0),
            // Until the writer has asked: a write from a row callback is not refused for a mode not yet known.
            wal: AtomicU8::new(1),
        }
        .into_counted();
        let flags_clone = flags.clone();
        let seat = GkWriterSeat::new();
        let seat_clone = seat.clone();

        let (ready_tx, ready_rx) = reply_channel();
        let thread_handle = thread_options
            .spawn_thread(0, move || {
                let setup = GkWriterSetup {
                    options,
                    idle_limit,
                    shared,
                    flags: flags_clone,
                    spin: spin.writer,
                };
                run_writer_loop(&path_string, receiver, &seat_clone, setup, ready_tx);
            })
            .map_err(GkSqliteErrorEnum::WriterSpawn)?;

        let interrupt = match ready_rx.wait() {
            Ok(opened) => opened?,
            // BRANCH: the writer thread ended without answering, which only a panic does: record it
            Err(_) => {
                if thread_handle.join().is_err() {
                    log::error!("{}", error::WRITER_OPEN_PANICKED);
                    return Err(GkSqliteErrorEnum::Panic(GkPanicError::WRITER_START));
                }
                return Err(GkSqliteErrorEnum::WriterDead);
            }
        };

        Ok(Self {
            interrupt,
            sender,
            thread: Some(thread_handle),
            committed,
            flags,
            seat,
            caller_spin: spin.callers,
        })
    }

    /// Runs `cmd` on the calling thread, as rusqlite would, when it is one plain statement and the writer thread sleeps
    /// with nothing to do. `None`: it goes through the queue. Transaction control and statements about the connection
    /// always do, so that the writer thread sees every transaction that opens.
    pub(crate) fn try_run_here(
        &self,
        caller: GkCallerId,
        cmd: &GkSqliteWriteCommand,
    ) -> Option<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>> {
        let GkSqliteWriteCommand::Execute { sql, params } = cmd else {
            return None;
        };
        // A pragma that sets the wait is for the writer, which then reads it back.
        if runs_outside_a_transaction(sql) || may_set_busy_timeout(sql) {
            return None;
        }
        let mut seat = self.seat.try_claim()?;
        // BRANCH: something is queued, perhaps sent earlier by this very thread: it goes first
        if self.sender.queued() != 0 {
            return None;
        }
        let writer = seat.writer()?;
        // The writer thread lends the seat only in this state; checked again all the same.
        if !writer.may_lend() {
            return None;
        }
        writer.note_private_schema(cmd);
        Some(writer.run_alone(caller, sql, params))
    }

    /// Sends the message `msg` builds around a reply sender, and returns where the reply arrives.
    pub(crate) fn submit<R: GkPooledReply>(
        &self,
        msg: impl FnOnce(GkReplySender<R>) -> GkSqliteMsg,
    ) -> Result<GkReplyReceiver<R>, GkSqliteErrorEnum> {
        let (reply_tx, reply_rx) = R::channel();
        self.sender
            .send(msg(reply_tx))
            .map_err(|_| GkSqliteErrorEnum::WriterDead)?;
        Ok(reply_rx)
    }

    /// Why a reply never came: the writer has stopped, or it lost the call to a panic it caught.
    fn lost_reply(&self) -> GkSqliteErrorEnum {
        // The seat closes before the state, with the reply senders still in it, is dropped; the queue closes only
        // after that, so that a caller woken in between would take a stopped writer for one that goes on.
        if self.sender.is_closed() || self.seat.is_closed() {
            GkSqliteErrorEnum::WriterDead
        } else {
            GkSqliteErrorEnum::Panic(GkPanicError::WRITER)
        }
    }

    /// [`submit`](Self::submit), then blocks for the reply.
    pub(crate) fn call<T>(
        &self,
        msg: impl FnOnce(GkReplySender<Result<T, GkSqliteErrorEnum>>) -> GkSqliteMsg,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        Result<T, GkSqliteErrorEnum>: GkPooledReply,
    {
        let reply = self.submit(msg)?;
        // BRANCH: wait awake a moment first, or sleep at once
        let received = if self.caller_spin {
            reply.wait()
        } else {
            reply.wait_asleep()
        };
        received.map_err(|_| self.lost_reply())?
    }

    fn control(&self, cmd: u32, arg: u64) -> Result<(), GkSqliteErrorEnum> {
        self.call(|reply| GkSqliteMsg::Control {
            cmd,
            arg,
            reply: Some(reply),
        })
        .map(|_| ())
    }

    /// Closes every thread's slot of the database, and their readers, before the writer stops: the writer's connection
    /// is then the last to close, and SQLite removes the WAL. The writer does it, being the one that unlinks slots;
    /// from the writer thread itself, or once the writer is gone, it is done here.
    /// `Err`: the writer had to be stopped to do it, and had panicked.
    pub(crate) fn close_slots(&mut self, slots: &GkSlotRegistry) -> Result<(), GkSqliteErrorEnum> {
        let here = self
            .thread
            .as_ref()
            .is_none_or(|thread| thread.thread().id() == std::thread::current().id());
        if here {
            // SAFETY: this is the writer thread, or the writer has stopped: nothing else unlinks.
            unsafe { slots.close_all() };
            return Ok(());
        }
        // It blocks, as the join in `shutdown` does, also in a task that forbids it: a database drops where its last
        // handle does, and a destructor must not panic.
        let asked = gk_allow_blocking(|| {
            self.call(|reply| GkSqliteMsg::Internal(GkInternalMsg(GkInternal::CloseSlots(reply))))
        });
        // BRANCH: the writer could not be asked; it is stopped and joined first, so that it unlinks nothing meanwhile
        if asked.is_err() {
            let stopped = self.shutdown();
            // SAFETY: the writer has stopped: nothing else unlinks.
            unsafe { slots.close_all() };
            return stopped;
        }
        Ok(())
    }

    /// Where `busy_timeout` is published to the writer: a clone goes into the registration that sets it.
    pub(crate) fn flags(&self) -> &GkArc<GkWriterFlags> {
        &self.flags
    }

    /// Asks the writer to forget the threads that exited, without waiting. `false`: the writer has stopped, and takes
    /// no more messages.
    pub(crate) fn prune_threads(&self) -> bool {
        let prune = GkSqliteMsg::Internal(GkInternalMsg(GkInternal::Prune));
        // A send also fails for want of memory, with the writer running: only a closed queue says it has stopped.
        self.sender.send(prune).is_ok() || !self.sender.is_closed()
    }

    /// Whether a statement a reader cannot prepare may still work on the writer.
    #[inline]
    pub(crate) fn has_private_schema(&self) -> bool {
        self.flags.private_schema.load(Ordering::Acquire) != 0
    }

    /// Whether some thread has lost a transaction it has not been told of.
    #[inline]
    pub(crate) fn any_lost(&self) -> bool {
        self.flags.lost.load(Ordering::Acquire) != 0
    }

    /// Whether the database is in WAL, where a commit waits for no reader.
    #[inline]
    pub(crate) fn is_wal(&self) -> bool {
        self.flags.wal.load(Ordering::Acquire) != 0
    }

    /// Whether the calling thread holds a transaction it opened with `BEGIN` or `SAVEPOINT`.
    #[inline]
    pub(crate) fn holds_transaction(&self) -> bool {
        // Most of the time nobody does, and the thread's id need not be looked up.
        let holder = self.flags.holder.load(Ordering::Acquire);
        holder != 0 && holder == GkCallerId::current().0
    }
}

impl GkWriterHandle for GkSqliteWriterHandle {
    #[inline(always)]
    fn sender(&self) -> &GkArc<GkWriterTx<GkSqliteMsg>> {
        &self.sender
    }

    #[inline(always)]
    fn interrupt_handle(&self) -> &InterruptHandle {
        &self.interrupt
    }

    #[inline(always)]
    fn committed(&self) -> &GkSqliteCommitCounter {
        &self.committed
    }

    fn shutdown(&mut self) -> Result<(), GkSqliteErrorEnum> {
        // `Err`: the writer is gone already, which is what was asked for.
        let _ = self.sender.send(GkSqliteMsg::Control {
            cmd: CTL_SHUTDOWN,
            arg: 0,
            reply: None,
        });

        let mut result = Ok(());
        // BRANCH: never join the writer thread from itself (the last handle dropped inside a job on it)
        if let Some(handle) = self.thread.take()
            && handle.thread().id() != std::thread::current().id()
            && handle.join().is_err()
        {
            log::error!("{}", error::WRITER_PANICKED);
            result = Err(GkSqliteErrorEnum::WriterDead);
        }
        // The writer is gone; free this thread's now-useless sender slab.
        self.sender.release_thread_sender();
        result
    }
}

impl GkWriterControl for GkSqliteWriterHandle {
    fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.control(CTL_SET_AUTOCOMMIT, u64::from(enabled))
    }

    #[inline(always)]
    fn is_autocommit_mode(&self) -> bool {
        self.flags.autocommit.load(Ordering::Acquire) == 1
    }

    fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.control(CTL_SET_AUTOBATCH, u64::from(enabled))
    }

    #[inline(always)]
    fn is_autobatch(&self) -> bool {
        self.flags.autobatch.load(Ordering::Acquire) == 1
    }

    fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: it would wait for the end of the caller's own transaction
        if self.holds_transaction() {
            return Err(GkSqliteErrorEnum::InvalidInput(
                error::CHECKPOINT_IN_TRANSACTION,
            ));
        }
        self.control(CTL_CHECKPOINT, 0)
    }
}

impl Drop for GkSqliteWriterHandle {
    fn drop(&mut self) {
        // The one failure, a panicked writer, is logged by `shutdown`.
        let _ = self.shutdown();
    }
}

/// Statement-cache capacity for the writer and reader connections. rusqlite's default (16) thrashes
/// as soon as an application has more distinct hot statements than that.
pub const STATEMENT_CACHE_CAPACITY: usize = 256;

/// Runs a parameterless statement through the prepared-statement cache, so the control statements the
/// writer issues for every write (`SAVEPOINT`, `RELEASE`, `COMMIT`, ...) are parsed once, not per call.
///
/// A `progress_handler` is not asked while one runs ([`runs_own_statement`]): cancelling the writer's own `BEGIN`,
/// `COMMIT` or `ROLLBACK` would leave the connection in a transaction nobody holds, or out of one it counts on.
#[inline]
fn exec_cached(conn: &Connection, sql: &str) -> rusqlite::Result<()> {
    let _own = GkOwnStatement::begin();
    conn.prepare_cached(sql)?.execute([])?;
    Ok(())
}

thread_local! {
    /// Whether this thread is running a control statement of the writer's own: the writer thread, or a calling
    /// thread in the writer's seat.
    static OWN_STATEMENT: Cell<bool> = const { Cell::new(false) };
}

/// Marks the thread as running a statement of the writer's own until it drops, also if the statement unwinds.
struct GkOwnStatement;

impl GkOwnStatement {
    #[inline]
    fn begin() -> Self {
        // `Err`: the thread is exiting, and nothing is marked.
        let _ = OWN_STATEMENT.try_with(|own| own.set(true));
        Self
    }
}

impl Drop for GkOwnStatement {
    #[inline]
    fn drop(&mut self) {
        let _ = OWN_STATEMENT.try_with(|own| own.set(false));
    }
}

/// Whether the calling thread is inside a control statement the writer issues for itself (`BEGIN IMMEDIATE`,
/// `SAVEPOINT`, `RELEASE`, `COMMIT`, `ROLLBACK`), which the application did not send and must not cancel.
#[cfg(feature = "hooks")]
pub(crate) fn runs_own_statement() -> bool {
    OWN_STATEMENT.try_with(Cell::get).unwrap_or(false)
}

/// Per-write savepoint. Each one is released or rolled back before the next begins, so a single
/// fixed name is enough (and keeps the SQL text constant, hence cacheable).
#[inline]
fn sp_begin(conn: &Connection) -> rusqlite::Result<()> {
    exec_cached(conn, constants::SQL_SAVEPOINT)
}

#[inline]
fn sp_release(conn: &Connection) -> rusqlite::Result<()> {
    exec_cached(conn, constants::SQL_RELEASE)
}

/// Undoes the writes since `sp_begin`. `false`: that could not be done on its own, and the whole transaction is gone:
/// rolled back here (or by SQLite already), rather than committing a write that is reported as failed.
fn sp_rollback(conn: &Connection) -> bool {
    let undone = exec_cached(conn, constants::SQL_ROLLBACK_TO).and_then(|()| sp_release(conn));
    // BRANCH: still in a transaction that holds the failed write (SQLite may have ended it itself)
    if let Err(e) = undone
        && !conn.is_autocommit()
    {
        log::error!("SQLite savepoint rollback failed: {e:?}; rolling the batch back");
        if let Err(e) = exec_cached(conn, constants::ROLLBACK) {
            log::error!("SQLite ROLLBACK failed: {e:?}");
        }
        return false;
    }
    !conn.is_autocommit()
}

/// Runs one write command atomically, inside the open transaction or (`execute_native`) as a savepoint of its own.
///
/// A single `Execute` is one SQLite statement, and SQLite already undoes a failed statement on its
/// own, so it skips the `SAVEPOINT`/`RELEASE` round trip. Multi-statement commands keep the savepoint
/// so a failure part-way through leaves no partial effects.
#[inline]
fn execute_write_isolated(
    conn: &Connection,
    cmd: &GkSqliteWriteCommand,
) -> Result<(usize, i64), GkSqliteErrorEnum> {
    // BRANCH: Single statement, statement-level atomicity is enough
    if matches!(cmd, GkSqliteWriteCommand::Execute { .. }) {
        return execute_write_command(conn, cmd);
    }
    sp_begin(conn)?;
    match execute_write_command(conn, cmd) {
        // BRANCH: Multi-statement command succeeded
        Ok(r) => {
            // A savepoint left open is committed with the batch, so the write is kept either way.
            let _ = sp_release(conn);
            Ok(r)
        }
        // BRANCH: Multi-statement command failed, undo its partial effects
        Err(e) => {
            let _ = sp_rollback(conn);
            Err(e)
        }
    }
}

struct GkSqlitePendingAck {
    /// Kept until the commit: run again if the commit is lost.
    cmd: GkSqliteWriteCommand,
    reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    rows: usize,
    seq: u64,
    last_insert_rowid: i64,
}

fn open_writer_connection(
    path: &str,
    options: &GkConnectionOptions,
) -> Result<Connection, GkSqliteErrorEnum> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    options.initialise(&conn)?;
    // BRANCH: the hook left a transaction open: every write would run inside it, answered and never committed
    if !conn.is_autocommit() {
        if let Err(e) = conn.execute_batch(constants::ROLLBACK) {
            log::error!("SQLite ROLLBACK of what the connection hook left open failed: {e:?}");
        }
        return Err(GkSqliteErrorEnum::InvalidInput(
            error::HOOK_LEFT_TRANSACTION_OPEN,
        ));
    }
    Ok(conn)
}

/// The writer thread's state: the connection, the open batch of writes and who holds a transaction.
struct GkWriter {
    conn: Connection,
    /// Jobs that arrived while someone else held the writer, with the time each was queued.
    pending_jobs: VecDeque<(GkCallerId, GkJob, Instant)>,
    pending_sessions: VecDeque<GkPendingSession>,
    /// Sessions rolled back without their asking (idle, or a dropped savepoint that could not be undone), newest last,
    /// so that their messages say so: until the one that ends the session, and at most `LOST_SESSIONS` of them.
    lost_sessions: VecDeque<u64>,
    /// Who holds the writer, and when their last statement ended.
    lease: Option<(GkHolder, Instant)>,
    /// Threads that exited while their transaction was held or lost: what they sent before exiting and is still
    /// queued must not run on its own. The queue keeps order per producer only, so nothing tells when the last of it
    /// has been taken until the queue is found empty: forgotten then, and at most `DEPARTED_THREADS` of them.
    departed: VecDeque<GkCallerId>,
    /// Writes waiting for the batch's COMMIT.
    acks: Vec<GkSqlitePendingAck>,
    /// Callers whose transaction ended without their asking, until they acknowledge it or their thread exits (its
    /// slot closes).
    aborted: Vec<(GkCallerId, GkArc<GkThreadSlot>)>,
    batch_start: Instant,
    /// A transaction or session unused this long is rolled back.
    idle_limit: Duration,
    /// The slot of the thread holding the writer, to roll its transaction back as soon as the thread exits.
    lease_slot: Option<GkArc<GkThreadSlot>>,
    slots: GkArc<GkSlotRegistry>,
    setup: GkArc<GkSetupList>,
    committed: GkArc<GkSqliteCommitCounter>,
    /// The last sequence number handed out; ahead of `committed` while a transaction is open.
    seq: u64,
    flags: GkArc<GkWriterFlags>,
    max_batch: usize,
    /// Writes taken into the open batch, failed ones included. 0: no batch is open.
    batch_len: usize,
    next_session_id: u64,
    /// A caller has just taken the writer, and jobs it queued before may still wait. Later ones never queue: they run
    /// at once, in its transaction.
    holder_may_wait: bool,
    /// A statement set `PRAGMA busy_timeout`, and the connection has yet to be asked what it took.
    busy_timeout_set: bool,
    /// A statement that may have changed the journal mode has run, and the mode is to be read back.
    journal_mode_set: bool,
}

impl GkWriter {
    fn autocommit_mode(&self) -> bool {
        self.flags.autocommit.load(Ordering::Relaxed) != 0
    }

    /// Whether writes of different callers may share a transaction.
    fn autobatch(&self) -> bool {
        self.flags.autobatch.load(Ordering::Relaxed) != 0
    }

    /// Takes one more write into the batch, opening its transaction first. Without batching, the write before it is
    /// committed first: each write has a transaction of its own.
    fn join_batch(&mut self) -> rusqlite::Result<()> {
        // BRANCH: batching is off and another write is in the batch
        if self.batch_len > 0 && !self.autobatch() {
            self.flush();
        }
        // BRANCH: the first write of a batch
        if self.batch_len == 0 {
            if let Err(e) = exec_cached(&self.conn, constants::SQL_BEGIN_IMMEDIATE) {
                // A `BEGIN` that fails after it began (interrupted) must not leave a transaction nobody holds.
                self.rollback();
                return Err(e);
            }
            // Only read outside autocommit mode, whose batches have an age limit.
            if !self.autocommit_mode() {
                self.batch_start = Instant::now();
            }
        }
        self.batch_len += 1;
        Ok(())
    }

    /// Runs the job now, or queues it behind the transaction someone else holds.
    fn dispatch(&mut self, caller: GkCallerId, job: GkJob) {
        // BRANCH: a setting joins no transaction and waits for none
        if let GkJob::Setting(body, reply) = job {
            return self.on_setting(body, reply);
        }
        let Some((holder, _)) = &self.lease else {
            return self.run_free(caller, job);
        };
        // BRANCH: part of the caller's own transaction
        if matches!(holder, GkHolder::Caller(id) if *id == caller) {
            self.run_held(caller, job);
            return self.mark_used();
        }
        // BRANCH: a lone `COMMIT` or `ROLLBACK` from a caller that holds nothing, with nothing of its own queued, ends
        // nothing: answered at once, as by a connection with no transaction, not after another's
        if matches!(job, GkJob::Command(GkSqliteWriteCommand::Execute { .. }, _))
            && let Some(verb @ (GkTxnVerb::Commit | GkTxnVerb::Rollback)) = job.verb()
            && !self.pending_jobs.iter().any(|(id, _, _)| *id == caller)
        {
            // `admit` answers a caller whose transaction was lost to the idle limit, and runs nothing for it.
            if let Some(job) = self.admit(caller, job) {
                job.fail(no_transaction(verb));
            }
            return;
        }
        // BRANCH: likewise a lone `RELEASE` or `ROLLBACK TO`: the caller has no savepoint, whatever another holds
        if let GkJob::Command(GkSqliteWriteCommand::Execute { sql, .. }, _) = &job
            && matches!(job.verb(), Some(GkTxnVerb::Release | GkTxnVerb::RollbackTo))
            && !self.pending_jobs.iter().any(|(id, _, _)| *id == caller)
            && let Some(name) = savepoint_named(sql)
        {
            let gone = GkSqliteErrorEnum::from(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                Some([error::NO_SUCH_SAVEPOINT_PREFIX, name].concat()),
            ));
            if let Some(job) = self.admit(caller, job) {
                job.fail(gone);
            }
            return;
        }
        match &job {
            // BRANCH: reading a setting of the connection joins nothing and shows nothing uncommitted. Any other read
            // waits its turn: here it would see the holder's uncommitted rows.
            GkJob::Rows(cmd, _) if reads_writer_setting(sql_of(cmd)) => self.run_free(caller, job),
            _ => self.pending_jobs.push_back((caller, job, Instant::now())),
        }
    }

    /// Runs a job that is not part of a transaction the caller holds.
    fn run_free(&mut self, caller: GkCallerId, job: GkJob) {
        // BRANCH: the connection is in a transaction nobody holds: a `ROLLBACK` of the writer's own failed (refused
        // by an authorizer, cancelled by a progress handler set on the connection itself). What ran now would be
        // answered and never committed: the rollback is tried again, and until it works nothing runs.
        if self.lease.is_none() && self.batch_len == 0 && !self.conn.is_autocommit() {
            self.rollback();
            if !self.conn.is_autocommit() {
                return job.fail(GkSqliteErrorEnum::from(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                    Some(error::WRITER_ROLLBACK_REFUSED.to_owned()),
                )));
            }
        }
        let Some(job) = self.admit(caller, job) else {
            return;
        };
        match job {
            GkJob::Command(cmd, reply) => self.write(caller, cmd, reply),
            GkJob::Closure(body, reply) => {
                self.flush();
                self.transaction(body, reply);
            }
            GkJob::Rows(cmd, reply) => {
                // It runs outside a batch, after the writes queued before it are committed.
                self.flush();
                let writes = self.writes(&cmd);
                let before = self.conn.total_changes();
                let result = execute_read_command(&self.conn, cmd);
                // BRANCH: a write on its own (`INSERT ... RETURNING`) committed when it finished. So did one that
                // changed rows and is an error all the same: a `query_row` of a write that returns no row.
                if writes
                    && self.conn.is_autocommit()
                    && (result.is_ok() || self.conn.total_changes() != before)
                {
                    self.publish_commit();
                }
                reply.send(result.map(|records| self.rows(records, writes, before)));
            }
            GkJob::Checkpoint(reply) => {
                self.flush();
                self.control(CTL_CHECKPOINT, 0, reply);
            }
            GkJob::Connection(body, reply) => {
                self.flush();
                self.on_connection(caller, body, reply);
            }
            GkJob::Setting(body, reply) => self.on_setting(body, reply),
        }
    }

    /// Runs a closure that touches only settings of the connection, and answers with the commit counter.
    fn on_setting(&mut self, body: GkTransactionBody, reply: GkCounterReply) {
        let was_open = !self.conn.is_autocommit();
        let mut result = run_body(body, &mut self.conn, GkPanicError::CONNECTION_CLOSURE);
        self.journal_mode_set = true;
        // BRANCH: the closure opened a transaction and left it, which a setting must not: undone, and the call fails
        if !was_open && !self.conn.is_autocommit() {
            self.rollback();
            result = result.and(Err(GkSqliteErrorEnum::InvalidInput(
                error::SETTING_LEFT_TRANSACTION_OPEN,
            )));
        }
        // BRANCH: the closure ended the held transaction, which a setting must not
        if was_open && self.conn.is_autocommit() {
            self.end_if_closed();
            result = result.and(Err(GkSqliteErrorEnum::InvalidInput(
                error::SETTING_ENDED_TRANSACTION,
            )));
        }
        reply.send(result.map(|()| self.committed.load(Ordering::Acquire)));
    }

    /// Runs a closure inside the transaction a caller holds, in a savepoint, as rusqlite's `savepoint()`: released when
    /// it succeeds, rolled back to and released when it fails. The second result is the release's, `Ok` for a failed
    /// closure: it fails when the closure ended the transaction itself.
    fn run_in_savepoint(
        &mut self,
        body: GkTransactionBody,
        on_panic: GkPanicError,
    ) -> (Result<(), GkSqliteErrorEnum>, rusqlite::Result<()>) {
        if let Err(e) = sp_begin(&self.conn) {
            discard(body);
            return (Err(e.into()), Ok(()));
        }
        let result = run_body(body, &mut self.conn, on_panic);
        let released = match &result {
            Ok(()) => sp_release(&self.conn).inspect_err(|_| {
                // BRANCH: not released (refused, interrupted), with the transaction still open: the caller is told
                // the closure failed, so what it wrote goes, as a `Savepoint` that could not commit is rolled back
                if !self.conn.is_autocommit() {
                    let _ = exec_cached(&self.conn, constants::SQL_ROLLBACK_TO)
                        .and_then(|()| sp_release(&self.conn));
                }
            }),
            Err(_) => {
                // As a dropped `Savepoint`: if the savepoint is gone, what is open stays as the closure left it.
                let _ = exec_cached(&self.conn, constants::SQL_ROLLBACK_TO)
                    .and_then(|()| sp_release(&self.conn));
                Ok(())
            }
        };
        (result, released)
    }

    /// Runs a closure on the connection and answers with the commit counter. It is the connection: nothing is wrapped
    /// around it, and a transaction it opens and leaves is `caller`'s, as one begun with `BEGIN`.
    fn on_connection(
        &mut self,
        caller: GkCallerId,
        body: GkTransactionBody,
        reply: GkCounterReply,
    ) {
        let mut result = run_body(body, &mut self.conn, GkPanicError::CONNECTION_CLOSURE);
        self.look_for_private_schema();
        // It may have changed the journal mode, with no SQL for the writer to see.
        self.journal_mode_set = true;
        if self.lease.is_none() {
            // BRANCH: it left a transaction open
            if !self.conn.is_autocommit() {
                if caller == GkCallerId::NOBODY {
                    self.rollback();
                    result = result.and(Err(GkSqliteErrorEnum::InvalidInput(
                        error::CLOSURE_LEFT_TRANSACTION_OPEN,
                    )));
                } else if let Err(e) = self.hold_for(caller) {
                    result = result.and(Err(e));
                }
            }
            // Whatever it wrote may be committed: published, so that a read after the reply sees it.
            self.publish_commit();
        } else {
            // BRANCH: the closure ended the holder's transaction: published, in case it committed
            if self.conn.is_autocommit() {
                self.publish_commit();
            }
            self.end_if_closed();
        }
        reply.send(result.map(|()| self.committed.load(Ordering::Acquire)));
    }

    /// A caller whose transaction ended without their asking must not carry on as if still inside it: what they send
    /// would commit on its own. Returns the job if it may run; otherwise it has been answered.
    fn admit(&mut self, caller: GkCallerId, job: GkJob) -> Option<GkJob> {
        // BRANCH: sent by a thread that exited with its transaction lost: none of it may run on its own
        if self.departed.contains(&caller) {
            job.fail(GkSqliteErrorEnum::TransactionAborted);
            return None;
        }
        let Some(index) = self.aborted.iter().position(|(id, _)| *id == caller) else {
            return Some(job);
        };
        // BRANCH: a read does no harm, nor a setting. A closure on the connection may write, which would commit on its
        // own: refused as a write is
        if matches!(&job, GkJob::Rows(cmd, _) if !self.writes(cmd))
            || matches!(job, GkJob::Setting(..))
        {
            return Some(job);
        }
        let verb = job.verb();
        // BRANCH: starting or finishing a transaction acknowledges the loss of the last one
        if matches!(
            verb,
            Some(GkTxnVerb::Begin | GkTxnVerb::Commit | GkTxnVerb::Rollback | GkTxnVerb::Release)
        ) {
            let (_, slot) = self.aborted.swap_remove(index);
            slot.set_lost(false);
            self.count_lost();
        }
        // Judged by the text: preparing a statement would apply a flag PRAGMA of a batch that is refused. A `;` in a
        // comment or a name only makes a batch count as several statements.
        let lone_rollback = match &job {
            GkJob::Command(GkSqliteWriteCommand::ExecuteBatch { sql }, _) => skip_blank(sql, true)
                .split_once(';')
                .is_none_or(|(_, rest)| skip_blank(rest, true).is_empty()),
            _ => true,
        };
        match (verb, job) {
            (Some(GkTxnVerb::Begin), job) => return Some(job),
            // BRANCH: what a lone ROLLBACK asks for has already happened
            (
                Some(GkTxnVerb::Rollback),
                GkJob::Command(
                    GkSqliteWriteCommand::Execute { .. }
                    | GkSqliteWriteCommand::ExecuteBatch { .. },
                    reply,
                ),
            ) if lone_rollback => reply.send(Ok(GkSqliteWriteOutcome {
                rows: 0,
                seq: self.seq,
                last_insert_rowid: 0,
            })),
            (_, job) => job.fail(GkSqliteErrorEnum::TransactionAborted),
        }
        None
    }

    /// Runs a job inside the transaction its caller holds.
    fn run_held(&mut self, caller: GkCallerId, job: GkJob) {
        // The transaction is over before the reply is sent, so that the caller's next read goes the right way.
        match job {
            GkJob::Command(cmd, reply) => {
                let result = self.run_native(&cmd);
                self.end_if_closed();
                reply.send(result);
            }
            GkJob::Closure(body, reply) => {
                let before = self.conn.total_changes();
                let (result, released) =
                    self.run_in_savepoint(body, GkPanicError::TRANSACTION_BODY);
                // As `Savepoint::commit`: a closure that ended the transaction is told so
                let result = result.and_then(|()| Ok(released?));
                self.look_for_private_schema();
                self.seq += 1;
                // BRANCH: the closure committed the transaction itself
                if self.conn.is_autocommit() {
                    self.committed.store(self.seq, Ordering::Release);
                }
                let outcome = result.map(|()| GkSqliteWriteOutcome {
                    rows: changes_since(&self.conn, before),
                    seq: self.seq,
                    last_insert_rowid: self.conn.last_insert_rowid(),
                });
                self.end_if_closed();
                reply.send(outcome);
            }
            GkJob::Rows(cmd, reply) => {
                let writes = self.writes(&cmd);
                let before = self.conn.total_changes();
                let result = execute_read_command(&self.conn, cmd);
                self.end_if_closed();
                reply.send(result.map(|records| self.rows(records, writes, before)));
            }
            // Not sent by a holder (`checkpoint` refuses to be): SQLite reports what it makes of it.
            GkJob::Checkpoint(reply) => self.control(CTL_CHECKPOINT, 0, reply),
            // The holder's own: it runs inside the holder's transaction.
            GkJob::Connection(body, reply) => self.on_connection(caller, body, reply),
            GkJob::Setting(body, reply) => self.on_setting(body, reply),
        }
    }

    /// Runs a command as SQLite would, with no transaction of the writer's own around it, and publishes what that
    /// committed.
    fn run_native(
        &mut self,
        cmd: &GkSqliteWriteCommand,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let mut committed = false;
        let result = execute_native(&self.conn, cmd, &mut committed);
        self.publish(result, committed)
    }

    /// The outcome of a command run as SQLite runs it, with what it `committed` published.
    fn publish(
        &mut self,
        result: Result<(usize, i64), GkSqliteErrorEnum>,
        committed: bool,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.seq += 1;
        if committed {
            self.committed.store(self.seq, Ordering::Release);
        } else if self.conn.is_autocommit() {
            // Nothing is open, so nothing numbered up to here is still to be committed: the counter catches up with
            // the numbers handed out, which never go back and are never handed out again.
            self.committed.store(self.seq, Ordering::Release);
        }
        result.map(|(rows, last_insert_rowid)| GkSqliteWriteOutcome {
            rows,
            seq: self.seq,
            last_insert_rowid,
        })
    }

    /// Whether the writer thread may lend its seat while it sleeps: no transaction, session or batch open, nothing
    /// waiting, and autocommit mode (whose batches must not be bypassed otherwise).
    fn may_lend(&self) -> bool {
        self.lease.is_none()
            && self.batch_len == 0
            && self.pending_jobs.is_empty()
            && self.pending_sessions.is_empty()
            && self.autocommit_mode()
            // Not with a transaction the writer failed to roll back: `run_free` deals with that.
            && self.conn.is_autocommit()
    }

    /// Runs one plain statement for `caller` on the thread that holds the seat, as SQLite runs it.
    fn run_alone(
        &mut self,
        caller: GkCallerId,
        sql: &str,
        params: &GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        // BRANCH: the caller's transaction was lost; a plain write would commit on its own (as `admit` has it)
        if self.aborted.iter().any(|(id, _)| *id == caller) {
            return Err(GkSqliteErrorEnum::TransactionAborted);
        }
        let mut committed = false;
        let result = execute_one(&self.conn, sql, params, &mut committed);
        self.publish(result, committed)
    }

    /// Whether a write may run on its own, as one autocommit statement: a single statement, with no batch or
    /// transaction open and nothing queued behind it (`alone`) to share a commit with. That is one statement for SQLite
    /// to run instead of three (`BEGIN IMMEDIATE`, the write, `COMMIT`), with the same reply once it is committed.
    fn may_run_alone(&self, cmd: &GkSqliteWriteCommand) -> bool {
        self.lease.is_none()
            && self.batch_len == 0
            && self.autocommit_mode()
            && matches!(cmd, GkSqliteWriteCommand::Execute { .. })
            // Not with a transaction the writer failed to roll back: `run_free` deals with that.
            && self.conn.is_autocommit()
    }

    /// Runs a write [`may_run_alone`](Self::may_run_alone) allowed, as SQLite runs it.
    fn write_alone(&mut self, caller: GkCallerId, cmd: GkSqliteWriteCommand, reply: GkWriteReply) {
        // A caller whose transaction was lost is answered as on any other path.
        if let Some(GkJob::Command(cmd, reply)) = self.admit(caller, GkJob::Command(cmd, reply)) {
            self.script(caller, cmd, reply);
        }
    }

    /// A command that runs as SQLite runs it, from a caller holding no transaction: one that controls transactions
    /// itself, or needs none around it. If it leaves one open, the writer is the caller's until that ends.
    fn script(&mut self, caller: GkCallerId, cmd: GkSqliteWriteCommand, reply: GkWriteReply) {
        self.flush();
        let mut result = self.run_native(&cmd);
        if !self.conn.is_autocommit()
            && let Err(e) = self.hold_for(caller)
        {
            result = result.and(Err(e));
        }
        reply.send(result);
    }

    /// Asks the connection whether it holds a temporary object or an attached database, after a closure that could
    /// have made one without the writer seeing any SQL. Once it does, nothing more is asked.
    fn look_for_private_schema(&self) {
        // BRANCH: known already
        if self.flags.private_schema.load(Ordering::Relaxed) != 0 {
            return;
        }
        // Index 0 is `main` and 1 is `temp`: a name at 2 is an attached database. Asked of the connection itself, as
        // the table-valued `pragma_database_list` prepares a PRAGMA each time, which a closure would feel.
        let found = self.conn.db_name(2).is_ok() || {
            let temporary = self
                .conn
                .prepare_cached(constants::SQL_HAS_TEMP_SCHEMA)
                .and_then(|mut stmt| stmt.query_row([], |row| row.get(0)));
            // An answer that cannot be had counts as yes: the cost is a trip to the writer.
            temporary.unwrap_or(true)
        };
        // BRANCH: there is one
        if found {
            self.flags.private_schema.store(1, Ordering::Release);
        }
    }

    /// [`note_private_schema`](Self::note_private_schema) for a statement sent as a query.
    fn note_private_schema_of_query(&self, cmd: &GkSqliteReadCommand) {
        if creates_private_schema(sql_of(cmd)) {
            self.flags.private_schema.store(1, Ordering::Release);
        }
    }

    /// A `PRAGMA busy_timeout` that sets a value sets how long queued work waits behind a transaction too, as
    /// `busy_timeout` does. The connection is asked what it took, once the statement has run. So is the journal mode,
    /// after a statement that may have changed it.
    fn note_busy_timeout(&mut self, sql: &str) {
        self.busy_timeout_set |= may_set_busy_timeout(sql);
        self.journal_mode_set |= may_change_journal_mode(sql);
    }

    /// Publishes how many threads have a lost transaction they have not been told of.
    fn count_lost(&self) {
        let lost = u32::try_from(self.aborted.len()).unwrap_or(u32::MAX);
        self.flags.lost.store(lost, Ordering::Release);
    }

    /// Asks the connection whether the database is in WAL, and publishes the answer. One that cannot be had counts as
    /// yes: nothing is then refused for it.
    fn read_journal_mode(&mut self) {
        self.journal_mode_set = false;
        let mode = self.conn.query_row(constants::SQL_JOURNAL_MODE, [], |row| {
            row.get::<_, String>(0)
        });
        let wal = mode.map_or(true, |mode| mode.eq_ignore_ascii_case(constants::WAL_LOWER));
        self.flags.wal.store(u8::from(wal), Ordering::Release);
    }

    fn read_busy_timeout(&mut self) {
        // BRANCH: a statement that may have changed the journal mode has run
        if self.journal_mode_set && self.pending_jobs.is_empty() && self.conn.is_autocommit() {
            self.read_journal_mode();
        }
        // BRANCH: nothing set it, or the statement still waits its turn
        if !self.busy_timeout_set || !self.pending_jobs.is_empty() {
            return;
        }
        self.busy_timeout_set = false;
        match self
            .conn
            .query_row(constants::SQL_BUSY_TIMEOUT, [], |row| row.get::<_, i64>(0))
        {
            Ok(millis) => self
                .flags
                .set_busy_timeout(Duration::from_millis(u64::try_from(millis).unwrap_or(0))),
            Err(e) => log::error!("SQLite busy_timeout could not be read back: {e}"),
        }
    }

    /// Remembers that the connection may now hold something the readers lack.
    fn note_private_schema(&self, cmd: &GkSqliteWriteCommand) {
        let creates = match cmd {
            GkSqliteWriteCommand::Execute { sql, .. } => creates_private_schema(sql),
            GkSqliteWriteCommand::ExecuteBatch { sql } => batch_may_create_private_schema(sql),
            // `execute_many` repeats one text: it is looked at once, not once per row.
            GkSqliteWriteCommand::TransactionStatements { statements } => {
                let mut last: Option<&str> = None;
                statements.iter().any(|(sql, _)| {
                    let seen = last.replace(sql).is_some_and(|l| std::ptr::eq(l, &**sql));
                    !seen && creates_private_schema(sql)
                })
            }
        };
        if creates {
            self.flags.private_schema.store(1, Ordering::Release);
        }
    }

    fn write(&mut self, caller: GkCallerId, cmd: GkSqliteWriteCommand, reply: GkWriteReply) {
        // BRANCH: BEGIN, VACUUM, `PRAGMA journal_mode=...` and the like cannot run inside the batch's transaction
        if starts_outside_a_transaction(&cmd) {
            return self.script(caller, cmd, reply);
        }
        // BRANCH: `PRAGMA defer_foreign_keys` lasts until the commit: with a shared one, it would defer the keys of
        // other callers' writes too. The write gets a transaction of its own.
        let alone = may_defer_foreign_keys(write_text(&cmd));
        if alone {
            self.flush();
        }
        // BRANCH: no transaction, no write
        if let Err(e) = self.join_batch() {
            reply.send(Err(GkSqliteErrorEnum::from(e)));
            return;
        }
        let result = execute_write_isolated(&self.conn, &cmd);
        // BRANCH: such a statement further into a batch. What ran before it was undone: run it all as written.
        if matches!(result, Err(GkSqliteErrorEnum::UseTransactionApi))
            && matches!(cmd, GkSqliteWriteCommand::ExecuteBatch { .. })
            && !self.conn.is_autocommit()
        {
            return self.script(caller, cmd, reply);
        }
        // BRANCH: it left a deferred foreign key broken, which its own `COMMIT` would refuse. The shared one must not
        // judge it by what another caller writes after it: it gets a commit of its own, now.
        if !self.conn.is_autocommit() && breaks_a_deferred_key(&self.conn) {
            // BRANCH: it failed, and SQLite kept part of what it did (`OR FAIL`, `RAISE(FAIL)`, a statement cancelled
            // at its end): rows that break the key. Alone, the commit of what was kept fails, and nothing of the
            // statement remains: so here, with the others of the batch run again without it.
            if result.is_err() {
                reply.send(Err(GkSqliteErrorEnum::from(
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY),
                        Some(error::FOREIGN_KEY_FAILED.to_owned()),
                    ),
                )));
                self.rollback();
                self.batch_len = 0;
                let lost = std::mem::take(&mut self.acks);
                return self.run_again(lost);
            }
            self.settle(result, cmd, reply);
            // BRANCH: others share the batch: all run again, each alone, as after a commit that was lost
            if self.acks.len() > 1 {
                self.rollback();
                self.batch_len = 0;
                let lost = std::mem::take(&mut self.acks);
                return self.run_again(lost);
            }
            return self.flush();
        }
        self.settle(result, cmd, reply);
        if alone {
            self.flush();
        }
    }

    /// Runs a closure in a transaction of its own, as rusqlite's `transaction()`: committed when it succeeds, rolled
    /// back when it fails. The `COMMIT`'s own error is the caller's: a closure that ended the transaction itself is
    /// told that there is none to commit, and what it committed stands.
    fn transaction(&mut self, body: GkTransactionBody, reply: GkWriteReply) {
        if let Err(e) = exec_cached(&self.conn, constants::SQL_BEGIN_IMMEDIATE) {
            self.rollback();
            discard(body);
            reply.send(Err(GkSqliteErrorEnum::from(e)));
            return;
        }
        let before = self.conn.total_changes();
        let result = run_body(body, &mut self.conn, GkPanicError::TRANSACTION_BODY);
        self.look_for_private_schema();
        // The closure ended the transaction itself, by a commit perhaps: published, in case.
        let ended = self.conn.is_autocommit();
        let result = result.and_then(|()| Ok(exec_cached(&self.conn, constants::COMMIT)?));
        let rows = changes_since(&self.conn, before);
        // As a dropped `Transaction`: what is still open is rolled back.
        self.rollback();
        if result.is_ok() || ended {
            self.publish_commit();
        }
        reply.send(result.map(|()| GkSqliteWriteOutcome {
            rows,
            seq: self.seq,
            last_insert_rowid: self.conn.last_insert_rowid(),
        }));
    }

    /// Files the result of one batched write: an error is answered now, a success with the COMMIT.
    fn settle(
        &mut self,
        result: Result<(usize, i64), GkSqliteErrorEnum>,
        cmd: GkSqliteWriteCommand,
        reply: GkWriteReply,
    ) {
        // BRANCH: SQLite ends the whole transaction on some failures (`OR ROLLBACK`, `RAISE(ROLLBACK)`, a full
        // disk). The earlier writes of the batch are gone with it, through no fault of theirs.
        if self.conn.is_autocommit() {
            self.rollback();
            self.batch_len = 0;
            let lost = std::mem::take(&mut self.acks);
            reply.send(Err(match result {
                Err(e) => e,
                Ok(_) => write_failure(rusqlite::ffi::SQLITE_ABORT_ROLLBACK),
            }));
            self.run_again(lost);
            return;
        }
        match result {
            Ok((rows, last_insert_rowid)) => {
                self.seq += 1;
                self.acks.push(GkSqlitePendingAck {
                    cmd,
                    reply,
                    rows,
                    seq: self.seq,
                    last_insert_rowid,
                });
            }
            Err(e) => reply.send(Err(e)),
        }
    }

    /// Runs writes whose shared commit was lost again, each in a transaction of its own: none of them failed, and each
    /// is answered as it would be on a connection of its own.
    fn run_again(&mut self, writes: Vec<GkSqlitePendingAck>) {
        for GkSqlitePendingAck { cmd, reply, .. } in writes {
            if let Err(e) = self.join_batch() {
                reply.send(Err(GkSqliteErrorEnum::from(e)));
                continue;
            }
            let result = execute_write_isolated(&self.conn, &cmd);
            self.settle(result, cmd, reply);
            self.flush();
        }
    }

    /// Commits the open batch and acknowledges its writes. Does nothing without one.
    fn flush(&mut self) {
        // BRANCH: no batch (a held transaction is not a batch)
        if self.batch_len == 0 {
            return;
        }
        match exec_cached(&self.conn, constants::COMMIT) {
            Ok(()) => self.acknowledge(),
            Err(e) => {
                log::error!("SQLite COMMIT failed: {:?}; rolling back", e);
                // Before anything else is done to the connection.
                let lost_for_sure = !self.conn.is_autocommit() || rolls_back(&e);
                self.rollback();
                self.batch_len = 0;
                let lost = std::mem::take(&mut self.acks);
                // BRANCH: several writes, and none of them committed: SQLite does not say which one failed (a deferred
                // foreign key), so each runs again by itself
                let busy = matches!(&e, rusqlite::Error::SqliteFailure(f, _) if f.code == rusqlite::ErrorCode::DatabaseBusy);
                if lost.len() > 1 && lost_for_sure && !busy {
                    return self.run_again(lost);
                }
                // One write: the failure is its own. Or it may have come after the commit, from a `wal_hook`: then
                // running anything again would write it twice, and all are told, as the one writer would be.
                let (code, message) = match &e {
                    rusqlite::Error::SqliteFailure(failure, message) => {
                        (failure.extended_code.get(), message.clone())
                    }
                    other => (rusqlite::ffi::SQLITE_ERROR, Some(other.to_string())),
                };
                for write in lost {
                    write.reply.send(Err(GkSqliteErrorEnum::from(
                        rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(code),
                            message.clone(),
                        ),
                    )));
                }
            }
        }
    }

    /// Ends the batch, which has been committed: publishes it, and answers the writes waiting for it.
    fn acknowledge(&mut self) {
        self.batch_len = 0;
        // Order matters: COMMIT, publish `committed`, then reply.
        if let Some(last) = self.acks.last() {
            self.committed.store(last.seq, Ordering::Release);
        }
        for ack in self.acks.drain(..) {
            ack.reply.send(Ok(GkSqliteWriteOutcome {
                rows: ack.rows,
                seq: ack.seq,
                last_insert_rowid: ack.last_insert_rowid,
            }));
        }
    }

    /// Publishes a commit that has just happened under a new sequence number, before its caller is answered: a read
    /// after the reply then sees it.
    fn publish_commit(&mut self) {
        self.seq += 1;
        self.committed.store(self.seq, Ordering::Release);
    }

    /// Undoes the open transaction, if SQLite has not done so itself.
    fn rollback(&mut self) {
        // BRANCH: still in a transaction
        if !self.conn.is_autocommit()
            && let Err(e) = exec_cached(&self.conn, constants::ROLLBACK)
        {
            log::error!("SQLite ROLLBACK failed: {:?}", e);
            // BRANCH: still open. An `interrupt()` meant for the statement before it cancels the `ROLLBACK` once: the
            // second goes through. One that fails again (an authorizer refuses it) is tried before the next job
            // (`run_free`), and nothing runs until it works.
            if !self.conn.is_autocommit()
                && let Err(e) = exec_cached(&self.conn, constants::ROLLBACK)
            {
                log::error!("SQLite ROLLBACK failed again: {:?}", e);
            }
        }
        // BRANCH: nothing is open any more: what was numbered inside it is settled (not committed), and the counter
        // catches up, so that no number is handed out twice. While the rollback could not be made, it waits.
        if self.conn.is_autocommit() {
            self.committed.store(self.seq, Ordering::Release);
        }
    }

    /// Gives the writer to `holder`, or to nobody.
    fn hold(&mut self, holder: Option<GkHolder>) {
        self.lease = holder.map(|holder| (holder, Instant::now()));
        let (caller, slot) = match holder {
            // SAFETY: the writer thread: the one that unlinks slots.
            Some(GkHolder::Caller(id)) => (id.0, unsafe { self.slots.find(id.raw()) }),
            _ => (0, None),
        };
        self.lease_slot = slot;
        self.holder_may_wait = caller != 0;
        self.flags.holder.store(caller, Ordering::Release);
    }

    /// Gives the writer to the thread `caller`, whose statement left a transaction open. A thread with no open slot has
    /// exited since it sent the statement (every caller makes its slot before it sends), and its slot may be unlinked
    /// already, so that no later look would find it gone: its transaction is rolled back at once, instead of holding
    /// the writer until it goes idle.
    ///
    /// `Err`: that happened, and is the answer to the statement, so that a caller still there to hear it (in a
    /// thread-local destructor, or one that sent the message by hand without ever using the database) does not take
    /// what it writes next for part of a transaction.
    fn hold_for(&mut self, caller: GkCallerId) -> Result<(), GkSqliteErrorEnum> {
        self.hold(Some(GkHolder::Caller(caller)));
        if self.lease_slot.is_some() {
            return Ok(());
        }
        log::warn!("{}", error::SLOTLESS_TRANSACTION_ROLLED_BACK);
        remember_departed(&mut self.departed, caller);
        self.release(false);
        // What it queued behind its own transaction fails now, as `departed`.
        self.drain_pending();
        Err(GkSqliteErrorEnum::InvalidInput(error::SLOTLESS_TRANSACTION))
    }

    /// The held transaction is idle from now on: from the end of its last statement, so that a long one is not
    /// taken for idleness.
    fn mark_used(&mut self) {
        if let Some((_, used)) = &mut self.lease {
            *used = Instant::now();
        }
    }

    /// After a panic that went through the loop: what it left half done is undone, and whoever waits for it is told.
    /// A transaction that was open is lost to its holder, whose next statement says so.
    fn recover(&mut self) {
        self.rollback();
        self.batch_len = 0;
        for ack in std::mem::take(&mut self.acks) {
            ack.reply
                .send(Err(GkSqliteErrorEnum::Panic(GkPanicError::WRITER)));
        }
        if self.lease.is_some() {
            self.release(true);
        }
        self.drain_pending();
    }

    /// Ends the lease, undoing what is still open. `lost`: its holder did not ask for that.
    fn release(&mut self, lost: bool) {
        self.rollback();
        match self.lease {
            // BRANCH: a session lost without its asking: its next message is told so
            Some((GkHolder::Session(id), _)) if lost => {
                // Bounded: a session whose guard never sends again (the raw session API) is forgotten in time.
                if self.lost_sessions.len() >= LOST_SESSIONS {
                    self.lost_sessions.pop_front();
                }
                self.lost_sessions.push_back(id);
            }
            Some((GkHolder::Caller(caller), _)) => match self.lease_slot.take() {
                // BRANCH: the thread is told until it acknowledges, or until it exits
                Some(slot) if lost && slot.is_open() => {
                    slot.set_lost(true);
                    self.aborted.push((caller, slot));
                    self.count_lost();
                }
                // BRANCH: a thread this database has no slot of (a message built by hand): it cannot be followed
                None if lost => log::warn!("{}", error::SLOTLESS_TRANSACTION_LOST),
                _ => {}
            },
            _ => {}
        }
        self.hold(None);
    }

    /// Whether the thread whose transaction holds the writer has exited.
    fn holder_exited(&self) -> bool {
        self.lease_slot.as_ref().is_some_and(|slot| !slot.is_open())
    }

    /// Forgets the threads that exited: their slots are unlinked, the losses they never acknowledged forgotten, and a
    /// transaction one of them still held rolled back at once instead of when it goes idle.
    fn prune_threads(&mut self) {
        // SAFETY: the writer thread: the one that unlinks slots.
        unsafe { self.slots.prune() };
        let departed = &mut self.departed;
        self.aborted.retain(|(caller, slot)| {
            let open = slot.is_open();
            if !open {
                remember_departed(departed, *caller);
            }
            open
        });
        self.count_lost();
        // BRANCH: the thread holding the writer exited
        if self.holder_exited()
            && let Some((GkHolder::Caller(caller), _)) = self.lease
        {
            log::warn!("{}", error::DEPARTED_TRANSACTION_ROLLED_BACK);
            remember_departed(&mut self.departed, caller);
            self.release(false);
            // What it queued behind its own transaction fails now, as `departed`.
            self.drain_pending();
        }
    }

    /// The reply to a statement run through `query_*`: its rows, and what it wrote if it did.
    fn rows(&self, records: Vec<GkSqliteRowRecord>, writes: bool, before: u64) -> GkSqliteRows {
        GkSqliteRows {
            write: writes.then(|| GkSqliteWriteOutcome {
                rows: changes_since(&self.conn, before),
                seq: self.seq,
                last_insert_rowid: self.conn.last_insert_rowid(),
            }),
            records,
        }
    }

    /// Releases the writer when the held transaction is gone: committed, rolled back, or rolled back by SQLite, after
    /// which the holder's statements run on their own, as a connection's would.
    fn end_if_closed(&mut self) {
        if self.conn.is_autocommit() {
            self.release(false);
        }
    }

    /// Leases the writer to session `id`. `false` when its transaction cannot start (the caller is told why), or the
    /// future that began it gave up.
    fn start_session(
        &mut self,
        id: u64,
        reply: GkCounterReply,
        begin: &'static str,
        ticket: Option<GkArc<GkBeginTicket>>,
    ) -> bool {
        // BRANCH: nobody waits for it any more: not begun
        if ticket.as_ref().is_some_and(|t| t.abandoned()) {
            reply.send(Err(abandoned_session()));
            return false;
        }
        // The batch's writes come first: they were queued before the session began.
        self.flush();
        match exec_cached(&self.conn, begin) {
            Ok(()) => {
                // BRANCH: the future gave up between the look above and now: undone at once
                if let Some(ticket) = ticket
                    && !ticket.started(id)
                {
                    self.rollback();
                    reply.send(Err(abandoned_session()));
                    return false;
                }
                self.hold(Some(GkHolder::Session(id)));
                reply.send(Ok(id));
                true
            }
            Err(e) => {
                reply.send(Err(GkSqliteErrorEnum::from(e)));
                false
            }
        }
    }

    /// Rolls back to and releases the savepoints `names` of session `id`, innermost first. Sent ahead of the next
    /// message of the session's guard, which has no way to wait for it in `Drop`. One that cannot be undone stays, as
    /// a dropped `Savepoint` leaves it.
    fn unwind_session(&mut self, id: u64, names: &[GkCompactStr]) {
        // BRANCH: the session is over: there is nothing left to undo
        if !self.holds_session(id) {
            return;
        }
        for name in names {
            let undone = [constants::ROLLBACK_TO_PREFIX, constants::RELEASE_PREFIX]
                .into_iter()
                .try_for_each(|verb| self.conn.execute_batch(&savepoint_sql(verb, name)));
            if let Err(e) = undone {
                log::error!("a dropped savepoint {name} could not be undone: {e}");
            }
        }
        self.end_if_closed();
        self.mark_used();
    }

    fn begin_session(
        &mut self,
        caller: GkCallerId,
        behavior: TransactionBehavior,
        reply: GkCounterReply,
        ticket: Option<GkArc<GkBeginTicket>>,
    ) {
        let begin = begin_sql(behavior);
        // BRANCH: waiting for a transaction the caller holds would never end
        if matches!(self.lease, Some((GkHolder::Caller(id), _)) if id == caller) {
            reply.send(Err(GkSqliteErrorEnum::InvalidInput(
                error::SESSION_IN_TRANSACTION,
            )));
            return;
        }
        let id = self.next_session_id;
        self.next_session_id += 1;
        // BRANCH: the writer is free, or the session waits for its turn
        if self.lease.is_none() {
            self.start_session(id, reply, begin, ticket);
        } else {
            self.pending_sessions
                .push_back((id, reply, Instant::now(), begin, ticket));
        }
    }

    /// Whether what was queued at `queued_at` has waited `busy_timeout` by `now`.
    fn expired(&self, queued_at: Instant, now: Instant) -> bool {
        now.saturating_duration_since(queued_at) >= self.flags.busy_timeout()
    }

    /// Answers what has waited behind the held transaction for `busy_timeout` by `now`. Both queues are in arrival
    /// order, so only their fronts are looked at, and nothing reads the clock.
    fn expire_pending(&mut self, now: Instant) {
        let timeout = self.flags.busy_timeout();
        while let Some((_, reply, _, _, _)) =
            self.pending_sessions
                .pop_front_if(|(_, _, queued_at, _, _)| {
                    now.saturating_duration_since(*queued_at) >= timeout
                })
        {
            reply.send(Err(GkSqliteErrorEnum::Timeout));
        }
        // The holder has no jobs here: `drain_pending` has taken them.
        while let Some((_, job, _)) = self
            .pending_jobs
            .pop_front_if(|(_, _, queued_at)| now.saturating_duration_since(*queued_at) >= timeout)
        {
            job.fail(GkSqliteErrorEnum::Timeout);
        }
    }

    /// How long the writer may sleep, from `now`, while a transaction last used at `used` is open: until it is idle
    /// too long, or until the oldest of what waits for it has waited too long.
    fn sleep_limit(&self, used: Instant, now: Instant) -> Duration {
        let idle = self
            .idle_limit
            .saturating_sub(now.saturating_duration_since(used));
        let session = self.pending_sessions.front().map(|(_, _, at, _, _)| *at);
        let job = self.pending_jobs.front().map(|(_, _, at)| *at);
        // A thread's exit sends nothing: while a thread holds a transaction, and with it the file's write lock, look
        // for it. No idle limit is the longest there is: sleep no longer than an hour at a time.
        let idle = idle.min(if self.lease_slot.is_some() {
            HOLDER_CHECK
        } else {
            Duration::from_secs(3600)
        });
        session.into_iter().chain(job).min().map_or(idle, |at| {
            idle.min(
                self.flags
                    .busy_timeout()
                    .saturating_sub(now.saturating_duration_since(at)),
            )
        })
    }

    /// Runs what waited and may run now: with the writer free, the older of the next session and the next job; with a
    /// caller holding it, that caller's own queued jobs.
    fn drain_pending(&mut self) {
        loop {
            // BRANCH: the writer is free and the oldest of what waits is a session (the two queues are served in
            // arrival order: a session must not overtake a write its thread queued before it)
            if self.lease.is_none()
                && let Some(&(_, _, session_at, _, _)) = self.pending_sessions.front()
                && self
                    .pending_jobs
                    .front()
                    .is_none_or(|(_, _, job_at)| *job_at > session_at)
                && let Some((id, reply, queued_at, begin, ticket)) =
                    self.pending_sessions.pop_front()
            {
                // BRANCH: expired, or started (a session that fails to start leaves the writer free)
                if self.expired(queued_at, Instant::now()) {
                    reply.send(Err(GkSqliteErrorEnum::Timeout));
                } else {
                    self.start_session(id, reply, begin, ticket);
                }
                continue;
            }
            let next = match self.lease {
                None => Some(0),
                // BRANCH: only a caller that has just taken the writer can have jobs here; once they are taken, there
                // is nothing to look for
                Some((GkHolder::Caller(_), _)) if !self.holder_may_wait => None,
                Some((GkHolder::Caller(holder), _)) => {
                    let index = self
                        .pending_jobs
                        .iter()
                        .position(|(caller, _, _)| *caller == holder);
                    self.holder_may_wait = index.is_some();
                    index
                }
                Some((GkHolder::Session(_), _)) => None,
            };
            let Some((caller, job, queued_at)) =
                next.and_then(|index| self.pending_jobs.remove(index))
            else {
                return;
            };
            // A holder's own jobs do not expire: they belong to a transaction that has started.
            if self.lease.is_none() && self.expired(queued_at, Instant::now()) {
                job.fail(GkSqliteErrorEnum::Timeout);
            } else {
                self.dispatch(caller, job);
            }
        }
    }

    /// Whether the statement of `cmd` changes the database. Not every command on the read path does: the router also
    /// sends some `PRAGMA` reads to the writer.
    fn writes(&self, cmd: &GkSqliteReadCommand) -> bool {
        let sql = sql_of(cmd);
        // BRANCH: PRAGMAs and the like are judged by their text. Preparing one can apply it, and SQLite calls
        // `ATTACH` read-only and reading the journal mode a write.
        if let Some(changes) = changes_by_text(sql) {
            return changes;
        }
        // A statement that does not prepare is treated as a write: it reports its error when its turn comes.
        self.conn
            .prepare_cached(sql)
            .map_or(true, |statement| !statement.readonly())
    }

    /// Why session `id`, which does not hold the writer, cannot be used: it was lost without its asking
    /// (`TransactionAborted`, said until the session is ended: `ending`), or it is over or unknown.
    fn session_gone(&mut self, id: u64, ending: bool) -> GkSqliteErrorEnum {
        match self.lost_sessions.iter().position(|lost| *lost == id) {
            Some(index) => {
                if ending {
                    self.lost_sessions.remove(index);
                }
                GkSqliteErrorEnum::TransactionAborted
            }
            None => invalid_session(),
        }
    }

    /// Whether session `id` holds the writer.
    fn holds_session(&self, id: u64) -> bool {
        matches!(self.lease, Some((GkHolder::Session(active), _)) if active == id)
    }

    /// Runs a statement of session `id` and replies. If the session's transaction is gone afterwards (it was
    /// committed or rolled back in SQL, or SQLite rolled it back on a failure), the session ends, so that its later
    /// statements cannot run outside a transaction.
    fn in_session<T>(
        &mut self,
        id: u64,
        reply: GkReplySender<Result<T, GkSqliteErrorEnum>>,
        run: impl FnOnce(&mut Self) -> Result<T, GkSqliteErrorEnum>,
    ) {
        // BRANCH: not the active session
        if !self.holds_session(id) {
            reply.send(Err(self.session_gone(id, false)));
            return;
        }
        let result = run(self);
        self.end_if_closed();
        self.mark_used();
        reply.send(result);
    }

    fn end_session(&mut self, id: u64, commit: bool, reply: Option<GkWriteReply>) {
        // BRANCH: not the active session
        if !self.holds_session(id) {
            let gone = self.session_gone(id, true);
            if let Some(r) = reply {
                r.send(match gone {
                    // BRANCH: a rollback of a session already rolled back: done, as asked
                    GkSqliteErrorEnum::TransactionAborted if !commit => Ok(GkSqliteWriteOutcome {
                        rows: 0,
                        seq: self.committed.load(Ordering::Acquire),
                        last_insert_rowid: self.conn.last_insert_rowid(),
                    }),
                    gone => Err(gone),
                });
            }
            return;
        }
        let last_insert_rowid = self.conn.last_insert_rowid();
        let outcome = if commit {
            match exec_cached(&self.conn, constants::COMMIT) {
                Ok(()) => {
                    self.publish_commit();
                    Ok(GkSqliteWriteOutcome {
                        rows: 0,
                        seq: self.seq,
                        last_insert_rowid,
                    })
                }
                Err(e) => {
                    log::error!("SQLite session COMMIT failed: {:?}; rolling back", e);
                    Err(GkSqliteErrorEnum::from(e))
                }
            }
        } else {
            self.rollback();
            Ok(GkSqliteWriteOutcome {
                rows: 0,
                seq: self.seq,
                last_insert_rowid: 0,
            })
        };
        self.release(false);
        if let Some(r) = reply {
            r.send(outcome);
        }
    }

    /// Runs a control command and replies.
    fn control(&mut self, cmd: u32, arg: u64, reply: Option<GkCounterReply>) {
        let result = match cmd {
            CTL_COMMIT | CTL_SHUTDOWN => Ok(self.committed.load(Ordering::Acquire)),
            CTL_SET_AUTOCOMMIT => {
                let mode = u8::from(arg != 0);
                self.flags.autocommit.store(mode, Ordering::Release);
                Ok(u64::from(mode))
            }
            CTL_SET_BATCH => {
                // Saturates where `usize` is narrower than `u64`, where `as` would truncate (2^32 to 0).
                self.max_batch = usize::try_from(arg).unwrap_or(usize::MAX).max(1);
                Ok(self.max_batch as u64)
            }
            CTL_SET_AUTOBATCH => {
                let on = u8::from(arg != 0);
                self.flags.autobatch.store(on, Ordering::Release);
                // Without batching, the batch open now is the last to hold more than one write.
                if on == 0 {
                    self.flush();
                }
                Ok(u64::from(on))
            }
            // Cached: parsed once, not on every checkpoint. It returns one row, which is stepped and dropped.
            CTL_CHECKPOINT => self
                .conn
                .prepare_cached(constants::SQL_CHECKPOINT)
                .and_then(|mut stmt| stmt.raw_query().next().map(|_| ()))
                .map(|()| self.committed.load(Ordering::Acquire))
                .map_err(GkSqliteErrorEnum::from),
            _ => Err(GkSqliteErrorEnum::InvalidInput(error::CONTROL_UNKNOWN)),
        };
        if let Some(reply) = reply {
            reply.send(result);
        }
    }
}

/// How often the writer looks whether the thread holding it has exited.
const HOLDER_CHECK: Duration = Duration::from_millis(10);

/// How many sessions lost without their asking the writer remembers, for their next message.
const LOST_SESSIONS: usize = 64;

/// How many exited threads the writer remembers while its queue never empties. What the oldest of that many queued
/// before it exited has long been taken.
const DEPARTED_THREADS: usize = 1024;

fn remember_departed(departed: &mut VecDeque<GkCallerId>, caller: GkCallerId) {
    if departed.len() >= DEPARTED_THREADS {
        departed.pop_front();
    }
    departed.push_back(caller);
}

fn invalid_session() -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::InvalidInput(error::SESSION_INVALID)
}

/// The answer to a future that gave up on the session it began: nobody reads it.
fn abandoned_session() -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::InvalidInput(error::SESSION_ABANDONED)
}

/// SQLite's own answer to `COMMIT` or `ROLLBACK` with no transaction.
fn no_transaction(verb: GkTxnVerb) -> GkSqliteErrorEnum {
    let message = if verb == GkTxnVerb::Commit {
        error::COMMIT_WITHOUT_TRANSACTION
    } else {
        error::ROLLBACK_WITHOUT_TRANSACTION
    };
    GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some(String::from(message)),
    ))
}

/// Whether a `COMMIT` that left no transaction behind failed before it committed: the errors SQLite rolls back on. Any
/// other may be a `wal_hook`'s, which runs after the commit.
fn rolls_back(error: &rusqlite::Error) -> bool {
    matches!(error, rusqlite::Error::SqliteFailure(failure, _)
    if failure.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK
        || matches!(
            failure.code,
            rusqlite::ErrorCode::DiskFull
                | rusqlite::ErrorCode::SystemIoFailure
                | rusqlite::ErrorCode::OutOfMemory
        ))
}

/// The error of a write that was lost with its transaction: SQLite's code, and no message of its own, so that failing
/// a whole batch allocates nothing. It reads as SQLite's text for the code (`abort due to ROLLBACK`, `database is
/// locked`). A failed `COMMIT` gives each write its message too.
#[inline]
fn write_failure(code: i32) -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(code),
        None,
    ))
}

/// The rows the connection's last `INSERT`, `UPDATE` or `DELETE` changed, as rusqlite's `changes`, if it ran since the
/// connection's total was `before`; 0 otherwise. The last one may be another caller's, from a batch or an earlier
/// write: a closure or statement that changed nothing reports 0, not that.
#[inline]
fn changes_since(conn: &Connection, before: u64) -> usize {
    if conn.total_changes() == before {
        return 0;
    }
    usize::try_from(conn.changes()).unwrap_or(usize::MAX)
}

/// What the writer thread starts from, besides its queue and seat.
struct GkWriterSetup {
    options: GkConnectionOptions,
    shared: GkWriterShared,
    idle_limit: Duration,
    flags: GkArc<GkWriterFlags>,
    /// Whether the writer stays awake a moment for the next message before it sleeps.
    spin: bool,
}

fn run_writer_loop(
    path: &str,
    mut receiver: GkWriterRx<GkSqliteMsg>,
    seat: &GkWriterSeat,
    setup: GkWriterSetup,
    ready_tx: GkReplySender<Result<InterruptHandle, GkSqliteErrorEnum>>,
) {
    let GkWriterSetup {
        options,
        idle_limit,
        shared:
            GkWriterShared {
                committed,
                slots,
                setup,
            },
        flags,
        spin,
    } = setup;
    flags.set_busy_timeout(options.busy_timeout);
    let conn = match open_writer_connection(path, &options) {
        // BRANCH: Successfully opened write connection
        Ok(c) => {
            ready_tx.send(Ok(c.get_interrupt_handle()));
            c
        }
        // BRANCH: Failed to open writer connection
        Err(e) => {
            log::error!("SQLite writer failed to open connection: {:?}", e);
            ready_tx.send(Err(e));
            return;
        }
    };

    // A shutdown was asked for: stop once nothing is queued.
    let mut closing = false;
    // A message taken from the queue to see whether a write is alone, and not yet run.
    let mut ahead: Option<GkSqliteMsg> = None;
    let state = GkWriter {
        conn,
        seq: committed.load(Ordering::Acquire),
        committed,
        flags,
        idle_limit,
        max_batch: 64,
        acks: Vec::with_capacity(64),
        batch_len: 0,
        batch_start: Instant::now(),
        lease: None,
        lease_slot: None,
        departed: VecDeque::new(),
        slots,
        setup,
        aborted: Vec::new(),
        next_session_id: 1,
        holder_may_wait: false,
        busy_timeout_set: false,
        journal_mode_set: false,
        pending_sessions: VecDeque::new(),
        lost_sessions: VecDeque::new(),
        pending_jobs: VecDeque::new(),
    };
    // SAFETY: this is the writer thread, and the seat is held from `new` on. The reference lives while this thread
    // holds the seat, and is replaced, not used, after each lend.
    let mut writer = unsafe { seat.install(state).as_mut() };
    // `on_connection_open` may have given the writer alone a temporary table or an attached database.
    writer.look_for_private_schema();
    writer.read_journal_mode();
    let closer = GkSeatCloser {
        seat,
        held: Cell::new(true),
    };

    // NO PANIC SHALL KILL THIS THREAD. What is known to run others' code catches its own; this is the net under the
    // rest: the loop is entered again after one, with what it left undone.
    loop {
        let ran = contain(|| {
            loop {
                // BRANCH: the thread holding the writer exited: rolled back now, so that what waits behind it runs
                if writer.holder_exited() {
                    writer.prune_threads();
                }
                // BRANCH: a transaction is open: what waits behind it is answered in time, and it is rolled back once idle,
                // however busy the queue is. One look at the clock serves both; with no transaction, nothing is timed.
                if let Some((holder, used)) = writer.lease {
                    let now = Instant::now();
                    writer.expire_pending(now);
                    let idle = now.saturating_duration_since(used);
                    if idle >= writer.idle_limit {
                        let who = match holder {
                            GkHolder::Session(_) => constants::SESSION,
                            GkHolder::Caller(_) => constants::TRANSACTION_LOWER,
                        };
                        log::warn!("SQLite {who} was idle for {idle:?}; rolling back");
                        writer.release(true);
                        writer.drain_pending();
                        continue;
                    }
                }

                let msg = match ahead.take().or_else(|| receiver.try_recv()) {
                    Some(msg) => msg,
                    None if closing => break,
                    None => {
                        // The queue is drained: commit and acknowledge. Then stay awake for the next message, in a window that
                        // starts again after every one, and sleep only when it passes without one.
                        writer.flush();
                        // Nothing a departed thread sent is left: it sent nothing after it exited.
                        if writer.pending_jobs.is_empty() {
                            writer.departed.clear();
                        }
                        // BRANCH: spinning off: the queue was just found empty, so sleep at once
                        let awake = if spin {
                            wait_awake(WRITER_WINDOW, || receiver.try_recv())
                        } else {
                            None
                        };
                        let received = match (awake, writer.lease) {
                            (Some(msg), _) => Ok(msg),
                            // BRANCH: wake up in time to roll an idle transaction back, or to answer what waits behind it
                            (None, Some((_, used))) => {
                                receiver.recv_timeout(writer.sleep_limit(used, Instant::now()))
                            }
                            // BRANCH: nothing to do: callers may run their statements themselves until a message comes
                            (None, None) if writer.may_lend() => {
                                closer.held.set(false);
                                seat.lend();
                                let received = receiver.recv();
                                // SAFETY: the writer thread, after `lend`; the seat is held again until the next lend, and
                                // `writer` is replaced here, its old value unused.
                                let reclaimed = unsafe { seat.reclaim(spin) };
                                closer.held.set(true);
                                match reclaimed {
                                    // SAFETY: as above: this thread holds the seat, and with it the state.
                                    Some(mut state) => writer = unsafe { state.as_mut() },
                                    None => return GkLoopEnd::SeatEmpty,
                                }
                                received
                            }
                            (None, None) => receiver.recv(),
                        };
                        match received {
                            Ok(msg) => msg,
                            Err(GkQueueError::TIMEOUT) => continue,
                            Err(_) => break,
                        }
                    }
                };
                // Counted out only now, with the seat held: a caller that saw it counted could not have overtaken it.
                receiver.taken();

                // Threads that exited are forgotten, and registrations replaced are freed, before anything else runs.
                if writer.slots.closed() > 0 {
                    writer.prune_threads();
                }
                // SAFETY: the writer thread, the one that changes the list.
                unsafe { writer.setup.reclaim() };

                // Only writes share a transaction: anything else runs after the batch is committed.
                if !matches!(msg, GkSqliteMsg::Write { .. }) {
                    writer.flush();
                }

                match msg {
                    GkSqliteMsg::Write { caller, cmd, reply } => {
                        writer.note_private_schema(&cmd);
                        writer.note_busy_timeout(write_text(&cmd));
                        // One message ahead: only a write with nothing behind it runs alone. Whatever came is next in line.
                        let mut alone = writer.may_run_alone(&cmd);
                        if alone {
                            ahead = receiver.try_recv();
                            alone = ahead.is_none();
                        }
                        if alone {
                            writer.write_alone(caller, cmd, reply);
                        } else {
                            writer.dispatch(caller, GkJob::Command(cmd, reply));
                        }
                    }
                    GkSqliteMsg::TransactionClosure {
                        caller,
                        closure,
                        reply,
                    } => writer.dispatch(caller, GkJob::Closure(closure, reply)),
                    GkSqliteMsg::Connection {
                        caller,
                        closure,
                        reply,
                        setting,
                    } => {
                        let job = if setting {
                            GkJob::Setting(closure, reply)
                        } else {
                            GkJob::Connection(closure, reply)
                        };
                        writer.dispatch(caller, job);
                    }
                    GkSqliteMsg::ReadFallback { caller, cmd, reply } => {
                        writer.note_private_schema_of_query(&cmd);
                        writer.note_busy_timeout(sql_of(&cmd));
                        writer.dispatch(caller, GkJob::Rows(cmd, reply));
                    }
                    GkSqliteMsg::BeginSession {
                        caller,
                        behavior,
                        reply,
                    } => writer.begin_session(caller, behavior, reply, None),
                    GkSqliteMsg::SessionExecute {
                        session_id,
                        cmd,
                        reply,
                    } => {
                        writer.note_private_schema(&cmd);
                        writer.note_busy_timeout(write_text(&cmd));
                        writer.in_session(session_id, reply, |writer| writer.run_native(&cmd));
                    }
                    GkSqliteMsg::SessionQuery {
                        session_id,
                        cmd,
                        reply,
                    } => writer.in_session(session_id, reply, |writer| {
                        writer.note_private_schema_of_query(&cmd);
                        let writes = writer.writes(&cmd);
                        let before = writer.conn.total_changes();
                        let records = execute_read_command(&writer.conn, cmd)?;
                        Ok(writer.rows(records, writes, before))
                    }),
                    GkSqliteMsg::SessionSavepoint {
                        session_id,
                        action,
                        reply,
                    } => writer.in_session(session_id, reply, |writer| {
                        let (verb, name) = match &action {
                            GkSavepointAction::Savepoint(name) => {
                                (constants::SAVEPOINT_PREFIX, name)
                            }
                            GkSavepointAction::RollbackTo(name) => {
                                (constants::ROLLBACK_TO_PREFIX, name)
                            }
                            GkSavepointAction::Release(name) => (constants::RELEASE_PREFIX, name),
                        };
                        Ok(writer.conn.execute_batch(&savepoint_sql(verb, name))?)
                    }),
                    GkSqliteMsg::EndSession {
                        session_id,
                        commit,
                        reply,
                    } => writer.end_session(session_id, commit, reply),
                    GkSqliteMsg::Internal(GkInternalMsg(internal)) => match internal {
                        GkInternal::Prune => writer.prune_threads(),
                        GkInternal::CloseSlots(reply) => {
                            // The holder's slot closes with the rest, though its thread has not exited: not to be taken for
                            // that, which would run what waits behind its transaction. The shutdown that follows fails it.
                            writer.lease_slot = None;
                            // SAFETY: the writer thread, the one that unlinks.
                            unsafe { writer.slots.close_all() };
                            reply.send(Ok(writer.committed.load(Ordering::Acquire)));
                        }
                        GkInternal::BeginSession {
                            caller,
                            behavior,
                            ticket,
                            reply,
                        } => writer.begin_session(caller, behavior, reply, Some(ticket)),
                        GkInternal::SessionUnwind { names, session_id } => {
                            writer.unwind_session(session_id, &names);
                        }
                        GkInternal::GuardRelease {
                            session_id,
                            name,
                            reply,
                        } => writer.in_session(session_id, reply, |writer| {
                            let done = writer
                                .conn
                                .execute_batch(&savepoint_sql(constants::RELEASE_PREFIX, &name));
                            // BRANCH: not released, with the transaction still open: the guard is gone by now
                            // (`commit` consumed it) and its caller told of a failure, so what was done since the
                            // savepoint is undone, as a `Savepoint` that could not commit is when it drops
                            if done.is_err() && !writer.conn.is_autocommit() {
                                let _ = writer.conn.execute_batch(&savepoint_sql(
                                    constants::ROLLBACK_TO_PREFIX,
                                    &name,
                                ));
                                let _ = writer.conn.execute_batch(&savepoint_sql(
                                    constants::RELEASE_PREFIX,
                                    &name,
                                ));
                            }
                            Ok(done?)
                        }),
                    },
                    GkSqliteMsg::Control { cmd, arg, reply } => match cmd {
                        // BRANCH: shutdown rolls an open transaction back and exits. What waits behind the transaction fails
                        // with it, so there is nothing left to run.
                        CTL_SHUTDOWN if writer.lease.is_some() => {
                            writer.release(false);
                            writer.control(cmd, arg, reply);
                            break;
                        }
                        // BRANCH: a checkpoint waits for an open transaction to end, as a write does. The other controls only
                        // read or set the writer's flags.
                        CTL_CHECKPOINT => {
                            writer.dispatch(GkCallerId::NOBODY, GkJob::Checkpoint(reply))
                        }
                        _ => {
                            // Writes that other threads queued earlier can arrive after this message: run them, then stop.
                            closing |= cmd == CTL_SHUTDOWN;
                            writer.control(cmd, arg, reply);
                        }
                    },
                }

                writer.drain_pending();
                writer.read_busy_timeout();

                // BRANCH: a batch ends when it is full, at once without batching or, outside autocommit mode, when old
                if writer.batch_len >= writer.max_batch
                    || (writer.batch_len > 0 && !writer.autobatch())
                    || (!writer.autocommit_mode()
                        && writer.batch_len > 0
                        && writer.batch_start.elapsed() >= MAX_BATCH_AGE)
                {
                    writer.flush();
                }
            }
            GkLoopEnd::Stopped
        });
        match ran {
            Some(GkLoopEnd::Stopped) => break,
            Some(GkLoopEnd::SeatEmpty) => return close_empty_seat(seat),
            None => {}
        }
        // BRANCH: the panic came while the seat was lent: taken back before the state is touched
        if !closer.held.get() {
            // SAFETY: the writer thread, after `lend`; the old reference is replaced, not used.
            let reclaimed = unsafe { seat.reclaim(spin) };
            closer.held.set(true);
            match reclaimed {
                // SAFETY: as above: this thread holds the seat, and with it the state.
                Some(mut state) => writer = unsafe { state.as_mut() },
                None => return close_empty_seat(seat),
            }
        }
        // A panic in this (a logger that panics every time) leaves the next turn of the loop to go on.
        contain(|| {
            writer.recover();
            log::error!("{}", error::WRITER_CAUGHT_PANIC);
        });
    }

    // BRANCH: an open transaction is rolled back, an open batch committed
    contain(|| {
        if writer.lease.is_some() {
            writer.release(false);
        } else {
            writer.flush();
        }
    });
    // SAFETY: the writer thread holds the seat (it reclaims it before every message), and `writer` is not used again.
    contain(|| unsafe { seat.close() });
}

/// Why the writer's loop ended without a panic.
enum GkLoopEnd {
    /// It was told to, or every sender is gone.
    Stopped,
    /// The seat came back without the writer's state (see `GkWriterSeat::reclaim`).
    SeatEmpty,
}

/// Stops the writer thread without a panic when its state is gone: the seat is closed, and as the queue goes with the
/// thread, every caller is answered `WriterDead`.
fn close_empty_seat(seat: &GkWriterSeat) {
    log::error!("{}", error::WRITER_STATE_GONE);
    // SAFETY: the writer thread, which holds the seat (it was just reclaimed) and has no reference to the state.
    contain(|| unsafe { seat.close() });
}

/// `verb` (`SAVEPOINT `, `ROLLBACK TO `, `RELEASE `) with the savepoint's name quoted. One allocation, sized up front;
/// the name's quotes are doubled as they are copied.
fn savepoint_sql(verb: &str, name: &str) -> String {
    let mut sql = String::with_capacity(verb.len() + name.len() + 2);
    sql.push_str(verb);
    push_quoted_identifier(&mut sql, name);
    sql
}

/// Transaction control inside a command would end the transaction wrapped around it.
#[inline]
fn refuse_transaction_control(sql: &str) -> Result<(), GkSqliteErrorEnum> {
    // BRANCH: BEGIN, COMMIT and the like
    if is_explicit_transaction_sql(sql) {
        return Err(GkSqliteErrorEnum::UseTransactionApi);
    }
    Ok(())
}

/// Steps one prepared statement. Returns the rows it changed or returned, and the rowid to report.
#[inline]
fn run_statement(
    conn: &Connection,
    stmt: &mut Statement<'_>,
    params: &GkSqliteParams,
    sql: &str,
) -> rusqlite::Result<(usize, i64)> {
    // A statement that yields columns (INSERT/UPDATE/DELETE ... RETURNING) must be stepped as a query; SQLite reports
    // this exactly, with no scan of the SQL text.
    let bound = params.bound_to(stmt)?;
    if stmt.column_count() == 0 {
        // SQLite's own count, which `execute` returns, stands over a statement that changes no row (DDL): it would
        // be an earlier write's, another caller's perhaps.
        let before = conn.total_changes();
        stmt.execute(bound)?;
        return Ok((changes_since(conn, before), conn.last_insert_rowid()));
    }
    // BRANCH: a query, which `execute` refuses as rusqlite's does, on the writer as on a reader. A statement about
    // the connection is let through: a `PRAGMA` that sets something may answer with a row. (The text is looked at
    // only here, for a statement that returns rows and writes nothing.)
    // So is `EXPLAIN` of a write, which SQLite does not call read-only: its rows are the plan, not rows written.
    let query = (stmt.readonly() && changes_by_text(sql).is_none()) || stmt.is_explain() != 0;
    // BRANCH: with rusqlite's `extra_check`, refused for having columns; without, at its first row, and one that
    // returns none is `Ok`, as on a reader
    let mut rows = stmt.query(bound)?;
    if query && cfg!(feature = "extra_check") {
        // After the parameters are bound: a wrong number of them is said first, as rusqlite says it.
        return Err(rusqlite::Error::ExecuteReturnedResults);
    }
    let mut count = 0usize;
    while rows.next()?.is_some() {
        if query {
            return Err(rusqlite::Error::ExecuteReturnedResults);
        }
        count += 1;
    }
    // Read after stepping: before it, this is the rowid of an earlier insert. What the statement returns is not
    // looked at: its first column need not be the rowid.
    Ok((count, conn.last_insert_rowid()))
}

/// Runs a command inside a transaction the writer opened around it, where transaction control is refused.
fn execute_write_command(
    conn: &Connection,
    cmd: &GkSqliteWriteCommand,
) -> Result<(usize, i64), GkSqliteErrorEnum> {
    match cmd {
        // The one statement was checked for transaction control before it got here.
        GkSqliteWriteCommand::Execute { sql, params } => {
            let mut stmt = conn.prepare_cached(sql)?;
            Ok(run_statement(conn, &mut stmt, params, sql)?)
        }
        GkSqliteWriteCommand::ExecuteBatch { sql } => {
            // Fetching a statement's text copies it: done only when the batch has a word that needs it.
            let look = batch_needs_a_look(sql);
            let before = conn.total_changes();
            let mut statements = Batch::new(conn, sql);
            while let Some(mut statement) = statements.next()? {
                if look {
                    // BRANCH: SQLite could not copy the text (out of memory, or longer than `SQLITE_LIMIT_LENGTH`), so
                    // it cannot be checked: the batch runs as written instead, which is right whatever it holds
                    let Some(text) = statement.expanded_sql() else {
                        return Err(GkSqliteErrorEnum::UseTransactionApi);
                    };
                    refuse_transaction_control(&text)?;
                    // BRANCH: SQLite would refuse or ignore it here. The same signal sends the batch to run as written.
                    if needs_autocommit(&text) {
                        return Err(GkSqliteErrorEnum::UseTransactionApi);
                    }
                }
                // One step per statement, as `Connection::execute_batch` does.
                statement.raw_query().next()?;
            }
            Ok((changes_since(conn, before), conn.last_insert_rowid()))
        }
        GkSqliteWriteCommand::TransactionStatements { statements } => {
            let mut total_rows = 0;
            // `execute_many` repeats one SQL text: it is checked and looked up once, not once per row.
            let mut last: Option<(&str, CachedStatement<'_>)> = None;
            for (sql, params) in statements {
                let sql: &str = sql;
                let stmt = match &mut last {
                    // BRANCH: the very text of the row before
                    Some((text, stmt)) if std::ptr::eq(*text, sql) => stmt,
                    _ => {
                        refuse_transaction_control(sql)?;
                        // Back to the cache first, where the next lookup may find it.
                        last = None;
                        &mut last.insert((sql, conn.prepare_cached(sql)?)).1
                    }
                };
                let bound = params.bound_to(stmt)?;
                // As `run_statement`: a statement that changes no row is not given an earlier one's count.
                let before = conn.total_changes();
                stmt.execute(bound)?;
                total_rows += changes_since(conn, before);
            }
            Ok((total_rows, conn.last_insert_rowid()))
        }
    }
}

/// Whether the open transaction has a foreign key constraint outstanding: a deferred one that a `COMMIT` now would
/// refuse.
fn breaks_a_deferred_key(conn: &Connection) -> bool {
    let (mut current, mut highest) = (0, 0);
    // SAFETY: the handle is the open connection's, used on the thread that owns it, and the two integers outlive
    // the call, which writes nothing else.
    let code = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_DEFERRED_FKS,
            &mut current,
            &mut highest,
            0,
        )
    };
    code == rusqlite::ffi::SQLITE_OK && current != 0
}

/// Whether a statement that has just finished, with this transaction verb, left something committed.
fn left_committed(conn: &Connection, verb: Option<GkTxnVerb>, readonly: bool) -> bool {
    conn.is_autocommit()
        && match verb {
            Some(GkTxnVerb::Rollback | GkTxnVerb::RollbackTo) => false,
            Some(_) => true,
            None => !readonly,
        }
}

/// Runs one statement as written. Sets `committed` if it committed something.
fn execute_one(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
    committed: &mut bool,
) -> Result<(usize, i64), GkSqliteErrorEnum> {
    // A `BEGIN` that does not say how takes the write lock at once, as `begin_sql` has it.
    let mut stmt = conn.prepare_cached(sql)?;
    // BRANCH: prepared as written first, so that what SQLite refuses of it (a statement after it, a word it does not
    // know) is refused here too, and not dropped with the text
    let sql = if is_deferred_begin(sql) {
        drop(stmt);
        stmt = conn.prepare_cached(constants::SQL_BEGIN_IMMEDIATE)?;
        constants::SQL_BEGIN_IMMEDIATE
    } else {
        sql
    };
    let done = run_statement(conn, &mut stmt, params, sql)?;
    *committed |= left_committed(conn, transaction_verb(sql), stmt.readonly());
    Ok(done)
}

/// Runs a command as written, transaction control included. Sets `committed` once anything is.
fn execute_native(
    conn: &Connection,
    cmd: &GkSqliteWriteCommand,
    committed: &mut bool,
) -> Result<(usize, i64), GkSqliteErrorEnum> {
    match cmd {
        GkSqliteWriteCommand::Execute { sql, params } => execute_one(conn, sql, params, committed),
        GkSqliteWriteCommand::ExecuteBatch { sql } => {
            // Fetching a statement's text copies it: done only when the batch may hold transaction control.
            let control = batch_may_control_transactions(sql);
            let before = conn.total_changes();
            let mut statements = Batch::new(conn, sql);
            while let Some(mut statement) = statements.next()? {
                if control
                    && statement
                        .expanded_sql()
                        .is_some_and(|text| is_deferred_begin(&text))
                {
                    conn.execute_batch(constants::SQL_BEGIN_IMMEDIATE)?;
                    continue;
                }
                let readonly = statement.readonly();
                let mut rows = statement.raw_query();
                // A write on its own commits when it finishes, not at its first row: step to the end to hear of a
                // failure of that COMMIT.
                if rows.next()?.is_some() && !readonly {
                    while rows.next()?.is_some() {}
                }
                drop(rows);
                let verb = if control {
                    // No text (SQLite could not copy it): taken for a `COMMIT` if the connection is back in
                    // autocommit. Publishing a commit that did not happen costs nothing; missing one would leave
                    // it unpublished.
                    statement
                        .expanded_sql()
                        .map_or(Some(GkTxnVerb::Commit), |text| transaction_verb(&text))
                } else {
                    None
                };
                *committed |= left_committed(conn, verb, readonly);
            }
            Ok((changes_since(conn, before), conn.last_insert_rowid()))
        }
        // One atomic unit of its own: a savepoint holds it, inside a transaction or not.
        GkSqliteWriteCommand::TransactionStatements { .. } => execute_write_isolated(conn, cmd),
    }
}

fn execute_read_command(
    conn: &Connection,
    cmd: GkSqliteReadCommand,
) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
    match cmd {
        GkSqliteReadCommand::QueryRow { sql, params } => {
            refuse_transaction_control(&sql)?;
            let mut stmt = conn.prepare_cached(&sql)?;
            let writes = !stmt.readonly();
            let bound = params.bound_to(&stmt)?;
            let mut rows = stmt.query(bound)?;
            let Some(row) = rows.next()? else {
                return Err(GkSqliteErrorEnum::SqliteError(
                    rusqlite::Error::QueryReturnedNoRows,
                ));
            };
            let record = record_from_row(row, column_names_of(row.as_ref())?)?;
            // A write on its own commits when the statement finishes, not at its first row, and dropping `rows` would
            // discard a failure of that COMMIT: step to the end to hear of it.
            if writes {
                while rows.next()?.is_some() {}
            }
            Ok(vec![record])
        }
        GkSqliteReadCommand::QueryAll { sql, params } => {
            refuse_transaction_control(&sql)?;
            records_from_conn(conn, &sql, &params)
        }
    }
}

// ============================================================================
// Row Records
// ============================================================================

/// Runs a query on `conn` and materialises every row. Shared by the readers and the writer.
pub(crate) fn records_from_conn(
    conn: &Connection,
    sql: &str,
    params: &GkSqliteParams,
) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let bound = params.bound_to(&stmt)?;
    let mut rows = stmt.query(bound)?;
    let mut column_names = None;
    let mut records = Vec::new();
    while let Some(row) = rows.next()? {
        // Named from the row: the first step prepares a cached statement again if its table has changed since.
        let names = match &column_names {
            Some(names) => names,
            None => column_names.insert(column_names_of(row.as_ref())?),
        };
        records.push(record_from_row(row, names.clone())?);
    }
    Ok(records)
}

/// The names of a statement's columns. rusqlite panics on a name that is not UTF-8 (a schema written by another
/// program can hold one): that stops here, as the error of this call, and does not unwind through the writer.
fn column_names_of(stmt: &Statement<'_>) -> Result<GkArc<GkColumnNames>, GkSqliteErrorEnum> {
    contain(|| stmt.column_names().map(str::to_owned).collect())
        .map(GkColumnNames::new)
        .ok_or_else(|| {
            GkSqliteErrorEnum::from(rusqlite::Error::InvalidColumnName(
                error::COLUMN_NAME_NOT_UTF8.to_owned(),
            ))
        })
}

fn record_from_row(
    row: &Row<'_>,
    column_names: GkArc<GkColumnNames>,
) -> Result<GkSqliteRowRecord, GkSqliteErrorEnum> {
    let mut values = Vec::with_capacity(column_names.len());
    for column in 0..column_names.len() {
        values.push(row.get(column)?);
    }
    Ok(GkSqliteRowRecord {
        column_names,
        values,
    })
}
