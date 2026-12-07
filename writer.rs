// ============================================================================
// Import Definition
// ============================================================================

use crate::refcount::intrusive_refcount;
use crate::reply::{GkPooledReply, GkReplyReceiver, GkReplySender, reply_channel};
use crate::{
    config::GkConnectionOptions,
    counter::{
        GkCompactStr, GkSqliteCommitCounter, GkSqliteParams, GkSqliteValue, GkSqliteWriteOutcome,
    },
    erased::erased_closure,
    error::GkSqliteErrorEnum,
    queue::{GkQueueError, GkWriterQueueConfig, GkWriterRx, GkWriterTx, writer_queue},
    router::is_explicit_transaction_sql,
    sqltext::GkSqlText,
    thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::{
    Batch, Connection, OpenFlags, Params, Row, fallible_iterator::FallibleIterator, types::ValueRef,
};
use smallvec::SmallVec;
use std::{
    collections::VecDeque,
    fmt,
    ops::Deref,
    sync::atomic::{AtomicU8, AtomicU32, Ordering},
    thread::JoinHandle,
    time::{Duration, Instant},
};

// ============================================================================
// Control Constants Definition
// ============================================================================

pub const CTL_COMMIT: u32 = 1;
pub const CTL_SET_AUTOCOMMIT: u32 = 2;
pub const CTL_SET_BATCH: u32 = 3;
pub const CTL_CHECKPOINT: u32 = 4;
pub const CTL_SHUTDOWN: u32 = 5;

// ============================================================================
// Message & Command Definitions
// ============================================================================

/// The column names of one result set, shared by its rows as `GkRefCounted<GkColumnNames>`.
pub struct GkColumnNames {
    refs: AtomicU32,
    names: Box<[Box<str>]>,
}

intrusive_refcount!(GkColumnNames);

impl GkColumnNames {
    pub fn new(names: Box<[Box<str>]>) -> GkRefCounted<Self> {
        Self {
            refs: AtomicU32::new(0),
            names,
        }
        .into_counted()
    }
}

impl Deref for GkColumnNames {
    type Target = [Box<str>];
    #[inline]
    fn deref(&self) -> &[Box<str>] {
        &self.names
    }
}

impl fmt::Debug for GkColumnNames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.names, f)
    }
}

#[derive(Clone)]
pub struct GkSqliteRowRecord {
    pub column_names: GkRefCounted<GkColumnNames>,
    pub values: SmallVec<[GkSqliteValue; 8]>,
}

impl fmt::Debug for GkSqliteRowRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkSqliteRowRecord")
            .field("column_names", &*self.column_names)
            .field("values", &self.values)
            .finish()
    }
}

erased_closure!(
    /// A write transaction body run on the writer thread.
    pub struct GkTransactionBody: FnOnce(conn: &mut Connection) -> Result<(), GkSqliteErrorEnum>
);
/// Where the writer reports the outcome of one write.
type GkWriteReply = GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>;
/// A session waiting for the writer: id, reply channel, time queued.
type GkPendingSession = (u64, GkReplySender<Result<u64, GkSqliteErrorEnum>>, Instant);

/// A write that arrived while a session held the writer.
enum GkQueuedWrite {
    /// A write command, to run in a batch.
    Command(GkSqliteWriteCommand, GkWriteReply),
    /// A writing statement that returns rows (`INSERT ... RETURNING`), to run on its own.
    Returning(
        GkSqliteReadCommand,
        GkReplySender<Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>>,
    ),
}

/// A session left idle this long is rolled back. A session is a plain id, so nothing else ends one its owner forgot.
const SESSION_IDLE_LIMIT: Duration = Duration::from_secs(15);
/// Non-autocommit mode: a batch open this long is committed even though more writes are queued.
const MAX_BATCH_AGE: Duration = Duration::from_millis(5);

#[derive(Debug, Clone)]
pub enum GkSqliteWriteCommand {
    /// Single parameterized execution (zero allocation for <= 4 params and strings <= 24 bytes)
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
        cmd: GkSqliteWriteCommand,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// Concrete structured read fallback when min_seq timeout expires
    ReadFallback {
        cmd: GkSqliteReadCommand,
        reply: GkReplySender<Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>>,
    },
    /// Programmatic transaction closure.
    /// STRICT REQUIREMENT: Closures MUST NOT perform external network/disk I/O
    /// or acquire synchronization locks, preventing worker thread stalls.
    TransactionClosure {
        closure: GkTransactionBody,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// Session transaction begin (leases writer thread for async transactions)
    BeginSession {
        reply: GkReplySender<Result<u64, GkSqliteErrorEnum>>,
    },
    /// Session write command execution
    SessionExecute {
        session_id: u64,
        cmd: GkSqliteWriteCommand,
        reply: GkReplySender<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
    },
    /// Session query execution (runs on writer connection to see uncommitted writes)
    SessionQuery {
        session_id: u64,
        cmd: GkSqliteReadCommand,
        reply: GkReplySender<Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>>,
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
    /// Low-overhead control command
    Control {
        cmd: u32,
        arg: u64,
        reply: Option<GkReplySender<Result<u64, GkSqliteErrorEnum>>>,
    },
}

// ============================================================================
// Writer Worker Thread
// ============================================================================

/// The writer's autocommit mode (1 on, 0 off): the writer thread sets it, the handle reads it.
struct GkAutocommitFlag {
    refs: AtomicU32,
    mode: AtomicU8,
}

intrusive_refcount!(GkAutocommitFlag);

pub struct GkSqliteWriterHandle {
    sender: GkRefCounted<GkWriterTx<GkSqliteMsg>>,
    thread: Option<JoinHandle<()>>,
    committed: GkRefCounted<GkSqliteCommitCounter>,
    autocommit_mode: GkRefCounted<GkAutocommitFlag>,
}

impl GkSqliteWriterHandle {
    pub fn new(
        path: &str,
        queue: &GkWriterQueueConfig,
        committed: GkRefCounted<GkSqliteCommitCounter>,
        options: GkConnectionOptions,
        thread_options: &GkThreadOptions,
    ) -> Result<Self, GkSqliteErrorEnum> {
        let (sender, receiver) = writer_queue::<GkSqliteMsg>(queue)
            .map_err(|e| GkSqliteErrorEnum::InvalidInput(e.message()))?;
        let path_string = path.to_string();
        let committed_clone = committed.clone();
        let autocommit_mode = GkAutocommitFlag {
            refs: AtomicU32::new(0),
            mode: AtomicU8::new(1),
        }
        .into_counted();
        let autocommit_mode_clone = autocommit_mode.clone();

        let (ready_tx, ready_rx) = reply_channel();
        let thread_handle = thread_options
            .spawn_thread(0, move || {
                run_writer_loop(
                    &path_string,
                    receiver,
                    committed_clone,
                    autocommit_mode_clone,
                    options,
                    ready_tx,
                );
            })
            .map_err(|e| {
                // The error enum cannot carry the cause.
                log::error!("SQLite writer thread could not be spawned: {e}");
                GkSqliteErrorEnum::InvalidInput("Failed to spawn sqlite writer thread")
            })?;

        ready_rx
            .wait()
            .map_err(|_| GkSqliteErrorEnum::WriterDead)??;

        Ok(Self {
            sender,
            thread: Some(thread_handle),
            committed,
            autocommit_mode,
        })
    }

    #[inline(always)]
    pub fn sender(&self) -> &GkRefCounted<GkWriterTx<GkSqliteMsg>> {
        &self.sender
    }

    #[inline(always)]
    pub fn committed(&self) -> &GkSqliteCommitCounter {
        &self.committed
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

    /// [`submit`](Self::submit), then blocks for the reply.
    pub(crate) fn call<T>(
        &self,
        msg: impl FnOnce(GkReplySender<Result<T, GkSqliteErrorEnum>>) -> GkSqliteMsg,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        Result<T, GkSqliteErrorEnum>: GkPooledReply,
    {
        self.submit(msg)?
            .wait()
            .map_err(|_| GkSqliteErrorEnum::WriterDead)?
    }

    fn control(&self, cmd: u32, arg: u64) -> Result<(), GkSqliteErrorEnum> {
        self.call(|reply| GkSqliteMsg::Control {
            cmd,
            arg,
            reply: Some(reply),
        })
        .map(|_| ())
    }

    pub fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.control(CTL_SET_AUTOCOMMIT, u64::from(enabled))
    }

    #[inline(always)]
    pub fn is_autocommit_mode(&self) -> bool {
        self.autocommit_mode.mode.load(Ordering::Acquire) == 1
    }

    pub fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum> {
        self.control(CTL_CHECKPOINT, 0)
    }

    /// Stops the writer after it has run what is queued (an open session is rolled back instead) and joins it.
    /// `WriterDead` when the writer had panicked.
    pub fn shutdown(&mut self) -> Result<(), GkSqliteErrorEnum> {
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
            log::error!("SQLite writer thread panicked");
            result = Err(GkSqliteErrorEnum::WriterDead);
        }
        // The writer is gone; free this thread's now-useless sender slab.
        self.sender.release_thread_sender();
        result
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
#[inline]
fn exec_cached(conn: &Connection, sql: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(sql)?.execute([])?;
    Ok(())
}

/// Per-write savepoint. Each one is released or rolled back before the next begins, so a single
/// fixed name is enough (and keeps the SQL text constant, hence cacheable).
#[inline]
fn sp_begin(conn: &Connection) -> rusqlite::Result<()> {
    exec_cached(conn, "SAVEPOINT gk_sp")
}

#[inline]
fn sp_release(conn: &Connection) -> rusqlite::Result<()> {
    exec_cached(conn, "RELEASE gk_sp")
}

/// Undoes the writes since `sp_begin`. If that cannot be done on its own, the whole transaction goes: `settle` then
/// fails the batch, instead of committing a write that is reported as failed.
fn sp_rollback(conn: &Connection) {
    let undone = exec_cached(conn, "ROLLBACK TO gk_sp").and_then(|()| sp_release(conn));
    // BRANCH: still in a transaction that holds the failed write (SQLite may have ended it itself)
    if let Err(e) = undone
        && !conn.is_autocommit()
    {
        log::error!("SQLite savepoint rollback failed: {e:?}; rolling the batch back");
        if let Err(e) = exec_cached(conn, "ROLLBACK") {
            log::error!("SQLite ROLLBACK failed: {e:?}");
        }
    }
}

/// Runs one write command atomically inside the open transaction.
///
/// A single `Execute` is one SQLite statement, and SQLite already undoes a failed statement on its
/// own, so it skips the `SAVEPOINT`/`RELEASE` round trip. Multi-statement commands keep the savepoint
/// so a failure part-way through leaves no partial effects.
#[inline]
fn execute_write_isolated(
    conn: &Connection,
    cmd: GkSqliteWriteCommand,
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
            sp_rollback(conn);
            Err(e)
        }
    }
}

struct GkSqlitePendingAck {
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
    Ok(conn)
}

/// The writer thread's state: the connection, the open batch of writes and the session lease.
struct GkWriter {
    conn: Connection,
    committed: GkRefCounted<GkSqliteCommitCounter>,
    autocommit_mode: GkRefCounted<GkAutocommitFlag>,
    /// The last sequence number handed out; ahead of `committed` while a transaction is open.
    seq: u64,
    busy_timeout: Duration,
    max_batch: usize,
    /// Writes waiting for the batch's COMMIT.
    acks: Vec<GkSqlitePendingAck>,
    /// Writes taken into the open batch, failed ones included. 0: no batch is open.
    batch_len: usize,
    batch_start: Instant,
    /// The session holding the writer: its id and when it was last used.
    session: Option<(u64, Instant)>,
    next_session_id: u64,
    pending_sessions: VecDeque<GkPendingSession>,
    /// Writes that arrived while a session held the writer, with the time each was queued.
    pending_writes: VecDeque<(GkQueuedWrite, Instant)>,
}

impl GkWriter {
    /// Takes one more write into the batch, opening its transaction first.
    fn join_batch(&mut self) -> rusqlite::Result<()> {
        // BRANCH: the first write of a batch
        if self.batch_len == 0 {
            exec_cached(&self.conn, "BEGIN IMMEDIATE")?;
            self.batch_start = Instant::now();
        }
        self.batch_len += 1;
        Ok(())
    }

    fn write(&mut self, cmd: GkSqliteWriteCommand, reply: GkWriteReply) {
        // BRANCH: no transaction, no write
        if let Err(e) = self.join_batch() {
            reply.send(Err(GkSqliteErrorEnum::SqliteError(e)));
            return;
        }
        let result = execute_write_isolated(&self.conn, cmd);
        self.settle(result, reply);
    }

    fn transaction(&mut self, closure: GkTransactionBody, reply: GkWriteReply) {
        // BRANCH: no transaction or no savepoint, no closure
        if let Err(e) = self.join_batch().and_then(|()| sp_begin(&self.conn)) {
            reply.send(Err(GkSqliteErrorEnum::SqliteError(e)));
            return;
        }
        let result = match closure.call(&mut self.conn) {
            Ok(()) => {
                // A savepoint left open is committed with the batch.
                let _ = sp_release(&self.conn);
                Ok((0, self.conn.last_insert_rowid()))
            }
            Err(e) => {
                sp_rollback(&self.conn);
                Err(e)
            }
        };
        self.settle(result, reply);
    }

    /// Files the result of one batched write: an error is answered now, a success with the COMMIT.
    fn settle(&mut self, result: Result<(usize, i64), GkSqliteErrorEnum>, reply: GkWriteReply) {
        // BRANCH: SQLite ends the whole transaction on some failures (`OR ROLLBACK`, `RAISE(ROLLBACK)`, a full
        // disk). The earlier writes of the batch are gone with it.
        if self.conn.is_autocommit() {
            const REASON: &str = "the transaction of this batch was rolled back";
            self.fail_batch(rusqlite::ffi::SQLITE_ABORT, REASON);
            reply.send(Err(match result {
                Err(e) => e,
                Ok(_) => write_failure(rusqlite::ffi::SQLITE_ABORT, REASON),
            }));
            return;
        }
        match result {
            Ok((rows, last_insert_rowid)) => {
                self.seq += 1;
                self.acks.push(GkSqlitePendingAck {
                    reply,
                    rows,
                    seq: self.seq,
                    last_insert_rowid,
                });
            }
            Err(e) => reply.send(Err(e)),
        }
    }

    /// Commits the open batch and acknowledges its writes. Does nothing without one.
    fn flush(&mut self) {
        // BRANCH: no batch (a session's transaction is not a batch)
        if self.batch_len == 0 {
            return;
        }
        match exec_cached(&self.conn, "COMMIT") {
            Ok(()) => {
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
            Err(e) => {
                log::error!("SQLite COMMIT failed: {:?}; rolling back", e);
                // The code of the failure itself: a caller may retry on BUSY, and must not on a broken constraint.
                let code = match &e {
                    rusqlite::Error::SqliteFailure(failure, _) => failure.extended_code,
                    _ => rusqlite::ffi::SQLITE_ERROR,
                };
                self.fail_batch(code, &format!("Commit failed: {:?}", e));
            }
        }
    }

    /// Ends the batch without committing and fails the writes waiting for it.
    fn fail_batch(&mut self, code: i32, reason: &str) {
        self.rollback();
        self.batch_len = 0;
        for ack in self.acks.drain(..) {
            ack.reply.send(Err(write_failure(code, reason)));
        }
    }

    /// Undoes the open transaction, if SQLite has not done so itself.
    fn rollback(&mut self) {
        // BRANCH: still in a transaction
        if !self.conn.is_autocommit()
            && let Err(e) = exec_cached(&self.conn, "ROLLBACK")
        {
            log::error!("SQLite ROLLBACK failed: {:?}", e);
        }
        self.seq = self.committed.load(Ordering::Acquire);
    }

    /// Leases the writer to session `id`. `false` when its transaction cannot start (the caller is told why).
    fn start_session(
        &mut self,
        id: u64,
        reply: GkReplySender<Result<u64, GkSqliteErrorEnum>>,
    ) -> bool {
        match exec_cached(&self.conn, "BEGIN IMMEDIATE") {
            Ok(()) => {
                self.session = Some((id, Instant::now()));
                reply.send(Ok(id));
                true
            }
            Err(e) => {
                reply.send(Err(GkSqliteErrorEnum::SqliteError(e)));
                false
            }
        }
    }

    fn begin_session(&mut self, reply: GkReplySender<Result<u64, GkSqliteErrorEnum>>) {
        // Expire queued sessions that waited too long (they are in queue order, oldest first)
        let expired = self
            .pending_sessions
            .iter()
            .take_while(|(_, _, queued_at)| queued_at.elapsed() > self.busy_timeout)
            .count();
        for (_, reply, _) in self.pending_sessions.drain(..expired) {
            reply.send(Err(GkSqliteErrorEnum::Timeout));
        }
        let id = self.next_session_id;
        self.next_session_id += 1;
        // BRANCH: the writer is free, or the session waits for its turn
        if self.session.is_none() {
            self.start_session(id, reply);
        } else {
            self.pending_sessions.push_back((id, reply, Instant::now()));
        }
    }

    /// The session is over (its transaction already ended): hand the writer to the next queued session, or else run
    /// the writes that waited.
    fn release_session(&mut self) {
        self.session = None;
        while let Some((id, reply, queued_at)) = self.pending_sessions.pop_front() {
            // BRANCH: expired, started, or failed to start (try the next one)
            if queued_at.elapsed() > self.busy_timeout {
                reply.send(Err(GkSqliteErrorEnum::Timeout));
            } else if self.start_session(id, reply) {
                return;
            }
        }
        while let Some((write, queued_at)) = self.pending_writes.pop_front() {
            let expired = queued_at.elapsed() > self.busy_timeout;
            match write {
                GkQueuedWrite::Command(_, reply) if expired => {
                    reply.send(Err(GkSqliteErrorEnum::Timeout));
                }
                GkQueuedWrite::Returning(_, reply) if expired => {
                    reply.send(Err(GkSqliteErrorEnum::Timeout));
                }
                GkQueuedWrite::Command(cmd, reply) => self.write(cmd, reply),
                GkQueuedWrite::Returning(cmd, reply) => {
                    // It runs outside a batch, after the writes queued before it are committed.
                    self.flush();
                    reply.send(execute_read_command(&self.conn, cmd));
                }
            }
        }
    }

    /// Whether the statement of `cmd` changes the database. Not every command on the read path does: the router also
    /// sends some `PRAGMA` reads to the writer.
    fn writes(&self, cmd: &GkSqliteReadCommand) -> bool {
        let (GkSqliteReadCommand::QueryRow { sql, .. } | GkSqliteReadCommand::QueryAll { sql, .. }) =
            cmd;
        let text = sql.trim().trim_end_matches(';').trim_end();
        // BRANCH: SQLite calls reading the journal mode a write
        if text.eq_ignore_ascii_case("PRAGMA journal_mode") {
            return false;
        }
        // A statement that does not prepare is treated as a write: it reports its error when its turn comes.
        self.conn
            .prepare_cached(sql)
            .map_or(true, |statement| !statement.readonly())
    }

    /// Whether `id` holds the writer; marks it as used if so.
    fn touch_session(&mut self, id: u64) -> bool {
        match &mut self.session {
            Some((active, used)) if *active == id => {
                *used = Instant::now();
                true
            }
            _ => false,
        }
    }

    /// Runs a statement of session `id` and replies. If the session's transaction is gone afterwards (SQLite rolls it
    /// back on some failures), the session ends, so that its later statements cannot run outside a transaction.
    fn in_session<T>(
        &mut self,
        id: u64,
        reply: GkReplySender<Result<T, GkSqliteErrorEnum>>,
        run: impl FnOnce(&mut Self) -> Result<T, GkSqliteErrorEnum>,
    ) {
        // BRANCH: not the active session
        if !self.touch_session(id) {
            reply.send(Err(invalid_session()));
            return;
        }
        let result = run(self);
        let lost = self.conn.is_autocommit();
        reply.send(result);
        // BRANCH: the session's transaction is gone
        if lost {
            self.rollback();
            self.release_session();
        }
    }

    fn end_session(&mut self, id: u64, commit: bool, reply: Option<GkWriteReply>) {
        // BRANCH: not the active session
        if !self.touch_session(id) {
            if let Some(r) = reply {
                r.send(Err(invalid_session()));
            }
            return;
        }
        let last_insert_rowid = self.conn.last_insert_rowid();
        let outcome = if commit {
            match exec_cached(&self.conn, "COMMIT") {
                Ok(()) => {
                    self.seq += 1;
                    self.committed.store(self.seq, Ordering::Release);
                    Ok(GkSqliteWriteOutcome {
                        rows: 0,
                        seq: self.seq,
                        last_insert_rowid,
                    })
                }
                Err(e) => {
                    log::error!("SQLite session COMMIT failed: {:?}; rolling back", e);
                    self.rollback();
                    Err(GkSqliteErrorEnum::SqliteError(e))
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
        if let Some(r) = reply {
            r.send(outcome);
        }
        self.release_session();
    }

    /// Runs a control command and replies.
    fn control(
        &mut self,
        cmd: u32,
        arg: u64,
        reply: Option<GkReplySender<Result<u64, GkSqliteErrorEnum>>>,
    ) {
        let committed = || self.committed.load(Ordering::Acquire);
        let result = match cmd {
            CTL_COMMIT | CTL_SHUTDOWN => Ok(committed()),
            CTL_SET_AUTOCOMMIT => {
                let mode = u8::from(arg != 0);
                self.autocommit_mode.mode.store(mode, Ordering::Release);
                Ok(u64::from(mode))
            }
            CTL_SET_BATCH => {
                self.max_batch = (arg as usize).max(1);
                Ok(self.max_batch as u64)
            }
            CTL_CHECKPOINT => self
                .conn
                .execute_batch("PRAGMA wal_checkpoint(PASSIVE);")
                .map(|()| committed())
                .map_err(GkSqliteErrorEnum::SqliteError),
            _ => Err(GkSqliteErrorEnum::InvalidInput("Unknown control command")),
        };
        if let Some(reply) = reply {
            reply.send(result);
        }
    }
}

fn invalid_session() -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::InvalidInput("Invalid or expired session ID")
}

/// The error of a write that was lost with its transaction.
fn write_failure(code: i32, reason: &str) -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(code),
        Some(reason.to_owned()),
    ))
}

fn run_writer_loop(
    path: &str,
    mut receiver: GkWriterRx<GkSqliteMsg>,
    committed: GkRefCounted<GkSqliteCommitCounter>,
    autocommit_mode: GkRefCounted<GkAutocommitFlag>,
    options: GkConnectionOptions,
    ready_tx: GkReplySender<Result<(), GkSqliteErrorEnum>>,
) {
    let busy_timeout = options.busy_timeout;
    let conn = match open_writer_connection(path, &options) {
        // BRANCH: Successfully opened write connection
        Ok(c) => {
            ready_tx.send(Ok(()));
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
    let mut writer = GkWriter {
        conn,
        seq: committed.load(Ordering::Acquire),
        committed,
        autocommit_mode,
        busy_timeout,
        max_batch: 64,
        acks: Vec::with_capacity(64),
        batch_len: 0,
        batch_start: Instant::now(),
        session: None,
        next_session_id: 1,
        pending_sessions: VecDeque::new(),
        pending_writes: VecDeque::new(),
    };

    loop {
        // BRANCH: an idle session is rolled back, however busy the queue is
        if let Some((id, used)) = writer.session
            && used.elapsed() >= SESSION_IDLE_LIMIT
        {
            log::warn!(
                "SQLite session {id} was idle for {:?}; rolling back",
                used.elapsed()
            );
            writer.rollback();
            writer.release_session();
            continue;
        }

        let msg = match receiver.try_recv() {
            Some(msg) => msg,
            None if closing => break,
            None => {
                // The queue is drained: commit and acknowledge, then sleep until a producer wakes us.
                writer.flush();
                let received = match writer.session {
                    // BRANCH: wake up in time to roll an idle session back
                    Some((_, used)) => {
                        receiver.recv_timeout(SESSION_IDLE_LIMIT.saturating_sub(used.elapsed()))
                    }
                    None => receiver.recv(),
                };
                match received {
                    Ok(msg) => msg,
                    Err(GkQueueError::TIMEOUT) => continue,
                    Err(_) => break,
                }
            }
        };

        let autocommit = writer.autocommit_mode.mode.load(Ordering::Relaxed) != 0;
        let is_closure = matches!(msg, GkSqliteMsg::TransactionClosure { .. });
        // Only writes share a transaction (and closures, outside autocommit mode): anything else runs after the
        // batch is committed.
        if !(matches!(msg, GkSqliteMsg::Write { .. }) || (is_closure && !autocommit)) {
            writer.flush();
        }

        match msg {
            GkSqliteMsg::Write { cmd, reply } => {
                // BRANCH: buffer the write while a session holds the writer
                if writer.session.is_some() {
                    writer
                        .pending_writes
                        .push_back((GkQueuedWrite::Command(cmd, reply), Instant::now()));
                } else {
                    writer.write(cmd, reply);
                }
            }
            GkSqliteMsg::TransactionClosure { closure, reply } => {
                // BRANCH: a closure cannot wait behind a session
                if writer.session.is_some() {
                    reply.send(Err(GkSqliteErrorEnum::Timeout));
                } else {
                    writer.transaction(closure, reply);
                }
            }
            GkSqliteMsg::BeginSession { reply } => writer.begin_session(reply),
            GkSqliteMsg::SessionExecute {
                session_id,
                cmd,
                reply,
            } => writer.in_session(session_id, reply, |writer| {
                let (rows, last_insert_rowid) = execute_write_command(&writer.conn, cmd)?;
                writer.seq += 1;
                Ok(GkSqliteWriteOutcome {
                    rows,
                    seq: writer.seq,
                    last_insert_rowid,
                })
            }),
            GkSqliteMsg::SessionQuery {
                session_id,
                cmd,
                reply,
            } => writer.in_session(session_id, reply, |writer| {
                execute_read_command(&writer.conn, cmd)
            }),
            GkSqliteMsg::SessionSavepoint {
                session_id,
                action,
                reply,
            } => writer.in_session(session_id, reply, |writer| {
                let (verb, name) = match &action {
                    GkSavepointAction::Savepoint(name) => ("SAVEPOINT", name),
                    GkSavepointAction::RollbackTo(name) => ("ROLLBACK TO", name),
                    GkSavepointAction::Release(name) => ("RELEASE", name),
                };
                let sql = format!("{verb} \"{}\";", name.replace('"', "\"\""));
                Ok(writer.conn.execute_batch(&sql)?)
            }),
            GkSqliteMsg::EndSession {
                session_id,
                commit,
                reply,
            } => writer.end_session(session_id, commit, reply),
            GkSqliteMsg::ReadFallback { cmd, reply } => {
                // BRANCH: a write must not join a session's transaction, where a rollback would undo it
                if writer.session.is_some() && writer.writes(&cmd) {
                    writer
                        .pending_writes
                        .push_back((GkQueuedWrite::Returning(cmd, reply), Instant::now()));
                } else {
                    reply.send(execute_read_command(&writer.conn, cmd));
                }
            }
            GkSqliteMsg::Control { cmd, arg, reply } => {
                // BRANCH: shutdown rolls the open session back and exits; other controls wait for it to end
                if writer.session.is_some() {
                    if cmd == CTL_SHUTDOWN {
                        // What waits behind the session fails with it, so there is nothing left to run.
                        writer.rollback();
                        writer.control(cmd, arg, reply);
                        break;
                    }
                    if let Some(r) = reply {
                        r.send(Err(GkSqliteErrorEnum::Timeout));
                    }
                    continue;
                }
                // Writes that other threads queued earlier can arrive after this message: run them, then stop.
                closing |= cmd == CTL_SHUTDOWN;
                writer.control(cmd, arg, reply);
            }
        }

        // BRANCH: an autocommit closure stands alone; a batch ends when it is full or, outside autocommit, old
        if (is_closure && autocommit)
            || writer.batch_len >= writer.max_batch
            || (!autocommit
                && writer.batch_len > 0
                && writer.batch_start.elapsed() >= MAX_BATCH_AGE)
        {
            writer.flush();
        }
    }

    // BRANCH: an open session is rolled back, an open batch committed
    if writer.session.is_some() {
        writer.rollback();
    } else {
        writer.flush();
    }
}

/// Transaction control inside a command would end the transaction the writer or a session holds.
#[inline]
fn refuse_transaction_control(sql: &str) -> Result<(), GkSqliteErrorEnum> {
    // BRANCH: BEGIN, COMMIT and the like
    if is_explicit_transaction_sql(sql) {
        return Err(GkSqliteErrorEnum::UseTransactionApi);
    }
    Ok(())
}

fn execute_write_command(
    conn: &Connection,
    cmd: GkSqliteWriteCommand,
) -> Result<(usize, i64), GkSqliteErrorEnum> {
    match cmd {
        GkSqliteWriteCommand::Execute { sql, params } => {
            refuse_transaction_control(&sql)?;
            let mut stmt = conn.prepare_cached(&sql)?;
            // A statement that yields columns (INSERT/UPDATE/DELETE ... RETURNING) must be stepped
            // as a query; SQLite reports this exactly, with no scan of the SQL text.
            if stmt.column_count() > 0 {
                let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
                let mut returned_id = None;
                let mut count = 0usize;
                while let Some(row) = rows.next()? {
                    if count == 0
                        && let Ok(ValueRef::Integer(i)) = row.get_ref(0)
                    {
                        returned_id = Some(i);
                    }
                    count += 1;
                }
                // Read after stepping: before it, this is the rowid of an earlier insert.
                Ok((
                    count,
                    returned_id.unwrap_or_else(|| conn.last_insert_rowid()),
                ))
            } else {
                let rows = stmt.execute(rusqlite::params_from_iter(params.iter()))?;
                Ok((rows, conn.last_insert_rowid()))
            }
        }
        GkSqliteWriteCommand::ExecuteBatch { sql } => {
            let mut statements = Batch::new(conn, &sql);
            while let Some(mut statement) = statements.next()? {
                refuse_transaction_control(&statement.expanded_sql().unwrap_or_default())?;
                // One step per statement, as `Connection::execute_batch` does.
                statement.raw_query().next()?;
            }
            Ok((0, conn.last_insert_rowid()))
        }
        GkSqliteWriteCommand::TransactionStatements { statements } => {
            let mut total_rows = 0;
            for (sql, params) in statements {
                refuse_transaction_control(&sql)?;
                let mut stmt = conn.prepare_cached(&sql)?;
                total_rows += stmt.execute(rusqlite::params_from_iter(params.iter()))?;
            }
            Ok((total_rows, conn.last_insert_rowid()))
        }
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
            let column_names = column_names_of(&stmt);
            let writes = !stmt.readonly();
            let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
            let Some(row) = rows.next()? else {
                return Err(GkSqliteErrorEnum::SqliteError(
                    rusqlite::Error::QueryReturnedNoRows,
                ));
            };
            let record = record_from_row(row, column_names)?;
            // A write on its own commits when the statement finishes, not at its first row, and dropping `rows` would
            // discard a failure of that COMMIT: step to the end to hear of it.
            if writes {
                while rows.next()?.is_some() {}
            }
            Ok(vec![record])
        }
        GkSqliteReadCommand::QueryAll { sql, params } => {
            refuse_transaction_control(&sql)?;
            records_from_conn(conn, &sql, rusqlite::params_from_iter(params.iter()))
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
    params: impl Params,
) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let column_names = column_names_of(&stmt);
    let mut rows = stmt.query(params)?;
    let mut records = Vec::new();
    while let Some(row) = rows.next()? {
        records.push(record_from_row(row, column_names.clone())?);
    }
    Ok(records)
}

fn column_names_of(stmt: &rusqlite::Statement<'_>) -> GkRefCounted<GkColumnNames> {
    GkColumnNames::new(stmt.column_names().map(Box::from).collect())
}

fn record_from_row(
    row: &Row<'_>,
    column_names: GkRefCounted<GkColumnNames>,
) -> Result<GkSqliteRowRecord, GkSqliteErrorEnum> {
    let mut values = SmallVec::with_capacity(column_names.len());
    for column in 0..column_names.len() {
        values.push(row.get(column)?);
    }
    Ok(GkSqliteRowRecord {
        column_names,
        values,
    })
}
