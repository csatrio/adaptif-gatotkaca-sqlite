//! Transaction and savepoint guards for async code: [`GkAsyncTransaction`] and [`GkAsyncSavepoint`], whose methods
//! return futures instead of blocking.
//!
//! A guard is a session, as the synchronous guards are: it holds the writer until it ends, and every write of other
//! callers waits for it. It belongs to no thread: [`GkAsyncTransaction`] owns a handle to its database and is
//! `Send + 'static`, so a task may hold it across `.await` and move between threads; reads through it run on the
//! writer and see its uncommitted writes.
//!
//! `Drop` cannot wait, so a guard dropped unended asks for its undo without waiting for it:
//! - a transaction sends its `ROLLBACK` at once;
//! - a savepoint records its `ROLLBACK TO` and `RELEASE`, and the transaction sends them ahead of its next message,
//!   from the same thread, so they cannot be overtaken (messages from different threads may be).
//!
//! The same holds for the guard's own messages: await each before the next, as a task does, to keep them in order.

// ============================================================================
// Import Definition
// ============================================================================

use crate::async_api::statement_args;
use crate::error;
use crate::helpers::constants;
use crate::{
    GkCompactStr, GkPanicError, GkParams, GkSavepointAction, GkSqlText, GkSqliteDb, GkSqliteFuture,
    GkSqliteRowRecord, GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    helpers::text::GkDecimal,
    reply::GkReplyReceiver,
    sync_api::inserted_rowid,
    writer::{
        GkBeginTicket, GkCallerId, GkInternalMsg, GkSqliteMsg, GkSqliteReadCommand,
        GkSqliteWriteCommand,
    },
};
use adaptif_gatotkaca_arc::GkArc;
use adaptif_gatotkaca_utils::gk_allow_blocking;
use rusqlite::{Row, TransactionBehavior};
use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

// ============================================================================
// Session Definition
// ============================================================================

/// What a guard and the savepoints in it share: the session, and what dropped savepoints left to undo.
struct GkAsyncSession {
    /// Savepoints whose guards were dropped unended, innermost first: undone ahead of the session's next message.
    unwind: Vec<GkCompactStr>,
    db: GkArc<GkSqliteDb>,
    id: u64,
}

impl GkAsyncSession {
    /// Sends the undo of the dropped savepoints, ahead of the message the caller sends next from this thread.
    fn send_unwind(&mut self) {
        if self.unwind.is_empty() {
            return;
        }
        let names = std::mem::take(&mut self.unwind);
        // `Err`: the writer is gone, and the message sent next fails with it.
        let _ = self.send(GkSqliteMsg::Internal(GkInternalMsg::session_unwind(
            self.id, names,
        )));
    }

    fn send(&self, msg: GkSqliteMsg) -> Result<(), GkSqliteErrorEnum> {
        self.db
            .writer
            .sender()
            .send(msg)
            .map_err(|_| GkSqliteErrorEnum::WriterDead)
    }

    fn execute(&mut self, cmd: GkSqliteWriteCommand) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_writer(self.db.writer.submit(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        }))
    }

    fn query(&mut self, cmd: GkSqliteReadCommand) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_rows(
            self.db.writer.submit(|reply| GkSqliteMsg::SessionQuery {
                session_id,
                cmd,
                reply,
            }),
            |rows| rows.records,
        )
    }

    fn savepoint(&mut self, action: GkSavepointAction) -> GkSqliteFuture<()> {
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_writer(
            self.db
                .writer
                .submit(|reply| GkSqliteMsg::SessionSavepoint {
                    session_id,
                    action,
                    reply,
                }),
        )
    }

    /// Releases a guard's savepoint; the writer undoes it if it cannot be released.
    fn guard_release(&mut self, name: GkCompactStr) -> GkSqliteFuture<()> {
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_writer(self.db.writer.submit(|reply| {
            GkSqliteMsg::Internal(GkInternalMsg::guard_release(session_id, name, reply))
        }))
    }

    fn end(&mut self, commit: bool) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_writer(self.db.writer.submit(|reply| GkSqliteMsg::EndSession {
            session_id,
            commit,
            reply: Some(reply),
        }))
    }

    /// Rolls the session back without waiting: for `Drop`.
    fn end_unanswered(&self) {
        // `Err`: the writer is gone, and the session with it.
        let _ = self.send(GkSqliteMsg::EndSession {
            session_id: self.id,
            commit: false,
            reply: None,
        });
    }
}

/// The statement methods of an async guard, which run in its session. Each returns a future; the statement is sent
/// when the method is called, and dropping the future does not take it back.
macro_rules! async_statements {
    () => {
        /// Runs a statement in the transaction, as rusqlite's `execute`.
        pub fn execute(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
        ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
            let params = statement_args!(params);
            self.session().execute(GkSqliteWriteCommand::Execute {
                sql: sql.into(),
                params,
            })
        }

        /// Runs a batch of statements in the transaction, as rusqlite's `execute_batch`.
        pub fn execute_batch(
            &mut self,
            sql: impl Into<GkSqlText>,
        ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
            self.session()
                .execute(GkSqliteWriteCommand::ExecuteBatch { sql: sql.into() })
        }

        /// Runs an `INSERT` of one row in the transaction, and gives its rowid.
        pub fn execute_insert(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
        ) -> GkSqliteFuture<i64> {
            GkSqliteFuture::from_outcome(self.execute(sql, params), inserted_rowid)
        }

        /// Every row of a query as values, inside the transaction.
        pub fn query_records(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
        ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
            let params = statement_args!(params);
            self.session().query(GkSqliteReadCommand::QueryAll {
                sql: sql.into(),
                params,
            })
        }

        /// The first row of a query, inside the transaction, as rusqlite's `query_row`. `f` runs when the rows are
        /// back, in the task that polls the future.
        pub fn query_row<T, F>(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
            f: F,
        ) -> GkRowFuture<T, F>
        where
            T: Send,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            GkRowFuture {
                records: self.query_records(sql, params),
                f: Some(f),
                out: PhantomData,
            }
        }

        /// Every row of a query, inside the transaction, as rusqlite's `query_map` collected. `f` runs when the rows
        /// are back, in the task that polls the future.
        pub fn query_map<T, F>(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
            f: F,
        ) -> GkRowsFuture<T, F>
        where
            T: Send,
            F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
        {
            GkRowsFuture {
                records: self.query_records(sql, params),
                f: Some(f),
                out: PhantomData,
            }
        }

        /// The session the guard runs in.
        pub fn session_id(&self) -> u64 {
            self.session_ref().id
        }

        /// A savepoint inside this, as rusqlite's `savepoint`. The guard is borrowed until the savepoint ends.
        pub fn savepoint(
            &mut self,
        ) -> impl Future<Output = Result<GkAsyncSavepoint<'_>, GkSqliteErrorEnum>> + Send + '_ {
            let depth = self.depth + 1;
            let name = [
                constants::SAVEPOINT_NAME_PREFIX,
                GkDecimal::from(depth).as_str(),
            ]
            .concat();
            GkAsyncSavepoint::open(self.session(), name, depth)
        }

        /// A savepoint of the given name inside this, as rusqlite's `savepoint_with_name`.
        pub fn savepoint_with_name(
            &mut self,
            name: &str,
        ) -> impl Future<Output = Result<GkAsyncSavepoint<'_>, GkSqliteErrorEnum>> + Send + '_ {
            let depth = self.depth + 1;
            GkAsyncSavepoint::open(self.session(), name.into(), depth)
        }
    };
}

// ============================================================================
// Transaction Definition
// ============================================================================

/// An open transaction for async code: rusqlite's `Transaction`, with futures. Made by
/// [`GkSqliteDb::transaction_async`]. `Send + 'static`: it may be held across `.await` and moved between threads.
///
/// Dropped without `commit` or `rollback`, it is rolled back (without waiting: see the module's documentation).
#[must_use = "a transaction is rolled back when dropped: end it with commit or rollback"]
pub struct GkAsyncTransaction {
    session: GkAsyncSession,
    /// Savepoints are numbered from it: 0.
    depth: u32,
    /// Committed or rolled back: nothing is left to do when dropped.
    done: bool,
}

impl GkAsyncTransaction {
    fn session(&mut self) -> &mut GkAsyncSession {
        &mut self.session
    }

    fn session_ref(&self) -> &GkAsyncSession {
        &self.session
    }

    /// Commits the transaction, as rusqlite's `commit`. The commit is sent now, and happens even if the future is
    /// dropped.
    pub fn commit(mut self) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        self.done = true;
        self.session.end(true)
    }

    /// Rolls the transaction back, as rusqlite's `rollback`. The rollback is sent now, and happens even if the future
    /// is dropped.
    pub fn rollback(mut self) -> GkSqliteFuture<()> {
        self.done = true;
        GkSqliteFuture::from_outcome(self.session.end(false), |_| Ok(()))
    }

    async_statements!();
}

impl std::fmt::Debug for GkAsyncTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(constants::GK_ASYNC_TRANSACTION)
            .field(constants::SESSION, &self.session.id)
            .field(constants::DONE, &self.done)
            .finish()
    }
}

impl Drop for GkAsyncTransaction {
    fn drop(&mut self) {
        // A send waits only when the memory has no room for the queue to grow: a destructor must not panic over that.
        gk_allow_blocking(|| {
            if !self.done {
                self.session.end_unanswered();
            }
        });
    }
}

// ============================================================================
// Savepoint Definition
// ============================================================================

/// An open savepoint inside a [`GkAsyncTransaction`] (or another savepoint), as rusqlite's `Savepoint`, with futures.
/// It borrows the guard it was made from until it ends.
///
/// Dropped without `commit`, it is rolled back to and released ahead of the transaction's next message.
#[must_use = "a savepoint is rolled back when dropped: end it with commit"]
pub struct GkAsyncSavepoint<'a> {
    name: GkCompactStr,
    session: &'a mut GkAsyncSession,
    /// Its nesting: 1 for one opened in the transaction.
    depth: u32,
    /// Committed, or never opened: nothing is left to do when dropped.
    done: bool,
}

impl<'a> GkAsyncSavepoint<'a> {
    /// Opens savepoint `name` in `session`. The guard exists from the start, so a future dropped before the answer
    /// leaves the savepoint, which may have opened, to be undone.
    fn open(
        session: &'a mut GkAsyncSession,
        name: GkCompactStr,
        depth: u32,
    ) -> impl Future<Output = Result<Self, GkSqliteErrorEnum>> + Send + 'a {
        let opened = session.savepoint(GkSavepointAction::Savepoint(name.clone()));
        let mut guard = Self {
            name,
            session,
            depth,
            done: false,
        };
        async move {
            match opened.await {
                Ok(()) => Ok(guard),
                // BRANCH: it did not open: there is nothing to undo
                Err(e) => {
                    guard.never_opened();
                    Err(e)
                }
            }
        }
    }

    /// Nothing to undo when dropped: it did not open. (A method: a plain assignment, read only by `Drop`, is seen by
    /// the compiler as never read.)
    fn never_opened(&mut self) {
        self.done = true;
    }

    fn session(&mut self) -> &mut GkAsyncSession {
        self.session
    }

    fn session_ref(&self) -> &GkAsyncSession {
        self.session
    }

    async_statements!();

    /// The savepoint's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Keeps what was done since the savepoint and releases it, as rusqlite's `commit`.
    pub fn commit(mut self) -> GkSqliteFuture<()> {
        self.done = true;
        let name = self.name.clone();
        self.session.guard_release(name)
    }

    /// Undoes what was done since the savepoint, which stays open, as rusqlite's `rollback`.
    pub fn rollback(&mut self) -> GkSqliteFuture<()> {
        let name = self.name.clone();
        self.session.savepoint(GkSavepointAction::RollbackTo(name))
    }
}

impl std::fmt::Debug for GkAsyncSavepoint<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(constants::GK_ASYNC_SAVEPOINT)
            .field(constants::NAME, &self.name)
            .field(constants::SESSION, &self.session.id)
            .field(constants::DONE, &self.done)
            .finish()
    }
}

impl Drop for GkAsyncSavepoint<'_> {
    fn drop(&mut self) {
        // Sends nothing: the session's next message carries the name.
        if !self.done {
            // A savepoint inside it was dropped before it (it borrowed this one), so the innermost comes first.
            self.session.unwind.push(self.name.clone());
        }
    }
}

// ============================================================================
// Row Futures Definition
// ============================================================================

/// The future of a guard's `query_row`: the first row, made into a value by the closure once the rows are back. It
/// borrows nothing: it may be held across `.await`, and is `Send` when the closure is.
#[must_use = "the query is sent already, but only its future gives its row: await it"]
pub struct GkRowFuture<T, F> {
    records: GkSqliteFuture<Vec<GkSqliteRowRecord>>,
    /// Taken when the rows are back.
    f: Option<F>,
    /// What `f` makes; `fn() -> T` keeps `T` from deciding the future's auto traits.
    out: PhantomData<fn() -> T>,
}

/// The future of a guard's `query_map`: every row, each made into a value by the closure once the rows are back.
#[must_use = "the query is sent already, but only its future gives its rows: await it"]
pub struct GkRowsFuture<T, F> {
    records: GkSqliteFuture<Vec<GkSqliteRowRecord>>,
    /// Taken when the rows are back.
    f: Option<F>,
    /// What `f` makes; `fn() -> T` keeps `T` from deciding the future's auto traits.
    out: PhantomData<fn() -> T>,
}

// Neither pins the closure: it is moved out of its `Option` before it is called.
impl<T, F> Unpin for GkRowFuture<T, F> {}
impl<T, F> Unpin for GkRowsFuture<T, F> {}

impl<T, F> Future for GkRowFuture<T, F>
where
    T: Send,
    F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
{
    type Output = Result<T, GkSqliteErrorEnum>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let records = std::task::ready!(Pin::new(&mut this.records).poll(cx));
        Poll::Ready(match this.f.take() {
            Some(f) => records.and_then(|records| GkSqliteDb::map_first_record(records, f)),
            None => Err(GkSqliteErrorEnum::Panic(GkPanicError::FUTURE_POLLED_AGAIN)),
        })
    }
}

impl<T, F> Future for GkRowsFuture<T, F>
where
    T: Send,
    F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
{
    type Output = Result<Vec<T>, GkSqliteErrorEnum>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let records = std::task::ready!(Pin::new(&mut this.records).poll(cx));
        Poll::Ready(match this.f.take() {
            Some(f) => records.and_then(|records| GkSqliteDb::map_records(records, f)),
            None => Err(GkSqliteErrorEnum::Panic(GkPanicError::FUTURE_POLLED_AGAIN)),
        })
    }
}

impl<T, F> std::fmt::Debug for GkRowFuture<T, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(constants::GK_ROW_FUTURE)
            .field(constants::RECORDS, &self.records)
            .finish()
    }
}

impl<T, F> std::fmt::Debug for GkRowsFuture<T, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(constants::GK_ROWS_FUTURE)
            .field(constants::RECORDS, &self.records)
            .finish()
    }
}

// ============================================================================
// Begin Definition
// ============================================================================

enum GkBeginState {
    /// Not polled yet: nothing is sent until it is, so a future made early holds nothing up.
    Unsent(TransactionBehavior),
    /// Sent to the writer; the ticket settles who ends the session if this future is dropped first.
    Sent(
        GkReplyReceiver<Result<u64, GkSqliteErrorEnum>>,
        GkArc<GkBeginTicket>,
    ),
    /// Could not be sent.
    Failed(Option<GkSqliteErrorEnum>),
    /// Answered.
    Done,
}

/// The future of [`GkSqliteDb::transaction_async`]: the transaction, once the writer has begun it. The `BEGIN` is sent
/// when it is first polled.
///
/// Dropping it before it is ready is safe: a transaction begun meanwhile is rolled back, and one not yet begun never
/// is, so no session is left holding the writer.
#[must_use = "futures do nothing unless polled; a dropped one begins no transaction"]
pub struct GkBeginFuture {
    state: GkBeginState,
    /// `None` only with the state `Failed`: the database was not in a `GkArc` to hold.
    db: Option<GkArc<GkSqliteDb>>,
}

impl Unpin for GkBeginFuture {}

impl std::fmt::Debug for GkBeginFuture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            GkBeginState::Unsent(_) => constants::UNSENT,
            GkBeginState::Sent(..) => constants::SENT,
            GkBeginState::Failed(_) => constants::FAILED,
            GkBeginState::Done => constants::DONE,
        };
        f.debug_struct(constants::GK_BEGIN_FUTURE)
            .field(constants::STATE, &state)
            .finish()
    }
}

impl Future for GkBeginFuture {
    type Output = Result<GkAsyncTransaction, GkSqliteErrorEnum>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        // BRANCH: the first poll: the `BEGIN` goes now
        if let GkBeginState::Unsent(behavior) = this.state {
            this.state = match &this.db {
                Some(db) => db.send_begin(behavior),
                None => GkBeginState::Failed(Some(NOT_IN_A_GKARC)),
            };
        }
        let reply = match &mut this.state {
            GkBeginState::Unsent(_) => unreachable!("{}", error::BEGIN_NOT_SENT),
            GkBeginState::Sent(answer, _) => std::task::ready!(Pin::new(answer).poll(cx)),
            GkBeginState::Failed(error) => {
                let error = error
                    .take()
                    .unwrap_or(GkSqliteErrorEnum::Panic(GkPanicError::FUTURE_POLLED_AGAIN));
                this.state = GkBeginState::Done;
                return Poll::Ready(Err(error));
            }
            GkBeginState::Done => {
                return Poll::Ready(Err(GkSqliteErrorEnum::Panic(
                    GkPanicError::FUTURE_POLLED_AGAIN,
                )));
            }
        };
        // Answered: from here the transaction, if any, is the guard's to end, not this future's.
        this.state = GkBeginState::Done;
        Poll::Ready(match (reply, &this.db) {
            (Ok(Ok(id)), Some(db)) => Ok(GkAsyncTransaction {
                session: GkAsyncSession {
                    unwind: Vec::new(),
                    db: db.clone(),
                    id,
                },
                depth: 0,
                done: false,
            }),
            // Only `Sent` has a reply, and only a future with a database is sent.
            (Ok(Ok(_)), None) => unreachable!("{}", error::BEGIN_WITHOUT_DATABASE),
            (Ok(Err(e)), _) => Err(e),
            (Err(_), _) => Err(GkSqliteErrorEnum::WriterDead),
        })
    }
}

impl Drop for GkBeginFuture {
    fn drop(&mut self) {
        // A send waits only when the memory has no room for the queue to grow: a destructor must not panic over that.
        gk_allow_blocking(|| {
            // BRANCH: dropped unanswered, and the writer had already begun the session: it is rolled back
            if let GkBeginState::Sent(_, ticket) = &self.state
                && let Some(db) = &self.db
                && let Some(id) = ticket.abandon()
            {
                // `Err`: the writer is gone, and the session with it.
                let _ = db.writer.sender().send(GkSqliteMsg::EndSession {
                    session_id: id,
                    commit: false,
                    reply: None,
                });
            }
        });
    }
}

// ============================================================================
// Constructors Definition
// ============================================================================

/// The error of an async transaction begun on a database taken out of its `GkArc`.
const NOT_IN_A_GKARC: GkSqliteErrorEnum =
    GkSqliteErrorEnum::InvalidInput(error::TRANSACTION_NOT_IN_A_GKARC);

impl GkSqliteDb {
    /// Begins a transaction for async code, `DEFERRED` as [`unchecked_transaction`](Self::unchecked_transaction), which
    /// takes the write lock at once all the same:
    /// a future of a [`GkAsyncTransaction`], which may be held across `.await` and moved between threads.
    ///
    /// It waits, without blocking, for a transaction another caller holds, up to `busy_timeout`. It belongs to no
    /// thread: a `BEGIN` the calling thread sent through `execute` does not stop it, and it waits for that one too.
    pub fn transaction_async(&self) -> GkBeginFuture {
        self.transaction_async_with_behavior(TransactionBehavior::Deferred)
    }

    /// [`transaction_async`](Self::transaction_async), starting with the `BEGIN` of `behavior`.
    pub fn transaction_async_with_behavior(&self, behavior: TransactionBehavior) -> GkBeginFuture {
        let db = self.counted();
        GkBeginFuture {
            // BRANCH: taken out of its `GkArc`: the guard could not hold the database open
            state: match db {
                Some(_) => GkBeginState::Unsent(behavior),
                None => GkBeginState::Failed(Some(NOT_IN_A_GKARC)),
            },
            db,
        }
    }

    /// Sends the `BEGIN` of an async transaction, with the ticket that settles it if its future is dropped first.
    fn send_begin(&self, behavior: TransactionBehavior) -> GkBeginState {
        let ticket = GkBeginTicket::new();
        let sent = self.writer.submit(|reply| {
            GkSqliteMsg::Internal(GkInternalMsg::begin_session(
                GkCallerId::NOBODY,
                behavior,
                ticket.clone(),
                reply,
            ))
        });
        match sent {
            Ok(answer) => GkBeginState::Sent(answer, ticket),
            Err(e) => GkBeginState::Failed(Some(e)),
        }
    }
}
