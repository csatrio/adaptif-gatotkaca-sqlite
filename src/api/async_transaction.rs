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
use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::sync_api::inserted_rowid;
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
pub(crate) struct GkAsyncSession {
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

    fn send(&self, msg: GkSqliteMsg) -> Result<(), GkSqliteError> {
        self.db
            .writer
            .sender()
            .send(msg)
            .map_err(|_| GkSqliteErrorCode::WRITER_DEAD.error())
    }

    fn execute(&mut self, cmd: GkSqliteWriteCommand) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        if let Err(e) = self.db.tell_owed() {
            return GkSqliteFuture::ready(Err(e));
        }
        self.send_unwind();
        let session_id = self.id;
        GkSqliteFuture::from_writer(self.db.writer.submit(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        }))
    }

    fn query(&mut self, cmd: GkSqliteReadCommand) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
        if let Err(e) = self.db.tell_owed() {
            return GkSqliteFuture::ready(Err(e));
        }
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
        if let Err(e) = self.db.tell_owed() {
            return GkSqliteFuture::ready(Err(e));
        }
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
        fn execute(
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

        fn execute_batch(
            &mut self,
            sql: impl Into<GkSqlText>,
        ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
            self.session()
                .execute(GkSqliteWriteCommand::ExecuteBatch { sql: sql.into() })
        }

        fn execute_insert(
            &mut self,
            sql: impl Into<GkSqlText>,
            params: impl GkParams,
        ) -> GkSqliteFuture<i64> {
            GkSqliteFuture::from_outcome(self.execute(sql, params), inserted_rowid)
        }

        fn query_records(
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

        fn query_row<T, F>(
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

        fn query_map<T, F>(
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
    };
}

macro_rules! async_guard {
    () => {
        type Savepoint<'guard>
            = GkAsyncSavepoint<'guard>
        where
            Self: 'guard;

        fn session_id(&self) -> u64 {
            self.session_ref().id
        }

        fn savepoint(
            &mut self,
        ) -> impl Future<Output = Result<GkAsyncSavepoint<'_>, GkSqliteError>> + Send + '_ {
            let depth = self.depth + 1;
            let name = [
                constants::SAVEPOINT_NAME_PREFIX,
                GkDecimal::from(depth).as_str(),
            ]
            .concat();
            GkAsyncSavepoint::open(self.session(), name, depth)
        }

        fn savepoint_with_name(
            &mut self,
            name: &str,
        ) -> impl Future<Output = Result<GkAsyncSavepoint<'_>, GkSqliteError>> + Send + '_ {
            let depth = self.depth + 1;
            GkAsyncSavepoint::open(self.session(), name.into(), depth)
        }
    };
}

// ============================================================================
// Transaction Definition
// ============================================================================

impl GkAsyncTransaction {
    fn session(&mut self) -> &mut GkAsyncSession {
        &mut self.session
    }

    fn session_ref(&self) -> &GkAsyncSession {
        &self.session
    }
}

impl GkAsyncTransactionGuard for GkAsyncTransaction {
    fn commit(mut self) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        self.done = true;
        self.session.end(true)
    }

    fn rollback(mut self) -> GkSqliteFuture<()> {
        self.done = true;
        GkSqliteFuture::from_outcome(self.session.end(false), |_| Ok(()))
    }
}

impl GkAsyncStatements for GkAsyncTransaction {
    async_statements!();
}

impl GkAsyncGuard for GkAsyncTransaction {
    async_guard!();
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

impl<'a> GkAsyncSavepoint<'a> {
    /// Opens savepoint `name` in `session`. The guard exists from the start, so a future dropped before the answer
    /// leaves the savepoint, which may have opened, to be undone.
    fn open(
        session: &'a mut GkAsyncSession,
        name: GkCompactStr,
        depth: u32,
    ) -> impl Future<Output = Result<Self, GkSqliteError>> + Send + 'a {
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
}

impl<'a> GkAsyncStatements for GkAsyncSavepoint<'a> {
    async_statements!();
}

impl<'a> GkAsyncGuard for GkAsyncSavepoint<'a> {
    async_guard!();
}

impl<'a> GkAsyncSavepointGuard for GkAsyncSavepoint<'a> {
    fn name(&self) -> &str {
        &self.name
    }

    fn commit(mut self) -> GkSqliteFuture<()> {
        self.done = true;
        let name = self.name.clone();
        self.session.guard_release(name)
    }

    fn rollback(&mut self) -> GkSqliteFuture<()> {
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

// Neither pins the closure: it is moved out of its `Option` before it is called.
impl<T, F> Unpin for GkRowFuture<T, F> {}
impl<T, F> Unpin for GkRowsFuture<T, F> {}

impl<T, F> Future for GkRowFuture<T, F>
where
    T: Send,
    F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
{
    type Output = Result<T, GkSqliteError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let records = std::task::ready!(Pin::new(&mut this.records).poll(cx));
        Poll::Ready(match this.f.take() {
            Some(f) => records.and_then(|records| GkSqliteDb::map_first_record(records, f)),
            None => Err(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error()),
        })
    }
}

impl<T, F> Future for GkRowsFuture<T, F>
where
    T: Send,
    F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
{
    type Output = Result<Vec<T>, GkSqliteError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let records = std::task::ready!(Pin::new(&mut this.records).poll(cx));
        Poll::Ready(match this.f.take() {
            Some(f) => records.and_then(|records| GkSqliteDb::map_records(records, f)),
            None => Err(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error()),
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

pub(crate) enum GkBeginState {
    /// Not polled yet: nothing is sent until it is, so a future made early holds nothing up.
    Unsent(TransactionBehavior),
    /// Sent to the writer; the ticket settles who ends the session if this future is dropped first.
    Sent(
        GkReplyReceiver<Result<u64, GkSqliteError>>,
        GkArc<GkBeginTicket>,
    ),
    /// Could not be sent.
    Failed(Option<GkSqliteError>),
    /// Answered.
    Done,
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
    type Output = Result<GkAsyncTransaction, GkSqliteError>;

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
                    .unwrap_or(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error());
                this.state = GkBeginState::Done;
                return Poll::Ready(Err(error));
            }
            GkBeginState::Done => {
                return Poll::Ready(Err(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error()));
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
            (Err(_), _) => Err(GkSqliteErrorCode::WRITER_DEAD.error()),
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
const NOT_IN_A_GKARC: GkSqliteError = GkSqliteError::invalid(error::TRANSACTION_NOT_IN_A_GKARC);

impl GkSqliteDb {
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

impl GkAsyncTransactions for GkSqliteDb {
    type AsyncTransaction = GkAsyncTransaction;
    type Begin = GkBeginFuture;

    fn transaction_async(&self) -> GkBeginFuture {
        self.transaction_async_with_behavior(TransactionBehavior::Deferred)
    }

    fn transaction_async_with_behavior(&self, behavior: TransactionBehavior) -> GkBeginFuture {
        let db = self.counted();
        GkBeginFuture {
            // BRANCH: taken out of its `GkArc`: the guard could not hold the database open
            state: match (&db, self.tell_owed()) {
                (_, Err(e)) => GkBeginState::Failed(Some(e)),
                (Some(_), Ok(())) => GkBeginState::Unsent(behavior),
                (None, Ok(())) => GkBeginState::Failed(Some(NOT_IN_A_GKARC)),
            },
            db,
        }
    }
}
