//! The asynchronous API of [`GkSqliteDb`]. A [`GkSqliteFuture`] is driven by `poll` alone: it needs no runtime and
//! offers no blocking wait (the synchronous API is for that). The crate starts no thread for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkPanicError, GkParams, GkSqlText, GkSqliteDb, GkSqliteRowRecord, GkSqliteRows,
    GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    read_pool::{GkDbAsyncRead, GkReadJob},
    reader,
    reply::{GkReplyReceiver, reply_channel},
    writer::{GkSqliteMsg, GkSqliteReadCommand, GkSqliteWriteCommand, records_from_conn},
};
use rusqlite::{Connection, Row};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

// ============================================================================
// Future Definition
// ============================================================================

enum GkFutureState<T> {
    /// Finished when the method returned: a read, or a call that failed before it reached the writer. `None` once
    /// the result has been handed out.
    Ready(Option<Result<T, GkSqliteErrorEnum>>),
    /// Waiting for the writer thread.
    Pending(GkReplyReceiver<Result<T, GkSqliteErrorEnum>>),
    /// Waiting for rows from the writer thread, which become the result.
    Rows(
        GkReplyReceiver<Result<GkSqliteRows, GkSqliteErrorEnum>>,
        fn(GkSqliteRows) -> T,
    ),
    /// Waiting for a write's outcome, which becomes the result.
    Outcome(
        GkReplyReceiver<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>>,
        fn(GkSqliteWriteOutcome) -> Result<T, GkSqliteErrorEnum>,
    ),
}

/// Result of an `*_async` call: a plain `std::future::Future` driven by `std::task::Waker`, so any executor that
/// polls it will do.
///
/// A read has already run, on the calling thread, when the method returns, so its future is complete. A write is
/// on its way to the writer thread; dropping the future does not cancel it.
#[must_use = "a write is sent already, but only its future says whether it worked: await it"]
pub struct GkSqliteFuture<T> {
    state: GkFutureState<T>,
}

impl<T> Unpin for GkSqliteFuture<T> {}

impl<T> std::fmt::Debug for GkSqliteFuture<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            GkFutureState::Ready(Some(_)) => "ready",
            GkFutureState::Ready(None) => "taken",
            GkFutureState::Pending(_) | GkFutureState::Rows(..) | GkFutureState::Outcome(..) => {
                "pending"
            }
        };
        f.debug_struct("GkSqliteFuture")
            .field("state", &state)
            .finish()
    }
}

impl<T: Send> GkSqliteFuture<T> {
    pub(crate) fn ready(result: Result<T, GkSqliteErrorEnum>) -> Self {
        Self {
            state: GkFutureState::Ready(Some(result)),
        }
    }

    /// The future of a message sent to the writer thread.
    pub(crate) fn from_writer(
        sent: Result<GkReplyReceiver<Result<T, GkSqliteErrorEnum>>, GkSqliteErrorEnum>,
    ) -> Self {
        match sent {
            Ok(rx) => Self {
                state: GkFutureState::Pending(rx),
            },
            Err(e) => Self::ready(Err(e)),
        }
    }

    /// The future of a write sent to the writer thread, whose outcome `outcome` makes the result.
    pub(crate) fn from_outcome(
        write: GkSqliteFuture<GkSqliteWriteOutcome>,
        outcome: fn(GkSqliteWriteOutcome) -> Result<T, GkSqliteErrorEnum>,
    ) -> Self {
        match write.state {
            GkFutureState::Pending(rx) => Self {
                state: GkFutureState::Outcome(rx, outcome),
            },
            GkFutureState::Ready(Some(done)) => Self::ready(done.and_then(outcome)),
            // A write's future is never anything else when it is made.
            _ => Self::ready(Err(GkSqliteErrorEnum::Panic(
                GkPanicError::FUTURE_POLLED_AGAIN,
            ))),
        }
    }

    /// The future of a statement sent to the writer thread, whose rows `rows` makes the result.
    pub(crate) fn from_rows(
        sent: Result<GkReplyReceiver<Result<GkSqliteRows, GkSqliteErrorEnum>>, GkSqliteErrorEnum>,
        rows: fn(GkSqliteRows) -> T,
    ) -> Self {
        match sent {
            Ok(rx) => Self {
                state: GkFutureState::Rows(rx, rows),
            },
            Err(e) => Self::ready(Err(e)),
        }
    }
}

impl<T: Send> Future for GkSqliteFuture<T> {
    type Output = Result<T, GkSqliteErrorEnum>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let state = &mut self.get_mut().state;
        // BRANCH: finished at call time, or poll the writer's reply
        match state {
            GkFutureState::Ready(result) => Poll::Ready(result.take().unwrap_or(Err(
                GkSqliteErrorEnum::Panic(GkPanicError::FUTURE_POLLED_AGAIN),
            ))),
            GkFutureState::Pending(rx) => {
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(reply.unwrap_or(Err(GkSqliteErrorEnum::WriterDead)))
            }
            GkFutureState::Outcome(rx, outcome) => {
                let outcome = *outcome;
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(
                    reply
                        .unwrap_or(Err(GkSqliteErrorEnum::WriterDead))
                        .and_then(outcome),
                )
            }
            GkFutureState::Rows(rx, rows) => {
                let rows = *rows;
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(
                    reply
                        .unwrap_or(Err(GkSqliteErrorEnum::WriterDead))
                        .map(rows),
                )
            }
        }
    }
}

// ============================================================================
// Async Methods Definition
// ============================================================================

impl GkSqliteDb {
    /// Runs `f` now, on the calling thread's own read-only connection, and returns its result as a completed
    /// future. `f` must not call back into this database.
    ///
    /// It does not wait for earlier writes; `await` the write first (its acknowledgement already implies the
    /// commit). It never sees an open transaction, the caller's own included.
    pub fn read<T, F>(&self, f: F) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Connection) -> Result<T, GkSqliteErrorEnum>,
    {
        GkSqliteFuture::ready(self.with_reader(f))
    }

    /// Async `execute`: write statements go to the writer thread, read-only ones run on the calling thread.
    ///
    /// A transaction opened with `BEGIN` belongs to the thread that sent it, not to the task: tasks that share a
    /// thread share the transaction. Use a session where that matters.
    pub fn execute_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        let sql: GkSqlText = sql.into();
        let params = match params.into_params() {
            Ok(params) => params,
            // BRANCH: a parameter could not be converted
            Err(e) => return GkSqliteFuture::ready(Err(e.into())),
        };
        let readonly = match self.classify_statement(&sql) {
            Ok(r) => r,
            // BRANCH: classification failed (bad SQL)
            Err(e) => return GkSqliteFuture::ready(Err(e)),
        };
        // BRANCH: read-only statement runs on a reader
        if readonly {
            return GkSqliteFuture::ready(self.execute_on_reader(&sql, &params));
        }
        let cmd = GkSqliteWriteCommand::Execute { sql, params };
        let caller = self.caller();
        GkSqliteFuture::from_writer(self.writer.submit(|reply| GkSqliteMsg::Write {
            caller,
            cmd,
            reply,
        }))
    }

    /// Async single-row query. The statement must be read-only (use `execute_async` or
    /// `query_records_async` for `INSERT ... RETURNING`).
    pub fn query_row_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let sql: GkSqlText = sql.into();
        let params = match params.into_params() {
            Ok(params) => params,
            // BRANCH: a parameter could not be converted
            Err(e) => return GkSqliteFuture::ready(Err(e.into())),
        };
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| reader::query_row_bound(conn, &sql, &params, f))
    }

    /// Async multi-row query. The statement must be read-only.
    pub fn query_map_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<Vec<T>>
    where
        T: Send,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let sql: GkSqlText = sql.into();
        let params = match params.into_params() {
            Ok(params) => params,
            // BRANCH: a parameter could not be converted
            Err(e) => return GkSqliteFuture::ready(Err(e.into())),
        };
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| reader::query_map_bound(conn, &sql, &params, f))
    }

    /// Async query returning concrete row records. Read-only statements run on the calling thread; a
    /// write statement with `RETURNING` goes to the writer thread.
    pub fn query_records_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
        let sql: GkSqlText = sql.into();
        let params = match params.into_params() {
            Ok(params) => params,
            // BRANCH: a parameter could not be converted
            Err(e) => return GkSqliteFuture::ready(Err(e.into())),
        };
        let readonly = match self.classify_statement(&sql) {
            Ok(r) => r,
            // BRANCH: classification failed (bad SQL)
            Err(e) => return GkSqliteFuture::ready(Err(e)),
        };
        // BRANCH: read-only statement runs on a reader
        if readonly {
            return self.read(|conn| records_from_conn(conn, &sql, &params));
        }
        let cmd = GkSqliteReadCommand::QueryAll { sql, params };
        let caller = self.caller();
        GkSqliteFuture::from_rows(
            self.writer
                .submit(|reply| GkSqliteMsg::ReadFallback { caller, cmd, reply }),
            |rows| rows.records,
        )
    }

    /// Runs `f` on a thread `pool` chooses, with that thread's read-only connection, and returns a future of its
    /// result. The calling thread opens no connection and waits for nothing (unless `pool` makes it): this is the
    /// read for an async runtime, whose worker threads should not run SQLite. `f` must not call back into this
    /// database.
    ///
    /// As [`read`](Self::read), it does not wait for earlier writes (`await` them first). While the calling thread
    /// holds a transaction (`BEGIN`), it is refused, since the pool's thread could not see it. Dropping the future does
    /// not cancel the read. A write through the `*_on` methods (`INSERT ... RETURNING`) does not change the calling
    /// thread's `last_insert_rowid` or `changes`.
    pub fn read_on<P, T, F>(&self, pool: &P, f: F) -> GkSqliteFuture<T>
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, GkSqliteErrorEnum> + Send + 'static,
    {
        self.pooled(pool, move |db| db.with_reader(f))
    }

    /// [`query_row`](Self::query_row) on a thread `pool` chooses, as [`read_on`](Self::read_on). A statement that
    /// writes (`INSERT ... RETURNING`) goes to the writer from there, as `query_row` sends it.
    pub fn query_row_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<T>
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T> + Send + 'static,
    {
        let sql: GkSqlText = sql.into();
        match params.into_params() {
            Ok(params) => self.pooled(pool, move |db| db.query_row(&sql, params, f)),
            // BRANCH: a parameter could not be converted
            Err(e) => GkSqliteFuture::ready(Err(e.into())),
        }
    }

    /// [`query_map`](Self::query_map) on a thread `pool` chooses, as [`query_row_on`](Self::query_row_on).
    pub fn query_map_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<Vec<T>>
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T> + Send + 'static,
    {
        let sql: GkSqlText = sql.into();
        match params.into_params() {
            Ok(params) => self.pooled(pool, move |db| db.query_map(&sql, params, f)),
            // BRANCH: a parameter could not be converted
            Err(e) => GkSqliteFuture::ready(Err(e.into())),
        }
    }

    /// [`query_records`](Self::query_records) on a thread `pool` chooses, as [`query_row_on`](Self::query_row_on).
    pub fn query_records_on<P>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>>
    where
        P: GkDbAsyncRead,
    {
        let sql: GkSqlText = sql.into();
        match params.into_params() {
            Ok(params) => self.pooled(pool, move |db| db.query_records(&sql, params)),
            // BRANCH: a parameter could not be converted
            Err(e) => GkSqliteFuture::ready(Err(e.into())),
        }
    }

    /// Hands `read` to `pool`, and returns the future it answers.
    fn pooled<P, T, F>(&self, pool: &P, read: F) -> GkSqliteFuture<T>
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&GkSqliteDb) -> Result<T, GkSqliteErrorEnum> + Send + 'static,
    {
        // BRANCH: the pool's thread could not see the transaction this thread holds, and would read past it
        if self.in_transaction() {
            return GkSqliteFuture::ready(Err(GkSqliteErrorEnum::InvalidInput(
                "this thread holds a transaction, which a pooled read cannot see; use query_records_async, which reads \
                 inside it",
            )));
        }
        // BRANCH: taken out of its `GkArc`: a read on another thread cannot hold this database open
        let Some(db) = self.counted() else {
            return GkSqliteFuture::ready(Err(GkSqliteErrorEnum::InvalidInput(
                "this database was taken out of its GkArc; a pooled read needs it in one",
            )));
        };
        let (reply, answer) = reply_channel();
        pool.spawn_read(GkReadJob::new(db, reply, read));
        GkSqliteFuture::from_writer(Ok(answer))
    }

    fn require_readonly(&self, sql: &str) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: these run on a reader, which cannot see the transaction
        if self.in_transaction() {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "this thread holds a transaction; use query_records_async, which reads inside it",
            ));
        }
        // BRANCH: reject statements that must run on the writer
        if self.classify_statement(sql)? {
            Ok(())
        } else {
            Err(GkSqliteErrorEnum::InvalidInput(
                "async query needs a read-only statement; use execute_async or query_records_async",
            ))
        }
    }
}
