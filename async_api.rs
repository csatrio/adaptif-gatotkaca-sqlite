//! The asynchronous API of [`GkSqliteDb`]. A [`GkSqliteFuture`] is driven by `poll` alone: it needs no runtime and
//! offers no blocking wait (the synchronous API is for that). The crate starts no thread for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkPanicError, GkParams, GkSqlText, GkSqliteDb, GkSqliteRowRecord, GkSqliteRows,
    GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    reader,
    reply::GkReplyReceiver,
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
}

/// Result of an `*_async` call: a plain `std::future::Future` driven by `std::task::Waker`, so any executor that
/// polls it will do.
///
/// A read has already run, on the calling thread, when the method returns, so its future is complete. A write is
/// on its way to the writer thread; dropping the future does not cancel it.
pub struct GkSqliteFuture<T> {
    state: GkFutureState<T>,
}

impl<T> Unpin for GkSqliteFuture<T> {}

impl<T: Send> GkSqliteFuture<T> {
    fn ready(result: Result<T, GkSqliteErrorEnum>) -> Self {
        Self {
            state: GkFutureState::Ready(Some(result)),
        }
    }

    /// The future of a message sent to the writer thread.
    fn from_writer(
        sent: Result<GkReplyReceiver<Result<T, GkSqliteErrorEnum>>, GkSqliteErrorEnum>,
    ) -> Self {
        match sent {
            Ok(rx) => Self {
                state: GkFutureState::Pending(rx),
            },
            Err(e) => Self::ready(Err(e)),
        }
    }

    /// The future of a statement sent to the writer thread, whose rows `rows` makes the result.
    fn from_rows(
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
