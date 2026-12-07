//! The asynchronous API of [`GkSqliteDb`]. A [`GkSqliteFuture`] is driven by `poll` alone: it needs no runtime and
//! offers no blocking wait (the synchronous API is for that). The crate starts no thread for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkSqlText, GkSqliteDb, GkSqliteParams, GkSqliteRowRecord, GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    reader,
    reply::GkReplyReceiver,
    router::is_explicit_transaction_sql,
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
    /// Finished when the method returned: a read, or a call that failed before it reached the writer.
    Ready(Option<Result<T, GkSqliteErrorEnum>>),
    /// Waiting for the writer thread.
    Pending(GkReplyReceiver<Result<T, GkSqliteErrorEnum>>),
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

const POLLED_AFTER_COMPLETION: &str = "GkSqliteFuture polled after it completed";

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
}

impl<T: Send> Future for GkSqliteFuture<T> {
    type Output = Result<T, GkSqliteErrorEnum>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // BRANCH: finished at call time, or poll the writer's reply
        match &mut self.get_mut().state {
            GkFutureState::Ready(result) => {
                Poll::Ready(result.take().expect(POLLED_AFTER_COMPLETION))
            }
            GkFutureState::Pending(rx) => Pin::new(rx)
                .poll(cx)
                .map(|reply| reply.unwrap_or(Err(GkSqliteErrorEnum::WriterDead))),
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
    /// commit).
    pub fn read<T, F>(&self, f: F) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Connection) -> Result<T, GkSqliteErrorEnum>,
    {
        GkSqliteFuture::ready(self.with_reader(f))
    }

    /// Async `execute`: write statements go to the writer thread, read-only ones run on the calling thread.
    pub fn execute_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl Into<GkSqliteParams>,
    ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        let sql: GkSqlText = sql.into();
        let params: GkSqliteParams = params.into();
        // BRANCH: raw transaction control must use the transaction API
        if is_explicit_transaction_sql(&sql) {
            return GkSqliteFuture::ready(Err(GkSqliteErrorEnum::UseTransactionApi));
        }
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
        GkSqliteFuture::from_writer(
            self.writer
                .submit(|reply| GkSqliteMsg::Write { cmd, reply }),
        )
    }

    /// Async single-row query. The statement must be read-only (use `execute_async` or
    /// `query_records_async` for `INSERT ... RETURNING`).
    pub fn query_row_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl Into<GkSqliteParams>,
        f: F,
    ) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let sql: GkSqlText = sql.into();
        let params: GkSqliteParams = params.into();
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| {
            reader::query_row(conn, &sql, rusqlite::params_from_iter(params.iter()), f)
        })
    }

    /// Async multi-row query. The statement must be read-only.
    pub fn query_map_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl Into<GkSqliteParams>,
        f: F,
    ) -> GkSqliteFuture<Vec<T>>
    where
        T: Send,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let sql: GkSqlText = sql.into();
        let params: GkSqliteParams = params.into();
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| {
            reader::query_map(conn, &sql, rusqlite::params_from_iter(params.iter()), f)
        })
    }

    /// Async query returning concrete row records. Read-only statements run on the calling thread; a
    /// write statement with `RETURNING` goes to the writer thread.
    pub fn query_records_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl Into<GkSqliteParams>,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
        let sql: GkSqlText = sql.into();
        let params: GkSqliteParams = params.into();
        let readonly = match self.classify_statement(&sql) {
            Ok(r) => r,
            // BRANCH: classification failed (bad SQL)
            Err(e) => return GkSqliteFuture::ready(Err(e)),
        };
        // BRANCH: read-only statement runs on a reader
        if readonly {
            return self.read(|conn| {
                records_from_conn(conn, &sql, rusqlite::params_from_iter(params.iter()))
            });
        }
        let cmd = GkSqliteReadCommand::QueryAll { sql, params };
        GkSqliteFuture::from_writer(
            self.writer
                .submit(|reply| GkSqliteMsg::ReadFallback { cmd, reply }),
        )
    }

    fn require_readonly(&self, sql: &str) -> Result<(), GkSqliteErrorEnum> {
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
