//! The asynchronous API of [`GkSqliteDb`]. A [`GkSqliteFuture`] is driven by `poll` alone: it needs no runtime and
//! offers no blocking wait (the synchronous API is for that). The crate starts no thread for it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::{
    helpers::contain::{contain, contain_message},
    reader,
    writer::records_from_conn,
};
use rusqlite::{Connection, Row};
use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
};

/// Converts what a statement method was given, or the future of the error.
macro_rules! statement_args {
    ($params:expr) => {
        match $params.into_params() {
            Ok(params) => params,
            // BRANCH: a parameter could not be converted
            Err(e) => return GkSqliteFuture::ready(Err(e.into())),
        }
    };
}

pub(crate) use statement_args;

// ============================================================================
// Future Definition
// ============================================================================

pub(crate) enum GkFutureState<T> {
    /// Finished when the method returned: a read, or a call that failed before it reached the writer. `None` once
    /// the result has been handed out.
    Ready(Option<Result<T, GkSqliteError>>),
    /// Waiting for the writer thread.
    Pending(GkReplyReceiver<Result<T, GkSqliteError>>),
    /// Waiting for rows from the writer thread, which become the result.
    Rows(
        GkReplyReceiver<Result<GkSqliteRows, GkSqliteError>>,
        fn(GkSqliteRows) -> T,
    ),
    /// Waiting for a write's outcome, which becomes the result.
    Outcome(
        GkReplyReceiver<Result<GkSqliteWriteOutcome, GkSqliteError>>,
        fn(GkSqliteWriteOutcome) -> Result<T, GkSqliteError>,
    ),
}

impl<T> Unpin for GkSqliteFuture<T> {}

impl<T> std::fmt::Debug for GkSqliteFuture<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = match &self.state {
            GkFutureState::Ready(Some(_)) => constants::READY,
            GkFutureState::Ready(None) => constants::TAKEN,
            GkFutureState::Pending(_) | GkFutureState::Rows(..) | GkFutureState::Outcome(..) => {
                constants::PENDING
            }
        };
        f.debug_struct(constants::GK_SQLITE_FUTURE)
            .field(constants::STATE, &state)
            .finish()
    }
}

impl<T: Send> GkSqliteFuture<T> {
    pub(crate) fn ready(result: Result<T, GkSqliteError>) -> Self {
        Self {
            state: GkFutureState::Ready(Some(result)),
        }
    }

    /// The future of a message sent to the writer thread.
    pub(crate) fn from_writer(
        sent: Result<GkReplyReceiver<Result<T, GkSqliteError>>, GkSqliteError>,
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
        outcome: fn(GkSqliteWriteOutcome) -> Result<T, GkSqliteError>,
    ) -> Self {
        match write.state {
            GkFutureState::Pending(rx) => Self {
                state: GkFutureState::Outcome(rx, outcome),
            },
            GkFutureState::Ready(Some(done)) => Self::ready(done.and_then(outcome)),
            // A write's future is never anything else when it is made.
            _ => Self::ready(Err(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error())),
        }
    }

    /// The future of a statement sent to the writer thread, whose rows `rows` makes the result.
    pub(crate) fn from_rows(
        sent: Result<GkReplyReceiver<Result<GkSqliteRows, GkSqliteError>>, GkSqliteError>,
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
    type Output = Result<T, GkSqliteError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let state = &mut self.get_mut().state;
        // BRANCH: finished at call time, or poll the writer's reply
        match state {
            GkFutureState::Ready(result) => Poll::Ready(
                result
                    .take()
                    .unwrap_or(Err(GkSqliteErrorCode::PANIC_FUTURE_POLLED_AGAIN.error())),
            ),
            GkFutureState::Pending(rx) => {
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(reply.unwrap_or(Err(GkSqliteErrorCode::WRITER_DEAD.error())))
            }
            GkFutureState::Outcome(rx, outcome) => {
                let outcome = *outcome;
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(
                    reply
                        .unwrap_or(Err(GkSqliteErrorCode::WRITER_DEAD.error()))
                        .and_then(outcome),
                )
            }
            GkFutureState::Rows(rx, rows) => {
                let rows = *rows;
                let reply = std::task::ready!(Pin::new(rx).poll(cx));
                *state = GkFutureState::Ready(None);
                Poll::Ready(
                    reply
                        .unwrap_or(Err(GkSqliteErrorCode::WRITER_DEAD.error()))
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
    /// Hands `read` to `pool` at once, and returns the future of its answer. `input` is what the read was given, or
    /// why it could not be converted.
    fn pooled<P, I, T, F>(
        &self,
        pool: &P,
        input: rusqlite::Result<I>,
        read: F,
    ) -> impl Future<Output = Result<T, GkSqliteError>> + Send + 'static
    where
        P: GkDbAsyncRead,
        I: Send + 'static,
        T: Send + 'static,
        F: FnOnce(&GkSqliteDb, I) -> Result<T, GkSqliteError> + Send + 'static,
    {
        let input = self.tell_owed().and_then(|()| Ok(input?));
        let started = match (input, self.counted()) {
            // BRANCH: an earlier failure, or a parameter that could not be converted
            (Err(e), _) => Err(e),
            // BRANCH: the pool's thread could not see the transaction this thread holds, and would read past it
            _ if self.in_transaction() => {
                Err(GkSqliteError::invalid(error::POOLED_READ_IN_TRANSACTION))
            }
            // BRANCH: taken out of its `GkArc`: a read on another thread cannot hold this database open
            (Ok(_), None) => Err(GkSqliteError::invalid(error::POOLED_READ_NOT_IN_A_GKARC)),
            (Ok(input), Some(db)) => Ok(pool.spawn_read(move || {
                let result =
                    catch_unwind(AssertUnwindSafe(|| read(&db, input))).unwrap_or_else(|panic| {
                        // The payload is the application's: its drop may panic too, and must not cost the answer.
                        contain(move || drop(panic));
                        Err(GkSqliteErrorCode::PANIC_POOLED_READ.error())
                    });
                // If it is the database's last handle, the database closes here. A panic in that (a hook's) is
                // told as an error.
                match contain_message(move || drop(db)) {
                    // BRANCH: the read worked, and this future is the one left to hear of it
                    Err(message) if result.is_ok() => {
                        Err(GkSqliteErrorCode::CLOSE_PANICKED.because(message.into()))
                    }
                    _ => result,
                }
            })),
        };
        async move {
            match started {
                Ok(answer) => answer
                    .await
                    .unwrap_or(Err(GkSqliteErrorCode::READ_NOT_RUN.error())),
                Err(e) => Err(e),
            }
        }
    }

    fn require_readonly(&self, sql: &str) -> Result<(), GkSqliteError> {
        // BRANCH: these run on a reader, which cannot see the transaction
        if self.in_transaction() {
            return Err(GkSqliteError::invalid(error::ASYNC_READ_IN_TRANSACTION));
        }
        // BRANCH: reject statements that must run on the writer
        if !self.classify_statement(sql)? {
            return Err(GkSqliteError::invalid(error::ASYNC_QUERY_NOT_READ_ONLY));
        }
        Ok(())
    }
}

impl GkAsyncDatabase for GkSqliteDb {
    fn read<T, F>(&self, f: F) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Connection) -> Result<T, GkSqliteError>,
    {
        GkSqliteFuture::ready(self.with_reader(f))
    }

    fn execute_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<GkSqliteWriteOutcome> {
        let sql: GkSqlText = sql.into();
        let params = statement_args!(params);
        if let Err(e) = self.tell_owed_before(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        let readonly = match self.classify_for_execute(&sql) {
            // Nothing known of it (the reader could not be had): the writer runs it.
            Ok(r) => r.unwrap_or(false),
            // BRANCH: classification failed (bad SQL)
            Err(e) => return GkSqliteFuture::ready(Err(e)),
        };
        // BRANCH: read-only statement runs on a reader
        if readonly {
            let read = self.execute_on_reader(&sql, &params);
            // BRANCH: as the sync `execute`: the reader is held by a row callback of this thread
            if !reader::refused_in_callback(&read) {
                return GkSqliteFuture::ready(read);
            }
        }
        let cmd = GkSqliteWriteCommand::Execute { sql, params };
        let caller = self.caller();
        GkSqliteFuture::from_writer(self.writer.submit(|reply| GkSqliteMsg::Write {
            caller,
            cmd,
            reply,
        }))
    }

    fn query_row_async<T, F>(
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
        let params = statement_args!(params);
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| reader::query_row_bound(conn, &sql, &params, f))
    }

    fn query_map_async<T, F>(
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
        let params = statement_args!(params);
        // BRANCH: only read-only statements run on readers
        if let Err(e) = self.require_readonly(&sql) {
            return GkSqliteFuture::ready(Err(e));
        }
        self.read(|conn| reader::query_map_bound(conn, &sql, &params, f))
    }

    fn query_records_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>> {
        let sql: GkSqlText = sql.into();
        let params = statement_args!(params);
        if let Err(e) = self.tell_owed() {
            return GkSqliteFuture::ready(Err(e));
        }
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
}

impl GkPooledReads for GkSqliteDb {
    fn read_on<P, T, F>(
        &self,
        pool: &P,
        f: F,
    ) -> impl Future<Output = Result<T, GkSqliteError>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, GkSqliteError> + Send + 'static,
    {
        self.pooled(pool, Ok::<_, rusqlite::Error>(()), move |db, ()| {
            db.with_reader(f)
        })
    }

    fn query_row_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> impl Future<Output = Result<T, GkSqliteError>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T> + Send + 'static,
    {
        let sql: GkSqlText = sql.into();
        let params = params.into_params();
        self.pooled(pool, params, move |db, params| {
            db.query_row(&sql, params, f)
        })
    }

    fn query_map_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> impl Future<Output = Result<Vec<T>, GkSqliteError>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T> + Send + 'static,
    {
        let sql: GkSqlText = sql.into();
        let params = params.into_params();
        self.pooled(pool, params, move |db, params| {
            db.query_map(&sql, params, f)
        })
    }

    fn query_records_on<P>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> impl Future<Output = Result<Vec<GkSqliteRowRecord>, GkSqliteError>> + Send + 'static
    where
        P: GkDbAsyncRead,
    {
        let sql: GkSqlText = sql.into();
        let params = params.into_params();
        self.pooled(pool, params, move |db, params| {
            db.query_records(&sql, params)
        })
    }
}
