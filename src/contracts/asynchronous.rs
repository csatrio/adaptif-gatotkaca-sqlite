//! The contracts of the asynchronous API: futures driven by `poll` alone, guards for them, and reads through a pool.

// ============================================================================
// Import Definition
// ============================================================================

use super::GkParams;
use crate::{
    BlockingExecutor, GkRowFuture, GkRowsFuture, GkSqlText, GkSqliteErrorEnum, GkSqliteFuture,
    GkSqliteRowRecord, GkSqliteWriteOutcome,
};
use rusqlite::{Connection, Row, TransactionBehavior};
use std::future::Future;

// ============================================================================
// Contract Definition
// ============================================================================

/// Where reads go to run: a thread pool, an async runtime's blocking pool, or both.
///
/// `spawn_read` takes `read` when it is called, not when its future is first polled, and runs it once on some thread,
/// or drops it. The future gives what `read` returned, or `None` if it was not run (the read's future then ends with
/// [`GkSqliteErrorEnum::ReadNotRun`]). Dropping the future does not take the
/// read back. `read` catches its own panics.
///
/// Each thread that runs reads gets a read connection of each database it reads, kept until the thread exits or the
/// database drops: long-lived threads keep them warm.
///
/// [`GkReadPool`](crate::GkReadPool) implements it. Another pool is one method, as tokio's blocking threads:
///
/// ```ignore
/// struct GkTokioReads;
///
/// impl GkDbAsyncRead for GkTokioReads {
///     fn spawn_read<R: Send + 'static>(
///         &self,
///         read: impl FnOnce() -> R + Send + 'static,
///     ) -> impl Future<Output = Option<R>> + Send + 'static {
///         let task = tokio::task::spawn_blocking(read);
///         async move { task.await.ok() }
///     }
/// }
/// ```
pub trait GkDbAsyncRead {
    /// Takes the read, to run it once on a thread of its choosing.
    fn spawn_read<R: Send + 'static>(
        &self,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> impl Future<Output = Option<R>> + Send + 'static;
}

/// Statements and reads that give futures: a read runs now, on the calling thread; a write is sent to the writer.
pub trait GkAsyncDatabase {
    /// Runs `f` now, on the calling thread's own read-only connection, and returns its result as a completed
    /// future. `f` must not call back into this database.
    ///
    /// It does not wait for earlier writes; `await` the write first (its acknowledgement already implies the
    /// commit). It never sees an open transaction, the caller's own included.
    fn read<T, F>(&self, f: F) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Connection) -> Result<T, GkSqliteErrorEnum>;

    /// Async `execute`: write statements go to the writer thread, read-only ones run on the calling thread.
    ///
    /// A transaction opened with `BEGIN` belongs to the thread that sent it, not to the task: tasks that share a
    /// thread share the transaction. Use a session where that matters.
    fn execute_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<GkSqliteWriteOutcome>;

    /// Async single-row query. The statement must be read-only (use `execute_async` or
    /// `query_records_async` for `INSERT ... RETURNING`).
    fn query_row_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<T>
    where
        T: Send,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Async multi-row query. The statement must be read-only.
    fn query_map_async<T, F>(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkSqliteFuture<Vec<T>>
    where
        T: Send,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;

    /// Async query returning concrete row records. Read-only statements run on the calling thread; a
    /// write statement with `RETURNING` goes to the writer thread.
    fn query_records_async(
        &self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>>;
}

/// Reads on the threads of a [`GkDbAsyncRead`].
pub trait GkPooledReads {
    /// Runs `f` on a thread `pool` chooses, with that thread's read-only connection, and returns a future of its
    /// result. The calling thread opens no connection and waits for nothing (unless `pool` makes it): this is the
    /// read for an async runtime, whose worker threads should not run SQLite. `f` must not call back into this
    /// database.
    ///
    /// As [`read`](crate::contracts::GkAsyncDatabase::read), it does not wait for earlier writes (`await` them first).
    /// While the calling thread holds a transaction (`BEGIN`), it is refused, since the pool's thread could not see it.
    /// Dropping the future does not cancel the read. A write through the `*_on` methods (`INSERT ... RETURNING`) does
    /// not change the calling thread's `last_insert_rowid` or `changes`.
    fn read_on<P, T, F>(
        &self,
        pool: &P,
        f: F,
    ) -> impl Future<Output = Result<T, GkSqliteErrorEnum>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, GkSqliteErrorEnum> + Send + 'static;

    /// [`query_row`](crate::contracts::GkStatements::query_row) on a thread `pool` chooses, as
    /// [`read_on`](Self::read_on). A statement that writes (`INSERT ... RETURNING`) goes to the writer from there, as
    /// `query_row` sends it.
    fn query_row_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> impl Future<Output = Result<T, GkSqliteErrorEnum>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T> + Send + 'static;

    /// [`query_map`](crate::contracts::GkStatements::query_map) on a thread `pool` chooses, as
    /// [`query_row_on`](Self::query_row_on).
    fn query_map_on<P, T, F>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> impl Future<Output = Result<Vec<T>, GkSqliteErrorEnum>> + Send + 'static
    where
        P: GkDbAsyncRead,
        T: Send + 'static,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T> + Send + 'static;

    /// [`query_records`](crate::contracts::GkStatements::query_records) on a thread `pool` chooses, as
    /// [`query_row_on`](Self::query_row_on).
    fn query_records_on<P>(
        &self,
        pool: &P,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> impl Future<Output = Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>> + Send + 'static
    where
        P: GkDbAsyncRead;
}

/// Beginning a transaction that belongs to no thread.
pub trait GkAsyncTransactions {
    /// The guard of a transaction, which may be held across `.await` and moved between threads.
    type AsyncTransaction: GkAsyncTransactionGuard + Send + 'static;
    /// The future of a transaction.
    type Begin: Future<Output = Result<Self::AsyncTransaction, GkSqliteErrorEnum>> + Send + 'static;

    /// Begins a transaction for async code, `DEFERRED` as
    /// [`unchecked_transaction`](crate::contracts::GkTransactions::unchecked_transaction), which takes the write lock
    /// at once all the same: a future of a [`GkAsyncTransaction`](crate::GkAsyncTransaction), which may be held across
    /// `.await` and moved between threads.
    ///
    /// It waits, without blocking, for a transaction another caller holds, up to `busy_timeout`. It belongs to no
    /// thread: a `BEGIN` the calling thread sent through `execute` does not stop it, and it waits for that one too.
    fn transaction_async(&self) -> Self::Begin;

    /// [`transaction_async`](Self::transaction_async), starting with the `BEGIN` of `behavior`.
    fn transaction_async_with_behavior(&self, behavior: TransactionBehavior) -> Self::Begin;
}

/// Running statements inside an async guard. Each is sent when the method is called; dropping its future does not take
/// it back.
pub trait GkAsyncStatements {
    /// Runs a statement in the transaction, as rusqlite's `execute`.
    fn execute(
        &mut self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<GkSqliteWriteOutcome>;

    /// Runs a batch of statements in the transaction, as rusqlite's `execute_batch`.
    fn execute_batch(&mut self, sql: impl Into<GkSqlText>) -> GkSqliteFuture<GkSqliteWriteOutcome>;

    /// Runs an `INSERT` of one row in the transaction, and gives its rowid.
    fn execute_insert(
        &mut self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<i64>;

    /// Every row of a query as values, inside the transaction.
    fn query_records(
        &mut self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
    ) -> GkSqliteFuture<Vec<GkSqliteRowRecord>>;

    /// The first row of a query, inside the transaction, as rusqlite's `query_row`. `f` runs when the rows are
    /// back, in the task that polls the future.
    fn query_row<T, F>(
        &mut self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkRowFuture<T, F>
    where
        T: Send,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Every row of a query, inside the transaction, as rusqlite's `query_map` collected. `f` runs when the rows
    /// are back, in the task that polls the future.
    fn query_map<T, F>(
        &mut self,
        sql: impl Into<GkSqlText>,
        params: impl GkParams,
        f: F,
    ) -> GkRowsFuture<T, F>
    where
        T: Send,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;
}

/// What the async guard of a transaction and that of a savepoint share.
pub trait GkAsyncGuard: GkAsyncStatements + Sized {
    /// The guard of a savepoint inside this.
    type Savepoint<'guard>: GkAsyncSavepointGuard + Send
    where
        Self: 'guard;

    /// The session the guard runs in.
    fn session_id(&self) -> u64;

    /// A savepoint inside this, as rusqlite's `savepoint`. The guard is borrowed until the savepoint ends.
    fn savepoint(
        &mut self,
    ) -> impl Future<Output = Result<Self::Savepoint<'_>, GkSqliteErrorEnum>> + Send + '_;

    /// A savepoint of the given name inside this, as rusqlite's `savepoint_with_name`.
    fn savepoint_with_name(
        &mut self,
        name: &str,
    ) -> impl Future<Output = Result<Self::Savepoint<'_>, GkSqliteErrorEnum>> + Send + '_;
}

/// Ending an async transaction by hand.
pub trait GkAsyncTransactionGuard: GkAsyncGuard {
    /// Commits the transaction, as rusqlite's `commit`. The commit is sent now, and happens even if the future is
    /// dropped.
    fn commit(self) -> GkSqliteFuture<GkSqliteWriteOutcome>;

    /// Rolls the transaction back, as rusqlite's `rollback`. The rollback is sent now, and happens even if the future
    /// is dropped.
    fn rollback(self) -> GkSqliteFuture<()>;
}

/// Ending an async savepoint by hand.
pub trait GkAsyncSavepointGuard: GkAsyncGuard {
    /// The savepoint's name.
    fn name(&self) -> &str;

    /// Keeps what was done since the savepoint and releases it, as rusqlite's `commit`.
    fn commit(self) -> GkSqliteFuture<()>;

    /// Undoes what was done since the savepoint, which stays open, as rusqlite's `rollback`.
    fn rollback(&mut self) -> GkSqliteFuture<()>;
}

/// A read pool over an executor of the application's.
pub trait GkPooling: GkDbAsyncRead {
    /// The executor the reads run on.
    type Executor: BlockingExecutor;

    /// Reads on `pool`. Give a clone or a reference to keep the executor the application's. Reads it takes run even if
    /// it is shut down while they are queued, when the executor keeps that promise of `spawn_mandatory`. Reads handed
    /// to a shut-down executor that does not run them end with
    /// [`GkSqliteErrorEnum::ReadNotRun`]. How many threads read, and so how many
    /// read connections each database gets, is the executor's own setting: threads that exit when idle close their
    /// connections and open new ones when they come back.
    fn with_pool(pool: Self::Executor) -> Self;

    /// The executor the reads run on: to share it with other work, spawn on it, or ask whether it is shut down.
    fn get_threadpool(&self) -> &Self::Executor;
}
