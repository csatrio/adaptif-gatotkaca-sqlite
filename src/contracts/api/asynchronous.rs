//! The contracts of the async API, with its guards and futures.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkArc;
use crate::async_api::GkFutureState;
use crate::async_transaction::{GkAsyncSession, GkBeginState};
use crate::contracts::{
    GkCompactStr, GkDbAsyncRead, GkParams, GkSqlText, GkSqliteDb, GkSqliteErrorEnum,
    GkSqliteRowRecord, GkSqliteWriteOutcome,
};
use rusqlite::{Connection, Row, TransactionBehavior};
use std::future::Future;
use std::marker::PhantomData;

// ============================================================================
// Type Definition
// ============================================================================

/// Result of an `*_async` call: a plain `std::future::Future` driven by `std::task::Waker`, so any executor that
/// polls it will do.
///
/// A read has already run, on the calling thread, when the method returns, so its future is complete. A write is
/// on its way to the writer thread; dropping the future does not cancel it.
#[must_use = "a write is sent already, but only its future says whether it worked: await it"]
pub struct GkSqliteFuture<T> {
    pub(crate) state: GkFutureState<T>,
}

/// An open transaction for async code: rusqlite's `Transaction`, with futures. Made by
/// [`GkSqliteDb::transaction_async`]. `Send + 'static`: it may be held across `.await` and moved between threads.
///
/// Dropped without `commit` or `rollback`, it is rolled back (without waiting: see the module's documentation).
#[must_use = "a transaction is rolled back when dropped: end it with commit or rollback"]
pub struct GkAsyncTransaction {
    pub(crate) session: GkAsyncSession,
    /// Savepoints are numbered from it: 0.
    pub(crate) depth: u32,
    /// Committed or rolled back: nothing is left to do when dropped.
    pub(crate) done: bool,
}

/// An open savepoint inside a [`GkAsyncTransaction`] (or another savepoint), as rusqlite's `Savepoint`, with futures.
/// It borrows the guard it was made from until it ends.
///
/// Dropped without `commit`, it is rolled back to and released ahead of the transaction's next message.
#[must_use = "a savepoint is rolled back when dropped: end it with commit"]
pub struct GkAsyncSavepoint<'a> {
    pub(crate) name: GkCompactStr,
    pub(crate) session: &'a mut GkAsyncSession,
    /// Its nesting: 1 for one opened in the transaction.
    pub(crate) depth: u32,
    /// Committed, or never opened: nothing is left to do when dropped.
    pub(crate) done: bool,
}

/// The future of a guard's `query_row`: the first row, made into a value by the closure once the rows are back. It
/// borrows nothing: it may be held across `.await`, and is `Send` when the closure is.
#[must_use = "the query is sent already, but only its future gives its row: await it"]
pub struct GkRowFuture<T, F> {
    pub(crate) records: GkSqliteFuture<Vec<GkSqliteRowRecord>>,
    /// Taken when the rows are back.
    pub(crate) f: Option<F>,
    /// What `f` makes; `fn() -> T` keeps `T` from deciding the future's auto traits.
    pub(crate) out: PhantomData<fn() -> T>,
}

/// The future of a guard's `query_map`: every row, each made into a value by the closure once the rows are back.
#[must_use = "the query is sent already, but only its future gives its rows: await it"]
pub struct GkRowsFuture<T, F> {
    pub(crate) records: GkSqliteFuture<Vec<GkSqliteRowRecord>>,
    /// Taken when the rows are back.
    pub(crate) f: Option<F>,
    /// What `f` makes; `fn() -> T` keeps `T` from deciding the future's auto traits.
    pub(crate) out: PhantomData<fn() -> T>,
}

/// The future of [`GkSqliteDb::transaction_async`]: the transaction, once the writer has begun it. The `BEGIN` is sent
/// when it is first polled.
///
/// Dropping it before it is ready is safe: a transaction begun meanwhile is rolled back, and one not yet begun never
/// is, so no session is left holding the writer.
#[must_use = "futures do nothing unless polled; a dropped one begins no transaction"]
pub struct GkBeginFuture {
    pub(crate) state: GkBeginState,
    /// `None` only with the state `Failed`: the database was not in a `GkArc` to hold.
    pub(crate) db: Option<GkArc<GkSqliteDb>>,
}

// ============================================================================
// Contract Definition
// ============================================================================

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
