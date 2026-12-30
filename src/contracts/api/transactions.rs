//! The contracts of transactions and savepoints, with their guards.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{
    GkCompactStr, GkParams, GkSavepointAction, GkSqliteDb, GkSqliteErrorEnum, GkSqliteRowRecord,
    GkSqliteWriteOutcome, GkStatements,
};
use rusqlite::{DropBehavior, Row, TransactionBehavior};
use std::marker::PhantomData;

// ============================================================================
// Type Definition
// ============================================================================

/// An open transaction, as rusqlite's `Transaction`. Made by [`GkSqliteDb::unchecked_transaction`] or
/// [`GkSqliteDb::transaction_with_behavior`]; rolled back when dropped, unless its drop behavior says otherwise.
pub struct GkTransaction<'db> {
    pub(crate) db: &'db GkSqliteDb,
    /// Its nesting, always 0: savepoints in it are numbered from 1.
    pub(crate) depth: u32,
    pub(crate) drop_behavior: DropBehavior,
    /// Committed or rolled back: nothing is left to do when dropped.
    pub(crate) done: bool,
    /// The transaction is its thread's: the guard stays on it.
    pub(crate) _thread: PhantomData<*const ()>,
}

/// An open savepoint, as rusqlite's `Savepoint`: inside a transaction guard, or on its own as a transaction of its own.
/// Rolled back and released when dropped, unless its drop behavior says otherwise.
pub struct GkSavepoint<'a> {
    pub(crate) name: GkCompactStr,
    pub(crate) db: &'a GkSqliteDb,
    /// Its nesting: 1 for one opened in a transaction or on its own.
    pub(crate) depth: u32,
    pub(crate) drop_behavior: DropBehavior,
    /// Committed: nothing is left to do when dropped.
    pub(crate) done: bool,
    /// Opened with no transaction around it: it holds one, begun `IMMEDIATE`, which ends with it.
    pub(crate) outer: bool,
    /// The savepoint is its thread's: the guard stays on it.
    pub(crate) _thread: PhantomData<*const ()>,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Beginning a transaction that belongs to the calling thread.
pub trait GkTransactions {
    /// The guard of a transaction.
    type Transaction<'db>: GkTransactionGuard
    where
        Self: 'db;
    /// The guard of a savepoint.
    type Savepoint<'db>: GkSavepointGuard
    where
        Self: 'db;

    /// Executes an explicit transaction closure entirely on the dedicated writer thread.
    ///
    /// Reads performed inside this closure execute on the writer connection and will see
    /// uncommitted changes made earlier within the transaction. Reads performed outside
    /// continue executing on thread-local readers and see only committed data.
    ///
    /// STRICT CONSTRAINT: Closures must NOT perform external I/O or acquire synchronization locks.
    /// They must also NOT call back into this database (`execute`, `query_*`, `transaction`, ...): that waits for the
    /// writer thread, which is the thread running the closure, and deadlocks. Use the connection passed in.
    ///
    /// It behaves as code holding a rusqlite `Transaction` (see RUSQLITE_PARITY.md): returning `Ok` issues `COMMIT`,
    /// whose error is this call's. A closure that ended the transaction itself, or ignored that SQLite rolled it back,
    /// gets `cannot commit - no transaction is active`, and what it committed, or ran afterwards, stays. So leave
    /// `COMMIT` and `ROLLBACK` to the crate: then an error means nothing was kept.
    fn transaction<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static;

    /// A transaction guard, as rusqlite's `unchecked_transaction`, which asks for `BEGIN DEFERRED`. The write lock is
    /// taken at once all the same (`BEGIN IMMEDIATE`), so that no caller is handed `SQLITE_BUSY` later.
    fn unchecked_transaction(&self) -> Result<Self::Transaction<'_>, GkSqliteErrorEnum>;

    /// A transaction guard that starts with the `BEGIN` of `behavior`, as rusqlite's `transaction_with_behavior`. It
    /// fails, as there, when the calling thread is in a transaction already.
    fn transaction_with_behavior(
        &self,
        behavior: TransactionBehavior,
    ) -> Result<Self::Transaction<'_>, GkSqliteErrorEnum>;

    /// A savepoint of its own, as rusqlite's `Connection::savepoint`: a transaction that ends with it, or a savepoint
    /// in the transaction the calling thread holds.
    fn savepoint(&self) -> Result<Self::Savepoint<'_>, GkSqliteErrorEnum>;

    /// [`savepoint`](Self::savepoint) with a name, as rusqlite's `savepoint_with_name`.
    fn savepoint_with_name(&self, name: &str) -> Result<Self::Savepoint<'_>, GkSqliteErrorEnum>;
}

/// What the guard of a transaction and that of a savepoint share.
pub trait GkGuard: GkStatements + Sized {
    /// The guard of a savepoint inside this.
    type Savepoint<'guard>: GkSavepointGuard
    where
        Self: 'guard;

    /// What happens when the guard is dropped without being ended.
    fn drop_behavior(&self) -> DropBehavior;

    /// Sets what happens when the guard is dropped without being ended. A drop cannot return an error: with
    /// `DropBehavior::Commit`, a commit that fails is only a
    /// [background error](crate::GkDatabase::background_errors). Call `commit` (or `finish`) to learn whether
    /// the writes were kept.
    fn set_drop_behavior(&mut self, drop_behavior: DropBehavior);

    /// A savepoint inside this, as rusqlite's `savepoint`.
    fn savepoint(&mut self) -> Result<Self::Savepoint<'_>, GkSqliteErrorEnum>;

    /// A savepoint of the given name inside this, as rusqlite's `savepoint_with_name`.
    fn savepoint_with_name(&mut self, name: &str)
    -> Result<Self::Savepoint<'_>, GkSqliteErrorEnum>;

    /// Ends the guard by its drop behavior, and reports how that went, as rusqlite's `finish`.
    fn finish(self) -> Result<(), GkSqliteErrorEnum>;
}

/// Ending a transaction by hand.
pub trait GkTransactionGuard: GkGuard {
    /// Commits the transaction, as rusqlite's `commit`.
    fn commit(self) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// Rolls the transaction back, as rusqlite's `rollback`.
    fn rollback(self) -> Result<(), GkSqliteErrorEnum>;
}

/// Ending a savepoint by hand.
pub trait GkSavepointGuard: GkGuard {
    /// The savepoint's name.
    fn name(&self) -> &str;

    /// Keeps what was done since the savepoint and releases it, as rusqlite's `commit`. On its own, that commits.
    fn commit(self) -> Result<(), GkSqliteErrorEnum>;

    /// Undoes what was done since the savepoint, which stays open, as rusqlite's `rollback`.
    fn rollback(&mut self) -> Result<(), GkSqliteErrorEnum>;
}

/// Transactions held by an id and not by a thread.
pub trait GkSessions {
    /// Begins a session and returns its id. It holds the writer until [`end_session`](Self::end_session): writes of
    /// others wait.
    fn begin_session(&self) -> Result<u64, GkSqliteErrorEnum>;

    /// [`begin_session`](Self::begin_session) with the `BEGIN` of `behavior`. The write lock is taken at once for
    /// `Deferred` too (`BEGIN IMMEDIATE`), so that no caller is handed `SQLITE_BUSY` later; `Exclusive` sends
    /// `BEGIN EXCLUSIVE`.
    fn begin_session_with_behavior(
        &self,
        behavior: rusqlite::TransactionBehavior,
    ) -> Result<u64, GkSqliteErrorEnum>;

    /// Runs a statement in the session.
    fn session_execute(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// Runs an `INSERT` of one row in the session and returns its rowid.
    fn session_execute_insert(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<i64, GkSqliteErrorEnum>;

    /// Runs a batch of statements in the session.
    fn session_execute_batch(
        &self,
        session_id: u64,
        sql: &str,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// Every row of a query, inside the session: it sees the session's uncommitted writes.
    fn session_query_map<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;

    /// Every row of a query as values, inside the session.
    fn session_query_records(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>;

    /// The first row of a query, inside the session.
    fn session_query_row<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Opens, rolls back to or releases a savepoint of the session.
    fn session_savepoint(
        &self,
        session_id: u64,
        action: GkSavepointAction,
    ) -> Result<(), GkSqliteErrorEnum>;

    /// Ends the session: commits it when `commit` is true, rolls it back otherwise.
    fn end_session(
        &self,
        session_id: u64,
        commit: bool,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;
}
