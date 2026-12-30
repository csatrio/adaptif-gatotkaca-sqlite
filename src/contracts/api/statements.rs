//! The contracts of running statements.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkParams;
use crate::{GkSqliteErrorEnum, GkSqliteRowRecord, GkSqliteWriteOutcome};
use rusqlite::Row;

// ============================================================================
// Contract Definition
// ============================================================================

/// Running statements: a database, and the transaction and savepoint guards on it. Code generic over this runs in a
/// transaction or out of one.
pub trait GkStatements {
    /// Executes a statement: a read-only one on this thread's reader, any other on the writer.
    ///
    /// The statement is classified by its text and a thread-local cache first, then, when those cannot tell, by
    /// `conn.prepare(sql)` on the reader: not `prepare_cached`, so that a write's statement does not fill the reader's
    /// statement cache. Returns `GkSqliteWriteOutcome` containing rows affected and assigned sequence token.
    fn execute(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// Executes an arbitrary batch of statements.
    /// Non-readonly batches are routed to the dedicated writer thread.
    ///
    /// A batch without transaction control is atomic, and shares its commit with other writes. One with `BEGIN`,
    /// `COMMIT` and the like runs as SQLite runs a script: it stops at the first error, and a transaction it leaves
    /// open stays this thread's.
    fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// Runs an `INSERT` of one row and returns its rowid. A statement that inserts no row (`INSERT OR IGNORE` on a
    /// duplicate) or several is `StatementChangedRows(n)`, as rusqlite's `Statement::insert` has it.
    fn execute_insert(&self, sql: &str, params: impl GkParams) -> Result<i64, GkSqliteErrorEnum>;

    /// Executes a read query expecting a single row on a thread-local reader connection.
    /// A write this thread was acknowledged for is already committed, so the read sees it.
    fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Executes a read query mapping all rows on a thread-local reader connection.
    fn query_map<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>;

    /// Executes a read query returning concrete row records.
    fn query_records(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>;

    /// A query that must return exactly one row, as rusqlite's `query_one`: `QueryReturnedNoRows` without one,
    /// `QueryReturnedMoreThanOneRow` with more.
    fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
}

/// The statements only a database has: many rows in one transaction, and closures with an error type of their own.
pub trait GkDatabaseStatements: GkStatements {
    /// Runs `sql` once per set of parameters, all in one transaction: every row is written, or none.
    fn execute_many<P: GkParams>(
        &self,
        sql: &str,
        params: impl IntoIterator<Item = P>,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

    /// `query_row` with a closure that returns an error type of the caller's, as rusqlite's `query_row_and_then`.
    fn query_row_and_then<T, E, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, E>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> Result<T, E>,
        E: From<GkSqliteErrorEnum>;

    /// `query_map` with a closure that returns an error type of the caller's, as rusqlite's `Statement::query_and_then`
    /// collected: the rows up to the first error, which is returned.
    fn query_and_then<T, E, P, F>(&self, sql: &str, params: P, f: F) -> Result<Vec<T>, E>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> Result<T, E>,
        E: From<GkSqliteErrorEnum>;
}
