//! What the crate can tell of a statement from its text.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkSqliteErrorEnum;
use rusqlite::Connection;

// ============================================================================
// Type Definition
// ============================================================================

/// A statement that opens, closes or marks a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GkTxnVerb {
    Begin,
    /// `COMMIT` or `END`.
    Commit,
    /// `ROLLBACK` of the whole transaction.
    Rollback,
    /// `ROLLBACK TO` a savepoint, which leaves the transaction open.
    RollbackTo,
    Savepoint,
    Release,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// What the crate can tell of a statement: where it runs, and whether it writes.
pub trait GkSqlClassification {
    /// Returns true if the statement is transaction control: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` or
    /// `RELEASE`. It runs on the writer.
    fn is_explicit_transaction_sql(&self) -> bool;

    /// Returns true if the statement is a PRAGMA that belongs to the writer connection: one that sets or does
    /// something, or reads a setting of the writer.
    fn is_state_modifying_pragma(&self) -> bool;

    /// The answer [`is_readonly_statement`](Self::is_readonly_statement) gave on this thread, if it was asked before.
    fn cached_readonly(&self) -> Option<bool>;

    /// Whether the statement only reads, as SQLite says when it prepares it on `conn`. The answer is remembered for
    /// the thread.
    fn is_readonly_statement(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum>;

    /// Whether every statement of a batch only reads. `false` too, without a look at it, for a batch that mentions
    /// `PRAGMA`, `ATTACH`, `DETACH` or `VACUUM`, or calls `last_insert_rowid()`, `changes()` or `total_changes()`.
    fn is_readonly_batch(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum>;
}
