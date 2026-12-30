//! The contract of a database itself.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{GkArc, GkSqliteConfig, GkSqliteErrorEnum, GkSqliteMsg, GkWriterTx, Intrusive};

// ============================================================================
// Contract Definition
// ============================================================================

/// Opening, closing and describing a database.
pub trait GkDatabase: Intrusive + Sized {
    /// Opens or creates a new SQLite database in WAL mode with read/write routing.
    fn open(path: &str, config: GkSqliteConfig) -> Result<GkArc<Self>, GkSqliteErrorEnum>;

    /// The number of this database in the process: no two that were opened share one.
    fn id(&self) -> u64;

    /// The path its connections open: absolute, whatever `open` was given, and a URI for an in-memory database.
    fn path(&self) -> &str;

    /// The configuration it was opened with, as the caller gave it.
    fn config(&self) -> &GkSqliteConfig;

    /// The highest sequence number that is settled: see
    /// [`GkSqliteWriteOutcome::seq`](crate::GkSqliteWriteOutcome::seq).
    fn last_committed(&self) -> u64;

    /// Whether the calling thread holds a transaction it opened with `BEGIN` or `SAVEPOINT`. While it does, its
    /// statements and `query_*` calls run in that transaction, on the writer.
    fn in_transaction(&self) -> bool;

    /// The producing end of the writer's queue, for messages built by hand.
    fn writer_sender(&self) -> GkArc<GkWriterTx<GkSqliteMsg>>;

    /// Closes the calling thread's reader and, when `this` is the only handle, flushes and stops the writer.
    fn close(this: &mut GkArc<Self>) -> Result<(), GkSqliteErrorEnum>;

    /// A private in-memory database with the default configuration, as rusqlite's `Connection::open_in_memory`. All
    /// of its connections share it.
    fn open_in_memory() -> Result<GkArc<Self>, GkSqliteErrorEnum>;
}
