//! The database, and the contract of opening one.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::{
    GkBackgroundErrors, GkConnectionOptions, GkSqliteCommitCounter, GkSqliteConfig,
    GkSqliteErrorEnum, GkSqliteMsg, GkSqliteWriterHandle, GkWriterTx,
};
use crate::reader::GkSlotRegistry;
use crate::setup::GkSetupList;
use crate::{GkArc, GkCount, Intrusive};
use std::sync::atomic::AtomicPtr;

// ============================================================================
// Type Definition
// ============================================================================

/// Thread-safe database connection router.
/// Its synchronous methods are those of [`GkStatements`](crate::GkStatements) and its neighbours, its asynchronous ones
/// those of [`GkAsyncDatabase`](crate::GkAsyncDatabase).
/// Automatically routes read queries to thread-local connections and write
/// statements to a single dedicated writer thread.
///
/// It counts its own owners: [`open`](Self::open) returns a `GkArc<GkSqliteDb>`, cloning that is cheap, and the
/// writer stops with the last clone.
pub struct GkSqliteDb {
    pub(crate) config: GkSqliteConfig,
    pub(crate) reader_options: GkConnectionOptions,
    pub(crate) writer: GkSqliteWriterHandle,
    pub(crate) path: Box<str>,
    pub(crate) id: u64,
    pub(crate) committed: GkArc<GkSqliteCommitCounter>,
    /// Registrations made at run time, which each reader applies before its next use.
    pub(crate) setup: GkArc<GkSetupList>,
    /// Each thread's slot of this database (its reader, its last write), closed all at once when the database drops.
    pub(crate) slots: GkArc<GkSlotRegistry>,
    /// The box this lives in, as `Box::into_raw` gave it: the pointer a handle made from `&self` must hold, since one
    /// made from the reference could only read, and the last handle frees the box through its pointer. Set once by
    /// `open`, before the database is shared.
    pub(crate) this: AtomicPtr<GkSqliteDb>,
    pub(crate) refs: GkCount,
}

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

    /// What went wrong with no call to answer: a guard that could not end when it dropped, a transaction rolled back for
    /// being idle, a panic the writer caught. Look into it from time to time, and after closing the database, through a
    /// clone kept from before:
    ///
    /// ```
    /// use adaptif_gatotkaca_sqlite::{GkSqliteDb, contracts::*};
    ///
    /// let db = GkSqliteDb::open_in_memory()?;
    /// while let Some(error) = db.background_errors().take() {
    ///     eprintln!("{error}");
    /// }
    /// # Ok::<(), adaptif_gatotkaca_sqlite::GkSqliteErrorEnum>(())
    /// ```
    fn background_errors(&self) -> &GkArc<GkBackgroundErrors>;

    /// The producing end of the writer's queue, for messages built by hand.
    fn writer_sender(&self) -> GkArc<GkWriterTx<GkSqliteMsg>>;

    /// Closes the calling thread's reader and, when `this` is the only handle, flushes and stops the writer.
    fn close(this: &mut GkArc<Self>) -> Result<(), GkSqliteErrorEnum>;

    /// A private in-memory database with the default configuration, as rusqlite's `Connection::open_in_memory`. All
    /// of its connections share it.
    fn open_in_memory() -> Result<GkArc<Self>, GkSqliteErrorEnum>;
}
