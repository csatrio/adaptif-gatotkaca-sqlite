//! The writer, as the rest of the crate and its users hold it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkArc;
use crate::contracts::{
    GkBackgroundErrors, GkSqliteCommitCounter, GkSqliteErrorEnum, GkSqliteMsg, GkWriterTx,
};
use crate::reader::GkSlotRegistry;
use crate::setup::GkSetupList;
use crate::writer::{GkWriterFlags, GkWriterSeat};
use rusqlite::InterruptHandle;
use std::thread::JoinHandle;

// ============================================================================
// Type Definition
// ============================================================================

/// The writer thread, held by its database: how to send to it, watch it and stop it.
pub struct GkSqliteWriterHandle {
    pub(crate) thread: Option<JoinHandle<()>>,
    /// Interrupts what the writer connection is running.
    pub(crate) interrupt: InterruptHandle,
    pub(crate) sender: GkArc<GkWriterTx<GkSqliteMsg>>,
    pub(crate) committed: GkArc<GkSqliteCommitCounter>,
    pub(crate) flags: GkArc<GkWriterFlags>,
    pub(crate) seat: GkArc<GkWriterSeat>,
    /// What failed with no call to answer.
    pub(crate) errors: GkArc<GkBackgroundErrors>,
    /// Whether a blocked caller waits awake for its reply before it sleeps.
    pub(crate) caller_spin: bool,
}

/// What the writer shares with the database that owns it.
pub(crate) struct GkWriterShared {
    pub(crate) committed: GkArc<GkSqliteCommitCounter>,
    /// The slots of the threads that use the database: the writer unlinks those of threads that exited.
    pub(crate) slots: GkArc<GkSlotRegistry>,
    /// The run-time registrations: the writer frees the ones replaced.
    pub(crate) setup: GkArc<GkSetupList>,
    /// Where the writer leaves what it has no call to answer with.
    pub(crate) errors: GkArc<GkBackgroundErrors>,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// The writer's modes: a database, and the handle of its writer.
pub trait GkWriterControl {
    /// Whether each drained batch is committed at once.
    fn is_autocommit_mode(&self) -> bool;

    /// Turns autocommit mode on or off. It takes effect at once.
    fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum>;

    /// Turns batching on or off at run time: see [`GkSqliteConfig::autobatch`](crate::GkSqliteConfig::autobatch).
    fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum>;

    /// Whether writes of different callers may share a transaction.
    fn is_autobatch(&self) -> bool;

    /// A passive WAL checkpoint. It waits, up to `busy_timeout`, for a transaction another thread holds to end.
    fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum>;
}

/// The handle of the writer thread.
pub trait GkWriterHandle: GkWriterControl {
    /// The producing end of the writer's queue.
    fn sender(&self) -> &GkArc<GkWriterTx<GkSqliteMsg>>;

    /// Interrupts what the writer connection is running, from any thread.
    fn interrupt_handle(&self) -> &InterruptHandle;

    /// The counter of settled sequence numbers.
    fn committed(&self) -> &GkSqliteCommitCounter;

    /// Stops the writer after it has run what is queued (an open session is rolled back instead) and joins it.
    /// `WriterDead` when the writer had panicked.
    fn shutdown(&mut self) -> Result<(), GkSqliteErrorEnum>;
}
