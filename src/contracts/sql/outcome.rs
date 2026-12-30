//! What a write did, and the count of commits.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{GkArc, GkCount, Intrusive};
use std::sync::atomic::{AtomicU64, Ordering};

// ============================================================================
// Type Definition
// ============================================================================

/// What a write did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GkSqliteWriteOutcome {
    /// Number of rows modified by the write statement
    pub rows: usize,
    /// The write's sequence token: strictly increasing, never handed out twice. Once `last_committed()` has reached
    /// it, the write is settled: committed, or (inside a transaction that was rolled back) known not to be
    pub seq: u64,
    /// Last inserted row ID on the writer connection
    pub last_insert_rowid: i64,
}

/// Atomic counter of the highest sequence number that is settled: its `COMMIT` has returned, or the transaction it
/// was numbered in is rolled back. It never goes back. The database and the writer thread
/// share it as `GkArc<GkSqliteCommitCounter>`.
#[derive(Debug)]
pub struct GkSqliteCommitCounter {
    pub(crate) value: AtomicU64,
    pub(crate) refs: GkCount,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// The highest settled sequence number.
pub trait GkCommitCounter: Intrusive + Sized {
    /// A counter that starts at `initial`.
    fn new(initial: u64) -> GkArc<Self>;

    /// The highest settled sequence number.
    fn load(&self, ordering: Ordering) -> u64;

    /// Sets it.
    fn store(&self, val: u64, ordering: Ordering);
}
