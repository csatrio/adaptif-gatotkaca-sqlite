//! Who a message to the writer comes from.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use std::{
    cell::Cell,
    sync::atomic::{AtomicU64, Ordering},
};

static NEXT: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// Nothing to drop, so it is there while the thread's other locals are destroyed.
    static ID: Cell<u64> = Cell::new(NEXT.fetch_add(1, Ordering::Relaxed));
}

// ============================================================================
// Caller Definition
// ============================================================================

impl GkCallerId {
    /// No thread: work that comes from no caller. It never holds a transaction.
    pub(crate) const NOBODY: Self = Self(0);

    /// The number.
    pub(crate) const fn raw(self) -> u64 {
        self.0
    }

    /// Gives the calling thread another id from now on. For a thread that is exiting, with nothing left under the old one
    /// but what it sent: see `GkSqliteDb::send_write`.
    pub(crate) fn renew() {
        let _ = ID.try_with(|id| id.set(NEXT.fetch_add(1, Ordering::Relaxed)));
    }
}

impl GkCaller for GkCallerId {
    fn current() -> Self {
        // A thread whose locals are gone gets a one-off id: it cannot hold a transaction across calls.
        Self(
            ID.try_with(Cell::get)
                .unwrap_or_else(|_| NEXT.fetch_add(1, Ordering::Relaxed)),
        )
    }
}
