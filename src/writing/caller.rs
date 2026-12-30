//! Who a message to the writer comes from.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use std::sync::atomic::{AtomicU64, Ordering};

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
}

impl GkCaller for GkCallerId {
    fn current() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        thread_local! {
            static ID: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
        }
        // A thread whose locals are gone gets a one-off id: it cannot hold a transaction across calls.
        Self(
            ID.try_with(|id| *id)
                .unwrap_or_else(|_| NEXT.fetch_add(1, Ordering::Relaxed)),
        )
    }
}
