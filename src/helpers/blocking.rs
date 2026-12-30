//! What a thread that waits needs: whether it may, and what it waits with.

// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_utils::{GkTaskThreadWaiter, gk_blocking_forbidden};
use std::{
    cell::Cell,
    sync::atomic::{AtomicU32, Ordering},
    thread,
};

// ============================================================================
// Blocking Definition
// ============================================================================

/// Panics, as [`blocking_forbidden`] does, if the calling task forbids blocking. For a call that lends
/// the writer its stack, or begins something: it refuses here, before anything is sent, since a panic in the wait would
/// come after the writer has the work.
pub(crate) fn refuse_if_blocking_forbidden(call: &'static str, instead: &'static str) {
    if gk_blocking_forbidden() {
        blocking_forbidden(call, instead);
    }
}

/// Panics as `adaptif-gatotkaca-utils`' own blocking calls do inside a task wrapped by `gk_forbid_blocking`.
#[cold]
#[inline(never)]
pub(crate) fn blocking_forbidden(call: &'static str, instead: &'static str) -> ! {
    panic!(
        "{call} would block this thread inside a task wrapped by gk_forbid_blocking: every other task of the thread \
         would wait with it. Use {instead}; or, where blocking is meant, run the call inside gk_allow_blocking."
    );
}

/// Runs `f` with this thread's waiter. Creating a waiter allocates, so each thread keeps one; a thread whose
/// locals are already destroyed gets a fresh one.
pub(crate) fn with_waiter<R>(f: impl FnOnce(&mut GkTaskThreadWaiter) -> R) -> R {
    thread_local! {
        static WAITER: Cell<Option<GkTaskThreadWaiter>> = const { Cell::new(None) };
    }
    let mut waiter = WAITER
        .try_with(Cell::take)
        .ok()
        .flatten()
        .unwrap_or_default();
    let result = f(&mut waiter);
    // `Err`: the thread is exiting and has no locals left to keep the waiter in.
    let _ = WAITER.try_with(|cell| cell.set(Some(waiter)));
    result
}

/// The CPUs this process may use. Asked of the system once.
pub(crate) fn cpus() -> u32 {
    /// 0: not asked yet.
    static CPUS: AtomicU32 = AtomicU32::new(0);
    let known = CPUS.load(Ordering::Relaxed);
    if known != 0 {
        return known;
    }
    let asked =
        thread::available_parallelism().map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));
    CPUS.store(asked, Ordering::Relaxed);
    asked
}
