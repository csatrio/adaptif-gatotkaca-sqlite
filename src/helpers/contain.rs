//! Keeps a panic where it happened. NO PANIC SHALL KILL THE LONE WRITER THREAD: whatever runs there and is not the
//! crate's own (closures, wakers, destructors of what the application captured) runs through [`contain`].

// ============================================================================
// Import Definition
// ============================================================================

use std::panic::{AssertUnwindSafe, catch_unwind};

// ============================================================================
// Containment Definition
// ============================================================================

/// Runs `f`. `None`: it panicked, which the panic hook has reported already, and the panic goes no further.
pub(crate) fn contain<R>(f: impl FnOnce() -> R) -> Option<R> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => Some(result),
        Err(mut payload) => {
            // The payload is the application's too, and may panic when dropped, with a payload of its own.
            while let Err(next) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
                payload = next;
            }
            None
        }
    }
}
