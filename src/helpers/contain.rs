//! Keeps a panic where it happened. NO PANIC SHALL KILL THE LONE WRITER THREAD: whatever runs there and is not the
//! crate's own (closures, wakers, destructors of what the application captured) runs through [`contain`].

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use std::any::Any;
use std::borrow::Cow;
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

/// [`contain`], for a caller that passes the panic on: `Err` is its message.
pub(crate) fn contain_message<R>(f: impl FnOnce() -> R) -> Result<R, Cow<'static, str>> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => Ok(result),
        Err(payload) => Err(panic_message(payload)),
    }
}

/// The message of a panic, whose payload goes no further. It is taken out of the payload, not copied: this allocates
/// nothing.
pub(crate) fn panic_message(payload: Box<dyn Any + Send>) -> Cow<'static, str> {
    // BRANCH: `panic!("text")`
    if let Some(text) = payload.downcast_ref::<&'static str>() {
        return Cow::Borrowed(text);
    }
    match payload.downcast::<String>() {
        // BRANCH: `panic!("text {value}")`
        Ok(text) => Cow::Owned(*text),
        Err(payload) => {
            contain(move || drop(payload));
            Cow::Borrowed(constants::PANIC_WITHOUT_MESSAGE)
        }
    }
}
