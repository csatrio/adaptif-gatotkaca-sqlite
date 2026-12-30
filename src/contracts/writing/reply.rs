//! How an answer of the writer comes back.

// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_utils::{GkOneshotReceiver, GkOneshotSender};
use std::future::Future;
use std::task::Waker;
use std::time::Duration;

// ============================================================================
// Type Definition
// ============================================================================

/// Sending half of a reply channel. Dropping it without calling `send` disconnects the receiver.
pub struct GkReplySender<T>(pub(crate) Option<GkOneshotSender<T, Waker>>);

/// Receiving half of a reply channel. Consume it with `wait`/`wait_timeout`, `.await` it, or
/// poll it with `try_take`.
pub struct GkReplyReceiver<T>(pub(crate) GkOneshotReceiver<T, Waker>);

/// Why a reply could not be obtained. A `#[repr(transparent)]` newtype over `u8`.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkReplyError(pub u8);

/// Ends the process if dropped: held over a wait that must not unwind, because another thread may still write to the
/// waiting frame. [`done`](Self::done) disarms it.
pub(crate) struct GkNoUnwind;

// ============================================================================
// Contract Definition
// ============================================================================

/// The sending end of a reply.
pub trait GkReplySend<T>: Sized {
    /// The other end.
    type Receiver: GkReplyReceive<T>;

    /// Creates a single-use reply channel, on a node of its own from the heap.
    fn channel() -> (Self, Self::Receiver)
    where
        T: Send;

    /// Delivers `value` to the receiver. Never blocks. If the receiver is already gone the
    /// value is dropped immediately.
    fn send(self, value: T);
}

/// The receiving end of a reply, which is a future of it too.
pub trait GkReplyReceive<T>: Future<Output = Result<T, GkReplyError>> + Sized {
    /// Non-blocking take. `Ok(None)` while pending, `Ok(Some(v))` once, then
    /// `Err(DISCONNECTED)` (also after a sender disconnect or after the value was taken).
    fn try_take(&mut self) -> Result<Option<T>, GkReplyError>;

    /// Blocks until the value arrives or the sender is dropped. Spins and yields for a short window, then parks.
    ///
    /// The sender unparks the calling thread, so a stray unpark token may remain after
    /// return; code that parks the same thread later must tolerate spurious wakeups (as
    /// `std::thread::park` always requires).
    ///
    /// # Panics
    /// Inside a task wrapped by `adaptif_gatotkaca_utils::gk_forbid_blocking`, when the value is not there yet: the
    /// wait would hold up every other task of the thread. `.await` the receiver there instead. (The oneshot's own
    /// blocking receive, under [`wait_asleep`](Self::wait_asleep) and [`wait_timeout`](Self::wait_timeout), does the
    /// same.)
    fn wait(self) -> Result<T, GkReplyError>;

    /// Like `wait`, without the window awake: the thread sleeps unless the value is already there, or arrives within
    /// the oneshot's own few spins (well under a microsecond).
    fn wait_asleep(self) -> Result<T, GkReplyError>;

    /// Like `wait` but gives up at the deadline with `TIMEOUT`. The receiver is consumed, so a
    /// value that arrives later is dropped by the sender.
    fn wait_timeout(self, timeout: Duration) -> Result<T, GkReplyError>;
}
