//! The reply oneshot: `adaptif-gatotkaca-utils`' oneshot, with this crate's error type and a blocking `wait`.
//!
//! Every message to the writer carries a [`GkReplySender`]; the caller waits on the matching [`GkReplyReceiver`],
//! by blocking or with `.await`. The replies of the writer protocol take their node from a per-thread
//! `GkTreiberPool`, so those calls allocate nothing for the reply.

// ============================================================================
// Import Definition
// ============================================================================

use crate::spin::wait_for_reply;
use crate::{GkSqliteErrorEnum, GkSqliteRowRecord, GkSqliteWriteOutcome};
use adaptif_gatotkaca_utils::{
    GkOneshotPool, GkOneshotReceiver, GkOneshotSender, GkTaskThreadWaiter, GkTreiberChannelError,
    GkTreiberPoolConfig, gk_oneshot,
};
use std::{
    cell::{Cell, RefCell},
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

/// Pooled reply nodes of one thread and reply type. A thread with more replies than this outstanding takes the rest
/// from the heap.
const POOLED_REPLIES: usize = 64;

// ============================================================================
// Error Definition
// ============================================================================

/// Why a reply could not be obtained. A `#[repr(transparent)]` newtype over `u8`.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkReplyError(pub u8);

impl GkReplyError {
    /// The sender was dropped without sending a value (for example the writer thread died).
    pub const DISCONNECTED: Self = Self(1);
    /// The deadline passed before a value arrived; a value arriving later is dropped.
    pub const TIMEOUT: Self = Self(2);

    /// Human readable description of this error code.
    pub const fn message(self) -> &'static str {
        // BRANCH: map the code to its message
        match self.0 {
            1 => "reply sender disconnected without sending a value",
            2 => "timed out waiting for the reply",
            _ => "unknown reply error",
        }
    }
}

impl fmt::Display for GkReplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl Error for GkReplyError {}

impl From<GkTreiberChannelError> for GkReplyError {
    fn from(err: GkTreiberChannelError) -> Self {
        // BRANCH: a oneshot only times out or disconnects
        match err {
            GkTreiberChannelError::TIMEOUT => Self::TIMEOUT,
            _ => Self::DISCONNECTED,
        }
    }
}

// ============================================================================
// Channel Definition
// ============================================================================

/// The two ends of one reply.
type GkReplyPair<T> = (GkReplySender<T>, GkReplyReceiver<T>);

/// Creates a single-use reply channel on a node of its own from the heap.
pub fn reply_channel<T: Send>() -> GkReplyPair<T> {
    wrap(gk_oneshot())
}

fn wrap<T>((tx, rx): (GkOneshotSender<T, Waker>, GkOneshotReceiver<T, Waker>)) -> GkReplyPair<T> {
    (GkReplySender(tx), GkReplyReceiver(rx))
}

/// Sending half of a reply channel. Dropping it without calling `send` disconnects the receiver.
pub struct GkReplySender<T>(GkOneshotSender<T, Waker>);

// SAFETY: no method takes `&self`, so a shared reference to the sender gives access to nothing.
unsafe impl<T: Send> Sync for GkReplySender<T> {}

impl<T> GkReplySender<T> {
    /// Delivers `value` to the receiver. Never blocks. If the receiver is already gone the
    /// value is dropped immediately.
    pub fn send(self, value: T) {
        // `Err` hands the value back because the caller gave up: nobody wants it.
        drop(self.0.send(value));
    }
}

/// Receiving half of a reply channel. Consume it with `wait`/`wait_timeout`, `.await` it, or
/// poll it with `try_take`.
pub struct GkReplyReceiver<T>(GkOneshotReceiver<T, Waker>);

// SAFETY: no method takes `&self`, so a shared reference to the receiver gives access to nothing.
unsafe impl<T: Send> Sync for GkReplyReceiver<T> {}

impl<T> GkReplyReceiver<T> {
    /// Non-blocking take. `Ok(None)` while pending, `Ok(Some(v))` once, then
    /// `Err(DISCONNECTED)` (also after a sender disconnect or after the value was taken).
    pub fn try_take(&mut self) -> Result<Option<T>, GkReplyError> {
        Ok(self.0.try_recv()?)
    }

    /// Blocks until the value arrives or the sender is dropped. Spins and yields for a short window, then parks.
    ///
    /// The sender unparks the calling thread, so a stray unpark token may remain after
    /// return; code that parks the same thread later must tolerate spurious wakeups (as
    /// `std::thread::park` always requires).
    pub fn wait(mut self) -> Result<T, GkReplyError> {
        if let Some(reply) = wait_for_reply(|| self.0.try_recv().transpose()) {
            return Ok(reply?);
        }
        Ok(with_waiter(|waiter| self.0.recv(waiter))?)
    }

    /// Like `wait` but gives up at the deadline with `TIMEOUT`. The receiver is consumed, so a
    /// value that arrives later is dropped by the sender.
    pub fn wait_timeout(mut self, timeout: Duration) -> Result<T, GkReplyError> {
        Ok(with_waiter(|waiter| self.0.recv_timeout(waiter, timeout))?)
    }
}

impl<T> Future for GkReplyReceiver<T> {
    type Output = Result<T, GkReplyError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().0)
            .poll(cx)
            .map_err(GkReplyError::from)
    }
}

/// Runs `f` with this thread's waiter. Creating a waiter allocates, so each thread keeps one; a thread whose
/// locals are already destroyed gets a fresh one.
fn with_waiter<R>(f: impl FnOnce(&mut GkTaskThreadWaiter) -> R) -> R {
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

// ============================================================================
// Pooled Replies Definition
// ============================================================================

/// A reply type of the writer protocol, with a per-thread node pool.
pub(crate) trait GkPooledReply: Send + Sized + 'static {
    /// A reply channel on a pooled node.
    fn channel() -> GkReplyPair<Self>;
}

/// A `thread_local!` cannot be generic, so each reply type gets its own pool here.
macro_rules! pooled_replies {
    ($($reply:ty),+ $(,)?) => {$(
        impl GkPooledReply for $reply {
            fn channel() -> GkReplyPair<Self> {
                thread_local! {
                    static POOL: RefCell<Option<GkOneshotPool<$reply, Waker>>> = RefCell::new(
                        GkOneshotPool::with_config(
                            GkTreiberPoolConfig::DEFAULT
                                .with_slab_nodes(POOLED_REPLIES)
                                .with_bounded(true),
                        )
                        .ok(),
                    );
                }
                let pooled = POOL
                    .try_with(|pool| pool.borrow_mut().as_mut()?.oneshot(()).ok())
                    .ok()
                    .flatten();
                // BRANCH: no pooled node (all out, no memory, or thread locals destroyed): use the heap
                wrap(pooled.unwrap_or_else(gk_oneshot))
            }
        }
    )+};
}

pooled_replies!(
    Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>,
    Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum>,
    Result<u64, GkSqliteErrorEnum>,
    Result<(), GkSqliteErrorEnum>,
);
