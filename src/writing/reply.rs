//! The reply oneshot: `adaptif-gatotkaca-utils`' oneshot, with this crate's error type and a blocking `wait`.
//!
//! Every message to the writer carries a [`GkReplySender`]; the caller waits on the matching [`GkReplyReceiver`],
//! by blocking or with `.await`. The replies of the writer protocol take their node from a per-thread
//! `GkTreiberPool`, so those calls allocate nothing for the reply.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::helpers::blocking::{blocking_forbidden, with_waiter};
use crate::helpers::contain::contain;
use crate::spin::wait_for_reply;
use adaptif_gatotkaca_utils::{
    GkOneshotPool, GkOneshotReceiver, GkOneshotSender, GkTreiberChannelError, GkTreiberPoolConfig,
    gk_blocking_forbidden, gk_oneshot,
};
use std::{
    cell::{Cell, RefCell, UnsafeCell},
    error::Error,
    fmt,
    future::Future,
    pin::Pin,
    ptr::NonNull,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Waker},
    time::Duration,
};

/// Pooled reply nodes of one thread and reply type. A thread with more replies than this outstanding takes the rest
/// from the heap.
const POOLED_REPLIES: usize = 64;

// ============================================================================
// Error Definition
// ============================================================================

impl GkReplyError {
    /// The sender was dropped without sending a value (for example the writer thread died).
    pub const DISCONNECTED: Self = Self(1);

    /// The deadline passed before a value arrived; a value arriving later is dropped.
    pub const TIMEOUT: Self = Self(2);

    /// The writer thread caught a panic in the call this was the answer of, and goes on.
    pub const PANICKED: Self = Self(3);
}

impl GkErrorCode for GkReplyError {
    fn code(self) -> u8 {
        self.0
    }

    fn message(self) -> &'static str {
        // BRANCH: map the code to its message
        match self.0 {
            1 => error::REPLY_DISCONNECTED,
            2 => error::REPLY_TIMEOUT,
            3 => error::REPLY_PANICKED,
            _ => error::REPLY_ERROR_UNKNOWN,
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
pub(crate) fn reply_channel<T: Send>() -> GkReplyPair<T> {
    wrap(gk_oneshot())
}

thread_local! {
    /// Whether this is the writer thread, in the loop that catches every panic and goes on.
    static SURVIVES_PANICS: Cell<bool> = const { Cell::new(false) };
}

/// The writer thread says whether it goes on after a panic: a reply that one drops unanswered then says
/// [`PANICKED`](GkReplyError::PANICKED), and not that the writer is gone.
pub(crate) fn survive_panics(yes: bool) {
    // `Err`: the thread is exiting.
    let _ = SURVIVES_PANICS.try_with(|survives| survives.set(yes));
}

/// What a oneshot carries: the value, or `None` for one lost to a panic.
fn wrap<T>(
    (tx, rx): (
        GkOneshotSender<Option<T>, Waker>,
        GkOneshotReceiver<Option<T>, Waker>,
    ),
) -> GkReplyPair<T> {
    (GkReplySender(Some(tx)), GkReplyReceiver(rx))
}

impl<T> Drop for GkReplySender<T> {
    /// An unanswered sender wakes its receiver's task too, to say so.
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            // BRANCH: unwound by a panic the writer survives
            if std::thread::panicking() && SURVIVES_PANICS.try_with(Cell::get).unwrap_or(false) {
                contain(move || drop(sender.send(None)));
            } else {
                contain(move || drop(sender));
            }
        }
    }
}

// SAFETY: no method takes `&self`, so a shared reference to the sender gives access to nothing.
unsafe impl<T: Send> Sync for GkReplySender<T> {}

impl<T> GkReplySend<T> for GkReplySender<T> {
    type Receiver = GkReplyReceiver<T>;

    fn channel() -> (Self, GkReplyReceiver<T>)
    where
        T: Send,
    {
        reply_channel()
    }

    fn send(mut self, value: T) {
        if let Some(sender) = self.0.take() {
            // Delivering wakes the receiver's task: the caller's executor, run on this thread, which may be the
            // writer's. The value is delivered before it runs. `Err` hands the value back because the caller gave up:
            // nobody wants it.
            contain(move || drop(sender.send(Some(value))));
        }
    }
}

// SAFETY: no method takes `&self`, so a shared reference to the receiver gives access to nothing.
unsafe impl<T: Send> Sync for GkReplyReceiver<T> {}

/// What came through the oneshot: the value, or word of the panic.
#[inline(always)]
fn answered<T>(reply: Option<T>) -> Result<T, GkReplyError> {
    reply.ok_or(GkReplyError::PANICKED)
}

impl<T> GkReplyReceive<T> for GkReplyReceiver<T> {
    fn try_take(&mut self) -> Result<Option<T>, GkReplyError> {
        self.0.try_recv()?.map(answered).transpose()
    }

    fn wait(mut self) -> Result<T, GkReplyError> {
        // BRANCH: a task that must not block: only a value already there may be taken (before the spin, which is a
        // wait too)
        if gk_blocking_forbidden() {
            match self.0.try_recv() {
                Ok(Some(reply)) => return answered(reply),
                Err(e) => return Err(e.into()),
                Ok(None) => {
                    blocking_forbidden(constants::CALL_REPLY_WAIT, constants::INSTEAD_AWAIT)
                }
            }
        }
        if let Some(reply) = wait_for_reply(|| self.0.try_recv().transpose()) {
            return answered(reply?);
        }
        self.wait_asleep()
    }

    fn wait_asleep(self) -> Result<T, GkReplyError> {
        answered(with_waiter(|waiter| self.0.recv(waiter))?)
    }

    fn wait_timeout(mut self, timeout: Duration) -> Result<T, GkReplyError> {
        answered(with_waiter(|waiter| self.0.recv_timeout(waiter, timeout))?)
    }
}

impl<T> Future for GkReplyReceiver<T> {
    type Output = Result<T, GkReplyError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().0)
            .poll(cx)
            .map(|reply| answered(reply?))
    }
}

// ============================================================================
// Stack Reply Definition
// ============================================================================

/// Where the writer puts a value for a caller that waits, on the caller's own stack: no channel and no allocation.
/// [`lend`](Self::lend) gives the writer its way in and the caller a guard, which does not let go of the slot while the
/// writer can still reach it.
pub(crate) struct GkStackSlot<T> {
    value: UnsafeCell<Option<T>>,
    /// Set by the reply as its last touch of the slot.
    left: AtomicBool,
}

/// The caller's end of a lent [`GkStackSlot`]: taking the value and dropping this both wait until the [`GkStackReply`]
/// is gone. A panic that unwinds the waiting frame therefore goes on once the writer is done with the closure, and
/// reaches the caller like any other. (Not the slot's own `Drop`: that takes the slot as `&mut`, which nothing else may
/// point into, and the writer still does.)
pub(crate) struct GkStackWait<'a, T>(&'a GkStackSlot<T>);

/// The writer's way to a [`GkStackSlot`].
pub(crate) struct GkStackReply<T>(NonNull<GkStackSlot<T>>);

// SAFETY: it only moves a `T` to the thread that owns the slot.
unsafe impl<T: Send> Send for GkStackReply<T> {}

impl<T> GkStackSlot<T> {
    pub(crate) const fn new() -> Self {
        Self {
            value: UnsafeCell::new(None),
            left: AtomicBool::new(false),
        }
    }

    /// Lends the slot to another thread, through the reply.
    ///
    /// # Safety
    ///
    /// It is called once, and the guard is not forgotten: its `Drop` is what keeps the slot in place for the reply.
    pub(crate) unsafe fn lend(&self) -> (GkStackReply<T>, GkStackWait<'_, T>) {
        (GkStackReply(NonNull::from(self)), GkStackWait(self))
    }
}

impl<T> GkStackWait<'_, T> {
    /// The value, once the reply is gone. `None`: it was dropped without one.
    pub(crate) fn take(self) -> Option<T> {
        self.wait_until_left();
        // SAFETY: the reply is gone, and neither the slot nor this is `Sync`: only this thread touches the value.
        unsafe { (*self.0.value.get()).take() }
    }

    /// The caller has its acknowledgement by now, except when a panic cut its wait short: nearly always one look. It
    /// must not panic or give up, so it sleeps between looks instead of parking.
    fn wait_until_left(&self) {
        let mut pause = Duration::from_micros(1);
        while !self.0.left.load(Ordering::Acquire) {
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_millis(1));
        }
    }
}

impl<T> Drop for GkStackWait<'_, T> {
    fn drop(&mut self) {
        self.wait_until_left();
    }
}

impl<T> GkStackReply<T> {
    /// Puts `value` in the caller's slot.
    pub(crate) fn put(self, value: T) {
        // SAFETY: the slot is alive, and its owner does not touch the value, until this reply is dropped (by the
        // contract of `lend` and the guard's `Drop`).
        unsafe { *self.0.as_ref().value.get() = Some(value) };
    }
}

impl<T> Drop for GkStackReply<T> {
    fn drop(&mut self) {
        // SAFETY: as in `put`. `Release`: the owner, which looks with `Acquire`, sees the value. After the store the
        // slot may be gone: nothing touches it again.
        unsafe { (*self.0.as_ptr()).left.store(true, Ordering::Release) };
    }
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
                    static POOL: RefCell<Option<GkOneshotPool<Option<$reply>, Waker>>> = RefCell::new(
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
    Result<GkSqliteWriteOutcome, GkSqliteError>,
    Result<Vec<GkSqliteRowRecord>, GkSqliteError>,
    Result<GkSqliteRows, GkSqliteError>,
    Result<u64, GkSqliteError>,
    Result<(), GkSqliteError>,
);
