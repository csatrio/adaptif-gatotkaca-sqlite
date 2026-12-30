//! The queue of the writer.

// ============================================================================
// Import Definition
// ============================================================================

use crate::queue::GkQueueShared;
use crate::{GkArc, GkCount};
use adaptif_gatotkaca_utils::{GkReceiver, GkSender, GkTreiberChannel};
use std::cell::UnsafeCell;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

// ============================================================================
// Type Definition
// ============================================================================

/// Default queue capacity, today's `writer_queue_size`.
pub const DEFAULT_WRITER_QUEUE_CAPACITY: usize = 1024;

/// Most nodes one producing thread may own (the capacity is clamped to this).
pub const TREIBER_MAX_SLAB_NODES: usize = 65_536;

/// Writer queue configuration.
#[derive(Clone, Debug)]
pub struct GkWriterQueueConfig {
    /// The nodes of each producing thread's slab, which grows by as many for a burst (clamped to
    /// `1..=`[`TREIBER_MAX_SLAB_NODES`]). 0 is rejected with [`GkQueueError::INVALID_CONFIG`].
    pub capacity: usize,
}

/// The producing end of a writer queue, held as `GkArc<GkWriterTx<T>>`: `Clone + Send + Sync`, usable from any
/// thread. Dropping the last handle closes the queue.
pub struct GkWriterTx<T: 'static> {
    /// Sends the end marker (`None`) when the handle drops. Until then it is the sender of threads that have none of
    /// their own any more, one at a time: whoever set `late` (see `GkLateSender` in `writing/queue.rs`).
    pub(crate) closer: UnsafeCell<GkSender<Option<T>>>,
    pub(crate) channel: GkTreiberChannel<Option<T>>,
    pub(crate) shared: GkArc<GkQueueShared>,
    /// `send_end_marker`, picked where `T: Send` is known. Neither this struct nor its `GkIntrinsicRefCounted` may
    /// ask for `T: Send`: the compiler then overflows on a message type that holds a handle to its own queue.
    pub(crate) close: fn(&mut GkSender<Option<T>>),
    pub(crate) refs: GkCount,
    /// A thread is sending through `closer`.
    pub(crate) late: AtomicBool,
}

/// The single receiving end of a writer queue. `Send`, not `Sync`; dropping it closes the queue.
pub struct GkWriterRx<T: Send + 'static> {
    pub(crate) receiver: GkReceiver<Option<T>>,
    pub(crate) shared: GkArc<GkQueueShared>,
    /// The end marker arrived: every [`GkWriterTx`] is gone.
    pub(crate) ended: bool,
}

/// Why a queue call failed.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkQueueError(pub(crate) i32);

// ============================================================================
// Contract Definition
// ============================================================================

/// Configuring a writer queue and making it.
pub trait GkQueueConfiguration: Sized {
    /// Sets [`capacity`](GkWriterQueueConfig::capacity).
    fn with_capacity(self, capacity: usize) -> Self;

    /// Creates a writer queue: its producing end, which is shared, and its one receiving end. The
    /// receiver may be made on one thread and moved to another.
    ///
    /// The capacity is what each producing thread's share holds, not a bound: a send never waits for the receiver. The
    /// messages of one thread arrive in the order it sent them; between threads there is no order.
    fn writer_queue<T: Send + 'static>(
        &self,
    ) -> Result<(GkArc<GkWriterTx<T>>, GkWriterRx<T>), GkQueueError>;
}

/// The producing end of a writer queue.
pub trait GkQueueSender<T> {
    /// Sends `value` without waiting for the receiver: this thread's share of the queue grows instead (see
    /// [`writer_queue`](GkQueueConfiguration::writer_queue)). Gives the value back when the receiver is gone, or when the channel has no memory
    /// for a new thread's sender. Only when the memory has no room for growth does it wait for a node to come home.
    fn send(&self, value: T) -> Result<(), T>;

    /// Messages sent to this queue that its consumer has not yet [`taken`](GkWriterRx::taken). A message this thread
    /// sent is counted from the moment `send` began.
    fn queued(&self) -> usize;

    /// Frees the calling thread's sender (and its slab) for this queue. Messages it already sent are still delivered.
    /// Other threads keep theirs until they exit or sweep. Does nothing when the thread has none.
    fn release_thread_sender(&self);

    /// The unique id of the queue.
    fn queue_id(&self) -> u64;
}

/// The receiving end of a writer queue.
pub trait GkQueueReceiver<T> {
    /// Tells the queue that the consumer has started on one message it received: [`GkWriterTx::queued`] counts it no
    /// longer. A consumer that never calls this leaves the count high, which only ever says "busy".
    fn taken(&self);

    /// Waits for the next message. [`GkQueueError::DISCONNECTED`] once every [`GkWriterTx`] is dropped and the queue
    /// is empty.
    fn recv(&mut self) -> Result<T, GkQueueError>;

    /// Like [`recv`](Self::recv) but gives up with [`GkQueueError::TIMEOUT`] after `timeout`.
    fn recv_timeout(&mut self, timeout: Duration) -> Result<T, GkQueueError>;

    /// The next message if one is ready.
    fn try_recv(&mut self) -> Option<T>;

    /// The unique id of the queue.
    fn queue_id(&self) -> u64;
}
