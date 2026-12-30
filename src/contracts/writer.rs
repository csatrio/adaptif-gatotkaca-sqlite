//! The contracts of the writer: its modes and handle, its queue, and its replies.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkArc, GkSqliteCommitCounter, GkSqliteErrorEnum, GkSqliteMsg, Intrusive,
    queue::{GkQueueError, GkWriterRx, GkWriterTx},
    reply::GkReplyError,
};
use rusqlite::{Connection, InterruptHandle};
use std::{future::Future, sync::atomic::Ordering, time::Duration};

// ============================================================================
// Contract Definition
// ============================================================================

/// The body of a write transaction: a closure sent to the writer thread.
pub trait GkWriterBody: Sized {
    /// Stores `f`.
    fn new<F>(f: F) -> Self
    where
        F: FnOnce(&mut Connection) -> Result<(), GkSqliteErrorEnum> + Send + 'static;

    /// Runs it on `conn`.
    fn call(self, conn: &mut Connection) -> Result<(), GkSqliteErrorEnum>;
}

/// The writer's modes: a database, and the handle of its writer.
pub trait GkWriterControl {
    /// Whether each drained batch is committed at once.
    fn is_autocommit_mode(&self) -> bool;

    /// Turns autocommit mode on or off. It takes effect at once.
    fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum>;

    /// Turns batching on or off at run time: see [`GkSqliteConfig::autobatch`](crate::GkSqliteConfig::autobatch).
    fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum>;

    /// Whether writes of different callers may share a transaction.
    fn is_autobatch(&self) -> bool;

    /// A passive WAL checkpoint. It waits, up to `busy_timeout`, for a transaction another thread holds to end.
    fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum>;
}

/// The handle of the writer thread.
pub trait GkWriterHandle: GkWriterControl {
    /// The producing end of the writer's queue.
    fn sender(&self) -> &GkArc<GkWriterTx<GkSqliteMsg>>;

    /// Interrupts what the writer connection is running, from any thread.
    fn interrupt_handle(&self) -> &InterruptHandle;

    /// The counter of settled sequence numbers.
    fn committed(&self) -> &GkSqliteCommitCounter;

    /// Stops the writer after it has run what is queued (an open session is rolled back instead) and joins it.
    /// `WriterDead` when the writer had panicked.
    fn shutdown(&mut self) -> Result<(), GkSqliteErrorEnum>;
}

/// Configuring a writer queue and making it.
pub trait GkQueueConfiguration: Sized {
    /// Sets [`capacity`](crate::queue::GkWriterQueueConfig::capacity).
    fn with_capacity(self, capacity: usize) -> Self;

    /// Creates a writer queue: its producing end, which is shared, and its one receiving end. See the
    /// [module documentation](crate::queue) for the meaning of the capacity and for where to create the receiver.
    fn writer_queue<T: Send + 'static>(
        &self,
    ) -> Result<(GkArc<GkWriterTx<T>>, GkWriterRx<T>), GkQueueError>;
}

/// The producing end of a writer queue.
pub trait GkQueueSender<T> {
    /// Sends `value` without waiting for the receiver: this thread's share of the queue grows instead (see "Capacity"
    /// in the module documentation). Gives the value back when the receiver is gone, or when the channel has no memory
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

/// The highest settled sequence number.
pub trait GkCommitCounter: Intrusive + Sized {
    /// A counter that starts at `initial`.
    fn new(initial: u64) -> GkArc<Self>;

    /// The highest settled sequence number.
    fn load(&self, ordering: Ordering) -> u64;

    /// Sets it.
    fn store(&self, val: u64, ordering: Ordering);
}

/// Who a message to the writer comes from.
pub trait GkCaller {
    /// The calling thread's id: never 0, and never given to another thread.
    fn current() -> Self;
}
