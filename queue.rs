//! Writer queue: the gatotkaca Treiber MPSC channel.
//!
//! [`writer_queue`] returns a cloneable, `Send + Sync` producing end (`GkArc<`[`GkWriterTx`]`>`) and a single
//! receiving end ([`GkWriterRx`]). The message type is generic, and the send path is a direct call into the channel.
//!
//! # Senders
//!
//! The gatotkaca channel wants one `GkSender` per producing thread (a slab of `capacity` nodes each; with the
//! crate's 96-byte `GkSqliteMsg` that is about 104 KiB at the default capacity of 1024). [`GkWriterTx`] hides that
//! behind a thread-local map keyed by the queue id:
//!
//! - the first `send` from a thread allocates that thread's sender (the only allocation on the send path, once per
//!   thread and queue); every later `send` is a hash lookup in the thread-local map and the channel's own push;
//! - when a queue's receiver goes, a global count of closed queues goes up; a thread that sees it changed, at its next
//!   send to any queue (or, through the database, its next read), drops the senders it holds for closed queues, so
//!   the slabs of dead databases are freed on every thread that still does anything;
//! - [`GkWriterTx::release_thread_sender`] frees the calling thread's sender for one queue at once (the database calls
//!   it after the writer has stopped); call it only when nothing is in flight from this thread, because a new sender is
//!   a new thread channel and the receiver may take its first message before older ones still queued in the old one;
//! - a sender dropped with its thread still delivers what it already sent;
//! - a thread that sends after its senders are gone (from a thread-local destructor that runs after this module's)
//!   sends through one sender the queue keeps for that, so that what it sends then arrives in the order sent. To the
//!   queue it is another producer by then: such a send is not ordered after what the thread sent before.
//!
//! Ordering: FIFO per producing thread; across threads there is no global arrival order. Writes that must be ordered
//! across threads need the earlier reply first.
//!
//! # Capacity
//!
//! The capacity is what each producing thread's slab holds, not a bound: a send never waits for the receiver, so
//! that the async API never blocks a thread. A thread with `capacity` messages the receiver has not taken yet grows by
//! a chunk of `capacity` more nodes, and sends on. Growing keeps the thread's messages in one sender, so they stay in
//! the order it sent them; holding a message back in a future instead would let the thread's next send overtake it.
//!
//! A burst's chunks are given back once it is over: a thread whose sender grew calls [`GkSender::shrink`] at its next
//! send or read, when nothing is queued, or else after as many sends and reads as its sender holds nodes (so that a
//! long burst does not walk its nodes on every send). The slab stays until the thread or the queue goes. Capacity is
//! clamped to `1..=65_536` nodes per thread.
//!
//! # Where to create the receiver
//!
//! Anywhere. The default `GkThreadWaker` records the creating thread but refreshes it in `prepare()` before every
//! park, and a producer only unparks a waker that was published after `prepare()`, so the receiver may be created on
//! one thread and moved to the writer thread. Creating it on the writer thread is still the cleanest.
//!
//! # Disconnect
//!
//! The raw channel reports `DISCONNECTED` when every `GkSender` is gone, but the thread-local senders here outlive any
//! [`GkWriterTx`]. The handles therefore close the queue themselves: when the last one (and every clone) is dropped,
//! it sends an end marker through a sender of its own, which wakes a sleeping receiver at once. [`GkWriterRx::recv`]
//! then drains what is left and returns [`GkQueueError::DISCONNECTED`]. That sender also keeps the raw channel from
//! reporting a disconnect before the first producer sent.

// ============================================================================
// Import Definition
// ============================================================================

use crate::SqliteFastU64Map;
use crate::error;
use crate::helpers::constants;
use crate::helpers::text::{GkDecimal, write_all};
use crate::refcount::intrusive_refcount;
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use adaptif_gatotkaca_utils::{
    GkReceiver, GkSender, GkTreiberChannel, GkTreiberChannelConfig, GkTreiberChannelError,
};
use std::{
    any::TypeId,
    cell::{Cell, RefCell, UnsafeCell},
    fmt,
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

// ============================================================================
// Constants
// ============================================================================

/// Default queue capacity, today's `writer_queue_size`.
pub const DEFAULT_WRITER_QUEUE_CAPACITY: usize = 1024;

/// Most nodes one producing thread may own (the capacity is clamped to this).
pub const TREIBER_MAX_SLAB_NODES: usize = 65_536;

static QUEUE_ID: AtomicU64 = AtomicU64::new(1);

// ============================================================================
// Error Definition
// ============================================================================

/// Why a queue call failed.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkQueueError(u8);

impl GkQueueError {
    /// The receiver is gone.
    pub const CLOSED: Self = Self(1);
    /// Every [`GkWriterTx`] is gone and nothing is left to receive.
    pub const DISCONNECTED: Self = Self(2);
    /// `recv_timeout` found nothing in time.
    pub const TIMEOUT: Self = Self(3);
    /// The channel's memory had no room.
    pub const OUT_OF_MEMORY: Self = Self(4);
    /// The configuration cannot be used (capacity 0, or rejected by the channel).
    pub const INVALID_CONFIG: Self = Self(5);

    /// The numeric code of the error.
    #[inline(always)]
    pub const fn code(self) -> u8 {
        self.0
    }

    /// A short description of the error.
    pub const fn message(self) -> &'static str {
        // BRANCH: one arm per named constant
        match self.0 {
            1 => error::QUEUE_CLOSED,
            2 => error::QUEUE_DISCONNECTED,
            3 => error::QUEUE_TIMEOUT,
            4 => error::QUEUE_OUT_OF_MEMORY,
            5 => error::QUEUE_CONFIG_INVALID,
            _ => error::QUEUE_ERROR_UNKNOWN,
        }
    }
}

impl fmt::Debug for GkQueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_all(
            f,
            &[
                constants::QUEUE_ERROR_DEBUG_START,
                GkDecimal::from(u32::from(self.0)).as_str(),
                constants::COLON_SPACE,
                self.message(),
                constants::CLOSE_PAREN,
            ],
        )
    }
}

impl fmt::Display for GkQueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for GkQueueError {}

impl From<GkTreiberChannelError> for GkQueueError {
    fn from(err: GkTreiberChannelError) -> Self {
        // BRANCH: map each channel error to the queue error with the same meaning
        match err {
            GkTreiberChannelError::CLOSED => Self::CLOSED,
            GkTreiberChannelError::DISCONNECTED => Self::DISCONNECTED,
            GkTreiberChannelError::TIMEOUT => Self::TIMEOUT,
            GkTreiberChannelError::OUT_OF_MEMORY => Self::OUT_OF_MEMORY,
            // BRANCH: INVALID_CONFIG and the misuse errors (receiver or sender taken, too many lanes) cannot be
            // acted on by the caller of a queue
            _ => Self::INVALID_CONFIG,
        }
    }
}

// ============================================================================
// Configuration Definition
// ============================================================================

/// Writer queue configuration.
#[derive(Clone, Debug)]
pub struct GkWriterQueueConfig {
    /// The nodes of each producing thread's slab, which grows by as many for a burst (clamped to
    /// `1..=`[`TREIBER_MAX_SLAB_NODES`]). 0 is rejected with [`GkQueueError::INVALID_CONFIG`].
    pub capacity: usize,
}

impl Default for GkWriterQueueConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_WRITER_QUEUE_CAPACITY,
        }
    }
}

impl GkWriterQueueConfig {
    /// Sets [`capacity`](Self::capacity).
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }
}

// ============================================================================
// Shared State Definition
// ============================================================================

/// State shared by the ends of one queue and its thread-local senders. Never touched per message.
struct GkQueueShared {
    id: u64,
    /// Messages sent and not yet [`taken`](GkWriterRx::taken) by the consumer.
    queued: AtomicUsize,
    /// Nodes of each thread's slab: a sender that holds more grew for a burst.
    slab: usize,
    refs: GkCount,
    /// Set when the receiver drops; the thread-local sweep frees senders of closed queues.
    closed: AtomicBool,
}

intrusive_refcount!(GkQueueShared);

// ============================================================================
// Producing End State Definition
// ============================================================================

/// The producing end of a writer queue, held as `GkArc<GkWriterTx<T>>`: `Clone + Send + Sync`, usable from any
/// thread. Dropping the last handle closes the queue.
pub struct GkWriterTx<T: 'static> {
    /// Sends the end marker (`None`) when the handle drops. Until then it is the sender of threads that have none of
    /// their own any more, one at a time: whoever set `late` (see [`GkLateSender`]).
    closer: UnsafeCell<GkSender<Option<T>>>,
    channel: GkTreiberChannel<Option<T>>,
    shared: GkArc<GkQueueShared>,
    /// [`send_end_marker`], picked where `T: Send` is known. Neither this struct nor its `GkIntrinsicRefCounted` may ask
    /// for `T: Send`: the compiler then overflows on a message type that holds a handle to its own queue.
    close: fn(&mut GkSender<Option<T>>),
    refs: GkCount,
    /// A thread is sending through `closer`.
    late: AtomicBool,
}

intrusive_refcount!(impl[T: 'static] GkWriterTx<T>);

// SAFETY: `closer` is the one field that is not `Sync`. It is reached through `&mut self` in `drop`, or by the one
// thread that won `late` (an `Acquire` exchange) until it gives it back (a `Release` store), so every use happens after
// the last one.
unsafe impl<T: Send + 'static> Sync for GkWriterTx<T> {}

impl<T: 'static> Drop for GkWriterTx<T> {
    fn drop(&mut self) {
        (self.close)(self.closer.get_mut());
    }
}

/// A thread's turn at the queue's own sender, for a send it has no sender of its own for. Dropping it ends the turn,
/// also when the send panics.
struct GkLateSender<'a, T: 'static> {
    tx: &'a GkWriterTx<T>,
}

impl<'a, T: Send + 'static> GkLateSender<'a, T> {
    /// Takes the turn. `None`: another thread has it, and is not waited for.
    fn claim(tx: &'a GkWriterTx<T>) -> Option<Self> {
        tx.late
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| Self { tx })
    }

    /// Sends the value in `slot` (back in it when the receiver is gone), after giving back the chunks an earlier burst
    /// of such sends grew the sender into.
    fn send(&mut self, slot: &mut Option<T>) {
        // SAFETY: this thread won `late` and holds it until `self` drops: nothing else touches `closer`.
        let sender = unsafe { &mut *self.tx.closer.get() };
        if sender.allocated() > self.tx.shared.slab {
            sender.shrink();
        }
        send_slot(sender, slot);
    }
}

impl<T: 'static> Drop for GkLateSender<'_, T> {
    fn drop(&mut self) {
        self.tx.late.store(false, Ordering::Release);
    }
}

fn send_end_marker<T: Send>(closer: &mut GkSender<Option<T>>) {
    // Everything the handles sent happens before this send, so the receiver that gets the marker sees it all.
    // `Err`: the receiver is gone, so there is nobody to tell.
    let _ = closer.send(None);
}

// ============================================================================
// Thread-Local Senders
// ============================================================================

/// One thread's sender for one queue. The map holds queues of different message types, so the sender is kept as a
/// pointer, with the message type's id and the functions compiled for it.
struct GkTlsSender {
    message: TypeId,
    shared: GkArc<GkQueueShared>,
    /// The leaked `Box<GkSender<Option<T>>>`, freed by `drop_sender` (`Box::from_raw`) when this drops.
    sender: NonNull<()>,
    drop_sender: unsafe fn(NonNull<()>),
    /// The nodes the sender holds (`GkSender::allocated`).
    nodes: unsafe fn(NonNull<()>) -> usize,
    /// Frees the chunks of the sender whose nodes are all at home, and returns the nodes it still holds.
    shrink: unsafe fn(NonNull<()>) -> usize,
    /// Uses of the grown sender left before the next try to shrink it while messages are queued.
    shrink_in: usize,
}

impl GkTlsSender {
    fn new<T: Send + 'static>(shared: GkArc<GkQueueShared>, sender: GkSender<Option<T>>) -> Self {
        /// # Safety
        /// `sender` is a leaked `Box<GkSender<Option<T>>>`, and is not used again.
        unsafe fn drop_boxed<T: Send + 'static>(sender: NonNull<()>) {
            // SAFETY: the caller's contract.
            drop(unsafe { Box::from_raw(sender.cast::<GkSender<Option<T>>>().as_ptr()) });
        }
        /// # Safety
        /// `sender` is a live, leaked `Box<GkSender<Option<T>>>`, not borrowed elsewhere.
        unsafe fn nodes_of<T: Send + 'static>(sender: NonNull<()>) -> usize {
            // SAFETY: the caller's contract.
            unsafe { sender.cast::<GkSender<Option<T>>>().as_ref() }.allocated()
        }
        /// # Safety
        /// As `nodes_of`.
        unsafe fn shrink_boxed<T: Send + 'static>(sender: NonNull<()>) -> usize {
            // SAFETY: the caller's contract.
            let sender = unsafe { sender.cast::<GkSender<Option<T>>>().as_mut() };
            sender.shrink();
            sender.allocated()
        }
        Self {
            shared,
            message: TypeId::of::<T>(),
            sender: NonNull::from(Box::leak(Box::new(sender))).cast(),
            drop_sender: drop_boxed::<T>,
            nodes: nodes_of::<T>,
            shrink: shrink_boxed::<T>,
            shrink_in: 0,
        }
    }

    /// Gives back the chunks a burst grew the sender into, once the burst is over: at once when nothing is queued,
    /// else after as many uses as the sender holds nodes, so that the walk of its nodes costs one step per use.
    /// `sending` is 1 when called for a send, which counts as queued already. Returns whether the sender still holds
    /// more than its slab.
    fn trim(&mut self, sending: usize) -> bool {
        // BRANCH: not grown, the usual case
        if !self.grown() {
            return false;
        }
        // BRANCH: messages are queued and the last try is recent: the burst may go on
        if self.shrink_in > 0 && self.shared.queued.load(Ordering::Acquire) > sending {
            self.shrink_in -= 1;
            return true;
        }
        // SAFETY: `sender` is the live box `new` made, and nothing else borrows it while `self` is borrowed.
        let nodes = unsafe { (self.shrink)(self.sender) };
        let grown = nodes > self.shared.slab;
        self.shrink_in = if grown { nodes } else { 0 };
        grown
    }

    /// Whether the sender holds more nodes than its slab: it grew for a burst.
    #[inline]
    fn grown(&self) -> bool {
        // SAFETY: `sender` is the live box `new` made, and nothing else borrows it while `self` is borrowed.
        unsafe { (self.nodes)(self.sender) > self.shared.slab }
    }

    /// The sender, if it is one for messages of type `T`.
    #[inline]
    fn sender<T: Send + 'static>(&mut self) -> Option<&mut GkSender<Option<T>>> {
        // BRANCH: only the type `new` stored may be given back
        if self.message != TypeId::of::<T>() {
            return None;
        }
        // SAFETY: `sender` is the live box of exactly this type, borrowed as long as `self` is.
        Some(unsafe { self.sender.cast::<GkSender<Option<T>>>().as_mut() })
    }
}

impl Drop for GkTlsSender {
    fn drop(&mut self) {
        // SAFETY: `sender` and `drop_sender` were made together in `new`, and nothing has freed the box.
        unsafe { (self.drop_sender)(self.sender) }
    }
}

thread_local! {
    static SENDERS: RefCell<SqliteFastU64Map<GkTlsSender>> = RefCell::new(SqliteFastU64Map::new());
    /// The count of closed queues when this thread last swept its senders.
    static SWEPT: Cell<u64> = const { Cell::new(0) };
    /// A sender of this thread grew past its slab and has not shrunk back yet.
    static GROWN: Cell<bool> = const { Cell::new(false) };
}

/// Notes whether a sender of this thread is still grown, so that its reads try to shrink it too.
#[inline(always)]
fn note_grown(grown: bool) {
    // BRANCH: nothing to note (the usual case: no sender grew)
    if grown {
        // `Err`: the thread is exiting, and its senders are freed with it.
        let _ = GROWN.try_with(|cell| cell.set(true));
    }
}

/// Queues whose receiver has gone, ever: a thread that sees it change frees its senders of closed queues.
static CLOSED_QUEUES: AtomicU64 = AtomicU64::new(0);

/// Moves this thread's senders of closed queues into `dead`, if a queue closed since it last looked: their slabs are
/// freed when `dead` drops, after the map's borrow (dropping a sender may drop messages, whose `Drop` may send).
#[inline]
fn sweep_closed(map: &mut SqliteFastU64Map<GkTlsSender>, dead: &mut Vec<GkTlsSender>) {
    let closed = CLOSED_QUEUES.load(Ordering::Acquire);
    // BRANCH: no queue closed since the last look (the usual case: one load, one compare)
    if SWEPT.try_with(Cell::get).is_ok_and(|swept| swept == closed) {
        return;
    }
    let _ = SWEPT.try_with(|swept| swept.set(closed));
    dead.extend(
        map.extract_if(|_, entry| entry.shared.closed.load(Ordering::Acquire))
            .map(|(_, entry)| entry),
    );
}

/// Frees this thread's senders of queues that closed since it last looked, and the chunks its senders grew into for a
/// burst that is over. The database calls it on every read, so that a thread that reads but no longer writes gives
/// that memory back too.
#[inline]
pub fn sweep_thread_senders() {
    let mut dead: Vec<GkTlsSender> = Vec::new();
    let _ = SENDERS.try_with(|cell| {
        if let Ok(mut map) = cell.try_borrow_mut() {
            sweep_closed(&mut map, &mut dead);
            // BRANCH: a sender grew (rare): try to shrink every grown one. `Err` (read as `false`): the thread is
            // exiting, and its senders are freed with it.
            if GROWN.try_with(Cell::get).unwrap_or(false) {
                let mut grown = false;
                for entry in map.values_mut() {
                    grown |= entry.trim(0);
                }
                let _ = GROWN.try_with(|cell| cell.set(grown));
            }
        }
    });
    drop(dead);
}

/// Sends the value in `slot`. When the receiver is gone, the value is back in `slot`.
#[inline(always)]
fn send_slot<T: Send + 'static>(sender: &mut GkSender<Option<T>>, slot: &mut Option<T>) {
    // BRANCH: the receiver is gone, take the value back
    if let Some(value) = slot.take()
        && let Err(back) = sender.send(Some(value))
    {
        *slot = back;
    }
}

/// First send of this thread to this queue: create the sender, send. `false` when no sender could be created.
#[cold]
#[inline(never)]
fn create_and_send<T: Send + 'static>(
    map: &mut SqliteFastU64Map<GkTlsSender>,
    tx: &GkWriterTx<T>,
    slot: &mut Option<T>,
) -> bool {
    // BRANCH: the receiver is gone or the channel has no memory
    let Ok(mut sender) = tx.channel.sender() else {
        return false;
    };
    send_slot(&mut sender, slot);
    // BRANCH: the queue closed before it could be kept (its sweep may have run already, with nothing of this queue to
    // free): kept, it would stay until another queue closes. The sweep that sees the count also sees the flag, so a
    // close not seen here is swept at the next send.
    if slot.is_none() && !tx.shared.closed.load(Ordering::Acquire) {
        map.insert(tx.shared.id, GkTlsSender::new(tx.shared.clone(), sender));
    }
    true
}

#[inline]
fn send_treiber<T: Send + 'static>(tx: &GkWriterTx<T>, value: T) -> Result<(), T> {
    let mut slot = Some(value);
    let mut dead: Vec<GkTlsSender> = Vec::new();
    // The thread has a map of senders to look in: it is not exiting, nor inside a send already.
    let mut has_map = false;
    let handled = SENDERS.try_with(|cell| {
        // BRANCH: the map is borrowed already (a send re-entered from inside a send on this thread)
        let Ok(mut map) = cell.try_borrow_mut() else {
            return false;
        };
        has_map = true;
        // Senders of closed queues go first: those of dropped databases, on every thread that sends.
        sweep_closed(&mut map, &mut dead);
        let Some(entry) = map.get_mut(&tx.shared.id) else {
            return create_and_send(&mut map, tx, &mut slot);
        };
        // Before the send, which would hold a node. `GkWriterTx::send` counted it as queued already.
        entry.trim(1);
        // BRANCH: this thread already has a sender for the queue (the hot path; ids are unique, so the type matches)
        let Some(sender) = entry.sender::<T>() else {
            return false;
        };
        send_slot(sender, &mut slot);
        // After the send, which may be the one that grew the sender: the thread's reads then shrink it.
        note_grown(entry.grown());
        true
    });
    // The borrow is over: dead senders may run message destructors now.
    drop(dead);
    if !matches!(handled, Ok(true)) {
        // BRANCH: the thread's senders are gone (it is exiting, and this is a destructor that runs after theirs): the
        // queue's own sender, which keeps such sends in the order they are made
        if !has_map && let Some(mut late) = GkLateSender::claim(tx) {
            late.send(&mut slot);
        }
        // BRANCH: no sender to be had: a short-lived one. Dropping it delivers what it sent.
        else if let Ok(mut sender) = tx.channel.sender() {
            send_slot(&mut sender, &mut slot);
        }
    }
    // A value still here was refused.
    slot.map_or(Ok(()), Err)
}

/// Takes a message that was not sent out of the count of queued ones when dropped.
struct GkUncount<'a>(&'a AtomicUsize);

impl Drop for GkUncount<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Whether this thread holds a sender of the queue `id`.
#[cfg(test)]
pub(crate) fn holds_sender(id: u64) -> bool {
    SENDERS.with(|cell| cell.borrow().contains_key(&id))
}

/// The nodes this thread's sender of the queue `id` holds.
#[cfg(test)]
fn sender_nodes(id: u64) -> Option<usize> {
    SENDERS.with(|cell| {
        let map = cell.borrow();
        let entry = map.get(&id)?;
        // SAFETY: the entry's live sender, not borrowed elsewhere.
        Some(unsafe { (entry.nodes)(entry.sender) })
    })
}

// ============================================================================
// Producing End Definition
// ============================================================================

impl<T: Send + 'static> GkWriterTx<T> {
    /// Sends `value` without waiting for the receiver: this thread's share of the queue grows instead (see "Capacity" in
    /// the module documentation). Gives the value back when the receiver is gone, or when the channel has no memory for
    /// a new thread's sender. Only when the memory has no room for growth does it wait for a node to come home.
    #[inline]
    pub fn send(&self, value: T) -> Result<(), T> {
        // Counted before it is pushed, so that the count never misses a message the consumer can already see.
        self.shared.queued.fetch_add(1, Ordering::AcqRel);
        // Uncounted unless it went: refused, or a panic (the memory full inside `gk_forbid_blocking`).
        let counted = GkUncount(&self.shared.queued);
        send_treiber(self, value).map(|()| std::mem::forget(counted))
    }

    /// Messages sent to this queue that its consumer has not yet [`taken`](GkWriterRx::taken). A message this thread
    /// sent is counted from the moment `send` began.
    #[inline]
    pub fn queued(&self) -> usize {
        self.shared.queued.load(Ordering::Acquire)
    }

    /// Frees the calling thread's sender (and its slab) for this queue. Messages it already sent are still delivered.
    /// Other threads keep theirs until they exit or sweep. Does nothing when the thread has none.
    pub fn release_thread_sender(&self) {
        let id = self.shared.id;
        let removed = SENDERS
            .try_with(|cell| cell.try_borrow_mut().ok()?.remove(&id))
            .ok()
            .flatten();
        // Dropped after the borrow ended: a message destructor may send on this thread.
        drop(removed);
    }

    /// Whether the receiving end is gone: no message will be taken any more.
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// The unique id of the queue.
    pub fn queue_id(&self) -> u64 {
        self.shared.id
    }
}

impl<T: Send + 'static> fmt::Debug for GkWriterTx<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(constants::GK_WRITER_TX)
            .field(constants::QUEUE_ID, &self.queue_id())
            .finish()
    }
}

// ============================================================================
// Receiving End Definition
// ============================================================================

/// The single receiving end of a writer queue. `Send`, not `Sync`; dropping it closes the queue.
pub struct GkWriterRx<T: Send + 'static> {
    receiver: GkReceiver<Option<T>>,
    shared: GkArc<GkQueueShared>,
    /// The end marker arrived: every [`GkWriterTx`] is gone.
    ended: bool,
}

impl<T: Send + 'static> GkWriterRx<T> {
    /// Tells the queue that the consumer has started on one message it received: [`GkWriterTx::queued`] counts it no
    /// longer. A consumer that never calls this leaves the count high, which only ever says "busy".
    #[inline]
    pub fn taken(&self) {
        self.shared.queued.fetch_sub(1, Ordering::AcqRel);
    }

    /// Waits for the next message. [`GkQueueError::DISCONNECTED`] once every [`GkWriterTx`] is dropped and the queue
    /// is empty.
    pub fn recv(&mut self) -> Result<T, GkQueueError> {
        // BRANCH: still open: sleep until a message or the end marker arrives
        if !self.ended {
            match self.receiver.recv()? {
                Some(value) => return Ok(value),
                None => self.ended = true,
            }
        }
        self.try_recv().ok_or(GkQueueError::DISCONNECTED)
    }

    /// Like [`recv`](Self::recv) but gives up with [`GkQueueError::TIMEOUT`] after `timeout`.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<T, GkQueueError> {
        // BRANCH: still open: sleep until a message, the end marker or the deadline
        if !self.ended {
            match self.receiver.recv_timeout(timeout)? {
                Some(value) => return Ok(value),
                None => self.ended = true,
            }
        }
        self.try_recv().ok_or(GkQueueError::DISCONNECTED)
    }

    /// The next message if one is ready.
    #[inline]
    pub fn try_recv(&mut self) -> Option<T> {
        loop {
            match self.receiver.try_recv()? {
                Some(value) => return Some(value),
                // BRANCH: the end marker, which can overtake other threads' messages: keep looking
                None => self.ended = true,
            }
        }
    }

    /// The unique id of the queue.
    pub fn queue_id(&self) -> u64 {
        self.shared.id
    }
}

impl<T: Send + 'static> Drop for GkWriterRx<T> {
    fn drop(&mut self) {
        // Release: a thread that sees `closed` in its sweep also sees everything before the drop.
        self.shared.closed.store(true, Ordering::Release);
        // After the flag: a thread that sees the new count sees the flag, and sweeps.
        CLOSED_QUEUES.fetch_add(1, Ordering::Release);
    }
}

impl<T: Send + 'static> fmt::Debug for GkWriterRx<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(constants::GK_WRITER_RX)
            .field(constants::QUEUE_ID, &self.shared.id)
            .finish()
    }
}

// ============================================================================
// Construction
// ============================================================================

/// Creates a writer queue. See the module documentation for the meaning of `capacity` and for where to create the
/// receiver.
pub fn writer_queue<T: Send + 'static>(
    config: &GkWriterQueueConfig,
) -> Result<(GkArc<GkWriterTx<T>>, GkWriterRx<T>), GkQueueError> {
    // BRANCH: a queue that holds nothing can never accept a message
    if config.capacity == 0 {
        return Err(GkQueueError::INVALID_CONFIG);
    }
    let slab = config.capacity.clamp(1, TREIBER_MAX_SLAB_NODES);
    let shared = GkQueueShared {
        refs: GkCount::new(),
        id: QUEUE_ID.fetch_add(1, Ordering::Relaxed),
        queued: AtomicUsize::new(0),
        slab,
        closed: AtomicBool::new(false),
    }
    .into_counted();
    // Unbounded: a send grows instead of waiting (see "Capacity" in the module documentation).
    let raw = GkTreiberChannelConfig::DEFAULT
        .with_bounded(false)
        .with_slab_nodes(slab)
        .with_grow_nodes(slab);
    let channel = GkTreiberChannel::<Option<T>>::with_config(raw)?;
    let closer = channel.sender()?;
    let receiver = channel.receiver()?;
    let tx = GkWriterTx {
        refs: GkCount::new(),
        channel,
        shared: shared.clone(),
        closer: UnsafeCell::new(closer),
        close: send_end_marker::<T>,
        late: AtomicBool::new(false),
    };
    Ok((
        tx.into_counted(),
        GkWriterRx {
            receiver,
            ended: false,
            shared,
        },
    ))
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_thread_frees_its_sender_of_a_closed_queue_at_its_next_send() {
        let config = GkWriterQueueConfig { capacity: 4 };
        let (closing_tx, closing_rx) = writer_queue::<u32>(&config).unwrap();
        let (open_tx, mut open_rx) = writer_queue::<u32>(&config).unwrap();
        closing_tx.send(1).unwrap();
        let closing = closing_tx.shared.id;
        assert!(holds_sender(closing));
        drop(closing_rx);
        // A send to another queue sees that one closed, and frees this thread's slab of it.
        open_tx.send(2).unwrap();
        assert!(!holds_sender(closing));
        assert_eq!(open_rx.try_recv(), Some(2));
        // So does a sweep on its own, for a thread that only reads.
        let (other_tx, other_rx) = writer_queue::<u32>(&config).unwrap();
        other_tx.send(3).unwrap();
        let other = other_tx.shared.id;
        drop(other_rx);
        sweep_thread_senders();
        assert!(!holds_sender(other));
    }

    /// Drains `rx`, telling the queue each message was taken.
    fn drain(rx: &mut GkWriterRx<u32>) -> Vec<u32> {
        let mut got = Vec::new();
        while let Some(value) = rx.try_recv() {
            rx.taken();
            got.push(value);
        }
        got
    }

    #[test]
    fn a_burst_past_the_capacity_never_waits_keeps_its_order_and_shrinks_back_after() {
        let config = GkWriterQueueConfig { capacity: 4 };
        let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
        // Nothing receives meanwhile: a bounded queue would wait at the fifth send for good.
        for i in 0..100 {
            tx.send(i).unwrap();
        }
        let id = tx.queue_id();
        assert!(
            sender_nodes(id).unwrap() > 4,
            "the sender grew for the burst"
        );
        assert_eq!(
            drain(&mut rx),
            (0..100).collect::<Vec<_>>(),
            "in the order sent"
        );
        // The first send once the burst is over gives the growth back.
        tx.send(100).unwrap();
        assert_eq!(sender_nodes(id), Some(4), "back to the slab");
        assert_eq!(drain(&mut rx), vec![100]);
    }

    #[test]
    fn a_thread_that_only_reads_after_a_burst_shrinks_back_too() {
        let config = GkWriterQueueConfig { capacity: 4 };
        let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
        for i in 0..50 {
            tx.send(i).unwrap();
        }
        let id = tx.queue_id();
        assert!(sender_nodes(id).unwrap() > 4);
        assert_eq!(drain(&mut rx).len(), 50);
        // The database sweeps at every read.
        sweep_thread_senders();
        assert_eq!(sender_nodes(id), Some(4));
        assert!(!GROWN.with(Cell::get), "nothing is left grown to look at");
    }

    #[test]
    fn a_thread_whose_last_send_grew_its_sender_shrinks_back_at_its_next_read() {
        let config = GkWriterQueueConfig { capacity: 4 };
        let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
        // The fifth send is the one that grows the sender, and the thread sends nothing after it.
        for i in 0..5 {
            tx.send(i).unwrap();
        }
        let id = tx.queue_id();
        assert!(sender_nodes(id).unwrap() > 4);
        assert_eq!(drain(&mut rx).len(), 5);
        sweep_thread_senders();
        assert_eq!(sender_nodes(id), Some(4));
    }
}
