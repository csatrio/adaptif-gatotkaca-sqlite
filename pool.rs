//! The reader thread pool: worker threads over a [`GkTreiberMpmc`] job queue, with no `Mutex`, `RwLock` or `Condvar`.
//!
//! # Moving parts
//!
//! - **Submit** ([`GkReaderExecutor::spawn`]): the calling thread owns one [`GkMpmcLane`] per pool, kept in a
//!   thread-local [`FastU64Map`] keyed by the pool's id and created on the first submit, with a `GkTreiberPool` of
//!   job nodes beside it. A submit moves the job into a `GkJobNode`, pushes it on the lane (one `SeqCst` CAS), then
//!   does a `SeqCst` fence, reads the pool's `state` word and, if that shows a sleeping worker, wakes exactly one.
//! - **Workers** loop on [`GkTreiberMpmc::try_reap`], run every job of a reaped chain, spin `spin_polls` empty polls
//!   when the queue runs dry, and only then sleep.
//! - **Shutdown** sets a flag in `state`, unparks everyone, lets the workers drain what is queued and joins them.
//!
//! # The parking protocol (why no wake-up is lost)
//!
//! `state` holds the `CLOSED` bit and the number of registered sleepers (`sleepers << 1`). A second word array,
//! `sleeping`, holds one bit per worker saying *which* workers are registered.
//!
//! A worker about to sleep does, in this order:
//!
//! 1. set its bit in `sleeping` (`SeqCst` RMW),
//! 2. add one sleeper to `state` (`SeqCst` RMW),
//! 3. `fence(SeqCst)`,
//! 4. re-check `has_work()` and `CLOSED`; only if both are negative, `park` (or `park_timeout`, below),
//! 5. on waking, clear its bit and remove its sleeper (so the bit and the counter are always the worker's own to
//!    undo; whoever claims a sleeper only clears the bit), then go back to polling.
//!
//! A submitter does: `push` (`SeqCst` CAS), `fence(SeqCst)`, then a relaxed load of `state`, and wakes one sleeper if
//! the value it read has `sleepers > 0`. A submit therefore never writes the shared word's cache line.
//!
//! Take any push `P` and any worker `S` going to sleep. The two fences sit in the single `SeqCst` order. Either `P`'s
//! fence comes first, and then the `has_work` load of step 4 sees the job; or `S`'s fence comes first, and then `P`'s
//! load sees `S`'s registration, both the count and the bit. So `P` finds a bit to claim. Claiming is a CAS that clears
//! the bit; the winner unparks that worker. A `park`/`unpark` pair cannot lose a wake-up either: `unpark` before `park`
//! leaves a token, so the `park` returns at once (the price is an occasional spurious wake-up, which is harmless: the
//! worker re-polls and sleeps again).
//!
//! Two ways a claim can be "wasted" on a worker that is not really asleep, and why they cost nothing:
//!
//! - *The claimed worker is already leaving* (step 5, or its step 4 found work). `P` read it as still counted, so
//!   `P`'s fence came before its decrement, and the fence that ends step 5 makes `P`'s job visible to its next poll.
//!   Another job in another lane that the worker does not take is covered by the cascade: a worker that gets a
//!   chain while `sleepers > 0` and the queue still `has_work()` wakes one more sleeper.
//! - *Two submitters see the same single sleeper.* The second finds no bit and wakes nobody; the claimed worker is
//!   awake and polls every lane, so it finds both jobs (or cascades).
//!
//! # Sharing a chain, and rescuing a blocked worker
//!
//! A worker that reaps a lane keeps the first job and publishes the rest in a chain slot, where idle workers can take
//! jobs from it. With the default `rescue_after = 0` they do so at once: a producer that keeps a few dozen medium
//! jobs (tens of microseconds) in flight puts them all in its one lane, one worker reaps the lot, and the other workers
//! share it job by job instead of waiting. (With a stall threshold such as 50 µs the chain's head changes every 20 µs
//! and a rescue never fires, so those jobs ran serially on one worker: 50k reads/s against 160k in the read-path
//! bench.) An idle worker only touches a chain's slot when it has nothing else to do, so busy workers and tiny jobs
//! pay nothing measurable. With `rescue_after > 0` an idle worker instead takes a chain over (the owner stops at its
//! next take) only once its first job has not changed for that long: a pure blocked-worker rescue.
//!
//! The queue never wakes anyone for a shared chain, so the pool does two things:
//!
//! - a worker whose re-check shows `shared_chains() > 0` parks with a timeout instead of `park` (`rescue_after`, at
//!   least 10 µs; 50 µs when `rescue_after` is zero) and polls again when it comes back (with a threshold, two looks
//!   at an unchanged slot at least `rescue_after` apart make a rescue);
//! - a worker that obtains a chain which it published (`published()`), or right after a timed-out sleep (it may have
//!   just rescued one), wakes one sleeper if there is any, so that a sleeper that parked *before* the chain existed
//!   (and therefore without a timeout) starts watching it. The publish is followed by `fence(SeqCst)` before the read
//!   of `state`, which pairs with step 3 of the sleeper the same way as above (a sleeper either sees the chain in its
//!   `shared_chains()` re-check or is counted when the publisher reads `state`).
//!
//! # Allocation
//!
//! The job is the caller's `Box<dyn FnOnce>`. Its queue node comes from the submitting thread's `GkTreiberPool`, which
//! allocates blocks of nodes, so a warm submit allocates nothing beyond the job. A worker's drop sends the node home.
//!
//! # Counters
//!
//! `pending` counts jobs submitted and not yet picked up by a worker. It is a `Relaxed` add per submit and one
//! subtract per reaped chain (per job with `max_queue`, where accuracy decides whether a job is rejected), kept on
//! its own cache line apart from `state`. A job counts as pending until the worker takes it out of its chain.

// ==== Import Definition ====

use crate::FastU64Map;
use crate::executor::{GkReadJob, GkReaderExecutor, GkThreadOptions};

use adaptif_gatotkaca_utils::{
    GkMpmcChain, GkMpmcLane, GkPoolBox, GkTreiberMpmc, GkTreiberMpmcConfig, GkTreiberPool,
    TreiberNode,
};
use crossbeam_utils::CachePadded;

use std::cell::RefCell;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Arc, OnceLock, Weak};
use std::thread;
use std::time::Duration;

// ==== Constants ====

/// Most worker threads a pool accepts.
pub const MAX_READER_THREADS: usize = 4096;
/// Default for [`GkReaderPoolConfig::max_lanes`].
pub const DEFAULT_READER_MAX_LANES: usize = 64;
/// Default for [`GkReaderPoolConfig::spin_polls`]. An empty `try_reap` is a few loads per lane and costs well under
/// 100 ns, so 128 polls keep an idle worker hot for about ten microseconds: long enough to catch the next job of a
/// burst without a park/unpark round trip (tens of microseconds), short enough that an idle pool does not burn a core.
pub const DEFAULT_READER_SPIN_POLLS: usize = 128;
/// Default for [`GkReaderPoolConfig::rescue_after`].
pub const DEFAULT_READER_RESCUE_AFTER: Duration = Duration::ZERO;

/// `state` bit 0: the pool is shut down.
const CLOSED: usize = 1;
/// `state` counts sleepers in the bits above `CLOSED`.
const SLEEPER: usize = 2;
/// Chain slots per worker (at least [`MIN_CHAIN_SLOTS`] in all): a worker that finds none free keeps its chain.
const CHAIN_SLOTS_PER_WORKER: usize = 2;
const MIN_CHAIN_SLOTS: usize = 64;
/// A timed park shorter than this would spin; a non-zero `rescue_after` is clamped to it for parking.
const MIN_PARK_TIMEOUT: Duration = Duration::from_micros(10);
/// The timed park while chains are shared when `rescue_after` is zero (nothing to wait for, so this is only the safety
/// net that makes a sleeper that missed a wake-up join a shared chain).
const SHARING_PARK_TIMEOUT: Duration = Duration::from_micros(50);

// ==== Error Definition ====

/// Why a pool could not be created.
#[repr(transparent)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkReaderPoolError(u8);

impl GkReaderPoolError {
    /// [`GkReaderPoolConfig::validate`] rejected the configuration.
    pub const INVALID_CONFIG: Self = Self(1);
    /// The operating system refused to start a worker thread (the workers already started were stopped again).
    pub const SPAWN_FAILED: Self = Self(2);

    /// The error code.
    pub const fn as_u8(self) -> u8 {
        self.0
    }

    /// The constant's name.
    pub const fn name(self) -> &'static str {
        // BRANCH: one name per constant
        match self.0 {
            1 => "INVALID_CONFIG",
            2 => "SPAWN_FAILED",
            _ => "UNKNOWN",
        }
    }
}

impl fmt::Debug for GkReaderPoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GkReaderPoolError::{}", self.name())
    }
}

impl fmt::Display for GkReaderPoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // BRANCH: one message per constant
        match self.0 {
            1 => f.write_str("invalid reader pool configuration"),
            2 => f.write_str("could not start a reader pool worker thread"),
            _ => f.write_str("unknown reader pool error"),
        }
    }
}

impl std::error::Error for GkReaderPoolError {}

// ==== Config Definition ====

/// Settings of a [`GkReaderPool`], fixed when it is created.
#[derive(Clone, Debug)]
pub struct GkReaderPoolConfig {
    /// Worker threads. 0 (the default) means [`std::thread::available_parallelism`].
    pub threads: usize,
    /// Name, stack size and start/stop hooks of the workers. Defaults to the name prefix `sqlite-reader`.
    pub thread: GkThreadOptions,
    /// Producer lanes of the queue: how many threads can have jobs queued at once (a worker that submits from inside a
    /// job counts too). A submit from a thread beyond that is not accepted (`Err(job)`); the caller runs it inline.
    /// Default 64. A lane is held until its thread exits.
    pub max_lanes: usize,
    /// Empty polls of the queue a worker makes before it registers as a sleeper. Default
    /// [`DEFAULT_READER_SPIN_POLLS`].
    pub spin_polls: usize,
    /// Zero (the default): an idle worker takes jobs from any chain another worker shares at once, so medium-size
    /// jobs from a few producers spread over all workers. Non-zero: an idle worker takes a chain over only once its
    /// first job has not changed for this long (a pure blocked-worker rescue; jobs shorter than this never spread),
    /// and a sleeping worker wakes about this often (at least 10 µs) while a chain is shared. Forwarded to
    /// [`GkTreiberMpmcConfig`].
    pub rescue_after: Duration,
    /// `None` (the default): unbounded. `Some(n)`: a submit is not accepted (`Err(job)`) while `n` jobs are pending.
    pub max_queue: Option<usize>,
}

impl Default for GkReaderPoolConfig {
    fn default() -> Self {
        Self {
            threads: 0,
            thread: GkThreadOptions::default().named("sqlite-reader"),
            max_lanes: DEFAULT_READER_MAX_LANES,
            spin_polls: DEFAULT_READER_SPIN_POLLS,
            rescue_after: DEFAULT_READER_RESCUE_AFTER,
            max_queue: None,
        }
    }
}

impl GkReaderPoolConfig {
    /// Sets [`threads`](Self::threads).
    pub fn with_threads(mut self, threads: usize) -> Self {
        self.threads = threads;
        self
    }

    /// Sets [`thread`](Self::thread).
    pub fn with_thread(mut self, thread: GkThreadOptions) -> Self {
        self.thread = thread;
        self
    }

    /// Sets [`max_lanes`](Self::max_lanes).
    pub fn with_max_lanes(mut self, max_lanes: usize) -> Self {
        self.max_lanes = max_lanes;
        self
    }

    /// Sets [`spin_polls`](Self::spin_polls).
    pub fn with_spin_polls(mut self, spin_polls: usize) -> Self {
        self.spin_polls = spin_polls;
        self
    }

    /// Sets [`rescue_after`](Self::rescue_after).
    pub fn with_rescue_after(mut self, rescue_after: Duration) -> Self {
        self.rescue_after = rescue_after;
        self
    }

    /// Sets [`max_queue`](Self::max_queue).
    pub fn with_max_queue(mut self, max_queue: Option<usize>) -> Self {
        self.max_queue = max_queue;
        self
    }

    /// The worker count the pool will start: `threads`, or the available parallelism when it is 0.
    pub fn resolved_threads(&self) -> usize {
        // BRANCH: 0 asks for one worker per available core
        if self.threads == 0 {
            thread::available_parallelism().map_or(1, |n| n.get())
        } else {
            self.threads
        }
    }

    /// Checks the rules: `max_lanes >= 1`, at most [`MAX_READER_THREADS`] workers, `max_queue` not `Some(0)`.
    pub fn validate(&self) -> Result<(), GkReaderPoolError> {
        // BRANCH: a queue without a lane could never hold a job
        if self.max_lanes == 0 {
            return Err(GkReaderPoolError::INVALID_CONFIG);
        }
        // BRANCH: more workers than the sleeper bitmap and the sleeper count are sized for
        if self.resolved_threads() > MAX_READER_THREADS {
            return Err(GkReaderPoolError::INVALID_CONFIG);
        }
        // BRANCH: a queue of zero would reject every job
        if self.max_queue == Some(0) {
            return Err(GkReaderPoolError::INVALID_CONFIG);
        }
        Ok(())
    }
}

// ==== Job Node Definition ====

/// One queued job: the intrusive link of the queue and the boxed closure. Always the value of a [`GkPoolBox`].
struct GkJobNode {
    next: AtomicPtr<GkJobNode>,
    job: GkReadJob,
}

impl TreiberNode for GkJobNode {
    type Value = GkReadJob;

    #[inline(always)]
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    #[inline(always)]
    fn value(&self) -> &Self::Value {
        &self.job
    }

    /// A job still queued when the queue is dropped: drop it and send its node home.
    unsafe fn drop_node(ptr: *mut Self) {
        // BRANCH: a null pointer is ignored
        if let Some(node) = NonNull::new(ptr) {
            // Safety: a queued node is the raw pointer of a `GkPoolBox` (see `push`), handed back once.
            drop(unsafe { GkPoolBox::from_raw(node) });
        }
    }
}

/// Takes the job out of a node the queue handed to us and sends the node home.
///
/// # Safety
/// `node` must come from [`GkPoolInner::push`], and the caller must own it (it was reaped or drained): nothing else
/// may touch it afterwards.
#[inline]
unsafe fn open_node(node: NonNull<GkJobNode>) -> GkReadJob {
    // Safety: forwarded from this function's contract.
    GkPoolBox::into_inner(unsafe { GkPoolBox::from_raw(node) }).job
}

// ==== Submit-side Lanes Definition ====

/// This thread's lane into one pool.
struct GkLaneEntry {
    lane: GkMpmcLane<GkJobNode>,
    /// Where this thread's job nodes come from. Nodes still queued outlive the entry.
    nodes: GkTreiberPool<GkJobNode>,
    /// To tell, when the thread meets a new pool, which entries belong to pools that are gone or shut down.
    owner: Weak<GkPoolInner>,
}

thread_local! {
    /// Pool id -> this thread's lane. Dropped with the thread, which releases the lanes for reuse.
    static LANES: RefCell<FastU64Map<GkLaneEntry>> = RefCell::new(FastU64Map::new());
}

/// Ids of pools, the key of [`LANES`].
static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

// ==== Pool State Definition ====

/// One worker's slot: how to wake it and how to join it.
struct GkWorkerSlot {
    /// Set by the worker itself before it can register as a sleeper.
    thread: OnceLock<thread::Thread>,
    /// A `Box<JoinHandle>` for the first `shutdown` to take.
    join: AtomicPtr<thread::JoinHandle<()>>,
    /// Set once a job on this worker has called `shutdown`. Never cleared.
    stopping: AtomicBool,
}

/// Everything the handles and the workers share.
struct GkPoolInner {
    id: u64,
    me: Weak<GkPoolInner>,
    queue: GkTreiberMpmc<GkJobNode>,
    /// `CLOSED` bit and `sleepers << 1`. Every submit does a `SeqCst` RMW on it.
    state: CachePadded<AtomicUsize>,
    /// Jobs submitted and not yet taken by a worker (see the module docs).
    pending: CachePadded<AtomicUsize>,
    /// Bit `i % 64` of word `i / 64`: worker `i` is registered as a sleeper.
    sleeping: Box<[CachePadded<AtomicU64>]>,
    workers: Box<[GkWorkerSlot]>,
    threads: usize,
    spin_polls: usize,
    park_timeout: Duration,
    max_queue: Option<usize>,
    /// [`GkReaderPool`] handles; the last one to drop shuts the pool down.
    handles: AtomicUsize,
    /// Workers started and not yet exited.
    live: AtomicUsize,
}

impl GkPoolInner {
    #[inline(always)]
    fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) & CLOSED != 0
    }

    // ---- submit ----

    fn submit(&self, job: GkReadJob) -> Result<(), GkReadJob> {
        // BRANCH: shut down: refuse before allocating anything
        if self.state.load(Ordering::Relaxed) & CLOSED != 0 {
            return Err(job);
        }
        // Count the job before it is pushed, so a worker's subtract can never run ahead of the add.
        // BRANCH: bounded queue: reserve a place or refuse
        if let Some(max) = self.max_queue {
            let mut current = self.pending.load(Ordering::Relaxed);
            loop {
                // BRANCH: full
                if current >= max {
                    return Err(job);
                }
                match self.pending.compare_exchange_weak(
                    current,
                    current + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    // BRANCH: reserved
                    Ok(_) => break,
                    // BRANCH: lost a race with another submitter or a worker; look again
                    Err(seen) => current = seen,
                }
            }
        } else {
            self.pending.fetch_add(1, Ordering::Relaxed);
        }

        let mut slot = Some(job);
        // `Err`: this thread's locals are already destroyed. The job stays in `slot`.
        let _ = LANES.try_with(|cell| {
            let mut lanes = cell.borrow_mut();
            // BRANCH: first submit from this thread: drop lanes of pools that are gone or shut down, then take one
            if !lanes.contains_key(&self.id) {
                lanes
                    .retain(|_, entry| entry.owner.upgrade().is_some_and(|pool| !pool.is_closed()));
                // BRANCH: no free lane (TOO_MANY_LANES): the caller keeps the job
                let Ok(lane) = self.queue.lane() else {
                    return;
                };
                lanes.insert(
                    self.id,
                    GkLaneEntry {
                        lane,
                        nodes: GkTreiberPool::new(),
                        owner: self.me.clone(),
                    },
                );
            }
            if let Some(entry) = lanes.get_mut(&self.id)
                && let Some(job) = slot.take()
            {
                Self::push(entry, job);
            }
        });
        // BRANCH: nothing was queued
        if let Some(job) = slot {
            self.pending.fetch_sub(1, Ordering::Relaxed);
            return Err(job);
        }

        // The wake-up handshake (see module docs): the push was a SeqCst CAS; fence, then look.
        fence(Ordering::SeqCst);
        let seen = self.state.load(Ordering::Relaxed);
        // BRANCH: the pool closed around our push: the workers may be gone, so run what is queued here
        if seen & CLOSED != 0 {
            self.run_leftovers();
        } else if seen >> 1 > 0 {
            // BRANCH: at least one registered sleeper: wake one
            self.wake_one();
        }
        Ok(())
    }

    /// Moves the job into a node and pushes it on `entry`'s lane.
    #[inline]
    fn push(entry: &mut GkLaneEntry, job: GkReadJob) {
        let node = GkJobNode {
            next: AtomicPtr::new(ptr::null_mut()),
            job,
        };
        // BRANCH: the pool has no memory for another block: a node of its own from the heap
        let node = entry.nodes.alloc(node).unwrap_or_else(GkPoolBox::new);
        // Safety: a fresh node, in no other queue. Whoever the queue hands it to turns it back into its box once
        // (`open_node`, or `drop_node` for a job never run).
        unsafe { entry.lane.push(GkPoolBox::into_raw(node)) };
    }

    /// Runs every job no worker has taken, on this thread. For a closed pool.
    fn run_leftovers(&self) {
        self.queue.drain(|node| {
            self.pending.fetch_sub(1, Ordering::Relaxed);
            // Safety: drained from the queue, so ours.
            Self::run(unsafe { open_node(node) });
        });
    }

    /// Claims one registered sleeper (clears its bit) and unparks it. Lock-free; the lowest worker index first, so a
    /// lightly loaded pool keeps its higher workers asleep.
    fn wake_one(&self) {
        for (index, word) in self.sleeping.iter().enumerate() {
            let mut current = word.load(Ordering::Acquire);
            // BRANCH: some worker of this word is registered
            while current != 0 {
                let bit = current.trailing_zeros() as usize;
                match word.compare_exchange_weak(
                    current,
                    current & !(1u64 << bit),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    // BRANCH: claimed it; the worker set its thread before registering
                    Ok(_) => {
                        // BRANCH: always set by then; a worker that was not started yet needs no wake
                        if let Some(thread) = self.workers[index * 64 + bit].thread.get() {
                            thread.unpark();
                        }
                        return;
                    }
                    // BRANCH: another submitter claimed it, or the bit moved; look at the new word
                    Err(seen) => current = seen,
                }
            }
        }
    }

    #[inline]
    fn run(job: GkReadJob) {
        // A panicking job must not kill the worker. (With `panic = "abort"` this is a plain call.)
        let _ = catch_unwind(AssertUnwindSafe(job));
    }

    // ---- workers ----

    fn worker_main(&self, index: usize) {
        // Before the first registration, so a claimed bit always has a thread behind it.
        let _ = self.workers[index].thread.set(thread::current());
        let mut after_timed_sleep = false;
        loop {
            let mut polls = 0;
            loop {
                // BRANCH: a chain of jobs
                if let Some(chain) = self.queue.try_reap() {
                    self.run_chain(chain, after_timed_sleep);
                    after_timed_sleep = false;
                    polls = 0;
                    continue;
                }
                // BRANCH: keep polling a while before sleeping
                if polls < self.spin_polls {
                    polls += 1;
                    std::hint::spin_loop();
                    continue;
                }
                break;
            }
            // Read the flag first: a push that finished before the close is visible to the reap below.
            let closed = self.state.load(Ordering::SeqCst) & CLOSED != 0;
            // BRANCH: closed: one last reap, then leave
            if closed {
                // Pairs with the fence of a submitter that did not see CLOSED: its job is visible to this reap.
                fence(Ordering::SeqCst);
                // BRANCH: a late chain
                if let Some(chain) = self.queue.try_reap() {
                    self.run_chain(chain, false);
                    continue;
                }
                break;
            }
            after_timed_sleep = self.sleep(index);
        }
    }

    /// Runs the jobs of one reaped chain.
    fn run_chain(&self, chain: GkMpmcChain<'_, GkJobNode>, after_timed_sleep: bool) {
        let published = chain.published();
        // BRANCH: we shared a chain that others will only take once we stall: make sure someone is watching it
        if published {
            fence(Ordering::SeqCst);
        }
        // BRANCH: somebody is asleep: wake one if there may be more work than we take, or a chain to watch
        if self.state.load(Ordering::Relaxed) >> 1 > 0
            && (published || after_timed_sleep || self.queue.has_work())
        {
            self.wake_one();
        }
        let mut taken = 0;
        for node in chain {
            // Safety: reaped from the queue, so ours; every node in it came from `push`.
            let job = unsafe { open_node(node) };
            // BRANCH: bounded queue: free the place as soon as the job is out of the queue
            if self.max_queue.is_some() {
                self.pending.fetch_sub(1, Ordering::Relaxed);
            } else {
                taken += 1;
            }
            Self::run(job);
        }
        // BRANCH: unbounded queue: one subtract for the whole chain
        if taken > 0 {
            self.pending.fetch_sub(taken, Ordering::Relaxed);
        }
    }

    /// Registers worker `index` as a sleeper, re-checks, parks, and unregisters. Returns whether the park was timed.
    fn sleep(&self, index: usize) -> bool {
        let word = &self.sleeping[index / 64];
        let bit = 1u64 << (index % 64);
        word.fetch_or(bit, Ordering::SeqCst);
        self.state.fetch_add(SLEEPER, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let mut timed = false;
        // BRANCH: work or shutdown arrived before we registered: do not park
        if !self.queue.has_work() && self.state.load(Ordering::SeqCst) & CLOSED == 0 {
            // BRANCH: a shared chain needs a rescuer, and nothing will wake us for it: park for about rescue_after
            if self.queue.shared_chains() > 0 {
                timed = true;
                thread::park_timeout(self.park_timeout);
            } else {
                thread::park();
            }
        }
        // The bit may already be cleared by whoever claimed us; the counter is always ours to undo.
        word.fetch_and(!bit, Ordering::SeqCst);
        self.state.fetch_sub(SLEEPER, Ordering::SeqCst);
        // Pairs with the fence of a submitter that still counted us (see module docs).
        fence(Ordering::SeqCst);
        timed
    }

    // ---- shutdown ----

    /// Closes the pool, wakes and joins the workers, and runs what they left behind. Idempotent.
    ///
    /// Called by a job of this pool, it cannot wait for its own worker, nor for another whose job is shutting the pool
    /// down too (the two would wait for each other). It waits for the rest, and leaves what is still queued to the
    /// worker loops.
    fn shutdown(&self) {
        self.state.fetch_or(CLOSED, Ordering::SeqCst);
        // Pairs with the SeqCst RMW + fence in `sleep`, the fence in `submit` and the `OnceLock` set of a starting
        // worker: a worker either sees CLOSED before it parks or has its thread visible here.
        fence(Ordering::SeqCst);
        let me = thread::current().id();
        // The worker whose job called this, if one did.
        let caller = self
            .workers
            .iter()
            .find(|slot| slot.thread.get().is_some_and(|thread| thread.id() == me));
        // BRANCH: say so before looking at the others. Of two workers here at once, at least one then sees the other
        // (both accesses are SeqCst), and a worker only joins one that did not say so before it looked: no cycle.
        if let Some(slot) = caller {
            slot.stopping.store(true, Ordering::SeqCst);
        }
        let skipped =
            |slot: &GkWorkerSlot| caller.is_some() && slot.stopping.load(Ordering::SeqCst);
        for slot in self.workers.iter() {
            // BRANCH: the worker has started
            if let Some(thread) = slot.thread.get() {
                thread.unpark();
            }
        }
        for slot in self.workers.iter() {
            // BRANCH: leave its handle for a shutdown from outside the pool
            if skipped(slot) {
                continue;
            }
            let handle = slot.join.swap(ptr::null_mut(), Ordering::AcqRel);
            // BRANCH: the first shutdown takes the handle
            if !handle.is_null() {
                // Safety: stored by `GkReaderPool::new` from `Box::into_raw`, and the swap made us its only owner.
                let handle = unsafe { Box::from_raw(handle) };
                // BRANCH: never join ourselves (a start hook runs before the worker knows its thread)
                if handle.thread().id() != me {
                    let _ = handle.join();
                }
            }
        }
        // Another shutdown may have taken the handles; wait until those workers have exited.
        while self.live.load(Ordering::Acquire)
            > self.workers.iter().filter(|slot| skipped(slot)).count()
        {
            thread::sleep(Duration::from_micros(50));
        }
        // BRANCH: from outside the pool, run what a late push left behind. Not from a job: running a job inside a job
        // would borrow this thread's reader connection a second time.
        if caller.is_none() {
            self.run_leftovers();
        }
    }
}

impl Drop for GkPoolInner {
    fn drop(&mut self) {
        for slot in self.workers.iter_mut() {
            let handle = *slot.join.get_mut();
            // BRANCH: never joined, because only jobs of the pool shut it down: detach the thread
            if !handle.is_null() {
                // Safety: from `Box::into_raw`, and `&mut self` makes us the only owner.
                drop(unsafe { Box::from_raw(handle) });
            }
        }
    }
}

/// Counts a worker out when its thread ends, also when a start hook panics before the worker ran.
struct GkLiveWorker(Arc<GkPoolInner>);

impl Drop for GkLiveWorker {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::Release);
    }
}

// ==== Pool Definition ====

/// A pool of reader threads over a lock-free job queue. See the [module docs](self) for the design.
///
/// Cloning makes another handle to the same pool (an `Arc` inside). The pool shuts down when
/// [`shutdown`](Self::shutdown) is called or when the last handle is dropped, whichever comes first; the workers
/// drain what is queued before they exit.
///
/// Every thread that submits holds one producer lane into the pool until that thread exits (see
/// [`GkReaderPoolConfig::max_lanes`]).
pub struct GkReaderPool {
    inner: Arc<GkPoolInner>,
}

impl GkReaderPool {
    /// Validates `config`, creates the queue and starts the workers.
    pub fn new(config: GkReaderPoolConfig) -> Result<Self, GkReaderPoolError> {
        config.validate()?;
        let threads = config.resolved_threads();
        let queue = GkTreiberMpmc::<GkJobNode>::with_config(GkTreiberMpmcConfig {
            max_lanes: config.max_lanes,
            max_chains: MIN_CHAIN_SLOTS.max(threads * CHAIN_SLOTS_PER_WORKER),
            rescue_after: config.rescue_after,
        })
        .map_err(|_| GkReaderPoolError::INVALID_CONFIG)?;
        let inner = Arc::new_cyclic(|me| GkPoolInner {
            id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
            me: me.clone(),
            queue,
            state: CachePadded::new(AtomicUsize::new(0)),
            pending: CachePadded::new(AtomicUsize::new(0)),
            sleeping: (0..threads.div_ceil(64))
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            workers: (0..threads)
                .map(|_| GkWorkerSlot {
                    thread: OnceLock::new(),
                    join: AtomicPtr::new(ptr::null_mut()),
                    stopping: AtomicBool::new(false),
                })
                .collect(),
            threads,
            spin_polls: config.spin_polls,
            park_timeout: if config.rescue_after.is_zero() {
                SHARING_PARK_TIMEOUT
            } else {
                config.rescue_after.max(MIN_PARK_TIMEOUT)
            },
            max_queue: config.max_queue,
            handles: AtomicUsize::new(1),
            live: AtomicUsize::new(0),
        });
        for index in 0..threads {
            inner.live.fetch_add(1, Ordering::Relaxed);
            let worker = GkLiveWorker(Arc::clone(&inner));
            match config
                .thread
                .spawn_thread(index, move || worker.0.worker_main(index))
            {
                Ok(handle) => {
                    let handle = Box::into_raw(Box::new(handle));
                    inner.workers[index].join.store(handle, Ordering::Release);
                }
                // BRANCH: the OS refused a thread: stop the ones already running
                Err(_) => {
                    inner.shutdown();
                    return Err(GkReaderPoolError::SPAWN_FAILED);
                }
            }
        }
        Ok(Self { inner })
    }

    /// Number of worker threads.
    pub fn threads(&self) -> usize {
        self.inner.threads
    }

    /// Jobs submitted and not yet taken by a worker. Approximate: it is read without synchronization and a chain's
    /// jobs are counted until the worker takes them.
    pub fn pending(&self) -> usize {
        self.inner.pending.load(Ordering::Relaxed)
    }

    /// Whether [`shutdown`](Self::shutdown) has been called (on any handle).
    pub fn is_shutdown(&self) -> bool {
        self.inner.is_closed()
    }

    /// Stops accepting jobs, lets the workers run everything already queued, and joins them. Idempotent; callable from
    /// any handle.
    ///
    /// Called from inside a job of this pool, it does not wait for that worker, nor for other workers whose jobs are
    /// also shutting the pool down, so jobs still queued may run after it returns. Two pools whose jobs shut each other
    /// down still deadlock.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }
}

impl GkReaderExecutor for GkReaderPool {
    /// Queues `job`. `Err(job)` when the pool is shut down, `max_queue` jobs are pending, or this thread cannot get a
    /// producer lane (`max_lanes` threads already hold one): the caller then runs the job itself.
    fn spawn(&self, job: GkReadJob) -> Result<(), GkReadJob> {
        self.inner.submit(job)
    }

    fn name(&self) -> &str {
        "treiber-pool"
    }
}

impl Clone for GkReaderPool {
    fn clone(&self) -> Self {
        self.inner.handles.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Drop for GkReaderPool {
    fn drop(&mut self) {
        // BRANCH: the last handle shuts the pool down
        if self.inner.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.inner.shutdown();
        }
    }
}

impl fmt::Debug for GkReaderPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkReaderPool")
            .field("threads", &self.threads())
            .field("pending", &self.pending())
            .field("shutdown", &self.is_shutdown())
            .finish()
    }
}
