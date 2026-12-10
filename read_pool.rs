//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], a bounded pool on `adaptif-gatotkaca-threadpool`'s `GkThreadPool` that implements it.
//!
//! `read` and the `*_async` reads run on the calling thread, each with its own read connection. On an async runtime
//! that stalls a worker thread for the length of the read, and opens a connection on every thread that reads. The
//! `*_on` methods (`read_on`, `query_row_on`, ...) hand the read to a [`GkDbAsyncRead`] instead, as a [`GkReadJob`],
//! and return a future of its result: only the pool's threads read, so their number bounds the read connections.
//!
//! The job is one concrete type, whatever closure it carries (made by `erased_closure!`), so the trait has no generic
//! method and no trait object is needed anywhere.

// ============================================================================
// Import Definition
// ============================================================================

use crate::SqliteFastU64Map;
use crate::{
    GkPanicError, GkSqliteDb,
    erased::erased_closure,
    error::GkSqliteErrorEnum,
    refcount::intrusive_refcount,
    reply::{GkReplySender, blocking_forbidden},
    thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_threadpool::{GkArc, GkCount, GkThreadPool};
use adaptif_gatotkaca_utils::gk_blocking_forbidden;
use crossbeam_utils::Backoff;
use std::{
    cell::{Cell, RefCell, UnsafeCell},
    collections::hash_map::Entry,
    fmt, io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    thread,
    time::Duration,
};

// ============================================================================
// Job Definition
// ============================================================================

erased_closure!(
    /// The read itself, with the database and the reply it answers.
    struct GkReadTask: FnOnce()
);

/// One read waiting for a thread: run it there, once, with [`run`](Self::run). It answers its future itself.
///
/// It is `Send` and `'static`, and holds a handle to its database, which stays open until the job is run or dropped.
/// Dropped without being run, its future ends with [`GkSqliteErrorEnum::ReadNotRun`].
pub struct GkReadJob(GkReadTask);

impl GkReadJob {
    /// Runs the read on the calling thread, with that thread's read connection of the database, and answers its
    /// future. A panic in the read is caught and becomes the future's error
    /// ([`GkPanicError::POOLED_READ`]): the thread goes on.
    pub fn run(self) {
        self.0.call();
    }
}

impl fmt::Debug for GkReadJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkReadJob")
    }
}

/// The reply of a read, which answers `ReadNotRun` when dropped unanswered.
struct GkReadReply<T: Send>(Option<GkReplySender<Result<T, GkSqliteErrorEnum>>>);

impl<T: Send> GkReadReply<T> {
    fn send(mut self, result: Result<T, GkSqliteErrorEnum>) {
        if let Some(reply) = self.0.take() {
            reply.send(result);
        }
    }
}

impl<T: Send> Drop for GkReadReply<T> {
    fn drop(&mut self) {
        if let Some(reply) = self.0.take() {
            reply.send(Err(GkSqliteErrorEnum::ReadNotRun));
        }
    }
}

impl GkReadJob {
    /// The job that runs `read` on `db` and sends what it returns to `reply`.
    pub(crate) fn new<T, F>(
        db: GkArc<GkSqliteDb>,
        reply: GkReplySender<Result<T, GkSqliteErrorEnum>>,
        read: F,
    ) -> Self
    where
        T: Send + 'static,
        F: FnOnce(&GkSqliteDb) -> Result<T, GkSqliteErrorEnum> + Send + 'static,
    {
        let reply = GkReadReply(Some(reply));
        Self(GkReadTask::new(move || {
            let result = catch_unwind(AssertUnwindSafe(|| read(&db))).unwrap_or_else(|panic| {
                // The panic hook printed it already; the log keeps it beside the crate's own reports.
                let message = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("(not a string)");
                log::error!("a pooled read panicked: {message}");
                Err(GkSqliteErrorEnum::Panic(GkPanicError::POOLED_READ))
            });
            reply.send(result);
            // The handle goes last: if it is the database's last, the database closes here, after the answer.
            drop(db);
        }))
    }
}

// ============================================================================
// Trait Definition
// ============================================================================

/// Where reads go to run: a thread pool, an async runtime's blocking pool, or both.
///
/// `spawn_read` must run the job, on some thread, once, or drop it (its future then ends with
/// [`GkSqliteErrorEnum::ReadNotRun`]). It may run it at once on the calling thread; it should not block for long,
/// since it is called from the code that asked for the read, which may be an async task. Each thread that runs jobs
/// gets a read connection of each database it reads, kept until the thread exits or the database drops: long-lived
/// threads keep them warm.
///
/// [`GkReadPool`] implements it. To overflow a full pool to tokio's blocking threads instead of waiting:
///
/// ```ignore
/// struct GkTokioReads(GkReadPool);
///
/// impl GkDbAsyncRead for GkTokioReads {
///     fn spawn_read(&self, job: GkReadJob) {
///         if let Err(job) = self.0.try_spawn(job) {
///             tokio::task::spawn_blocking(move || job.run());
///         }
///     }
/// }
/// ```
pub trait GkDbAsyncRead {
    /// Takes the read, to run it once on a thread of its choosing.
    fn spawn_read(&self, job: GkReadJob);
}

impl<P: GkDbAsyncRead> GkDbAsyncRead for &P {
    fn spawn_read(&self, job: GkReadJob) {
        (**self).spawn_read(job);
    }
}

// ============================================================================
// Pool Definition
// ============================================================================

/// What a [`GkReadPool`] does with a read when it already holds as many as it may.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum GkWhenFull {
    /// Blocks the calling thread until a read ends and makes room. On an async runtime that stalls the task's worker
    /// thread: implement [`GkDbAsyncRead`] yourself to overflow elsewhere.
    Wait,
    /// Runs the read on the calling thread, as `read` would, with that thread's own read connection.
    RunHere,
}

thread_local! {
    /// The index a pool thread's hooks are given, set by its start hook.
    static READ_THREAD_INDEX: Cell<usize> = const { Cell::new(0) };
    /// This thread's handle of each pool it spawned reads into, by pool id.
    static HANDLES: RefCell<SqliteFastU64Map<GkTlsPoolHandle>> = RefCell::new(SqliteFastU64Map::new());
    /// The count of dropped pools when this thread last swept its handles.
    static SWEPT: Cell<u64> = const { Cell::new(0) };
}

static POOL_ID: AtomicU64 = AtomicU64::new(1);

/// Pools dropped, ever: a thread that sees it change frees its handles of dropped pools.
static CLOSED_POOLS: AtomicU64 = AtomicU64::new(0);

/// What the pool and its reads share: the count of reads held, and how the threads' start went. A read holds it until
/// it ends, so it outlives the pool when the pool is dropped from one of its own threads.
struct GkReadPoolLoad {
    /// Reads taken by the pool and not yet ended (queued or running).
    in_flight: AtomicUsize,
    /// The next thread index the start hook hands out.
    next_index: AtomicUsize,
    /// Threads whose start hook has returned (or panicked).
    started: AtomicUsize,
    /// The key of the threads' handles of this pool.
    id: u64,
    refs: GkCount,
    /// A start hook panicked.
    start_failed: AtomicBool,
    /// The pool was dropped: the threads' handles of it are swept.
    closed: AtomicBool,
}

intrusive_refcount!(GkReadPoolLoad);

/// One read's place in the pool's bound, given back when the read ends, runs or not.
struct GkLoadSlot(GkArc<GkReadPoolLoad>);

impl Drop for GkLoadSlot {
    fn drop(&mut self) {
        // Release: what the read did happens before a spawn that takes its place.
        self.0.in_flight.fetch_sub(1, Ordering::Release);
    }
}

/// One thread's clone of one pool's handle, with its own queue lane.
struct GkTlsPoolHandle {
    pool: GkThreadPool,
    /// Says when the pool was dropped.
    load: GkArc<GkReadPoolLoad>,
}

/// Moves this thread's handles of dropped pools into `dead`, if a pool was dropped since it last looked. They drop
/// after the map's borrow: a handle's drop releases its lane, and may drop what a shut-down pool still held.
#[inline]
fn sweep_closed(map: &mut SqliteFastU64Map<GkTlsPoolHandle>, dead: &mut Vec<GkTlsPoolHandle>) {
    let closed = CLOSED_POOLS.load(Ordering::Acquire);
    // BRANCH: no pool dropped since the last look (the usual case: one load, one compare)
    if SWEPT.try_with(Cell::get).is_ok_and(|swept| swept == closed) {
        return;
    }
    // `Err`: the thread is exiting; its map goes with it.
    let _ = SWEPT.try_with(|swept| swept.set(closed));
    dead.extend(
        map.extract_if(|_, entry| entry.load.closed.load(Ordering::Acquire))
            .map(|(_, entry)| entry),
    );
}

/// Frees this thread's handles of read pools dropped since it last looked. The database calls it on every read, so a
/// thread that no longer spawns reads gives them back too.
#[inline]
pub(crate) fn sweep_thread_pool_handles() {
    let mut dead: Vec<GkTlsPoolHandle> = Vec::new();
    // `Err`: the thread is exiting, and its handles drop with its locals.
    let _ = HANDLES.try_with(|cell| {
        if let Ok(mut map) = cell.try_borrow_mut() {
            sweep_closed(&mut map, &mut dead);
        }
    });
    drop(dead);
}

/// The pool's own handle, which threads clone theirs from.
///
/// `GkThreadPool` is `Send` but not `Sync`: a handle has its own queue lane, which one thread at a time pushes to. So
/// each spawning thread clones its own handle, once, and keeps it in `HANDLES`; this one is taken with a
/// compare-exchange for that clone, and for a spawn only where the thread cannot keep a handle (its locals are gone,
/// or the spawn re-entered one of its own).
struct GkRootHandle {
    /// Reached only by the thread that set `taken` (see the `Sync` impl).
    pool: UnsafeCell<GkThreadPool>,
    taken: AtomicBool,
}

// SAFETY: `pool` is reached only through `GkReadPool::with_root`, by the one thread whose compare-exchange set `taken`
// from `false` to `true` (Acquire), until it stores `false` again (Release); or through `&mut` in the pool's drop. So
// no two threads use the handle at once, which is all its `!Sync` asks. The handle itself is `Send`.
unsafe impl Sync for GkRootHandle {}

/// Gives the root handle back, also when its use unwinds.
struct GkRootRelease<'a>(&'a AtomicBool);

impl Drop for GkRootRelease<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// A bounded pool of threads for reads, the default [`GkDbAsyncRead`], on `adaptif-gatotkaca-threadpool`'s
/// `GkThreadPool` (a fixed set of threads that take reads from per-producer lock-free rings).
///
/// The pool holds at most `threads * (queue_per_thread + 1)` reads at once, queued or running: with a queue of 0 it
/// takes a read only while one of its threads is free. Beyond that, [`GkWhenFull`] says what happens, or
/// [`try_spawn`](Self::try_spawn) gives the read back. Any free thread takes the oldest read of a producer's lane.
///
/// The pool does not hold the databases: a read holds its own. Dropping the pool lets its threads finish every read it
/// took, then waits for them to exit; the threads' read connections close as they do. (Dropped by a read on one of its
/// own threads, it does not wait: the threads finish and exit after the drop returns.)
pub struct GkReadPool {
    /// The handle each spawning thread clones its own from.
    root: GkRootHandle,
    load: GkArc<GkReadPoolLoad>,
    threads: usize,
    /// Most reads held at once.
    limit: usize,
    when_full: GkWhenFull,
}

impl GkReadPool {
    /// Starts `threads` threads named `gk-read-{n}`, holding at most `queue_per_thread` reads per thread beyond the
    /// ones running.
    ///
    /// # Errors
    /// The operating system would not start a thread: those started are stopped again.
    pub fn new(
        threads: NonZeroUsize,
        queue_per_thread: usize,
        when_full: GkWhenFull,
    ) -> io::Result<Self> {
        Self::with_options(
            threads,
            queue_per_thread,
            when_full,
            &GkThreadOptions::default().named("gk-read"),
        )
    }

    /// [`new`](Self::new), with the threads' name prefix (threads are named `"{prefix}-{n}"`), stack size and hooks
    /// from `options`. The hooks get the thread's index, `0..threads`, in the order the threads start.
    ///
    /// # Errors
    /// As [`new`](Self::new), and when the name holds a NUL byte or a start hook panics: the threads are stopped again.
    pub fn with_options(
        threads: NonZeroUsize,
        queue_per_thread: usize,
        when_full: GkWhenFull,
        options: &GkThreadOptions,
    ) -> io::Result<Self> {
        let threads = threads.get();
        let limit = threads.saturating_mul(queue_per_thread.saturating_add(1));
        let load = GkReadPoolLoad {
            in_flight: AtomicUsize::new(0),
            next_index: AtomicUsize::new(0),
            started: AtomicUsize::new(0),
            id: POOL_ID.fetch_add(1, Ordering::Relaxed),
            refs: GkCount::new(),
            start_failed: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
        .into_counted();
        let (start_load, start_options, stop_options) =
            (load.clone(), options.clone(), options.clone());
        let mut builder = GkThreadPool::builder()
            .core_threads(threads)
            .max_threads(threads)
            .keep_alive(None)
            // A ring as large as the bound needs never grows; the pool clamps it to its own range.
            .queue_capacity(limit)
            .thread_name(options.prefix())
            .on_thread_start(move || {
                let index = start_load.next_index.fetch_add(1, Ordering::Relaxed);
                READ_THREAD_INDEX.with(|cell| cell.set(index));
                // BRANCH: the hook panicked: construction fails (the thread pool would only report it and go on)
                if catch_unwind(AssertUnwindSafe(|| start_options.run_on_start(index))).is_err() {
                    log::error!("the on_start hook of read pool thread {index} panicked");
                    start_load.start_failed.store(true, Ordering::Relaxed);
                }
                // Release: the flag above is seen by whoever sees this count.
                start_load.started.fetch_add(1, Ordering::Release);
            })
            .on_thread_stop(move || {
                let index = READ_THREAD_INDEX.with(Cell::get);
                // BRANCH: the hook panicked: the thread exits all the same
                if catch_unwind(AssertUnwindSafe(|| stop_options.run_on_stop(index))).is_err() {
                    log::error!("the on_stop hook of read pool thread {index} panicked");
                }
            });
        // BRANCH: a stack size was configured
        if let Some(bytes) = options.stack_size_bytes() {
            builder = builder.stack_size(bytes);
        }
        let pool = builder.build()?;
        // Every thread through its start hook, so a hook's panic fails construction as it did on plain threads. Not
        // the read path: awake a moment, then asleep a little longer each time, up to a millisecond.
        let backoff = Backoff::new();
        let mut asleep = Duration::from_micros(20);
        while load.started.load(Ordering::Acquire) < threads {
            if backoff.is_completed() {
                thread::sleep(asleep);
                asleep = (asleep * 2).min(Duration::from_millis(1));
            } else {
                backoff.snooze();
            }
        }
        // BRANCH: a start hook panicked: stop the threads again
        if load.start_failed.load(Ordering::Relaxed) {
            pool.shutdown_timeout(Duration::MAX);
            return Err(io::Error::other(
                "a read pool thread's on_start hook panicked",
            ));
        }
        Ok(Self {
            root: GkRootHandle {
                pool: UnsafeCell::new(pool),
                taken: AtomicBool::new(false),
            },
            load,
            threads,
            limit,
            when_full,
        })
    }

    /// How many threads the pool has.
    pub fn threads(&self) -> usize {
        self.threads
    }

    /// Reads the pool holds now, queued or running.
    pub fn in_flight(&self) -> usize {
        self.load.in_flight.load(Ordering::Relaxed)
    }

    /// Takes the read without waiting. `Err(job)`: the pool holds as many reads as it may, and the read is the
    /// caller's again.
    pub fn try_spawn(&self, job: GkReadJob) -> Result<(), GkReadJob> {
        // A compare-exchange loop rather than `fetch_update`, which the MSRV has but the pinned toolchain deprecates.
        let mut held = self.load.in_flight.load(Ordering::Relaxed);
        loop {
            // BRANCH: full
            if held >= self.limit {
                return Err(job);
            }
            // Acquire: pairs with the Release of the read whose place this takes.
            match self.load.in_flight.compare_exchange_weak(
                held,
                held + 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => held = now,
            }
        }
        let slot = GkLoadSlot(self.load.clone());
        self.with_handle(|pool| {
            // Mandatory: a read the pool took runs even when the pool is dropped before it starts. The handle is
            // dropped at once, which detaches the task: the read answers its own future.
            drop(pool.spawn_mandatory(move || {
                // A read's own panic is caught inside `run`; this one is from dropping what it held (a hook in a
                // database that closed there). The thread pool would catch it too, into a handle nobody reads.
                if catch_unwind(AssertUnwindSafe(|| job.run())).is_err() {
                    log::error!("a read pool thread caught a panic after a read");
                }
                // After the read: its place frees once it has answered and let go of its database.
                drop(slot);
            }));
        });
        Ok(())
    }

    /// Runs `f` with the calling thread's own handle of the thread pool, cloned from the root on its first spawn.
    fn with_handle<R>(&self, f: impl FnOnce(&GkThreadPool) -> R) -> R {
        let mut f = Some(f);
        let mut done = None;
        let mut dead: Vec<GkTlsPoolHandle> = Vec::new();
        // `Err`: the thread is exiting, and has no locals left to keep a handle in: the root below.
        let _ = HANDLES.try_with(|cell| {
            // BRANCH: the map is borrowed already (a spawn re-entered from inside a spawn on this thread)
            let Ok(mut map) = cell.try_borrow_mut() else {
                return;
            };
            // Handles of dropped pools go first, on every thread that spawns.
            sweep_closed(&mut map, &mut dead);
            let entry = match map.entry(self.load.id) {
                // BRANCH: this thread has its handle already (the hot path)
                Entry::Occupied(entry) => entry.into_mut(),
                // BRANCH: its first spawn into this pool: a clone of its own, with a lane of its own. It cannot be
                // dropped meanwhile (it is borrowed), so it is not swept before this thread's next look.
                Entry::Vacant(entry) => entry.insert(GkTlsPoolHandle {
                    pool: self.with_root(GkThreadPool::clone),
                    load: self.load.clone(),
                }),
            };
            if let Some(f) = f.take() {
                done = Some(f(&entry.pool));
            }
        });
        // The borrow is over: dropped handles may drop what their pools still held.
        drop(dead);
        match (done, f) {
            (Some(done), _) => done,
            // BRANCH: no handle of its own: the root, for this one call
            (None, Some(f)) => self.with_root(f),
            // `f` is taken only where `done` is set.
            (None, None) => unreachable!("the spawn ran without a result"),
        }
    }

    /// Runs `f` with the root handle, which no other thread uses meanwhile.
    fn with_root<R>(&self, f: impl FnOnce(&GkThreadPool) -> R) -> R {
        let backoff = Backoff::new();
        loop {
            // BRANCH: free: this thread's until the release below
            if self
                .root
                .taken
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let _release = GkRootRelease(&self.root.taken);
                // SAFETY: the compare-exchange made this thread the root's only user until `_release` drops (see the
                // `Sync` impl of `GkRootHandle`).
                return f(unsafe { &*self.root.pool.get() });
            }
            // BRANCH: another thread is cloning its handle, which takes a moment
            backoff.snooze();
        }
    }

    /// Takes the read, waiting while the pool is full: it looks again, awake for a moment, then sleeping a little
    /// longer each time, up to a millisecond.
    ///
    /// # Panics
    /// When it would wait inside a task wrapped by `adaptif_gatotkaca_utils::gk_forbid_blocking`: the read is dropped
    /// first, which ends its future with [`GkSqliteErrorEnum::ReadNotRun`]. Use [`try_spawn`](Self::try_spawn) and
    /// overflow elsewhere there, or [`GkWhenFull::RunHere`].
    pub fn spawn_waiting(&self, job: GkReadJob) {
        let backoff = Backoff::new();
        let mut asleep = Duration::from_micros(20);
        let mut job = job;
        loop {
            match self.try_spawn(job) {
                Ok(()) => return,
                Err(back) => job = back,
            }
            // BRANCH: full, inside a task that must not block
            if gk_blocking_forbidden() {
                drop(job);
                blocking_forbidden(
                    "GkReadPool::spawn_waiting (GkWhenFull::Wait)",
                    "GkWhenFull::RunHere or a GkDbAsyncRead that overflows elsewhere",
                );
            }
            // BRANCH: awake a moment first, then asleep: no lock or condition variable on the read path
            if backoff.is_completed() {
                thread::sleep(asleep);
                asleep = (asleep * 2).min(Duration::from_millis(1));
            } else {
                backoff.snooze();
            }
        }
    }
}

impl GkDbAsyncRead for GkReadPool {
    fn spawn_read(&self, job: GkReadJob) {
        match self.when_full {
            GkWhenFull::Wait => self.spawn_waiting(job),
            GkWhenFull::RunHere => {
                if let Err(job) = self.try_spawn(job) {
                    job.run();
                }
            }
        }
    }
}

impl fmt::Debug for GkReadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkReadPool")
            .field("threads", &self.threads)
            .field("limit", &self.limit)
            .field("in_flight", &self.in_flight())
            .field("when_full", &self.when_full)
            .finish()
    }
}

impl Drop for GkReadPool {
    fn drop(&mut self) {
        // Every read was spawned mandatory, so the threads run what is queued, then exit, each after its stop hook;
        // this waits for all of that. `false`: called on one of the pool's own threads (a read held the last owner of
        // the pool), which cannot wait for itself; the threads finish and exit after this returns.
        self.root.pool.get_mut().shutdown_timeout(Duration::MAX);
        // Other threads free their handles at their next spawn or read (`sweep_closed`); this one at once. The flag
        // before the count: a thread that sees the count sees the flag.
        self.load.closed.store(true, Ordering::Release);
        CLOSED_POOLS.fetch_add(1, Ordering::Release);
        let id = self.load.id;
        let own = HANDLES
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .ok()
                    .and_then(|mut map| map.remove(&id))
            })
            .ok()
            .flatten();
        // Dropped after the borrow ended.
        drop(own);
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// Whether this thread holds a handle of the pool `id`.
    fn holds_handle(id: u64) -> bool {
        HANDLES.with(|cell| cell.borrow().contains_key(&id))
    }

    fn pool() -> GkReadPool {
        GkReadPool::new(NonZeroUsize::new(1).unwrap(), 0, GkWhenFull::Wait).unwrap()
    }

    #[test]
    fn a_thread_keeps_one_handle_per_pool_and_frees_it_when_the_pool_drops() {
        let first = pool();
        let id = first.load.id;
        first.with_handle(|_| ());
        first.with_handle(|_| ());
        assert!(holds_handle(id));
        assert_eq!(HANDLES.with(|cell| cell.borrow().len()), 1);
        // The thread that drops the pool frees its own handle at once.
        drop(first);
        assert!(!holds_handle(id));

        // Another thread's handle goes at its next spawn into any pool, or its next sweep. The pools travel between
        // the threads, so that this one drops them while the other holds handles of them.
        let (give_back, given_back) = mpsc::channel::<GkReadPool>();
        let (dropped, was_dropped) = mpsc::channel::<()>();
        let (second, third) = (pool(), pool());
        let (second_id, third_id) = (second.load.id, third.load.id);
        let other = thread::spawn(move || {
            second.with_handle(|_| ());
            give_back.send(second).unwrap();
            was_dropped.recv().unwrap();
            assert!(holds_handle(second_id), "kept until this thread looks");
            third.with_handle(|_| ());
            assert!(!holds_handle(second_id), "freed at the next spawn");
            assert!(holds_handle(third_id));
            give_back.send(third).unwrap();
            // The next one, by a sweep on its own (a thread that only reads).
            was_dropped.recv().unwrap();
            sweep_thread_pool_handles();
            assert!(!holds_handle(third_id), "freed at the next sweep");
        });
        for _ in 0..2 {
            drop(given_back.recv().unwrap());
            dropped.send(()).unwrap();
        }
        other.join().unwrap();
    }
}
