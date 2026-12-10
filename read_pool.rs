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

use crate::{
    GkPanicError, GkSqliteDb, erased::erased_closure, error::GkSqliteErrorEnum,
    refcount::intrusive_refcount, reply::GkReplySender, thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_threadpool::{GkArc, GkCount, GkThreadPool};
use std::{
    cell::Cell,
    fmt, io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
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
/// [`GkSqliteErrorEnum::ReadNotRun`]). It may wait for room, as [`GkReadPool`] does. Each thread that runs jobs gets a
/// read connection of each database it reads, kept until the thread exits or the database drops: long-lived threads
/// keep them warm.
///
/// [`GkReadPool`] implements it. Another pool is one method, as tokio's blocking threads:
///
/// ```ignore
/// struct GkTokioReads;
///
/// impl GkDbAsyncRead for GkTokioReads {
///     fn spawn_read(&self, job: GkReadJob) {
///         drop(tokio::task::spawn_blocking(move || job.run()));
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

thread_local! {
    /// The index a pool thread's hooks are given, set by its start hook.
    static READ_THREAD_INDEX: Cell<usize> = const { Cell::new(0) };
    /// This thread's own handle of the last pool it spawned into, with its own queue lane.
    static SPAWNER: Cell<Option<GkTlsPoolHandle>> = const { Cell::new(None) };
}

/// What the pool shares with its start hook and with the threads' handles of it.
struct GkReadPoolLoad {
    /// The next thread index the start hook hands out.
    next_index: AtomicUsize,
    refs: GkCount,
    /// The pool was dropped: a thread's handle of it is freed at the thread's next use of the crate.
    closed: AtomicBool,
}

intrusive_refcount!(GkReadPoolLoad);

/// One thread's clone of one pool's handle.
struct GkTlsPoolHandle {
    pool: GkThreadPool,
    /// Which pool it is, and whether it was dropped.
    load: GkArc<GkReadPoolLoad>,
}

/// Frees this thread's handle if its pool was dropped. The database calls it on every read, so a thread that no
/// longer spawns reads gives it back too.
#[inline]
pub(crate) fn sweep_thread_pool_handles() {
    // `Err`: the thread is exiting, and its handle drops with its locals.
    let stale = SPAWNER
        .try_with(|cell| match cell.take() {
            Some(mine) if !mine.load.closed.load(Ordering::Acquire) => {
                cell.set(Some(mine));
                None
            }
            stale => stale,
        })
        .ok()
        .flatten();
    drop(stale);
}

/// The pool's own handle, which every spawning thread clones its own from. It is only cloned, never spawned on.
struct GkRootHandle(GkThreadPool);

// SAFETY: `GkThreadPool` is `Send`; it is `!Sync` because of its queue lane, which `spawn` sets up and pushes to. Shared,
// this handle is only ever cloned (`GkReadPool::spawn`), and in adaptif-gatotkaca-threadpool 0.1.0 `clone` touches
// atomics alone (the handle count and the `GkArc` of the pool), never the lane: so any number of threads may clone it at
// once. Its other use, `shutdown_timeout`, is through `&mut` in the pool's drop. The test
// `many_threads_clone_the_root_at_once` fails if a threadpool upgrade breaks that.
unsafe impl Sync for GkRootHandle {}

/// A pool of threads for reads, the default [`GkDbAsyncRead`], on `adaptif-gatotkaca-threadpool`'s `GkThreadPool`: a
/// fixed set of threads that take reads from per-producer lock-free rings.
///
/// [`spawn_read`](GkDbAsyncRead::spawn_read) never waits: the read waits in the pool's queue for a free thread, and the
/// caller awaits its future. Any free thread takes the oldest read of a producer's lane. How the threads wait for work
/// is the thread pool's, set through its builder.
///
/// The pool does not hold the databases: a read holds its own. Dropping the pool lets its threads finish every read it
/// took, then waits for them to exit; the threads' read connections close as they do. (Dropped by a read on one of its
/// own threads, it does not wait: the threads finish and exit after the drop returns.)
pub struct GkReadPool {
    root: GkRootHandle,
    load: GkArc<GkReadPoolLoad>,
    threads: usize,
}

impl GkReadPool {
    /// Starts `threads` threads named `gk-read-{n}`. `queue_capacity` is the room each spawning thread's queue starts
    /// with (the thread pool's `queue_capacity`, rounded up to a power of two, 2 to 65536); a burst beyond it doubles
    /// that queue, which keeps its largest size until the pool drops.
    ///
    /// # Errors
    /// The operating system would not start a thread: those started are stopped again.
    pub fn new(threads: NonZeroUsize, queue_capacity: usize) -> io::Result<Self> {
        Self::with_options(
            threads,
            queue_capacity,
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
        queue_capacity: usize,
        options: &GkThreadOptions,
    ) -> io::Result<Self> {
        let threads = threads.get();
        let load = GkReadPoolLoad {
            next_index: AtomicUsize::new(0),
            refs: GkCount::new(),
            closed: AtomicBool::new(false),
        }
        .into_counted();
        // Each thread says, once its start hook has returned, whether the hook went through.
        let (started, has_started) = mpsc::channel::<bool>();
        let (start_load, start_options, stop_options) =
            (load.clone(), options.clone(), options.clone());
        let mut builder = GkThreadPool::builder()
            .core_threads(threads)
            .max_threads(threads)
            .keep_alive(None)
            .queue_capacity(queue_capacity)
            .thread_name(options.prefix())
            .on_thread_start(move || {
                let index = start_load.next_index.fetch_add(1, Ordering::Relaxed);
                READ_THREAD_INDEX.with(|cell| cell.set(index));
                let went_through =
                    catch_unwind(AssertUnwindSafe(|| start_options.run_on_start(index))).is_ok();
                // BRANCH: the hook panicked: construction fails (the thread pool would only report it and go on)
                if !went_through {
                    log::error!("the on_start hook of read pool thread {index} panicked");
                }
                // `Err`: construction is over and stopped listening; a thread the pool starts later (after the system
                // refused one) has nobody to tell, and its hook's panic is in the log above.
                let _ = started.send(went_through);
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
        // Every thread through its start hook, so a hook's panic fails construction. The channel's `recv` does the
        // waiting. `Err` cannot come while the pool lives (its hook holds the sender); taken as a failed start.
        let went_through = (0..threads).all(|_| has_started.recv().unwrap_or(false));
        // BRANCH: a start hook panicked: stop the threads again
        if !went_through {
            pool.shutdown_timeout(Duration::MAX);
            return Err(io::Error::other(
                "a read pool thread's on_start hook panicked",
            ));
        }
        Ok(Self {
            root: GkRootHandle(pool),
            load,
            threads,
        })
    }

    /// How many threads the pool has.
    pub fn threads(&self) -> usize {
        self.threads
    }

    /// Queues `task` on the calling thread's own handle of the pool, cloned from the root on its first spawn.
    fn spawn(&self, task: impl FnOnce() + Send + 'static) {
        // `Err` (the thread is exiting) or empty (its first spawn, or one re-entered inside a spawn): a clone.
        let mine = SPAWNER.try_with(Cell::take).ok().flatten();
        let (mine, other) = match mine {
            // BRANCH: this thread's handle of this pool (the hot path)
            Some(mine) if GkArc::ptr_eq(&mine.load, &self.load) => (mine, None),
            other => (
                GkTlsPoolHandle {
                    pool: self.root.0.clone(),
                    load: self.load.clone(),
                },
                other,
            ),
        };
        // Mandatory: a read the pool took runs even when the pool is dropped before it starts. The join handle is
        // dropped at once, which detaches the task: the read answers its own future.
        drop(mine.pool.spawn_mandatory(task));
        // `Err`: the thread is exiting, and the handle drops here. `displaced`: one a re-entered spawn put there.
        let displaced = SPAWNER
            .try_with(move |cell| cell.replace(Some(mine)))
            .ok()
            .flatten();
        // A handle of another pool goes: a thread keeps one handle.
        drop((other, displaced));
    }
}

impl GkDbAsyncRead for GkReadPool {
    /// Queues the read on the calling thread's own lane of the pool, without waiting.
    fn spawn_read(&self, job: GkReadJob) {
        self.spawn(move || {
            // A read's own panic is caught inside `run`; this one is from dropping what it held (a hook in a database
            // that closed there). The thread pool would catch it too, into a handle nobody reads.
            if catch_unwind(AssertUnwindSafe(|| job.run())).is_err() {
                log::error!("a read pool thread caught a panic after a read");
            }
        });
    }
}

impl fmt::Debug for GkReadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkReadPool")
            .field("threads", &self.threads)
            .finish()
    }
}

impl Drop for GkReadPool {
    fn drop(&mut self) {
        // The threads' handles keep the thread pool's count up, so this shuts it down itself. Every read was spawned
        // mandatory, so the threads run what is queued, then exit, each after its stop hook; this waits for all of
        // that. `false`: called on one of the pool's own threads (a read held the last owner of the pool), which
        // cannot wait for itself; the threads finish and exit after this returns.
        self.root.0.shutdown_timeout(Duration::MAX);
        // Other threads free their handles at their next spawn or read; this one at once.
        self.load.closed.store(true, Ordering::Release);
        sweep_thread_pool_handles();
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    /// Which pool this thread holds a handle of, if any.
    fn held() -> Option<*const GkReadPoolLoad> {
        SPAWNER.with(|cell| {
            let mine = cell.take();
            let held = mine.as_ref().map(|mine| GkArc::as_ptr(&mine.load));
            cell.set(mine);
            held
        })
    }

    fn pool() -> GkReadPool {
        GkReadPool::new(NonZeroUsize::new(1).unwrap(), 2).unwrap()
    }

    #[test]
    fn a_thread_keeps_one_handle_and_frees_it_when_its_pool_drops() {
        let first = pool();
        let first_load = GkArc::as_ptr(&first.load);
        first.spawn(|| ());
        first.spawn(|| ());
        assert_eq!(held(), Some(first_load));
        // The thread that drops the pool frees its own handle at once.
        drop(first);
        assert_eq!(held(), None);

        // Another thread's handle goes at its next spawn into another pool, or its next read. The pools travel
        // between the threads, so that this one drops them while the other holds handles of them.
        let (give_back, given_back) = mpsc::channel::<GkReadPool>();
        let (dropped, was_dropped) = mpsc::channel::<()>();
        let (second, third) = (pool(), pool());
        // Addresses, to compare on the other thread.
        let second_load = GkArc::as_ptr(&second.load) as usize;
        let third_load = GkArc::as_ptr(&third.load) as usize;
        let other = thread::spawn(move || {
            let held = || held().map(|load| load as usize);
            second.spawn(|| ());
            give_back.send(second).unwrap();
            was_dropped.recv().unwrap();
            assert_eq!(held(), Some(second_load), "kept until this thread looks");
            third.spawn(|| ());
            assert_eq!(held(), Some(third_load), "replaced at the next spawn");
            give_back.send(third).unwrap();
            // The next one, by a sweep on its own (a thread that only reads).
            was_dropped.recv().unwrap();
            sweep_thread_pool_handles();
            assert_eq!(held(), None, "freed at the next sweep");
        });
        for _ in 0..2 {
            drop(given_back.recv().unwrap());
            dropped.send(()).unwrap();
        }
        other.join().unwrap();
    }

    #[test]
    fn many_threads_clone_the_root_at_once() {
        static RAN: AtomicUsize = AtomicUsize::new(0);
        const THREADS: usize = 8;
        const SPAWNS: usize = 2_000;
        let pool = GkReadPool::new(NonZeroUsize::new(2).unwrap(), 2).unwrap();
        thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    // Clones of the root, all threads at once; then spawns, each on the thread's own clone.
                    for _ in 0..SPAWNS {
                        drop(pool.root.0.clone());
                    }
                    for _ in 0..SPAWNS {
                        pool.spawn(|| {
                            RAN.fetch_add(1, Ordering::Relaxed);
                        });
                    }
                });
            }
        });
        // The drop runs every queued read, then waits for the threads.
        drop(pool);
        assert_eq!(RAN.load(Ordering::Relaxed), THREADS * SPAWNS);
    }
}
