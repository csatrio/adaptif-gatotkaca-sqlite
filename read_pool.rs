//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], a fixed pool on `adaptif-gatotkaca-threadpool`'s `GkThreadPool` that implements it.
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
        atomic::{AtomicUsize, Ordering},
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
/// [`GkSqliteErrorEnum::ReadNotRun`]). Each thread that runs jobs gets a read connection of each database it reads,
/// kept until the thread exits or the database drops: long-lived threads keep them warm.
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
}

/// What the pool shares with its start hook.
struct GkReadPoolLoad {
    /// The next thread index the start hook hands out.
    next_index: AtomicUsize,
    refs: GkCount,
}

intrusive_refcount!(GkReadPoolLoad);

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
    pool: GkThreadPool,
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
        }
        .into_counted();
        // Each thread says, once its start hook has returned, whether the hook went through.
        let (started, has_started) = mpsc::channel::<bool>();
        let (start_options, stop_options) = (options.clone(), options.clone());
        let mut builder = GkThreadPool::builder()
            .core_threads(threads)
            .max_threads(threads)
            .keep_alive(None)
            .queue_capacity(queue_capacity)
            .thread_name(options.prefix())
            .on_thread_start(move || {
                let index = load.next_index.fetch_add(1, Ordering::Relaxed);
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
        Ok(Self { pool, threads })
    }

    /// How many threads the pool has.
    pub fn threads(&self) -> usize {
        self.threads
    }
}

impl GkDbAsyncRead for GkReadPool {
    /// Queues the read on the calling thread's own lane of the pool, without waiting.
    fn spawn_read(&self, job: GkReadJob) {
        // Mandatory: a read the pool took runs even when the pool is dropped before it starts. The join handle is
        // dropped at once, which detaches the task: the read answers its own future.
        drop(self.pool.spawn_mandatory(move || {
            // A read's own panic is caught inside `run`; this one is from dropping what it held (a hook in a database
            // that closed there). The thread pool would catch it too, into a handle nobody reads.
            if catch_unwind(AssertUnwindSafe(|| job.run())).is_err() {
                log::error!("a read pool thread caught a panic after a read");
            }
        }));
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
        // Every read was spawned mandatory, so the threads run what is queued, then exit, each after its stop hook;
        // this waits for all of that. It does not wait when called on one of the pool's own threads (a read held the
        // last owner of the pool), which cannot wait for itself: the threads finish and exit after this returns.
        self.pool.shutdown_timeout(Duration::MAX);
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn many_threads_spawn_on_one_pool_at_once() {
        static RAN: AtomicUsize = AtomicUsize::new(0);
        const THREADS: usize = 8;
        const SPAWNS: usize = 2_000;
        let pool = GkReadPool::new(NonZeroUsize::new(2).unwrap(), 2).unwrap();
        thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    for _ in 0..SPAWNS {
                        drop(pool.pool.spawn_mandatory(|| {
                            RAN.fetch_add(1, Ordering::Relaxed);
                        }));
                    }
                });
            }
        });
        // The drop runs every queued read, then waits for the threads.
        drop(pool);
        assert_eq!(RAN.load(Ordering::Relaxed), THREADS * SPAWNS);
    }
}
