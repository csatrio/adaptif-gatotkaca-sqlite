//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], a bounded pool of plain `std` threads that implements it.
//!
//! `read` and the `*_async` reads run on the calling thread, each with its own read connection. On an async runtime
//! that stalls a worker thread for the length of the read, and opens a connection on every thread that reads. The
//! `*_on` methods (`read_on`, `query_row_on`, ...) hand the read to a [`GkDbAsyncRead`] instead, as a [`GkReadJob`],
//! and return a future of its result: only the pool's threads read, so their number bounds the read connections.
//!
//! The job is one concrete type, whatever closure it carries (made by `erased_closure!`), so the trait has no generic
//! method and no trait object is needed anywhere: a pool keeps jobs in a channel of `GkReadJob`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkPanicError, GkSqliteDb, erased::erased_closure, error::GkSqliteErrorEnum,
    reply::GkReplySender, thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_utils::GkRefCounted;
use std::{
    fmt, io,
    num::NonZeroUsize,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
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
        db: GkRefCounted<GkSqliteDb>,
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

/// What a [`GkReadPool`] does with a read when every thread's queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum GkWhenFull {
    /// Blocks the calling thread until a queue has room. On an async runtime that stalls the task's worker thread:
    /// implement [`GkDbAsyncRead`] yourself to overflow elsewhere.
    Wait,
    /// Runs the read on the calling thread, as `read` would, with that thread's own read connection.
    RunHere,
}

/// One thread of the pool.
struct GkReadWorker {
    /// `None` once the pool is dropping.
    thread: Option<JoinHandle<()>>,
    /// `None` once the pool is dropping: the thread ends when its queue is empty.
    queue: Option<SyncSender<GkReadJob>>,
}

/// A bounded pool of `std` threads for reads, the default [`GkDbAsyncRead`].
///
/// Each thread has a queue of its own (`std::sync::mpsc::sync_channel`) of `queue_per_thread` reads; a read goes to
/// the next thread in turn whose queue has room. When none has, [`GkWhenFull`] says what happens, or
/// [`try_spawn`](Self::try_spawn) gives the read back. A queue of 0 takes a read only when its thread is idle.
///
/// The pool does not hold the databases: a read holds its own. Dropping the pool lets each thread finish the reads
/// queued for it, then joins it; the threads' read connections close as they exit. (Dropped by a read on one of its
/// own threads, it joins the others; that one finishes its queue after the drop returns.)
pub struct GkReadPool {
    workers: Box<[GkReadWorker]>,
    /// The thread the next read tries first.
    next: AtomicUsize,
    when_full: GkWhenFull,
}

impl GkReadPool {
    /// Starts `threads` threads named `gk-read-{index}`, each with a queue of `queue_per_thread` reads.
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

    /// [`new`](Self::new), with the threads' names, stack size and hooks from `options`.
    ///
    /// # Errors
    /// As [`new`](Self::new).
    pub fn with_options(
        threads: NonZeroUsize,
        queue_per_thread: usize,
        when_full: GkWhenFull,
        options: &GkThreadOptions,
    ) -> io::Result<Self> {
        let mut workers = Vec::with_capacity(threads.get());
        for index in 0..threads.get() {
            let (queue, jobs) = mpsc::sync_channel::<GkReadJob>(queue_per_thread);
            // Says the thread is ready: after `on_start`, which may panic and end it.
            let (ready, is_ready) = mpsc::sync_channel::<()>(1);
            let spawned = options.spawn_thread(index, move || {
                // `Err`: `with_options` stopped waiting; the queue says whether to go on.
                let _ = ready.send(());
                // Ends when the pool drops its sender and the queue is empty.
                while let Ok(job) = jobs.recv() {
                    // A read's own panic is caught inside `run`; this one is from dropping what it held (a hook in a
                    // database that closed there): the thread goes on, so the pool keeps its size.
                    if catch_unwind(AssertUnwindSafe(|| job.run())).is_err() {
                        log::error!("a read pool thread caught a panic after a read");
                    }
                }
            });
            let started = spawned.and_then(|thread| match is_ready.recv() {
                Ok(()) => Ok(thread),
                // BRANCH: the thread ended before it was ready: `on_start` panicked
                Err(_) => {
                    let _ = thread.join();
                    Err(io::Error::other(
                        "a read pool thread's on_start hook panicked",
                    ))
                }
            });
            match started {
                Ok(thread) => workers.push(GkReadWorker {
                    thread: Some(thread),
                    queue: Some(queue),
                }),
                // BRANCH: the threads started so far are stopped and joined by the pool's drop
                Err(e) => {
                    drop(Self {
                        workers: workers.into_boxed_slice(),
                        next: AtomicUsize::new(0),
                        when_full,
                    });
                    return Err(e);
                }
            }
        }
        Ok(Self {
            workers: workers.into_boxed_slice(),
            next: AtomicUsize::new(0),
            when_full,
        })
    }

    /// How many threads the pool has.
    pub fn threads(&self) -> usize {
        self.workers.len()
    }

    /// Queues the read on the next thread whose queue has room, without waiting. `Err(job)`: every queue is full (or
    /// every thread is gone), and the read is the caller's again.
    pub fn try_spawn(&self, job: GkReadJob) -> Result<(), GkReadJob> {
        self.try_queue(job).map_err(|(job, _)| job)
    }

    /// [`try_spawn`](Self::try_spawn), which also says, when it fails, whether some thread is still there to wait for.
    fn try_queue(&self, job: GkReadJob) -> Result<(), (GkReadJob, bool)> {
        let threads = self.workers.len();
        // Wraps after `usize::MAX` reads, which only moves where the turn starts.
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        let mut job = job;
        let mut alive = false;
        for offset in 0..threads {
            let Some(queue) = &self.workers[first.wrapping_add(offset) % threads].queue else {
                continue;
            };
            match queue.try_send(job) {
                Ok(()) => return Ok(()),
                // BRANCH: full: the next one, and this one is worth waiting for
                Err(TrySendError::Full(back)) => {
                    alive = true;
                    job = back;
                }
                // BRANCH: its thread is gone: the next one
                Err(TrySendError::Disconnected(back)) => job = back,
            }
        }
        Err((job, alive))
    }

    /// Queues the read, waiting until any thread's queue has room when every one is full: it looks again, awake for a
    /// moment, then sleeping a little longer each time, up to a millisecond. A read no thread can take any more is
    /// dropped, and its future ends with [`GkSqliteErrorEnum::ReadNotRun`].
    pub fn spawn_waiting(&self, job: GkReadJob) {
        let backoff = crossbeam_utils::Backoff::new();
        let mut asleep = Duration::from_micros(20);
        let mut job = job;
        loop {
            match self.try_queue(job) {
                Ok(()) => return,
                // BRANCH: every thread is gone: dropped, which answers its future
                Err((_, false)) => return,
                Err((back, true)) => job = back,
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
            .field("threads", &self.workers.len())
            .field("when_full", &self.when_full)
            .finish()
    }
}

impl Drop for GkReadPool {
    fn drop(&mut self) {
        // Every queue first: the threads drain theirs at once, not one after another.
        for worker in &mut self.workers {
            worker.queue = None;
        }
        let me = thread::current().id();
        for worker in &mut self.workers {
            let Some(thread) = worker.thread.take() else {
                continue;
            };
            // BRANCH: dropped by one of its own threads (a read held the last owner of the pool): that thread ends by
            // itself once this returns; joining it here would wait for ever
            if thread.thread().id() == me {
                continue;
            }
            // `Err`: the thread panicked outside a read (a hook): nothing is left to clean up.
            if thread.join().is_err() {
                log::error!("a read pool thread panicked");
            }
        }
    }
}
