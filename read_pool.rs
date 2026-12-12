//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], the implementation over `adaptif-gatotkaca-threadpool`'s `BlockingExecutor` interface (its own
//! `GkThreadPool` by default).
//!
//! `read` and the `*_async` reads run on the calling thread, each with its own read connection. On an async runtime
//! that stalls a worker thread for the length of the read, and opens a connection on every thread that reads. The
//! `*_on` methods (`read_on`, `query_row_on`, ...) hand the read to a [`GkDbAsyncRead`] instead, and return a future of
//! its result: only the pool's threads read, so their number bounds the read connections.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{spin::pool_window, thread_options::GkThreadOptions};
use adaptif_gatotkaca_threadpool::{BlockingExecutor, GkThreadPool};
use std::{fmt, future::Future, io, num::NonZeroUsize, time::Duration};

// ============================================================================
// Trait Definition
// ============================================================================

/// Where reads go to run: a thread pool, an async runtime's blocking pool, or both.
///
/// `spawn_read` takes `read` when it is called, not when its future is first polled, and runs it once on some thread,
/// or drops it. The future gives what `read` returned, or `None` if it was not run (the read's future then ends with
/// [`GkSqliteErrorEnum::ReadNotRun`](crate::GkSqliteErrorEnum::ReadNotRun)). Dropping the future does not take the
/// read back. `read` catches its own panics.
///
/// Each thread that runs reads gets a read connection of each database it reads, kept until the thread exits or the
/// database drops: long-lived threads keep them warm.
///
/// [`GkReadPool`] implements it. Another pool is one method, as tokio's blocking threads:
///
/// ```ignore
/// struct GkTokioReads;
///
/// impl GkDbAsyncRead for GkTokioReads {
///     fn spawn_read<R: Send + 'static>(
///         &self,
///         read: impl FnOnce() -> R + Send + 'static,
///     ) -> impl Future<Output = Option<R>> + Send + 'static {
///         let task = tokio::task::spawn_blocking(read);
///         async move { task.await.ok() }
///     }
/// }
/// ```
pub trait GkDbAsyncRead {
    /// Takes the read, to run it once on a thread of its choosing.
    fn spawn_read<R: Send + 'static>(
        &self,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> impl Future<Output = Option<R>> + Send + 'static;
}

impl<P: GkDbAsyncRead> GkDbAsyncRead for &P {
    fn spawn_read<R: Send + 'static>(
        &self,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> impl Future<Output = Option<R>> + Send + 'static {
        (**self).spawn_read(read)
    }
}

// ============================================================================
// Pool Definition
// ============================================================================

/// The default [`GkDbAsyncRead`], over any [`BlockingExecutor`] (`adaptif-gatotkaca-threadpool`'s interface of a
/// blocking pool). The executor is the crate's own [`GkThreadPool`] (the default type, built by [`new`](Self::new),
/// [`with_options`](Self::with_options) or [`builder`](Self::builder)): threads that take reads from per-producer
/// lock-free rings. Or it is one the application brings, also for other work: [`with_pool`](Self::with_pool) takes
/// anything that implements the interface, and [`get_threadpool`](Self::get_threadpool) hands it out as that type.
///
/// [`spawn_read`](GkDbAsyncRead::spawn_read) never waits: the read waits in the executor's queue for a free thread, and
/// the caller awaits its future. Reads are spawned mandatory: an executor that can, runs them even when it shuts down
/// before they start.
///
/// The pool does not hold the databases: a read holds its own. Who shuts the executor down is the executor's own rule
/// (for [`GkThreadPool`]: its owner, the handle `new` or `build` returned, and no clone). A pool this crate built
/// shuts its threads down when dropped, and the drop waits for them: they finish every read they took, then exit,
/// closing their read connections. (Dropped by a read on one of its own threads, it does not wait.) A pool given to
/// [`with_pool`](Self::with_pool) is dropped as the executor is: the interface has no shutdown to call, so the drop
/// of an owner begins it and does not wait for the threads.
pub struct GkReadPool<E: BlockingExecutor = GkThreadPool> {
    pool: E,
    /// Shuts down and waits, for a pool this crate built; the interface has no such call, so `with_pool` has none.
    finish: Option<fn(&E)>,
}

impl<E: BlockingExecutor> GkReadPool<E> {
    /// Reads on `pool`, any [`BlockingExecutor`]: the crate's [`GkThreadPool`], or an adapter over another engine
    /// such as tokio's `spawn_blocking`. For a [`GkThreadPool`], give a clone to keep it the application's (dropping
    /// this leaves it running), or the owner to hand it over (dropping this begins its shutdown, for every handle).
    /// Reads it takes run even if it is shut down while they are queued, when the executor keeps that promise of
    /// `spawn_mandatory`. Reads handed to a shut-down executor end with
    /// [`GkSqliteErrorEnum::ReadNotRun`](crate::GkSqliteErrorEnum::ReadNotRun). How many threads read, and so how many
    /// read connections each database gets, is the executor's own setting: threads that exit when idle
    /// (`keep_alive`) close their connections and open new ones when they come back.
    pub fn with_pool(pool: E) -> Self {
        Self { pool, finish: None }
    }

    /// The executor the reads run on, as the interface: to share it with other work, spawn on it, or ask whether it
    /// is shut down. For a [`GkThreadPool`] it is the pool itself, to clone or to read the stats of.
    pub fn get_threadpool(&self) -> &E {
        &self.pool
    }
}

impl GkReadPool<GkThreadPool> {
    /// A pool with its own `threads` threads named `gk-read-{n}`. `queue_capacity` is the room each spawning thread's
    /// queue starts with (the thread pool's `queue_capacity`, rounded up to a power of two, 2 to 65536); a burst
    /// beyond it doubles that queue, which keeps its largest size until the pool drops.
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

    /// [`new`](Self::new), with the threads' name prefix (threads are named `"{prefix}-{n}"`) and stack size from
    /// `options`.
    ///
    /// # Errors
    /// As [`new`](Self::new), and when the name holds a NUL byte.
    pub fn with_options(
        threads: NonZeroUsize,
        queue_capacity: usize,
        options: &GkThreadOptions,
    ) -> io::Result<Self> {
        let threads = threads.get();
        let mut builder = GkThreadPool::builder()
            .core_threads(threads)
            .max_threads(threads)
            .keep_alive(None)
            .spin(pool_window())
            .queue_capacity(queue_capacity)
            .thread_name(options.prefix());
        // BRANCH: a stack size was configured
        if let Some(bytes) = options.stack_size_bytes() {
            builder = builder.stack_size(bytes);
        }
        Ok(Self {
            pool: builder.build()?,
            finish: Some(finish_own_pool),
        })
    }

    /// How many threads the thread pool has now.
    pub fn threads(&self) -> usize {
        self.pool.stats().threads
    }
}

impl GkReadPool {
    /// A builder: the crate's own threads by default, or an executor of the application's through
    /// [`with_pool`](GkReadPoolBuilder::with_pool).
    pub fn builder() -> GkReadPoolBuilder {
        GkReadPoolBuilder::default()
    }
}

/// Shuts the pool down and waits for its threads. Does nothing unless this holds the pool's owner. Every read was
/// spawned mandatory, so the threads run what is queued, then exit. It does not wait when called on one of the pool's
/// own threads (a read held the last owner of the pool), which cannot wait for itself: the threads finish and exit
/// after this returns.
fn finish_own_pool(pool: &GkThreadPool) {
    pool.shutdown_timeout(Duration::MAX);
}

// ============================================================================
// Builder Definition
// ============================================================================

/// [`GkReadPoolBuilder`]'s state while the pool is the crate's own: the threads' settings.
#[derive(Debug, Clone)]
pub struct GkOwnThreads {
    options: GkThreadOptions,
    threads: NonZeroUsize,
    queue_capacity: usize,
}

/// [`GkReadPoolBuilder`]'s state once [`with_pool`](GkReadPoolBuilder::with_pool) gave it an executor.
#[derive(Debug, Clone)]
pub struct GkGivenPool<E>(E);

/// Builds a [`GkReadPool`]. Without [`with_pool`](Self::with_pool) the crate starts its own [`GkThreadPool`]
/// ([`threads`](Self::threads), [`queue_capacity`](Self::queue_capacity), [`options`](Self::options)); with it the
/// pool is the given [`BlockingExecutor`] and those settings, which are the executor's own, are no longer offered.
#[derive(Debug, Clone)]
pub struct GkReadPoolBuilder<S = GkOwnThreads> {
    state: S,
}

impl Default for GkReadPoolBuilder {
    fn default() -> Self {
        Self {
            state: GkOwnThreads {
                options: GkThreadOptions::default().named("gk-read"),
                threads: NonZeroUsize::MIN,
                queue_capacity: 64,
            },
        }
    }
}

impl GkReadPoolBuilder {
    /// How many threads read (default 1).
    #[must_use]
    pub fn threads(mut self, threads: NonZeroUsize) -> Self {
        self.state.threads = threads;
        self
    }

    /// The room each spawning thread's queue starts with, as [`GkReadPool::new`] (default 64).
    #[must_use]
    pub fn queue_capacity(mut self, queue_capacity: usize) -> Self {
        self.state.queue_capacity = queue_capacity;
        self
    }

    /// The threads' name prefix and stack size.
    #[must_use]
    pub fn options(mut self, options: GkThreadOptions) -> Self {
        self.state.options = options;
        self
    }

    /// Reads on `pool`, any [`BlockingExecutor`], instead of threads of the crate's own. See
    /// [`GkReadPool::with_pool`].
    #[must_use]
    pub fn with_pool<E: BlockingExecutor>(self, pool: E) -> GkReadPoolBuilder<GkGivenPool<E>> {
        GkReadPoolBuilder {
            state: GkGivenPool(pool),
        }
    }

    /// Starts the threads.
    ///
    /// # Errors
    /// As [`GkReadPool::with_options`].
    pub fn build(self) -> io::Result<GkReadPool> {
        let state = self.state;
        GkReadPool::with_options(state.threads, state.queue_capacity, &state.options)
    }
}

impl<E: BlockingExecutor> GkReadPoolBuilder<GkGivenPool<E>> {
    /// The read pool over the given executor.
    pub fn build(self) -> GkReadPool<E> {
        GkReadPool::with_pool(self.state.0)
    }
}

// ============================================================================
// Trait Implementation
// ============================================================================

impl<E: BlockingExecutor + 'static> GkDbAsyncRead for GkReadPool<E> {
    /// Queues the read on the executor, without waiting.
    fn spawn_read<R: Send + 'static>(
        &self,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> impl Future<Output = Option<R>> + Send + 'static {
        // Mandatory: a read the pool took runs even when the pool is dropped before it starts.
        let task = self.pool.spawn_mandatory(read);
        // `Err`: cancelled, or a panic, which a read of the crate's catches itself.
        async move { task.await.ok() }
    }
}

impl<E: BlockingExecutor> fmt::Debug for GkReadPool<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkReadPool")
            .field("is_shutdown", &self.pool.is_shutdown())
            .finish()
    }
}

impl<E: BlockingExecutor> Drop for GkReadPool<E> {
    fn drop(&mut self) {
        // BRANCH: a pool this crate built shuts down and waits; a given one is left to its own drop
        if let Some(finish) = self.finish {
            finish(&self.pool);
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        thread,
    };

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
