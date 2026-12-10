//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], the implementation on `adaptif-gatotkaca-threadpool`'s `GkThreadPool`.
//!
//! `read` and the `*_async` reads run on the calling thread, each with its own read connection. On an async runtime
//! that stalls a worker thread for the length of the read, and opens a connection on every thread that reads. The
//! `*_on` methods (`read_on`, `query_row_on`, ...) hand the read to a [`GkDbAsyncRead`] instead, and return a future of
//! its result: only the pool's threads read, so their number bounds the read connections.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{spin::pool_window, thread_options::GkThreadOptions};
use adaptif_gatotkaca_threadpool::GkThreadPool;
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

/// The default [`GkDbAsyncRead`], on `adaptif-gatotkaca-threadpool`'s `GkThreadPool`: threads that take reads from
/// per-producer lock-free rings. The thread pool is its own ([`new`](Self::new)) or one the application also uses for
/// other work ([`from_threadpool`](Self::from_threadpool)); [`get_threadpool`](Self::get_threadpool) hands it out.
/// Another executor implements [`GkDbAsyncRead`] itself.
///
/// [`spawn_read`](GkDbAsyncRead::spawn_read) never waits: the read waits in the pool's queue for a free thread, and the
/// caller awaits its future. Any free thread takes the oldest read of a producer's lane.
///
/// The pool does not hold the databases: a read holds its own. Dropping a `GkReadPool` that made its thread pool lets
/// the threads finish every read they took, then waits for them to exit; their read connections close as they do. That
/// shuts the thread pool down for every handle of it. (Dropped by a read on one of its own threads, it does not wait:
/// the threads finish and exit after the drop returns.) A `GkReadPool` given its thread pool leaves it running.
pub struct GkReadPool {
    pool: GkThreadPool,
    /// `true`: this made the thread pool, and shuts it down when dropped. `false`: the application's pool, which is
    /// never shut down here.
    is_my_pool: bool,
}

impl GkReadPool {
    /// Reads on `pool`, which the application keeps using as it likes: dropping this does not shut it down. Reads it
    /// takes run even if it is shut down while they are queued. Once its threads have exited, reads handed to it end
    /// with [`GkSqliteErrorEnum::ReadNotRun`](crate::GkSqliteErrorEnum::ReadNotRun); one handed over while they are
    /// still on their way out may run. How many threads read, and so how many
    /// read connections each database gets, is the pool's own setting: threads that exit when idle
    /// (`keep_alive`) close their connections and open new ones when they come back.
    pub fn from_threadpool(pool: GkThreadPool) -> Self {
        Self {
            pool,
            is_my_pool: false,
        }
    }

    /// The thread pool the reads run on, to share it with other work: clone it, or spawn on it.
    pub fn get_threadpool(&self) -> &GkThreadPool {
        &self.pool
    }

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
            is_my_pool: true,
        })
    }

    /// How many threads the thread pool has now.
    pub fn threads(&self) -> usize {
        self.pool.stats().threads
    }
}

impl GkDbAsyncRead for GkReadPool {
    /// Queues the read on the calling thread's own lane of the pool, without waiting.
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

impl fmt::Debug for GkReadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkReadPool")
            .field("threads", &self.threads())
            .finish()
    }
}

impl Drop for GkReadPool {
    fn drop(&mut self) {
        // BRANCH: a pool the application gave is the application's to shut down
        if !self.is_my_pool {
            return;
        }
        // Every read was spawned mandatory, so the threads run what is queued, then exit; this waits for all of that.
        // It does not wait when called on one of the pool's own threads (a read held the last owner of the pool),
        // which cannot wait for itself: the threads finish and exit after this returns.
        self.pool.shutdown_timeout(Duration::MAX);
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
