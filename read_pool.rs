//! Reads on threads of the application's choosing: [`GkDbAsyncRead`], what a pool implements to take them, and
//! [`GkReadPool`], the implementation over any [`BlockingExecutor`] (`adaptif-gatotkaca-threadpool-interface`).
//!
//! `read` and the `*_async` reads run on the calling thread, each with its own read connection. On an async runtime
//! that stalls a worker thread for the length of the read, and opens a connection on every thread that reads. The
//! `*_on` methods (`read_on`, `query_row_on`, ...) hand the read to a [`GkDbAsyncRead`] instead, and return a future of
//! its result: only the pool's threads read, so their number bounds the read connections.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::constants;
use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;
use std::{fmt, future::Future};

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

/// The ready-made [`GkDbAsyncRead`], over any [`BlockingExecutor`] (`adaptif-gatotkaca-threadpool-interface`'s trait of
/// a blocking pool). The application brings the executor, which it may use for other work too:
/// `adaptif-gatotkaca-threadpool`'s `GkThreadPool`, or an adapter over another engine such as tokio's
/// `spawn_blocking`. This crate builds no threads for it.
///
/// [`spawn_read`](GkDbAsyncRead::spawn_read) never waits for a read to run: the read is handed to the executor, and the
/// caller awaits its future. Reads are spawned mandatory: an executor that can, runs them even when it shuts down
/// before they start.
///
/// The pool does not hold the databases: a read holds its own. Who shuts the executor down is the executor's own rule.
/// Dropping the pool drops the executor it holds, and does no more: the interface has no call to shut one down or to
/// wait for it.
pub struct GkReadPool<E: BlockingExecutor> {
    pool: E,
}

impl<E: BlockingExecutor> GkReadPool<E> {
    /// Reads on `pool`. Give a clone or a reference to keep the executor the application's. Reads it takes run even if
    /// it is shut down while they are queued, when the executor keeps that promise of `spawn_mandatory`. Reads handed
    /// to a shut-down executor that does not run them end with
    /// [`GkSqliteErrorEnum::ReadNotRun`](crate::GkSqliteErrorEnum::ReadNotRun). How many threads read, and so how many
    /// read connections each database gets, is the executor's own setting: threads that exit when idle close their
    /// connections and open new ones when they come back.
    pub fn with_pool(pool: E) -> Self {
        Self { pool }
    }

    /// The executor the reads run on: to share it with other work, spawn on it, or ask whether it is shut down.
    pub fn get_threadpool(&self) -> &E {
        &self.pool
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
        f.debug_struct(constants::GK_READ_POOL)
            .field(constants::IS_SHUTDOWN, &self.pool.is_shutdown())
            .finish()
    }
}
