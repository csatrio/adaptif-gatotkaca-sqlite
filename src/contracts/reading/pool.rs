//! Reading on a pool of threads.

// ============================================================================
// Import Definition
// ============================================================================

use crate::BlockingExecutor;
use std::future::Future;

// ============================================================================
// Type Definition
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
    pub(crate) pool: E,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Where reads go to run: a thread pool, an async runtime's blocking pool, or both.
///
/// `spawn_read` takes `read` when it is called, not when its future is first polled, and runs it once on some thread,
/// or drops it. The future gives what `read` returned, or `None` if it was not run (the read's future then ends with
/// [`READ_NOT_RUN`](GkSqliteErrorCode::READ_NOT_RUN.error())). Dropping the future does not take the
/// read back. `read` catches its own panics.
///
/// Each thread that runs reads gets a read connection of each database it reads, kept until the thread exits or the
/// database drops: long-lived threads keep them warm.
///
/// [`GkReadPool`](crate::GkReadPool) implements it. Another pool is one method, as tokio's blocking threads:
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

/// A read pool over an executor of the application's.
pub trait GkPooling: GkDbAsyncRead {
    /// The executor the reads run on.
    type Executor: BlockingExecutor;

    /// Reads on `pool`. Give a clone or a reference to keep the executor the application's. Reads it takes run even if
    /// it is shut down while they are queued, when the executor keeps that promise of `spawn_mandatory`. Reads handed
    /// to a shut-down executor that does not run them end with
    /// [`READ_NOT_RUN`](GkSqliteErrorCode::READ_NOT_RUN.error()). How many threads read, and so how many
    /// read connections each database gets, is the executor's own setting: threads that exit when idle close their
    /// connections and open new ones when they come back.
    fn with_pool(pool: Self::Executor) -> Self;

    /// The executor the reads run on: to share it with other work, spawn on it, or ask whether it is shut down.
    fn get_threadpool(&self) -> &Self::Executor;
}
