// ============================================================================
// Import Definition
// ============================================================================

use crate::erased::erased_closure;
use adaptif_gatotkaca_threadpool::GkArc;
use std::fmt;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

// ============================================================================
// Thread Options Definition
// ============================================================================

erased_closure!(
    /// A hook called on a new thread with the thread's index.
    struct GkThreadHook: Fn(index: usize)
);

/// How the writer thread is created: name, stack size and start/stop hooks. The writer has index 0.
///
/// The hooks are how an application pins the thread to a CPU core, sets a priority or registers the thread with a
/// profiler, without this crate depending on an affinity library: `on_start` runs on the new thread before its work,
/// `on_stop` on the same thread after it (also when the work panics).
///
/// ```text
/// use adaptif_gatotkaca_sqlite::thread_options::GkThreadOptions;
/// let options = GkThreadOptions::default()
///     .named("my-writer")
///     .stack_size(512 * 1024)
///     .on_start(|index| {
///         let _ = index; // pin to a core here
///     });
/// let handle = options.spawn_thread(3, || {}).unwrap();
/// handle.join().unwrap();
/// ```
#[derive(Clone)]
pub struct GkThreadOptions {
    prefix: String,
    stack_size: Option<usize>,
    on_start: Option<GkArc<GkThreadHook>>,
    on_stop: Option<GkArc<GkThreadHook>>,
}

impl Default for GkThreadOptions {
    /// Threads named `worker-{index}`, the platform's default stack size, no hooks.
    fn default() -> Self {
        Self {
            prefix: String::from("worker"),
            stack_size: None,
            on_start: None,
            on_stop: None,
        }
    }
}

impl fmt::Debug for GkThreadOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GkThreadOptions")
            .field("prefix", &self.prefix)
            .field("stack_size", &self.stack_size)
            .field("on_start", &self.on_start.is_some())
            .field("on_stop", &self.on_stop.is_some())
            .finish()
    }
}

impl GkThreadOptions {
    /// Sets the name prefix: thread `index` is named `"{prefix}-{index}"`.
    pub fn named(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Sets the stack size in bytes (the platform may round it up).
    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    /// Sets the hook run on the new thread, with its index, before its work.
    pub fn on_start<F>(mut self, hook: F) -> Self
    where
        F: Fn(usize) + Send + Sync + 'static,
    {
        self.on_start = Some(GkThreadHook::new(hook));
        self
    }

    /// Sets the hook run on the thread, with its index, after its work (also when that unwinds).
    pub fn on_stop<F>(mut self, hook: F) -> Self
    where
        F: Fn(usize) + Send + Sync + 'static,
    {
        self.on_stop = Some(GkThreadHook::new(hook));
        self
    }

    /// The name prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The configured stack size, if any.
    pub fn stack_size_bytes(&self) -> Option<usize> {
        self.stack_size
    }

    /// Runs the start hook, if any, on the calling thread, for a thread another pool started.
    pub(crate) fn run_on_start(&self, index: usize) {
        // BRANCH: a start hook was configured
        if let Some(hook) = &self.on_start {
            hook.call(index);
        }
    }

    /// Runs the stop hook, if any, on the calling thread, for a thread another pool started.
    pub(crate) fn run_on_stop(&self, index: usize) {
        // BRANCH: a stop hook was configured
        if let Some(hook) = &self.on_stop {
            hook.call(index);
        }
    }

    /// Spawns thread number `index` running `f`: named `"{prefix}-{index}"`, with the configured stack size, `on_start`
    /// before `f` and `on_stop` after it.
    pub fn spawn_thread<F: FnOnce() + Send + 'static>(
        &self,
        index: usize,
        f: F,
    ) -> io::Result<thread::JoinHandle<()>> {
        // BRANCH: `spawn` panics on a name with a NUL byte
        if self.prefix.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a thread name cannot contain a NUL byte",
            ));
        }
        let mut builder = thread::Builder::new().name(format!("{}-{}", self.prefix, index));
        // BRANCH: a stack size was configured
        if let Some(bytes) = self.stack_size {
            builder = builder.stack_size(bytes);
        }
        let on_start = self.on_start.clone();
        let on_stop = self.on_stop.clone();
        builder.spawn(move || {
            // The stop hook runs from the guard's drop, so it also runs when `f` unwinds.
            let _stop = GkStopGuard {
                hook: on_stop,
                index,
            };
            // BRANCH: a start hook was configured
            if let Some(hook) = on_start {
                hook.call(index);
            }
            f();
        })
    }
}

/// Runs the stop hook when the thread's work ends, normally or by unwinding.
struct GkStopGuard {
    hook: Option<GkArc<GkThreadHook>>,
    index: usize,
}

impl Drop for GkStopGuard {
    fn drop(&mut self) {
        // BRANCH: a stop hook was configured
        // A second panic while the first unwinds would abort the process.
        if let Some(hook) = self.hook.take()
            && catch_unwind(AssertUnwindSafe(|| hook.call(self.index))).is_err()
        {
            log::error!("thread stop hook panicked");
        }
    }
}
