//! How a thread of the crate is named, sized and started.

// ============================================================================
// Import Definition
// ============================================================================

use std::{io, thread};

// ============================================================================
// Type Definition
// ============================================================================

/// How a thread of the crate is created: name and stack size. The writer has index 0.
///
/// ```
/// use adaptif_gatotkaca_sqlite::{GkThreadOptions, contracts::*};
/// let options = GkThreadOptions::default()
///     .named("my-writer")
///     .stack_size(512 * 1024);
/// let handle = options.spawn_thread(3, || {}).unwrap();
/// handle.join().unwrap();
/// ```
#[derive(Clone, Debug)]
pub struct GkThreadOptions {
    pub(crate) prefix: String,
    pub(crate) stack_size: Option<usize>,
}

// ============================================================================
// Contract Definition
// ============================================================================

/// How a thread of the crate is named, sized and started.
pub trait GkThreadSettings: Sized {
    /// Sets the name prefix: thread `index` is named `"{prefix}-{index}"`.
    fn named(self, prefix: impl Into<String>) -> Self;

    /// Sets the stack size in bytes (the platform may round it up).
    fn stack_size(self, bytes: usize) -> Self;

    /// The name prefix.
    fn prefix(&self) -> &str;

    /// The configured stack size, if any.
    fn stack_size_bytes(&self) -> Option<usize>;

    /// Spawns thread number `index` running `f`: named `"{prefix}-{index}"`, with the configured stack size.
    fn spawn_thread<F: FnOnce() + Send + 'static>(
        &self,
        index: usize,
        f: F,
    ) -> io::Result<thread::JoinHandle<()>>;
}
