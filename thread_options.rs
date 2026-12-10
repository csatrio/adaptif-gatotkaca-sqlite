// ============================================================================
// Import Definition
// ============================================================================

use std::io;
use std::thread;

// ============================================================================
// Thread Options Definition
// ============================================================================

/// How a thread of the crate is created: name and stack size. The writer has index 0.
///
/// ```text
/// use adaptif_gatotkaca_sqlite::thread_options::GkThreadOptions;
/// let options = GkThreadOptions::default()
///     .named("my-writer")
///     .stack_size(512 * 1024);
/// let handle = options.spawn_thread(3, || {}).unwrap();
/// handle.join().unwrap();
/// ```
#[derive(Clone, Debug)]
pub struct GkThreadOptions {
    prefix: String,
    stack_size: Option<usize>,
}

impl Default for GkThreadOptions {
    /// Threads named `worker-{index}` and the platform's default stack size.
    fn default() -> Self {
        Self {
            prefix: String::from("worker"),
            stack_size: None,
        }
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

    /// The name prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The configured stack size, if any.
    pub fn stack_size_bytes(&self) -> Option<usize> {
        self.stack_size
    }

    /// Spawns thread number `index` running `f`: named `"{prefix}-{index}"`, with the configured stack size.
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
        builder.spawn(f)
    }
}
