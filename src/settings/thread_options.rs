// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use std::io;
use std::thread;

// ============================================================================
// Thread Options Definition
// ============================================================================

impl Default for GkThreadOptions {
    /// Threads named `worker-{index}` and the platform's default stack size.
    fn default() -> Self {
        Self {
            prefix: String::from(constants::DEFAULT_THREAD_NAME),
            stack_size: None,
        }
    }
}

impl GkThreadSettings for GkThreadOptions {
    fn named(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn stack_size_bytes(&self) -> Option<usize> {
        self.stack_size
    }

    fn spawn_thread<F: FnOnce() + Send + 'static>(
        &self,
        index: usize,
        f: F,
    ) -> io::Result<thread::JoinHandle<()>> {
        // BRANCH: `spawn` panics on a name with a NUL byte
        if self.prefix.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                error::THREAD_NAME_HAS_NUL,
            ));
        }
        let mut builder = thread::Builder::new().name(
            [
                &self.prefix,
                constants::HYPHEN,
                GkDecimal::from(index).as_str(),
            ]
            .concat(),
        );
        // BRANCH: a stack size was configured
        if let Some(bytes) = self.stack_size {
            builder = builder.stack_size(bytes);
        }
        builder.spawn(f)
    }
}
