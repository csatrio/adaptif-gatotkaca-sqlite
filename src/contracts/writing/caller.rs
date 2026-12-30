//! Who a message to the writer comes from.

// ============================================================================
// Type Definition
// ============================================================================

/// Identifies the thread a message comes from. A transaction opened with `BEGIN` or `SAVEPOINT` belongs to it, as it
/// would to a connection of its own.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkCallerId(pub(crate) u64);

// ============================================================================
// Contract Definition
// ============================================================================

/// Who a message to the writer comes from.
pub trait GkCaller {
    /// The calling thread's id: never 0, and never given to another thread. It stays the same until the thread exits.
    fn current() -> Self;
}
