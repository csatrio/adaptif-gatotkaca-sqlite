//! The contract of the map keyed by `u64`.

// ============================================================================
// Contract Definition
// ============================================================================

/// Making a map keyed by `u64`.
pub trait GkU64Map<V>: Sized {
    /// The standard library's map inside.
    type Inner;

    /// An empty map.
    fn new() -> Self;

    /// An empty map with room for at least `capacity` entries.
    fn with_capacity(capacity: usize) -> Self;

    /// Gives up the wrapper.
    fn into_inner(self) -> Self::Inner;
}
