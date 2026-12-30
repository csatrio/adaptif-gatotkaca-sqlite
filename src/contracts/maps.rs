//! The contract of the map keyed by `u64`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkBuildU64Hasher;
use std::collections::HashMap;

// ============================================================================
// Contract Definition
// ============================================================================

/// Making a map keyed by `u64`.
pub trait GkU64Map<V>: Sized {
    /// An empty map.
    fn new() -> Self;

    /// An empty map with room for at least `capacity` entries.
    fn with_capacity(capacity: usize) -> Self;

    /// The inner `HashMap`.
    fn into_inner(self) -> HashMap<u64, V, GkBuildU64Hasher>;
}
