//! The map of `u64` keys.

// ============================================================================
// Import Definition
// ============================================================================

use std::collections::HashMap;
use std::hash::BuildHasherDefault;

// ============================================================================
// Type Definition
// ============================================================================

/// A hasher whose hash of a `u64` is the `u64` itself.
///
/// Only `u64` keys are meant: other writes are folded in byte by byte (FNV-1a), so a stray key type still hashes, only
/// not for free.
#[derive(Debug, Clone, Copy, Default)]
pub struct GkU64Hasher(pub(crate) u64);

/// Builds a [`GkU64Hasher`].
pub type GkBuildU64Hasher = BuildHasherDefault<GkU64Hasher>;

/// A `HashMap<u64, V>` that uses each key as its own hash. Derefs to the inner [`HashMap`].
///
/// ```
/// use adaptif_gatotkaca_sqlite::FastU64Map;
/// use adaptif_gatotkaca_sqlite::contracts::*;
///
/// let mut map = FastU64Map::with_capacity(16);
/// map.insert(7, "seven");
/// assert_eq!(map.get(&7), Some(&"seven"));
/// ```
#[derive(Debug, Clone)]
pub struct FastU64Map<V>(pub(crate) HashMap<u64, V, GkBuildU64Hasher>);

/// Alias of [`FastU64Map`] for maps keyed by SQLite row ids.
pub type SqliteFastU64Map<V> = FastU64Map<V>;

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
