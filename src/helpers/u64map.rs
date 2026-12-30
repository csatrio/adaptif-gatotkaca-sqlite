//! [`FastU64Map`]: a `HashMap` with `u64` keys that uses each key as its own hash.
//!
//! It was `adaptif-gatotkaca-utils`' until that crate removed it (0.19.0); this is the same map, with the hasher
//! written here instead of taken from `nohash-hasher`. The crate keys its thread-local maps by database and queue ids,
//! which are counters: already spread out, and not chosen by anyone outside. It gives no protection against HashDoS,
//! so don't use it with keys an attacker can choose.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use std::{
    collections::{HashMap, hash_map},
    hash::{BuildHasherDefault, Hasher},
    ops::{Deref, DerefMut},
};

// ============================================================================
// Hasher Definition
// ============================================================================

/// A hasher whose hash of a `u64` is the `u64` itself.
///
/// Only `u64` keys are meant: other writes are folded in byte by byte (FNV-1a), so a stray key type still hashes, only
/// not for free.
#[derive(Debug, Clone, Copy, Default)]
pub struct GkU64Hasher(u64);

impl Hasher for GkU64Hasher {
    #[inline(always)]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline(always)]
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.0 ^ 0xcbf2_9ce4_8422_2325;
        for byte in bytes {
            hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.0 = hash;
    }
}

/// Builds a [`GkU64Hasher`].
pub type GkBuildU64Hasher = BuildHasherDefault<GkU64Hasher>;

// ============================================================================
// Fast u64 Map Definition
// ============================================================================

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
pub struct FastU64Map<V>(HashMap<u64, V, GkBuildU64Hasher>);

/// Alias of [`FastU64Map`] for maps keyed by SQLite row ids.
pub type SqliteFastU64Map<V> = FastU64Map<V>;

impl<V> Default for FastU64Map<V> {
    /// An empty map, as [`FastU64Map::new`].
    #[inline(always)]
    fn default() -> Self {
        Self::new()
    }
}

impl<V> GkU64Map<V> for FastU64Map<V> {
    type Inner = HashMap<u64, V, GkBuildU64Hasher>;

    #[inline(always)]
    fn new() -> Self {
        Self(HashMap::with_hasher(GkBuildU64Hasher::default()))
    }

    #[inline(always)]
    fn with_capacity(capacity: usize) -> Self {
        Self(HashMap::with_capacity_and_hasher(
            capacity,
            GkBuildU64Hasher::default(),
        ))
    }

    #[inline(always)]
    fn into_inner(self) -> HashMap<u64, V, GkBuildU64Hasher> {
        self.0
    }
}

impl<V> Deref for FastU64Map<V> {
    type Target = HashMap<u64, V, GkBuildU64Hasher>;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<V> DerefMut for FastU64Map<V> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<V> IntoIterator for FastU64Map<V> {
    type Item = (u64, V);
    type IntoIter = hash_map::IntoIter<u64, V>;

    #[inline(always)]
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, V> IntoIterator for &'a FastU64Map<V> {
    type Item = (&'a u64, &'a V);
    type IntoIter = hash_map::Iter<'a, u64, V>;

    #[inline(always)]
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a, V> IntoIterator for &'a mut FastU64Map<V> {
    type Item = (&'a u64, &'a mut V);
    type IntoIter = hash_map::IterMut<'a, u64, V>;

    #[inline(always)]
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter_mut()
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::BuildHasher;

    #[test]
    fn a_u64_hashes_to_itself_and_the_map_finds_it() {
        assert_eq!(GkBuildU64Hasher::default().hash_one(42u64), 42);
        let mut map = FastU64Map::new();
        for key in 0..1000u64 {
            map.insert(key, key * 2);
        }
        assert_eq!(map.get(&999), Some(&1998));
        map.retain(|key, _| key % 2 == 0);
        assert_eq!(map.len(), 500);
    }
}
