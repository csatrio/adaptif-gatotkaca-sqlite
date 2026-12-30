//! Finding a word with NEON.
//
// From memchr 2.8.4, `src/arch/aarch64/neon/packedpair.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: the search for candidates only is left out, `Finder` has a name of its own, and the
// bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::packedpair::PackedPair;
use super::pair::Pair;
use std::arch::aarch64::uint8x16_t;

// ============================================================================
// NEON Definition
// ============================================================================

/// A "packed pair" finder that uses 128-bit vector operations.
///
/// This finder picks two bytes that it believes have high predictive power
/// for indicating an overall match of a needle, and reports offsets where the
/// needle matches.
#[derive(Clone, Copy, Debug)]
pub(super) struct FinderNeon(PackedPair<uint8x16_t>);

impl FinderNeon {
    /// Create a new "packed pair" finder using the pair of bytes given.
    ///
    /// This constructor permits callers to control precisely which pair of
    /// bytes is used as a predicate.
    #[inline]
    pub(super) fn with_pair(needle: &[u8], pair: Pair) -> FinderNeon {
        // SAFETY: this is compiled only for a target that has NEON. We are also
        // guaranteed to have needle.len() > 1 because we have a valid
        // Pair.
        unsafe { FinderNeon::with_pair_impl(needle, pair) }
    }

    /// Create a new `FinderNeon` specific to neon vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as the safety for `PackedPair::new`, and callers must also
    /// ensure that neon is available.
    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn with_pair_impl(needle: &[u8], pair: Pair) -> FinderNeon {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let finder = PackedPair::<uint8x16_t>::new(needle, pair);
            FinderNeon(finder)
        }
    }

    /// Execute a search using neon vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderNeon::min_haystack_len`].
    #[inline]
    pub(super) fn find(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: Building a `FinderNeon` means it's safe to call 'neon' routines.
        unsafe { self.find_impl(haystack, needle) }
    }

    /// Execute a search using neon vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderNeon::min_haystack_len`].
    ///
    /// # Safety
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `FinderNeon`, which can only be constructed
    /// when it is safe to call `neon` routines.)
    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn find_impl(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.0.find(haystack, needle) }
    }

    /// Returns the minimum haystack length that this `FinderNeon` can search.
    ///
    /// Using a haystack with length smaller than this in a search will result
    /// in a panic. The reason for this restriction is that this finder is
    /// meant to be a low-level component that is part of a larger substring
    /// strategy. In that sense, it avoids trying to handle all cases and
    /// instead only handles the cases that it can handle very well.
    #[inline]
    pub(super) fn min_haystack_len(&self) -> usize {
        self.0.min_haystack_len()
    }
}
