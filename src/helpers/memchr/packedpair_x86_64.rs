//! Finding a word with SSE2 and AVX2.
//
// From memchr 2.8.4, `src/arch/x86_64/sse2/packedpair.rs` and `avx2/packedpair.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: the search for candidates only is left out, `Finder` has a name of its own, and the
// bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::packedpair::PackedPair;
use super::pair::Pair;
use std::arch::x86_64::{__m128i, __m256i};

// ============================================================================
// AVX2 Definition
// ============================================================================

/// A "packed pair" finder that uses 256-bit vector operations.
///
/// This finder picks two bytes that it believes have high predictive power
/// for indicating an overall match of a needle, and reports offsets where the
/// needle matches.
#[derive(Clone, Copy, Debug)]
pub(super) struct FinderAvx2 {
    avx2: PackedPair<__m256i>,
    sse2: PackedPair<__m128i>,
}

impl FinderAvx2 {
    /// Create a new "packed pair" finder using the pair of bytes given.
    ///
    /// This constructor permits callers to control precisely which pair of
    /// bytes is used as a predicate.
    ///
    /// If AVX2 is unavailable in the current environment, then `None` is
    /// returned.
    #[inline]
    pub(super) fn with_pair(needle: &[u8], pair: Pair) -> Option<FinderAvx2> {
        if std::is_x86_feature_detected!("avx2") {
            // SAFETY: we check that sse2/avx2 is available above. We are also
            // guaranteed to have needle.len() > 1 because we have a valid
            // Pair.
            unsafe { Some(FinderAvx2::with_pair_impl(needle, pair)) }
        } else {
            None
        }
    }

    /// Create a new `FinderAvx2` specific to SSE2 vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as the safety for `PackedPair::new`, and callers must also
    /// ensure that both SSE2 and AVX2 are available.
    #[target_feature(enable = "sse2", enable = "avx2")]
    #[inline]
    unsafe fn with_pair_impl(needle: &[u8], pair: Pair) -> FinderAvx2 {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let sse2 = PackedPair::<__m128i>::new(needle, pair);
            let avx2 = PackedPair::<__m256i>::new(needle, pair);
            FinderAvx2 { sse2, avx2 }
        }
    }

    /// Execute a search using AVX2 vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderAvx2::min_haystack_len`].
    #[inline]
    pub(super) fn find(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: Building a `FinderAvx2` means it's safe to call 'sse2' routines.
        unsafe { self.find_impl(haystack, needle) }
    }

    /// Execute a search using AVX2 vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderAvx2::min_haystack_len`].
    ///
    /// # Safety
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `FinderAvx2`, which can only be constructed
    /// when it is safe to call `sse2` and `avx2` routines.)
    #[target_feature(enable = "sse2", enable = "avx2")]
    #[inline]
    unsafe fn find_impl(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            if haystack.len() < self.avx2.min_haystack_len() {
                self.sse2.find(haystack, needle)
            } else {
                self.avx2.find(haystack, needle)
            }
        }
    }

    /// Returns the minimum haystack length that this `FinderAvx2` can search.
    ///
    /// Using a haystack with length smaller than this in a search will result
    /// in a panic. The reason for this restriction is that this finder is
    /// meant to be a low-level component that is part of a larger substring
    /// strategy. In that sense, it avoids trying to handle all cases and
    /// instead only handles the cases that it can handle very well.
    #[inline]
    pub(super) fn min_haystack_len(&self) -> usize {
        // The caller doesn't need to care about AVX2's min_haystack_len
        // since this implementation will automatically switch to the SSE2
        // implementation if the haystack is too short for AVX2. Therefore, the
        // caller only needs to care about SSE2's min_haystack_len.
        //
        // This does assume that SSE2's min_haystack_len is less than or
        // equal to AVX2's min_haystack_len. In practice, this is true and
        // there is no way it could be false based on how this FinderAvx2 is
        // implemented. Namely, both SSE2 and AVX2 use the same `Pair`. If
        // they used different pairs, then it's possible (although perhaps
        // pathological) for SSE2's min_haystack_len to be bigger than AVX2's.
        self.sse2.min_haystack_len()
    }
}

// ============================================================================
// SSE2 Definition
// ============================================================================

/// A "packed pair" finder that uses 128-bit vector operations.
///
/// This finder picks two bytes that it believes have high predictive power
/// for indicating an overall match of a needle, and reports offsets where the
/// needle matches.
#[derive(Clone, Copy, Debug)]
pub(super) struct FinderSse2(PackedPair<__m128i>);

impl FinderSse2 {
    /// Create a new "packed pair" finder using the pair of bytes given.
    ///
    /// This constructor permits callers to control precisely which pair of
    /// bytes is used as a predicate.
    #[inline]
    pub(super) fn with_pair(needle: &[u8], pair: Pair) -> FinderSse2 {
        // SAFETY: this is compiled only for a target that has SSE2. We are also
        // guaranteed to have needle.len() > 1 because we have a valid
        // Pair.
        unsafe { FinderSse2::with_pair_impl(needle, pair) }
    }

    /// Create a new `FinderSse2` specific to SSE2 vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as the safety for `PackedPair::new`, and callers must also
    /// ensure that SSE2 is available.
    #[target_feature(enable = "sse2")]
    #[inline]
    unsafe fn with_pair_impl(needle: &[u8], pair: Pair) -> FinderSse2 {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let finder = PackedPair::<__m128i>::new(needle, pair);
            FinderSse2(finder)
        }
    }

    /// Execute a search using SSE2 vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderSse2::min_haystack_len`].
    #[inline]
    pub(super) fn find(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: Building a `FinderSse2` means it's safe to call 'sse2' routines.
        unsafe { self.find_impl(haystack, needle) }
    }

    /// Execute a search using SSE2 vectors and routines.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`FinderSse2::min_haystack_len`].
    ///
    /// # Safety
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `FinderSse2`, which can only be constructed
    /// when it is safe to call `sse2` routines.)
    #[target_feature(enable = "sse2")]
    #[inline]
    unsafe fn find_impl(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.0.find(haystack, needle) }
    }

    /// Returns the minimum haystack length that this `FinderSse2` can search.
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
