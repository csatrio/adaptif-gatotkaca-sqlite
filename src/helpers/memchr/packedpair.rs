//! Finding a word, whatever the vector: two of its bytes are looked for at once, and what they find is compared.
//!
//! The "packed pair" algorithm is based on the [generic SIMD] algorithm. The main
//! difference is that it (by default) uses a background distribution of byte
//! frequencies to heuristically select the pair of bytes to search for.
//!
//! [generic SIMD]: http://0x80.pl/articles/simd-strfind.html#first-and-last
//
// From memchr 2.8.4, `src/arch/generic/packedpair.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: the search for candidates only is left out, `Finder` has a name of its own, fields are
// ordered by size, and the bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::ext::{Pointer, is_equal_raw};
use super::pair::Pair;
use super::vector::{CmpEq, MoveMask, Vector};

// ============================================================================
// Packed Pair Definition
// ============================================================================

/// A generic architecture dependent "packed pair" finder.
///
/// This finder picks two bytes that it believes have high predictive power
/// for indicating an overall match of a needle, and reports offsets where the
/// needle matches.
///
/// This is architecture dependent because it uses specific vector operations
/// to look for occurrences of the pair of bytes.
///
/// This type is not meant to be exported and is instead meant to be used as
/// the implementation for architecture specific facades. Why? Because it's a
/// bit of a quirky API that requires `inline(always)` annotations. And pretty
/// much everything has safety obligations due (at least) to the caller needing
/// to inline calls into routines marked with
/// `#[target_feature(enable = "...")]`.
#[derive(Clone, Copy, Debug)]
pub(super) struct PackedPair<V> {
    v1: V,
    v2: V,
    min_haystack_len: usize,
    pair: Pair,
}

impl<V: Vector> PackedPair<V> {
    /// Create a new pair searcher, which reports exact matches of `needle`.
    ///
    /// # Safety
    ///
    /// Callers must ensure that whatever vector type this routine is called
    /// with is supported by the current environment.
    ///
    /// Callers must also ensure that `needle.len() >= 2`.
    #[inline(always)]
    pub(super) unsafe fn new(needle: &[u8], pair: Pair) -> PackedPair<V> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let max_index = pair.index1().max(pair.index2());
            let min_haystack_len = std::cmp::max(needle.len(), usize::from(max_index) + V::BYTES);
            let v1 = V::splat(needle[usize::from(pair.index1())]);
            let v2 = V::splat(needle[usize::from(pair.index2())]);
            PackedPair {
                pair,
                v1,
                v2,
                min_haystack_len,
            }
        }
    }

    /// Searches the given haystack for the given needle. The needle given
    /// should be the same as the needle that this finder was initialized
    /// with.
    ///
    /// # Panics
    ///
    /// When `haystack.len()` is less than [`PackedPair::min_haystack_len`].
    ///
    /// # Safety
    ///
    /// Since this is meant to be used with vector functions, callers need to
    /// specialize this inside of a function with a `target_feature` attribute.
    /// Therefore, callers must ensure that whatever target feature is being
    /// used supports the vector functions that this function is specialized
    /// for. (For the specific vector functions used, see the Vector trait
    /// implementations.)
    #[inline(always)]
    pub(super) unsafe fn find(&self, haystack: &[u8], needle: &[u8]) -> Option<usize> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            assert!(
                haystack.len() >= self.min_haystack_len,
                "haystack too small, should be at least {} but got {}",
                self.min_haystack_len,
                haystack.len(),
            );

            let all = <<V as Vector>::Eq as CmpEq>::Mask::all_zeros_except_least_significant(0);
            let start = haystack.as_ptr();
            let end = start.add(haystack.len());
            let max = end.sub(self.min_haystack_len);
            let mut cur = start;

            // N.B. I did experiment with unrolling the loop to deal with size(V)
            // bytes at a time and 2*size(V) bytes at a time. The double unroll
            // was marginally faster while the quadruple unroll was unambiguously
            // slower. In the end, I decided the complexity from unrolling wasn't
            // worth it. I used the memmem/krate/prebuilt/huge-en/ benchmarks to
            // compare.
            while cur <= max {
                if let Some(chunki) = self.find_in_chunk(needle, cur, end, all) {
                    return Some(matched(start, cur, chunki));
                }
                cur = cur.add(V::BYTES);
            }
            if cur < end {
                let remaining = end.distance(cur);
                debug_assert!(
                    remaining < self.min_haystack_len,
                    "remaining bytes should be smaller than the minimum haystack \
                 length of {}, but there are {} bytes remaining",
                    self.min_haystack_len,
                    remaining,
                );
                if remaining < needle.len() {
                    return None;
                }
                debug_assert!(max < cur, "after main loop, cur should have exceeded max",);
                let overlap = cur.distance(max);
                debug_assert!(overlap > 0, "overlap ({}) must always be non-zero", overlap,);
                debug_assert!(
                    overlap < V::BYTES,
                    "overlap ({}) cannot possibly be >= than a vector ({})",
                    overlap,
                    V::BYTES,
                );
                // The mask has all of its bits set except for the first N least
                // significant bits, where N=overlap. This way, any matches that
                // occur in find_in_chunk within the overlap are automatically
                // ignored.
                let mask =
                    <<V as Vector>::Eq as CmpEq>::Mask::all_zeros_except_least_significant(overlap);
                cur = max;
                let m = self.find_in_chunk(needle, cur, end, mask);
                if let Some(chunki) = m {
                    return Some(matched(start, cur, chunki));
                }
            }
            None
        }
    }

    /// Search for an occurrence of our byte pair from the needle in the chunk
    /// pointed to by cur, with the end of the haystack pointed to by end.
    /// When an occurrence is found, memcmp is run to check if a match occurs
    /// at the corresponding position.
    ///
    /// `mask` should have bits set corresponding the positions in the chunk
    /// in which matches are considered. This is only used for the last vector
    /// load where the beginning of the vector might have overlapped with the
    /// last load in the main loop. The mask lets us avoid visiting positions
    /// that have already been discarded as matches.
    ///
    /// # Safety
    ///
    /// It must be safe to do an unaligned read of size(V) bytes starting at
    /// both (cur + self.index1) and (cur + self.index2). It must also be safe
    /// to do unaligned loads on cur up to (end - needle.len()).
    #[inline(always)]
    unsafe fn find_in_chunk(
        &self,
        needle: &[u8],
        cur: *const u8,
        end: *const u8,
        mask: <<V as Vector>::Eq as CmpEq>::Mask,
    ) -> Option<usize> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let index1 = usize::from(self.pair.index1());
            let index2 = usize::from(self.pair.index2());
            let chunk1 = V::load_unaligned(cur.add(index1));
            let chunk2 = V::load_unaligned(cur.add(index2));
            let eq1 = chunk1.cmpeq(self.v1);
            let eq2 = chunk2.cmpeq(self.v2);

            let mut offsets = eq1.and(eq2).movemask().and(mask);
            while offsets.has_non_zero() {
                let offset = offsets.first_offset();
                let cur = cur.add(offset);
                if end.distance(cur) < needle.len() {
                    return None;
                }
                if is_equal_raw(needle.as_ptr(), cur, needle.len()) {
                    return Some(offset);
                }
                offsets = offsets.clear_least_significant_bit();
            }
            None
        }
    }

    /// Returns the minimum haystack length that this `PackedPair` can search.
    ///
    /// Providing a haystack to this `PackedPair` shorter than this length is
    /// guaranteed to result in a panic.
    #[inline(always)]
    pub(super) fn min_haystack_len(&self) -> usize {
        self.min_haystack_len
    }
}

/// Accepts a chunk-relative offset and returns a haystack relative offset.
///
/// This used to be marked `#[cold]` and `#[inline(never)]`, but I couldn't
/// observe a consistent measureable difference between that and just inlining
/// it. So we go with inlining it.
///
/// # Safety
///
/// Same at `ptr::offset_from` in addition to `cur >= start`.
#[inline(always)]
unsafe fn matched(start: *const u8, cur: *const u8, chunki: usize) -> usize {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe { cur.distance(start) + chunki }
}
