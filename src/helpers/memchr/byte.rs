//! Finding one byte, whatever the vector.
//
// From memchr 2.8.4, `src/arch/generic/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search for one byte is kept, and the bodies of unsafe functions are in
// `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::ext::Pointer;
use super::vector::{CmpEq, MoveMask, Vector};

// ============================================================================
// Vector Search Definition
// ============================================================================

// What follows is a vector algorithm generic over the specific vector
// type to detect the position of one, two or three needles in a haystack.
// From what I know, this is a "classic" algorithm, although I don't
// believe it has been published in any peer reviewed journal. I believe
// it can be found in places like glibc and Go's standard library. It
// appears to be well known and is elaborated on in more detail here:
// https://gms.tf/stdfind-and-memchr-optimizations.html
//
// While the routine below is fairly long and perhaps intimidating, the basic
// idea is actually very simple and can be expressed straight-forwardly in
// pseudo code. The pseudo code below is written for 128 bit vectors, but the
// actual code below works for anything that implements the Vector trait.
//
//     needle = (n1 << 15) | (n1 << 14) | ... | (n1 << 1) | n1
//     // Note: shift amount is in bytes
//
//     while i <= haystack.len() - 16:
//       // A 16 byte vector. Each byte in chunk corresponds to a byte in
//       // the haystack.
//       chunk = haystack[i:i+16]
//       // Compare bytes in needle with bytes in chunk. The result is a 16
//       // byte chunk where each byte is 0xFF if the corresponding bytes
//       // in needle and chunk were equal, or 0x00 otherwise.
//       eqs = cmpeq(needle, chunk)
//       // Return a 32 bit integer where the most significant 16 bits
//       // are always 0 and the lower 16 bits correspond to whether the
//       // most significant bit in the correspond byte in `eqs` is set.
//       // In other words, `mask as u16` has bit i set if and only if
//       // needle[i] == chunk[i].
//       mask = movemask(eqs)
//
//       // Mask is 0 if there is no match, and non-zero otherwise.
//       if mask != 0:
//         // trailing_zeros tells us the position of the least significant
//         // bit that is set.
//         return i + trailing_zeros(mask)
//
//     // haystack length may not be a multiple of 16, so search the rest.
//     while i < haystack.len():
//       if haystack[i] == n1:
//         return i
//
//     // No match found.
//     return NULL
//
// In fact, we could loosely translate the above code to Rust line-for-line
// and it would be a pretty fast algorithm. But, we pull out all the stops
// to go as fast as possible:
//
// 1. We use aligned loads. That is, we do some finagling to make sure our
//    primary loop not only proceeds in increments of 16 bytes, but that
//    the address of haystack's pointer that we dereference is aligned to
//    16 bytes. 16 is a magic number here because it is the size of SSE2
//    128-bit vector. (For the AVX2 algorithm, 32 is the magic number.)
//    Therefore, to get aligned loads, our pointer's address must be evenly
//    divisible by 16.
// 2. Our primary loop proceeds 64 bytes at a time instead of 16. It's
//    kind of like loop unrolling, but we combine the equality comparisons
//    using a vector OR such that we only need to extract a single mask to
//    determine whether a match exists or not. If so, then we do some
//    book-keeping to determine the precise location but otherwise mush on.
// 3. We use our "chunk" comparison routine in as many places as possible,
//    even if it means using unaligned loads. In particular, if haystack
//    starts with an unaligned address, then we do an unaligned load to
//    search the first 16 bytes. We then start our primary loop at the
//    smallest subsequent aligned address, which will actually overlap with
//    previously searched bytes. But we're OK with that. We do a similar
//    dance at the end of our primary loop. Finally, to avoid a
//    byte-at-a-time loop at the end, we do a final 16 byte unaligned load
//    that may overlap with a previous load. This is OK because it converts
//    a loop into a small number of very fast vector instructions. The overlap
//    is OK because we know the place where the overlap occurs does not
//    contain a match.
//
// And that's pretty all there is to it. Note that since the below is
// generic and since it's meant to be inlined into routines with a
// `#[target_feature(enable = "...")]` annotation, we must mark all routines as
// both unsafe and `#[inline(always)]`.
//
// The fact that the code below is generic does somewhat inhibit us. For
// example, I've noticed that introducing an unlineable `#[cold]` function to
// handle the match case in the loop generates tighter assembly, but there is
// no way to do this in the generic code below because the generic code doesn't
// know what `target_feature` annotation to apply to the unlineable function.
// We could make such functions part of the `Vector` trait, but we instead live
// with the slightly sub-optimal codegen for now since it doesn't seem to have
// a noticeable perf difference.

/// Finds all occurrences of a single byte in a haystack.
#[derive(Clone, Copy, Debug)]
pub(super) struct One<V> {
    s1: u8,
    v1: V,
}

impl<V: Vector> One<V> {
    /// The number of bytes we examine per each iteration of our search loop.
    const LOOP_SIZE: usize = 4 * V::BYTES;

    /// Create a new searcher that finds occurrences of the byte given.
    #[inline(always)]
    pub(super) unsafe fn new(needle: u8) -> One<V> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            One {
                s1: needle,
                v1: V::splat(needle),
            }
        }
    }

    /// Returns the needle given to `One::new`.
    #[inline(always)]
    pub(super) fn needle1(&self) -> u8 {
        self.s1
    }

    /// Return a pointer to the first occurrence of the needle in the given
    /// haystack. If no such occurrence exists, then `None` is returned.
    ///
    /// When a match is found, the pointer returned is guaranteed to be
    /// `>= start` and `< end`.
    ///
    /// # Safety
    ///
    /// * It must be the case that `start < end` and that the distance between
    ///   them is at least equal to `V::BYTES`. That is, it must always be valid
    ///   to do at least an unaligned load of `V` at `start`.
    /// * Both `start` and `end` must be valid for reads.
    /// * Both `start` and `end` must point to an initialized value.
    /// * Both `start` and `end` must point to the same allocated object and
    ///   must either be in bounds or at most one byte past the end of the
    ///   allocated object.
    /// * Both `start` and `end` must be _derived from_ a pointer to the same
    ///   object.
    /// * The distance between `start` and `end` must not overflow `isize`.
    /// * The distance being in bounds must not rely on "wrapping around" the
    ///   address space.
    #[inline(always)]
    pub(super) unsafe fn find_raw(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            // If we want to support vectors bigger than 256 bits, we probably
            // need to move up to using a u64 for the masks used below. Currently
            // they are 32 bits, which means we're SOL for vectors that need masks
            // bigger than 32 bits. Overall unclear until there's a use case.
            debug_assert!(V::BYTES <= 32, "vector cannot be bigger than 32 bytes");

            let topos = <<V as Vector>::Eq as CmpEq>::Mask::first_offset;
            let len = end.distance(start);
            debug_assert!(
                len >= V::BYTES,
                "haystack has length {}, but must be at least {}",
                len,
                V::BYTES
            );

            // Search a possibly unaligned chunk at `start`. This covers any part
            // of the haystack prior to where aligned loads can start.
            if let Some(cur) = self.search_chunk(start, topos) {
                return Some(cur);
            }
            // Set `cur` to the first V-aligned pointer greater than `start`.
            let mut cur = start.add(V::BYTES - (start.addr() & V::ALIGN));
            debug_assert!(cur > start && end.sub(V::BYTES) >= start);
            if len >= Self::LOOP_SIZE {
                while cur <= end.sub(Self::LOOP_SIZE) {
                    debug_assert_eq!(0, cur.addr() % V::BYTES);

                    let a = V::load_aligned(cur);
                    let b = V::load_aligned(cur.add(V::BYTES));
                    let c = V::load_aligned(cur.add(2 * V::BYTES));
                    let d = V::load_aligned(cur.add(3 * V::BYTES));
                    let eqa = self.v1.cmpeq(a);
                    let eqb = self.v1.cmpeq(b);
                    let eqc = self.v1.cmpeq(c);
                    let eqd = self.v1.cmpeq(d);
                    let or1 = eqa.or(eqb);
                    let or2 = eqc.or(eqd);
                    let or3 = or1.or(or2);
                    if or3.movemask_will_have_non_zero() {
                        let mask = eqa.movemask();
                        if mask.has_non_zero() {
                            return Some(cur.add(topos(mask)));
                        }

                        let mask = eqb.movemask();
                        if mask.has_non_zero() {
                            return Some(cur.add(V::BYTES).add(topos(mask)));
                        }

                        let mask = eqc.movemask();
                        if mask.has_non_zero() {
                            return Some(cur.add(2 * V::BYTES).add(topos(mask)));
                        }

                        let mask = eqd.movemask();
                        debug_assert!(mask.has_non_zero());
                        return Some(cur.add(3 * V::BYTES).add(topos(mask)));
                    }
                    cur = cur.add(Self::LOOP_SIZE);
                }
            }
            // Handle any leftovers after the aligned loop above. We use unaligned
            // loads here, but I believe we are guaranteed that they are aligned
            // since `cur` is aligned.
            while cur <= end.sub(V::BYTES) {
                debug_assert!(end.distance(cur) >= V::BYTES);
                if let Some(cur) = self.search_chunk(cur, topos) {
                    return Some(cur);
                }
                cur = cur.add(V::BYTES);
            }
            // Finally handle any remaining bytes less than the size of V. In this
            // case, our pointer may indeed be unaligned and the load may overlap
            // with the previous one. But that's okay since we know the previous
            // load didn't lead to a match (otherwise we wouldn't be here).
            if cur < end {
                debug_assert!(end.distance(cur) < V::BYTES);
                cur = cur.sub(V::BYTES - end.distance(cur));
                debug_assert_eq!(end.distance(cur), V::BYTES);
                return self.search_chunk(cur, topos);
            }
            None
        }
    }

    /// Search `V::BYTES` starting at `cur` via an unaligned load.
    ///
    /// `mask_to_offset` should be a function that converts a `movemask` to
    /// an offset such that `cur.add(offset)` corresponds to a pointer to the
    /// match location if one is found. Generally it is expected to use either
    /// `mask_to_first_offset` or `mask_to_last_offset`, depending on whether
    /// one is implementing a forward or reverse search, respectively.
    ///
    /// # Safety
    ///
    /// `cur` must be a valid pointer and it must be valid to do an unaligned
    /// load of size `V::BYTES` at `cur`.
    #[inline(always)]
    unsafe fn search_chunk(
        &self,
        cur: *const u8,
        mask_to_offset: impl Fn(<<V as Vector>::Eq as CmpEq>::Mask) -> usize,
    ) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            let chunk = V::load_unaligned(cur);
            let mask = self.v1.cmpeq(chunk).movemask();
            if mask.has_non_zero() {
                Some(cur.add(mask_to_offset(mask)))
            } else {
                None
            }
        }
    }
}
