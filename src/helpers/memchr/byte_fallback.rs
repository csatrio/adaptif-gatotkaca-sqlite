//! Finding one byte where there are no vectors: a `usize` is taken for one of 8-bit lanes.
//
// From memchr 2.8.4, `src/arch/all/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search for one byte is kept, and the bodies of unsafe functions are in
// `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::ext::Pointer;
use super::slice::fwd_byte_by_byte;

// ============================================================================
// Search Definition
// ============================================================================

/// The number of bytes in a single `usize` value.
const USIZE_BYTES: usize = (usize::BITS / 8) as usize;
/// The bits that must be zero for a `*const usize` to be properly aligned.
const USIZE_ALIGN: usize = USIZE_BYTES - 1;

/// Finds all occurrences of a single byte in a haystack.
#[derive(Clone, Copy, Debug)]
pub(super) struct One {
    s1: u8,
    v1: usize,
}

impl One {
    /// The number of bytes we examine per each iteration of our search loop.
    const LOOP_BYTES: usize = 2 * USIZE_BYTES;

    /// Create a new searcher that finds occurrences of the byte given.
    #[inline]
    pub(super) fn new(needle: u8) -> One {
        One {
            s1: needle,
            v1: splat(needle),
        }
    }

    /// Like `find`, but accepts and returns raw pointers.
    ///
    /// When a match is found, the pointer returned is guaranteed to be
    /// `>= start` and `< end`.
    ///
    /// This routine is useful if you're already using raw pointers and would
    /// like to avoid converting back to a slice before executing a search.
    ///
    /// # Safety
    ///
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
    ///
    /// Note that callers may pass a pair of pointers such that `start >= end`.
    /// In that case, `None` will always be returned.
    #[inline]
    pub(super) unsafe fn find_raw(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            if start >= end {
                return None;
            }
            let confirm = |b| self.confirm(b);
            let len = end.distance(start);
            if len < USIZE_BYTES {
                return fwd_byte_by_byte(start, end, confirm);
            }

            // The start of the search may not be aligned to `*const usize`,
            // so we do an unaligned load here.
            let chunk = start.cast::<usize>().read_unaligned();
            if self.has_needle(chunk) {
                return fwd_byte_by_byte(start, end, confirm);
            }

            // And now we start our search at a guaranteed aligned position.
            // The first iteration of the loop below will overlap with the the
            // unaligned chunk above in cases where the search starts at an
            // unaligned offset, but that's okay as we're only here if that
            // above didn't find a match.
            let mut cur = start.add(USIZE_BYTES - (start.addr() & USIZE_ALIGN));
            debug_assert!(cur > start);
            if len <= One::LOOP_BYTES {
                return fwd_byte_by_byte(cur, end, confirm);
            }
            debug_assert!(end.sub(One::LOOP_BYTES) >= start);
            while cur <= end.sub(One::LOOP_BYTES) {
                debug_assert_eq!(0, cur.addr() % USIZE_BYTES);

                let a = cur.cast::<usize>().read();
                let b = cur.add(USIZE_BYTES).cast::<usize>().read();
                if self.has_needle(a) || self.has_needle(b) {
                    break;
                }
                cur = cur.add(One::LOOP_BYTES);
            }
            fwd_byte_by_byte(cur, end, confirm)
        }
    }

    #[inline(always)]
    fn has_needle(&self, chunk: usize) -> bool {
        has_zero_byte(self.v1 ^ chunk)
    }

    #[inline(always)]
    fn confirm(&self, haystack_byte: u8) -> bool {
        self.s1 == haystack_byte
    }
}

/// Return `true` if `x` contains any zero byte.
///
/// That is, this routine treats `x` as a register of 8-bit lanes and returns
/// true when any of those lanes is `0`.
///
/// From "Matters Computational" by J. Arndt.
#[inline(always)]
fn has_zero_byte(x: usize) -> bool {
    // "The idea is to subtract one from each of the bytes and then look for
    // bytes where the borrow propagated all the way to the most significant
    // bit."
    const LO: usize = splat(0x01);
    const HI: usize = splat(0x80);

    (x.wrapping_sub(LO) & !x & HI) != 0
}

/// Repeat the given byte into a word size number. That is, every 8 bits
/// is equivalent to the given byte. For example, if `b` is `\x4E` or
/// `01001110` in binary, then the returned value on a 32-bit system would be:
/// `01001110_01001110_01001110_01001110`.
#[inline(always)]
const fn splat(b: u8) -> usize {
    // TODO: use `usize::from` once it can be used in const context.
    (b as usize) * (usize::MAX / 255)
}
