//! Finding one byte with NEON.
//
// From memchr 2.8.4, `src/arch/aarch64/memchr.rs` and `neon/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search for one byte is kept, `One` has a name of its own, and the bodies
// of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::byte::One;
use super::ext::Pointer;
use super::slice::fwd_byte_by_byte;
use super::vector::Vector;
use std::arch::aarch64::uint8x16_t;

// ============================================================================
// NEON Definition
// ============================================================================

/// Finds all occurrences of a single byte in a haystack.
#[derive(Clone, Copy, Debug)]
pub(super) struct OneNeon(One<uint8x16_t>);

impl OneNeon {
    /// Create a new finder specific to neon vectors and routines without
    /// checking that neon is available.
    ///
    /// # Safety
    ///
    /// Callers must guarantee that it is safe to execute `neon` instructions
    /// in the current environment.
    ///
    /// Note that it is a common misconception that if one compiles for an
    /// `x86_64` target, then they therefore automatically have access to neon
    /// instructions. While this is almost always the case, it isn't true in
    /// 100% of cases.
    #[target_feature(enable = "neon")]
    #[inline]
    pub(super) unsafe fn new_unchecked(needle: u8) -> OneNeon {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { OneNeon(One::new(needle)) }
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
            if end.distance(start) < uint8x16_t::BYTES {
                // SAFETY: We require the caller to pass valid start/end pointers.
                return fwd_byte_by_byte(start, end, |b| b == self.0.needle1());
            }
            // SAFETY: Building a `OneNeon` means it's safe to call 'neon' routines.
            // Also, we've checked that our haystack is big enough to run on the
            // vector routine. Pointer validity is caller's responsibility.
            self.find_raw_impl(start, end)
        }
    }

    /// Execute a search using neon vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as [`OneNeon::find_raw`], except the distance between `start` and
    /// `end` must be at least the size of a neon vector (in bytes).
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `OneNeon`, which can only be constructed
    /// when it is safe to call `neon` routines.)
    #[target_feature(enable = "neon")]
    #[inline]
    unsafe fn find_raw_impl(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.0.find_raw(start, end) }
    }
}

/// memchr, but using raw pointers to represent the haystack.
///
/// # Safety
///
/// Pointers must be valid. See `OneNeon::find_raw`.
#[inline(always)]
pub(super) unsafe fn memchr_raw(n1: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks, and this is compiled only for a target that has NEON.
    unsafe { OneNeon::new_unchecked(n1).find_raw(start, end) }
}
