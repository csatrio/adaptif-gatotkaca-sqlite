//! `memchr`: finding one byte in a slice.
//
// From memchr 2.8.4, `src/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search for one byte is kept.

// ============================================================================
// Import Definition
// ============================================================================

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use super::byte_aarch64::memchr_raw;
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
use super::byte_x86_64::memchr_raw;
use super::slice::search_slice_with_raw;

// ============================================================================
// Search Definition
// ============================================================================

/// Search for the first occurrence of a byte in a slice.
///
/// This returns the index corresponding to the first occurrence of `needle` in
/// `haystack`, or `None` if one is not found. If an index is returned, it is
/// guaranteed to be less than `haystack.len()`.
///
/// While this is semantically the same as something like
/// `haystack.iter().position(|&b| b == needle)`, this routine will attempt to
/// use highly optimized vector operations that can be an order of magnitude
/// faster (or more).
#[inline]
pub(crate) fn memchr(needle: u8, haystack: &[u8]) -> Option<usize> {
    // SAFETY: memchr_raw, when a match is found, always returns a valid
    // pointer between start and end.
    unsafe { search_slice_with_raw(haystack, |start, end| memchr_raw(needle, start, end)) }
}

/// memchr, but using raw pointers to represent the haystack.
///
/// # Safety
///
/// Pointers must be valid. See `One::find_raw`.
#[cfg(not(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
)))]
#[inline(always)]
unsafe fn memchr_raw(needle: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe { super::byte_fallback::One::new(needle).find_raw(start, end) }
}
