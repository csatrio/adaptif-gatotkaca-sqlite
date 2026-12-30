//! Searching a slice through pointers, and byte by byte.
//
// From memchr 2.8.4, `src/arch/generic/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search is kept, and the bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::ext::Pointer;

// ============================================================================
// Slices And Bytes Definition
// ============================================================================

/// Search a slice using a function that operates on raw pointers.
///
/// Given a function to search a contiguous sequence of memory for the location
/// of a non-empty set of bytes, this will execute that search on a slice of
/// bytes. The pointer returned by the given function will be converted to an
/// offset relative to the starting point of the given slice. That is, if a
/// match is found, the offset returned by this routine is guaranteed to be a
/// valid index into `haystack`.
///
/// Callers may use this for a forward or reverse search.
///
/// # Safety
///
/// Callers must ensure that if a pointer is returned by `find_raw`, then the
/// pointer must be greater than or equal to the starting pointer and less than
/// the end pointer.
#[inline(always)]
pub(super) unsafe fn search_slice_with_raw(
    haystack: &[u8],
    mut find_raw: impl FnMut(*const u8, *const u8) -> Option<*const u8>,
) -> Option<usize> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe {
        // SAFETY: We rely on `find_raw` to return a correct and valid pointer, but
        // otherwise, `start` and `end` are valid due to the guarantees provided by
        // a &[u8].
        let start = haystack.as_ptr();
        let end = start.add(haystack.len());
        let found = find_raw(start, end)?;
        let idx = found.distance(start);
        // Required by safety invariant required for find_raw
        // this lets the compiler know the returned index is in bounds for the slice
        if idx >= haystack.len() {
            std::hint::unreachable_unchecked();
        }
        Some(idx)
    }
}

/// Performs a forward byte-at-a-time loop until either `ptr >= end_ptr` or
/// until `confirm(*ptr)` returns `true`. If the former occurs, then `None` is
/// returned. If the latter occurs, then the pointer at which `confirm` returns
/// `true` is returned.
///
/// # Safety
///
/// Callers must provide valid pointers and they must satisfy `start_ptr <=
/// ptr` and `ptr <= end_ptr`.
#[inline(always)]
pub(super) unsafe fn fwd_byte_by_byte<F: Fn(u8) -> bool>(
    start: *const u8,
    end: *const u8,
    confirm: F,
) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe {
        debug_assert!(start <= end);
        let mut ptr = start;
        while ptr < end {
            if confirm(*ptr) {
                return Some(ptr);
            }
            ptr = ptr.offset(1);
        }
        None
    }
}
