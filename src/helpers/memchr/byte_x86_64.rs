//! Finding one byte with SSE2 and AVX2, whichever the CPU has.
//
// From memchr 2.8.4, `src/arch/x86_64/memchr.rs`, `sse2/memchr.rs` and `avx2/memchr.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only the forward search for one byte is kept, the two `One` have names of their own, the
// macro that chooses is written out for it, and the bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

use super::byte::One;
use super::ext::Pointer;
use super::slice::fwd_byte_by_byte;
use super::vector::Vector;
use std::arch::x86_64::{__m128i, __m256i};
use std::sync::atomic::{AtomicPtr, Ordering};

// ============================================================================
// AVX2 Definition
// ============================================================================

/// Finds all occurrences of a single byte in a haystack.
#[derive(Clone, Copy, Debug)]
pub(super) struct OneAvx2 {
    /// Used for haystacks less than 32 bytes.
    sse2: One<__m128i>,
    /// Used for haystacks bigger than 32 bytes.
    avx2: One<__m256i>,
}

impl OneAvx2 {
    /// Create a new finder specific to AVX2 vectors and routines without
    /// checking that either SSE2 or AVX2 is available.
    ///
    /// # Safety
    ///
    /// Callers must guarantee that it is safe to execute both `sse2` and
    /// `avx2` instructions in the current environment.
    ///
    /// Note that it is a common misconception that if one compiles for an
    /// `x86_64` target, then they therefore automatically have access to SSE2
    /// instructions. While this is almost always the case, it isn't true in
    /// 100% of cases.
    #[target_feature(enable = "sse2", enable = "avx2")]
    #[inline]
    pub(super) unsafe fn new_unchecked(needle: u8) -> OneAvx2 {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe {
            OneAvx2 {
                sse2: One::new(needle),
                avx2: One::new(needle),
            }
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
            let len = end.distance(start);
            if len < __m256i::BYTES {
                return if len < __m128i::BYTES {
                    // SAFETY: We require the caller to pass valid start/end
                    // pointers.
                    fwd_byte_by_byte(start, end, |b| b == self.sse2.needle1())
                } else {
                    // SAFETY: We require the caller to pass valid start/end
                    // pointers.
                    self.find_raw_sse2(start, end)
                };
            }
            // SAFETY: Building a `OneAvx2` means it's safe to call both 'sse2' and
            // 'avx2' routines. Also, we've checked that our haystack is big
            // enough to run on the vector routine. Pointer validity is caller's
            // responsibility.
            //
            // Note that we could call `self.avx2.find_raw` directly here. But that
            // means we'd have to annotate this routine with `target_feature`.
            // Which is fine, because this routine is `unsafe` anyway and the
            // `target_feature` obligation is met by virtue of building a `OneAvx2`.
            // The real problem is that a routine with a `target_feature`
            // annotation generally can't be inlined into caller code unless
            // the caller code has the same target feature annotations. Namely,
            // the common case (at time of writing) is for calling code to not
            // have the `avx2` target feature enabled *at compile time*. Without
            // `target_feature` on this routine, it can be inlined which will
            // handle some of the short-haystack cases above without touching the
            // architecture specific code.
            self.find_raw_avx2(start, end)
        }
    }

    /// Execute a search using SSE2 vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as [`OneAvx2::find_raw`], except the distance between `start` and
    /// `end` must be at least the size of an SSE2 vector (in bytes).
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `OneAvx2`, which can only be constructed
    /// when it is safe to call `sse2`/`avx2` routines.)
    #[target_feature(enable = "sse2")]
    #[inline]
    unsafe fn find_raw_sse2(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.sse2.find_raw(start, end) }
    }

    /// Execute a search using AVX2 vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as [`OneAvx2::find_raw`], except the distance between `start` and
    /// `end` must be at least the size of an AVX2 vector (in bytes).
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `OneAvx2`, which can only be constructed
    /// when it is safe to call `sse2`/`avx2` routines.)
    #[target_feature(enable = "avx2")]
    #[inline]
    unsafe fn find_raw_avx2(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.avx2.find_raw(start, end) }
    }
}

// ============================================================================
// SSE2 Definition
// ============================================================================

/// Finds all occurrences of a single byte in a haystack.
#[derive(Clone, Copy, Debug)]
pub(super) struct OneSse2(One<__m128i>);

impl OneSse2 {
    /// Create a new finder specific to SSE2 vectors and routines without
    /// checking that SSE2 is available.
    ///
    /// # Safety
    ///
    /// Callers must guarantee that it is safe to execute `sse2` instructions
    /// in the current environment.
    ///
    /// Note that it is a common misconception that if one compiles for an
    /// `x86_64` target, then they therefore automatically have access to SSE2
    /// instructions. While this is almost always the case, it isn't true in
    /// 100% of cases.
    #[target_feature(enable = "sse2")]
    #[inline]
    pub(super) unsafe fn new_unchecked(needle: u8) -> OneSse2 {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { OneSse2(One::new(needle)) }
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
            if end.distance(start) < __m128i::BYTES {
                // SAFETY: We require the caller to pass valid start/end pointers.
                return fwd_byte_by_byte(start, end, |b| b == self.0.needle1());
            }
            // SAFETY: Building a `OneSse2` means it's safe to call 'sse2' routines.
            // Also, we've checked that our haystack is big enough to run on the
            // vector routine. Pointer validity is caller's responsibility.
            //
            // Note that we could call `self.0.find_raw` directly here. But that
            // means we'd have to annotate this routine with `target_feature`.
            // Which is fine, because this routine is `unsafe` anyway and the
            // `target_feature` obligation is met by virtue of building a `OneSse2`.
            // The real problem is that a routine with a `target_feature`
            // annotation generally can't be inlined into caller code unless the
            // caller code has the same target feature annotations. Which is maybe
            // okay for SSE2, but we do the same thing for AVX2 where caller code
            // probably usually doesn't have AVX2 enabled. That means that this
            // routine can be inlined which will handle some of the short-haystack
            // cases above without touching the architecture specific code.
            self.find_raw_impl(start, end)
        }
    }

    /// Execute a search using SSE2 vectors and routines.
    ///
    /// # Safety
    ///
    /// Same as [`OneSse2::find_raw`], except the distance between `start` and
    /// `end` must be at least the size of an SSE2 vector (in bytes).
    ///
    /// (The target feature safety obligation is automatically fulfilled by
    /// virtue of being a method on `OneSse2`, which can only be constructed
    /// when it is safe to call `sse2` routines.)
    #[target_feature(enable = "sse2")]
    #[inline]
    unsafe fn find_raw_impl(&self, start: *const u8, end: *const u8) -> Option<*const u8> {
        // SAFETY: the caller keeps what "Safety" above asks.
        unsafe { self.0.find_raw(start, end) }
    }
}

// ============================================================================
// Choice Definition
// ============================================================================

// The routine below dispatches to AVX2 or SSE2 based on what's available in
// the current environment. The secret sauce here is that we only check for
// which one to use approximately once, and then "cache" that choice into a
// global function pointer. Subsequent invocations then just call the
// appropriate function directly.

type RealFn = unsafe fn(u8, *const u8, *const u8) -> Option<*const u8>;

/// The routine chosen: a `RealFn`, `detect` until the first call.
static FN: AtomicPtr<()> = AtomicPtr::new(detect as *mut ());

/// # Safety
///
/// As for `OneAvx2::find_raw`, on a CPU that has SSE2 and AVX2.
#[target_feature(enable = "sse2", enable = "avx2")]
unsafe fn find_avx2(n1: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe { OneAvx2::new_unchecked(n1).find_raw(start, end) }
}

/// # Safety
///
/// As for `OneSse2::find_raw`, on a CPU that has SSE2.
#[target_feature(enable = "sse2")]
unsafe fn find_sse2(n1: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe { OneSse2::new_unchecked(n1).find_raw(start, end) }
}

/// # Safety
///
/// As for `memchr_raw`.
unsafe fn detect(n1: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe {
        let fun = if std::is_x86_feature_detected!("avx2") {
            find_avx2 as RealFn
        } else {
            // Compiled for a target that has SSE2.
            find_sse2 as RealFn
        };
        FN.store(fun as *mut (), Ordering::Relaxed);
        fun(n1, start, end)
    }
}

/// memchr, but using raw pointers to represent the haystack.
///
/// # Safety
///
/// Pointers must be valid. See `OneAvx2::find_raw`.
#[inline(always)]
pub(super) unsafe fn memchr_raw(n1: u8, start: *const u8, end: *const u8) -> Option<*const u8> {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe {
        // `FN` only ever holds a `RealFn`, and one that this CPU can run.
        let fun = FN.load(Ordering::Relaxed);
        std::mem::transmute::<*mut (), RealFn>(fun)(n1, start, end)
    }
}
