//! Arithmetic on pointers, and comparing what two of them point to.
//
// From memchr 2.8.4, `src/ext.rs` and `src/arch/all/mod.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: only what is used here is kept, `as_usize` is the standard `addr`, and the
// bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Pointer Definition
// ============================================================================

/// A trait for adding some helper routines to pointers.
pub(super) trait Pointer {
    /// Returns the distance, in units of `T`, between `self` and `origin`.
    ///
    /// # Safety
    ///
    /// Same as `ptr::offset_from` in addition to `self >= origin`.
    unsafe fn distance(self, origin: Self) -> usize;
}

impl<T> Pointer for *const T {
    unsafe fn distance(self, origin: *const T) -> usize {
        // SAFETY: the caller keeps what "Safety" of the trait asks.
        unsafe { usize::try_from(self.offset_from(origin)).unwrap_unchecked() }
    }
}

// ============================================================================
// Comparison Definition
// ============================================================================

/// Compare `n` bytes at the given pointers for equality.
///
/// This returns true if and only if `*x.add(i) == *y.add(i)` for all
/// `0 <= i < n`.
///
/// # Inlining
///
/// This routine is marked `inline(always)`. If you want to call this function
/// in a way that is not always inlined, you'll need to wrap a call to it in
/// another function that is marked as `inline(never)` or just `inline`.
///
/// # Motivation
///
/// Why not use slice equality instead? Well, slice equality usually results in
/// a call out to the current platform's `libc` which might not be inlineable
/// or have other overhead. This routine isn't guaranteed to be a win, but it
/// might be in some cases.
///
/// # Safety
///
/// * Both `x` and `y` must be valid for reads of up to `n` bytes.
/// * Both `x` and `y` must point to an initialized value.
/// * Both `x` and `y` must each point to an allocated object and
///   must either be in bounds or at most one byte past the end of the
///   allocated object. `x` and `y` do not need to point to the same allocated
///   object, but they may.
/// * Both `x` and `y` must be _derived from_ a pointer to their respective
///   allocated objects.
/// * The distance between `x` and `x+n` must not overflow `isize`. Similarly
///   for `y` and `y+n`.
/// * The distance being in bounds must not rely on "wrapping around" the
///   address space.
#[inline(always)]
pub(super) unsafe fn is_equal_raw(mut x: *const u8, mut y: *const u8, mut n: usize) -> bool {
    // SAFETY: the caller keeps what "Safety" above asks.
    unsafe {
        // When we have 4 or more bytes to compare, then proceed in chunks of 4 at
        // a time using unaligned loads.
        //
        // Also, why do 4 byte loads instead of, say, 8 byte loads? The reason is
        // that this particular version of memcmp is likely to be called with tiny
        // needles. That means that if we do 8 byte loads, then a higher proportion
        // of memcmp calls will use the slower variant above. With that said, this
        // is a hypothesis and is only loosely supported by benchmarks. There's
        // likely some improvement that could be made here. The main thing here
        // though is to optimize for latency, not throughput.

        // SAFETY: The caller is responsible for ensuring the pointers we get are
        // valid and readable for at least `n` bytes. We also do unaligned loads,
        // so there's no need to ensure we're aligned. (This is justified by this
        // routine being specifically for short strings.)
        while n >= 4 {
            let vx = x.cast::<u32>().read_unaligned();
            let vy = y.cast::<u32>().read_unaligned();
            if vx != vy {
                return false;
            }
            x = x.add(4);
            y = y.add(4);
            n -= 4;
        }
        // If we don't have enough bytes to do 4-byte at a time loads, then
        // do partial loads. Note that I used to have a byte-at-a-time
        // loop here and that turned out to be quite a bit slower for the
        // memmem/pathological/defeat-simple-vector-alphabet benchmark.
        if n >= 2 {
            let vx = x.cast::<u16>().read_unaligned();
            let vy = y.cast::<u16>().read_unaligned();
            if vx != vy {
                return false;
            }
            x = x.add(2);
            y = y.add(2);
            n -= 2;
        }
        n == 0 || x.read() == y.read()
    }
}
