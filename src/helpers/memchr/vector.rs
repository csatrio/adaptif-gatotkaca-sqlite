//! What the searches need of a vector: loading, comparing, and turning a comparison into offsets.
//
// From memchr 2.8.4, `src/vector.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: wasm32 and the operations not used here are left out, the types' modules are part of
// this one, and the bodies of unsafe functions are in `unsafe` blocks.

// ============================================================================
// Import Definition
// ============================================================================

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use std::arch::aarch64::*;
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
use std::arch::x86_64::*;

// ============================================================================
// Vector Trait Definition
// ============================================================================

/// A trait for describing vector operations used by vectorized searchers.
///
/// The trait is highly constrained to low level vector operations needed.
/// In general, it was invented mostly to be generic over x86's __m128i and
/// __m256i types. It also supports aarch64 128-bit vector types.
///
/// # Safety
///
/// All methods are not safe since they are intended to be implemented using
/// vendor intrinsics, which are also not safe. Callers must ensure that the
/// appropriate target features are enabled in the calling function, and that
/// the current CPU supports them. All implementations should avoid marking the
/// routines with #[target_feature] and instead mark them as #[inline(always)]
/// to ensure they get appropriately inlined. (inline(always) cannot be used
/// with target_feature.)
pub(super) trait Vector: Copy + std::fmt::Debug {
    /// The number of bytes in the vector. That is, this is the size of the
    /// vector in memory.
    const BYTES: usize;
    /// The bits that must be zero in order for a `*const u8` pointer to be
    /// correctly aligned to read vector values.
    const ALIGN: usize;

    /// The type of the value returned by `Vector::cmpeq`.
    ///
    /// This supports abstracting over comparisons. For SSE2 and AVX2,
    /// comparisons return vectors. But in AVX-512, comparisons return scalar
    /// masks directly. The latter avoids the need for a separate `movemask`
    /// operation.
    type Eq: CmpEq;

    /// Create a vector with 8-bit lanes with the given byte repeated into each
    /// lane.
    unsafe fn splat(byte: u8) -> Self;

    /// Read a vector-size number of bytes from the given pointer. The pointer
    /// must be aligned to the size of the vector.
    ///
    /// # Safety
    ///
    /// Callers must guarantee that at least `BYTES` bytes are readable from
    /// `data` and that `data` is aligned to a `BYTES` boundary.
    unsafe fn load_aligned(data: *const u8) -> Self;

    /// Read a vector-size number of bytes from the given pointer. The pointer
    /// does not need to be aligned.
    ///
    /// # Safety
    ///
    /// Callers must guarantee that at least `BYTES` bytes are readable from
    /// `data`.
    unsafe fn load_unaligned(data: *const u8) -> Self;

    /// _mm_cmpeq_epi8 or _mm256_cmpeq_epi8
    unsafe fn cmpeq(self, vector2: Self) -> Self::Eq;
}

pub(super) trait CmpEq: Copy + std::fmt::Debug {
    /// The type of the value returned by `CmpEq::movemask`.
    ///
    /// This supports abstracting over the specific representation used in
    /// order to accommodate different representations in different ISAs.
    type Mask: MoveMask;

    /// _mm_movemask_epi8 or _mm256_movemask_epi8
    unsafe fn movemask(self) -> Self::Mask;

    /// _mm_and_si128 or _mm256_and_si256
    unsafe fn and(self, vector2: Self) -> Self;

    /// _mm_or or _mm256_or_si256
    unsafe fn or(self, vector2: Self) -> Self;

    /// Returns true if and only if `Self::movemask` would return a mask that
    /// contains at least one non-zero bit.
    unsafe fn movemask_will_have_non_zero(self) -> bool {
        // SAFETY: as the caller ensures for `movemask`.
        unsafe { self.movemask().has_non_zero() }
    }
}

/// A trait that abstracts over a vector-to-scalar operation called
/// "move mask."
///
/// On x86-64, this is `_mm_movemask_epi8` for SSE2 and `_mm256_movemask_epi8`
/// for AVX2. It takes a vector of `u8` lanes and returns a scalar where the
/// `i`th bit is set if and only if the most significant bit in the `i`th lane
/// of the vector is set. The simd128 ISA for wasm32 also supports this
/// exact same operation natively.
///
/// ... But aarch64 doesn't. So we have to fake it with more instructions and
/// a slightly different representation. We could do extra work to unify the
/// representations, but then would require additional costs in the hot path
/// for `memchr` and `packedpair`. So instead, we abstraction over the specific
/// representation with this trait and define the operations we actually need.
pub(super) trait MoveMask: Copy + std::fmt::Debug {
    /// Return a mask that is all zeros except for the least significant `n`
    /// lanes in a corresponding vector.
    fn all_zeros_except_least_significant(n: usize) -> Self;

    /// Returns true if and only if this mask has a a non-zero bit anywhere.
    fn has_non_zero(self) -> bool;

    /// Does a bitwise `and` operation between `self` and `other`.
    fn and(self, other: Self) -> Self;

    /// Returns a mask that is equivalent to `self` but with the least
    /// significant 1-bit set to 0.
    fn clear_least_significant_bit(self) -> Self;

    /// Returns the offset of the first non-zero lane this mask represents.
    fn first_offset(self) -> usize;
}

// ============================================================================
// x86_64 Definition
// ============================================================================

/// This is a "sensible" movemask implementation where each bit represents
/// whether the most significant bit is set in each corresponding lane of a
/// vector. This is used on x86-64 and wasm, but such a mask is more expensive
/// to get on aarch64 so we use something a little different.
///
/// We call this "sensible" because this is what we get using native sse/avx
/// movemask instructions. But neon has no such native equivalent.
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
#[derive(Clone, Copy, Debug)]
pub(super) struct SensibleMoveMask(u32);

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl SensibleMoveMask {
    /// Get the mask in a form suitable for computing offsets.
    ///
    /// Basically, this normalizes to little endian. On big endian, this swaps
    /// the bytes.
    #[inline(always)]
    fn get_for_offset(self) -> u32 {
        #[cfg(target_endian = "big")]
        {
            self.0.swap_bytes()
        }
        #[cfg(target_endian = "little")]
        {
            self.0
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl MoveMask for SensibleMoveMask {
    #[inline(always)]
    fn all_zeros_except_least_significant(n: usize) -> SensibleMoveMask {
        debug_assert!(n < 32);
        SensibleMoveMask(!((1 << n) - 1))
    }

    #[inline(always)]
    fn has_non_zero(self) -> bool {
        self.0 != 0
    }

    #[inline(always)]
    fn and(self, other: SensibleMoveMask) -> SensibleMoveMask {
        SensibleMoveMask(self.0 & other.0)
    }

    #[inline(always)]
    fn clear_least_significant_bit(self) -> SensibleMoveMask {
        SensibleMoveMask(self.0 & (self.0 - 1))
    }

    #[inline(always)]
    fn first_offset(self) -> usize {
        // We are dealing with little endian here (and if we aren't, we swap
        // the bytes so we are in practice), where the most significant byte
        // is at a higher address. That means the least significant bit that
        // is set corresponds to the position of our first matching byte.
        // That position corresponds to the number of zeros after the least
        // significant bit.
        self.get_for_offset().trailing_zeros() as usize
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl Vector for __m128i {
    const BYTES: usize = 16;
    const ALIGN: usize = Self::BYTES - 1;

    type Eq = __m128i;

    #[inline(always)]
    unsafe fn splat(byte: u8) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_set1_epi8(byte as i8) }
    }

    #[inline(always)]
    unsafe fn load_aligned(data: *const u8) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_load_si128(data as *const __m128i) }
    }

    #[inline(always)]
    unsafe fn load_unaligned(data: *const u8) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_loadu_si128(data as *const __m128i) }
    }

    #[inline(always)]
    unsafe fn cmpeq(self, vector2: Self) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_cmpeq_epi8(self, vector2) }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl CmpEq for __m128i {
    type Mask = SensibleMoveMask;

    #[inline(always)]
    unsafe fn movemask(self) -> SensibleMoveMask {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { SensibleMoveMask(_mm_movemask_epi8(self) as u32) }
    }

    #[inline(always)]
    unsafe fn and(self, vector2: Self) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_and_si128(self, vector2) }
    }

    #[inline(always)]
    unsafe fn or(self, vector2: Self) -> __m128i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm_or_si128(self, vector2) }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl Vector for __m256i {
    const BYTES: usize = 32;
    const ALIGN: usize = Self::BYTES - 1;

    type Eq = __m256i;

    #[inline(always)]
    unsafe fn splat(byte: u8) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_set1_epi8(byte as i8) }
    }

    #[inline(always)]
    unsafe fn load_aligned(data: *const u8) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_load_si256(data as *const __m256i) }
    }

    #[inline(always)]
    unsafe fn load_unaligned(data: *const u8) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_loadu_si256(data as *const __m256i) }
    }

    #[inline(always)]
    unsafe fn cmpeq(self, vector2: Self) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_cmpeq_epi8(self, vector2) }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
impl CmpEq for __m256i {
    type Mask = SensibleMoveMask;

    #[inline(always)]
    unsafe fn movemask(self) -> SensibleMoveMask {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { SensibleMoveMask(_mm256_movemask_epi8(self) as u32) }
    }

    #[inline(always)]
    unsafe fn and(self, vector2: Self) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_and_si256(self, vector2) }
    }

    #[inline(always)]
    unsafe fn or(self, vector2: Self) -> __m256i {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { _mm256_or_si256(self, vector2) }
    }
}

// ============================================================================
// aarch64 Definition
// ============================================================================

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
impl Vector for uint8x16_t {
    const BYTES: usize = 16;
    const ALIGN: usize = Self::BYTES - 1;

    type Eq = uint8x16_t;

    #[inline(always)]
    unsafe fn splat(byte: u8) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { vdupq_n_u8(byte) }
    }

    #[inline(always)]
    unsafe fn load_aligned(data: *const u8) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe {
            // I've tried `data.cast::<uint8x16_t>().read()` instead, but
            // couldn't observe any benchmark differences.
            Self::load_unaligned(data)
        }
    }

    #[inline(always)]
    unsafe fn load_unaligned(data: *const u8) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { vld1q_u8(data) }
    }

    #[inline(always)]
    unsafe fn cmpeq(self, vector2: Self) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { vceqq_u8(self, vector2) }
    }
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
impl CmpEq for uint8x16_t {
    type Mask = NeonMoveMask;

    #[inline(always)]
    #[cfg(target_endian = "little")]
    unsafe fn movemask(self) -> NeonMoveMask {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe {
            let asu16s = vreinterpretq_u16_u8(self);
            let mask = vshrn_n_u16(asu16s, 4);
            let asu64 = vreinterpret_u64_u8(mask);
            let scalar64 = vget_lane_u64(asu64, 0);
            NeonMoveMask(scalar64 & 0x8888888888888888)
        }
    }

    #[inline(always)]
    #[cfg(target_endian = "big")]
    unsafe fn movemask(self) -> NeonMoveMask {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe {
            // Swap the endianness of each 16-bit input.
            let asu16s = vreinterpretq_u16_u8(vrev16q_u8(self));
            let mask = vshrn_n_u16(asu16s, 4);
            let asu64 = vreinterpret_u64_u8(mask);
            // Use `swap_bytes` to swap the endianness of the 64-bit output.
            let scalar64 = vget_lane_u64(asu64, 0).swap_bytes();
            NeonMoveMask(scalar64 & 0x8888888888888888)
        }
    }

    #[inline(always)]
    unsafe fn and(self, vector2: Self) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { vandq_u8(self, vector2) }
    }

    #[inline(always)]
    unsafe fn or(self, vector2: Self) -> uint8x16_t {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe { vorrq_u8(self, vector2) }
    }

    /// This is the only interesting implementation of this routine.
    /// Basically, instead of doing the "shift right narrow" dance, we use
    /// adjacent folding max to determine whether there are any non-zero
    /// bytes in our mask. If there are, *then* we'll do the "shift right
    /// narrow" dance. In benchmarks, this does lead to slightly better
    /// throughput, but the win doesn't appear huge.
    #[inline(always)]
    unsafe fn movemask_will_have_non_zero(self) -> bool {
        // SAFETY: the caller ensures that the CPU has these instructions and that what is read may be.
        unsafe {
            let low = vreinterpretq_u64_u8(vpmaxq_u8(self, self));
            vgetq_lane_u64(low, 0) != 0
        }
    }
}

/// Neon doesn't have a `movemask` that works like the one in x86-64, so we
/// wind up using a different method[1]. The different method also produces
/// a mask, but 4 bits are set in the neon case instead of a single bit set
/// in the x86-64 case. We do an extra step to zero out 3 of the 4 bits,
/// but we still wind up with at least 3 zeroes between each set bit. This
/// generally means that we need to do some division by 4 before extracting
/// offsets.
///
/// In fact, the existence of this type is the entire reason that we have
/// the `MoveMask` trait in the first place. This basically lets us keep
/// the different representations of masks without being forced to unify
/// them into a single representation, which could result in extra and
/// unnecessary work.
///
/// [1]: https://community.arm.com/arm-community-blogs/b/infrastructure-solutions-blog/posts/porting-x86-vector-bitmask-optimizations-to-arm-neon
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[derive(Clone, Copy, Debug)]
pub(super) struct NeonMoveMask(u64);

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
impl NeonMoveMask {
    /// Get the mask in a form suitable for computing offsets.
    ///
    /// The mask is always already in host-endianness, so this is a no-op.
    #[inline(always)]
    fn get_for_offset(self) -> u64 {
        self.0
    }
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
impl MoveMask for NeonMoveMask {
    #[inline(always)]
    fn all_zeros_except_least_significant(n: usize) -> NeonMoveMask {
        debug_assert!(n < 16);
        NeonMoveMask(!(((1 << n) << 2) - 1))
    }

    #[inline(always)]
    fn has_non_zero(self) -> bool {
        self.0 != 0
    }

    #[inline(always)]
    fn and(self, other: NeonMoveMask) -> NeonMoveMask {
        NeonMoveMask(self.0 & other.0)
    }

    #[inline(always)]
    fn clear_least_significant_bit(self) -> NeonMoveMask {
        NeonMoveMask(self.0 & (self.0 - 1))
    }

    #[inline(always)]
    fn first_offset(self) -> usize {
        // We are dealing with little endian here (and if we aren't,
        // we swap the bytes so we are in practice), where the most
        // significant byte is at a higher address. That means the least
        // significant bit that is set corresponds to the position of our
        // first matching byte. That position corresponds to the number of
        // zeros after the least significant bit.
        //
        // Note that unlike `SensibleMoveMask`, this mask has its bits
        // spread out over 64 bits instead of 16 bits (for a 128 bit
        // vector). Namely, where as x86-64 will turn
        //
        //   0x00 0xFF 0x00 0x00 0xFF
        //
        // into 10010, our neon approach will turn it into
        //
        //   10000000000010000000
        //
        // And this happens because neon doesn't have a native `movemask`
        // instruction, so we kind of fake it[1]. Thus, we divide the
        // number of trailing zeros by 4 to get the "real" offset.
        //
        // [1]: https://community.arm.com/arm-community-blogs/b/infrastructure-solutions-blog/posts/porting-x86-vector-bitmask-optimizations-to-arm-neon
        (self.get_for_offset().trailing_zeros() >> 2) as usize
    }
}
