//! What the validation with vectors shares.
//
// From simdutf8 0.1.5, `src/implementation/helpers.rs` (https://github.com/rusticstuff/simdutf8), by Hans Kratz.
// MIT license: see `LICENSE` in this folder.
// ALTERED from the original: what `compat` alone needs is left out, and what a target does not use is behind a `cfg`.

pub(super) unsafe fn memcpy_unaligned_nonoverlapping_inline_opt_lt_64(
    mut src: *const u8,
    mut dest: *mut u8,
    mut len: usize,
) {
    // This gets properly auto-vectorized on AVX 2 and SSE 4.2
    #[inline]
    unsafe fn memcpy_u64(src: &mut *const u8, dest: &mut *mut u8) {
        dest.cast::<u64>()
            .write_unaligned(src.cast::<u64>().read_unaligned());
        *src = src.offset(8);
        *dest = dest.offset(8);
    }
    if len >= 32 {
        memcpy_u64(&mut src, &mut dest);
        memcpy_u64(&mut src, &mut dest);
        memcpy_u64(&mut src, &mut dest);
        memcpy_u64(&mut src, &mut dest);
        len -= 32;
    }
    if len >= 16 {
        memcpy_u64(&mut src, &mut dest);
        memcpy_u64(&mut src, &mut dest);
        len -= 16;
    }
    if len >= 8 {
        memcpy_u64(&mut src, &mut dest);
        len -= 8;
    }
    while len > 0 {
        *dest = *src;
        src = src.offset(1);
        dest = dest.offset(1);
        len -= 1;
    }
}

pub(super) const SIMD_CHUNK_SIZE: usize = 64;

#[repr(C, align(32))]
pub(super) struct Utf8CheckAlgorithm<T> {
    pub(super) prev: T,
    pub(super) incomplete: T,
    pub(super) error: T,
}

#[cfg(not(target_feature = "avx2"))]
#[repr(C, align(16))]
pub(super) struct TempSimdChunkA16(pub(super) [u8; SIMD_CHUNK_SIZE]);

#[cfg(not(target_feature = "avx2"))]
impl TempSimdChunkA16 {
    #[inline]
    pub(super) const fn new() -> Self {
        Self([0; SIMD_CHUNK_SIZE])
    }
}

#[cfg(target_arch = "x86_64")]
#[repr(C, align(32))]
pub(super) struct TempSimdChunkA32(pub(super) [u8; SIMD_CHUNK_SIZE]);

#[cfg(target_arch = "x86_64")]
impl TempSimdChunkA32 {
    #[inline]
    pub(super) const fn new() -> Self {
        Self([0; SIMD_CHUNK_SIZE])
    }
}

#[derive(Clone, Copy)]
pub(super) struct SimdU8Value<T>(pub(super) T)
where
    T: Copy;
