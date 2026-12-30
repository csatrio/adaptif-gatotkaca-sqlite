//! Validating with AVX2 or SSE4.2, whichever the CPU has.
//
// From simdutf8 0.1.5, `src/implementation/x86/mod.rs` (https://github.com/rusticstuff/simdutf8), by Hans Kratz.
// MIT license: see `LICENSE` in this folder.
// ALTERED from the original: 32-bit x86, `no_std` and `compat` are left out. `ValidateUtf8Fn` is from `src/implementation/mod.rs`.

use super::avx2;
use super::fallback::{Utf8Error, validate_utf8_basic_fallback};
use super::helpers::SIMD_CHUNK_SIZE;
#[cfg(not(target_feature = "avx2"))]
use super::sse42;

// UTF-8 validation function types

#[cfg(not(target_feature = "avx2"))]
type ValidateUtf8Fn = unsafe fn(input: &[u8]) -> Result<(), Utf8Error>;

// validate_utf8_basic() std: implementation auto-selection

#[cfg(not(target_feature = "avx2"))]
#[inline]
pub(super) unsafe fn validate_utf8_basic(input: &[u8]) -> core::result::Result<(), Utf8Error> {
    use core::mem;
    use std::sync::atomic::{AtomicPtr, Ordering};

    type FnRaw = *mut ();

    static FN: AtomicPtr<()> = AtomicPtr::new(get_fastest as FnRaw);

    unsafe fn get_fastest(input: &[u8]) -> core::result::Result<(), Utf8Error> {
        let fun = get_fastest_available_implementation_basic();
        FN.store(fun as FnRaw, Ordering::Relaxed);
        (fun)(input)
    }

    if input.len() < SIMD_CHUNK_SIZE {
        return validate_utf8_basic_fallback(input);
    }

    let fun = FN.load(Ordering::Relaxed);
    mem::transmute::<FnRaw, ValidateUtf8Fn>(fun)(input)
}

#[cfg(not(target_feature = "avx2"))]
#[inline]
fn get_fastest_available_implementation_basic() -> ValidateUtf8Fn {
    if std::is_x86_feature_detected!("avx2") {
        avx2::validate_utf8_basic
    } else if std::is_x86_feature_detected!("sse4.2") {
        sse42::validate_utf8_basic
    } else {
        validate_utf8_basic_fallback
    }
}

// validate_utf8_basic() implementation selection by config

#[cfg(target_feature = "avx2")]
pub(super) unsafe fn validate_utf8_basic(input: &[u8]) -> core::result::Result<(), Utf8Error> {
    if input.len() < SIMD_CHUNK_SIZE {
        return validate_utf8_basic_fallback(input);
    }

    validate_utf8_basic_avx2(input)
}

#[cfg(target_feature = "avx2")]
#[inline(never)]
unsafe fn validate_utf8_basic_avx2(input: &[u8]) -> core::result::Result<(), Utf8Error> {
    avx2::validate_utf8_basic(input)
}
