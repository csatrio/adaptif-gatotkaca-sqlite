//! Validating with NEON.
//
// From simdutf8 0.1.5, `src/implementation/aarch64/mod.rs` (https://github.com/rusticstuff/simdutf8), by Hans Kratz.
// MIT license: see `LICENSE` in this folder.
// ALTERED from the original: `compat` is left out, and `mod.rs` chooses whether this file is there.

use super::fallback::{Utf8Error, validate_utf8_basic_fallback};
use super::helpers::SIMD_CHUNK_SIZE;
use super::neon;

#[inline]
pub(super) unsafe fn validate_utf8_basic(input: &[u8]) -> Result<(), Utf8Error> {
    if input.len() < SIMD_CHUNK_SIZE {
        return validate_utf8_basic_fallback(input);
    }

    validate_utf8_basic_neon(input)
}

#[inline(never)]
unsafe fn validate_utf8_basic_neon(input: &[u8]) -> Result<(), Utf8Error> {
    neon::validate_utf8_basic(input)
}
