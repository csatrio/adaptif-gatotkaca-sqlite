//! What the crate calls: whether bytes are UTF-8.
//
// From simdutf8 0.1.5, `src/basic.rs` and `src/implementation/mod.rs` (https://github.com/rusticstuff/simdutf8), by Hans Kratz.
// MIT license: see `LICENSE` in this folder.
// ALTERED from the original: `from_utf8_mut`, `imp` and wasm32 are left out.

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use super::aarch64::validate_utf8_basic;
use super::fallback::Utf8Error;
#[cfg(not(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
)))]
use super::fallback::validate_utf8_basic_fallback as validate_utf8_basic;
#[cfg(target_arch = "x86_64")]
use super::x86_64::validate_utf8_basic;
use core::str::from_utf8_unchecked;

/// Analogue to [`std::str::from_utf8()`].
///
/// Checks if the passed byte sequence is valid UTF-8 and returns an
/// [`str`] reference to the passed byte slice wrapped in `Ok()` if it is.
///
/// # Errors
/// Will return the zero-sized Err([`Utf8Error`]) on if the input contains invalid UTF-8.
#[inline]
pub(crate) fn from_utf8(input: &[u8]) -> Result<&str, Utf8Error> {
    // SAFETY: the validators run only on a CPU that has what they need (`x86_64.rs` asks it, `mod.rs` the target), and the
    // bytes become text only once they are found to be valid.
    unsafe {
        validate_utf8_basic(input)?;
        Ok(from_utf8_unchecked(input))
    }
}
