//! The error, and the check without vectors: the standard library's.
//
// From simdutf8 0.1.5, `src/basic.rs` and `src/implementation/mod.rs` (https://github.com/rusticstuff/simdutf8), by Hans Kratz.
// MIT license: see `LICENSE` in this folder.
// ALTERED from the original: the trait implementations of the error, which nothing uses, and `compat` are left out.

/// Simple zero-sized UTF-8 error.
///
/// No information is provided where the error occurred or how long the invalid byte
/// byte sequence is.
pub(crate) struct Utf8Error;

// fallback method implementations

#[inline]
pub(super) fn validate_utf8_basic_fallback(input: &[u8]) -> Result<(), Utf8Error> {
    match core::str::from_utf8(input) {
        Ok(_) => Ok(()),
        Err(_) => Err(Utf8Error {}),
    }
}
