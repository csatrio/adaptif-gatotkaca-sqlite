//! simdutf8, the check that bytes are UTF-8 with SIMD: the part of it this crate uses, instead of a dependency on the crate.
//!
//! From simdutf8 0.1.5 (<https://github.com/rusticstuff/simdutf8>), by Hans Kratz, under the MIT license (`LICENSE` in this
//! folder; the original may be taken under Apache-2.0 too). This is an ALTERED version, not the original: it keeps
//! `basic::from_utf8`, on x86_64 (AVX2, SSE4.2), aarch64 (NEON) and without vectors, and leaves out the rest. The code that is
//! kept is the original's, word for word; the head of each file says what is left out or moved.
//!
//! One fix is newer than 0.1.5: `algorithm.rs` says which.
//!
//! `basic.rs` is what the crate calls. `x86_64.rs` and `aarch64.rs` choose the code for the CPU.

// Kept word for word (owner), the original has neither `unsafe` blocks in its unsafe functions nor fewer arguments.
#![allow(unsafe_op_in_unsafe_fn, clippy::too_many_arguments)]

// First: the files below use its macros.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[macro_use]
mod algorithm;

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod aarch64;
#[cfg(target_arch = "x86_64")]
mod avx2;
pub(crate) mod basic;
mod fallback;
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod helpers;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon;
#[cfg(all(target_arch = "x86_64", not(target_feature = "avx2")))]
mod sse42;
#[cfg(target_arch = "x86_64")]
mod x86_64;
