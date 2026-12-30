//! memchr, the search for a byte or a word with SIMD: the part of it this crate uses, instead of a dependency on the crate.
//!
//! From memchr 2.8.4 (<https://github.com/BurntSushi/memchr>), copyright (c) 2015 Andrew Gallant, under the MIT license
//! (`LICENSE` in this folder; the original may be taken under the Unlicense too). This is an ALTERED version, not the
//! original: it keeps the search for one byte and for a word, forwards, on x86_64 (SSE2, AVX2), aarch64 (NEON) and without
//! vectors, and leaves out the rest, unused derives too. The head of each file says what else differs.
//!
//! `find.rs` and `memmem.rs` are what the crate calls. Below them, `byte*.rs` look for a byte, `packedpair*.rs` and
//! `rabinkarp.rs` for a word.

#[cfg(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod byte;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod byte_aarch64;
#[cfg(not(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
)))]
mod byte_fallback;
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
mod byte_x86_64;
mod ext;
mod find;
pub(crate) mod memmem;
#[cfg(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod packedpair;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod packedpair_aarch64;
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
mod packedpair_x86_64;
#[cfg(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod pair;
mod rabinkarp;
mod slice;
#[cfg(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(target_arch = "aarch64", target_feature = "neon")
))]
mod vector;

pub(crate) use find::memchr;
