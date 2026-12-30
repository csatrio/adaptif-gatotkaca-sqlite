//! The hasher, optimized for speed, and the random state that builds it for a hash map.
//
// From foldhash 0.2.0, `src/fast.rs` (https://github.com/orlp/foldhash).
// Copyright (c) 2024 Orson Peters. Zlib license: see `LICENSE` in this folder.
// ALTERED from the original: the fixed and seedable states, the nightly-only method, the methods for integers wider than a
// byte (no key here has one: std hashes them as bytes) and unused derives are left out, and fields are ordered by size.

// ============================================================================
// Import Definition
// ============================================================================

use super::mix::{folded_multiply, hash_bytes_long, hash_bytes_short, rotate_right};
use super::seed::{GlobalSeed, SharedSeed, gen_per_hasher_seed};
use std::hash::{BuildHasher, Hasher};

// ============================================================================
// Hasher Definition
// ============================================================================

/// A [`Hasher`] instance implementing foldhash, optimized for speed.
///
/// While you can create one directly with [`FoldHasher::with_seed`], you
/// most likely want to use [`RandomState`] to create [`FoldHasher`]s.
pub(crate) struct FoldHasher<'a> {
    sponge: u128,
    accumulator: u64,
    seeds: &'a [u64; 6],
    sponge_len: u8,
}

impl<'a> FoldHasher<'a> {
    /// Initializes this [`FoldHasher`] with the given per-hasher seed and
    /// [`SharedSeed`].
    #[inline]
    pub(crate) const fn with_seed(
        per_hasher_seed: u64,
        shared_seed: &'a SharedSeed,
    ) -> FoldHasher<'a> {
        FoldHasher {
            sponge: 0,
            accumulator: per_hasher_seed,
            seeds: &shared_seed.seeds,
            sponge_len: 0,
        }
    }
}

impl Hasher for FoldHasher<'_> {
    #[inline(always)]
    fn write(&mut self, bytes: &[u8]) {
        // We perform overlapping reads in the byte hash which could lead to
        // trivial length-extension attacks. These should be defeated by
        // adding a length-dependent rotation on our unpredictable seed
        // which costs only a single cycle (or none if executed with
        // instruction-level parallelism).
        let len = bytes.len();
        self.accumulator = rotate_right(self.accumulator, len as u32);
        if len <= 16 {
            self.accumulator = hash_bytes_short(bytes, self.accumulator, self.seeds);
        } else {
            // SAFETY: we checked that the length is > 16 bytes.
            unsafe {
                self.accumulator = hash_bytes_long(bytes, self.accumulator, self.seeds);
            }
        }
    }

    /// What ends a text: `str` hashes a `0xff` after its bytes.
    #[inline(always)]
    fn write_u8(&mut self, i: u8) {
        if self.sponge_len as usize + 8 > 128 {
            let lo = self.sponge as u64;
            let hi = (self.sponge >> 64) as u64;
            self.accumulator = folded_multiply(lo ^ self.accumulator, hi ^ self.seeds[0]);
            self.sponge = i.into();
            self.sponge_len = 8;
        } else {
            self.sponge |= u128::from(i) << self.sponge_len;
            self.sponge_len += 8;
        }
    }

    #[inline(always)]
    fn finish(&self) -> u64 {
        if self.sponge_len > 0 {
            let lo = self.sponge as u64;
            let hi = (self.sponge >> 64) as u64;
            folded_multiply(lo ^ self.accumulator, hi ^ self.seeds[0])
        } else {
            self.accumulator
        }
    }
}

// ============================================================================
// Random State Definition
// ============================================================================

/// A [`BuildHasher`] for [`FoldHasher`] that is randomly initialized.
pub(crate) struct RandomState {
    per_hasher_seed: u64,
    global_seed: GlobalSeed,
}

impl Default for RandomState {
    #[inline(always)]
    fn default() -> Self {
        Self {
            per_hasher_seed: gen_per_hasher_seed(),
            global_seed: GlobalSeed::new(),
        }
    }
}

impl BuildHasher for RandomState {
    type Hasher = FoldHasher<'static>;

    #[inline(always)]
    fn build_hasher(&self) -> FoldHasher<'static> {
        FoldHasher::with_seed(self.per_hasher_seed, self.global_seed.get())
    }
}
