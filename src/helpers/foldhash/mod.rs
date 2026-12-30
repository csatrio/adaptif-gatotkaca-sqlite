//! foldhash, a fast hash for the keys of a hash map: the part of it this crate uses, instead of a dependency on the crate.
//!
//! From foldhash 0.2.0 (<https://github.com/orlp/foldhash>), copyright (c) 2024 Orson Peters, under the Zlib license (`LICENSE`
//! in this folder). This is an ALTERED version, not the original: it keeps the variant optimized for speed and its random
//! state, and leaves out the `quality` variant, the fixed and seedable states, the convenience types, `no_std`
//! and what only keys other than text need. The head
//! of each file says what else differs. The hashes are the original's.
//!
//! Not for cryptography, nor against someone who studies the running program to choose colliding keys.

pub(crate) mod fast;
mod mix;
pub(crate) mod seed;

pub(crate) use fast::RandomState;
