//! `memmem`: finding a word in a slice, once or each time it is there.
//
// From memchr 2.8.4, `src/memmem/mod.rs` and `searcher.rs` (https://github.com/BurntSushi/memchr).
// Copyright (c) 2015 Andrew Gallant. MIT license: see `LICENSE` in this folder.
// ALTERED from the original: a finder borrows its needle, the kinds of search are an enum, and only two are kept: vectors
// for a needle of 2 to 32 bytes, and Rabin-Karp for any other, for short text and where there are no vectors. The original
// has Two-Way there, which stays linear however long the needle: Rabin-Karp takes `needle * haystack` at worst.

// ============================================================================
// Import Definition
// ============================================================================

use super::rabinkarp::RabinKarp;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use super::{packedpair_aarch64::FinderNeon, pair::Pair};
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
use super::{
    packedpair_x86_64::{FinderAvx2, FinderSse2},
    pair::Pair,
};

// ============================================================================
// Search Definition
// ============================================================================

/// Returns the index of the first occurrence of the given needle.
///
/// Note that if you're are searching for the same needle in many different
/// small haystacks, it may be faster to initialize a [`Finder`] once,
/// and reuse it for each search.
#[inline]
pub(crate) fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if haystack.len() < 64 {
        RabinKarp::new(needle).find(haystack, needle)
    } else {
        Finder::new(needle).find(haystack)
    }
}

/// A single substring searcher fixed to a particular needle.
///
/// The purpose of this type is to permit callers to construct a substring
/// searcher that can be used to search haystacks without the overhead of
/// constructing the searcher in the first place.
pub(crate) struct Finder<'n> {
    kind: SearcherKind,
    needle: &'n [u8],
    rabinkarp: RabinKarp,
}

/// The vectors a search runs on, if any: chosen when the finder is made, by its
/// needle and the CPU.
enum SearcherKind {
    RabinKarp,
    #[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
    Avx2(FinderAvx2),
    #[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
    Sse2(FinderSse2),
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    Neon(FinderNeon),
}

impl SearcherKind {
    /// The longest needle searched for with vectors.
    ///
    /// In reality, there is no hard max here. The vector code can handle any
    /// length needle. Instead, this is a heuristic and a bound guaranteeing its
    /// linear time complexity.
    #[cfg(any(
        all(target_arch = "x86_64", target_feature = "sse2"),
        all(target_arch = "aarch64", target_feature = "neon")
    ))]
    const MAX_LEN: usize = 32;

    #[cfg(any(
        all(target_arch = "x86_64", target_feature = "sse2"),
        all(target_arch = "aarch64", target_feature = "neon")
    ))]
    #[inline]
    fn new(needle: &[u8]) -> SearcherKind {
        // BRANCH: too long, or (`None`) shorter than two bytes
        let pair = match Pair::new(needle) {
            Some(pair) if needle.len() <= Self::MAX_LEN => pair,
            _ => return SearcherKind::RabinKarp,
        };
        #[cfg(target_arch = "x86_64")]
        {
            FinderAvx2::with_pair(needle, pair).map_or_else(
                || SearcherKind::Sse2(FinderSse2::with_pair(needle, pair)),
                SearcherKind::Avx2,
            )
        }
        #[cfg(target_arch = "aarch64")]
        {
            SearcherKind::Neon(FinderNeon::with_pair(needle, pair))
        }
    }

    #[cfg(not(any(
        all(target_arch = "x86_64", target_feature = "sse2"),
        all(target_arch = "aarch64", target_feature = "neon")
    )))]
    fn new(_needle: &[u8]) -> SearcherKind {
        SearcherKind::RabinKarp
    }
}

impl<'n> Finder<'n> {
    /// Create a new finder for the given needle.
    #[inline]
    pub(crate) fn new<B: ?Sized + AsRef<[u8]>>(needle: &'n B) -> Finder<'n> {
        let needle = needle.as_ref();
        Finder {
            kind: SearcherKind::new(needle),
            needle,
            rabinkarp: RabinKarp::new(needle),
        }
    }

    /// Returns the index of the first occurrence of this needle in the given
    /// haystack.
    #[inline]
    pub(crate) fn find(&self, haystack: &[u8]) -> Option<usize> {
        match &self.kind {
            #[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
            SearcherKind::Avx2(finder) if haystack.len() >= finder.min_haystack_len() => {
                finder.find(haystack, self.needle)
            }
            #[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
            SearcherKind::Sse2(finder) if haystack.len() >= finder.min_haystack_len() => {
                finder.find(haystack, self.needle)
            }
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            SearcherKind::Neon(finder) if haystack.len() >= finder.min_haystack_len() => {
                finder.find(haystack, self.needle)
            }
            // BRANCH: no vectors for this needle, or a haystack shorter than one
            _ => self.rabinkarp.find(haystack, self.needle),
        }
    }

    /// Returns an iterator over all non-overlapping occurrences of a substring
    /// in a haystack.
    #[inline]
    pub(crate) fn find_iter<'a>(&'a self, haystack: &'a [u8]) -> FindIter<'a> {
        FindIter {
            haystack,
            finder: self,
            pos: 0,
        }
    }

    /// Returns the needle that this finder searches for.
    #[inline]
    pub(crate) fn needle(&self) -> &'n [u8] {
        self.needle
    }
}

/// An iterator over non-overlapping substring matches.
///
/// Matches are reported by the byte offset at which they begin.
pub(crate) struct FindIter<'a> {
    haystack: &'a [u8],
    finder: &'a Finder<'a>,
    pos: usize,
}

impl Iterator for FindIter<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        let haystack = self.haystack.get(self.pos..)?;
        let pos = self.pos + self.finder.find(haystack)?;
        self.pos = pos + self.finder.needle().len().max(1);
        Some(pos)
    }
}
