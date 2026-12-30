//! `src/helpers/memchr/`, held against a search written plainly.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::memchr::{
    memchr,
    memmem::{self, Finder},
};

// ============================================================================
// Tests
// ============================================================================

/// Where `needle` is, from `from` on.
fn plain(text: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    (from..=text.len().checked_sub(needle.len())?).find(|&at| text[at..].starts_with(needle))
}

fn agree(text: &[u8], needle: &[u8]) {
    let context = || {
        let show = String::from_utf8_lossy;
        format!("{:?} in {:?}", show(needle), show(text))
    };
    assert_eq!(
        memmem::find(text, needle),
        plain(text, needle, 0),
        "{}",
        context()
    );
    let mut from = 0;
    let all = std::iter::from_fn(|| {
        let at = plain(text, needle, from)?;
        from = at + needle.len().max(1);
        Some(at)
    });
    assert!(Finder::new(needle).find_iter(text).eq(all), "{}", context());
}

/// Every length around the sizes of a vector and of the loops, and every place in it.
#[test]
fn a_byte_and_a_word_are_found_wherever_they_are() {
    for len in 0..200 {
        let mut text = vec![b'.'; len];
        assert_eq!(memchr(b'x', &text), None);
        agree(&text, b".x");
        for at in 0..len {
            text[at] = b'x';
            // From each start, so that the text is not always aligned.
            let start = at.min(at % 33);
            assert_eq!(memchr(b'x', &text[start..]), Some(at - start), "{at} {len}");
            agree(&text[start..], b".x");
            text[at] = b'.';
        }
    }
}

/// Texts of few letters, where most of what looks like a match is none, and needles up to past the longest that is
/// searched for with vectors (32).
#[test]
fn words_are_found_where_a_plain_search_finds_them() {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 33) as usize % n
    };
    for _ in 0..20_000 {
        let letters = below(3) + 1;
        let mut letter = || b'a' + below(letters) as u8;
        let mut text: Vec<u8> = (0..150).map(|_| letter()).collect();
        let mut needle: Vec<u8> = (0..40).map(|_| letter()).collect();
        text.truncate(below(151));
        needle.truncate(below(41));
        if below(2) == 0 && text.len() >= needle.len() {
            let at = below(text.len() - needle.len() + 1);
            text[at..at + needle.len()].copy_from_slice(&needle);
        }
        agree(&text, &needle);
    }
}
