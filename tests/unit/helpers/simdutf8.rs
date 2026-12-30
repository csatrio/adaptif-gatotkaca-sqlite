//! `src/helpers/simdutf8/`, held against the standard library.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::simdutf8::basic::from_utf8;

// ============================================================================
// Tests
// ============================================================================

fn agree(bytes: &[u8]) {
    assert_eq!(
        from_utf8(bytes).ok(),
        std::str::from_utf8(bytes).ok(),
        "{bytes:x?}"
    );
}

/// Every two bytes, and four from the ends of the ranges the rules tell apart, across the end of a vector (16 or 32 bytes),
/// of the 64 that are checked at once, and of the text.
#[test]
fn every_sequence_is_judged_as_the_standard_library_does() {
    const LEN: usize = 130;
    const EDGES: [u8; 22] = [
        0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xc1, 0xc2, 0xdf, 0xe0, 0xe1, 0xec,
        0xed, 0xee, 0xef, 0xf0, 0xf1, 0xf4, 0xf5,
    ];
    const LATER_EDGES: [u8; 5] = [0x00, 0x7f, 0x80, 0xbf, 0xc0];
    let mut text = [b'a'; LEN];
    for at in [15, 63] {
        for first in 0..=u8::MAX {
            for second in 0..=u8::MAX {
                text[at..at + 2].copy_from_slice(&[first, second]);
                agree(&text);
                agree(&text[..at + 2]);
            }
        }
        text[at..at + 2].fill(b'a');
    }
    for at in [0, 13, 14, 15, 29, 30, 31, 61, 62, 63, 64, LEN - 4] {
        for first in EDGES {
            for second in EDGES {
                for third in LATER_EDGES {
                    for fourth in LATER_EDGES {
                        text[at..at + 4].copy_from_slice(&[first, second, third, fourth]);
                        agree(&text);
                    }
                }
            }
        }
        text[at..at + 4].fill(b'a');
    }
}

/// Every length around the sizes of the loops, of characters of each length, whole, cut short and with one byte wrong.
#[test]
fn texts_of_every_length_are_judged_as_the_standard_library_does() {
    for unit in ["a", "é", "€", "𝄞", "aé€𝄞"] {
        let whole = unit.repeat(304);
        for len in 0..300 {
            // From each start, so that the text is not always aligned.
            for start in 0..4 {
                let mut bytes = whole.as_bytes()[start..start + len].to_vec();
                agree(&bytes);
                if let Some(byte) = bytes.get_mut(len * 7 / 11) {
                    *byte ^= 0x80;
                    agree(&bytes);
                }
            }
        }
    }
}
