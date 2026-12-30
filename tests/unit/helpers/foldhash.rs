//! `src/helpers/foldhash/`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::foldhash::RandomState;
use std::hash::BuildHasher;

// ============================================================================
// Tests
// ============================================================================

/// The hashes were computed with the crate foldhash 0.2.0: a length on each side of every limit the code has. On other
/// platforms the original gives other hashes.
#[cfg(all(target_endian = "little", target_pointer_width = "64"))]
#[test]
fn the_hashes_are_those_of_the_original() {
    use crate::helpers::foldhash::{fast::FoldHasher, seed::SharedSeed};
    use std::hash::Hash;
    use std::hash::Hasher;

    let expected: [(usize, u64); 17] = [
        (0, 0x3ab1_15f9_063d_c92b),
        (1, 0x12b8_743d_5fb3_e70a),
        (3, 0x6516_f2a8_c505_78f4),
        (4, 0x8322_c45b_3e84_0ab7),
        (7, 0xd978_f037_220c_e87e),
        (8, 0xe9d1_c74d_e940_1930),
        (16, 0x78a5_c82b_9bc8_2646),
        (17, 0x2415_e882_5506_88c6),
        (31, 0xea51_d3a4_51f7_d871),
        (32, 0x5311_6bc9_9d5d_56c0),
        (64, 0xa21e_408d_a670_8732),
        (96, 0xa99a_b5fd_47b2_d15a),
        (128, 0x2dc2_a6d6_6bc9_b246),
        (129, 0x379a_3814_f65a_4d66),
        (256, 0x9762_80ff_f9f7_8bd9),
        (257, 0xaa9c_f722_2b0f_a71a),
        (300, 0x4405_48b4_e157_e5e2),
    ];
    let text: String = ('a'..='z').cycle().take(300).collect();
    let shared = SharedSeed::from_u64(42);
    for (len, hash) in expected {
        let mut hasher = FoldHasher::with_seed(7, &shared);
        text[..len].hash(&mut hasher);
        assert_eq!(hasher.finish(), hash, "{len} bytes");
    }
}

#[test]
fn a_state_hashes_a_text_alike_every_time_and_two_states_do_not() {
    let (one, other) = (RandomState::default(), RandomState::default());
    assert_eq!(one.hash_one("SELECT 1"), one.hash_one("SELECT 1"));
    assert_ne!(one.hash_one("SELECT 1"), other.hash_one("SELECT 1"));
}
