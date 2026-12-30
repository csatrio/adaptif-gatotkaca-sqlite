//! `src/helpers/text.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkDecimal;
use crate::helpers::text::{HEX_CHUNK, WHOLE_REAL, push_hex, push_real, utf8};

// ============================================================================
// Tests
// ============================================================================

/// Every value is held against what the standard library writes.
#[test]
fn integers_are_written_as_the_standard_library_does() {
    let mut unsigned = vec![0, u64::MAX];
    // Both sides of every power of ten: where the number of digits changes.
    for power in 0..20 {
        let n = 10_u64.pow(power);
        unsigned.extend([n - 1, n, n + 1]);
    }
    for n in unsigned {
        assert_eq!(GkDecimal::from(n).as_str(), n.to_string());
        let signed = n as i64;
        for n in [signed, signed.wrapping_neg()] {
            assert_eq!(GkDecimal::from(n).as_str(), n.to_string());
        }
    }
    for n in [i64::MIN, i64::MAX] {
        assert_eq!(GkDecimal::from(n).as_str(), n.to_string());
    }
    assert_eq!(GkDecimal::from(i32::MIN).as_str(), i32::MIN.to_string());
    assert_eq!(GkDecimal::from(u32::MAX).as_str(), u32::MAX.to_string());
    assert_eq!(GkDecimal::from(usize::MAX).as_str(), usize::MAX.to_string());
}

#[test]
fn reals_are_written_as_the_standard_library_does() {
    for real in [
        0.0,
        1.0,
        1.5,
        0.1,
        1e15,
        1e16,
        1e300,
        WHOLE_REAL - 1.0,
        WHOLE_REAL,
        WHOLE_REAL + 2.0,
        f64::MAX,
        f64::MIN_POSITIVE,
        f64::EPSILON,
    ] {
        for real in [real, -real] {
            let mut out = String::new();
            push_real(&mut out, real);
            assert_eq!(out, format!("{real:?}"));
            assert_eq!(out.parse::<f64>().unwrap().to_bits(), real.to_bits());
        }
    }
}

#[test]
fn bytes_are_written_in_hexadecimal_at_every_length() {
    let bytes: Vec<u8> = (0..=u8::MAX).collect();
    for len in [0, 1, HEX_CHUNK - 1, HEX_CHUNK, HEX_CHUNK + 1, bytes.len()] {
        let mut out = String::from("X'");
        push_hex(&mut out, &bytes[..len]);
        let wanted: String = bytes[..len].iter().map(|b| format!("{b:02X}")).collect();
        assert_eq!(out, ["X'", &wanted].concat());
    }
}

#[cfg(any(feature = "functions", feature = "collation"))]
#[test]
fn only_the_appended_text_is_lowercased() {
    use crate::helpers::text::{push_ascii_lowercase, push_int};
    let mut out = String::from("KEY:");
    push_ascii_lowercase(&mut out, "MyÉ");
    push_int(&mut out, -7);
    assert_eq!(out, "KEY:myÉ-7");
}

#[test]
fn utf8_is_checked_at_every_length() {
    for text in ["", "short", &"long text ".repeat(10), &"é".repeat(40)] {
        assert_eq!(utf8(text.as_bytes()), Ok(text));
    }
    let mut broken = "x".repeat(40).into_bytes();
    broken[35] = 0xff;
    assert_eq!(utf8(&broken).unwrap_err().valid_up_to(), 35);
    assert!(utf8(&[0xff]).is_err());
}
