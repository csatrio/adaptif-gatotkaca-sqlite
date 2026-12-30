//! Building text without `format!` and `write!`, which call a function pointer for each value and may grow the string
//! several times. The crate's own code uses neither (its tests may); the one exception is in [`push_real`].
//!
//! To join strings, use the standard library's `[a, b].concat()`: one allocation of the exact size. What it lacks is
//! here: a number as a `&str` with no allocation ([`GkDecimal`]), so that it can be one of those strings, and appending
//! to a `String` ([`push_int`], [`push_real`], [`push_hex`], [`push_ascii_lowercase`]) or to a `Formatter`
//! ([`write_all`]).
//!
//! Digits are made as bytes, and become a `&str` through [`utf8`], with no `unsafe`: `simdutf8` checks a chunk of
//! hexadecimal, and the standard library an integer, which is too short for SIMD to pay.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::constants;
use std::{
    fmt::{self, Write},
    str::Utf8Error,
};

// ============================================================================
// UTF-8 Definition
// ============================================================================

/// Text shorter than this is checked by the standard library, which is faster there than a SIMD check.
const SHORT_UTF8: usize = 32;

/// `bytes` as UTF-8: the standard library's check for short text, a SIMD one for longer. On failure, the standard
/// library's error, which says where.
#[inline]
pub(crate) fn utf8(bytes: &[u8]) -> Result<&str, Utf8Error> {
    if bytes.len() >= SHORT_UTF8
        && let Ok(text) = simdutf8::basic::from_utf8(bytes)
    {
        return Ok(text);
    }
    std::str::from_utf8(bytes)
}

// ============================================================================
// Decimal Definition
// ============================================================================

/// The longest text of a 64-bit integer: `u64::MAX`, or `i64::MIN` with its sign.
const DECIMAL_LEN: usize = 20;

/// `00`, `01`, .. `99`: two digits are written per division.
const DIGIT_PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut n = 0;
    while n < 100 {
        pairs[n] = [b'0' + (n / 10) as u8, b'0' + (n % 10) as u8];
        n += 1;
    }
    pairs
};

/// An integer in decimal, on the stack: `["_gk_sp_", GkDecimal::from(depth).as_str()].concat()`.
pub(crate) struct GkDecimal {
    /// The text is at the end, from `start`.
    digits: [u8; DECIMAL_LEN],
    start: u8,
}

impl GkDecimal {
    #[inline]
    fn new(negative: bool, mut rest: u64) -> Self {
        let mut digits = [0; DECIMAL_LEN];
        let mut start = DECIMAL_LEN;
        while rest >= 100 {
            start -= 2;
            digits[start..start + 2].copy_from_slice(&DIGIT_PAIRS[(rest % 100) as usize]);
            rest /= 100;
        }
        // BRANCH: one or two digits are left, and zero is one
        if rest >= 10 {
            start -= 2;
            digits[start..start + 2].copy_from_slice(&DIGIT_PAIRS[rest as usize]);
        } else {
            start -= 1;
            digits[start] = b'0' + rest as u8;
        }
        if negative {
            start -= 1;
            digits[start] = b'-';
        }
        Self {
            digits,
            start: start as u8,
        }
    }

    #[inline]
    pub(crate) fn as_str(&self) -> &str {
        // Never empty: `new`, the only constructor, writes ASCII digits and `-` to every byte from `start` on.
        utf8(&self.digits[usize::from(self.start)..]).unwrap_or_default()
    }
}

impl From<i64> for GkDecimal {
    #[inline]
    fn from(value: i64) -> Self {
        Self::new(value < 0, value.unsigned_abs())
    }
}

impl From<i32> for GkDecimal {
    #[inline]
    fn from(value: i32) -> Self {
        Self::from(i64::from(value))
    }
}

impl From<u64> for GkDecimal {
    #[inline]
    fn from(value: u64) -> Self {
        Self::new(false, value)
    }
}

impl From<u32> for GkDecimal {
    #[inline]
    fn from(value: u32) -> Self {
        Self::new(false, u64::from(value))
    }
}

impl From<usize> for GkDecimal {
    #[inline]
    fn from(value: usize) -> Self {
        // No target has a `usize` wider than 64 bits.
        Self::new(false, value as u64)
    }
}

// ============================================================================
// Appending Definition
// ============================================================================

/// Appends an integer in decimal.
#[inline]
pub(crate) fn push_int(out: &mut String, value: impl Into<GkDecimal>) {
    out.push_str(value.into().as_str());
}

/// A real below this (2^53) that is whole is exactly the integer it converts to, and `{:?}` writes it with no exponent.
const WHOLE_REAL: f64 = 9_007_199_254_740_992.0;

/// Appends a finite real as `{:?}` writes it: the shortest text that reads back as the same real, always with a `.0`
/// or an exponent, so that SQL does not take it for an integer.
pub(crate) fn push_real(out: &mut String, value: f64) {
    if value.abs() < WHOLE_REAL && value.fract() == 0.0 {
        // The sign is taken from the real: `-0.0` has one, and the integer 0 has not.
        out.push_str(GkDecimal::new(value.is_sign_negative(), value.abs() as u64).as_str());
        out.push_str(constants::WHOLE_REAL_SUFFIX);
    } else {
        // The one `write!` of the crate: only `fmt` gives the standard library's shortest digits of a real. (Writing to
        // a `String` cannot fail.)
        let _ = write!(out, "{value:?}");
    }
}

/// The bytes `push_hex` converts at a time.
const HEX_CHUNK: usize = 64;

/// Appends `bytes` in uppercase hexadecimal, two digits each.
pub(crate) fn push_hex(out: &mut String, bytes: &[u8]) {
    /// No table and no branch, so that the compiler can vectorise the loop.
    #[inline(always)]
    fn digit(nibble: u8) -> u8 {
        nibble + b'0' + u8::from(nibble > 9) * (b'A' - b'9' - 1)
    }
    out.reserve(bytes.len() * 2);
    let mut text = [[0; 2]; HEX_CHUNK];
    for chunk in bytes.chunks(HEX_CHUNK) {
        for (pair, byte) in text.iter_mut().zip(chunk) {
            *pair = [digit(byte >> 4), digit(byte & 0x0f)];
        }
        let digits = text[..chunk.len()].as_flattened();
        match utf8(digits) {
            Ok(digits) => out.push_str(digits),
            // Not reached, as `digit` gives ASCII only; the same text, a digit at a time.
            Err(_) => out.extend(digits.iter().copied().map(char::from)),
        }
    }
}

/// Appends `text` with its ASCII letters in lowercase, without a copy of it in between.
#[cfg(any(feature = "functions", feature = "collation", test))]
pub(crate) fn push_ascii_lowercase(out: &mut String, text: &str) {
    let start = out.len();
    out.push_str(text);
    out[start..].make_ascii_lowercase();
}

/// Writes `pieces` one after the other. As with `write!`, a width or precision given to `f` is not applied to them.
pub(crate) fn write_all(f: &mut fmt::Formatter<'_>, pieces: &[&str]) -> fmt::Result {
    pieces.iter().try_for_each(|piece| f.write_str(piece))
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn only_the_appended_text_is_lowercased() {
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
}
