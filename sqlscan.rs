//! Byte-level helpers for the string work on the read and write paths: skipping blanks and comments, reading a word or
//! a name, finding whole words, checking UTF-8 and quoting identifiers.
//!
//! Each works on bytes, never decodes `char`s, and hands the long searches to SIMD code: `memchr` for bytes and words,
//! `simdutf8` for UTF-8. Short text, where starting a SIMD search costs more than it saves, is done byte by byte.
//! (Measured: a whole-word search runs about 4 times as fast as a `char`-based one at 100 bytes, 8 times at 1 KB.)

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkSqliteValue;
use memchr::{
    memchr,
    memmem::{self, Finder},
};
use std::{cell::RefCell, str::Utf8Error, thread::LocalKey};

// ============================================================================
// Bytes Definition
// ============================================================================

/// Bytes that make up an SQL word: ASCII letters, digits and `_`. Any other byte, those of a multi-byte character
/// included, ends one.
const WORD_BYTES: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        let b = byte as u8;
        table[byte] = b.is_ascii_alphanumeric() || b == b'_';
        byte += 1;
    }
    table
};

#[inline(always)]
fn is_word_byte(byte: u8) -> bool {
    WORD_BYTES[usize::from(byte)]
}

// ============================================================================
// Statement Start Definition
// ============================================================================

/// `sql` without leading whitespace, byte order marks and comments (all blank to SQLite), and without empty statements
/// when `semicolons` is set. A comment that is not closed runs to the end.
pub(crate) fn skip_blank(sql: &str, semicolons: bool) -> &str {
    let bytes = sql.as_bytes();
    let mut at = 0;
    loop {
        while let Some(&b) = bytes.get(at)
            && (b.is_ascii_whitespace() || (semicolons && b == b';'))
        {
            at += 1;
        }
        // BRANCH: a byte order mark
        if bytes[at..].starts_with("\u{FEFF}".as_bytes()) {
            at += '\u{FEFF}'.len_utf8();
            continue;
        }
        // Every index here is just after an ASCII byte or a whole mark, or the end: a character boundary.
        at = match bytes.get(at..at + 2) {
            Some(b"--") => {
                memchr(b'\n', &bytes[at + 2..]).map_or(bytes.len(), |end| at + 2 + end + 1)
            }
            Some(b"/*") => {
                memmem::find(&bytes[at + 2..], b"*/").map_or(bytes.len(), |end| at + 2 + end + 2)
            }
            _ => return &sql[at..],
        };
    }
}

/// The leading run of ASCII letters, and what follows it.
#[inline]
pub(crate) fn split_word(sql: &str) -> (&str, &str) {
    let end = sql
        .bytes()
        .position(|b| !b.is_ascii_alphabetic())
        .unwrap_or(sql.len());
    sql.split_at(end)
}

/// One identifier, bare or quoted (`"`, `` ` ``, `'` or `[...]`), and what follows it. An unclosed quote gives an empty
/// name and the whole text.
pub(crate) fn split_name(sql: &str) -> (&str, &str) {
    let close = match sql.as_bytes().first() {
        Some(b'"') => b'"',
        Some(b'`') => b'`',
        Some(b'\'') => b'\'',
        Some(b'[') => b']',
        _ => {
            let end = sql
                .bytes()
                .position(|b| !is_word_byte(b))
                .unwrap_or(sql.len());
            return sql.split_at(end);
        }
    };
    match memchr(close, &sql.as_bytes()[1..]) {
        // The quotes are ASCII, so both cuts are on character boundaries.
        Some(end) => (&sql[1..1 + end], &sql[2 + end..]),
        None => ("", sql),
    }
}

// ============================================================================
// Whole Words Definition
// ============================================================================

/// Text shorter than this is searched byte by byte: starting the SIMD searches costs more there.
const SHORT_TEXT: usize = 40;

/// The most memory `FOLDED` keeps between searches: a larger text's copy is freed after its search.
const FOLDED_KEPT: usize = 64 * 1024;

thread_local! {
    /// A lowercase copy of the text being searched, kept between searches so that its memory is reused.
    static FOLDED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// A set of SQL words found anywhere in a text, whole and in any case. Defined with [`sql_words!`], which keeps the
/// searchers of each thread.
pub(crate) struct GkSqlWords {
    /// Lowercase.
    words: &'static [&'static str],
    /// One SIMD searcher per word, built once per thread.
    finders: &'static LocalKey<Box<[Finder<'static>]>>,
}

/// Defines a [`GkSqlWords`]: `sql_words!(NAME = ["word", ...]);`, the words in lowercase.
macro_rules! sql_words {
    ($vis:vis $name:ident = [$($word:literal),+ $(,)?]) => {
        $vis static $name: $crate::sqlscan::GkSqlWords = {
            const WORDS: &[&str] = &[$($word),+];
            ::std::thread_local! {
                static FINDERS: Box<[::memchr::memmem::Finder<'static>]> = $crate::sqlscan::finders(WORDS);
            }
            $crate::sqlscan::GkSqlWords::new(WORDS, &FINDERS)
        };
    };
}
pub(crate) use sql_words;

/// The searchers of a word set.
pub(crate) fn finders(words: &'static [&'static str]) -> Box<[Finder<'static>]> {
    words.iter().map(Finder::new).collect()
}

impl GkSqlWords {
    pub(crate) const fn new(
        words: &'static [&'static str],
        finders: &'static LocalKey<Box<[Finder<'static>]>>,
    ) -> Self {
        Self { words, finders }
    }

    /// Whether one of the words is in `sql` as a whole word, strings and comments included.
    pub(crate) fn in_text(&self, sql: &str) -> bool {
        if sql.len() >= SHORT_TEXT
            && let Some(found) = self.in_long_text(sql)
        {
            return found;
        }
        self.in_short_text(sql)
    }

    /// Folds `sql` to lowercase (a copy and an in-place pass, both vectorised), then runs one SIMD search per word.
    /// `None` while the thread is exiting, or from inside another search on it.
    fn in_long_text(&self, sql: &str) -> Option<bool> {
        let search = |folded: &RefCell<Vec<u8>>| {
            let mut folded = folded.try_borrow_mut().ok()?;
            folded.clear();
            folded.extend_from_slice(sql.as_bytes());
            folded.make_ascii_lowercase();
            let text = &folded[..];
            let found = self
                .finders
                .try_with(|finders| {
                    finders.iter().any(|finder| {
                        let len = finder.needle().len();
                        finder
                            .find_iter(text)
                            .any(|at| is_whole_word(text, at, at + len))
                    })
                })
                .ok();
            // BRANCH: a large script: its copy is not kept for the rest of the thread's life
            if folded.capacity() > FOLDED_KEPT {
                *folded = Vec::new();
            }
            found
        };
        FOLDED.try_with(search).ok().flatten()
    }

    /// [`in_text`](Self::in_text) in one pass over the bytes.
    fn in_short_text(&self, sql: &str) -> bool {
        let bytes = sql.as_bytes();
        let mut at = 0;
        while at < bytes.len() {
            while at < bytes.len() && !is_word_byte(bytes[at]) {
                at += 1;
            }
            let start = at;
            while at < bytes.len() && is_word_byte(bytes[at]) {
                at += 1;
            }
            let word = &bytes[start..at];
            if self
                .words
                .iter()
                .any(|w| w.as_bytes().eq_ignore_ascii_case(word))
            {
                return true;
            }
        }
        false
    }
}

/// Whether `sql` calls function `name` (lowercase): the whole word, in any case, bare or quoted (`"name"`, `` `name` ``,
/// `[name]`), then `(` after any blanks and comments. Strings are not told apart, so a mention there counts too.
pub(crate) fn calls_function(sql: &str, name: &str) -> bool {
    let (text, wanted) = (sql.as_bytes(), name.as_bytes());
    (0..text.len().saturating_sub(wanted.len().saturating_sub(1))).any(|start| {
        let end = start + wanted.len();
        if !text[start..end].eq_ignore_ascii_case(wanted) || !is_whole_word(text, start, end) {
            return false;
        }
        // BRANCH: a quoted name must be closed by its own quote
        let close = match start.checked_sub(1).map(|at| text[at]) {
            Some(b'"') => Some(b'"'),
            Some(b'`') => Some(b'`'),
            Some(b'[') => Some(b']'),
            _ => None,
        };
        let after = match close {
            Some(quote) if text.get(end) == Some(&quote) => end + 1,
            Some(_) => return false,
            None => end,
        };
        // The name is ASCII, and so is a quote: `after` is on a character boundary.
        skip_blank(&sql[after..], false).starts_with('(')
    })
}

/// Whether `text[start..end]` is a word of its own: no word byte touches it on either side.
#[inline]
fn is_whole_word(text: &[u8], start: usize, end: usize) -> bool {
    let before = start.checked_sub(1).map(|at| text[at]);
    let after = text.get(end).copied();
    !before.is_some_and(is_word_byte) && !after.is_some_and(is_word_byte)
}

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
// Quoting Definition
// ============================================================================

/// Appends `name` as an SQL identifier in double quotes, each `"` in it doubled. The quotes are found with SIMD, and
/// the text between them is copied whole.
pub(crate) fn push_quoted_identifier(out: &mut String, name: &str) {
    out.reserve(name.len() + 2);
    out.push('"');
    let mut rest = name;
    while let Some(at) = memchr(b'"', rest.as_bytes()) {
        // `"` is ASCII, so `at + 1` is a character boundary.
        out.push_str(&rest[..=at]);
        out.push('"');
        rest = &rest[at + 1..];
    }
    out.push_str(rest);
    out.push('"');
}

/// Whether `name` can be written as it is, without quotes: a word of SQL bytes not starting with a digit.
pub(crate) fn is_plain_identifier(name: &str) -> bool {
    name.as_bytes()
        .first()
        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        && name.bytes().all(is_word_byte)
}

/// Appends `name` bare when it is a plain identifier, otherwise quoted.
pub(crate) fn push_identifier(out: &mut String, name: &str) {
    if is_plain_identifier(name) {
        out.push_str(name);
    } else {
        push_quoted_identifier(out, name);
    }
}

/// Appends `value` as an SQL literal: `NULL`, a number, a string in single quotes with each `'` doubled, or a blob as
/// `X'..'`. `Err` for a real that is not finite, which SQL cannot write.
pub(crate) fn push_sql_literal(
    out: &mut String,
    value: &GkSqliteValue,
) -> Result<(), &'static str> {
    use std::fmt::Write;
    // Writing to a `String` cannot fail.
    match value {
        GkSqliteValue::Null => out.push_str("NULL"),
        GkSqliteValue::Integer(i) => {
            let _ = write!(out, "{i}");
        }
        GkSqliteValue::Real(f) if f.is_finite() => {
            let _ = write!(out, "{f:?}");
        }
        GkSqliteValue::Real(_) => return Err("a real that is not finite has no SQL literal"),
        GkSqliteValue::Text(text) => {
            out.reserve(text.len() + 2);
            out.push('\'');
            let mut rest = text.as_str();
            while let Some(at) = memchr(b'\'', rest.as_bytes()) {
                // `'` is ASCII, so `at + 1` is a character boundary.
                out.push_str(&rest[..=at]);
                out.push('\'');
                rest = &rest[at + 1..];
            }
            out.push_str(rest);
            out.push('\'');
        }
        GkSqliteValue::Blob(bytes) => {
            out.reserve(bytes.len() * 2 + 3);
            out.push_str("X'");
            for byte in bytes {
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
        }
    }
    Ok(())
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    sql_words!(TEST_WORDS = ["temp", "temporary", "journal_mode"]);

    #[test]
    fn blanks_and_comments_are_skipped() {
        assert_eq!(skip_blank(" ;\t-- a\n/* b */ ;SELECT", true), "SELECT");
        assert_eq!(skip_blank(";SELECT", false), ";SELECT");
        assert_eq!(skip_blank("-- only a comment", true), "");
        assert_eq!(skip_blank("/* unclosed", true), "");
        assert_eq!(skip_blank("/* é */ é", true), "é");
    }

    #[test]
    fn words_and_names_split_where_they_end() {
        assert_eq!(split_word("BEGIN;"), ("BEGIN", ";"));
        assert_eq!(split_word("éa"), ("", "éa"));
        assert_eq!(split_name("foreign_keys=0"), ("foreign_keys", "=0"));
        assert_eq!(split_name("\"main\".x"), ("main", ".x"));
        assert_eq!(split_name("[a b] c"), ("a b", " c"));
        assert_eq!(split_name("\"open"), ("", "\"open"));
    }

    #[test]
    fn whole_words_are_found_in_any_case_and_any_length() {
        let pad = "x ".repeat(SHORT_TEXT);
        for (text, found) in [
            ("CREATE TEMPORARY TABLE t(a)", true),
            ("create temp table t(a)", true),
            ("SELECT temperature FROM t", false),
            ("SELECT x_temp FROM t", false),
            ("PRAGMA Journal_Mode", true),
            ("SELECT 'é temp'", true),
            ("SELECT étemp", true),
        ] {
            for sql in [text.to_owned(), format!("{pad}{text} {pad}")] {
                assert_eq!(TEST_WORDS.in_text(&sql), found, "{sql}");
            }
        }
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

    #[test]
    fn literals_and_identifiers_are_written_as_sql_reads_them() {
        let mut out = String::new();
        for value in [
            GkSqliteValue::Null,
            GkSqliteValue::Integer(-3),
            GkSqliteValue::Real(1.5),
            GkSqliteValue::from("it's"),
            GkSqliteValue::from(vec![0xab_u8, 1]),
        ] {
            push_sql_literal(&mut out, &value).unwrap();
            out.push(' ');
        }
        assert_eq!(out, "NULL -3 1.5 'it''s' X'AB01' ");
        assert!(push_sql_literal(&mut out, &GkSqliteValue::Real(f64::NAN)).is_err());
        let mut name = String::new();
        push_identifier(&mut name, "journal_mode");
        name.push('.');
        push_identifier(&mut name, "2nd db");
        assert_eq!(name, r#"journal_mode."2nd db""#);
    }

    #[test]
    fn an_identifier_has_its_quotes_doubled() {
        let mut out = String::new();
        push_quoted_identifier(&mut out, r#"say "hi""#);
        push_quoted_identifier(&mut out, "plain");
        assert_eq!(out, r#""say ""hi""""plain""#);
    }
}
