//! Byte-level helpers for the string work on the read and write paths: skipping blanks and comments, reading a word or
//! a name, finding whole words, and quoting text and identifiers.
//!
//! Each works on bytes, never decodes `char`s, and hands the long searches to SIMD code (`helpers/memchr/`). Short text,
//! where starting a SIMD search costs more than it saves, is done byte by byte.
//! (Measured: a whole-word search runs about 4 times as fast as a `char`-based one at 100 bytes, 8 times at 1 KB.)

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::helpers::memchr::{
    memchr,
    memmem::{self, Finder},
};
use std::{cell::RefCell, thread::LocalKey};

// ============================================================================
// Bytes Definition
// ============================================================================

/// Bytes that make up an SQL word: ASCII letters, digits and `_`. Any other byte, those of a multi-byte character
/// included, ends one: no keyword has them. A name may ([`is_name_byte`]).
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
pub(crate) fn is_word_byte(byte: u8) -> bool {
    WORD_BYTES[usize::from(byte)]
}

/// Bytes SQLite takes for part of a bare name: those of a word, `$`, and every byte of a multi-byte character.
#[inline(always)]
fn is_name_byte(byte: u8) -> bool {
    is_word_byte(byte) || byte == b'$' || !byte.is_ascii()
}

/// SQLite's blanks. A vertical tab is one only after another blank; a statement that starts with one is refused wherever
/// it runs, so it is taken for one everywhere.
#[inline(always)]
fn is_blank(byte: u8) -> bool {
    byte.is_ascii_whitespace() || byte == b'\x0b'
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
            && (is_blank(b) || (semicolons && b == b';'))
        {
            at += 1;
        }
        // BRANCH: a byte order mark
        if bytes[at..].starts_with(constants::BYTE_ORDER_MARK.as_bytes()) {
            at += '\u{FEFF}'.len_utf8();
            continue;
        }
        // Every index here is just after an ASCII byte or a whole mark, or the end: a character boundary.
        at = match bytes.get(at..at + 2) {
            Some(constants::LINE_COMMENT_START) => {
                memchr(b'\n', &bytes[at + 2..]).map_or(bytes.len(), |end| at + 2 + end + 1)
            }
            Some(constants::BLOCK_COMMENT_START) => {
                memmem::find(&bytes[at + 2..], constants::BLOCK_COMMENT_END)
                    .map_or(bytes.len(), |end| at + 2 + end + 2)
            }
            _ => return &sql[at..],
        };
    }
}

/// Whether `sql` may hold more than one statement: a `;` with more behind it than blanks. One in a comment or a string
/// counts too.
pub(crate) fn may_hold_several(sql: &str) -> bool {
    sql.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace())
        .contains(';')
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

/// What follows `ROLLBACK [TRANSACTION] TO`, `rest` being what follows the `ROLLBACK`. `None`: it goes back to no savepoint.
pub(crate) fn after_rollback_to(rest: &str) -> Option<&str> {
    let (mut word, mut after) = split_word(skip_blank(rest, false));
    if word.eq_ignore_ascii_case(constants::TRANSACTION) {
        (word, after) = split_word(skip_blank(after, false));
    }
    word.eq_ignore_ascii_case(constants::TO).then_some(after)
}

/// One identifier, bare or quoted (`"`, `` ` ``, `'` or `[...]`), and what follows it. A quote doubled inside the name stays
/// doubled in it. An unclosed quote gives an empty name and the whole text.
pub(crate) fn split_name(sql: &str) -> (&str, &str) {
    let close = match sql.as_bytes().first() {
        Some(&quote @ (b'"' | b'`' | b'\'')) => quote,
        Some(b'[') => b']',
        _ => {
            let end = sql
                .bytes()
                .position(|b| !is_name_byte(b))
                .unwrap_or(sql.len());
            return sql.split_at(end);
        }
    };
    let bytes = sql.as_bytes();
    let mut from = 1;
    while let Some(found) = memchr(close, &bytes[from..]) {
        let end = from + found;
        // BRANCH: a doubled quote is one inside the name; a bracket has no such form
        if close != b']' && bytes.get(end + 1) == Some(&close) {
            from = end + 2;
            continue;
        }
        // The quotes are ASCII, so both cuts are on character boundaries.
        return (&sql[1..end], &sql[end + 1..]);
    }
    ("", sql)
}

// ============================================================================
// Whole Words Definition
// ============================================================================

/// Text shorter than this is searched byte by byte: starting the SIMD searches costs more there.
pub(crate) const SHORT_TEXT: usize = 40;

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
    ($vis:vis $name:ident = [$($word:expr),+ $(,)?]) => {
        $vis static $name: $crate::helpers::sqlscan::GkSqlWords = {
            const WORDS: &[&str] = &[$($word),+];
            ::std::thread_local! {
                static FINDERS: Box<[$crate::helpers::memchr::memmem::Finder<'static>]> = $crate::helpers::sqlscan::finders(WORDS);
            }
            $crate::helpers::sqlscan::GkSqlWords::new(WORDS, &FINDERS)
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

    /// The words, in lowercase.
    pub(crate) fn words(&self) -> &'static [&'static str] {
        self.words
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
            Some(quote @ (b'"' | b'`')) => Some(quote),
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
// Quoting Definition
// ============================================================================

/// Appends `text` between two of `quote`, with each one inside it doubled. `quote` is ASCII.
pub(crate) fn push_quoted(out: &mut String, text: &str, quote: char) {
    out.reserve(text.len() + 2);
    out.push(quote);
    let mut rest = text;
    while let Some(at) = memchr(quote as u8, rest.as_bytes()) {
        // The quote is ASCII, so `at + 1` is a character boundary.
        out.push_str(&rest[..=at]);
        out.push(quote);
        rest = &rest[at + 1..];
    }
    out.push_str(rest);
    out.push(quote);
}

/// Appends `name` as an SQL identifier in double quotes, each `"` in it doubled. The quotes are found with SIMD, and
/// the text between them is copied whole.
pub(crate) fn push_quoted_identifier(out: &mut String, name: &str) {
    push_quoted(out, name, '"');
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

// ============================================================================
// Pragma Text Definition
// ============================================================================

/// Maximum length of an extra pragma name or text value.
const MAX_TOKEN_LEN: usize = 64;

/// `[A-Za-z_][A-Za-z0-9_]*`, 1..=64 bytes.
pub(crate) fn valid_pragma_name(name: &str) -> bool {
    name.len() <= MAX_TOKEN_LEN && is_plain_identifier(name)
}

/// `[A-Za-z0-9_.-]+`, 1..=64 bytes.
pub(crate) fn valid_pragma_text(text: &str) -> bool {
    (1..=MAX_TOKEN_LEN).contains(&text.len())
        && text
            .bytes()
            .all(|b| is_word_byte(b) || matches!(b, b'.' | b'-'))
}

/// `EXPLAIN [QUERY PLAN] PRAGMA ...`: preparing it prepares the PRAGMA, which may apply it.
pub(crate) fn explains_a_pragma(sql: &str) -> bool {
    let (word, rest) = split_word(skip_blank(sql, true));
    if !word.eq_ignore_ascii_case(constants::EXPLAIN) {
        return false;
    }
    let (mut word, rest) = split_word(skip_blank(rest, false));
    if word.eq_ignore_ascii_case(constants::QUERY) {
        let (plan, after) = split_word(skip_blank(rest, false));
        if !plan.eq_ignore_ascii_case(constants::PLAN) {
            return false;
        }
        word = split_word(skip_blank(after, false)).0;
    }
    word.eq_ignore_ascii_case(constants::PRAGMA)
}
