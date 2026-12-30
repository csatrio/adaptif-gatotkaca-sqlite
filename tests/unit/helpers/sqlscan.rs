//! `src/helpers/sqlscan.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::sqlscan::{
    SHORT_TEXT, push_identifier, push_quoted_identifier, skip_blank, split_name, split_word,
    sql_words,
};

// ============================================================================
// Tests
// ============================================================================

sql_words!(TEST_WORDS = ["temp", "temporary", "journal_mode"]);

#[test]
fn blanks_and_comments_are_skipped() {
    assert_eq!(skip_blank(" ;\t-- a\n/* b */ ;SELECT", true), "SELECT");
    assert_eq!(skip_blank(";SELECT", false), ";SELECT");
    // A vertical tab is one of SQLite's blanks, though not one of `is_ascii_whitespace`.
    assert_eq!(skip_blank(" \x0b\x0c\u{FEFF}SELECT", false), "SELECT");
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
    assert_eq!(split_name("né$1.x"), ("né$1", ".x"));
    assert_eq!(split_name("\"a\"\"b\".x"), ("a\"\"b", ".x"));
    assert_eq!(split_name("\"open\"\""), ("", "\"open\"\""));
    assert_eq!(split_name("[a]]"), ("a", "]"));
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
fn an_identifier_has_its_quotes_doubled() {
    let mut out = String::new();
    push_quoted_identifier(&mut out, r#"say "hi""#);
    push_quoted_identifier(&mut out, "plain");
    assert_eq!(out, r#""say ""hi""""plain""#);
}

#[test]
fn identifiers_are_quoted_only_where_they_must_be() {
    let mut name = String::new();
    push_identifier(&mut name, "journal_mode");
    name.push('.');
    push_identifier(&mut name, "2nd db");
    assert_eq!(name, r#"journal_mode."2nd db""#);
}
