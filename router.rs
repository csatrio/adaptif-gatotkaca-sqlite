// ============================================================================
// Import Definition
// ============================================================================

use crate::error::GkSqliteErrorEnum;
use rusqlite::{Batch, Connection, fallible_iterator::FallibleIterator};
use std::{cell::RefCell, collections::HashMap};

// ============================================================================
// Routing Classification Functions
// ============================================================================

thread_local! {
    /// Read-only classification per SQL text. Whether a statement is read-only depends on its text
    /// alone, so one parse on this thread answers every later call without touching SQLite.
    static READONLY_CACHE: RefCell<HashMap<Box<str>, bool>> = RefCell::new(HashMap::new());
}

/// Upper bound on cached classifications per thread (dynamic SQL would otherwise grow it forever).
const READONLY_CACHE_LIMIT: usize = 4096;

/// Longest batch whose classification is remembered: a long script is not run often enough to be worth keeping.
const CACHED_BATCH_LIMIT: usize = 4096;

/// `sql` without leading whitespace and comments, and without empty statements when `semicolons` is set.
fn skip_blank(mut sql: &str, semicolons: bool) -> &str {
    loop {
        sql = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || (semicolons && c == ';'));
        // BRANCH: a line comment, a block comment (unterminated ones run to the end), or something else
        sql = if let Some(comment) = sql.strip_prefix("--") {
            comment.split_once('\n').map_or("", |(_, rest)| rest)
        } else if let Some(comment) = sql.strip_prefix("/*") {
            comment.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            return sql;
        };
    }
}

/// `sql` from its first keyword on.
fn from_first_keyword(sql: &str) -> &str {
    skip_blank(sql, true)
}

/// The leading run of letters, and what follows it.
fn split_word(sql: &str) -> (&str, &str) {
    let end = sql
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(sql.len());
    sql.split_at(end)
}

/// A statement that opens, closes or marks a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GkTxnVerb {
    Begin,
    /// `COMMIT` or `END`.
    Commit,
    /// `ROLLBACK` of the whole transaction.
    Rollback,
    /// `ROLLBACK TO` a savepoint, which leaves the transaction open.
    RollbackTo,
    Savepoint,
    Release,
}

/// The transaction-control statement `sql` starts with, if it does.
pub(crate) fn transaction_verb(sql: &str) -> Option<GkTxnVerb> {
    let (word, rest) = split_word(from_first_keyword(sql));
    let is = |keyword: &str| word.eq_ignore_ascii_case(keyword);
    Some(if is("BEGIN") {
        GkTxnVerb::Begin
    } else if is("COMMIT") || is("END") {
        GkTxnVerb::Commit
    } else if is("ROLLBACK") {
        let (mut next, rest) = split_word(skip_blank(rest, false));
        if next.eq_ignore_ascii_case("TRANSACTION") {
            next = split_word(skip_blank(rest, false)).0;
        }
        if next.eq_ignore_ascii_case("TO") {
            GkTxnVerb::RollbackTo
        } else {
            GkTxnVerb::Rollback
        }
    } else if is("SAVEPOINT") {
        GkTxnVerb::Savepoint
    } else if is("RELEASE") {
        GkTxnVerb::Release
    } else {
        return None;
    })
}

/// Returns true if the statement is transaction control: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` or
/// `RELEASE`. It runs on the writer.
pub fn is_explicit_transaction_sql(sql: &str) -> bool {
    transaction_verb(sql).is_some()
}

// ============================================================================
// Connection Statements
// ============================================================================

// A rusqlite program has one connection in autocommit mode. Here the writer wraps its writes in a transaction and the
// readers are other connections, so statements about the connection itself need care.

/// PRAGMAs that answer about the schema or the file, with or without an argument: any connection will do.
const SCHEMA_PRAGMAS: [&str; 10] = [
    "table_info",
    "table_xinfo",
    "table_list",
    "index_info",
    "index_list",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "integrity_check",
    "quick_check",
];

/// PRAGMAs that do something even without a value.
const ACTION_PRAGMAS: [&str; 4] = [
    "wal_checkpoint",
    "optimize",
    "incremental_vacuum",
    "shrink_memory",
];

/// PRAGMAs whose value is a setting of the writer connection, so that reading them asks the writer too. A value kept in
/// the database, such as `user_version`, is not one: a reader has the committed value.
const WRITER_PRAGMAS: [&str; 8] = [
    "journal_mode",
    "synchronous",
    "foreign_keys",
    "recursive_triggers",
    "defer_foreign_keys",
    "ignore_check_constraints",
    "locking_mode",
    "database_list",
];

/// PRAGMAs that SQLite refuses or silently ignores inside a transaction.
const AUTOCOMMIT_PRAGMAS: [&str; 6] = [
    "journal_mode",
    "synchronous",
    "foreign_keys",
    "temp_store",
    "page_size",
    "auto_vacuum",
];

/// `PRAGMA [schema.]name`, followed or not by `= value` or `(value)`.
struct GkPragma<'a> {
    name: &'a str,
    has_value: bool,
}

impl GkPragma<'_> {
    fn is_one_of(&self, names: &[&str]) -> bool {
        names
            .iter()
            .any(|name| self.name.eq_ignore_ascii_case(name))
    }

    /// Whether running it changes the connection or the database.
    fn changes_something(&self) -> bool {
        !self.is_one_of(&SCHEMA_PRAGMAS) && (self.has_value || self.is_one_of(&ACTION_PRAGMAS))
    }
}

/// One identifier, bare or quoted, and what follows it.
fn split_name(sql: &str) -> (&str, &str) {
    let close = match sql.as_bytes().first() {
        Some(b'"') => '"',
        Some(b'`') => '`',
        Some(b'\'') => '\'',
        Some(b'[') => ']',
        _ => {
            let end = sql
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(sql.len());
            return sql.split_at(end);
        }
    };
    sql[1..].split_once(close).unwrap_or(("", sql))
}

fn parse_pragma(sql: &str) -> Option<GkPragma<'_>> {
    let (word, rest) = split_word(from_first_keyword(sql));
    if !word.eq_ignore_ascii_case("PRAGMA") {
        return None;
    }
    let (mut name, mut rest) = split_name(skip_blank(rest, false));
    rest = skip_blank(rest, false);
    // BRANCH: what came first was the schema's name
    if let Some(qualified) = rest.strip_prefix('.') {
        (name, rest) = split_name(skip_blank(qualified, false));
        rest = skip_blank(rest, false);
    }
    Some(GkPragma {
        name,
        has_value: rest.starts_with(['=', '(']),
    })
}

/// Whether the statement starts with one of these keywords.
fn starts_with_keyword(sql: &str, keywords: &[&str]) -> bool {
    let word = split_word(from_first_keyword(sql)).0;
    keywords.iter().any(|k| word.eq_ignore_ascii_case(k))
}

/// Whether one of these words is anywhere in the text, strings and comments included.
fn mentions(sql: &str, words: &[&str]) -> bool {
    sql.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|word| words.iter().any(|w| word.eq_ignore_ascii_case(w)))
}

/// Returns true if the statement is a PRAGMA that belongs to the writer connection: one that sets or does something,
/// or reads a setting of the writer.
pub fn is_state_modifying_pragma(sql: &str) -> bool {
    parse_pragma(sql).is_some_and(|p| p.changes_something() || p.is_one_of(&WRITER_PRAGMAS))
}

/// Whether the statement goes to the writer whatever SQLite says about it being read-only. (SQLite calls `ATTACH`
/// read-only, and applies some PRAGMAs while it prepares them: neither may reach a reader.)
pub(crate) fn belongs_to_writer(sql: &str) -> bool {
    is_explicit_transaction_sql(sql)
        || is_state_modifying_pragma(sql)
        || starts_with_keyword(sql, &["ATTACH", "DETACH", "VACUUM"])
}

/// [`belongs_to_writer`] for a batch, judged by the words in it.
pub(crate) fn batch_belongs_to_writer(sql: &str) -> bool {
    mentions(sql, &["PRAGMA", "ATTACH", "DETACH", "VACUUM"])
}

/// Whether the statement, or batch, may change the journal mode. A lone read of it does not.
pub(crate) fn may_change_journal_mode(sql: &str) -> bool {
    mentions(sql, &["journal_mode"])
        && !parse_pragma(sql)
            .is_some_and(|p| p.name.eq_ignore_ascii_case("journal_mode") && !p.has_value)
}

/// Whether the statement must run outside a transaction to work as it does on a plain connection.
pub(crate) fn needs_autocommit(sql: &str) -> bool {
    if let Some(p) = parse_pragma(sql) {
        return p.name.eq_ignore_ascii_case("wal_checkpoint")
            || (p.has_value && p.is_one_of(&AUTOCOMMIT_PRAGMAS));
    }
    starts_with_keyword(sql, &["ATTACH", "DETACH", "VACUUM"])
}

/// What the statement's text says about it, before SQLite is asked: `Some(true)` it changes something, `Some(false)`
/// it is a PRAGMA that only reads. `None`: ask SQLite.
pub(crate) fn changes_by_text(sql: &str) -> Option<bool> {
    if let Some(p) = parse_pragma(sql) {
        return Some(p.changes_something());
    }
    starts_with_keyword(sql, &["ATTACH", "DETACH", "VACUUM"]).then_some(true)
}

/// Whether the statement only reads a setting of the writer connection: it shows nothing of a transaction that is open
/// on it.
pub(crate) fn reads_writer_setting(sql: &str) -> bool {
    parse_pragma(sql).is_some_and(|p| !p.has_value && p.is_one_of(&WRITER_PRAGMAS))
}

/// Whether the statement gives the writer connection something the readers will not have: an attached database or a
/// temporary object.
pub(crate) fn creates_private_schema(sql: &str) -> bool {
    starts_with_keyword(sql, &["ATTACH"])
        || (starts_with_keyword(sql, &["CREATE"]) && mentions(sql, &["TEMP", "TEMPORARY"]))
}

/// [`creates_private_schema`] for a batch, judged by the words in it.
pub(crate) fn batch_may_create_private_schema(sql: &str) -> bool {
    mentions(sql, &["ATTACH", "TEMP", "TEMPORARY"])
}

/// Returns the cached classification for `sql` on this thread, if it was classified before.
/// Needs no connection, so callers can skip opening or borrowing the reader entirely.
#[inline]
pub fn cached_readonly(sql: &str) -> Option<bool> {
    // A thread that is exiting has no cache left.
    READONLY_CACHE
        .try_with(|c| c.borrow().get(sql).copied())
        .ok()
        .flatten()
}

/// Classifies a statement directly via SQLite's native `sqlite3_stmt_readonly`, remembering the
/// answer per thread. Parses with `conn.prepare()` (not the statement cache) so write statements
/// never occupy a slot in the reader's compiled-statement cache.
pub fn is_readonly_statement(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Transaction control and statements about the connection go to the writer, whatever SQLite calls them
    if belongs_to_writer(sql) {
        return Ok(false);
    }

    // BRANCH: Answered by an earlier parse on this thread
    if let Some(readonly) = cached_readonly(sql) {
        return Ok(readonly);
    }

    let readonly = conn.prepare(sql)?.readonly();
    remember_readonly(sql, readonly);
    Ok(readonly)
}

fn remember_readonly(sql: &str, readonly: bool) {
    // `Err`: the thread is exiting, and there is nothing to remember it for.
    let _ = READONLY_CACHE.try_with(|c| {
        let mut map = c.borrow_mut();
        if map.len() >= READONLY_CACHE_LIMIT {
            map.clear();
        }
        map.insert(Box::from(sql), readonly);
    });
}

/// Classifies an entire batch of statements.
/// If any statement in the batch is non-readonly, returns false (route entire batch to writer). So does a batch that
/// mentions `PRAGMA`, `ATTACH`, `DETACH` or `VACUUM`, without a look at it: preparing some PRAGMAs applies them.
///
/// SQLite splits the batch, so semicolons in strings, comments and trigger bodies do not.
pub fn is_readonly_batch(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Answered by an earlier parse on this thread
    if let Some(readonly) = cached_readonly(sql) {
        return Ok(readonly);
    }
    let mut readonly = !batch_belongs_to_writer(sql);
    let mut statements = Batch::new(conn, sql);
    // Stops at the first write: a later statement may need what an earlier one creates.
    while readonly && let Some(statement) = statements.next()? {
        let text = statement.expanded_sql().unwrap_or_default();
        readonly = !is_explicit_transaction_sql(&text) && statement.readonly();
    }
    // BRANCH: short enough to keep
    if sql.len() <= CACHED_BATCH_LIMIT {
        remember_readonly(sql, readonly);
    }
    Ok(readonly)
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pragma_is_read_with_its_schema_quotes_and_comments() {
        for sql in [
            "PRAGMA foreign_keys=OFF",
            " ;/* a */ pragma\n main . foreign_keys ( 0 )",
            "PRAGMA \"main\".[foreign_keys] = 0",
        ] {
            assert!(
                is_state_modifying_pragma(sql) && needs_autocommit(sql),
                "{sql}"
            );
        }
        assert!(!is_state_modifying_pragma("PRAGMA table_info(t)"));
        assert!(!is_state_modifying_pragma("PRAGMA cache_size"));
        assert!(is_state_modifying_pragma("PRAGMA cache_size=1"));
        assert!(!needs_autocommit("PRAGMA user_version=1"));
        assert!(reads_writer_setting("PRAGMA main.synchronous"));
        assert!(!reads_writer_setting("PRAGMA synchronous=OFF"));
        // Kept in the database, where a transaction may have changed it.
        assert!(!reads_writer_setting("PRAGMA user_version"));
        assert!(!reads_writer_setting("SELECT 'PRAGMA foreign_keys'"));
    }

    #[test]
    fn only_setting_the_journal_mode_may_change_it() {
        assert!(!may_change_journal_mode("PRAGMA journal_mode;"));
        assert!(may_change_journal_mode("PRAGMA journal_mode=DELETE"));
        assert!(may_change_journal_mode(
            "PRAGMA foreign_keys=0; PRAGMA journal_mode=DELETE"
        ));
    }
}
