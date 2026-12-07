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

#[inline]
fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.as_bytes()
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// `sql` from its first keyword on: without leading whitespace, comments and empty statements.
fn from_first_keyword(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ';');
        // BRANCH: a line comment, a block comment (unterminated ones run to the end), or the keyword
        sql = if let Some(comment) = sql.strip_prefix("--") {
            comment.split_once('\n').map_or("", |(_, rest)| rest)
        } else if let Some(comment) = sql.strip_prefix("/*") {
            comment.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            return sql;
        };
    }
}

/// Returns true if the statement is an explicit transaction command that must use `db.transaction()`.
pub fn is_explicit_transaction_sql(sql: &str) -> bool {
    let statement = from_first_keyword(sql);
    let keyword = statement
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();
    ["BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE"]
        .iter()
        .any(|kw| keyword.eq_ignore_ascii_case(kw))
}

/// Returns true if the statement is a PRAGMA that mutates database or WAL state.
pub fn is_state_modifying_pragma(sql: &str) -> bool {
    let statement = from_first_keyword(sql);
    // BRANCH: not a PRAGMA at all
    if !starts_with_ignore_ascii_case(statement, "PRAGMA") {
        return false;
    }
    let rest = statement["PRAGMA".len()..].trim_start();
    [
        "JOURNAL_MODE",
        "SYNCHRONOUS",
        "WAL_CHECKPOINT",
        "USER_VERSION",
    ]
    .iter()
    .any(|kw| starts_with_ignore_ascii_case(rest, kw))
}

/// Returns the cached classification for `sql` on this thread, if it was classified before.
/// Needs no connection, so callers can skip opening or borrowing the reader entirely.
#[inline]
pub fn cached_readonly(sql: &str) -> Option<bool> {
    READONLY_CACHE.with(|c| c.borrow().get(sql).copied())
}

/// Classifies a statement directly via SQLite's native `sqlite3_stmt_readonly`, remembering the
/// answer per thread. Parses with `conn.prepare()` (not the statement cache) so write statements
/// never occupy a slot in the reader's compiled-statement cache.
pub fn is_readonly_statement(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Reject raw transaction control statements
    if is_explicit_transaction_sql(sql) {
        return Err(GkSqliteErrorEnum::UseTransactionApi);
    }

    // BRANCH: Always force state-modifying PRAGMAs to writer
    if is_state_modifying_pragma(sql) {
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
    READONLY_CACHE.with(|c| {
        let mut map = c.borrow_mut();
        if map.len() >= READONLY_CACHE_LIMIT {
            map.clear();
        }
        map.insert(Box::from(sql), readonly);
    });
}

/// Classifies an entire batch of statements.
/// If any statement in the batch is non-readonly, returns false (route entire batch to writer).
///
/// SQLite splits the batch, so semicolons in strings, comments and trigger bodies do not.
pub fn is_readonly_batch(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Answered by an earlier parse on this thread
    if let Some(readonly) = cached_readonly(sql) {
        return Ok(readonly);
    }
    let mut statements = Batch::new(conn, sql);
    let mut readonly = true;
    // Stops at the first write: a later statement may need what an earlier one creates.
    while readonly && let Some(statement) = statements.next()? {
        let text = statement.expanded_sql().unwrap_or_default();
        // BRANCH: Reject raw transaction control statements
        if is_explicit_transaction_sql(&text) {
            return Err(GkSqliteErrorEnum::UseTransactionApi);
        }
        readonly = !is_state_modifying_pragma(&text) && statement.readonly();
    }
    // BRANCH: short enough to keep
    if sql.len() <= CACHED_BATCH_LIMIT {
        remember_readonly(sql, readonly);
    }
    Ok(readonly)
}
