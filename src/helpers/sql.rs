//! SQL statements put together, and the keys registrations are listed under.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::helpers::{sqlscan::push_quoted_identifier, text::push_int};
use rusqlite::TransactionBehavior;

// ============================================================================
// Statement Definition
// ============================================================================

/// The statement that starts a transaction of `behavior`.
pub(crate) fn begin_sql(behavior: TransactionBehavior) -> &'static str {
    match behavior {
        // `Deferred` too: a transaction that reads and then writes can lose the write lock to another connection in
        // between, and SQLite answers that `SQLITE_BUSY` without waiting.
        TransactionBehavior::Deferred => constants::SQL_BEGIN_IMMEDIATE,
        TransactionBehavior::Exclusive => constants::SQL_BEGIN_EXCLUSIVE,
        // A future kind starts as the writer's own transactions do.
        _ => constants::SQL_BEGIN_IMMEDIATE,
    }
}

/// `verb` (`SAVEPOINT `, `ROLLBACK TO `, `RELEASE `) with the savepoint's name quoted. One allocation, sized up front;
/// the name's quotes are doubled as they are copied.
pub(crate) fn savepoint_sql(verb: &str, name: &str) -> String {
    let mut sql = String::with_capacity(verb.len() + name.len() + 2);
    sql.push_str(verb);
    push_quoted_identifier(&mut sql, name);
    sql
}

/// `before`, the name of database `schema`, then `after`. Quoted: a schema may be named with a keyword.
pub(crate) fn schema_sql(before: &str, schema: &str, after: &str) -> String {
    let mut sql = String::with_capacity(before.len() + schema.len() + after.len() + 2);
    sql.push_str(before);
    push_quoted_identifier(&mut sql, schema);
    sql.push_str(after);
    sql
}

/// A `SELECT` that gives bound values back under these column names. The writer returns values, and the caller's
/// closure wants a `Row`: selecting them makes one.
pub(crate) fn replay_sql(columns: &[String]) -> String {
    let mut sql = String::from(constants::SELECT_PREFIX);
    for (i, name) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(constants::COMMA_SPACE);
        }
        // Written in place: no string per column.
        sql.push('?');
        push_int(&mut sql, i + 1);
        sql.push_str(constants::AS_INFIX);
        push_quoted_identifier(&mut sql, name);
    }
    sql
}

// ============================================================================
// Registration Key Definition
// ============================================================================

/// The key of a function's registrations for one text encoding: SQLite matches the name in any case, and keeps an
/// implementation for each encoding, so that one registered for another encoding replaces nothing.
#[cfg(feature = "functions")]
pub(crate) fn function_key(name: &str, n_arg: std::ffi::c_int, encoding: &str) -> String {
    let n_arg = crate::contracts::GkDecimal::from(n_arg);
    let parts = [constants::SLASH, n_arg.as_str(), constants::SLASH, encoding];
    let mut key = String::with_capacity(
        constants::KEY_FUNCTION_PREFIX.len()
            + name.len()
            + parts.iter().map(|part| part.len()).sum::<usize>(),
    );
    key.push_str(constants::KEY_FUNCTION_PREFIX);
    crate::helpers::text::push_ascii_lowercase(&mut key, name);
    key.extend(parts);
    key
}

/// The encodings a function is registered for, as [`function_key`] names them; `"any"` is SQLite's `SQLITE_ANY`, which
/// registers it for all three, and `"removed"` the removal, which removes it for all.
#[cfg(feature = "functions")]
pub(crate) const FUNCTION_ENCODINGS: [&str; 5] = [
    constants::ENCODING_UTF8,
    constants::ENCODING_UTF16LE,
    constants::ENCODING_UTF16BE,
    constants::ENCODING_ANY,
    constants::ENCODING_REMOVED,
];

/// The key of a function registered with `flags`, and the keys of the registrations it takes the place of. The
/// encoding is read as SQLite reads it: `SQLITE_UTF16` is the machine's own byte order, and none at all is UTF-8.
#[cfg(feature = "functions")]
pub(crate) fn function_keys(
    name: &str,
    n_arg: std::ffi::c_int,
    flags: rusqlite::functions::FunctionFlags,
) -> (String, Vec<String>) {
    /// `SQLITE_UTF8`, `SQLITE_UTF16LE`, `SQLITE_UTF16BE`, `SQLITE_UTF16` and `SQLITE_ANY`.
    const ENCODING: std::ffi::c_int = 0x07;
    let encoding = match flags.bits() & ENCODING {
        rusqlite::ffi::SQLITE_UTF16LE => constants::ENCODING_UTF16LE,
        rusqlite::ffi::SQLITE_UTF16BE => constants::ENCODING_UTF16BE,
        rusqlite::ffi::SQLITE_UTF16 if cfg!(target_endian = "little") => {
            constants::ENCODING_UTF16LE
        }
        rusqlite::ffi::SQLITE_UTF16 => constants::ENCODING_UTF16BE,
        rusqlite::ffi::SQLITE_ANY => constants::ENCODING_ANY,
        _ => constants::ENCODING_UTF8,
    };
    // One for every encoding covers the three that came before it; one for a single encoding covers only its own
    // earlier self, and is listed after (and applied over) an earlier one for all.
    let over = if encoding == constants::ENCODING_ANY {
        FUNCTION_ENCODINGS[..3]
            .iter()
            .map(|other| function_key(name, n_arg, other))
            .collect()
    } else {
        Vec::new()
    };
    (function_key(name, n_arg, encoding), over)
}

/// The key of a collation's registrations.
#[cfg(feature = "collation")]
pub(crate) fn collation_key(name: &str) -> String {
    let mut key = String::with_capacity(constants::KEY_COLLATION_PREFIX.len() + name.len());
    key.push_str(constants::KEY_COLLATION_PREFIX);
    crate::helpers::text::push_ascii_lowercase(&mut key, name);
    key
}
