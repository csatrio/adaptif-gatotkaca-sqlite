// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::helpers::constants;
use crate::{
    counter::GkCompactStr,
    error::GkSqliteErrorEnum,
    sqlscan::{calls_function, skip_blank, split_name, split_word, sql_words},
};
use foldhash::fast::RandomState;
use rusqlite::{Batch, Connection, fallible_iterator::FallibleIterator};
use std::{cell::RefCell, collections::HashMap};

// ============================================================================
// Routing Classification Functions
// ============================================================================

thread_local! {
    /// Read-only classification per SQL text. Whether a statement is read-only depends on its text
    /// alone, so one parse on this thread answers every later call without touching SQLite. Hashed with foldhash,
    /// several times as fast as the standard library's SipHash on SQL text (the keys are the application's own SQL,
    /// so SipHash's resistance to chosen keys buys nothing).
    static READONLY_CACHE: RefCell<HashMap<GkCompactStr, bool, RandomState>> =
        RefCell::new(HashMap::with_hasher(RandomState::default()));
}

/// Upper bound on cached classifications per thread (dynamic SQL would otherwise grow it forever).
const READONLY_CACHE_LIMIT: usize = 4096;

/// Longest batch whose classification is remembered: a long script is not run often enough to be worth keeping.
const CACHED_BATCH_LIMIT: usize = 4096;

// Words looked for anywhere in a text, in lowercase.
sql_words!(
    TRANSACTION_WORDS = [
        constants::BEGIN_LOWER,
        constants::COMMIT_LOWER,
        constants::END_LOWER,
        constants::ROLLBACK_LOWER,
        constants::SAVEPOINT_LOWER,
        constants::RELEASE_LOWER
    ]
);
sql_words!(
    CONNECTION_WORDS = [
        constants::PRAGMA_LOWER,
        constants::ATTACH_LOWER,
        constants::DETACH_LOWER,
        constants::VACUUM_LOWER
    ]
);
// What starts a statement SQLite may call read-only although it writes at another time (see `GkKeyword::Reshape`).
sql_words!(
    RESHAPE_WORDS = [
        constants::CREATE_LOWER,
        constants::DROP_LOWER,
        constants::REINDEX_LOWER
    ]
);
sql_words!(
    PRIVATE_SCHEMA_WORDS = [
        constants::ATTACH_LOWER,
        constants::TEMP,
        constants::TEMPORARY
    ]
);
sql_words!(TEMPORARY_WORDS = [constants::TEMP, constants::TEMPORARY]);
sql_words!(JOURNAL_MODE_WORDS = [constants::JOURNAL_MODE]);
sql_words!(BUSY_TIMEOUT_WORDS = [constants::BUSY_TIMEOUT]);
sql_words!(DEFER_FOREIGN_KEYS_WORDS = [constants::DEFER_FOREIGN_KEYS]);
sql_words!(SCHEMA_NAME_WORDS = [constants::SQLITE_SCHEMA, constants::SQLITE_MASTER]);
// The tables and table-valued pragmas that show a schema.
sql_words!(
    SCHEMA_TABLE_WORDS = [
        constants::SQLITE_TEMP_SCHEMA,
        constants::SQLITE_TEMP_MASTER,
        constants::PRAGMA_DATABASE_LIST,
        constants::PRAGMA_FOREIGN_KEY_CHECK,
        constants::PRAGMA_FOREIGN_KEY_LIST,
        constants::PRAGMA_INDEX_INFO,
        constants::PRAGMA_INDEX_LIST,
        constants::PRAGMA_INDEX_XINFO,
        constants::PRAGMA_TABLE_INFO,
        constants::PRAGMA_TABLE_LIST,
        constants::PRAGMA_TABLE_XINFO,
    ]
);
// SQL functions that report on the connection running them: a reader has never written, so they go to the writer.
sql_words!(
    CONNECTION_FUNCTIONS = [
        constants::CHANGES,
        constants::LAST_INSERT_ROWID,
        constants::TOTAL_CHANGES
    ]
);

/// The first keyword of a statement, as far as the router cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GkKeyword {
    Begin,
    /// `COMMIT` or `END`.
    Commit,
    Rollback,
    Savepoint,
    Release,
    Pragma,
    Attach,
    Detach,
    Vacuum,
    Create,
    /// `DROP` or `REINDEX`. As `CREATE`, they change the schema or what it holds, and SQLite calls one read-only when
    /// it has nothing to do at the time (`DROP TRIGGER IF EXISTS`), so their text decides, not SQLite.
    Reshape,
    Other,
}

/// The statement's first keyword and the text after it: one pass over the blanks and the word, whatever is then asked.
fn head(sql: &str) -> (GkKeyword, &str) {
    let (word, rest) = split_word(skip_blank(sql, true));
    let is = |keyword: &str| word.eq_ignore_ascii_case(keyword);
    // The length first: most words are compared with nothing.
    let keyword = match word.len() {
        3 if is(constants::END) => GkKeyword::Commit,
        4 if is(constants::DROP) => GkKeyword::Reshape,
        5 if is(constants::BEGIN) => GkKeyword::Begin,
        6 if is(constants::COMMIT) => GkKeyword::Commit,
        6 if is(constants::PRAGMA) => GkKeyword::Pragma,
        6 if is(constants::ATTACH) => GkKeyword::Attach,
        6 if is(constants::DETACH) => GkKeyword::Detach,
        6 if is(constants::VACUUM) => GkKeyword::Vacuum,
        6 if is(constants::CREATE) => GkKeyword::Create,
        7 if is(constants::RELEASE) => GkKeyword::Release,
        7 if is(constants::REINDEX) => GkKeyword::Reshape,
        8 if is(constants::ROLLBACK) => GkKeyword::Rollback,
        9 if is(constants::SAVEPOINT) => GkKeyword::Savepoint,
        _ => GkKeyword::Other,
    };
    (keyword, rest)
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

/// The transaction verb of a statement that starts with `keyword`, `rest` following it.
fn verb_of(keyword: GkKeyword, rest: &str) -> Option<GkTxnVerb> {
    Some(match keyword {
        GkKeyword::Begin => GkTxnVerb::Begin,
        GkKeyword::Commit => GkTxnVerb::Commit,
        GkKeyword::Rollback => {
            let (mut next, rest) = split_word(skip_blank(rest, false));
            if next.eq_ignore_ascii_case(constants::TRANSACTION) {
                next = split_word(skip_blank(rest, false)).0;
            }
            if next.eq_ignore_ascii_case(constants::TO) {
                GkTxnVerb::RollbackTo
            } else {
                GkTxnVerb::Rollback
            }
        }
        GkKeyword::Savepoint => GkTxnVerb::Savepoint,
        GkKeyword::Release => GkTxnVerb::Release,
        _ => return None,
    })
}

/// The transaction-control statement `sql` starts with, if it does.
pub(crate) fn transaction_verb(sql: &str) -> Option<GkTxnVerb> {
    let (keyword, rest) = head(sql);
    verb_of(keyword, rest)
}

/// The savepoint a `RELEASE` or `ROLLBACK TO` names, as SQLite reads it (`RELEASE [SAVEPOINT] name`,
/// `ROLLBACK [TRANSACTION] TO [SAVEPOINT] name`). `None` for any other statement, or with no name.
pub(crate) fn savepoint_named(sql: &str) -> Option<&str> {
    let (keyword, mut rest) = head(sql);
    if keyword == GkKeyword::Rollback {
        let (mut word, mut after) = split_word(skip_blank(rest, false));
        if word.eq_ignore_ascii_case(constants::TRANSACTION) {
            (word, after) = split_word(skip_blank(after, false));
        }
        if !word.eq_ignore_ascii_case(constants::TO) {
            return None;
        }
        rest = after;
    } else if keyword != GkKeyword::Release {
        return None;
    }
    let rest = skip_blank(rest, false);
    // `SAVEPOINT` before the name is a word of the statement, unless it is the name itself (nothing follows it).
    let (word, after) = split_word(rest);
    let name = if word.eq_ignore_ascii_case(constants::SAVEPOINT)
        && !split_name(skip_blank(after, false)).0.is_empty()
    {
        split_name(skip_blank(after, false)).0
    } else {
        split_name(rest).0
    };
    (!name.is_empty()).then_some(name)
}

/// Whether the statement is a `BEGIN` that takes no write lock yet: one that says neither `IMMEDIATE` nor `EXCLUSIVE`.
pub(crate) fn is_deferred_begin(sql: &str) -> bool {
    let (GkKeyword::Begin, rest) = head(sql) else {
        return false;
    };
    let word = split_word(skip_blank(rest, false)).0;
    !word.eq_ignore_ascii_case(constants::IMMEDIATE)
        && !word.eq_ignore_ascii_case(constants::EXCLUSIVE_LOWER)
}

/// Returns true if the statement is transaction control: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` or
/// `RELEASE`. It runs on the writer.
pub(crate) fn is_explicit_transaction_sql(sql: &str) -> bool {
    transaction_verb(sql).is_some()
}

// ============================================================================
// Connection Statements
// ============================================================================

// A rusqlite program has one connection in autocommit mode. Here the writer wraps its writes in a transaction and the
// readers are other connections, so statements about the connection itself need care.

/// PRAGMAs that answer about the schema or the file, with or without an argument: any connection will do.
const SCHEMA_PRAGMAS: [&str; 10] = [
    constants::TABLE_INFO,
    constants::TABLE_XINFO,
    constants::TABLE_LIST,
    constants::INDEX_INFO,
    constants::INDEX_LIST,
    constants::INDEX_XINFO,
    constants::FOREIGN_KEY_LIST,
    constants::FOREIGN_KEY_CHECK,
    constants::INTEGRITY_CHECK,
    constants::QUICK_CHECK,
];

/// PRAGMAs that do something even without a value.
const ACTION_PRAGMAS: [&str; 4] = [
    constants::WAL_CHECKPOINT,
    constants::OPTIMIZE,
    constants::INCREMENTAL_VACUUM,
    constants::SHRINK_MEMORY,
];

/// PRAGMAs read without a value whose answer is kept in the database or fixed by the library, so that a reader has it
/// as committed. Reading any other PRAGMA reads a setting of a connection (`cache_size`, `busy_timeout`,
/// `query_only`), and asks the writer, which is the connection the settings are made on.
const DATABASE_PRAGMAS: [&str; 14] = [
    constants::APPLICATION_ID,
    constants::AUTO_VACUUM,
    constants::COLLATION_LIST,
    constants::COMPILE_OPTIONS,
    constants::DATA_VERSION,
    constants::ENCODING,
    constants::FREELIST_COUNT,
    constants::FUNCTION_LIST,
    constants::MODULE_LIST,
    constants::PAGE_COUNT,
    constants::PAGE_SIZE,
    constants::PRAGMA_LIST,
    constants::SCHEMA_VERSION,
    constants::USER_VERSION,
];

/// PRAGMAs that SQLite refuses or silently ignores inside a transaction.
const AUTOCOMMIT_PRAGMAS: [&str; 6] = [
    constants::JOURNAL_MODE,
    constants::SYNCHRONOUS,
    constants::FOREIGN_KEYS,
    constants::TEMP_STORE,
    constants::PAGE_SIZE,
    constants::AUTO_VACUUM,
];

/// `PRAGMA [schema.]name`, followed or not by `= value` or `(value)`.
struct GkPragma<'a> {
    name: &'a str,
    has_value: bool,
    /// Asked of schema `temp`, of which each connection has its own: the writer's is the one that is written.
    temporary: bool,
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

    /// Whether it belongs to the writer: it sets or does something, reads a setting of the writer, or asks about the
    /// writer's temporary schema.
    fn belongs_to_writer(&self) -> bool {
        self.temporary || self.changes_something() || self.reads_writer_setting()
    }

    /// Whether it only reads a setting of the writer connection.
    fn reads_writer_setting(&self) -> bool {
        !self.has_value
            && !self.is_one_of(&SCHEMA_PRAGMAS)
            && !self.is_one_of(&DATABASE_PRAGMAS)
            && !self.is_one_of(&ACTION_PRAGMAS)
    }

    /// Whether it must run outside a transaction to work as on a plain connection.
    fn needs_autocommit(&self) -> bool {
        self.name.eq_ignore_ascii_case(constants::WAL_CHECKPOINT)
            || (self.has_value && self.is_one_of(&AUTOCOMMIT_PRAGMAS))
    }
}

/// The `PRAGMA` whose text, after the keyword, is `rest`.
fn pragma_of(rest: &str) -> GkPragma<'_> {
    let (mut name, mut rest) = split_name(skip_blank(rest, false));
    rest = skip_blank(rest, false);
    let mut temporary = false;
    // BRANCH: what came first was the schema's name
    if let Some(qualified) = rest.strip_prefix('.') {
        temporary = name.eq_ignore_ascii_case(constants::TEMP);
        (name, rest) = split_name(skip_blank(qualified, false));
        rest = skip_blank(rest, false);
    }
    GkPragma {
        name,
        has_value: matches!(rest.as_bytes().first(), Some(b'=' | b'(')),
        temporary,
    }
}

/// The statement as a `PRAGMA`, if it is one.
fn parse_pragma(sql: &str) -> Option<GkPragma<'_>> {
    match head(sql) {
        (GkKeyword::Pragma, rest) => Some(pragma_of(rest)),
        _ => None,
    }
}

/// Whether the text may set `PRAGMA busy_timeout`, alone or further into a batch.
pub(crate) fn may_set_busy_timeout(sql: &str) -> bool {
    BUSY_TIMEOUT_WORDS.in_text(sql) && sql.contains(['=', '('])
}

/// Whether the text may set `PRAGMA defer_foreign_keys`, alone or further into a batch.
pub(crate) fn may_defer_foreign_keys(sql: &str) -> bool {
    DEFER_FOREIGN_KEYS_WORDS.in_text(sql)
}

/// Returns true if the statement is a PRAGMA that belongs to the writer connection: one that sets or does something,
/// or reads a setting of the writer.
pub(crate) fn is_state_modifying_pragma(sql: &str) -> bool {
    parse_pragma(sql).is_some_and(|p| p.belongs_to_writer())
}

/// Whether the text selects from the table-valued form of a PRAGMA that reads a setting of the writer connection
/// (`SELECT * FROM pragma_cache_size`): a reader would answer with its own. Or of one that does something
/// (`SELECT * FROM pragma_optimize`), which a reader cannot do.
fn selects_a_writer_setting(sql: &str) -> bool {
    const PREFIX: &[u8] = constants::PRAGMA_TABLE_PREFIX;
    let bytes = sql.as_bytes();
    let of_name = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    bytes.windows(PREFIX.len()).enumerate().any(|(at, found)| {
        // A whole word: what `pragma_` ends is something else.
        if !found.eq_ignore_ascii_case(PREFIX)
            || at.checked_sub(1).is_some_and(|i| of_name(&bytes[i]))
        {
            return false;
        }
        // Past ASCII bytes only: both ends are character boundaries.
        let start = at + PREFIX.len();
        let end = start + bytes[start..].iter().take_while(|&b| of_name(b)).count();
        let pragma = GkPragma {
            name: &sql[start..end],
            has_value: false,
            temporary: false,
        };
        // One that does something (`pragma_optimize`) writes, though SQLite calls the `SELECT` read-only.
        pragma.reads_writer_setting() || pragma.is_one_of(&ACTION_PRAGMAS)
    })
}

/// Whether the statement goes to the writer whatever SQLite says about it being read-only. (SQLite calls
/// `CREATE TRIGGER IF NOT EXISTS` read-only while the trigger is there, and `ATTACH` too, and applies some PRAGMAs while
/// it prepares them, under `EXPLAIN` too: none may reach a reader. A call of `last_insert_rowid()` or `changes()`
/// reports on the connection that runs it, so it goes to the writer.)
pub(crate) fn belongs_to_writer(sql: &str) -> bool {
    match head(sql) {
        (GkKeyword::Pragma, rest) => pragma_of(rest).belongs_to_writer(),
        (GkKeyword::Other, _) => {
            explains_a_pragma(sql)
                || calls_a_connection_function(sql)
                || selects_a_writer_setting(sql)
        }
        // Transaction control, CREATE, DROP, REINDEX, ATTACH, DETACH and VACUUM.
        _ => true,
    }
}

/// `EXPLAIN [QUERY PLAN] PRAGMA ...`: preparing it prepares the PRAGMA, which may apply it.
fn explains_a_pragma(sql: &str) -> bool {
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

/// Whether the statement calls a function that reports on the connection running it. The word search rules most
/// statements out in one pass; the call is then looked for.
fn calls_a_connection_function(sql: &str) -> bool {
    CONNECTION_FUNCTIONS.in_text(sql)
        && CONNECTION_FUNCTIONS
            .words()
            .iter()
            .any(|name| calls_function(sql, name))
}

/// [`belongs_to_writer`] for a batch, judged by the words in it and the connection functions it calls. The second
/// matters beyond the batch: its answer is cached, and a single statement of the same text trusts the cache.
pub(crate) fn batch_belongs_to_writer(sql: &str) -> bool {
    CONNECTION_WORDS.in_text(sql)
        || calls_a_connection_function(sql)
        || selects_a_writer_setting(sql)
}

/// Whether a batch may hold transaction control, or a statement about the connection: only then does the text of each
/// of its statements need a look.
pub(crate) fn batch_needs_a_look(sql: &str) -> bool {
    TRANSACTION_WORDS.in_text(sql) || CONNECTION_WORDS.in_text(sql)
}

/// Whether a batch may hold transaction control.
pub(crate) fn batch_may_control_transactions(sql: &str) -> bool {
    TRANSACTION_WORDS.in_text(sql)
}

/// Whether the statement, or batch, may change the journal mode. A lone read of it does not.
pub(crate) fn may_change_journal_mode(sql: &str) -> bool {
    // A `;` with more behind it may start another statement, which only the first one's parse would miss.
    let statement = sql.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    JOURNAL_MODE_WORDS.in_text(sql)
        && (statement.contains(';')
            || !parse_pragma(sql).is_some_and(|p| {
                p.name.eq_ignore_ascii_case(constants::JOURNAL_MODE) && !p.has_value
            }))
}

/// Whether the statement must run outside a transaction to work as it does on a plain connection.
pub(crate) fn needs_autocommit(sql: &str) -> bool {
    match head(sql) {
        (GkKeyword::Pragma, rest) => pragma_of(rest).needs_autocommit(),
        (keyword, _) => matches!(
            keyword,
            GkKeyword::Attach | GkKeyword::Detach | GkKeyword::Vacuum
        ),
    }
}

/// Whether the statement runs with no transaction of the writer's around it: it controls transactions itself, or
/// must run outside one to work as on a plain connection. One parse for both.
pub(crate) fn runs_outside_a_transaction(sql: &str) -> bool {
    match head(sql) {
        (GkKeyword::Pragma, rest) => pragma_of(rest).needs_autocommit(),
        (GkKeyword::Create | GkKeyword::Reshape | GkKeyword::Other, _) => false,
        _ => true,
    }
}

/// What the statement's text says about it, before SQLite is asked: `Some(true)` it changes something, `Some(false)`
/// it is a PRAGMA that only reads. `None`: ask SQLite.
pub(crate) fn changes_by_text(sql: &str) -> Option<bool> {
    match head(sql) {
        (GkKeyword::Pragma, rest) => Some(pragma_of(rest).changes_something()),
        (GkKeyword::Attach | GkKeyword::Detach | GkKeyword::Vacuum, _) => Some(true),
        _ => None,
    }
}

/// Whether the statement asks about the schema: a PRAGMA such as `table_info` or `index_list`, or a text naming one of
/// their table-valued forms or the temporary schema table. The writer answers it when it has attached databases or
/// temporary tables of its own: a reader would answer for its own, empty, ones.
pub(crate) fn reads_schema(sql: &str) -> bool {
    parse_pragma(sql).is_some_and(|p| p.is_one_of(&SCHEMA_PRAGMAS))
        || SCHEMA_TABLE_WORDS.in_text(sql)
        // `temp.sqlite_schema` and `temp.sqlite_master`.
        || (SCHEMA_NAME_WORDS.in_text(sql) && TEMPORARY_WORDS.in_text(sql))
}

/// Whether the statement only reads a setting of the writer connection: it shows nothing of a transaction that is open
/// on it.
pub(crate) fn reads_writer_setting(sql: &str) -> bool {
    parse_pragma(sql).is_some_and(|p| p.reads_writer_setting())
}

/// Whether the statement gives the writer connection something the readers will not have: an attached database or a
/// temporary object.
pub(crate) fn creates_private_schema(sql: &str) -> bool {
    match head(sql) {
        (GkKeyword::Attach, _) => true,
        (GkKeyword::Create, rest) => TEMPORARY_WORDS.in_text(rest),
        _ => false,
    }
}

/// [`creates_private_schema`] for a batch, judged by the words in it.
pub(crate) fn batch_may_create_private_schema(sql: &str) -> bool {
    PRIVATE_SCHEMA_WORDS.in_text(sql)
}

/// Returns the cached classification for `sql` on this thread, if it was classified before.
/// Needs no connection, so callers can skip opening or borrowing the reader entirely.
#[inline]
pub(crate) fn cached_readonly(sql: &str) -> Option<bool> {
    // A thread that is exiting has no cache left.
    READONLY_CACHE
        .try_with(|c| c.borrow().get(sql).copied())
        .ok()
        .flatten()
}

/// Classifies a statement directly via SQLite's native `sqlite3_stmt_readonly`, remembering the
/// answer per thread. Parses with `conn.prepare()` (not the statement cache) so write statements
/// never occupy a slot in the reader's compiled-statement cache.
pub(crate) fn is_readonly_statement(
    conn: &Connection,
    sql: &str,
) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Transaction control and statements about the connection go to the writer, whatever SQLite calls them
    if belongs_to_writer(sql) {
        return Ok(false);
    }

    // BRANCH: Answered by an earlier parse on this thread
    if let Some(readonly) = cached_readonly(sql) {
        return Ok(readonly);
    }

    ask_sqlite(conn, sql)
}

/// [`is_readonly_statement`] for a caller that has already looked at the text and the cache: SQLite is asked, and its
/// answer remembered.
pub(crate) fn ask_sqlite(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    let readonly = conn.prepare(sql)?.readonly();
    // BRANCH: a long statement (an inlined list) is not kept: the cache is bounded in bytes as well as entries
    if sql.len() <= CACHED_BATCH_LIMIT {
        remember_readonly(sql, readonly);
    }
    Ok(readonly)
}

fn remember_readonly(sql: &str, readonly: bool) {
    // `Err`: the thread is exiting, and there is nothing to remember it for.
    let _ = READONLY_CACHE.try_with(|c| {
        let mut map = c.borrow_mut();
        if map.len() >= READONLY_CACHE_LIMIT {
            map.clear();
        }
        map.insert(sql.to_owned(), readonly);
    });
}

/// Classifies an entire batch of statements.
/// If any statement in the batch is non-readonly, returns false (route entire batch to writer). So does a batch that
/// mentions `PRAGMA`, `ATTACH`, `DETACH` or `VACUUM`, without a look at it: preparing some PRAGMAs applies them. So
/// does one that calls `last_insert_rowid()`, `changes()` or `total_changes()`, which report on the writer.
///
/// SQLite splits the batch, so semicolons in strings, comments and trigger bodies do not.
pub(crate) fn is_readonly_batch(conn: &Connection, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
    // BRANCH: Answered by an earlier parse on this thread
    if let Some(readonly) = cached_readonly(sql) {
        return Ok(readonly);
    }
    ask_sqlite_about_batch(conn, sql)
}

/// [`is_readonly_batch`] for a caller that does not trust the cache: SQLite is asked, and its answer remembered.
pub(crate) fn ask_sqlite_about_batch(
    conn: &Connection,
    sql: &str,
) -> Result<bool, GkSqliteErrorEnum> {
    let mut readonly = !batch_belongs_to_writer(sql);
    // SQLite calls transaction control read-only, and a `CREATE` or `DROP` with nothing to do, so a statement's text is
    // looked at, but only when the batch may hold one: fetching it copies it.
    let look = readonly && (batch_may_control_transactions(sql) || RESHAPE_WORDS.in_text(sql));
    let mut statements = Batch::new(conn, sql);
    // Stops at the first write: a later statement may need what an earlier one creates.
    while readonly && let Some(statement) = statements.next()? {
        // No text (SQLite could not copy it: out of memory, or longer than `SQLITE_LIMIT_LENGTH`): the writer takes
        // the batch, which is right whatever the statement is.
        readonly = statement.readonly()
            && !(look
                && statement
                    .expanded_sql()
                    .is_none_or(|text| belongs_to_writer(&text)));
    }
    // BRANCH: short enough to keep
    if sql.len() <= CACHED_BATCH_LIMIT {
        remember_readonly(sql, readonly);
    }
    Ok(readonly)
}

// ============================================================================
// Contract Implementation
// ============================================================================

impl GkSqlClassification for str {
    fn is_explicit_transaction_sql(&self) -> bool {
        is_explicit_transaction_sql(self)
    }

    fn is_state_modifying_pragma(&self) -> bool {
        is_state_modifying_pragma(self)
    }

    fn cached_readonly(&self) -> Option<bool> {
        cached_readonly(self)
    }

    fn is_readonly_statement(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum> {
        is_readonly_statement(conn, self)
    }

    fn is_readonly_batch(&self, conn: &Connection) -> Result<bool, GkSqliteErrorEnum> {
        is_readonly_batch(conn, self)
    }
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
                is_state_modifying_pragma(sql) && runs_outside_a_transaction(sql),
                "{sql}"
            );
        }
        assert!(!is_state_modifying_pragma("PRAGMA table_info(t)"));
        // A setting of the connection is read where it was set; what the database keeps, on a reader.
        assert!(is_state_modifying_pragma("PRAGMA cache_size"));
        assert!(reads_writer_setting("PRAGMA query_only"));
        assert!(!is_state_modifying_pragma("PRAGMA page_count"));
        assert!(is_state_modifying_pragma("PRAGMA cache_size=1"));
        assert!(!runs_outside_a_transaction("PRAGMA user_version=1"));
        assert!(reads_writer_setting("PRAGMA main.synchronous"));
        assert!(!reads_writer_setting("PRAGMA synchronous=OFF"));
        // Kept in the database, where a transaction may have changed it.
        assert!(!reads_writer_setting("PRAGMA user_version"));
        assert!(!reads_writer_setting("SELECT 'PRAGMA foreign_keys'"));
    }

    #[test]
    fn connection_functions_and_explained_pragmas_go_to_the_writer() {
        for sql in [
            "SELECT last_insert_rowid()",
            "select CHANGES ( )",
            "SELECT x, total_changes() FROM t",
            "EXPLAIN PRAGMA case_sensitive_like=1",
            "explain query plan pragma cache_size",
        ] {
            assert!(belongs_to_writer(sql), "{sql}");
        }
        for sql in [
            "SELECT \"changes\"()",
            "SELECT `changes`()",
            "SELECT changes/* a */()",
            "SELECT [last_insert_rowid]()",
        ] {
            assert!(belongs_to_writer(sql), "{sql}");
        }
        for sql in [
            "SELECT \"changes\" FROM t",
            "SELECT [changes FROM t",
            "SELECT * FROM changes",
            "SELECT changes_made() FROM t",
            "EXPLAIN SELECT 1",
            "EXPLAIN QUERY PLAN SELECT * FROM t",
        ] {
            assert!(!belongs_to_writer(sql), "{sql}");
        }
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
