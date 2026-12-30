//! `src/sql/router.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::router::{
    belongs_to_writer, is_state_modifying_pragma, may_change_journal_mode, reads_writer_setting,
    runs_outside_a_transaction, savepoint_named,
};

// ============================================================================
// Tests
// ============================================================================

/// SQLite's own answer to each says the name it read.
#[test]
fn a_savepoint_is_named_as_sqlite_names_it() {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for verb in ["RELEASE", "RELEASE SAVEPOINT", "ROLLBACK TRANSACTION TO"] {
        for name in [
            "x",
            "savepoint_1",
            "SAVEPOINT1",
            "é",
            "a$b",
            "\"\"",
            "\"x\"\"y\"",
            "`x``y`",
            "'x''y'",
            "[x y]",
            "\"savepoint\"",
        ] {
            let sql = format!("{verb} {name}");
            let answer = conn.execute_batch(&sql).unwrap_err().to_string();
            let wanted = answer.strip_prefix("no such savepoint: ");
            assert!(wanted.is_some(), "{sql}: {answer}");
            assert_eq!(savepoint_named(&sql).as_deref(), wanted, "{sql}");
        }
    }
    // SQLite calls the second incomplete: its `savepoint` is no name.
    assert_eq!(savepoint_named("RELEASE"), None);
    assert_eq!(savepoint_named("RELEASE savepoint"), None);
    assert_eq!(savepoint_named("ROLLBACK"), None);
}

#[test]
fn a_pragma_is_read_with_its_schema_quotes_and_comments() {
    for sql in [
        "PRAGMA foreign_keys=OFF",
        " ;/* a */ pragma\n main . foreign_keys ( 0 )",
        "PRAGMA \"main\".[foreign_keys] = 0",
        "PRAGMA é$.foreign_keys = 0",
        "PRAGMA \"a\"\"b\".foreign_keys = 0",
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
