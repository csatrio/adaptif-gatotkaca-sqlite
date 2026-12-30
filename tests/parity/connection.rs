//! What a program written for plain `rusqlite` expects to work: statements about the connection itself, attached
//! databases and temporary tables, parameters of every kind, and rows that look the same on either path.

use crate::fixtures::int;
use crate::fixtures::shared;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkArc, GkJournalMode, GkSqliteConfig, GkSqliteDb, GkSqliteError, GkSqliteParams, GkSqliteValue,
    gk_named_params, gk_params, rusqlite,
};
use std::{
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

/// A database in a directory of its own, which goes when this does.
struct GkScratch {
    // Out of size order on purpose, an exception AGENTS.md names: fields drop in order, and the database closes
    // before its directory is removed.
    db: GkArc<GkSqliteDb>,
    dir: TempDir,
}

impl GkScratch {
    fn new() -> Self {
        Self::with(GkSqliteConfig::default())
    }

    fn with(config: GkSqliteConfig) -> Self {
        let dir = crate::fixtures::tempdir();
        let db = GkSqliteDb::open(dir.path().join("main.db").to_str().unwrap(), config).unwrap();
        Self { db, dir }
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_owned()
    }
}

/// Whether it is what a caller is told that waited too long behind a transaction.
fn timed_out<T>(result: &Result<T, GkSqliteError>) -> bool {
    matches!(
        result,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::TIMEOUT,
            ..
        })
    )
}

fn impatient() -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(200))
        .build()
        .unwrap()
}

fn run(db: &GkSqliteDb, sql: &str) {
    db.execute(sql, ()).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The value of a setting on the writer connection itself.
fn on_writer(db: &GkSqliteDb, pragma: &'static str) -> i64 {
    db.transaction(move |conn| Ok(conn.query_row(pragma, [], |r| r.get(0))?))
        .unwrap()
}

/// The value of a setting on this thread's reader. `read` is ready at once: one poll answers it.
fn on_reader(db: &GkSqliteDb, pragma: &'static str) -> i64 {
    let mut future =
        std::pin::pin!(db.read(move |conn| Ok(conn.query_row(pragma, [], |r| r.get(0))?)));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) else {
        panic!("a read was not ready at once");
    };
    value.unwrap()
}

fn orphan(db: &GkSqliteDb) -> Result<usize, GkSqliteError> {
    db.execute("INSERT INTO child VALUES (99)", ())
        .map(|o| o.rows)
}

const PARENT_AND_CHILD: &str =
    "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(p REFERENCES parent(id));";

#[test]
fn vacuum_runs() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    run(db, "VACUUM");
    db.execute_batch("INSERT INTO t VALUES (1); VACUUM; INSERT INTO t VALUES (2);")
        .unwrap();
    run(db, &format!("VACUUM INTO '{}'", scratch.path("copy.db")));
    let copy = rusqlite::Connection::open(scratch.path("copy.db")).unwrap();
    let rows: i64 = copy
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 2);
}

#[test]
fn settings_reach_the_writer_connection() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.execute_batch(PARENT_AND_CHILD).unwrap();

    // Bundled SQLite enforces foreign keys; turning that off has to be heard.
    assert!(orphan(db).is_err());
    run(db, "PRAGMA foreign_keys=OFF");
    assert_eq!(int(db, "PRAGMA foreign_keys"), 0);
    assert_eq!(orphan(db).unwrap(), 1);
    run(db, "PRAGMA foreign_keys = ON");
    assert!(orphan(db).is_err());

    run(db, "PRAGMA recursive_triggers=ON");
    assert_eq!(on_writer(db, "PRAGMA recursive_triggers"), 1);
    run(db, "PRAGMA synchronous=FULL");
    assert_eq!(on_writer(db, "PRAGMA synchronous"), 2);
    run(db, "PRAGMA main.synchronous=OFF");
    assert_eq!(on_writer(db, "PRAGMA synchronous"), 0);
    run(db, "PRAGMA optimize");
    run(db, "PRAGMA wal_checkpoint(TRUNCATE)");
    db.execute_batch("PRAGMA wal_checkpoint;").unwrap();
    run(db, "PRAGMA journal_mode=DELETE");
    let mode: String = db
        .query_row("PRAGMA journal_mode", (), |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[test]
fn a_repeated_pragma_takes_effect_every_time() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    // SQLite applies some while preparing them, and fixes the answer of others then.
    for (set, value) in [("FULL", 2), ("OFF", 0), ("FULL", 2), ("OFF", 0)] {
        run(db, &format!("PRAGMA synchronous={set}"));
        assert_eq!(int(db, "PRAGMA synchronous"), value, "{set}");
    }
    for size in [-100, -200, -100] {
        run(db, &format!("PRAGMA cache_size={size}"));
        assert_eq!(on_writer(db, "PRAGMA cache_size"), size);
    }
}

#[test]
fn a_batch_may_hold_statements_that_need_no_transaction_around_them() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.execute_batch(PARENT_AND_CHILD).unwrap();
    db.execute_batch(
        "CREATE TABLE log(a); PRAGMA foreign_keys=OFF; INSERT INTO child VALUES (7); PRAGMA foreign_keys=ON;",
    )
    .unwrap();
    assert_eq!(int(db, "SELECT count(*) FROM child"), 1);
    assert!(orphan(db).is_err());
}

#[test]
fn a_batch_that_sets_the_user_version_stays_atomic() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    let failed = db
        .execute_batch("PRAGMA user_version=7; CREATE TABLE t(a); INSERT INTO no_such VALUES (1);");
    assert!(failed.is_err());
    assert_eq!(int(db, "PRAGMA user_version"), 0);
    assert_eq!(int(db, "SELECT count(*) FROM sqlite_schema"), 0);
}

#[test]
fn classifying_a_batch_leaves_the_reader_alone() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.execute_batch("PRAGMA query_only=0; SELECT 1;").unwrap();
    assert_eq!(on_reader(db, "PRAGMA query_only"), 1);
    // Read back through the router, a setting is the writer's, where it was set.
    assert_eq!(int(db, "PRAGMA query_only"), 0);
}

#[test]
fn a_setting_reads_back_as_it_was_set() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    for (set, read, value) in [
        ("PRAGMA cache_size=-123", "PRAGMA cache_size", -123),
        ("PRAGMA busy_timeout=777", "PRAGMA busy_timeout", 777),
        ("PRAGMA temp_store=2", "PRAGMA temp_store", 2),
        (
            "PRAGMA wal_autocheckpoint=55",
            "PRAGMA wal_autocheckpoint",
            55,
        ),
    ] {
        db.execute_batch(set).unwrap();
        assert_eq!(int(db, read), value, "{read}");
    }
}

#[test]
fn connection_functions_report_on_the_writer() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    run(db, "INSERT INTO t VALUES (1)");
    run(db, "INSERT INTO t VALUES (2)");
    assert_eq!(int(db, "SELECT last_insert_rowid()"), 2);
    assert_eq!(int(db, "SELECT changes()"), 1);
    assert!(int(db, "SELECT total_changes()") >= 2);
    // A batch of the same text runs on the writer too, and leaves no "read-only" answer for the statement to trust.
    for sql in [
        "SELECT last_insert_rowid()",
        "SELECT changes()",
        "SELECT total_changes()",
    ] {
        db.execute_batch(sql).unwrap();
    }
    assert_eq!(int(db, "SELECT last_insert_rowid()"), 2);
    assert_eq!(int(db, "SELECT changes()"), 1);
    // Still a read: a table named like the function stays on the reader, and works.
    run(db, "CREATE TABLE changes(a)");
    assert_eq!(int(db, "SELECT count(*) FROM changes"), 0);
}

#[test]
fn explaining_a_pragma_leaves_the_reader_alone() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE w(a)");
    run(db, "INSERT INTO w VALUES ('ABC')");
    db.query_map("EXPLAIN PRAGMA case_sensitive_like=1", (), |_| Ok(()))
        .unwrap();
    assert_eq!(int(db, "SELECT count(*) FROM w WHERE a LIKE 'abc'"), 1);
}

#[test]
fn an_attached_database_is_usable_from_any_thread() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.execute("ATTACH ?1 AS other", (scratch.path("other.db"),))
        .unwrap();
    run(db, "CREATE TABLE other.t(a)");
    run(db, "INSERT INTO other.t VALUES (1)");
    db.execute_batch("INSERT INTO other.t VALUES (2); INSERT INTO t VALUES (3);")
        .unwrap();
    assert_eq!(int(db, "SELECT count(*) FROM other.t"), 3);
    thread::scope(|scope| {
        scope.spawn(|| {
            let all = db
                .query_map("SELECT a FROM other.t ORDER BY a", (), |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
            assert_eq!(all, [1, 2, 3]);
        });
    });
    run(db, "DETACH other");
    assert!(db.query_records("SELECT * FROM other.t", ()).is_err());
}

#[test]
fn a_temporary_table_works() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TEMP TABLE staging(a)");
    run(db, "INSERT INTO staging VALUES (1)");
    db.execute_many("INSERT INTO staging VALUES (?1)", vec![(2,)])
        .unwrap();
    assert_eq!(int(db, "SELECT sum(a) FROM staging"), 3);
    assert_eq!(
        db.query_records("SELECT a FROM staging", ()).unwrap().len(),
        2
    );
    // A mistake is still SQLite's own error.
    let wrong = db.query_row("SELECT a FROM no_such_table", (), |r| r.get::<_, i64>(0));
    assert!(wrong.unwrap_err().to_string().contains("no such table"));
}

/// A text is remembered as a read once per thread, whatever database it was asked of. Where the table it names is one
/// only the writer has, the reader cannot prepare it, and the writer answers.
#[test]
fn a_read_remembered_from_another_database_finds_the_writers_table() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    let other = GkScratch::new();
    other
        .db
        .execute_batch("CREATE TABLE staging(a); INSERT INTO staging VALUES (7);")
        .unwrap();
    let sql = "SELECT count(*) FROM staging";
    assert_eq!(int(&other.db, sql), 1);
    run(db, "CREATE TEMP TABLE staging(a)");
    run(db, "INSERT INTO staging VALUES (1), (2)");
    assert_eq!(int(db, sql), 2);
    assert_eq!(db.query_map(sql, (), |r| r.get::<_, i64>(0)).unwrap(), [2]);
    assert_eq!(db.query_records(sql, ()).unwrap().len(), 1);
    db.execute_batch(sql).unwrap();
    // The other database still reads its own table, on its reader.
    assert_eq!(int(&other.db, sql), 1);
}

/// A table dropped and made again as a temporary one: this thread's reader still holds the statement it prepared
/// for the real table. The read that finds it stale forgets it, and the writer answers from then on.
#[test]
fn a_read_of_a_table_that_became_temporary_reaches_the_writer() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.execute_batch("CREATE TABLE staging(a); INSERT INTO staging VALUES (7);")
        .unwrap();
    let sql = "SELECT count(*) FROM staging";
    assert_eq!(int(db, sql), 1);
    run(db, "DROP TABLE staging");
    run(db, "CREATE TEMP TABLE staging(a)");
    // The one read that meets the stale statement may fail: a read is never run twice.
    let _ = db.query_row(sql, (), |r| r.get::<_, i64>(0));
    assert_eq!(int(db, sql), 0);
    run(db, "INSERT INTO staging VALUES (1)");
    assert_eq!(int(db, sql), 1);
}

#[test]
fn a_read_that_needs_the_writer_does_not_see_another_threads_session() {
    let scratch = GkScratch::with(impatient());
    let db = &scratch.db;
    run(db, "ATTACH ':memory:' AS side");
    run(db, "CREATE TABLE side.t(a)");
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO side.t VALUES (1)", ())
        .unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            let read = db.query_row("SELECT count(*) FROM side.t", (), |r| r.get::<_, i64>(0));
            assert!(timed_out(&read), "{read:?}");
        });
    });
    db.end_session(session, false).unwrap();
    assert_eq!(int(db, "SELECT count(*) FROM side.t"), 0);
}

#[test]
fn a_cached_query_follows_a_change_of_its_table() {
    let db = shared();
    db.execute_batch("CREATE TABLE cached_query(a); INSERT INTO cached_query VALUES (1);")
        .unwrap();
    let width = || {
        db.query_records("SELECT * FROM cached_query", ()).unwrap()[0]
            .values
            .len()
    };
    assert_eq!(width(), 1);
    run(db, "ALTER TABLE cached_query ADD COLUMN b DEFAULT 2");
    assert_eq!(width(), 2);
    run(db, "ALTER TABLE cached_query DROP COLUMN a");
    let row = &db.query_records("SELECT * FROM cached_query", ()).unwrap()[0];
    assert_eq!((&*row.column_names[0], row.values.len()), ("b", 1));
}

#[test]
fn rows_of_an_in_memory_database_are_mapped_while_it_is_locked() {
    let db = GkSqliteDb::open(":memory:", impatient()).unwrap();
    run(&db, "CREATE TABLE t(a)");
    thread::scope(|scope| {
        // A thread that has not read yet.
        scope.spawn(|| {
            let session = db.begin_session().unwrap();
            db.session_execute(session, "INSERT INTO t VALUES (5)", ())
                .unwrap();
            let sum: i64 = db
                .session_query_row(session, "SELECT sum(a) AS total FROM t", (), |r| {
                    r.get("total")
                })
                .unwrap();
            assert_eq!(sum, 5);
            db.end_session(session, true).unwrap();
        });
    });
}

#[test]
fn a_path_that_gives_every_connection_its_own_database_is_refused() {
    // A URI that names no file is a temporary database, as the empty path is. With a rollback journal too: WAL, which
    // such a database cannot have, must not be what refuses it.
    let mut rollback_journal = GkSqliteConfig::default();
    rollback_journal.writer_pragmas.journal_mode = Some(GkJournalMode::Delete);
    for path in [
        "",
        "file::memory:",
        "file:x?mode=memory",
        "file:",
        "file:?cache=private",
        "file:#fragment",
        "file://",
        "file://localhost",
    ] {
        for config in [GkSqliteConfig::default(), rollback_journal.clone()] {
            let opened = GkSqliteDb::open(path, config);
            assert!(
                matches!(
                    opened,
                    Err(GkSqliteError {
                        code: GkSqliteErrorCode::INVALID_INPUT,
                        ..
                    })
                ),
                "{path:?}"
            );
        }
    }
    // A shared in-memory database is one database, but it cannot have WAL: the default asks for it, and the error
    // says why and what to set instead.
    let refused = GkSqliteDb::open(
        "file:parity?mode=memory&cache=shared",
        GkSqliteConfig::default(),
    );
    let Err(error) = refused else {
        panic!("WAL on an in-memory database was not refused");
    };
    assert_eq!(error.code, GkSqliteErrorCode::JOURNAL_MODE_REFUSED);
    assert!(error.to_string().contains("SQLite kept `memory`"));
    let message = error.to_string();
    assert!(
        message.contains("in-memory database") && message.contains("GkJournalMode::Memory"),
        "{message}"
    );
    let mut config = GkSqliteConfig::default();
    config.writer_pragmas.journal_mode = Some(GkJournalMode::Memory);
    let shared = GkSqliteDb::open("file:parity?mode=memory&cache=shared", config);
    run(&shared.unwrap(), "CREATE TABLE t(a)");
    // `:memory:` asks for MEMORY by itself.
    let own = GkSqliteDb::open(":memory:", GkSqliteConfig::default()).unwrap();
    assert_eq!(
        own.pragma_query_value(None, "journal_mode", |r| r.get::<_, String>(0))
            .unwrap(),
        "memory"
    );
}

#[test]
fn a_memdb_name_without_a_slash_is_refused() {
    let mut config = GkSqliteConfig::default();
    config.writer_pragmas.journal_mode = Some(GkJournalMode::Memory);
    // Private to each connection: the readers would see a database of their own.
    assert!(matches!(
        GkSqliteDb::open("file:gk_private?vfs=memdb", config.clone()),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    let shared = GkSqliteDb::open("file:/gk_parity_shared?vfs=memdb", config).unwrap();
    run(&shared, "CREATE TABLE t(a)");
    run(&shared, "INSERT INTO t VALUES (1)");
    assert_eq!(int(&shared, "SELECT count(*) FROM t"), 1);
}

#[test]
fn a_schema_pragma_about_a_temporary_table_is_answered() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    // Read once first, so that a stale answer could be cached.
    assert_eq!(
        db.query_map("PRAGMA table_info(tt)", (), |_| Ok(()))
            .unwrap()
            .len(),
        0
    );
    run(db, "CREATE TEMP TABLE tt(a, b)");
    for sql in ["PRAGMA table_info(tt)", "PRAGMA temp.table_info(tt)"] {
        assert_eq!(db.query_map(sql, (), |_| Ok(())).unwrap().len(), 2, "{sql}");
    }
}

#[test]
fn a_quoted_connection_function_reports_on_the_writer() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    run(db, "INSERT INTO t VALUES (1), (2)");
    for sql in [
        "SELECT \"changes\"()",
        "SELECT `changes`()",
        "SELECT changes/* c */()",
    ] {
        assert_eq!(int(db, sql), 2, "{sql}");
    }
}

#[test]
fn a_write_behind_a_busy_session_times_out_on_time() {
    let scratch = GkScratch::with(impatient());
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    let session = db.begin_session().unwrap();
    thread::scope(|scope| {
        let other = scope.spawn(|| {
            let start = Instant::now();
            let write = db.execute("INSERT INTO t VALUES (1)", ());
            assert!(timed_out(&write), "{write:?}");
            start.elapsed()
        });
        let other_session = scope.spawn(|| db.begin_session());
        // The session stays in use for far longer than the others are prepared to wait.
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(3) {
            db.session_execute(session, "INSERT INTO t VALUES (2)", ())
                .unwrap();
            thread::sleep(Duration::from_millis(20));
        }
        let waited = other.join().unwrap();
        assert!(waited < Duration::from_millis(1500), "{waited:?}");
        assert!(timed_out(&other_session.join().unwrap()));
    });
    db.end_session(session, true).unwrap();
}

#[test]
fn every_kind_of_value_binds() {
    let db = shared();
    let text = String::from("text");
    let sixteen = (
        true,
        1i8,
        2i16,
        3i32,
        4i64,
        5isize,
        6u8,
        7u16,
        8u32,
        9.5f32,
        10.5f64,
        &text,
        Box::<str>::from("boxed"),
        &b"raw"[..],
        b"array",
        rusqlite::types::Null,
    );
    let sql = "SELECT json_array(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, hex(?14), hex(?15), ?16)";
    let seen: String = db.query_row(sql, sixteen, |r| r.get(0)).unwrap();
    assert_eq!(
        seen,
        r#"[1,1,2,3,4,5,6,7,8,9.5,10.5,"text","boxed","726177","6172726179",null]"#
    );

    let mixed: String = db
        .query_row(
            "SELECT json_array(?1, ?2, ?3)",
            gk_params![1, "two", rusqlite::types::Value::Real(3.0)],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(mixed, r#"[1,"two",3.0]"#);

    let collected: GkSqliteParams = (1..=20).collect();
    let sql = format!("SELECT {}", vec!["?"; 20].join(" + "));
    assert_eq!(
        db.query_row(&sql, collected, |r| r.get::<_, i64>(0))
            .unwrap(),
        210
    );

    let converted = GkSqliteValue::from_to_sql(&std::num::NonZeroU32::new(8).unwrap()).unwrap();
    assert_eq!(converted, GkSqliteValue::Integer(8));
}

#[test]
fn parameters_bind_by_name_on_every_path() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a, b)");
    let sql = "INSERT INTO t VALUES (:a, $b)";
    db.execute(sql, gk_named_params! { "$b": "one", ":a": 1 })
        .unwrap();
    db.execute_many(
        sql,
        vec![
            gk_named_params! { ":a": 2, "$b": "two" },
            // What is not named is NULL, not what the row before bound.
            gk_named_params! { ":a": 3 },
        ],
    )
    .unwrap();
    let b = |a: i64| {
        db.query_row(
            "SELECT b FROM t WHERE a = :a",
            gk_named_params! { ":a": a },
            |r| r.get::<_, Option<String>>(0),
        )
        .unwrap()
    };
    assert_eq!(
        (b(1), b(2), b(3)),
        (Some("one".into()), Some("two".into()), None)
    );

    let from = || gk_named_params! { "@from": 2 };
    let select = "SELECT a FROM t WHERE a >= @from ORDER BY a";
    let get = |r: &rusqlite::Row<'_>| r.get::<_, i64>(0);
    assert_eq!(db.query_map(select, from(), get).unwrap(), [2, 3]);
    assert_eq!(db.query_records(select, from()).unwrap().len(), 2);
    // On the writer too.
    let session = db.begin_session().unwrap();
    assert_eq!(
        db.session_query_map(session, select, from(), get).unwrap(),
        [2, 3]
    );
    db.end_session(session, true).unwrap();
    let returned: i64 = db
        .query_row(
            "UPDATE t SET b = :b WHERE a = 3 RETURNING a",
            gk_named_params! { ":b": "x" },
            get,
        )
        .unwrap();
    assert_eq!(returned, 3);

    let unknown = db.execute(sql, gk_named_params! { ":nope": 1 });
    assert!(unknown.unwrap_err().to_string().contains("parameter name"));
    let mut nameless = gk_named_params! { ":a": 1 }.unwrap();
    nameless.push(2);
    assert!(db.execute(sql, nameless).is_err());
}

#[test]
fn no_row_is_none() {
    let db = shared();
    run(db, "CREATE TABLE no_row(a)");
    let one = || {
        db.query_row("SELECT a FROM no_row", (), |r| r.get::<_, i64>(0))
            .optional()
    };
    assert_eq!(one().unwrap(), None);
    run(db, "INSERT INTO no_row VALUES (4)");
    assert_eq!(one().unwrap(), Some(4));
    assert!(
        db.query_row("SELECT nope FROM no_row", (), |r| r.get::<_, i64>(0))
            .optional()
            .is_err()
    );
}

#[test]
fn an_insert_that_inserts_nothing_has_no_rowid() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a UNIQUE)");
    run(db, "CREATE TABLE other(a)");
    let ignored = "INSERT OR IGNORE INTO t VALUES (?1)";
    assert_eq!(db.execute_insert(ignored, (1,)).unwrap(), 1);
    // Someone else's insert: its rowid is not ours to report.
    for _ in 0..5 {
        run(db, "INSERT INTO other VALUES (0)");
    }
    let nothing = |inserted: Result<i64, GkSqliteError>| {
        matches!(
            inserted,
            Err(GkSqliteError {
                cause: GkErrorCause::Sqlite(rusqlite::Error::StatementChangedRows(0)),
                ..
            })
        )
    };
    assert!(nothing(db.execute_insert(ignored, (1,))));
    let session = db.begin_session().unwrap();
    assert!(nothing(db.session_execute_insert(session, ignored, (1,))));
    db.end_session(session, true).unwrap();
    // Nor does one of several rows: the rowid would name only the last.
    assert!(matches!(
        db.execute_insert("INSERT INTO other VALUES (1), (2)", ()),
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::StatementChangedRows(2)),
            ..
        })
    ));
}

#[test]
fn a_returning_insert_reports_its_rowid_whatever_it_returns() {
    let db = shared();
    run(
        db,
        "CREATE TABLE returning_insert(id INTEGER PRIMARY KEY, name TEXT)",
    );
    let out = db
        .execute(
            "INSERT INTO returning_insert(name) VALUES ('seven') RETURNING length(name)",
            (),
        )
        .unwrap();
    assert_eq!((out.rows, out.last_insert_rowid), (1, 1));
    let id = db
        .execute_insert(
            "INSERT INTO returning_insert(name) VALUES ('b') RETURNING 42",
            (),
        )
        .unwrap();
    assert_eq!(id, 2);
}

#[test]
fn a_write_on_the_read_path_is_counted_as_committed() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT)");
    let before = db.last_committed();
    let rows = db
        .query_records("INSERT INTO t(name) VALUES ('c') RETURNING id", ())
        .unwrap();
    assert_eq!(rows[0].values[0], GkSqliteValue::Integer(1));
    assert!(db.last_committed() > before);
}

/// `query_row` of a write that returns no row: the write is committed, as rusqlite commits it, though the call is
/// `QueryReturnedNoRows`. It is counted as committed all the same, and is this thread's last write.
#[test]
fn a_write_on_the_read_path_that_returns_no_row_is_counted_as_committed() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT)");
    let before = db.last_committed();
    let none = db.query_row("INSERT INTO t(name) VALUES ('c')", (), |r| {
        r.get::<_, i64>(0)
    });
    assert!(matches!(
        none,
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::QueryReturnedNoRows),
            ..
        })
    ));
    assert_eq!(int(db, "SELECT count(*) FROM t"), 1);
    assert!(db.last_committed() > before);
}

#[test]
fn an_uncommitted_user_version_stays_in_its_transaction() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    let session = db.begin_session().unwrap();
    db.session_execute(session, "PRAGMA user_version=7", ())
        .unwrap();
    thread::scope(|scope| {
        scope.spawn(|| assert_eq!(int(db, "PRAGMA user_version"), 0));
    });
    db.end_session(session, true).unwrap();
    assert_eq!(int(db, "PRAGMA user_version"), 7);
    // The thread that holds a transaction reads its own value.
    run(db, "BEGIN");
    run(db, "PRAGMA user_version=8");
    assert_eq!(int(db, "PRAGMA user_version"), 8);
    run(db, "ROLLBACK");
    assert_eq!(int(db, "PRAGMA user_version"), 7);
}

#[test]
fn a_checkpoint_waits_for_another_transaction_to_end() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (1)", ())
        .unwrap();
    // Setting a flag of the writer needs no wait.
    db.set_autocommit_mode(true).unwrap();
    thread::scope(|scope| {
        let checkpoint = scope.spawn(|| db.checkpoint());
        thread::sleep(Duration::from_millis(50));
        db.end_session(session, true).unwrap();
        checkpoint.join().unwrap().unwrap();
    });
    // The thread holding a transaction would wait for itself.
    run(db, "BEGIN");
    assert!(matches!(
        db.checkpoint(),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    run(db, "COMMIT");
    db.checkpoint().unwrap();
}

#[test]
fn an_unsigned_value_beyond_i64_is_an_error_not_a_negative_number() {
    let largest = u64::try_from(i64::MAX).unwrap();
    assert_eq!(
        GkSqliteValue::try_from(largest).unwrap(),
        GkSqliteValue::Integer(i64::MAX)
    );
    assert!(matches!(
        GkSqliteValue::try_from(largest + 1),
        Err(rusqlite::Error::ToSqlConversionFailure(_))
    ));
    // A `usize` does not fit only where it is 64 bits wide.
    assert_eq!(
        GkSqliteValue::try_from(usize::MAX).is_err(),
        usize::BITS == 64
    );
}

#[test]
fn a_row_from_the_writer_keeps_its_column_names_quotes_included() {
    let db = shared();
    run(db, "CREATE TABLE writer_row_names(a)");
    // Returned by the writer, and handed to the closure as a row with the same names.
    let names = db
        .query_row(
            r#"INSERT INTO writer_row_names VALUES (1) RETURNING a AS "say ""hi""", a AS a_column_name_longer_than_24_bytes"#,
            (),
            |r| {
                let stmt = r.as_ref();
                Ok((
                    stmt.column_name(0)?.to_owned(),
                    stmt.column_name(1)?.to_owned(),
                    r.get::<_, i64>(r#"say "hi""#)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        names,
        (
            r#"say "hi""#.to_owned(),
            "a_column_name_longer_than_24_bytes".to_owned(),
            1
        )
    );
}

#[test]
fn transaction_control_later_in_a_batch_is_seen() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(a)");
    // Short and long texts are searched differently.
    let pad = format!("/* {} */", "padding ".repeat(10));
    for pad in ["", pad.as_str()] {
        // A batch that reads first, then opens a transaction, runs on the writer, and leaves the transaction open.
        db.execute_batch(&format!("SELECT 1; {pad} begin;"))
            .unwrap();
        assert!(db.in_transaction(), "{pad}");
        let before = db.last_committed();
        // A COMMIT that ends a batch commits, and says so.
        db.execute_batch(&format!("INSERT INTO t VALUES (1); {pad} Commit;"))
            .unwrap();
        assert!(!db.in_transaction(), "{pad}");
        assert!(db.last_committed() > before, "{pad}");
    }
    assert_eq!(int(db, "SELECT count(*) FROM t"), 2);
}

/// SQLite takes a byte order mark as blank space, as a script saved with one starts.
#[test]
fn a_byte_order_mark_does_not_hide_the_keyword() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "\u{FEFF}PRAGMA foreign_keys=OFF");
    assert_eq!(on_writer(db, "PRAGMA foreign_keys"), 0);
    db.execute_batch("\u{FEFF}BEGIN; CREATE TABLE b(a); COMMIT;")
        .unwrap();
    assert!(!db.in_transaction());
    assert_eq!(int(db, "SELECT count(*) FROM b"), 0);
}

#[test]
fn a_temporary_schema_is_read_where_it_lives() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TEMP TABLE tmp(a)");
    assert_eq!(int(db, "SELECT count(*) FROM pragma_table_info('tmp')"), 1);
    assert_eq!(int(db, "SELECT count(*) FROM sqlite_temp_schema"), 1);
    assert_eq!(int(db, "SELECT count(*) FROM sqlite_temp_master"), 1);
}

#[test]
fn reading_the_journal_mode_first_does_not_stop_a_batch_changing_it() {
    let scratch = GkScratch::with(impatient());
    let db = &scratch.db;
    run(db, "CREATE TABLE j(a)");
    assert_eq!(int(db, "SELECT count(*) FROM j"), 0); // opens this thread's reader
    db.execute_batch("PRAGMA journal_mode; PRAGMA journal_mode=DELETE;")
        .unwrap();
    let mode: String = db
        .query_row("PRAGMA journal_mode", (), |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

/// Only the database being read is off limits inside a row callback.
#[test]
fn a_row_callback_may_use_another_database() {
    let (first, second) = (GkScratch::new(), GkScratch::new());
    run(&second.db, "CREATE TABLE t(a)");
    let seen = first
        .db
        .query_map("SELECT 1", (), |_| {
            let wrote = second.db.execute("INSERT INTO t VALUES (7)", ()).is_ok();
            Ok((
                wrote,
                second
                    .db
                    .query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0))
                    .ok(),
                second.db.changes(),
                second.db.last_insert_rowid(),
            ))
        })
        .unwrap();
    assert_eq!(seen, [(true, Some(7), 1, 1)]);
}

#[test]
fn a_setting_selected_from_its_pragma_table_is_the_writers() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "PRAGMA cache_size=-1234");
    run(db, "PRAGMA recursive_triggers=ON");
    assert_eq!(int(db, "SELECT * FROM pragma_cache_size"), -1234);
    assert_eq!(
        int(
            db,
            "SELECT recursive_triggers FROM PRAGMA_recursive_triggers()"
        ),
        1
    );
}

#[test]
fn a_schema_made_in_a_transaction_closure_can_be_used() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    db.transaction(|conn| {
        Ok(conn.execute_batch(
            "ATTACH ':memory:' AS aux; CREATE TABLE aux.t(x); CREATE TEMP TABLE tmp(x);",
        )?)
    })
    .unwrap();
    run(db, "INSERT INTO aux.t VALUES (1)");
    run(db, "INSERT INTO tmp VALUES (2)");
    assert_eq!(int(db, "SELECT x FROM aux.t"), 1);
    assert_eq!(int(db, "SELECT x FROM tmp"), 2);
}

#[test]
fn a_setting_select_run_as_a_batch_first_is_still_the_writers() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "PRAGMA cache_size=-1234");
    db.execute_batch("SELECT * FROM pragma_cache_size").unwrap();
    assert_eq!(int(db, "SELECT * FROM pragma_cache_size"), -1234);
}

#[test]
fn a_temporary_schema_named_with_its_database_is_read_where_it_lives() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TEMP TABLE tmp(a)");
    assert_eq!(int(db, "SELECT count(*) FROM temp.sqlite_schema"), 1);
    assert_eq!(int(db, "SELECT count(*) FROM TEMP.sqlite_master"), 1);
}

/// `execute` runs one statement. What follows a `BEGIN` is refused, as rusqlite refuses it, and is not dropped with
/// the transaction left open; so is a word SQLite does not take after `BEGIN`.
#[test]
fn a_begin_is_not_run_with_what_follows_it_dropped() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(id INTEGER PRIMARY KEY)");
    for sql in ["BEGIN; INSERT INTO t VALUES (1)", "BEGIN; COMMIT"] {
        assert!(
            matches!(
                db.execute(sql, ()),
                Err(GkSqliteError {
                    cause: GkErrorCause::Sqlite(rusqlite::Error::MultipleStatement),
                    ..
                })
            ),
            "{sql}"
        );
        assert!(db.is_autocommit(), "{sql}");
    }
    assert!(matches!(
        db.execute("BEGIN WORK", ()),
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::SqlInputError { .. }),
            ..
        })
    ));
    assert!(db.is_autocommit());
    // A `BEGIN` alone, with blanks after it, still begins.
    run(db, "BEGIN; -- the thread's own");
    assert!(!db.is_autocommit());
    run(db, "ROLLBACK");
    assert_eq!(int(db, "SELECT count(*) FROM t"), 0);
}

/// `EXPLAIN` of a write is not read-only to SQLite, so the writer runs it: `execute` refuses its rows, as rusqlite
/// does, and does not count the plan's lines as rows written.
#[test]
fn execute_refuses_the_rows_of_an_explained_write() {
    let db = shared();
    run(db, "CREATE TABLE explained_write(id INTEGER PRIMARY KEY)");
    assert!(matches!(
        db.execute("EXPLAIN INSERT INTO explained_write VALUES (1)", ()),
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::ExecuteReturnedResults),
            ..
        })
    ));
    let plan = db
        .query_records("EXPLAIN INSERT INTO explained_write VALUES (1)", ())
        .unwrap();
    assert!(!plan.is_empty());
    assert_eq!(int(db, "SELECT count(*) FROM explained_write"), 0);
}

/// The table-valued form of a PRAGMA that does something runs on the writer: a reader cannot write.
#[test]
fn selecting_from_a_pragma_that_acts_goes_to_the_writer() {
    let scratch = GkScratch::new();
    let db = &scratch.db;
    run(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v)");
    run(db, "CREATE INDEX t_v ON t(v)");
    run(
        db,
        "INSERT INTO t(v) SELECT value FROM json_each('[1,2,3,4,5,6,7,8,9,10,11,12]')",
    );
    let rows = db
        .query_map("SELECT * FROM pragma_optimize(0x10002)", (), |_| Ok(()))
        .unwrap();
    assert!(rows.is_empty());
    assert!(int(db, "SELECT count(*) FROM sqlite_stat1") > 0);
}
