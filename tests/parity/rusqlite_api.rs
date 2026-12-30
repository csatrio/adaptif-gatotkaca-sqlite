//! The parts of rusqlite's `Connection` API that `GkSqliteDb` mirrors: parameters of any `ToSql` type, the query and
//! pragma helpers, connection state, settings and registrations applied to every connection, hooks, backup, blobs,
//! serialization and transaction guards. Run with `--all-features` (as `just test` does): most of them are behind
//! rusqlite's features.

// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkArc, GkMemoryBudget, GkParam, GkSqliteConfig, GkSqliteDb, GkSqliteError, GkSqliteErrorCode,
    GkSqliteValue, GkToSql, gk_named_params, gk_params, rusqlite,
};
use rusqlite::types::{Assign, Null, ToSql, Value, ValueRef};
use rusqlite::{DropBehavior, TransactionBehavior};
use std::borrow::Cow;
use std::num::{NonZeroI64, NonZeroU32};
#[cfg(any(feature = "trace", feature = "hooks"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

// ============================================================================
// Helpers
// ============================================================================

fn open() -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("api.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, data BLOB)")
        .unwrap();
    (dir, db)
}

fn names(db: &GkSqliteDb) -> Vec<String> {
    db.query_map("SELECT name FROM t ORDER BY id", (), |r| r.get(0))
        .unwrap()
}

// ============================================================================
// Parameters
// ============================================================================

#[test]
fn any_to_sql_value_binds_in_every_parameter_form() {
    let (_dir, db) = open();
    let blob: &[u8] = b"\x01\x02";
    db.execute("INSERT INTO t VALUES (?1, ?2, ?3)", (1_u64, "a", blob))
        .unwrap();
    db.execute(
        "INSERT INTO t VALUES (?1, ?2, ?3)",
        gk_params![2_i32, String::from("b"), None::<Vec<u8>>],
    )
    .unwrap();
    db.execute(
        "INSERT INTO t (id, name) VALUES (:id, :name)",
        gk_named_params! { ":id": 3_u8, ":name": Some("c") },
    )
    .unwrap();
    db.execute(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        [4.to_string(), "d".to_owned()],
    )
    .unwrap();
    db.execute_many(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        [(5, "e"), (6, "f")],
    )
    .unwrap();
    db.execute(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        [7.to_string(), "g".into()].into_gk_params(),
    )
    .unwrap();
    let ids: &[i64] = &[1, 7];
    let found: Vec<String> = db
        .query_map(
            "SELECT name FROM t WHERE id IN (?1, ?2) ORDER BY id",
            ids,
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(found, ["a", "g"]);
    assert_eq!(names(&db), ["a", "b", "c", "d", "e", "f", "g"]);

    // A value that does not fit is the error of the call.
    let too_big = db.execute("INSERT INTO t (id) VALUES (?1)", (u64::MAX,));
    assert!(
        matches!(
            too_big,
            Err(GkSqliteError {
                cause: GkErrorCause::Sqlite(rusqlite::Error::ToSqlConversionFailure(_)),
                ..
            })
        ),
        "{too_big:?}"
    );
}

/// Each value converts to what rusqlite itself binds for it.
macro_rules! same_as_rusqlite {
    ($($value:expr),+ $(,)?) => {$(
        assert_eq!(
            GkParam::into_value($value).unwrap(),
            GkSqliteValue::from_to_sql(&$value).unwrap(),
            "{}",
            stringify!($value),
        );
    )+};
}

#[test]
fn every_direct_parameter_type_converts_as_rusqlite_binds_it() {
    let text = String::from("text");
    let bytes = vec![0_u8, 255];
    same_as_rusqlite!(
        true,
        i8::MIN,
        i16::MIN,
        i32::MIN,
        i64::MIN,
        isize::MIN,
        u8::MAX,
        u16::MAX,
        u32::MAX,
        7_u64,
        8_usize,
        1.5_f32,
        -0.25_f64,
        NonZeroI64::MIN,
        NonZeroU32::MAX,
        "",
        "text",
        &text,
        text.clone(),
        Box::<str>::from("boxed"),
        Cow::Borrowed("cow"),
        [0_u8; 0],
        [1_u8, 2],
        &[1_u8, 2],
        &bytes[..],
        &bytes,
        bytes.clone(),
        Cow::<[u8]>::Borrowed(&bytes),
        None::<i64>,
        Some("some"),
        &Some(3),
        Null,
        Value::Real(2.0),
        ValueRef::Text(b"ref"),
    );
    #[cfg(feature = "i128_blob")]
    same_as_rusqlite!(i128::MIN, -1_i128, i128::MAX, std::num::NonZeroI128::MIN);
    assert!(u64::MAX.into_value().is_err());
}

/// A type of the application's own: only rusqlite knows how to bind it.
struct UserId(i64);

impl ToSql for UserId {
    fn to_sql(&self, to: Assign<'_>) -> rusqlite::Result<()> {
        to.assign_int(self.0)
    }
}

/// Converts another value from inside its own conversion.
struct Nested;

impl ToSql for Nested {
    fn to_sql(&self, to: Assign<'_>) -> rusqlite::Result<()> {
        match GkSqliteValue::from_to_sql(&UserId(5))? {
            GkSqliteValue::Integer(i) => to.assign_int(i),
            _ => to.assign_null(),
        }
    }
}

struct Refused;

impl ToSql for Refused {
    fn to_sql(&self, _: Assign<'_>) -> rusqlite::Result<()> {
        Err(rusqlite::Error::ToSqlConversionFailure("refused".into()))
    }
}

#[test]
fn any_to_sql_type_binds_through_the_wrapper() {
    let (_dir, db) = open();
    db.execute(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        (GkToSql(UserId(9)), "wrapped"),
    )
    .unwrap();
    assert_eq!(names(&db), ["wrapped"]);

    assert_eq!(
        GkToSql(Nested).into_value().unwrap(),
        GkSqliteValue::Integer(5)
    );
    assert_eq!(
        GkToSql(None::<UserId>).into_value().unwrap(),
        GkSqliteValue::Null
    );
    let refused = db.execute("INSERT INTO t (id) VALUES (?1)", (GkToSql(Refused),));
    assert!(
        matches!(
            refused,
            Err(GkSqliteError {
                cause: GkErrorCause::Sqlite(rusqlite::Error::ToSqlConversionFailure(_)),
                ..
            })
        ),
        "{refused:?}"
    );
    // The thread's connection for conversions survives a refusal.
    assert_eq!(
        GkToSql(UserId(1)).into_value().unwrap(),
        GkSqliteValue::Integer(1)
    );
}

#[cfg(feature = "blob")]
#[test]
fn a_zeroed_blob_binds_as_its_bytes() {
    assert_eq!(
        GkToSql(rusqlite::blob::ZeroBlob(3)).into_value().unwrap(),
        GkSqliteValue::from(&[0_u8; 3])
    );
}

/// SQL reads a pointer as `NULL`: storing that instead of failing would lose the value without a word.
#[cfg(feature = "pointer")]
#[test]
fn a_pointer_parameter_is_an_error_not_a_null() {
    // rusqlite binds this one by reference too, so the crate has to tell it from a `NULL`.
    let raw = (std::ptr::null_mut::<std::ffi::c_void>(), c"mine");
    let bound = GkToSql(raw).into_value();
    assert!(
        matches!(bound, Err(rusqlite::Error::ToSqlConversionFailure(_))),
        "{bound:?}"
    );
    // rusqlite refuses the owning ones itself.
    let owned = (std::rc::Rc::new(1_i64), c"mine");
    let bound = GkToSql(owned).into_value();
    assert!(
        matches!(bound, Err(rusqlite::Error::PointerMustBePassedByValue)),
        "{bound:?}"
    );
}

#[cfg(feature = "i128_blob")]
#[test]
fn a_type_of_a_rusqlite_feature_binds_too() {
    let (_dir, db) = open();
    let big = i128::MAX - 5;
    db.execute("INSERT INTO t (id, data) VALUES (1, ?1)", (big,))
        .unwrap();
    let back: i128 = db
        .query_row("SELECT data FROM t WHERE id = 1", (), |r| r.get(0))
        .unwrap();
    assert_eq!(back, big);
}

// ============================================================================
// Queries And Pragmas
// ============================================================================

#[derive(Debug)]
enum MyError {
    Db(GkSqliteError),
    Odd(i64),
}

impl From<GkSqliteError> for MyError {
    fn from(e: GkSqliteError) -> Self {
        Self::Db(e)
    }
}

#[test]
fn query_helpers_behave_as_rusqlites() {
    let (_dir, db) = open();
    db.execute_many(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        [(1, "a"), (2, "b"), (3, "c")],
    )
    .unwrap();
    let one: String = db
        .query_one("SELECT name FROM t WHERE id = ?1", (2,), |r| r.get(0))
        .unwrap();
    assert_eq!(one, "b");
    let none = db.query_one("SELECT name FROM t WHERE id = 9", (), |r| {
        r.get::<_, String>(0)
    });
    assert!(matches!(
        none,
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::QueryReturnedNoRows),
            ..
        })
    ));
    let many = db.query_one("SELECT name FROM t", (), |r| r.get::<_, String>(0));
    assert!(matches!(
        many,
        Err(GkSqliteError {
            cause: GkErrorCause::Sqlite(rusqlite::Error::QueryReturnedMoreThanOneRow),
            ..
        })
    ));

    let checked: Result<i64, MyError> =
        db.query_row_and_then("SELECT id FROM t WHERE id = 3", (), |r| {
            let id: i64 = r.get(0).map_err(GkSqliteError::from)?;
            if id % 2 == 1 {
                Err(MyError::Odd(id))
            } else {
                Ok(id)
            }
        });
    assert!(matches!(checked, Err(MyError::Odd(3))));

    // The rows up to the first error, which is returned; no row after it is looked at.
    let mut seen = 0;
    let all: Result<Vec<i64>, MyError> =
        db.query_and_then("SELECT id FROM t ORDER BY id", (), |r| {
            seen += 1;
            let id: i64 = r.get(0).map_err(GkSqliteError::from)?;
            if id == 2 {
                Err(MyError::Odd(id))
            } else {
                Ok(id)
            }
        });
    assert!(matches!(all, Err(MyError::Odd(2))));
    assert_eq!(seen, 2);
    let evens: Result<Vec<i64>, MyError> =
        db.query_and_then("SELECT id FROM t WHERE id % 2 = 0", (), |r| {
            Ok(r.get(0).map_err(GkSqliteError::from)?)
        });
    assert_eq!(evens.unwrap(), [2]);
    // The database's own errors come through as the caller's type.
    let failed: Result<i64, MyError> = db.query_row_and_then("SELECT nope FROM t", (), |r| {
        Ok(r.get(0).map_err(GkSqliteError::from)?)
    });
    let Err(MyError::Db(inner)) = failed else {
        panic!("{failed:?}");
    };
    assert!(matches!(
        inner,
        GkSqliteError {
            code: GkSqliteErrorCode::SQLITE,
            ..
        }
    ));
}

#[test]
fn pragmas_are_read_and_set_on_the_writer() {
    let (_dir, db) = open();
    db.pragma_update(None, "user_version", 7).unwrap();
    let version: i64 = db
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 7);
    let mode: String = db
        .pragma_update_and_check(Some("main"), "journal_mode", "wal", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    let mut columns = Vec::new();
    db.pragma(None, "table_info", "t", |r| {
        columns.push(r.get::<_, String>(1)?);
        Ok(())
    })
    .unwrap();
    assert_eq!(columns, ["id", "name", "data"]);
    let mut lists = 0;
    db.pragma_query(None, "database_list", |_| {
        lists += 1;
        Ok(())
    })
    .unwrap();
    assert!(lists >= 1);
    assert!(db.pragma_update(None, "user_version", f64::NAN).is_err());
}

// ============================================================================
// Connection State
// ============================================================================

#[test]
fn last_insert_rowid_and_changes_are_the_calling_threads() {
    let (_dir, db) = open();
    assert_eq!((db.last_insert_rowid(), db.changes()), (0, 0));
    db.execute("INSERT INTO t (id, name) VALUES (10, 'a')", ())
        .unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            assert_eq!(
                db.last_insert_rowid(),
                0,
                "another thread's insert is not this one's"
            );
            db.execute("INSERT INTO t (id, name) VALUES (20, 'b')", ())
                .unwrap();
            assert_eq!(db.last_insert_rowid(), 20);
        });
    });
    assert_eq!((db.last_insert_rowid(), db.changes()), (10, 1));
    db.execute("UPDATE t SET name = 'z'", ()).unwrap();
    assert_eq!(db.changes(), 2);
    assert!(db.total_changes().unwrap() >= 4);
    // A write through `query_*` counts as one through `execute`.
    let returned: String = db
        .query_row(
            "INSERT INTO t (id, name) VALUES (30, 'r') RETURNING name",
            (),
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(returned, "r");
    assert_eq!((db.last_insert_rowid(), db.changes()), (30, 1));
    // So does a transaction closure: its last statement's rows, and its last rowid.
    db.transaction(|conn| {
        conn.execute("INSERT INTO t (id, name) VALUES (40, 'x')", [])?;
        conn.execute("UPDATE t SET name = 'y' WHERE id IN (10, 20, 30)", [])?;
        Ok(())
    })
    .unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), (40, 3));
}

#[test]
fn connection_state_is_answered() {
    let (_dir, db) = open();
    assert!(db.is_autocommit());
    db.execute_batch("BEGIN").unwrap();
    assert!(!db.is_autocommit());
    db.execute_batch("COMMIT").unwrap();
    assert!(!db.is_busy().unwrap());
    assert!(!db.is_readonly("main").unwrap());
    assert_eq!(db.db_name(0).unwrap(), "main");
    assert!(db.table_exists(None, "t").unwrap());
    assert!(!db.table_exists(Some("main"), "nope").unwrap());
    assert!(db.column_exists(None, "t", "name").unwrap());
    assert!(!db.column_exists(None, "t", "nope").unwrap());
    // A temporary table lives on the writer.
    db.execute_batch("CREATE TEMP TABLE scratch (x)").unwrap();
    assert!(db.table_exists(Some("temp"), "scratch").unwrap());
    // A table this thread's open transaction created, and a column it added, are seen, as on one connection.
    db.execute_batch("BEGIN; CREATE TABLE fresh (a); ALTER TABLE t ADD COLUMN extra")
        .unwrap();
    assert!(db.table_exists(None, "fresh").unwrap());
    assert!(db.column_exists(None, "t", "extra").unwrap());
    db.execute_batch("ROLLBACK").unwrap();
    assert!(!db.table_exists(None, "fresh").unwrap());
    db.cache_flush().unwrap();
    db.release_memory().unwrap();
    db.busy_timeout(Duration::from_secs(2)).unwrap();
    db.set_prepared_statement_cache_capacity(128).unwrap();
    db.flush_prepared_statement_cache().unwrap();
    let fkeys = rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY;
    assert!(db.set_db_config(fkeys, true).unwrap());
    assert!(db.db_config(fkeys).unwrap());
    // Nothing runs: no effect, and the next statement works.
    db.get_interrupt_handle().interrupt();
    db.execute("INSERT INTO t (id) VALUES (1)", ()).unwrap();
    db.busy_handler(Some(|_tries: i32| false)).unwrap();
    db.busy_handler(None::<fn(i32) -> bool>).unwrap();
}

#[test]
fn the_writer_connection_runs_a_closure_outside_any_transaction() {
    let (_dir, db) = open();
    let autocommit = db
        .writer_connection(|conn| {
            conn.execute("INSERT INTO t (id, name) VALUES (1, 'w')", [])?;
            Ok(conn.is_autocommit())
        })
        .unwrap();
    assert!(autocommit);
    assert_eq!(names(&db), ["w"], "committed when it returned");
    // A transaction left open is the thread's, as one begun with `BEGIN`.
    db.writer_connection(|conn| {
        conn.execute_batch("BEGIN; INSERT INTO t (id, name) VALUES (2, 'x')")?;
        Ok(())
    })
    .unwrap();
    assert!(db.in_transaction());
    db.execute("ROLLBACK", ()).unwrap();
    db.execute("INSERT INTO t (id, name) VALUES (3, 'y')", ())
        .unwrap();
    assert_eq!(names(&db), ["w", "y"]);
}

/// Inside this thread's transaction, a closure that commits it publishes the commit, and ends the transaction.
#[test]
fn a_connection_closure_commits_the_threads_transaction() {
    let (_dir, db) = open();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'w')", ())
        .unwrap();
    db.execute("INSERT INTO t (id, name) VALUES (3, 'y')", ())
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t (id, name) VALUES (4, 'z')")
        .unwrap();
    let before = db.last_committed();
    db.writer_connection(|conn| Ok(conn.execute_batch("COMMIT")?))
        .unwrap();
    assert!(db.last_committed() > before, "the commit is published");
    assert!(!db.in_transaction());
    assert_eq!(names(&db), ["w", "y", "z"]);
}

#[test]
fn a_setting_that_ends_the_open_transaction_is_refused() {
    let (_dir, db) = open();
    db.execute_batch("BEGIN; INSERT INTO t (id, name) VALUES (1, 'a')")
        .unwrap();
    let ended = db.apply_to_connections(|conn, _| conn.execute_batch("ROLLBACK"));
    assert!(matches!(
        ended,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    // The transaction is gone: what follows runs on its own.
    assert!(!db.in_transaction());
    db.execute("INSERT INTO t (id, name) VALUES (3, 'c')", ())
        .unwrap();
    assert_eq!(names(&db), ["c"]);
}

// ============================================================================
// Every Connection
// ============================================================================

#[cfg(feature = "functions")]
#[test]
fn a_registration_reaches_readers_opened_before_and_after_it() {
    let (_dir, db) = open();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'a')", ())
        .unwrap();
    thread::scope(|scope| {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let db = &db;
        let early = scope.spawn(move || {
            // This thread's reader opens before the registration.
            assert_eq!(names(db), ["a"]);
            ready_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            db.query_row("SELECT gk_twice(id) FROM t", (), |r| r.get::<_, i64>(0))
                .unwrap()
        });
        ready_rx.recv().unwrap();
        db.apply_to_connections(|conn, _role: adaptif_gatotkaca_sqlite::GkConnectionRole| {
            conn.create_scalar_function(
                "gk_twice",
                1,
                rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
                |ctx| Ok(ctx.get::<i64>(0)? * 2),
            )
        })
        .unwrap();
        go_tx.send(()).unwrap();
        assert_eq!(early.join().unwrap(), 2);
        let late = scope.spawn(move || {
            db.query_row("SELECT gk_twice(21)", (), |r| r.get::<_, i64>(0))
                .unwrap()
        });
        assert_eq!(late.join().unwrap(), 42);
    });
    // The writer has it too.
    db.execute("UPDATE t SET id = gk_twice(id)", ()).unwrap();
    assert_eq!(
        db.query_row("SELECT id FROM t", (), |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn settings_do_not_wait_for_an_open_transaction() {
    let (_dir, db) = open();
    // A guard held by this very thread: a setting that waited for it would wait for ever.
    let tx = db.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO t (id, name) VALUES (1, 'a')", ())
        .unwrap();
    db.busy_timeout(Duration::from_secs(3)).unwrap();
    assert!(db.total_changes().unwrap() >= 1);
    tx.commit().unwrap();
    // A closure on the writer from a thread inside its own `BEGIN` runs in that transaction.
    db.execute_batch("BEGIN").unwrap();
    db.writer_connection(|conn| {
        conn.execute("INSERT INTO t (id, name) VALUES (2, 'b')", [])?;
        Ok(())
    })
    .unwrap();
    assert!(db.in_transaction());
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(names(&db), ["a"]);
}

#[cfg(feature = "functions")]
#[derive(Clone)]
struct GkSum;

#[cfg(feature = "functions")]
impl rusqlite::functions::Aggregate<i64, i64> for GkSum {
    fn init(&self, _: &mut rusqlite::functions::Context<'_>) -> rusqlite::Result<i64> {
        Ok(0)
    }
    fn step(
        &self,
        ctx: &mut rusqlite::functions::Context<'_>,
        sum: &mut i64,
    ) -> rusqlite::Result<()> {
        *sum += ctx.get::<i64>(0)?;
        Ok(())
    }
    fn finalize(
        &self,
        _: &mut rusqlite::functions::Context<'_>,
        sum: Option<i64>,
    ) -> rusqlite::Result<i64> {
        Ok(sum.unwrap_or(0))
    }
}

#[cfg(feature = "window")]
impl rusqlite::functions::WindowAggregate<i64, i64> for GkSum {
    fn value(&self, sum: Option<&mut i64>) -> rusqlite::Result<i64> {
        Ok(sum.copied().unwrap_or(0))
    }
    fn inverse(
        &self,
        ctx: &mut rusqlite::functions::Context<'_>,
        sum: &mut i64,
    ) -> rusqlite::Result<()> {
        *sum -= ctx.get::<i64>(0)?;
        Ok(())
    }
}

#[cfg(feature = "functions")]
#[test]
fn a_registration_that_uses_a_replaced_one_still_reaches_a_new_reader() {
    use rusqlite::functions::FunctionFlags;
    let (_dir, db) = open();
    let flags = FunctionFlags::SQLITE_UTF8;
    db.create_scalar_function("gk_one", 0, flags, |_| Ok(1i64))
        .unwrap();
    // Needs the function: it must come after it on every connection.
    db.apply_to_connections(|conn, _| conn.query_row("SELECT gk_one()", [], |_| Ok(())))
        .unwrap();
    db.create_scalar_function("GK_ONE", 0, flags, |_| Ok(2i64))
        .unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            let value: i64 = db.query_row("SELECT gk_one()", (), |r| r.get(0)).unwrap();
            assert_eq!(value, 2);
        });
    });
}

#[test]
fn a_keyed_setting_changed_often_is_applied_once_by_a_new_reader() {
    use adaptif_gatotkaca_sqlite::GkConnectionRole;
    use adaptif_gatotkaca_sqlite::contracts::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    static APPLIED: AtomicU32 = AtomicU32::new(0);
    let (_dir, db) = open();
    for _ in 0..100 {
        db.apply_to_connections_keyed("counted", |_, role| {
            if role == GkConnectionRole::Reader {
                APPLIED.fetch_add(1, Ordering::SeqCst);
            }
            Ok(())
        })
        .unwrap();
        db.busy_timeout(Duration::from_secs(1)).unwrap();
    }
    thread::scope(|scope| {
        scope.spawn(|| assert_eq!(names(&db), Vec::<String>::new()));
    });
    assert_eq!(APPLIED.load(Ordering::SeqCst), 1);
}

#[test]
fn a_setting_that_leaves_a_transaction_open_is_refused() {
    let (_dir, db) = open();
    let opened = db.apply_to_connections(|conn, _| conn.execute_batch("BEGIN"));
    assert!(matches!(
        opened,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    // Rolled back: writes commit, and the readers never got it.
    db.execute("INSERT INTO t (id, name) VALUES (1, 'a')", ())
        .unwrap();
    assert_eq!(names(&db), ["a"]);
}

#[test]
fn a_closure_that_changes_nothing_reports_no_changes() {
    let (_dir, db) = open();
    db.execute_many("INSERT INTO t (id) VALUES (?1)", [(1,), (2,), (3,)])
        .unwrap();
    thread::scope(|scope| {
        scope.spawn(|| db.execute("UPDATE t SET name = 'x'", ()).unwrap());
    });
    db.transaction(
        |conn| Ok(conn.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))?),
    )
    .unwrap();
    assert_eq!(
        db.changes(),
        0,
        "another thread's update is not this closure's"
    );
    // Inside a transaction this thread holds, a write through `query_*` counts too.
    db.execute_batch("BEGIN").unwrap();
    let id: i64 = db
        .query_row("INSERT INTO t (id) VALUES (9) RETURNING id", (), |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!((id, db.last_insert_rowid(), db.changes()), (9, 9, 1));
    db.execute_batch("COMMIT").unwrap();
}

#[test]
fn a_crate_only_command_sent_by_hand_is_refused() {
    use adaptif_gatotkaca_sqlite::GkSqliteMsg;
    use adaptif_gatotkaca_sqlite::contracts::*;
    let (_dir, db) = open();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'a')", ())
        .unwrap();
    // From inside a read, which would lose its reader if the writer obeyed. 7 and 8 are the crate's own commands.
    let names: Vec<String> = db
        .query_map("SELECT name FROM t", (), |r| {
            for cmd in [7, 8] {
                db.writer_sender()
                    .send(GkSqliteMsg::Control {
                        cmd,
                        arg: 0,
                        reply: None,
                    })
                    .ok();
            }
            thread::sleep(Duration::from_millis(50));
            r.get(0)
        })
        .unwrap();
    assert_eq!(names, ["a"]);
}

#[cfg(feature = "functions")]
#[test]
fn functions_are_added_and_removed_everywhere() {
    use rusqlite::functions::FunctionFlags;
    let (_dir, db) = open();
    db.execute_many("INSERT INTO t (id) VALUES (?1)", [(1,), (2,), (3,)])
        .unwrap();
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    db.create_scalar_function("gk_neg", 1, flags, |ctx| Ok(-ctx.get::<i64>(0)?))
        .unwrap();
    db.create_aggregate_function("gk_sum", 1, flags, GkSum)
        .unwrap();
    assert_eq!(
        db.query_row("SELECT gk_sum(gk_neg(id)) FROM t", (), |r| r
            .get::<_, i64>(0))
            .unwrap(),
        -6
    );
    #[cfg(feature = "window")]
    {
        db.create_window_function("gk_wsum", 1, flags, GkSum)
            .unwrap();
        let running: Vec<i64> = db
            .query_map(
                "SELECT gk_wsum(id) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
                (),
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(running, [1, 3, 5]);
    }
    db.remove_function("gk_neg", 1).unwrap();
    assert!(
        db.query_row("SELECT gk_neg(1)", (), |r| r.get::<_, i64>(0))
            .is_err()
    );
}

#[cfg(feature = "collation")]
#[test]
fn a_collation_orders_reads_and_writes() {
    let (_dir, db) = open();
    db.create_collation("gk_reverse", |a, b| b.cmp(a)).unwrap();
    db.execute_many(
        "INSERT INTO t (id, name) VALUES (?1, ?2)",
        [(1, "a"), (2, "c"), (3, "b")],
    )
    .unwrap();
    let ordered: Vec<String> = db
        .query_map(
            "SELECT name FROM t ORDER BY name COLLATE gk_reverse",
            (),
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ordered, ["c", "b", "a"]);
    db.execute_batch("CREATE INDEX t_name ON t (name COLLATE gk_reverse)")
        .unwrap();
    db.remove_collation("gk_reverse").unwrap();
}

#[cfg(feature = "limits")]
#[test]
fn a_limit_is_set_everywhere() {
    use rusqlite::limits::Limit;
    let (_dir, db) = open();
    let earlier = db.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 100).unwrap();
    assert!(earlier > 100);
    assert_eq!(db.limit(Limit::SQLITE_LIMIT_SQL_LENGTH).unwrap(), 100);
    let long = format!("SELECT 1 /* {} */", "x".repeat(200));
    assert!(
        db.query_row(&long, (), |r| r.get::<_, i64>(0)).is_err(),
        "readers have it too"
    );
}

#[cfg(feature = "trace")]
#[test]
fn tracing_sees_statements_on_every_connection() {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    static READ: AtomicU64 = AtomicU64::new(0);
    static WRITTEN: AtomicU64 = AtomicU64::new(0);
    let (_dir, db) = open();
    db.trace_v2(
        TraceEventCodes::SQLITE_TRACE_STMT,
        Some(|event: TraceEvent<'_>| {
            if let TraceEvent::Stmt(_, sql) = event {
                if sql.contains("gk_traced_read") {
                    READ.fetch_add(1, Ordering::Relaxed);
                }
                if sql.contains("gk_traced_write") {
                    WRITTEN.fetch_add(1, Ordering::Relaxed);
                }
            }
        }),
    )
    .unwrap();
    db.query_row("SELECT 1 AS gk_traced_read", (), |r| r.get::<_, i64>(0))
        .unwrap();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'gk_traced_write')", ())
        .unwrap();
    // Each statement on its own: two traces of one would not show the other connection traced.
    assert!(READ.load(Ordering::Relaxed) >= 1, "the reader");
    assert!(WRITTEN.load(Ordering::Relaxed) >= 1, "the writer");
}

// ============================================================================
// Hooks
// ============================================================================

#[cfg(feature = "hooks")]
#[test]
fn hooks_see_the_writers_changes() {
    static UPDATES: AtomicU64 = AtomicU64::new(0);
    static COMMITS: AtomicU64 = AtomicU64::new(0);
    let (_dir, db) = open();
    db.update_hook(Some(
        |_: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
            if table == "t" {
                UPDATES.fetch_add(1, Ordering::Relaxed);
            }
        },
    ))
    .unwrap();
    db.commit_hook(Some(|| {
        COMMITS.fetch_add(1, Ordering::Relaxed);
        false
    }))
    .unwrap();
    db.execute_many("INSERT INTO t (id) VALUES (?1)", [(1,), (2,)])
        .unwrap();
    assert_eq!(UPDATES.load(Ordering::Relaxed), 2);
    assert!(COMMITS.load(Ordering::Relaxed) >= 1);
    // A commit hook that says no rolls the commit back.
    db.commit_hook(Some(|| true)).unwrap();
    assert!(db.execute("INSERT INTO t (id) VALUES (3)", ()).is_err());
    db.commit_hook(None::<fn() -> bool>).unwrap();
    db.update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    db.execute("INSERT INTO t (id) VALUES (3)", ()).unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .unwrap(),
        3
    );
}

#[cfg(feature = "hooks")]
#[test]
fn an_authorizer_applies_to_every_connection() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_dir, db) = open();
    db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::DropTable { .. }
        | AuthAction::Read {
            column_name: "data",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    assert!(db.execute_batch("DROP TABLE t").is_err());
    assert!(
        db.query_row("SELECT data FROM t", (), |r| r.get::<_, Option<Vec<u8>>>(0))
            .is_err()
    );
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    db.execute_batch("DROP TABLE t").unwrap();
}

// ============================================================================
// Backup, Blob And Serialize
// ============================================================================

#[cfg(feature = "backup")]
#[test]
fn a_backup_copies_what_is_committed_and_a_restore_brings_it_back() {
    let (dir, db) = open();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'kept')", ())
        .unwrap();
    let copy = dir.path().join("copy.db");
    db.backup("main", &copy, None::<fn(rusqlite::backup::Progress)>)
        .unwrap();
    db.execute("INSERT INTO t (id, name) VALUES (2, 'later')", ())
        .unwrap();
    assert_eq!(names(&db), ["kept", "later"]);
    db.restore("main", &copy, Some(|_: rusqlite::backup::Progress| {}))
        .unwrap();
    assert_eq!(names(&db), ["kept"]);
}

#[cfg(feature = "blob")]
#[test]
fn a_blob_is_written_in_a_transaction_and_read_on_a_reader() {
    use std::io::{Read, Write};
    let (_dir, db) = open();
    db.execute("INSERT INTO t (id, data) VALUES (1, zeroblob(8))", ())
        .unwrap();
    db.blob_write("main", "t", "data", 1, |blob| {
        blob.write_all(b"gatotkac")
            .map_err(|e| GkSqliteError::from(rusqlite::Error::ToSqlConversionFailure(e.into())))
    })
    .unwrap();
    let read = db
        .blob_read("main", "t", "data", 1, |blob| {
            let mut out = Vec::new();
            blob.read_to_end(&mut out).unwrap();
            Ok(out)
        })
        .unwrap();
    assert_eq!(read, b"gatotkac");
}

#[cfg(feature = "serialize")]
#[test]
fn serialize_gives_the_committed_database() {
    let (_dir, db) = open();
    db.execute("INSERT INTO t (id, name) VALUES (1, 'x')", ())
        .unwrap();
    let bytes = db.serialize("main").unwrap();
    assert!(bytes.starts_with(b"SQLite format 3\0"));
    // An in-memory database, with writes going on while it is copied: each copy is a whole database.
    let memory = GkSqliteDb::open_in_memory().unwrap();
    memory.execute("CREATE TABLE big (b BLOB)", ()).unwrap();
    thread::scope(|scope| {
        let writer = &memory;
        scope.spawn(move || {
            for _ in 0..200 {
                writer
                    .execute("INSERT INTO big VALUES (zeroblob(8192))", ())
                    .unwrap();
            }
        });
        for _ in 0..50 {
            let copy = memory.serialize("main").unwrap();
            let mut check = rusqlite::Connection::open_in_memory().unwrap();
            check
                .deserialize_read_exact(rusqlite::MAIN_DB, &copy[..], copy.len(), true)
                .unwrap();
            let ok: String = check
                .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                .unwrap();
            assert_eq!(ok, "ok");
        }
    });
}

// ============================================================================
// Transaction Guards
// ============================================================================

#[test]
fn a_guard_that_panics_on_drop_leaves_its_transaction_open() {
    let (_dir, db) = open();
    // A busy timeout short enough that a session left open fails the write below rather than waiting it out.
    let quick = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let path = db.path().to_owned();
    drop(db);
    let db = GkSqliteDb::open(&path, quick).unwrap();
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut tx = db.unchecked_transaction().unwrap();
        tx.set_drop_behavior(DropBehavior::Panic);
        tx.execute("INSERT INTO t (id, name) VALUES (1, 'kept?')", ())
            .unwrap();
    }));
    assert!(dropped.is_err(), "DropBehavior::Panic panics");
    // As rusqlite: nothing was rolled back, and the transaction is still the thread's.
    assert!(db.in_transaction());
    db.execute("ROLLBACK", ()).unwrap();
    let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut sp = db.savepoint().unwrap();
        sp.set_drop_behavior(DropBehavior::Panic);
        sp.execute("INSERT INTO t (id, name) VALUES (2, 'kept?')", ())
            .unwrap();
        let _ = sp.finish();
    }));
    assert!(finished.is_err(), "finish with DropBehavior::Panic panics");
    // `finish` panicked, so the guard was then dropped while unwinding, which rolls back rather than panic twice.
    assert!(!db.in_transaction());
    // Rolled back by hand, another thread writes at once.
    thread::scope(|scope| {
        scope
            .spawn(|| db.execute("INSERT INTO t (id, name) VALUES (3, 'c')", ()))
            .join()
            .unwrap()
            .unwrap();
    });
    assert_eq!(names(&db), ["c"]);
}

#[test]
fn a_transaction_guard_commits_rolls_back_and_ends_when_dropped() {
    let (_dir, db) = open();
    let tx = db.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO t (id, name) VALUES (1, 'a')", ())
        .unwrap();
    assert_eq!(names(&db), ["a"], "this thread's own, as on a connection");
    thread::scope(|scope| {
        let other = scope.spawn(|| names(&db));
        assert!(other.join().unwrap().is_empty(), "not committed yet");
    });
    assert_eq!(
        tx.query_one("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    tx.commit().unwrap();
    assert_eq!(names(&db), ["a"]);

    {
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("INSERT INTO t (id, name) VALUES (2, 'dropped')", ())
            .unwrap();
    }
    assert_eq!(names(&db), ["a"], "rolled back when dropped");

    {
        let mut tx = db
            .transaction_with_behavior(TransactionBehavior::Exclusive)
            .unwrap();
        tx.set_drop_behavior(DropBehavior::Commit);
        tx.execute("INSERT INTO t (id, name) VALUES (3, 'c')", ())
            .unwrap();
    }
    assert_eq!(names(&db), ["a", "c"], "committed when dropped");

    let tx = db.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO t (id, name) VALUES (4, 'gone')", ())
        .unwrap();
    tx.rollback().unwrap();
    assert_eq!(names(&db), ["a", "c"]);
    // Other threads' writes wait for a guard, then run.
    let tx = db.unchecked_transaction().unwrap();
    thread::scope(|scope| {
        let writer = scope.spawn(|| db.execute("INSERT INTO t (id, name) VALUES (5, 'after')", ()));
        tx.execute("INSERT INTO t (id, name) VALUES (6, 'inside')", ())
            .unwrap();
        tx.commit().unwrap();
        writer.join().unwrap().unwrap();
    });
    assert_eq!(names(&db), ["a", "c", "after", "inside"]);
}

#[test]
fn savepoints_nest_and_roll_back_on_their_own() {
    let (_dir, db) = open();
    let mut tx = db.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO t (id, name) VALUES (1, 'kept')", ())
        .unwrap();
    {
        let mut sp = tx.savepoint().unwrap();
        sp.execute("INSERT INTO t (id, name) VALUES (2, 'undone')", ())
            .unwrap();
        sp.rollback().unwrap();
        sp.execute("INSERT INTO t (id, name) VALUES (3, 'redone')", ())
            .unwrap();
        {
            let inner = sp.savepoint_with_name("inner").unwrap();
            inner
                .execute("INSERT INTO t (id, name) VALUES (4, 'inner')", ())
                .unwrap();
            assert_eq!(inner.name(), "inner");
            // Dropped: rolled back and released.
        }
        sp.commit().unwrap();
    }
    tx.commit().unwrap();
    assert_eq!(names(&db), ["kept", "redone"]);

    // A savepoint of its own is a transaction.
    let sp = db.savepoint().unwrap();
    sp.execute("INSERT INTO t (id, name) VALUES (5, 'own')", ())
        .unwrap();
    sp.commit().unwrap();
    {
        let sp = db.savepoint_with_name("mine").unwrap();
        sp.execute("INSERT INTO t (id, name) VALUES (6, 'gone')", ())
            .unwrap();
    }
    assert_eq!(names(&db), ["kept", "redone", "own"]);
}

// ============================================================================
// Memory Budgets
// ============================================================================

/// `(mmap_size, cache_size)` of a connection.
fn memory_of(conn: &rusqlite::Connection) -> Result<(i64, i64), GkSqliteError> {
    let mmap = conn.query_row("PRAGMA mmap_size", [], |r| r.get(0))?;
    let cache = conn.query_row("PRAGMA cache_size", [], |r| r.get(0))?;
    Ok((mmap, cache))
}

/// `(mmap_size, cache_size)` of this thread's reader. `read` is ready at once: one poll answers it.
fn reader_memory(db: &GkSqliteDb) -> (i64, i64) {
    let mut future = std::pin::pin!(db.read(memory_of));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) else {
        panic!("a read was not ready at once");
    };
    value.unwrap()
}

/// `(mmap_size, cache_size)` of the writer.
fn writer_memory(db: &GkSqliteDb) -> (i64, i64) {
    db.writer_connection(|conn| memory_of(conn)).unwrap()
}

#[test]
fn a_small_system_sets_every_connections_memory_when_opening() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("small.db");
    let config = GkSqliteConfig::builder()
        .memory(GkMemoryBudget::SMALL)
        .reader_memory(GkMemoryBudget::new(1 << 20, 512))
        .build()
        .unwrap();
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    assert_eq!(writer_memory(&db), (0, -2048));
    assert_eq!(reader_memory(&db), (1 << 20, -512));
    // The preset shrinks the writer too.
    let preset = GkSqliteConfig::low_memory();
    assert_eq!(
        preset.writer_memory,
        adaptif_gatotkaca_sqlite::GkMemorySizing::Fixed(GkMemoryBudget::SMALL)
    );
    // Values SQLite cannot take are refused before anything opens.
    let bad = GkSqliteConfig::builder()
        .reader_memory(GkMemoryBudget::new(-1, 512))
        .build();
    assert!(matches!(
        bad,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
}

#[test]
fn memory_is_changed_at_run_time_for_every_connection_and_for_one_thread() {
    let (_dir, db) = open();
    // Sized when it opened, from a new, empty file: as a database with no file, 8 MB of mmap and 2 MB of cache.
    assert_eq!(reader_memory(&db), (8 << 20, -2048), "the default");
    assert_eq!(writer_memory(&db), (8 << 20, -2048));
    // Every connection: this thread's reader, open already, and a new thread's.
    db.set_memory(GkMemoryBudget::new(4 << 20, 1024)).unwrap();
    assert_eq!(writer_memory(&db), (4 << 20, -1024));
    assert_eq!(reader_memory(&db), (4 << 20, -1024));
    thread::scope(|scope| {
        scope.spawn(|| assert_eq!(reader_memory(&db), (4 << 20, -1024)));
    });
    // One thread's own, over the database's, kept when its reader is opened again and after later changes.
    db.set_thread_reader_memory(Some(GkMemoryBudget::SMALL))
        .unwrap();
    assert_eq!(reader_memory(&db), (0, -2048));
    adaptif_gatotkaca_sqlite::GkSqliteReader::close_thread_reader(db.id());
    assert_eq!(reader_memory(&db), (0, -2048));
    db.set_reader_memory(GkMemoryBudget::new(8 << 20, 4096))
        .unwrap();
    assert_eq!(reader_memory(&db), (0, -2048));
    thread::scope(|scope| {
        scope.spawn(|| {
            assert_eq!(
                reader_memory(&db),
                (8 << 20, -4096),
                "others keep the database's"
            )
        });
    });
    // Back to the database's.
    db.set_thread_reader_memory(None).unwrap();
    assert_eq!(reader_memory(&db), (8 << 20, -4096));
    assert!(matches!(
        db.set_memory(GkMemoryBudget::new(0, 0)),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    assert!(matches!(
        db.set_thread_reader_memory(Some(GkMemoryBudget::new(-5, 10))),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
}

/// Writes about 3 MB into the database at `path`, then closes it.
fn seed_three_megabytes(path: &str) {
    let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
    db.execute_batch("CREATE TABLE b (x BLOB)").unwrap();
    db.execute_many(
        "INSERT INTO b VALUES (zeroblob(?1))",
        (0..3).map(|_| (1_000_000,)),
    )
    .unwrap();
    db.checkpoint().unwrap();
}

#[test]
fn memory_is_sized_from_the_database_by_default() {
    use adaptif_gatotkaca_sqlite::contracts::*;
    use adaptif_gatotkaca_sqlite::{GkJournalMode, GkMemorySizing, GkSqlitePragmas};
    // The rule: the file rounded up to a power of two of MB, a quarter of it of cache, at most 64 MB of cache.
    let mb = 1i64 << 20;
    for (len, mmap_mb, cache_kib) in [
        (1, 1, 256),
        (4 << 20, 4, 1024),
        ((4 << 20) + 1, 8, 2048),
        (300 << 20, 512, 65_536),
    ] {
        assert_eq!(
            GkMemoryBudget::sized_for(Some(len), GkMemoryBudget::MAX_SIZED_CACHE_KIB),
            GkMemoryBudget::new(mmap_mb * mb, cache_kib),
            "{len} bytes"
        );
    }
    assert_eq!(
        GkMemoryBudget::sized_for(None, GkMemoryBudget::MAX_SIZED_CACHE_KIB),
        GkMemoryBudget::new(8 * mb, 2048)
    );
    assert_eq!(
        GkMemoryBudget::sized_for(None, GkMemoryBudget::MAX_SIZED_CACHE_KIB),
        GkMemoryBudget::IN_MEMORY
    );
    // An empty file, which a new database is, has nothing to size from: it is sized as having none.
    assert_eq!(
        GkMemoryBudget::sized_for(Some(0), GkMemoryBudget::MAX_SIZED_CACHE_KIB),
        GkMemoryBudget::IN_MEMORY
    );

    // A file of about 3 MB, opened again: 4 MB of mmap and 1 MB of cache, on the writer and every reader.
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("sized.db");
    let path = path.to_str().unwrap();
    seed_three_megabytes(path);
    let len = std::fs::metadata(path).unwrap().len();
    assert!((2 << 20..4 << 20).contains(&len), "{len}");
    let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
    assert_eq!(reader_memory(&db), (4 * mb, -1024));
    assert_eq!(writer_memory(&db), (4 * mb, -1024));
    thread::scope(|scope| {
        scope.spawn(|| assert_eq!(reader_memory(&db), (4 * mb, -1024)));
    });
    drop(db);

    // A value set in the pragmas stays; the other is sized.
    let config = GkSqliteConfig {
        reader_pragmas: GkSqlitePragmas::reader_default().with_cache_size_kib(300),
        ..GkSqliteConfig::default()
    };
    let db = GkSqliteDb::open(path, config).unwrap();
    assert_eq!(reader_memory(&db), (4 * mb, -300));
    drop(db);
    // A fixed budget goes over the pragmas.
    let config = GkSqliteConfig::builder()
        .reader_pragmas(GkSqlitePragmas::reader_default().with_cache_size_kib(300))
        .reader_memory(GkMemoryBudget::new(2 * mb, 128))
        .writer_memory(GkMemorySizing::Auto)
        .build()
        .unwrap();
    let db = GkSqliteDb::open(path, config).unwrap();
    assert_eq!(reader_memory(&db), (2 * mb, -128));
    assert_eq!(writer_memory(&db), (4 * mb, -1024));
    drop(db);

    // The cap is the builder's: lower, or taken away.
    assert_eq!(
        GkMemoryBudget::sized_for(Some(300 << 20), 1024),
        GkMemoryBudget::new(512 * mb, 1024)
    );
    assert_eq!(
        GkMemoryBudget::sized_for(Some(300 << 20), i64::from(i32::MAX)),
        GkMemoryBudget::new(512 * mb, 131_072)
    );
    assert_eq!(
        GkMemoryBudget::sized_for(None, 512),
        GkMemoryBudget::new(8 * mb, 512)
    );
    let capped = GkSqliteConfig::builder()
        .max_auto_cache_kib(512)
        .build()
        .unwrap();
    let db = GkSqliteDb::open(path, capped).unwrap();
    assert_eq!(reader_memory(&db), (4 * mb, -512));
    assert_eq!(writer_memory(&db), (4 * mb, -512));
    drop(db);
    for bad in [0, -1, i64::from(i32::MAX) + 1] {
        assert!(matches!(
            GkSqliteConfig::builder().max_auto_cache_kib(bad).build(),
            Err(GkSqliteError {
                code: GkSqliteErrorCode::INVALID_INPUT,
                ..
            })
        ));
    }

    // No file: 8 MB of mmap and 2 MB of cache. (An in-memory database has no file to map: SQLite reports no mmap
    // size for it, so the cache is what shows.)
    let cache = |db: &GkSqliteDb| -> i64 {
        db.writer_connection(|conn| Ok(conn.query_row("PRAGMA cache_size", [], |r| r.get(0))?))
            .unwrap()
    };
    let memory = GkSqliteDb::open_in_memory().unwrap();
    assert_eq!(cache(&memory), -2048);
    let mut shared = GkSqliteConfig::default();
    shared.writer_pragmas.journal_mode = Some(GkJournalMode::Memory);
    let shared = GkSqliteDb::open("file:/gk_sized?vfs=memdb", shared).unwrap();
    assert_eq!(cache(&shared), -2048);
}

#[test]
fn a_new_database_file_gets_the_budget_of_a_database_with_no_file() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("new.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    assert_eq!(writer_memory(&db), (8 << 20, -2048));
    assert_eq!(reader_memory(&db), (8 << 20, -2048));
}

#[test]
fn a_config_handed_back_is_sized_again_for_the_next_database() {
    let dir = crate::fixtures::tempdir();
    let big = dir.path().join("big.db");
    seed_three_megabytes(big.to_str().unwrap());
    let new = dir.path().join("new.db");
    let first = GkSqliteDb::open(new.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    // What was asked for, not what the new file was sized to.
    assert_eq!(first.config().reader_pragmas.cache_size_kib, None);
    assert_eq!(first.config().writer_pragmas.mmap_size, None);
    let second = GkSqliteDb::open(big.to_str().unwrap(), first.config().clone()).unwrap();
    assert_eq!(writer_memory(&second), (4 << 20, -1024));
    assert_eq!(reader_memory(&second), (4 << 20, -1024));
}

#[test]
fn a_uri_is_sized_from_the_file_it_names() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("my db.db");
    seed_three_megabytes(path.to_str().unwrap());
    let escaped = path.to_str().unwrap().replace(' ', "%20");
    for uri in [
        format!("file:{escaped}"),
        format!("file://localhost{escaped}?mode=rwc#part"),
    ] {
        let db = GkSqliteDb::open(&uri, GkSqliteConfig::default()).unwrap();
        assert_eq!(writer_memory(&db), (4 << 20, -1024), "{uri}");
    }
}

#[test]
fn the_low_memory_preset_can_hand_one_side_back_to_auto_sizing() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("low.db");
    let config =
        adaptif_gatotkaca_sqlite::GkSqliteConfigBuilder::from_config(GkSqliteConfig::low_memory())
            .reader_memory(adaptif_gatotkaca_sqlite::GkMemorySizing::Auto)
            .build()
            .unwrap();
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    assert_eq!(writer_memory(&db), (0, -2048));
    assert_eq!(reader_memory(&db), (8 << 20, -2048));
}

#[test]
fn a_journal_mode_sqlite_refuses_at_run_time_is_an_error() {
    let db = GkSqliteDb::open(":memory:", GkSqliteConfig::default()).unwrap();
    let refused = db.pragma_update(None, "journal_mode", "wal");
    assert!(
        matches!(
            &refused,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::JOURNAL_MODE_REFUSED,
                ..
            })
        ),
        "{refused:?}"
    );
    // One it can take is set, as before.
    let (_dir, db) = open();
    db.pragma_update(None, "JOURNAL_MODE", "delete").unwrap();
    let mode: String = db
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[test]
fn a_session_query_that_writes_counts_for_last_insert_rowid() {
    let (_dir, db) = open();
    db.execute_batch("CREATE TABLE r (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    let txn = db.unchecked_transaction().unwrap();
    let id: i64 = txn
        .query_row(
            "INSERT INTO r (id, v) VALUES (41, 'a') RETURNING id",
            (),
            |r| r.get(0),
        )
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(id, 41);
    assert_eq!((db.last_insert_rowid(), db.changes()), (41, 1));
}

/// The journal mode an in-memory database asks for is its own: its `config` still says what the caller did, and a
/// file opened with it has WAL.
#[test]
fn the_config_of_an_in_memory_database_opens_a_file_database_in_wal() {
    let memory = GkSqliteDb::open_in_memory().unwrap();
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("again.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), memory.config().clone()).unwrap();
    let mode: String = db
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
}

#[test]
fn a_statement_reports_what_it_changed_and_nothing_older() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("rows.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    db.execute("INSERT INTO t VALUES (1), (2), (3)", ())
        .unwrap();
    // DDL changes no row, whatever the writer's connection last changed.
    let ddl = db.execute("CREATE INDEX i ON t(a)", ()).unwrap();
    assert_eq!((ddl.rows, db.changes()), (0, 0));
    let batch = db.execute_batch("DELETE FROM t").unwrap();
    assert_eq!((batch.rows, db.changes()), (3, 3));
    db.execute_batch("BEGIN; INSERT INTO t VALUES (4), (5); COMMIT")
        .unwrap();
    assert_eq!(db.changes(), 2);
}

#[test]
fn a_temporary_table_hides_the_columns_of_the_table_it_is_named_after() {
    let (_dir, db) = open();
    db.execute_batch("CREATE TABLE shadowed(a)").unwrap();
    db.execute_batch("CREATE TEMP TABLE shadowed(b)").unwrap();
    assert!(!db.column_exists(None, "shadowed", "a").unwrap());
    assert!(db.column_exists(None, "shadowed", "b").unwrap());
    assert!(db.column_exists(Some("main"), "shadowed", "a").unwrap());
}

#[test]
fn a_table_of_an_attached_database_is_found_without_naming_the_schema() {
    let (dir, db) = open();
    let aux = dir
        .path()
        .join("aux.db")
        .to_str()
        .unwrap()
        .replace('\'', "''");
    db.apply_to_connections(move |conn, _| conn.execute_batch(&format!("ATTACH '{aux}' AS aux")))
        .unwrap();
    // The reader attaches it, and keeps its copy of the schema.
    assert!(!db.table_exists(None, "later").unwrap());
    db.execute_batch("CREATE TABLE aux.later(a)").unwrap();
    assert!(db.table_exists(None, "later").unwrap());
    db.execute_batch("DROP TABLE aux.later").unwrap();
    assert!(!db.table_exists(None, "later").unwrap());
}

/// Each connection has a `temp` of its own: the writer's is the one that is written.
#[test]
fn a_pragma_of_the_temp_schema_is_read_where_it_was_set() {
    let (_dir, db) = open();
    db.pragma_update(Some("temp"), "user_version", 7).unwrap();
    let version: i64 = db
        .pragma_query_value(Some("temp"), "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 7);
}

#[test]
fn a_panic_on_a_connection_does_not_claim_a_rollback() {
    let (_dir, db) = open();
    db.execute_batch("CREATE TABLE kept(a)").unwrap();
    let outcome: Result<(), _> = db.writer_connection(|conn| {
        conn.execute("INSERT INTO kept VALUES (1)", [])?;
        panic!("expected by the test")
    });
    assert!(matches!(
        outcome,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::PANIC_CONNECTION_CLOSURE,
            ..
        })
    ));
}

#[cfg(all(feature = "serialize", feature = "backup"))]
#[test]
fn the_temp_schema_is_not_copied_and_an_empty_database_serializes() {
    let (dir, db) = open();
    let nothing = None::<fn(rusqlite::backup::Progress)>;
    assert!(matches!(
        db.backup("TEMP", dir.path().join("copy.db"), nothing),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    assert!(matches!(
        db.serialize("temp"),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            ..
        })
    ));
    let memory = GkSqliteDb::open_in_memory().unwrap();
    assert!(memory.serialize("main").unwrap().is_empty());
}
