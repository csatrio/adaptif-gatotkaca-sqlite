// ============================================================================
// Import Definition
// ============================================================================

use crate::fixtures::block_on;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteDb, GkSqliteError, GkSqliteValue};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

/// A path in a directory of its own, which is removed with everything in it when the `TempDir` drops, whether the test
/// passed or not. Bind it before the database, so that the database closes first.
fn temp_db_path() -> (TempDir, String) {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("routing.db").to_str().unwrap().to_owned();
    (dir, path)
}

// ============================================================================
// Test Suite: Concurrency & Correctness Invariants
// ============================================================================

/// Test 1: Write then read on same thread sees write (token path).
#[test]
fn test_01_read_your_own_writes_same_thread() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);",
        (),
    )
    .expect("create table");

    let outcome = db
        .execute("INSERT INTO items (name) VALUES (?1);", ("apple",))
        .expect("insert");
    assert!(outcome.seq > 0);

    let name: String = db
        .query_row("SELECT name FROM items WHERE id = 1;", (), |row| row.get(0))
        .expect("query row");

    assert_eq!(name, "apple");
}

/// Test 2: Write on thread A, pass token to thread B, B's read sees it.
#[test]
fn test_02_cross_thread_token_passing() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute("CREATE TABLE logs (id INTEGER PRIMARY KEY, msg TEXT);", ())
        .expect("create table");

    let db_clone = db.clone();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);

    let handle = thread::spawn(move || {
        let outcome = db_clone
            .execute("INSERT INTO logs (msg) VALUES (?1);", ("committed_event",))
            .expect("insert on thread A");
        tx.send(outcome.seq).expect("send token");
    });

    handle.join().unwrap();
    let token = rx.recv().expect("recv token");

    // Thread B sets min_seq expectation via token check
    assert!(db.last_committed() >= token);
    let msg: String = db
        .query_row("SELECT msg FROM logs WHERE id = 1;", (), |row| row.get(0))
        .expect("read on thread B");

    assert_eq!(msg, "committed_event");
}

/// Test 3: 8 writer threads x 1000 inserts, count == 8000, last_committed() == 8000.
#[test]
fn test_03_concurrent_multithreaded_writers() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE counter (id INTEGER PRIMARY KEY, worker INTEGER, val INTEGER);",
        (),
    )
    .expect("create table");

    let num_threads = 8;
    let inserts_per_thread = 1000;
    let mut handles = Vec::new();

    for t_id in 0..num_threads {
        let db_clone = db.clone();
        handles.push(thread::spawn(move || {
            for i in 0..inserts_per_thread {
                let outcome = db_clone
                    .execute(
                        "INSERT INTO counter (worker, val) VALUES (?1, ?2);",
                        (t_id as i64, i as i64),
                    )
                    .expect("concurrent insert");
                assert!(outcome.seq > 0);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let total_rows: i64 = db
        .query_row("SELECT COUNT(*) FROM counter;", (), |row| row.get(0))
        .expect("count rows");

    assert_eq!(total_rows, (num_threads * inserts_per_thread) as i64);
    // 1 for create table + 8000 inserts = 8001
    assert_eq!(db.last_committed(), 8001);
}

/// Test 4: A constraint violation returns Err to its caller only; the next write commits. (Writes that share a commit
/// with a failing one: `a_write_batched_with_a_failing_one_is_not_failed_with_it` in `tests/parity/transactions.rs`.)
#[test]
fn test_04_savepoint_isolation_on_constraint_violation() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE unique_items (id INTEGER PRIMARY KEY, sku TEXT UNIQUE);",
        (),
    )
    .expect("create table");

    // Insert first item
    db.execute("INSERT INTO unique_items (sku) VALUES (?1);", ("SKU-100",))
        .expect("first insert");

    // A duplicate item, then a valid one
    let duplicate_res = db.execute("INSERT INTO unique_items (sku) VALUES (?1);", ("SKU-100",));
    assert!(duplicate_res.is_err(), "Duplicate SKU must return Err");

    // Valid subsequent item must succeed and commit cleanly
    let valid_res = db.execute("INSERT INTO unique_items (sku) VALUES (?1);", ("SKU-200",));
    assert!(valid_res.is_ok(), "Valid SKU must succeed");

    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM unique_items;", (), |row| row.get(0))
        .expect("count");
    assert_eq!(count, 2);
}

/// Test 5: A statement that fails inside a transaction closure fails it whole: nothing committed, the counter unchanged.
#[test]
fn test_05_commit_failure_sequence_rollback() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER CHECK(balance >= 0));",
        (),
    )
    .expect("create table");

    let seq_before = db.last_committed();

    // Trigger a failure inside a transaction closure
    let tx_res = db.transaction(|conn| {
        conn.execute("INSERT INTO accounts (balance) VALUES (100);", [])?;
        // Violate CHECK constraint
        conn.execute("INSERT INTO accounts (balance) VALUES (-50);", [])?;
        Ok(())
    });

    assert!(tx_res.is_err(), "Transaction must fail");
    assert_eq!(
        db.last_committed(),
        seq_before,
        "Committed counter must not increment on aborted transaction"
    );

    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM accounts;", (), |row| row.get(0))
        .expect("count");
    assert_eq!(count, 0, "No rows committed");
}

/// Test 6: Non-autocommit mode: reader does not observe uncommitted writer data.
#[test]
fn test_06_non_autocommit_reader_isolation() {
    let (_dir, path) = temp_db_path();

    let config = GkSqliteConfig {
        autocommit_mode: false,
        ..GkSqliteConfig::default()
    };
    let db = GkSqliteDb::open(&path, config).expect("open db in non-autocommit mode");

    db.execute(
        "CREATE TABLE secret (id INTEGER PRIMARY KEY, val TEXT);",
        (),
    )
    .expect("create table");

    // A transaction held open, after its insert, until the read below is done
    let db_clone = db.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();

    let handle = thread::spawn(move || {
        db_clone.transaction(move |conn| {
            conn.execute(
                "INSERT INTO secret (val) VALUES ('uncommitted_secret');",
                [],
            )?;
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });

    started_rx.recv().expect("the transaction has inserted");

    // Reader thread reads without waiting for writer transaction
    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM secret;", (), |row| row.get(0))
        .expect("reader count");

    // Reader must NOT see uncommitted secret data
    assert_eq!(count, 0, "Reader must not observe uncommitted data");

    release_tx.send(()).unwrap();
    handle.join().unwrap().expect("the transaction commits");

    // After commit, reader sees the committed secret
    let post_count: i64 = db
        .query_row("SELECT COUNT(*) FROM secret;", (), |row| row.get(0))
        .expect("reader count after commit");
    assert_eq!(post_count, 1);
}

/// Test 7: A read that fails leaves the thread's reader usable for the next one.
#[test]
fn test_07_reader_autocommit_invariant_after_error() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute("CREATE TABLE status (id INTEGER);", ())
        .expect("create table");

    // Intentionally execute a read of a column that does not exist
    let err_res: std::io::Result<i64> =
        db.query_row("SELECT non_existent_col FROM status;", (), |r| r.get(0));
    assert!(err_res.is_err(), "Query must fail");

    // Reader must still maintain valid state and execute subsequent valid queries
    let valid: i64 = db
        .query_row("SELECT 42;", (), |r| r.get(0))
        .expect("reader must remain in autocommit mode");
    assert_eq!(valid, 42);
}

/// Test 8: WAL size bounded under a sustained write loop with checkpoints.
#[test]
fn test_08_wal_bounded_checkpoint_loop() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE wal_stress (id INTEGER PRIMARY KEY, payload BLOB);",
        (),
    )
    .expect("create table");

    // About 8 MB written, four times the bound: without the checkpoints the WAL would hold all of it.
    let payload = vec![0u8; 1024]; // 1KB per row
    for i in 0..8000 {
        db.execute(
            "INSERT INTO wal_stress (payload) VALUES (?1);",
            (GkSqliteValue::Blob(payload.clone()),),
        )
        .expect("insert");

        if i % 100 == 0 {
            db.checkpoint().expect("checkpoint");
        }
    }

    db.checkpoint().expect("final checkpoint");

    let wal_file = format!("{path}-wal");
    let meta = std::fs::metadata(wal_file).expect("the WAL file exists while the database is open");
    // WAL file should be small (bounded) after checkpointing
    assert!(
        meta.len() < 2 * 1024 * 1024,
        "WAL file must be bounded, found {} bytes",
        meta.len()
    );
}

/// Test 9: transaction() rolls back entirely on Err.
#[test]
fn test_09_transaction_full_rollback_on_err() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE ledger (id INTEGER PRIMARY KEY, entry TEXT);",
        (),
    )
    .expect("create table");

    let initial_committed = db.last_committed();

    let res: std::io::Result<()> = db.transaction(|conn| {
        conn.execute("INSERT INTO ledger (entry) VALUES ('first');", [])?;
        conn.execute("INSERT INTO ledger (entry) VALUES ('second');", [])?;
        Err(GkSqliteError::from(std::io::Error::other(
            "forced business logic abort",
        )))
    });

    assert!(res.is_err());
    assert_eq!(db.last_committed(), initial_committed);

    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM ledger;", (), |r| r.get(0))
        .expect("count");
    assert_eq!(
        count, 0,
        "All statements in aborted transaction must be rolled back"
    );
}

/// Test 10: Mode switch at runtime under load loses no writes.
#[test]
fn test_10_mode_switch_under_load_no_writes_lost() {
    let (_dir, path) = temp_db_path();

    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE toggle (id INTEGER PRIMARY KEY, n INTEGER);",
        (),
    )
    .expect("create table");

    let running = AtomicBool::new(true);
    let written = AtomicU64::new(0);
    // Waits until the writer has written past `seen`, so that every switch happens with writes in flight.
    let writes_after = |seen: u64| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while written.load(Ordering::Acquire) <= seen {
            assert!(Instant::now() < deadline, "the writer stalled");
            thread::yield_now();
        }
    };

    thread::scope(|scope| {
        scope.spawn(|| {
            let mut i: i64 = 0;
            while running.load(Ordering::Acquire) {
                db.execute("INSERT INTO toggle (n) VALUES (?1);", (i,))
                    .expect("insert during mode switch");
                i += 1;
                written.store(i as u64, Ordering::Release);
            }
        });

        // Toggle autocommit mode back and forth while the writer writes.
        for _ in 0..10 {
            writes_after(written.load(Ordering::Acquire));
            db.set_autocommit_mode(false).expect("set non-autocommit");
            writes_after(written.load(Ordering::Acquire));
            db.set_autocommit_mode(true).expect("set autocommit");
        }
        running.store(false, Ordering::Release);
    });

    let expected = written.load(Ordering::Acquire) as i64;
    let rows: Vec<i64> = db
        .query_map("SELECT n FROM toggle ORDER BY id;", (), |r| r.get(0))
        .expect("rows");
    // None lost, and the one thread's writes in the order it made them.
    assert_eq!(
        rows,
        (0..expected).collect::<Vec<_>>(),
        "No writes should be lost during mode switch"
    );
}

/// Test 11: Shutdown with queued writes: all acked or errored, none lost.
#[test]
fn test_11_shutdown_flushes_all_queued_writes() {
    let (_dir, path) = temp_db_path();

    let mut db = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("open db");
    db.execute(
        "CREATE TABLE queue_test (id INTEGER PRIMARY KEY, v INTEGER);",
        (),
    )
    .expect("create table");

    let count = 100;
    for i in 0..count {
        db.execute("INSERT INTO queue_test (v) VALUES (?1);", (i as i64,))
            .expect("insert before close");
    }
    // Sent to the writer, not yet answered, when the database closes
    let queued: Vec<_> = (count..2 * count)
        .map(|i| db.execute_async("INSERT INTO queue_test (v) VALUES (?1);", (i as i64,)))
        .collect();

    // Close db handle gracefully
    GkSqliteDb::close(&mut db).expect("close db");
    let acked = queued
        .into_iter()
        .map(block_on)
        .filter(Result::is_ok)
        .count();

    // Reopen and verify every acknowledged row was persisted
    let reopened = GkSqliteDb::open(&path, GkSqliteConfig::default()).expect("reopen db");
    let actual: i64 = reopened
        .query_row("SELECT COUNT(*) FROM queue_test;", (), |r| r.get(0))
        .expect("count");

    assert_eq!(actual, (count + acked) as i64);
    assert_eq!(acked, count, "the queued writes are flushed, not dropped");
}

/// Test 13: Full pipeline verification under explicit non-autocommit mode
#[test]
fn test_13_non_autocommit_full_pipeline_verification() {
    let (_dir, path) = temp_db_path();

    let config = GkSqliteConfig {
        autocommit_mode: false,
        ..GkSqliteConfig::default()
    };
    let db = GkSqliteDb::open(&path, config).expect("open db in non-autocommit mode");

    db.execute(
        "CREATE TABLE pipeline (id INTEGER PRIMARY KEY, k TEXT, v INTEGER);",
        (),
    )
    .expect("create table");

    // Perform multiple rapid writes which get batched in non-autocommit mode
    for i in 0..50 {
        let outcome = db
            .execute(
                "INSERT INTO pipeline (k, v) VALUES (?1, ?2);",
                (format!("key_{}", i), i as i64),
            )
            .expect("insert in non-autocommit mode");
        assert!(outcome.seq > 0);
    }

    // Read back in mapping query
    let rows: Vec<(String, i64)> = db
        .query_map("SELECT k, v FROM pipeline ORDER BY v ASC;", (), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .expect("query map in non-autocommit mode");

    assert_eq!(rows.len(), 50);
    assert_eq!(rows[0].0, "key_0");
    assert_eq!(rows[49].1, 49);
}

/// SQLite takes a vertical tab for a blank after another one: the `BEGIN` behind it was not seen for one, and refused.
#[test]
fn a_transaction_begins_after_any_blank() {
    let (_dir, path) = temp_db_path();
    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).unwrap();
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    db.execute(" \x0bBEGIN", ()).unwrap();
    assert!(db.in_transaction());
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    db.execute(" \x0bROLLBACK", ()).unwrap();
    assert_eq!(crate::fixtures::int(&db, "SELECT count(*) FROM t"), 0);
}

/// A setting that SQLite refuses inside a transaction is run outside one, however the database it is for is named.
#[test]
fn a_setting_of_an_attached_database_is_made_whatever_its_name() {
    let (dir, path) = temp_db_path();
    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).unwrap();
    for (i, name) in ["b", "é", "a$b", "\"x\"\"y\""].iter().enumerate() {
        let file = dir.path().join(format!("{i}.db"));
        db.execute(&format!("ATTACH '{}' AS {name}", file.display()), ())
            .unwrap();
        db.execute_batch(&format!("PRAGMA {name}.synchronous = OFF"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(
            crate::fixtures::int(&db, &format!("PRAGMA {name}.synchronous")),
            0
        );
    }
}

/// A read-only connection cannot prepare a write to a view with an `INSTEAD OF` trigger, so the reader's refusal is not the
/// statement's: rusqlite's one connection runs it.
#[test]
fn a_view_is_written_through_its_triggers() {
    let (_dir, path) = temp_db_path();
    let db = GkSqliteDb::open(&path, GkSqliteConfig::default()).unwrap();
    db.execute_batch(
        "CREATE TABLE t(a); CREATE VIEW v AS SELECT a FROM t;
         CREATE TRIGGER i INSTEAD OF INSERT ON v BEGIN INSERT INTO t VALUES (new.a); END;
         CREATE TRIGGER u INSTEAD OF UPDATE ON v BEGIN UPDATE t SET a = new.a WHERE a = old.a; END;
         CREATE TRIGGER d INSTEAD OF DELETE ON v BEGIN DELETE FROM t WHERE a = old.a; END;",
    )
    .unwrap();
    db.execute("INSERT INTO v VALUES (?1)", (1,)).unwrap();
    db.execute_batch("INSERT INTO v VALUES (2); INSERT INTO v VALUES (3)")
        .unwrap();
    block_on(db.execute_async("INSERT INTO v VALUES (?1)", (4,))).unwrap();
    let returned: i64 = db
        .query_row("INSERT INTO v VALUES (5) RETURNING a", (), |r| r.get(0))
        .unwrap();
    assert_eq!(returned, 5);
    db.execute("UPDATE v SET a = 10 WHERE a = 1", ()).unwrap();
    db.execute("WITH w(x) AS (SELECT 2) DELETE FROM v WHERE a IN w", ())
        .unwrap();
    let left = crate::fixtures::ints(&db, "SELECT a FROM t ORDER BY a");
    assert_eq!(left, [3, 4, 5, 10]);
    // What the writer cannot run either is still refused, with SQLite's words.
    let refused = db.execute("INSERT INTO nowhere VALUES (1)", ());
    assert_eq!(refused.unwrap_err().to_string(), "no such table: nowhere");
}
