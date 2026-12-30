//! Failures under the writer: a connection hook that leaves a transaction open, a `ROLLBACK` of the writer's own that
//! is refused or cancelled, a thread whose reader cannot be opened.

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkArc, GkConnectionRole, GkSqliteConfig, GkSqliteDb, rusqlite};
use rusqlite::Connection;
use std::{thread, time::Duration};
use tempfile::TempDir;

fn open_with(config: GkSqliteConfig) -> (TempDir, String, GkArc<GkSqliteDb>) {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("hunt.db").to_str().unwrap().to_owned();
    let db = GkSqliteDb::open(&path, config).unwrap();
    (dir, path, db)
}

/// The rows of `t`, read by plain rusqlite from the file once the database is closed.
fn rows_of(path: &str) -> Vec<i64> {
    let conn = Connection::open(path).unwrap();
    let Ok(mut stmt) = conn.prepare("SELECT a FROM t ORDER BY a") else {
        return Vec::new();
    };
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

// ============================================================================
// 1. DATA CORRECTNESS: an `on_connection_open` hook that leaves a transaction open on the writer
// ============================================================================

/// What happens: the hook runs `BEGIN` on the writer's connection and returns `Ok`. `open` succeeds, and the writer
/// starts inside a transaction that nobody holds and nobody commits. Plain writes are then answered `Ok` (with a new
/// sequence token each) from inside it. Which of two things follows depends on whether the first write finds the
/// writer thread asleep (about 1 run in 7 here, when the tests of this file run together):
/// - through the queue (`script`): `CREATE TABLE` is `Ok` and makes the calling thread the "holder" of the leftover
///   transaction: `in_transaction()` is true for a thread that never sent `BEGIN`, the two `INSERT`s are `Ok`, other
///   threads' writes end in `Timeout`, and everything is rolled back when the database is dropped (or after 15 s
///   idle, with `TransactionAborted`);
/// - on the calling thread (`run_alone`, the seat): `CREATE TABLE` is `Ok` with nobody holding anything, the
///   `INSERT`s fail with `no such table: t` (the thread's reader cannot see the uncommitted table), and the table is
///   gone when the database is dropped.
///
/// Either way a write answered `Ok` is not in the file afterwards.
///
/// Expected: no write answered `Ok` is lost. Either `open` fails (as `apply_to_connections` and `writer_setting` fail
/// a setting that leaves a transaction open: "a connection setting must neither end nor leave open a transaction"),
/// or the writer rolls the hook's transaction back before it takes its first message.
///
/// Cause: `GkConnectionOptions::initialise` does not look at `conn.is_autocommit()` after the
/// hook, and `run_writer_loop` starts with `lease: None, batch_len: 0` whatever the connection
/// says. From there `run_alone` runs the statement in the open transaction and
/// `publish` answers `Ok` without a commit; `script` gives the leftover
/// transaction to whichever caller's write found it (`hold_for`).
///
/// (A reader left in a transaction by the hook is noticed: `with_setup`, reader.rs:549 and :578, answers
/// `NotAutocommit`. Only the writer is not checked.)
#[test]
fn a_connection_hook_that_leaves_the_writer_in_a_transaction_fails_the_open() {
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .on_connection_open(|conn, role| {
            if role == GkConnectionRole::Writer {
                conn.execute_batch("BEGIN")?;
            }
            Ok(())
        })
        .build()
        .unwrap();
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("hunt.db").to_str().unwrap().to_owned();
    // Refusing to open is a fine answer: the test is about what happens when it does open.
    let Ok(db) = GkSqliteDb::open(&path, config) else {
        return;
    };
    let created = db.execute("CREATE TABLE t(a)", ());
    let mut acknowledged = Vec::new();
    for id in 1..=2_i64 {
        if db.execute("INSERT INTO t VALUES (?1)", (id,)).is_ok() {
            acknowledged.push(id);
        }
    }
    let holds = db.in_transaction();
    drop(db);
    let table_is_there = Connection::open(&path)
        .unwrap()
        .prepare("SELECT a FROM t")
        .is_ok();
    assert!(
        table_is_there || created.is_err(),
        "CREATE TABLE was answered {created:?}, and the table is not in the file after the database is closed"
    );
    assert_eq!(
        rows_of(&path),
        acknowledged,
        "every write answered Ok is in the file after the database is closed"
    );
    assert!(
        !holds,
        "a thread that sent only plain writes holds no transaction"
    );
}

// ============================================================================
// 2. DATA CORRECTNESS: a `ROLLBACK` of the writer's own that fails leaves a transaction nobody holds
// ============================================================================

/// What happens: an authorizer denies `ROLLBACK` (and nothing else). A `transaction` closure writes row 1 and returns
/// `Err`. The writer's own `ROLLBACK` is refused (`not authorized`), which `GkWriter::rollback` only reports: the
/// connection stays inside the closure's transaction, with row 1 in it, while the writer believes it is free
/// (`lease: None`, `batch_len: 0`). The next plain write (row 2) runs inside that leftover transaction and is answered
/// `Ok`; nothing commits it. `writer_connection(|c| c.is_autocommit())` says `false` although no thread, session or
/// batch holds a transaction. When the database closes, row 2 is gone.
///
/// Expected: row 2, answered `Ok`, is in the file; row 1, answered `Err`, is not; the writer connection is in
/// autocommit mode whenever nobody holds a transaction.
///
/// Cause: `GkWriter::rollback` reports a failed `ROLLBACK` and carries on, and every caller of it
/// assumes the connection is back in autocommit: `transaction`, `release` (1884), `flush` (1759),
/// `join_batch` (1204), `recover` (1870), `settle` (1708). Nothing checks `conn.is_autocommit()` before a write is run
/// for a caller that holds nothing: `run_alone` runs it in the leftover transaction and answers
/// `Ok`, and `script` (1543-1552) hands the leftover transaction to the caller (`hold_for`).
///
/// A likelier way to the same state than this authorizer: one that denies everything but reads (a sandbox), installed
/// by one thread while another holds a guard or a session, since `authorizer` is applied at once inside whatever
/// transaction is open. The holder's `COMMIT` and `ROLLBACK` are then both refused, the idle rollback fails the same
/// way, and once the authorizer is removed the leftover transaction is there for the next write.
#[cfg(feature = "hooks")]
#[test]
fn after_a_rollback_the_writer_could_not_make_nothing_runs_until_it_can() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let (_dir, path, db) = open_with(config);
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    db.authorizer(Some(|ctx: AuthContext<'_>| {
        if matches!(
            ctx.action,
            AuthAction::Transaction {
                operation: TransactionOperation::Rollback
            }
        ) {
            Authorization::Deny
        } else {
            Authorization::Allow
        }
    }))
    .unwrap();
    let failed = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (1)", [])?;
        Err::<(), _>(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            cause: GkErrorCause::Text("the closure fails"),
        })
    });
    assert!(failed.is_err());
    // The connection cannot be brought back while the authorizer refuses the ROLLBACK: nothing runs, and says so,
    // instead of running inside the leftover transaction and being answered `Ok`.
    let next = db.execute("INSERT INTO t VALUES (2)", ());
    assert!(next.is_err(), "{next:?}");
    assert!(!db.in_transaction(), "the thread sent no BEGIN");
    // With the authorizer gone the rollback works, and so does the next write.
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
    let autocommit = db.writer_connection(|conn| Ok(conn.is_autocommit()));
    assert!(matches!(autocommit, Ok(true)), "{autocommit:?}");
    drop(db);
    assert_eq!(rows_of(&path), [3], "row 1 is the failed closure's");
}

/// The same state by the way that was fixed in 3fd3fbf for `GkSqliteDb::progress_handler` only: a cancelling progress
/// handler. Registered through `apply_to_connections` (the documented way to reach every connection with "anything
/// rusqlite sets per connection"; `writer_connection` does the same for the writer), the handler is rusqlite's own and
/// knows nothing of `runs_own_statement`, so it is asked during the writer's own `ROLLBACK` and `COMMIT` too.
///
/// What happens: a statement timeout strikes during a read inside a `transaction` closure that has already written
/// row 1. The read is interrupted (a read-only statement: SQLite keeps the transaction), the closure returns the
/// error, and the writer's `ROLLBACK` is interrupted as well, before it does anything. The connection stays in the
/// closure's transaction. The next plain write (row 2), sent after the timeout is over, runs on the calling thread
/// (the seat) inside that transaction and is answered `Ok`. Another thread's `transaction` then fails with `cannot
/// start a transaction within a transaction`, and the `ROLLBACK` that follows its failed `BEGIN` now works: it throws
/// away row 2, which was acknowledged. (If the next write goes through the queue instead, `script` makes its thread
/// the holder of the leftover transaction: `in_transaction()` is true for a thread that never began one, other
/// threads end in `Timeout`, and the rows go when the database closes or the "transaction" goes idle.)
///
/// Expected: as above. With `db.progress_handler(..)` instead of `apply_to_connections` the same program leaves rows
/// [2, 3] (checked: `p_progress_handler_set_on_the_connection` in the probe file).
///
/// Cause: as above, `GkWriter::rollback` ignoring the failure; and the guard against cancelling
/// (`GkOwnStatement`, writer.rs:1020-1056) lives in the wrapper `GkSqliteDb::progress_handler`
///, not on the writer's side of the connection.
#[cfg(feature = "hooks")]
#[test]
fn a_progress_handler_set_on_the_connection_itself_costs_no_acknowledged_write() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static TIMED_OUT: AtomicBool = AtomicBool::new(false);
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let (_dir, path, db) = open_with(config);
    db.apply_to_connections(|conn, _| {
        conn.progress_handler(1, Some(|| TIMED_OUT.load(Ordering::SeqCst)))
    })
    .unwrap();
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    let failed = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (1)", [])?;
        // The statement timeout strikes during a read.
        TIMED_OUT.store(true, Ordering::SeqCst);
        let n: i64 = conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0))?;
        Ok(n)
    });
    assert!(failed.is_err(), "the read was interrupted: {failed:?}");
    TIMED_OUT.store(false, Ordering::SeqCst);
    let next = db.execute("INSERT INTO t VALUES (2)", ());
    let holds = db.in_transaction();
    let other = thread::scope(|scope| {
        scope
            .spawn(|| db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (3)", [])?)))
            .join()
            .unwrap()
    });
    drop(db);
    let mut expected = Vec::new();
    if next.is_ok() {
        expected.push(2);
    }
    if other.is_ok() {
        expected.push(3);
    }
    assert_eq!(
        rows_of(&path),
        expected,
        "writes answered {next:?} and {other:?} after a closure that failed; row 1 is the failed closure's"
    );
    assert!(!holds, "the thread sent no BEGIN: it holds no transaction");
    assert!(
        other.is_ok(),
        "another thread writes once the timeout is over: {other:?}"
    );
}

// ============================================================================
// 3. PARITY / AVAILABILITY: a write is refused because the calling thread's reader cannot be opened
// ============================================================================

/// Readers that stop opening once the database is open (here a hook that starts to fail; in the field, a thread that
/// finds no file descriptor left): `execute` needs no reader and goes to the writer. A statement that returns rows
/// asks the reader, and is the reader's error. (Readers that cannot open at all fail `open` itself.)
#[test]
fn execute_needs_no_reader_when_the_threads_reader_cannot_be_opened() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static READERS_FAIL: AtomicBool = AtomicBool::new(false);
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .on_connection_open(|_, role| {
            if role == GkConnectionRole::Reader && READERS_FAIL.load(Ordering::SeqCst) {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(())
        })
        .build()
        .unwrap();
    let (_dir, path, db) = open_with(config);
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    READERS_FAIL.store(true, Ordering::SeqCst);
    // A thread that has no reader yet, and cannot open one.
    let (plain, returning) = thread::scope(|s| {
        s.spawn(|| {
            // The same statement, as one row of `execute_many`: the writer runs it, no reader is asked.
            db.execute_many("INSERT INTO t VALUES (?1)", [(1,)])
                .unwrap();
            let plain = db
                .execute("INSERT INTO t VALUES (?1)", (2,))
                .map(|o| o.rows);
            let returning = db.query_row("INSERT INTO t VALUES (3) RETURNING a", (), |r| {
                r.get::<_, i64>(0)
            });
            (plain, returning)
        })
        .join()
        .unwrap()
    });
    drop(db);
    let rows = rows_of(&path);
    assert!(
        matches!(plain, Ok(1)) && returning.is_err(),
        "execute {plain:?}, query_row RETURNING {returning:?}; rows {rows:?}"
    );
    assert_eq!(rows, [1, 2]);
}

/// A panic payload whose own `Drop` panics.
struct GkPanicsWhenDropped;

impl Drop for GkPanicsWhenDropped {
    fn drop(&mut self) {
        panic!("expected by the test: the payload's drop");
    }
}

#[test]
fn a_hook_whose_panic_payload_panics_when_dropped_is_still_a_hook_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    let options = GkConnectionOptions {
        pragmas: GkSqlitePragmas::none(),
        busy_timeout: Duration::from_secs(1),
        hook: Some(GkConnectionHook::new(|_, _| {
            std::panic::panic_any(GkPanicsWhenDropped)
        })),
        role: GkConnectionRole::Writer,
    };
    let conn = Connection::open_in_memory().unwrap();
    // The hook runs on the writer thread when it opens: nothing of the panic may get past `initialise`.
    let result = catch_unwind(AssertUnwindSafe(|| options.initialise(&conn)));
    assert!(
        matches!(
            result,
            Ok(Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_CONNECTION_HOOK,
                ..
            }))
        ),
        "{result:?}"
    );
}
