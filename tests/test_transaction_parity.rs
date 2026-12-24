//! Transactions and commits behave as plain `rusqlite`'s do, wherever neither design goal is at stake (those are in
//! `test_design_goals.rs`, and win). Each scenario runs the same closure body through
//! `rusqlite` and through this crate, and compares what the caller was told and what is in the table afterwards. See
//! RUSQLITE_PARITY.md, which these tests keep true.

use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, rusqlite};
use rusqlite::Connection;
use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

const TABLES: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY);
    CREATE TABLE p(id INTEGER PRIMARY KEY); CREATE TABLE c(p REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);";
const IDS: &str = "SELECT id FROM t ORDER BY id";

type GkBody = fn(&Connection) -> rusqlite::Result<()>;

fn insert(conn: &Connection, id: i64) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO t VALUES (?1)", [id]).map(drop)
}

/// Has SQLite roll the whole transaction back, by inserting `id` twice.
fn roll_back_by_sqlite(conn: &Connection, id: i64) -> rusqlite::Result<()> {
    insert(conn, id)?;
    conn.execute("INSERT OR ROLLBACK INTO t VALUES (?1)", [id])
        .map(drop)
}

fn failed() -> rusqlite::Error {
    rusqlite::Error::InvalidQuery
}

/// Every way a closure can treat the transaction it runs in.
const SCENARIOS: [(&str, GkBody); 18] = [
    ("returns Ok", |conn| insert(conn, 1)),
    ("returns Err", |conn| {
        insert(conn, 1)?;
        Err(failed())
    }),
    ("rolls a savepoint back", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("SAVEPOINT s; INSERT INTO t VALUES (2); ROLLBACK TO s; RELEASE s")
    }),
    ("leaves a savepoint open", |conn| {
        conn.execute_batch("SAVEPOINT s; INSERT INTO t VALUES (1)")
    }),
    ("ignores a failed statement", |conn| {
        insert(conn, 1)?;
        let _ = insert(conn, 1);
        insert(conn, 2)
    }),
    ("sends BEGIN", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("BEGIN")
    }),
    ("leaves a deferred foreign key broken", |conn| {
        insert(conn, 1)?;
        conn.execute("INSERT INTO c VALUES (99)", []).map(drop)
    }),
    ("passes on SQLite's rollback", |conn| {
        roll_back_by_sqlite(conn, 1)
    }),
    ("ignores SQLite's rollback", |conn| {
        let _ = roll_back_by_sqlite(conn, 1);
        Ok(())
    }),
    ("writes after SQLite's rollback", |conn| {
        let _ = roll_back_by_sqlite(conn, 1);
        insert(conn, 2)
    }),
    ("commits", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("COMMIT")
    }),
    ("commits, then writes", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("COMMIT")?;
        insert(conn, 2)
    }),
    ("commits, then returns Err", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("COMMIT")?;
        Err(failed())
    }),
    ("rolls back", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("ROLLBACK")
    }),
    ("rolls back, then writes", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("ROLLBACK")?;
        insert(conn, 2)
    }),
    ("commits and begins again", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("COMMIT; BEGIN")?;
        insert(conn, 2)
    }),
    ("commits, begins again and returns Err", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("COMMIT; BEGIN")?;
        insert(conn, 2)?;
        Err(failed())
    }),
    ("rolls back and begins again", |conn| {
        insert(conn, 1)?;
        conn.execute_batch("ROLLBACK; BEGIN")?;
        insert(conn, 2)
    }),
];

/// What the caller is told (SQLite's own words, if it failed) and what the table holds afterwards. The savepoint's own
/// name, which SQLite's words may hold, is the one thing that differs.
type GkSeen = (Result<(), String>, Vec<i64>);

fn words(error: GkSqliteErrorEnum) -> String {
    match error {
        GkSqliteErrorEnum::SqliteError(error) => error.to_string(),
        other => format!("crate: {other:?}"),
    }
}

fn plain(dir: &TempDir) -> Connection {
    let conn = Connection::open(dir.path().join("plain.db")).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL").unwrap();
    conn.execute_batch(TABLES).unwrap();
    conn
}

fn plain_ids(conn: &Connection) -> Vec<i64> {
    let mut statement = conn.prepare(IDS).unwrap();
    let ids = statement.query_map([], |r| r.get(0)).unwrap();
    ids.collect::<rusqlite::Result<_>>().unwrap()
}

fn open(dir: &TempDir, autocommit_mode: bool) -> GkArc<GkSqliteDb> {
    let config = GkSqliteConfig {
        autocommit_mode,
        ..GkSqliteConfig::default()
    };
    let path = dir.path().join("gk.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    db.execute_batch(TABLES).unwrap();
    db
}

fn ids(db: &GkSqliteDb) -> Vec<i64> {
    db.query_map(IDS, (), |r| r.get(0)).unwrap()
}

/// `transaction()`, the closure, then `commit` on `Ok`, or the drop's rollback on `Err`.
fn with_rusqlite(body: GkBody) -> GkSeen {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = plain(&dir);
    let told = {
        let transaction = conn.transaction().unwrap();
        match body(&transaction) {
            Ok(()) => transaction.commit(),
            Err(e) => Err(e),
        }
    };
    (told.map_err(|e| e.to_string()), plain_ids(&conn))
}

fn with_crate(body: GkBody, autocommit_mode: bool) -> GkSeen {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, autocommit_mode);
    let told = db.transaction(move |conn| Ok(body(conn)?));
    (told.map_err(words), ids(&db))
}

#[test]
fn a_transaction_closure_behaves_as_rusqlites_transaction() {
    for (name, body) in SCENARIOS {
        for autocommit_mode in [true, false] {
            assert_eq!(
                with_crate(body, autocommit_mode),
                with_rusqlite(body),
                "a closure that {name} (autocommit_mode = {autocommit_mode})"
            );
        }
    }
}

/// Inside the caller's own `BEGIN`, a `transaction` closure is rusqlite's `savepoint()`: what it was told, what the
/// table holds once the caller has committed, and whether the caller was still in its transaction.
#[test]
fn a_closure_inside_begin_behaves_as_rusqlites_savepoint() {
    for (name, body) in SCENARIOS {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = plain(&dir);
        conn.execute_batch("BEGIN; INSERT INTO t VALUES (10)")
            .unwrap();
        let told = {
            let savepoint = conn.savepoint().unwrap();
            match body(&savepoint) {
                Ok(()) => savepoint.commit(),
                Err(e) => Err(e),
            }
        };
        let open_after = !conn.is_autocommit();
        let _ = conn.execute_batch("COMMIT");
        let told = told.map_err(|e| e.to_string().replace("_rusqlite_sp", "_gk_writer"));
        let rusqlite = (told, open_after, plain_ids(&conn));

        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir, true);
        db.execute_batch("BEGIN; INSERT INTO t VALUES (10)")
            .unwrap();
        let told = db.transaction(move |conn| Ok(body(conn)?));
        let open_after = db.in_transaction();
        let _ = db.execute_batch("COMMIT");
        let gk = (told.map_err(words), open_after, ids(&db));

        assert_eq!(gk, rusqlite, "inside BEGIN, a closure that {name}");
    }
}

// ============================================================================
// SQL transaction control
// ============================================================================

/// Statements sent one by one, each as `execute_batch`: what each said, and the table afterwards.
const SCRIPTS: [(&str, &[&str]); 9] = [
    (
        "BEGIN, COMMIT",
        &["BEGIN", "INSERT INTO t VALUES (1)", "COMMIT"],
    ),
    (
        "BEGIN, ROLLBACK",
        &["BEGIN", "INSERT INTO t VALUES (1)", "ROLLBACK"],
    ),
    ("COMMIT without BEGIN", &["COMMIT"]),
    ("BEGIN twice", &["BEGIN", "BEGIN", "ROLLBACK"]),
    (
        "savepoints",
        &[
            "SAVEPOINT s",
            "INSERT INTO t VALUES (1)",
            "SAVEPOINT u",
            "INSERT INTO t VALUES (2)",
            "ROLLBACK TO u",
            "RELEASE s",
        ],
    ),
    (
        "a deferred foreign key broken at COMMIT, then mended",
        &[
            "BEGIN",
            "INSERT INTO c VALUES (7)",
            "COMMIT",
            "INSERT INTO p VALUES (7)",
            "COMMIT",
        ],
    ),
    (
        "a batch that fails after its own BEGIN",
        &[
            "BEGIN; INSERT INTO t VALUES (1); INSERT INTO t VALUES (1); COMMIT",
            "COMMIT",
        ],
    ),
    (
        "a failed statement inside BEGIN",
        &[
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t VALUES (1)",
            "COMMIT",
        ],
    ),
    (
        "ROLLBACK after SQLite rolled back",
        &[
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "INSERT OR ROLLBACK INTO t VALUES (1)",
            "ROLLBACK",
        ],
    ),
];

#[test]
fn transaction_control_sent_as_sql_behaves_as_on_a_connection() {
    for (name, statements) in SCRIPTS {
        let dir = tempfile::tempdir().unwrap();
        let conn = plain(&dir);
        let told: Vec<_> = statements
            .iter()
            .map(|sql| conn.execute_batch(sql).map_err(|e| e.to_string()))
            .collect();
        let rusqlite = (told, plain_ids(&conn));

        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir, true);
        let told: Vec<_> = statements
            .iter()
            .map(|sql| db.execute_batch(sql).map(drop).map_err(words))
            .collect();
        assert_eq!((told, ids(&db)), rusqlite, "{name}");
    }
}

// ============================================================================
// One writer, behaving as a connection per caller
// ============================================================================

#[test]
fn a_write_after_sqlites_rollback_commits_on_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    let statements = [
        "BEGIN",
        "INSERT INTO t VALUES (1)",
        "INSERT OR ROLLBACK INTO t VALUES (1)",
        "INSERT INTO t VALUES (2)",
        "COMMIT",
    ];
    for sql in statements {
        let rusqlite = conn.execute(sql, []).map(drop).map_err(|e| e.to_string());
        let gk = db.execute(sql, ()).map(drop).map_err(words);
        assert_eq!(gk, rusqlite, "{sql}");
    }
    assert_eq!(ids(&db), plain_ids(&conn));
    assert_eq!(ids(&db), [2]);
}

#[test]
fn a_write_beside_a_guard_joins_its_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    {
        let plain = conn.unchecked_transaction().unwrap();
        let gk = db.unchecked_transaction().unwrap();
        conn.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        // The connection's own reads see it, and the guard's do.
        assert_eq!(ids(&db), plain_ids(&conn));
        plain.rollback().unwrap();
        gk.rollback().unwrap();
    }
    assert_eq!(ids(&db), plain_ids(&conn));
    assert!(ids(&db).is_empty());
}

#[test]
fn a_connection_closure_leaves_the_transaction_as_the_connection_would() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    // Left open: it is the caller's, as after the same on a connection.
    conn.execute_batch("BEGIN; INSERT INTO t VALUES (1)")
        .unwrap();
    db.writer_connection(|c| Ok(c.execute_batch("BEGIN; INSERT INTO t VALUES (1)")?))
        .unwrap();
    assert_eq!(db.in_transaction(), !conn.is_autocommit());
    // A failure in it undoes only the failed statement.
    let failed =
        |c: &Connection| c.execute_batch("INSERT INTO t VALUES (2); INSERT INTO t VALUES (2)");
    assert!(failed(&conn).is_err());
    assert!(db.writer_connection(move |c| Ok(failed(c)?)).is_err());
    conn.execute_batch("COMMIT").unwrap();
    db.execute("COMMIT", ()).unwrap();
    assert_eq!(ids(&db), plain_ids(&conn));
    assert_eq!(ids(&db), [1, 2]);
}

/// Writes that share a commit fail one by one, as each would on a connection of its own.
#[test]
fn a_write_batched_with_a_failing_one_is_not_failed_with_it() {
    for culprit in [
        // Fails at `COMMIT`, which does not say who.
        "INSERT INTO c VALUES (99)",
        // Takes the whole transaction with it.
        "INSERT OR ROLLBACK INTO t VALUES (1)",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir, true);
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        let (release_tx, holding) = hold_writer(&db);
        // Queued while the writer is held: they share a commit.
        let writes = [
            "INSERT INTO t VALUES (2)",
            culprit,
            "INSERT INTO t VALUES (3)",
        ]
        .map(|sql| db.execute_async(sql, ()));
        release_tx.send(()).unwrap();
        holding.join().unwrap().unwrap();
        let told = writes.map(|write| block_on(write).is_ok());
        assert_eq!(told, [true, false, true], "{culprit}");
        assert_eq!(ids(&db), [1, 2, 3], "{culprit}");
    }
}

#[test]
fn pragma_busy_timeout_governs_the_wait_behind_a_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, true);
    db.execute_batch("PRAGMA busy_timeout = 100").unwrap();
    let transaction = db.unchecked_transaction().unwrap();
    let started = Instant::now();
    thread::scope(|scope| {
        let other = scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()));
        let waited = other.join().unwrap();
        assert!(
            matches!(waited, Err(GkSqliteErrorEnum::Timeout)),
            "{waited:?}"
        );
    });
    // The default is 5 s.
    assert!(started.elapsed() < Duration::from_secs(3));
    transaction.rollback().unwrap();
}

#[test]
fn a_guard_set_to_panic_leaves_the_transaction_as_rusqlite_does() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    let plain = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut transaction = conn.unchecked_transaction().unwrap();
        transaction.set_drop_behavior(rusqlite::DropBehavior::Panic);
    }));
    let gk = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut transaction = db.unchecked_transaction().unwrap();
        transaction.set_drop_behavior(rusqlite::DropBehavior::Panic);
    }));
    assert!(plain.is_err() && gk.is_err());
    assert_eq!(db.in_transaction(), !conn.is_autocommit());
}

/// Holds the writer in a `writer_connection` closure until the returned sender sends: writes queued meanwhile share a
/// commit. The handle gives the closure's result.
fn hold_writer(
    db: &GkArc<GkSqliteDb>,
) -> (
    mpsc::Sender<()>,
    thread::JoinHandle<Result<(), GkSqliteErrorEnum>>,
) {
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let holder = db.clone();
    let holding = thread::spawn(move || {
        holder.writer_connection(move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    started_rx.recv().unwrap();
    (release_tx, holding)
}

/// A minimal executor for the async writes, with a deadline.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::sleep(Duration::from_millis(1));
    }
}

// ============================================================================
// Transaction guards
// ============================================================================

#[test]
fn a_transaction_guard_behaves_as_rusqlites_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = plain(&dir);
    let db = open(&dir, true);

    // Dropped: rolled back.
    {
        let (plain, gk) = (
            conn.transaction().unwrap(),
            db.unchecked_transaction().unwrap(),
        );
        plain.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        gk.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    }
    // Committed, with a savepoint dropped in it.
    {
        let mut plain = conn.transaction().unwrap();
        let mut gk = db.unchecked_transaction().unwrap();
        plain.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        gk.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        {
            let (plain, gk) = (plain.savepoint().unwrap(), gk.savepoint().unwrap());
            plain.execute_batch("INSERT INTO t VALUES (3)").unwrap();
            gk.execute_batch("INSERT INTO t VALUES (3)").unwrap();
        }
        plain.commit().unwrap();
        gk.commit().unwrap();
    }
    assert_eq!(ids(&db), plain_ids(&conn));

    // `COMMIT` sent through the guard leaves `commit` nothing to do: both refuse it.
    let plain = conn.transaction().unwrap();
    let gk = db.unchecked_transaction().unwrap();
    plain
        .execute_batch("INSERT INTO t VALUES (4); COMMIT")
        .unwrap();
    gk.execute_batch("INSERT INTO t VALUES (4); COMMIT")
        .unwrap();
    assert!(plain.commit().is_err());
    assert!(gk.commit().is_err());
    assert_eq!(ids(&db), plain_ids(&conn));
}

/// With no transaction of its own, a `COMMIT` or `ROLLBACK` has nothing to wait for, whoever else holds one.
#[test]
fn ending_no_transaction_does_not_wait_for_anothers() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    let session = db.begin_session().unwrap();
    for sql in ["COMMIT", "ROLLBACK"] {
        let started = Instant::now();
        let gk = db.execute(sql, ()).map(drop).map_err(words);
        assert!(started.elapsed() < Duration::from_secs(2), "{sql}");
        let rusqlite = conn.execute(sql, []).map(drop).map_err(|e| e.to_string());
        assert_eq!(gk, rusqlite, "{sql}");
    }
    db.end_session(session, false).unwrap();
}

/// A WAL hook set on the connection itself leaves writes sharing commits. Its error follows a commit that was made:
/// nothing may be run again for it.
#[cfg(feature = "hooks")]
#[test]
fn a_write_committed_before_a_hooks_error_is_not_run_again() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, true);
    db.execute_batch("CREATE TABLE log(a)").unwrap();
    db.writer_connection(|conn| {
        conn.wal_hook(Some(|_: &mut rusqlite::hooks::Wal, _: std::ffi::c_int| {
            Err(rusqlite::Error::InvalidQuery)
        }))?;
        Ok(())
    })
    .unwrap();
    let (release_tx, holding) = hold_writer(&db);
    let writes = [1, 2, 3].map(|n| db.execute_async("INSERT INTO log VALUES (?1)", [n]));
    release_tx.send(()).unwrap();
    // The holding closure's own result is not what is tested here.
    let _ = holding.join().unwrap();
    for write in writes {
        assert!(block_on(write).is_err());
    }
    let count: i64 = db
        .query_row("SELECT count(*) FROM log", (), |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}

// ============================================================================
// Guards Whose Transaction Is Gone, And What Follows rusqlite
// ============================================================================

/// What the guards do once their transaction is gone (lost to the idle limit, ended in SQL, rolled back by SQLite),
/// `execute` of a query, and a blob read after the schema changed.
mod guards_and_parity {
    use adaptif_gatotkaca_sqlite::{
        GkArc, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, rusqlite,
    };
    use std::{
        thread,
        time::{Duration, Instant},
    };

    const TABLE: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY)";

    fn open_with(config: GkSqliteConfig) -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
        let dir = tempfile::tempdir().unwrap();
        let db = GkSqliteDb::open(dir.path().join("f.db").to_str().unwrap(), config).unwrap();
        db.execute_batch(TABLE).unwrap();
        (dir, db)
    }

    /// A database whose idle transactions are rolled back after `millis`.
    fn idle(millis: u64) -> GkSqliteConfig {
        GkSqliteConfig::builder()
            .idle_transaction_timeout(Duration::from_millis(millis))
            .build()
            .unwrap()
    }

    fn ids(db: &GkSqliteDb) -> Vec<i64> {
        db.query_map("SELECT id FROM t ORDER BY id", (), |r| r.get(0))
            .unwrap()
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
                return value;
            }
            assert!(Instant::now() < deadline, "future did not finish");
            thread::sleep(Duration::from_millis(1));
        }
    }

    // ==== A transaction lost to the idle limit, and the guards ====

    /// A transaction lost to the idle limit must be told to its owner before anything of theirs runs on its own. A
    /// savepoint guard dropped inside the lost transaction must not acknowledge the loss on the owner's behalf.
    #[test]
    fn a_dropped_savepoint_guard_does_not_acknowledge_a_lost_transaction() {
        let (_dir, db) = open_with(idle(50));
        let mut transaction = db.unchecked_transaction().unwrap();
        transaction.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        {
            let savepoint = transaction.savepoint().unwrap();
            savepoint.execute("INSERT INTO t VALUES (2)", ()).unwrap();
            // The transaction goes idle and is rolled back by the writer.
            thread::sleep(Duration::from_millis(400));
        }
        // The owner has not been told yet: this write must not run on its own.
        let later = transaction.execute("INSERT INTO t VALUES (3)", ());
        let committed = transaction.commit();
        assert!(
            matches!(later, Err(GkSqliteErrorEnum::TransactionAborted)),
            "the write after the loss ran on its own: {later:?}; commit said {committed:?}; the table holds {:?}",
            ids(&db)
        );
        assert!(ids(&db).is_empty(), "{:?}", ids(&db));
    }

    /// A savepoint asked of a guard whose transaction was lost must not silently begin a new transaction and commit in it.
    #[test]
    fn a_savepoint_of_a_lost_transaction_does_not_begin_another() {
        let (_dir, db) = open_with(idle(50));
        let mut transaction = db.unchecked_transaction().unwrap();
        transaction.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        thread::sleep(Duration::from_millis(400));
        let inner = transaction.savepoint().and_then(|savepoint| {
            savepoint.execute("INSERT INTO t VALUES (2)", ())?;
            savepoint.commit()
        });
        let committed = transaction.commit();
        assert!(
            committed.is_ok() || ids(&db).is_empty(),
            "the savepoint said {inner:?}, the commit said {committed:?}, yet the table holds {:?}",
            ids(&db)
        );
    }

    /// `finish` is how a guard that commits when dropped learns whether its writes were kept: a transaction lost to the
    /// idle limit kept none, and `finish` must not say `Ok`.
    #[test]
    fn finish_of_a_lost_transaction_that_was_to_commit_is_not_ok() {
        let (_dir, db) = open_with(idle(50));
        let mut transaction = db.unchecked_transaction().unwrap();
        transaction.set_drop_behavior(rusqlite::DropBehavior::Commit);
        transaction.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        thread::sleep(Duration::from_millis(400));
        let finished = transaction.finish();
        assert!(
            finished.is_err() || ids(&db) == [1],
            "finish said {finished:?}, and the table holds {:?}",
            ids(&db)
        );
    }

    /// A lost async transaction: once a statement has been told so, a rollback is still what was asked, as it is when
    /// the rollback is the first to hear of the loss (`a_transaction_lost_to_idleness_says_so`).
    #[test]
    fn an_async_rollback_after_the_loss_was_told_is_not_an_error() {
        let (_dir, db) = open_with(idle(50));
        let mut transaction = block_on(db.transaction_async()).unwrap();
        block_on(transaction.execute("INSERT INTO t VALUES (1)", ())).unwrap();
        thread::sleep(Duration::from_millis(400));
        let told = block_on(transaction.execute("INSERT INTO t VALUES (2)", ()));
        assert!(
            matches!(told, Err(GkSqliteErrorEnum::TransactionAborted)),
            "{told:?}"
        );
        let rolled_back = block_on(transaction.rollback());
        assert!(rolled_back.is_ok(), "{rolled_back:?}");
    }

    // ==== `execute` of a statement that returns rows ====

    /// `execute` of a `SELECT`: rusqlite refuses it (`ExecuteReturnedResults`), inside a transaction as outside. So does
    /// this crate outside one, on a reader; inside one, on the writer, it says `Ok`.
    #[test]
    fn execute_of_a_select_is_refused_inside_a_transaction_as_outside() {
        let (_dir, db) = open_with(GkSqliteConfig::default());
        let plain = rusqlite::Connection::open_in_memory().unwrap();
        assert!(matches!(
            plain.execute("SELECT 1", []),
            Err(rusqlite::Error::ExecuteReturnedResults)
        ));
        plain.execute_batch("BEGIN").unwrap();
        assert!(matches!(
            plain.execute("SELECT 1", []),
            Err(rusqlite::Error::ExecuteReturnedResults)
        ));
        let outside = db.execute("SELECT 1", ());
        assert!(
            matches!(
                outside,
                Err(GkSqliteErrorEnum::SqliteError(
                    rusqlite::Error::ExecuteReturnedResults
                ))
            ),
            "outside: {outside:?}"
        );
        let transaction = db.unchecked_transaction().unwrap();
        let inside = transaction.execute("SELECT 1", ());
        assert!(
            matches!(
                inside,
                Err(GkSqliteErrorEnum::SqliteError(
                    rusqlite::Error::ExecuteReturnedResults
                ))
            ),
            "inside: {inside:?}"
        );
    }

    /// The same through an async guard.
    #[test]
    fn execute_of_a_select_is_refused_in_an_async_transaction() {
        let (_dir, db) = open_with(GkSqliteConfig::default());
        let mut transaction = block_on(db.transaction_async()).unwrap();
        let inside = block_on(transaction.execute("SELECT 1", ()));
        assert!(
            matches!(
                inside,
                Err(GkSqliteErrorEnum::SqliteError(
                    rusqlite::Error::ExecuteReturnedResults
                ))
            ),
            "inside: {inside:?}"
        );
    }

    // ==== `blob_read` on a reader whose copy of the schema is stale ====

    /// A blob of a table created after this thread's reader last looked at the schema can be read, as on a connection.
    #[cfg(feature = "blob")]
    #[test]
    fn a_blob_of_a_table_created_after_the_readers_last_read_can_be_read() {
        use std::io::Read;
        let (_dir, db) = open_with(GkSqliteConfig::default());
        // This thread's reader opens, and loads the schema as it is now.
        assert!(ids(&db).is_empty());
        db.execute_batch(
            "CREATE TABLE b (id INTEGER PRIMARY KEY, d BLOB); INSERT INTO b VALUES (1, x'01020304')",
        )
        .unwrap();
        let read = |column: &str| {
            db.blob_read("main", "b", column, 1, |blob| {
                let mut bytes = Vec::new();
                blob.read_to_end(&mut bytes)
                    .map_err(|_| GkSqliteErrorEnum::InvalidInput("read"))?;
                Ok(bytes)
            })
        };
        let first = read("d");
        // It does not heal by itself: a thread that only reads blobs is refused every time.
        let second = read("d");
        assert!(
            matches!(&first, Ok(bytes) if bytes == &[1, 2, 3, 4]),
            "first: {first:?}; second: {second:?}"
        );
        // The same for a column added since.
        db.execute_batch("ALTER TABLE b ADD COLUMN e BLOB; UPDATE b SET e = x'0506'")
            .unwrap();
        let added = read("e");
        assert!(matches!(&added, Ok(bytes) if bytes == &[5, 6]), "{added:?}");
    }

    // ==== A savepoint guard with no transaction around it, against rusqlite's ====

    /// A savepoint guard on its own whose savepoint is gone (its transaction was ended in SQL) and a transaction begun
    /// since: rusqlite's guard, dropped, fails to find its savepoint and leaves that transaction alone. The crate's sends
    /// `ROLLBACK` and ends it.
    #[test]
    fn a_savepoint_guard_on_its_own_leaves_a_transaction_that_is_not_its_own() {
        let mut plain = rusqlite::Connection::open_in_memory().unwrap();
        plain.execute_batch(TABLE).unwrap();
        {
            let savepoint = plain.savepoint().unwrap();
            savepoint.execute_batch("COMMIT").unwrap();
            savepoint
                .execute_batch("BEGIN; INSERT INTO t VALUES (1)")
                .unwrap();
        }
        let plain_open = !plain.is_autocommit();
        let _ = plain.execute_batch("COMMIT");
        let plain_ids: Vec<i64> = plain
            .prepare("SELECT id FROM t ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();

        let (_dir, db) = open_with(GkSqliteConfig::default());
        {
            let savepoint = db.savepoint().unwrap();
            savepoint.execute_batch("COMMIT").unwrap();
            savepoint
                .execute_batch("BEGIN; INSERT INTO t VALUES (1)")
                .unwrap();
        }
        let open = db.in_transaction();
        let _ = db.execute_batch("COMMIT");
        assert_eq!((open, ids(&db)), (plain_open, plain_ids));
    }

    /// `finish` of a savepoint guard whose transaction SQLite rolled back: rusqlite's says its savepoint is gone, the
    /// crate's says `Ok`.
    #[test]
    fn finish_of_a_savepoint_guard_sqlite_rolled_back_says_what_rusqlites_says() {
        let mut plain = rusqlite::Connection::open_in_memory().unwrap();
        plain.execute_batch(TABLE).unwrap();
        plain.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        let savepoint = plain.savepoint().unwrap();
        let _ = savepoint.execute_batch("INSERT OR ROLLBACK INTO t VALUES (1)");
        let plain_finished = savepoint.finish().map_err(|e| e.to_string());

        let (_dir, db) = open_with(GkSqliteConfig::default());
        db.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        let savepoint = db.savepoint().unwrap();
        let _ = savepoint.execute_batch("INSERT OR ROLLBACK INTO t VALUES (1)");
        let finished = savepoint.finish().map_err(|e| e.to_string());
        assert_eq!(
            finished.is_ok(),
            plain_finished.is_ok(),
            "rusqlite: {plain_finished:?}; the crate: {finished:?}"
        );
    }
}
