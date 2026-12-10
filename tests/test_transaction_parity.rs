//! Transactions and commits behave as plain `rusqlite`'s do. Each scenario runs the same closure body through
//! `rusqlite` and through this crate, and compares what the caller was told and what is in the table afterwards. See
//! RUSQLITE_PARITY.md, which these tests keep true.

use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, rusqlite};
use rusqlite::Connection;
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
fn a_failed_batch_keeps_the_statements_before_the_failure() {
    const BATCH: &str = "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)";
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let db = open(&dir, true);
    let rusqlite = conn.execute_batch(BATCH).map_err(|e| e.to_string());
    assert_eq!(db.execute_batch(BATCH).map(drop).map_err(words), rusqlite);
    assert_eq!(ids(&db), plain_ids(&conn));
    assert_eq!(ids(&db), [1]);
}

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
fn another_caller_behind_a_transaction_is_told_the_database_is_locked() {
    let wait = std::time::Duration::from_millis(100);
    let dir = tempfile::tempdir().unwrap();
    let first = plain(&dir);
    let second = Connection::open(dir.path().join("plain.db")).unwrap();
    second.busy_timeout(wait).unwrap();
    first.execute_batch("BEGIN IMMEDIATE").unwrap();
    let rusqlite = second
        .execute("INSERT INTO t VALUES (1)", [])
        .map(drop)
        .map_err(|e| e.to_string());

    let db = open(&dir, true);
    db.busy_timeout(wait).unwrap();
    let transaction = db.unchecked_transaction().unwrap();
    let gk = std::thread::scope(|scope| {
        let other = scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()));
        other.join().unwrap()
    });
    transaction.rollback().unwrap();
    assert_eq!(gk.map(drop).map_err(words), rusqlite);
}

#[test]
fn a_transaction_is_not_rolled_back_for_being_idle_unless_asked() {
    assert_eq!(GkSqliteConfig::default().idle_transaction_timeout, None);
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
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = db.clone();
        let holding = std::thread::spawn(move || {
            holder.writer_connection(move |_| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
        });
        started_rx.recv().unwrap();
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
    let started = std::time::Instant::now();
    std::thread::scope(|scope| {
        let other = scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()));
        assert!(other.join().unwrap().is_err());
    });
    // The default is 5 s.
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    transaction.rollback().unwrap();
}

/// `transaction()` begins deferred: another connection may still take the write lock before the closure writes.
#[test]
fn a_closures_transaction_takes_no_lock_before_it_needs_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut conn = plain(&dir);
    let take_lock = |path: std::path::PathBuf| {
        let other = Connection::open(path).unwrap();
        other.execute_batch("BEGIN IMMEDIATE; ROLLBACK").is_ok()
    };
    let path = dir.path().join("plain.db");
    let transaction = conn.transaction().unwrap();
    let rusqlite = take_lock(path);
    drop(transaction);

    let db = open(&dir, true);
    let path = dir.path().join("gk.db");
    let gk = db.transaction(move |_| Ok(take_lock(path))).unwrap();
    assert_eq!(gk, rusqlite);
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

/// A minimal executor for the async writes, with a deadline.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "future did not finish"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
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
        let started = std::time::Instant::now();
        let gk = db.execute(sql, ()).map(drop).map_err(words);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "{sql}"
        );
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
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = db.clone();
    let holding = std::thread::spawn(move || {
        let _ = holder.writer_connection(move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        });
    });
    started_rx.recv().unwrap();
    let writes = [1, 2, 3].map(|n| db.execute_async("INSERT INTO log VALUES (?1)", [n]));
    release_tx.send(()).unwrap();
    holding.join().unwrap();
    for write in writes {
        assert!(block_on(write).is_err());
    }
    let count: i64 = db
        .query_row("SELECT count(*) FROM log", (), |r| r.get(0))
        .unwrap();
    assert_eq!(count, 3);
}
