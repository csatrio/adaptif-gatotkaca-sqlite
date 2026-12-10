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
        // `ROLLBACK` is what a thread whose transaction SQLite rolled back sends to go on: it succeeds here.
        let mut expected = rusqlite;
        if name == "ROLLBACK after SQLite rolled back" {
            expected.0[3] = Ok(());
        }
        assert_eq!((told, ids(&db)), expected, "{name}");
    }
}

// ============================================================================
// Where the crate differs on purpose
// ============================================================================

/// A connection runs a batch statement by statement; here a batch without transaction control is one transaction.
#[test]
fn differs_a_failed_batch_keeps_nothing() {
    const BATCH: &str = "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)";
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    assert!(conn.execute_batch(BATCH).is_err());
    assert_eq!(plain_ids(&conn), [1]);
    let db = open(&dir, true);
    assert!(db.execute_batch(BATCH).is_err());
    assert!(ids(&db).is_empty());
}

/// After SQLite rolls a `BEGIN` back, a connection runs the next statement on its own. Here the thread is stopped until
/// it says it knows.
#[test]
fn differs_a_write_after_sqlites_rollback_is_refused() {
    const BEGUN: &str = "BEGIN; INSERT INTO t VALUES (1)";
    const ROLLED_BACK: &str = "INSERT OR ROLLBACK INTO t VALUES (1)";
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    conn.execute_batch(BEGUN).unwrap();
    assert!(conn.execute_batch(ROLLED_BACK).is_err());
    conn.execute_batch("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(plain_ids(&conn), [2]);

    let db = open(&dir, true);
    db.execute_batch(BEGUN).unwrap();
    assert!(db.execute_batch(ROLLED_BACK).is_err());
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (2)", ()),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    assert!(ids(&db).is_empty());
}

/// On one connection, a statement run beside an open `Transaction` joins it. Here a guard holds the writer, and the
/// database's own `execute` waits for it.
#[test]
fn differs_a_write_beside_a_guard_waits_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let conn = plain(&dir);
    let transaction = conn.unchecked_transaction().unwrap();
    conn.execute_batch("INSERT INTO t VALUES (1)").unwrap();
    transaction.rollback().unwrap();
    assert!(plain_ids(&conn).is_empty());

    let config = GkSqliteConfig::builder()
        .busy_timeout(std::time::Duration::from_millis(100))
        .build()
        .unwrap();
    let path = dir.path().join("beside.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    db.execute_batch(TABLES).unwrap();
    let transaction = db.unchecked_transaction().unwrap();
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (1)", ()),
        Err(GkSqliteErrorEnum::Timeout)
    ));
    transaction.rollback().unwrap();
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
