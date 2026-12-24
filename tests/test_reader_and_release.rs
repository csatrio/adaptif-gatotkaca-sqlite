//! A reader of a rollback-journal database never writes and opens patiently; a `RELEASE` sent by hand in a session is a
//! plain one; removing a function that never was leaves the others alone.

// Built with the features its cases need: `just verify` runs the tests with all of them.
#![cfg(all(feature = "hooks", feature = "functions", feature = "extra_check"))]

use adaptif_gatotkaca_sqlite::{
    GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqlitePragmas, pragma::GkJournalMode, rusqlite,
};
use rusqlite::Connection;
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

/// The standard library's `Wake` takes an `Arc`.
struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::park_timeout(Duration::from_millis(20));
    }
}

fn kind<T>(r: &Result<T, GkSqliteErrorEnum>) -> String {
    match r {
        Ok(_) => "Ok".into(),
        Err(GkSqliteErrorEnum::SqliteError(e)) => format!("Err({e})"),
        Err(e) => format!("Err({e:?})"),
    }
}

fn rkind<T>(r: &rusqlite::Result<T>) -> String {
    match r {
        Ok(_) => "Ok".into(),
        Err(e) => format!("Err({e})"),
    }
}

fn ints(db: &GkSqliteDb, sql: &str) -> Vec<i64> {
    db.query_map(sql, (), |r| r.get(0)).unwrap()
}

/// A database with a rollback journal in a file.
fn delete_config(busy: Duration) -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .busy_timeout(busy)
        .writer_pragmas(GkSqlitePragmas::writer_default().with_journal_mode(GkJournalMode::Delete))
        .build()
        .unwrap()
}

//
// Severity: correctness of the data / goal 1 (a second connection that writes, outside the writer). REGRESSION:
// passes on c2bc1ce.
//
// What happens: on a database with a rollback journal in a file (`DELETE`, `TRUNCATE`, `PERSIST`), with
// `reader_pragmas` that turn `query_only` off (a configuration that was harmless, and useful: it lets a `read`
// closure keep a temporary table on its reader), a `read` closure's `INSERT INTO t` SUCCEEDS: the reader writes the
// database file itself. The row is committed by the reader's connection, not through the writer: no commit counter, no
// serialization with the writer (the reader takes the file's write lock, so it and the writer can now make each
// other wait and time out), and "every write goes through the writer's connection" no longer holds. The same
// follows from an `on_connection_open` hook or an `apply_to_connections` registration that runs
// `PRAGMA query_only = OFF` on readers.
//
// Expected: `attempt to write a readonly database`, as on WAL (first iteration) and as on c2bc1ce for both.
//
// Cause: reader.rs:633-643 (`open_reader_connection`): the reader is opened `SQLITE_OPEN_READ_WRITE` and "kept from
// writing by `query_only`", but `options.initialise(&conn)` on the next line applies
// the application's `reader_pragmas` and its hook AFTER that, and either may turn `query_only` off. `query_only` is a
// setting any statement on the connection can change; `SQLITE_OPEN_READ_ONLY` was not.
//
// Suggested fix: do not rest the guarantee on a pragma the application's own configuration sets. Either refuse
// (`validate`) `reader_pragmas.query_only == Some(false)` together with a file journal and set `query_only = ON`
// again after `initialise` and after each registration replayed on a reader; or keep the reader
// `SQLITE_OPEN_READ_ONLY` and wait out `SQLITE_READONLY_ROLLBACK` (extended code 776) as a busy code instead.
#[test]
fn a_reader_whose_pragmas_turn_query_only_off_cannot_write_the_file() {
    for mode in [GkJournalMode::Wal, GkJournalMode::Delete] {
        let dir = tempfile::tempdir().unwrap();
        let config = GkSqliteConfig::builder()
            .reader_pragmas(GkSqlitePragmas::none().with_query_only(false))
            .writer_pragmas(GkSqlitePragmas::writer_default().with_journal_mode(mode))
            .build()
            .unwrap();
        let db = GkSqliteDb::open(dir.path().join("f.db").to_str().unwrap(), config).unwrap();
        db.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY)")
            .unwrap();
        let (temp, insert) = block_on(db.read(|c| {
            Ok((
                rkind(&c.execute_batch("CREATE TEMP TABLE x(a); INSERT INTO x VALUES (1)")),
                rkind(&c.execute("INSERT INTO t VALUES (1)", [])),
            ))
        }))
        .unwrap();
        let rows = ints(&db, "SELECT a FROM t");
        eprintln!(
            "{mode:?}: temp table on the reader {temp}; INSERT on the reader {insert}; rows {rows:?}"
        );
        assert!(
            insert.starts_with("Err") && rows.is_empty(),
            "{mode:?}: a reader wrote the file: INSERT {insert}, rows {rows:?}"
        );
    }
}

//
// Severity: correctness of the data (rows answered `Ok` are dropped from a transaction that then commits `Ok`), in
// the session API only. REGRESSION: passes on c2bc1ce.
//
// What happens: in a session, `session_savepoint(id, Release(name))` that fails with the savepoint still there (here
// refused by an authorizer; an `interrupt()` or a progress handler that lands on it does the same) now also runs
// `ROLLBACK TO name`: the rows written since the savepoint are undone. The savepoint itself stays open. The caller
// was told only that the RELEASE failed; `end_session(id, true)` then answers `Ok` and commits the transaction
// WITHOUT rows whose `session_execute` was answered `Ok`.
//
// Expected: a `RELEASE` that fails changes nothing, as SQLite's does: the savepoint and its rows are still there, and
// the caller may release again, roll back, or commit. That is what rusqlite does for the same statements sent by
// hand (first block: it keeps [1, 2]), and what this crate does for the same statements sent as SQL on the thread
// (`execute("RELEASE a")`, third block: [1, 2]). `session_savepoint` is that hand-sent statement, not a guard.
//
// Cause: writer.rs:2655-2667 (`GkSqliteMsg::SessionSavepoint`): the undo that round 5 added for the ASYNC GUARD
// (`GkAsyncSavepoint::commit`, whose guard is consumed before the answer) is applied to every `Release` of every
// session, also one the application sent itself through the public `session_savepoint`.
//
// Suggested fix: let the guard ask for it: a separate action (`ReleaseOrUndo`, say) or a flag that only
// `GkAsyncSavepoint::commit` sends, and leave `GkSavepointAction::Release` a plain `RELEASE`. (For the guard, rusqlite
// does `ROLLBACK TO` and then `RELEASE` again; the writer does only the first.)
#[cfg(feature = "hooks")]
#[test]
fn a_release_sent_by_hand_in_a_session_that_fails_undoes_nothing() {
    use adaptif_gatotkaca_sqlite::GkSavepointAction;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};

    fn refuse_release(ctx: AuthContext<'_>) -> Authorization {
        match ctx.action {
            AuthAction::Savepoint {
                operation: TransactionOperation::Release,
                ..
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }
    }
    const NO_HOOK: Option<fn(AuthContext<'_>) -> Authorization> = None;

    // rusqlite, the statements sent by hand
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.authorizer(Some(refuse_release)).unwrap();
    conn.execute_batch(
        "BEGIN IMMEDIATE; INSERT INTO t VALUES (1); SAVEPOINT a; INSERT INTO t VALUES (2);",
    )
    .unwrap();
    assert!(conn.execute_batch("RELEASE a").is_err());
    conn.execute_batch("COMMIT").unwrap();
    let want: Vec<i64> = conn
        .prepare("SELECT id FROM t ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(want, [1, 2], "rusqlite: a refused RELEASE undoes nothing");

    // the crate's session
    let dir = tempfile::tempdir().unwrap();
    let db = GkSqliteDb::open(
        dir.path().join("f.db").to_str().unwrap(),
        GkSqliteConfig::default(),
    )
    .unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    db.authorizer(Some(refuse_release)).unwrap();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (1)", ())
        .unwrap();
    db.session_savepoint(session, GkSavepointAction::Savepoint("a".into()))
        .unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (2)", ())
        .unwrap();
    let told = db.session_savepoint(session, GkSavepointAction::Release("a".into()));
    assert!(told.is_err(), "the RELEASE was refused");
    db.end_session(session, true).unwrap();
    db.authorizer(NO_HOOK).unwrap();
    let in_session = ints(&db, "SELECT id FROM t ORDER BY id");

    // the crate, the same statements as SQL on the thread
    db.execute_batch("DELETE FROM t").unwrap();
    db.authorizer(Some(refuse_release)).unwrap();
    db.execute("BEGIN", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    db.execute("SAVEPOINT a", ()).unwrap();
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    assert!(db.execute("RELEASE a", ()).is_err());
    db.execute("COMMIT", ()).unwrap();
    db.authorizer(NO_HOOK).unwrap();
    let on_thread = ints(&db, "SELECT id FROM t ORDER BY id");

    eprintln!(
        "rusqlite keeps {want:?}; the session {in_session:?}; SQL on the thread {on_thread:?}"
    );
    assert_eq!(on_thread, want, "SQL on the thread");
    assert_eq!(
        in_session, want,
        "the session's commit was Ok, and a row whose insert was answered Ok is not in it"
    );
}

//
// Severity: rusqlite parity (a query that worked fails). REGRESSION: both tests pass on c2bc1ce.
//
// What happens: `remove_function(name, n)` of a function that was NEVER registered is no longer the no-op it is in
// SQLite and rusqlite. It now leaves a "removed" entry for (name, n) on every connection, which hides
//   (a) the application's own variadic function of that name: after `create g/-1`, `remove g/1`, `SELECT g(7)` is
//       `wrong number of arguments to function g()` on the writer and on every reader; rusqlite answers 20;
//   (b) with `n = -1`, SQLite's BUILT-IN of that name for every number of arguments: after
//       `remove_function("lower", -1)`, `SELECT lower('A')` fails everywhere; so would `max`, `min`, `substr`,
//       `coalesce`, `count`... rusqlite answers 'a'.
//
// Expected: as rusqlite (run below): removing what was never there changes nothing.
//
// Cause: connection_api.rs:857-866: the removal first registers a stub (`create_scalar_function(name, n_arg, ..)`,
// connection_api.rs:860) and then removes it, on every connection, whether or not the function ever existed. In
// SQLite deleting an existing function leaves an entry with no implementation that still wins the lookup
// (`sqlite3FindFunction`: an exact-arity entry beats a variadic one, and any entry found in the connection's own
// table stops the search before the built-ins); deleting one that does not exist is skipped ("Trying to delete a
// function that does not exist. This is a no-op"). The stub turns the second case into the first.
//
// Suggested fix: make the stub only where the writer had a registration of this key: `apply_keyed` knows whether
// the removal REPLACES a creation in the setup list (that is the case round 5 fixed); when it replaces nothing, or
// another removal that itself replaced nothing, replay a plain `remove_function`.
#[cfg(feature = "functions")]
mod removed_functions {
    use super::*;
    use rusqlite::functions::FunctionFlags;

    fn ask(conn: &Connection, sql: &str) -> Result<String, String> {
        conn.query_row(sql, [], |r| r.get::<_, rusqlite::types::Value>(0))
            .map(|v| format!("{v:?}"))
            .map_err(|e| e.to_string())
    }

    /// The answer of the writer, of a reader opened before the calls, and of one opened after.
    fn everywhere(db: &GkSqliteDb, sql: &'static str) -> [Result<String, String>; 3] {
        let on_writer = db.writer_connection(move |c| Ok(ask(c, sql))).unwrap();
        let old_reader = block_on(db.read(move |c| Ok(ask(c, sql)))).unwrap();
        let new_reader = thread::scope(|s| {
            s.spawn(|| block_on(db.read(move |c| Ok(ask(c, sql)))).unwrap())
                .join()
                .unwrap()
        });
        [on_writer, old_reader, new_reader]
    }

    fn open() -> (
        tempfile::TempDir,
        adaptif_gatotkaca_sqlite::GkArc<GkSqliteDb>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let db = GkSqliteDb::open(
            dir.path().join("f.db").to_str().unwrap(),
            GkSqliteConfig::default(),
        )
        .unwrap();
        // This thread's reader is open before the calls.
        db.query_row("SELECT 1", (), |r| r.get::<_, i64>(0))
            .unwrap();
        (dir, db)
    }

    #[test]
    fn removing_a_function_that_never_was_leaves_the_variadic_one_of_its_name() {
        let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
        const SQL: &str = "SELECT g(7)";
        let plain = Connection::open_in_memory().unwrap();
        plain
            .create_scalar_function("g", -1, flags, |_| Ok(20_i64))
            .unwrap();
        plain.remove_function("g", 1).unwrap();
        let want = ask(&plain, SQL);
        assert_eq!(want.as_deref(), Ok("Integer(20)"), "rusqlite");

        let (_dir, db) = open();
        db.create_scalar_function("g", -1, flags, |_| Ok(20_i64))
            .unwrap();
        db.remove_function("g", 1).unwrap();
        let got = everywhere(&db, SQL);
        eprintln!("rusqlite {want:?}; writer, old reader, new reader: {got:?}");
        assert!(
            got.iter().all(|g| g == &want),
            "{SQL}: rusqlite {want:?}; writer, old reader, new reader: {got:?}"
        );
    }

    #[test]
    fn removing_a_variadic_function_that_never_was_leaves_the_built_in() {
        const SQL: &str = "SELECT lower('A')";
        let plain = Connection::open_in_memory().unwrap();
        plain.remove_function("lower", -1).unwrap();
        let want = ask(&plain, SQL);
        assert_eq!(want.as_deref(), Ok("Text(\"a\")"), "rusqlite");

        let (_dir, db) = open();
        db.remove_function("lower", -1).unwrap();
        let got = everywhere(&db, SQL);
        eprintln!("rusqlite {want:?}; writer, old reader, new reader: {got:?}");
        assert!(
            got.iter().all(|g| g == &want),
            "{SQL}: rusqlite {want:?}; writer, old reader, new reader: {got:?}"
        );
    }
}

//
// Severity: goal 1 in spirit (`busy_timeout` is not the wait) and the round-5 fix undone for one thread; only with
// the `extra_check` feature (part of `modern-full` and of `--all-features`). REGRESSION: on c2bc1ce the first test's
// read answers `Timeout` after one `busy_timeout` (0.22 s measured).
//
// What happens, on a database with a rollback journal in a file, when a thread opens its reader while the file is
// locked (another process in a transaction; or this crate's own writer in a transaction large enough to spill,
// which holds the EXCLUSIVE lock until it commits):
//   (a) the read answers `Timeout` only after `busy_timeout` + 5 s + `busy_timeout`: 5.4 s with a `busy_timeout` of
//       200 ms (first test). The 5 s are rusqlite's default busy timeout, which nobody configured.
//   (b) if the lock is let go after those 5 s and before the last wait ends, the thread KEEPS a read-only reader
//       for good (second test: `is_readonly("main")` is true, where every reader of such a database is opened
//       read/write since round 5): that thread is back to failing reads with `SQLITE_READONLY_ROLLBACK` beside
//       rolled-back transactions, the bug round 5 fixed.
//   Without `extra_check` neither happens, but the wait before `Timeout` is still doubled (1.0 s for a
//   `busy_timeout` of 500 ms, 0.5 s on c2bc1ce): `PRAGMA journal_mode` waits once, the read again.
//
// Expected: one wait of `busy_timeout`, then `Timeout`; and a reader of a file-journal database that is read/write.
//
// Cause: reader.rs:640, `patient.pragma_update(None, "query_only", true)`, runs BEFORE the connection's busy
// timeout is set (`options.initialise`, reader.rs:644, does that). With `extra_check`, rusqlite's `pragma_update`
// first runs `SELECT 1 FROM pragma_pragma_list WHERE name = ?` to check the name, which has to read the schema,
// which waits for the lock with rusqlite's default 5000 ms handler and then fails; `.is_ok()` is false, so the
// read-only connection is kept, silently (the `&& let Ok(..)` chain has no else).
//
// Suggested fix: set `patient.busy_timeout(options.busy_timeout)` first and send the pragma as plain SQL
// (`execute_batch("PRAGMA query_only = ON")`, which reads nothing from the file); and when the read/write connection
// cannot be had, fail the open (the next read tries again) instead of keeping the read-only one.
#[cfg(feature = "extra_check")]
mod reader_opened_behind_a_lock {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn waits_busy_timeout_and_not_rusqlites_five_seconds() {
        const BUSY: Duration = Duration::from_millis(200);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.db");
        let db = GkSqliteDb::open(path.to_str().unwrap(), delete_config(BUSY)).unwrap();
        db.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
            .unwrap();
        // Another process in a transaction.
        let other = Connection::open(&path).unwrap();
        other.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let (first, waited) = thread::scope(|s| {
            s.spawn(|| {
                let start = Instant::now();
                let first = db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0));
                (first, start.elapsed())
            })
            .join()
            .unwrap()
        });
        other.execute_batch("ROLLBACK").unwrap();
        eprintln!("busy_timeout {BUSY:?}: {} after {waited:?}", kind(&first));
        assert!(matches!(first, Err(GkSqliteErrorEnum::Timeout)));
        // Generous: 15 times the timeout, on a machine that is not quiet. It waits 5.4 s.
        assert!(
            waited < Duration::from_secs(3),
            "a read behind a lock answered after {waited:?} with a busy_timeout of {BUSY:?}"
        );
    }

    #[test]
    fn is_not_left_read_only() {
        static FREED: AtomicBool = AtomicBool::new(false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.db");
        let db = GkSqliteDb::open(
            path.to_str().unwrap(),
            delete_config(Duration::from_secs(3)),
        )
        .unwrap();
        db.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
            .unwrap();
        let other = Connection::open(&path).unwrap();
        other.execute_batch("BEGIN EXCLUSIVE").unwrap();
        FREED.store(false, Ordering::SeqCst);
        let (first, waited, read_only, later) = thread::scope(|s| {
            let late = s.spawn(|| {
                let start = Instant::now();
                let first = db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0));
                let waited = start.elapsed();
                while !FREED.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
                let read_only = block_on(db.read(|c| Ok(c.is_readonly("main")?))).unwrap();
                (kind(&first), waited, read_only)
            });
            // The reader's open waits 3 s for `PRAGMA journal_mode`, 5 s in rusqlite's check of `query_only`, then
            // up to 3 s for its own pragmas: the lock is let go in the middle of that last wait (1.5 s to either
            // side).
            thread::sleep(Duration::from_millis(9500));
            other.execute_batch("ROLLBACK").unwrap();
            FREED.store(true, Ordering::SeqCst);
            let (first, waited, read_only) = late.join().unwrap();
            let later = s
                .spawn(|| block_on(db.read(|c| Ok(c.is_readonly("main")?))).unwrap())
                .join()
                .unwrap();
            (first, waited, read_only, later)
        });
        eprintln!(
            "first read {first} after {waited:?}; that thread's reader is read-only: {read_only}; a later thread's: {later}"
        );
        assert!(!later, "a reader opened with no lock held is read/write");
        assert!(
            !read_only,
            "the thread whose reader was opened behind the lock keeps a read-only reader"
        );
    }
}
