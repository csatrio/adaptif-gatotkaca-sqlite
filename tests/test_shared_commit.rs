//! What the writer owes a caller whose write shares a commit, or whose thread has gone: each is answered as on a
//! connection of its own, and no transaction is held for a thread that cannot end it.

use adaptif_gatotkaca_sqlite::{
    GkArc, GkCallerId, GkPanicError, GkSqlText, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum,
    GkSqliteMsg, GkSqliteParams, GkSqliteWriteCommand, GkSqliteWriteOutcome, reply::reply_channel,
    rusqlite,
};
use rusqlite::Connection;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

fn open() -> (TempDir, GkArc<GkSqliteDb>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hunt.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    (dir, db)
}

fn count(db: &GkSqliteDb, sql: &str) -> i64 {
    db.query_row(sql, (), |r| r.get(0)).unwrap()
}

/// Keeps the writer thread busy for `millis`, so that what is sent meanwhile is queued, and then shares one commit.
fn stall<'s>(scope: &'s thread::Scope<'s, '_>, db: &'s GkSqliteDb, millis: u64) {
    static STARTED: AtomicBool = AtomicBool::new(false);
    STARTED.store(false, Ordering::SeqCst);
    scope.spawn(move || {
        db.transaction(move |_| {
            STARTED.store(true, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(millis));
            Ok(())
        })
        .unwrap();
    });
    while !STARTED.load(Ordering::SeqCst) {
        thread::yield_now();
    }
}

/// Sends `statements` from this thread while the writer is busy, each as one `execute`, and returns their answers:
/// one producer, so they reach the writer in this order and share one commit.
fn in_one_batch(
    db: &GkSqliteDb,
    statements: &[&str],
) -> Vec<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>> {
    thread::scope(|scope| {
        stall(scope, db, 50);
        let sender = db.writer_sender();
        let caller = GkCallerId::current();
        let replies: Vec<_> = statements
            .iter()
            .map(|sql| {
                let (reply, answer) = reply_channel();
                let cmd = GkSqliteWriteCommand::Execute {
                    sql: GkSqlText::from_copy(sql),
                    params: GkSqliteParams::new(),
                };
                let sent = sender.send(GkSqliteMsg::Write { caller, cmd, reply });
                assert!(sent.is_ok(), "the writer takes the message");
                answer
            })
            .collect();
        replies
            .into_iter()
            .map(|answer| answer.wait().expect("the writer answers"))
            .collect()
    })
}

/// `INSERT INTO child` with no parent, on a `DEFERRABLE INITIALLY DEFERRED` key, fails alone, as on a rusqlite
/// connection in autocommit mode. It fails too when a write queued behind it inserts the parent before the shared
/// commit: the write gets a commit of its own as soon as it leaves the key broken.
#[test]
fn a_deferred_foreign_key_is_not_judged_by_what_shares_the_commit() {
    let (_dir, db) = open();
    db.execute_batch(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(id INTEGER PRIMARY KEY,
                            parent REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();

    // What rusqlite does with the same two statements, one connection in autocommit mode.
    let plain = Connection::open_in_memory().unwrap();
    plain
        .execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(id INTEGER PRIMARY KEY,
                                parent REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
        )
        .unwrap();
    assert!(
        plain
            .execute("INSERT INTO child VALUES (1, 10)", [])
            .is_err()
    );
    plain.execute("INSERT INTO parent VALUES (10)", []).unwrap();

    // Alone, the crate agrees with rusqlite.
    assert!(db.execute("INSERT INTO child VALUES (1, 10)", ()).is_err());

    // Sharing a commit with the parent's insert, it does not.
    let answers = in_one_batch(
        &db,
        &[
            "INSERT INTO child VALUES (2, 20)",
            "INSERT INTO parent VALUES (20)",
        ],
    );
    let kept = count(&db, "SELECT count(*) FROM child WHERE id = 2");
    assert!(
        answers[0].is_err() && kept == 0,
        "the child's insert was answered {:?} and {kept} row kept; alone, and on rusqlite, it fails",
        answers[0]
    );
}

/// A thread sends `BEGIN` without waiting for the answer and exits before the writer runs it. The transaction is
/// rolled back at once, as that of a thread that exits after its `BEGIN` ran: it does not hold the writer until the
/// idle limit.
#[test]
fn a_begin_from_a_thread_that_exited_does_not_hold_the_writer() {
    let (_dir, db) = open();
    db.execute_batch("CREATE TABLE t(x)").unwrap();
    thread::scope(|scope| {
        // The writer is busy while the thread sends and exits: it runs the BEGIN afterwards.
        stall(scope, &db, 60);
        let db = &db;
        scope
            .spawn(move || drop(db.execute_async("BEGIN", ())))
            .join()
            .unwrap();
    });
    let started = Instant::now();
    let mut answer = db.execute("INSERT INTO t VALUES (1)", ());
    // Well beyond the 10 ms in which an exited holder is noticed.
    while answer.is_err() && started.elapsed() < Duration::from_secs(2) {
        thread::sleep(Duration::from_millis(20));
        answer = db.execute("INSERT INTO t VALUES (1)", ());
    }
    assert!(
        answer.is_ok(),
        "2 s after the thread exited, a write is still answered {answer:?}: its transaction holds the writer"
    );
}

/// The writes that share the batch with one that breaks a deferred key are kept, each once: they run again alone.
#[test]
fn the_writes_beside_one_that_breaks_a_deferred_key_are_kept_once() {
    let (_dir, db) = open();
    db.execute_batch(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(id INTEGER PRIMARY KEY,
                            parent REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    let answers = in_one_batch(
        &db,
        &[
            "INSERT INTO parent VALUES (1)",
            "INSERT INTO child VALUES (1, 1)",
            "INSERT INTO child VALUES (2, 20)",
            "INSERT INTO parent VALUES (20)",
            "INSERT INTO child VALUES (3, 20)",
        ],
    );
    let failed: Vec<bool> = answers.iter().map(Result::is_err).collect();
    assert_eq!(failed, [false, false, true, false, false], "{answers:?}");
    assert_eq!(count(&db, "SELECT count(*) FROM parent"), 2);
    assert_eq!(count(&db, "SELECT sum(id * id) FROM child"), 10);
}

/// A database whose table `t` has a column named by the bytes `FF 61 61 61`: not UTF-8. A file written by another
/// program can hold one; here the schema text is patched.
fn open_with_a_column_name_that_is_not_utf8() -> (TempDir, GkArc<GkSqliteDb>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hunt.db");
    {
        let plain = Connection::open(&path).unwrap();
        // `CREATE TABLE t(<FF>aaa)`.
        plain
            .execute_batch(
                "PRAGMA journal_mode = WAL;
                 CREATE TABLE t(aaaa);
                 CREATE TABLE other(x);
                 PRAGMA writable_schema = ON;
                 UPDATE sqlite_schema SET sql = CAST(x'435245415445205441424c45207428ff61616129' AS TEXT)
                     WHERE name = 't';
                 PRAGMA writable_schema = OFF;",
            )
            .unwrap();
    }
    // rusqlite reads and writes the table: only asking for the column's name panics there.
    let plain = Connection::open(&path).unwrap();
    plain.execute("INSERT INTO t VALUES (1)", []).unwrap();
    let read: i64 = plain
        .query_row("SELECT * FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(read, 1);
    drop(plain);
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    (dir, db)
}

/// A query the writer answers (here inside the thread's own transaction) on a table with such a column is the error of
/// that call: rusqlite's panic on the name does not unwind through the writer and cost the caller its transaction.
#[test]
fn a_column_name_that_is_not_utf8_costs_only_its_call() {
    let (_dir, db) = open_with_a_column_name_that_is_not_utf8();
    db.execute("BEGIN", ()).unwrap();
    db.execute("INSERT INTO other VALUES (1)", ()).unwrap();
    let in_transaction = db.query_row("SELECT * FROM t LIMIT 1", (), |r| r.get::<_, i64>(0));
    assert!(
        matches!(
            in_transaction,
            Err(GkSqliteErrorEnum::SqliteError(
                rusqlite::Error::InvalidColumnName(_)
            ))
        ),
        "{in_transaction:?}"
    );
    assert!(!matches!(
        in_transaction,
        Err(GkSqliteErrorEnum::Panic(GkPanicError::WRITER))
    ));
    db.execute("INSERT INTO other VALUES (2)", ()).unwrap();
    db.execute("COMMIT", ()).unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM other"), 2);
}
