//! Transaction guards and what the writer answers at the edges: a guard in a thread-local destructor, a savepoint
//! guard whose commit fails, a transaction sent by hand, a URI with an access mode, `defer_foreign_keys` beside other
//! callers' writes, `execute` of a query that returns no row.

use adaptif_gatotkaca_sqlite::{
    GkArc, GkCallerId, GkSqlText, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqliteMsg,
    GkSqliteParams, GkSqliteWriteCommand, GkSqliteWriteOutcome, reply::reply_channel, rusqlite,
};
use std::{
    cell::RefCell,
    sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering},
    thread,
    time::Duration,
};

const FK_SCHEMA: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY);
    CREATE TABLE p(id INTEGER PRIMARY KEY);
    CREATE TABLE c(p REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);
    CREATE TABLE i(p REFERENCES p(id));";

fn open_in(dir: &tempfile::TempDir, name: &str, config: GkSqliteConfig) -> GkArc<GkSqliteDb> {
    GkSqliteDb::open(dir.path().join(name).to_str().unwrap(), config).unwrap()
}

fn ints(db: &GkSqliteDb, sql: &str) -> Vec<i64> {
    db.query_map(sql, (), |r| r.get(0)).unwrap()
}

fn kind<T>(r: &Result<T, GkSqliteErrorEnum>) -> String {
    match r {
        Ok(_) => "Ok".into(),
        Err(e) => format!("Err({e})"),
    }
}

/// Sends `batches` from this thread, each as one `execute_batch`, while the writer is busy: one producer, so they
/// reach the writer in this order and share one commit.
fn batches_in_one_commit(
    db: &GkSqliteDb,
    batches: &[&str],
) -> Vec<Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>> {
    static STARTED: AtomicBool = AtomicBool::new(false);
    STARTED.store(false, Ordering::SeqCst);
    thread::scope(|scope| {
        scope.spawn(move || {
            db.transaction(move |_| {
                STARTED.store(true, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(50));
                Ok(())
            })
            .unwrap();
        });
        while !STARTED.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        let sender = db.writer_sender();
        let caller = GkCallerId::current();
        let replies: Vec<_> = batches
            .iter()
            .map(|sql| {
                let (reply, answer) = reply_channel();
                let cmd = GkSqliteWriteCommand::ExecuteBatch {
                    sql: GkSqlText::from_copy(sql),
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

mod late_guard {
    use super::*;

    pub static DONE: AtomicU32 = AtomicU32::new(0);
    pub static BEGUN: AtomicI64 = AtomicI64::new(-1);
    pub static WROTE: AtomicI64 = AtomicI64::new(-1);

    /// When its thread exits: opens a transaction guard, writes in it, and drops the guard (a rollback).
    pub struct Late(pub RefCell<Option<GkArc<GkSqliteDb>>>);

    impl Drop for Late {
        fn drop(&mut self) {
            if let Some(db) = self.0.borrow_mut().take() {
                match db.unchecked_transaction() {
                    Ok(tx) => {
                        BEGUN.store(1, Ordering::SeqCst);
                        // Let the writer find its queue empty, as it does between any two awaited statements.
                        thread::sleep(Duration::from_millis(50));
                        let wrote = tx.execute("INSERT INTO t VALUES (2)", ());
                        WROTE.store(i64::from(wrote.is_ok()), Ordering::SeqCst);
                        // Dropped: DropBehavior::Rollback.
                        drop(tx);
                    }
                    Err(_) => BEGUN.store(0, Ordering::SeqCst),
                }
            }
            DONE.store(1, Ordering::SeqCst);
        }
    }

    thread_local! {
        pub static LATE: Late = const { Late(RefCell::new(None)) };
    }
}

/// Was a bug (data correctness). In a thread-local destructor, `unchecked_transaction()` (or `execute("BEGIN")`) answers `Ok`,
/// but `hold_for` has rolled the transaction back at once because the thread has no slot any more.
/// The thread is told nothing. Its next statement is answered `Ok` too, runs in autocommit and is COMMITTED alone
/// (`departed` is cleared as soon as the queue is found empty, writer.rs:2404; and even while it is remembered the
/// BEGIN itself was answered Ok). Dropping the guard, which is a rollback, keeps the row.
/// Expected: either the BEGIN is refused (an error), or the row written "inside" the guard is not kept after the
/// rollback, as with rusqlite's `Transaction` dropped.
#[test]
fn a_guard_in_a_thread_local_destructor_keeps_nothing_it_rolled_back() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "late_guard.db", GkSqliteConfig::default());
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    thread::scope(|s| {
        s.spawn(|| {
            // Made before the thread first uses the database, so destroyed after the crate's own thread-locals.
            late_guard::LATE.with(|late| *late.0.borrow_mut() = Some(db.clone()));
            db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        });
    });
    while late_guard::DONE.load(Ordering::SeqCst) == 0 {
        thread::sleep(Duration::from_millis(1));
    }
    let begun = late_guard::BEGUN.load(Ordering::SeqCst);
    let wrote = late_guard::WROTE.load(Ordering::SeqCst);
    let rows = ints(&db, "SELECT a FROM t ORDER BY a");
    // Either the guard was refused, or the write in it was refused, or the rollback undid it.
    assert!(
        begun == 0 || wrote == 0 || rows == [1],
        "the guard was given (begun={begun}), its INSERT was Ok (wrote={wrote}), the guard was dropped (rollback), \
         and the row is kept: {rows:?}"
    );
}

/// Was a bug (data correctness). A savepoint guard on its own (`db.savepoint()`, rusqlite's `Connection::savepoint`) whose
/// `commit()` fails at the COMMIT (a deferred foreign key left broken) leaves its transaction OPEN after the guard is
/// gone. `GkSavepoint::release` sends `RELEASE name` and then `COMMIT`; the RELEASE works, the
/// COMMIT fails, and the drop that follows runs `undo`, whose `ROLLBACK TO name; ROLLBACK`
/// stops at `ROLLBACK TO` because the savepoint is released already: the `ROLLBACK` is never sent.
///
/// rusqlite: `commit()` fails, the drop rolls back to the savepoint and releases it, the connection is back in
/// autocommit, and the next statements are committed as they run.
/// The crate: the thread still holds the transaction (and the writer). Its next writes are answered `Ok` but are
/// inside a transaction that can never commit (the broken key is still in it); they are lost when it is rolled back
/// (idle limit, 15 s by default), and every other thread's writes wait and time out meanwhile.
#[test]
fn a_savepoint_guard_whose_commit_fails_leaves_no_transaction_open() {
    // rusqlite.
    let mut plain = rusqlite::Connection::open_in_memory().unwrap();
    plain.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    plain.execute_batch(FK_SCHEMA).unwrap();
    let sp = plain.savepoint().unwrap();
    sp.execute("INSERT INTO c VALUES (7)", []).unwrap();
    assert!(sp.commit().is_err());
    assert!(plain.is_autocommit(), "rusqlite: back in autocommit");
    plain.execute("INSERT INTO t VALUES (1)", []).unwrap();
    assert!(plain.is_autocommit());

    // The crate.
    let dir = tempfile::tempdir().unwrap();
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .idle_transaction_timeout(Duration::from_millis(1500))
        .build()
        .unwrap();
    let db = open_in(&dir, "sp_commit.db", config);
    db.execute_batch(FK_SCHEMA).unwrap();
    let sp = db.savepoint().unwrap();
    sp.execute("INSERT INTO c VALUES (7)", ()).unwrap();
    let committed = sp.commit();
    assert!(committed.is_err(), "the deferred key fails the commit");
    let still_held = db.in_transaction();
    // Acknowledged, as a statement in autocommit.
    let wrote = db.execute("INSERT INTO t VALUES (1)", ());
    let other = thread::scope(|s| {
        s.spawn(|| db.execute("INSERT INTO t VALUES (2)", ()).map(|o| o.rows))
            .join()
            .unwrap()
    });
    // Past the idle limit: what was open is rolled back.
    thread::sleep(Duration::from_millis(2000));
    let _ = db.execute("ROLLBACK", ());
    let kept = ints(&db, "SELECT id FROM t ORDER BY id");
    assert!(
        !still_held && other.is_ok() && kept == [1, 2],
        "after the failed commit and the drop of the guard: in_transaction={still_held}; the thread's next INSERT was \
         answered {} ; another thread's INSERT was answered {}; rows kept in the end: {kept:?} (rusqlite: [1, 2])",
        kind(&wrote),
        kind(&other),
    );
}

/// The same defect through `finish()` with `DropBehavior::Commit`: rusqlite answers `Ok` (commit failed, so it rolled
/// back and released), the crate answers `no such savepoint` and leaves the transaction open.
#[test]
fn a_savepoint_guard_that_finishes_by_a_failed_commit_leaves_no_transaction_open() {
    use rusqlite::DropBehavior;
    let mut plain = rusqlite::Connection::open_in_memory().unwrap();
    plain.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    plain.execute_batch(FK_SCHEMA).unwrap();
    let mut sp = plain.savepoint().unwrap();
    sp.set_drop_behavior(DropBehavior::Commit);
    sp.execute("INSERT INTO c VALUES (7)", []).unwrap();
    let expected = sp.finish();
    assert!(expected.is_ok() && plain.is_autocommit());

    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "sp_finish.db", GkSqliteConfig::default());
    db.execute_batch(FK_SCHEMA).unwrap();
    let mut sp = db.savepoint().unwrap();
    sp.set_drop_behavior(DropBehavior::Commit);
    sp.execute("INSERT INTO c VALUES (7)", ()).unwrap();
    let finished = sp.finish();
    let held = db.in_transaction();
    let _ = db.execute("ROLLBACK", ());
    assert!(
        finished.is_ok() && !held,
        "finish() answered {} and in_transaction={held}; rusqlite answers Ok and is back in autocommit",
        kind(&finished)
    );
}

/// Was a bug (data correctness, through the public `writer_sender()`). A thread that has no slot of the database (it never
/// called a method of it) sends `BEGIN`, `INSERT`, `ROLLBACK` as messages with its own `GkCallerId`, waiting for each
/// answer. Since f20c79b `hold_for` takes "no open slot" for "the thread has exited": the BEGIN is
/// answered `Ok` and rolled back at once, the INSERT is answered `Ok` and committed on its own, and the ROLLBACK
/// cannot undo it. Before f20c79b such a thread held its transaction (`release` still documents that case:
/// "a thread this database has no slot of (a message built by hand)", writer.rs:1829).
#[test]
fn a_transaction_sent_by_hand_from_a_thread_without_a_slot_is_refused_not_half_kept() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "byhand.db", GkSqliteConfig::default());
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    let answers = thread::scope(|s| {
        s.spawn(|| {
            let sender = db.writer_sender();
            let caller = GkCallerId::current();
            ["BEGIN", "INSERT INTO t VALUES (1)", "ROLLBACK"].map(|sql| {
                let (reply, answer) = reply_channel();
                let cmd = GkSqliteWriteCommand::Execute {
                    sql: GkSqlText::from_copy(sql),
                    params: GkSqliteParams::new(),
                };
                assert!(
                    sender
                        .send(GkSqliteMsg::Write { caller, cmd, reply })
                        .is_ok()
                );
                let answer = answer.wait().expect("the writer answers");
                // The writer finds its queue empty, as between any two statements that are waited for.
                thread::sleep(Duration::from_millis(20));
                kind(&answer)
            })
        })
        .join()
        .unwrap()
    });
    let kept = ints(&db, "SELECT a FROM t");
    assert!(
        answers[0] != "Ok" || kept.is_empty(),
        "BEGIN, INSERT, ROLLBACK were answered {answers:?}, and the row is kept: {kept:?}"
    );
}

/// Was a bug. `file:x.db?mode=rwc` (and `mode=rw` of a file that exists) opens, and then every statement the thread's reader
/// is asked about fails with `access mode not allowed: rwc`: the readers open the same URI with
/// `SQLITE_OPEN_READ_ONLY`, and SQLite refuses a URI `mode` that asks for more than the flags give.
/// rusqlite opens the file and works. Expected: the database works (the readers' URI asks for `mode=ro`), or `open`
/// refuses the URI.
#[test]
fn a_uri_with_mode_rwc_opens_a_database_that_works() {
    let dir = tempfile::tempdir().unwrap();
    for mode in ["rwc", "rw"] {
        let file = dir.path().join(format!("{mode}.db"));
        let uri = format!("file:{}?mode={mode}", file.to_str().unwrap());
        // rusqlite, with the flags the writer uses.
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
            | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
            | rusqlite::OpenFlags::SQLITE_OPEN_URI;
        // `rw` needs the file to be there.
        rusqlite::Connection::open(&file)
            .unwrap()
            .execute_batch("CREATE TABLE seed(a)")
            .unwrap();
        let plain = rusqlite::Connection::open_with_flags(&uri, flags).unwrap();
        plain
            .execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1)")
            .unwrap();
        let expected: i64 = plain
            .query_row("SELECT a FROM t", [], |r| r.get(0))
            .unwrap();
        assert_eq!(expected, 1);
        plain.execute_batch("DROP TABLE t").unwrap();
        drop(plain);

        let db = match GkSqliteDb::open(&uri, GkSqliteConfig::default()) {
            // Refused with an error: acceptable.
            Err(_) => continue,
            Ok(db) => db,
        };
        let created = db.execute("CREATE TABLE t(a)", ());
        let wrote = db.execute("INSERT INTO t VALUES (1)", ());
        let read = db.query_row("SELECT a FROM t", (), |r| r.get::<_, i64>(0));
        assert!(
            created.is_ok() && wrote.is_ok() && matches!(read, Ok(1)),
            "mode={mode}: open is Ok, then CREATE TABLE: {}, INSERT: {}, SELECT: {}",
            kind(&created),
            kind(&wrote),
            kind(&read)
        );
    }
}

/// Was a bug (answers depend on another caller's write; parity). `PRAGMA defer_foreign_keys = ON` set by one write of a
/// shared commit stays on for every write that joins the same commit after it (the batch is one transaction:
/// `join_batch`, writer.rs:1152; the pragma lasts until its COMMIT). A later write, of any caller, that breaks an
/// IMMEDIATE foreign key and mends it in a later statement is then answered `Ok` and kept; alone, on the crate and on
/// rusqlite, it fails at the statement that breaks the key. The check added in f20c79b (`breaks_a_deferred_key`,
/// writer.rs:1597) only looks at the end of each write.
#[test]
fn defer_foreign_keys_of_one_write_does_not_reach_the_writes_queued_behind_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "leak.db", GkSqliteConfig::default());
    db.execute_batch(FK_SCHEMA).unwrap();
    let second = "INSERT INTO i VALUES (4); INSERT INTO p VALUES (4)";

    // Alone: the immediate key fails the first statement, on the crate too.
    let alone = db.execute_batch(second);
    assert!(alone.is_err(), "alone it fails: {}", kind(&alone));

    // Behind a write that sets the pragma for itself, in one shared commit.
    let answers = batches_in_one_commit(
        &db,
        &[
            "PRAGMA defer_foreign_keys = ON; INSERT INTO t VALUES (1)",
            second,
        ],
    );
    let kept = ints(&db, "SELECT p FROM i");
    assert!(
        answers[1].is_err() && kept.is_empty(),
        "behind another write's `PRAGMA defer_foreign_keys = ON` it was answered {} and kept {kept:?}",
        kind(&answers[1])
    );
}

/// Parity. `execute` of a SELECT that returns no row: rusqlite answers `Ok` (without its `extra_check` feature), and so
/// does the crate, on a reader and on the writer (inside the thread's transaction). (With `extra_check`, rusqlite
/// refuses it everywhere, and so does the crate: the test is for builds without it.)
#[cfg(not(feature = "extra_check"))]
#[test]
fn execute_of_a_select_with_no_row_answers_alike_in_and_out_of_a_transaction() {
    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain.execute_batch(FK_SCHEMA).unwrap();
    let sql = "SELECT id FROM t WHERE id = 12345";
    let expected = plain.execute(sql, []).is_ok();
    plain.execute_batch("BEGIN").unwrap();
    let expected_inside = plain.execute(sql, []).is_ok();
    plain.execute_batch("ROLLBACK").unwrap();

    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "norow.db", GkSqliteConfig::default());
    db.execute_batch(FK_SCHEMA).unwrap();
    let outside = db.execute(sql, ()).is_ok();
    db.execute_batch("BEGIN").unwrap();
    let inside = db.execute(sql, ()).is_ok();
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        (outside, inside),
        (expected, expected_inside),
        "(outside a transaction, inside one) is Ok; rusqlite: ({expected}, {expected_inside})"
    );
}
