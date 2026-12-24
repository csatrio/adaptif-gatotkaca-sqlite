//! Reads beside rolled-back transactions on a rollback journal; a closure or an async savepoint whose release fails;
//! pragma helpers given something that is no name.

use adaptif_gatotkaca_sqlite::{
    GkArc, GkSqliteConfig, GkSqliteDb, GkSqlitePragmas, pragma::GkJournalMode, rusqlite,
};
use rusqlite::Connection;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

fn open_with(config: GkSqliteConfig) -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let dir = tempfile::tempdir().unwrap();
    let db = GkSqliteDb::open(dir.path().join("f.db").to_str().unwrap(), config).unwrap();
    (dir, db)
}

// ==== Bug 1 ====

/// A transaction that is rolled back: the one thing a writer can do to its journal while a reader holds its lock.
const UNDONE: &str = "BEGIN IMMEDIATE; INSERT INTO t(n) VALUES (1); ROLLBACK;";
const READERS: usize = 8;
const SECONDS: u64 = 8;

/// The race with plain rusqlite, to show whose behaviour it is: readers on connections opened read/write (with
/// `query_only`, so that they cannot write) beside connections whose transactions are rolled back. Returns the errors
/// the readers met. (With `SQLITE_OPEN_READ_ONLY` readers, which is what the crate opens, the same loop returned
/// "attempt to write a readonly database" in each of three runs, and none in 30 s with read/write readers.)
fn rusqlite_read_write_readers_beside_rollbacks(seconds: u64) -> Vec<String> {
    static DONE: AtomicBool = AtomicBool::new(false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.db");
    let setup = Connection::open(&path).unwrap();
    setup
        .execute_batch(
            "PRAGMA journal_mode = DELETE; CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)",
        )
        .unwrap();
    drop(setup);
    DONE.store(false, Ordering::Relaxed);
    thread::scope(|s| {
        for _ in 0..2 {
            let path = path.clone();
            s.spawn(move || {
                let writer = Connection::open(&path).unwrap();
                writer.busy_timeout(Duration::from_secs(60)).unwrap();
                while !DONE.load(Ordering::Relaxed) {
                    writer.execute_batch(UNDONE).unwrap();
                }
            });
        }
        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let path = path.clone();
                s.spawn(move || {
                    let reader = Connection::open(&path).unwrap();
                    reader.busy_timeout(Duration::from_secs(60)).unwrap();
                    reader.execute_batch("PRAGMA query_only = ON").unwrap();
                    let deadline = Instant::now() + Duration::from_secs(seconds);
                    while Instant::now() < deadline && !DONE.load(Ordering::Relaxed) {
                        let read =
                            reader.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0));
                        if let Err(e) = read {
                            DONE.store(true, Ordering::Relaxed);
                            return Some(e.to_string());
                        }
                    }
                    None
                })
            })
            .collect();
        let refused = readers
            .into_iter()
            .filter_map(|r| r.join().unwrap())
            .collect();
        DONE.store(true, Ordering::Relaxed);
        refused
    })
}

/// BUG 1. Severity: a read fails that should wait (goal 1 in spirit: the caller meets the readers' and the writer's
/// fight over the file; in the letter it is parity with a rusqlite connection, which waits).
///
/// What happens: on a file database with a rollback journal (`journal_mode = DELETE`), a plain read beside other
/// threads whose transactions are rolled back fails with `SQLITE_READONLY_ROLLBACK` (extended code 776), "attempt to
/// write a readonly database". Nothing is wrong with the file, and the read does not wait. Seen in the workload in
/// cfg=delete_journal with 8 threads (about one cell in four; 4 reads in one run of 12 such cells); here in every
/// run, within seconds (4 of 4).
///
/// Expected: the read waits and answers (README: "Without WAL, readers and the writer take turns: a read waits for
/// the write, transaction or session in progress, up to `busy_timeout`"), as rusqlite's connection does (first
/// assertion).
///
/// Cause: readers are opened `SQLITE_OPEN_READ_ONLY`. SQLite's look for a hot journal
/// (`hasHotJournal`, pager.c) is racy on purpose: holding its SHARED lock, the reader sees the writer's journal file,
/// then finds no RESERVED lock (the transaction was rolled back meanwhile, which needs no lock the reader blocks),
/// then reads the first byte of the journal of the writer's *next* transaction, and calls the journal hot. A
/// read/write connection then asks for the EXCLUSIVE lock, gets `SQLITE_BUSY`, and is sent round again by its busy
/// handler, to find nothing hot. A read-only one is failed on the spot (`if( pPager->readOnly ){ rc =
/// SQLITE_READONLY_ROLLBACK; }`), and that code is not a busy code, so nothing retries. A COMMIT cannot do this (it
/// needs the lock the reader holds); a ROLLBACK can, and so can a thread's own `ROLLBACK`, a guard that drops, a
/// session that is rolled back, a `transaction` closure that returns `Err`.
///
/// Fix: on a database that is not in WAL mode, open the readers read/write (they have `query_only`, and `mode=ro`
/// only where the application's URI asked for it), or treat `SQLITE_READONLY_ROLLBACK` as busy and wait it out.
#[test]
fn a_read_beside_rolled_back_transactions_on_a_rollback_journal_is_not_refused() {
    let reference = rusqlite_read_write_readers_beside_rollbacks(2);
    assert!(
        reference.is_empty(),
        "a read/write rusqlite reader was refused: {reference:?}"
    );

    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_secs(60))
        .writer_pragmas(GkSqlitePragmas::writer_default().with_journal_mode(GkJournalMode::Delete))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    static DONE: AtomicBool = AtomicBool::new(false);
    DONE.store(false, Ordering::Relaxed);
    let refused = thread::scope(|s| {
        for _ in 0..2 {
            let writer = db.clone();
            s.spawn(move || {
                while !DONE.load(Ordering::Relaxed) {
                    writer.execute_batch(UNDONE).unwrap();
                }
            });
        }
        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let db = db.clone();
                s.spawn(move || {
                    let deadline = Instant::now() + Duration::from_secs(SECONDS);
                    while Instant::now() < deadline && !DONE.load(Ordering::Relaxed) {
                        let read =
                            db.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0));
                        if let Err(e) = read {
                            DONE.store(true, Ordering::Relaxed);
                            return Some(e);
                        }
                    }
                    None
                })
            })
            .collect();
        let refused: Vec<_> = readers
            .into_iter()
            .filter_map(|r| r.join().unwrap())
            .collect();
        DONE.store(true, Ordering::Relaxed);
        refused
    });
    assert!(refused.is_empty(), "a read was refused: {refused:?}");
}

// ==== Bug 2 ====

// ==== Bug 3 ====

#[cfg(feature = "hooks")]
mod release_refused {
    use super::*;
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    use std::{
        future::Future,
        pin::pin,
        sync::Arc,
        task::{Context, Poll, Wake, Waker},
    };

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
            // BRANCH: finished, or park until woken (bounded)
            if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
                return v;
            }
            assert!(Instant::now() < deadline, "future did not finish");
            thread::park_timeout(Duration::from_millis(20));
        }
    }

    /// Refuses the `RELEASE` of a savepoint: a stand-in, which fails every time, for what makes a `RELEASE` fail now
    /// and then: an `interrupt()` that lands on it (`get_interrupt_handle`), which is how the workload met it
    /// (cfg=chaos_interrupt with `HUNT_BUG3=1`: 4 of about 500 cells failed, seeds 204, 215, 303 and 209, not the same
    /// ones each run since the interrupts are timed; in seed 209 the row answered "interrupted" and found in the file
    /// after the thread's COMMIT was written by a closure, `how = held_closure`. Without closures in a held
    /// transaction, 180 cells and 8672 interrupted answers ran clean).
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

    fn ids(db: &GkSqliteDb) -> Vec<i64> {
        db.query_map("SELECT id FROM t ORDER BY id", (), |r| r.get(0))
            .unwrap()
    }

    /// What rusqlite does: a `Savepoint` whose `commit()` fails is rolled back when it drops, so nothing of it is in
    /// what the transaction then commits.
    fn rusqlite_keeps() -> Vec<i64> {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.authorizer(Some(refuse_release)).unwrap();
        let mut tx = conn.transaction().unwrap();
        tx.execute("INSERT INTO t VALUES (1)", []).unwrap();
        {
            let sp = tx.savepoint().unwrap();
            sp.execute("INSERT INTO t VALUES (2)", []).unwrap();
            assert!(sp.commit().is_err(), "the RELEASE was refused");
        }
        tx.commit().unwrap();
        conn.prepare("SELECT id FROM t ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// BUG 3. Severity: correctness of the data: a write the caller was told failed is kept, where rusqlite keeps
    /// nothing.
    ///
    /// What happens: inside the thread's own transaction (`BEGIN`, or a `GkTransaction` guard), a `transaction`
    /// closure returns `Ok` and the `RELEASE` of its savepoint fails. The caller is answered with that error, and the
    /// closure's writes stay in the transaction: the thread's `COMMIT` commits them.
    ///
    /// Expected: an error from `transaction` means nothing of the closure was kept (RUSQLITE_PARITY: "Inside your own
    /// `BEGIN` the closure is rusqlite's `savepoint()`, and ends and fails as a `Savepoint` does", and "Leave `COMMIT`
    /// and `ROLLBACK` to the crate, and an error means nothing was kept"). rusqlite keeps row 1 alone (first
    /// assertion).
    ///
    /// Cause: `run_in_savepoint`: after a closure that returned `Ok`, `sp_release` is the last thing
    /// done; `run_held` hands its error to the caller| Ok(released?))`) with the
    /// savepoint still open and nothing rolled back to.
    ///
    /// Fix: when the release fails and the transaction is still open, `ROLLBACK TO _gk_writer` (and try the release
    /// again), as a `Savepoint` that drops after a failed `commit()` does; if that fails too, roll the holder's
    /// transaction back rather than keep a write reported as failed (as `sp_rollback` already does for a batch).
    #[test]
    fn a_closure_in_the_threads_transaction_answered_with_an_error_keeps_nothing() {
        assert_eq!(rusqlite_keeps(), [1]);

        let (_dir, db) = open_with(GkSqliteConfig::default());
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        db.authorizer(Some(refuse_release)).unwrap();
        db.execute("BEGIN", ()).unwrap();
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        let told = db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (2)", [])?));
        assert!(told.is_err(), "the RELEASE was refused: {told:?}");
        db.execute("COMMIT", ()).unwrap();
        db.authorizer(NO_HOOK).unwrap();
        assert_eq!(
            ids(&db),
            [1],
            "the closure was answered with an error, and its row was committed"
        );
    }

    /// BUG 3, its second place. Severity: the same kept write; here the caller holds a guard that mirrors rusqlite's
    /// `Savepoint`.
    ///
    /// What happens: `GkAsyncSavepoint::commit()` whose `RELEASE` fails answers the error and leaves the savepoint
    /// open with its writes, which the transaction's `commit()` then commits.
    ///
    /// Expected: as rusqlite's `Savepoint` (first assertion) and the crate's own synchronous `GkSavepoint` (second):
    /// a savepoint whose commit fails is rolled back.
    ///
    /// Cause: async_transaction.rs:375 (`GkAsyncSavepoint::commit`): `self.done = true` is set before the `RELEASE`
    /// is sent, so the guard's `Drop` does nothing and a failed release is followed by no `ROLLBACK TO`.
    ///
    /// Fix: have the writer undo the savepoint when a `Release` sent for a guard fails (the session is the writer's:
    /// one message that releases, or rolls back to and releases on failure), since the guard is gone by then.
    #[test]
    fn an_async_savepoint_whose_commit_fails_keeps_nothing() {
        assert_eq!(rusqlite_keeps(), [1]);

        let (_dir, db) = open_with(GkSqliteConfig::default());
        db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
            .unwrap();
        db.authorizer(Some(refuse_release)).unwrap();
        // The synchronous guard: as rusqlite.
        let mut tx = db.unchecked_transaction().unwrap();
        tx.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        {
            let sp = tx.savepoint().unwrap();
            sp.execute("INSERT INTO t VALUES (2)", ()).unwrap();
            assert!(sp.commit().is_err());
        }
        tx.commit().unwrap();
        assert_eq!(ids(&db), [1], "the synchronous savepoint guard");

        let mut tx = block_on(db.transaction_async()).unwrap();
        block_on(tx.execute("INSERT INTO t VALUES (3)", ())).unwrap();
        {
            let mut sp = block_on(tx.savepoint()).unwrap();
            block_on(sp.execute("INSERT INTO t VALUES (4)", ())).unwrap();
            let told = block_on(sp.commit());
            assert!(told.is_err(), "the RELEASE was refused: {told:?}");
        }
        block_on(tx.commit()).unwrap();
        db.authorizer(NO_HOOK).unwrap();
        assert_eq!(
            ids(&db),
            [1, 3],
            "the async savepoint's commit was answered with an error, and its row was committed"
        );
    }
}

// ==== Parity ====

/// PARITY 1. Severity: parity, and a silent no-op.
///
/// What happens: `pragma_query(None, "table_info(t)", ..)`, `pragma_update(None, "cache size", 5)` and the other
/// pragma helpers, given a name that is not an identifier, answer `Ok` and do nothing: no row, nothing set.
///
/// Expected: an error, as rusqlite's (`ApiMisuse`, "Invalid pragma ..."; first two assertions), and as the crate's own
/// `with_extra` refuses a pragma SQLite does not know (CHANGELOG 0.4.0: "a misspelt name did nothing, unnoticed").
///
/// Cause: `pragma_sql` quotes whatever name it is given (`PRAGMA "table_info(t)"`), and SQLite
/// ignores a pragma it does not know.
///
/// Fix: refuse a name that is not an identifier, as rusqlite's `Sql::push_pragma` does.
#[test]
fn a_pragma_helper_refuses_a_name_that_is_no_identifier() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    assert!(
        conn.pragma_query(None, "table_info(t)", |_| Ok(()))
            .is_err()
    );
    assert!(conn.pragma_update(None, "cache size", 5).is_err());

    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let mut rows = 0;
    let asked = db.pragma_query(None, "table_info(t)", |_| {
        rows += 1;
        Ok(())
    });
    assert!(
        asked.is_err(),
        "pragma_query of a name that is no identifier: {asked:?} with {rows} rows"
    );
    let set = db.pragma_update(None, "cache size", 5);
    assert!(
        set.is_err(),
        "pragma_update of a name that is no identifier: {set:?}"
    );
}
