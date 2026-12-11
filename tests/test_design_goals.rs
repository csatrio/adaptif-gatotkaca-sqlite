//! The three design goals, which outrank rusqlite parity (see AGENTS.md for them and their order):
//! 1. NO CALLER SHALL SEE `SQLITE_BUSY`, IN ANY CONDITION.
//! 2. WRITES UNDER MULTITHREADING ARE SIGNIFICANTLY FASTER, BECAUSE THEY ARE SERIALIZED; READS ARE NO SLOWER.
//! 3. NO PANIC, IN ANY CASE, SHALL KILL THE LONE WRITER THREAD.

use adaptif_gatotkaca_sqlite::{
    GkArc, GkJournalMode, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqlitePragmas, rusqlite,
};
use rusqlite::Connection;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

fn open_with(config: GkSqliteConfig) -> (TempDir, GkArc<GkSqliteDb>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("goals.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    (dir, db)
}

fn open() -> (TempDir, GkArc<GkSqliteDb>) {
    open_with(GkSqliteConfig::default())
}

fn waiting(millis: u64) -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(millis))
        .build()
        .unwrap()
}

fn other_connection(dir: &TempDir) -> Connection {
    let conn = Connection::open(dir.path().join("goals.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn
}

fn count(db: &GkSqliteDb) -> i64 {
    db.query_row("SELECT count(*) FROM t", (), |r| r.get(0))
        .unwrap()
}

fn is_busy<T>(result: &Result<T, GkSqliteErrorEnum>) -> bool {
    matches!(result, Err(GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(e, _)))
        if e.code == rusqlite::ErrorCode::DatabaseBusy)
}

/// Has another connection try to write between the closure's read and its write.
fn write_beside(path: std::path::PathBuf) {
    let other = Connection::open(path).unwrap();
    other.busy_timeout(Duration::ZERO).unwrap();
    // Refused as busy: the writer holds the write lock from the start.
    let refused = other.execute("INSERT INTO t VALUES (1)", []);
    assert!(
        matches!(&refused, Err(rusqlite::Error::SqliteFailure(e, _))
            if e.code == rusqlite::ErrorCode::DatabaseBusy),
        "{refused:?}"
    );
}

// ============================================================================
// Goal 1: no SQLITE_BUSY
// ============================================================================

#[test]
fn a_transaction_that_reads_then_writes_cannot_lose_the_write_lock_to_another_connection() {
    let (dir, db) = open();
    let path = dir.path().join("goals.db");
    let p = path.clone();
    db.transaction(move |conn| {
        let _: i64 = conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0))?;
        write_beside(p);
        Ok(conn.execute("INSERT INTO t VALUES (2)", [])?)
    })
    .unwrap();
    // The same for a guard and for `BEGIN` sent as SQL, alone or in a batch.
    let transaction = db.unchecked_transaction().unwrap();
    count(&db);
    write_beside(path.clone());
    transaction.execute("INSERT INTO t VALUES (3)", ()).unwrap();
    transaction.commit().unwrap();
    for begin in ["BEGIN", "BEGIN DEFERRED TRANSACTION"] {
        db.execute(begin, ()).unwrap();
        count(&db);
        write_beside(path.clone());
        db.execute("COMMIT", ()).unwrap();
        db.execute_batch(begin).unwrap();
        write_beside(path.clone());
        db.execute_batch("COMMIT").unwrap();
    }
    let savepoint = db.savepoint().unwrap();
    count(&db);
    write_beside(path.clone());
    savepoint.execute("INSERT INTO t VALUES (4)", ()).unwrap();
    savepoint.commit().unwrap();
    assert!(!db.in_transaction());
    assert_eq!(count(&db), 3);
}

#[test]
fn a_caller_that_waits_too_long_is_told_timeout_never_busy() {
    let (dir, db) = open_with(waiting(100));
    // Behind a transaction of this process.
    let session = db.begin_session().unwrap();
    let waited = db.execute("INSERT INTO t VALUES (1)", ());
    assert!(
        matches!(waited, Err(GkSqliteErrorEnum::Timeout)),
        "{waited:?}"
    );
    db.end_session(session, false).unwrap();
    // Behind another connection's lock, which the writer cannot serialize: waited for, then reported as a timeout.
    let other = other_connection(&dir);
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    for outcome in [
        db.execute("INSERT INTO t VALUES (1)", ()).map(drop),
        db.execute_batch("INSERT INTO t VALUES (1)").map(drop),
        db.execute_many("INSERT INTO t VALUES (?1)", [(1,)])
            .map(drop),
        db.transaction(|_| Ok(())),
        db.unchecked_transaction().map(drop),
        db.writer_connection(|conn| Ok(conn.execute("INSERT INTO t VALUES (1)", []).map(drop)?)),
    ] {
        assert!(!is_busy(&outcome), "{outcome:?}");
        assert!(
            matches!(outcome, Err(GkSqliteErrorEnum::Timeout)),
            "{outcome:?}"
        );
    }
}

#[test]
fn a_transaction_nobody_ends_is_rolled_back_by_default() {
    assert_eq!(
        GkSqliteConfig::default().idle_transaction_timeout,
        Some(Duration::from_secs(15))
    );
    // What the default does, shortened so that the test does not wait 15 s.
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let (dir, db) = open_with(config);
    db.execute("BEGIN", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    thread::sleep(Duration::from_millis(500));
    // The file is free again: another connection writes without waiting.
    let other = other_connection(&dir);
    other.busy_timeout(Duration::ZERO).unwrap();
    other.execute("INSERT INTO t VALUES (2)", []).unwrap();
    // The idle thread is told, its write is gone, and the database goes on.
    let told = db.execute("INSERT INTO t VALUES (3)", ());
    assert!(
        matches!(told, Err(GkSqliteErrorEnum::TransactionAborted)),
        "{told:?}"
    );
    db.execute("ROLLBACK", ()).unwrap();
    let ids: Vec<i64> = db
        .query_map("SELECT id FROM t ORDER BY id", (), |r| r.get(0))
        .unwrap();
    assert_eq!(ids, [2]);
}

#[test]
fn a_thread_that_exits_holding_a_transaction_frees_the_file_at_once() {
    let (dir, db) = open();
    thread::scope(|scope| {
        scope.spawn(|| {
            db.execute("BEGIN", ()).unwrap();
            db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        });
    });
    let started = Instant::now();
    other_connection(&dir)
        .execute("INSERT INTO t VALUES (2)", [])
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn every_way_of_setting_busy_timeout_sets_the_wait_behind_a_transaction() {
    // `(how it is set, whether 800 ms behind a transaction is then too long)`
    type GkSet = fn(&GkSqliteDb);
    let ways: [(&str, GkSet, bool); 5] = [
        (
            "quoted",
            |db| db.pragma_update(None, "busy_timeout", "4000").unwrap(),
            false,
        ),
        (
            "execute",
            |db| {
                db.execute("PRAGMA busy_timeout = 100", ()).unwrap();
            },
            true,
        ),
        (
            "update_and_check",
            |db| {
                db.pragma_update_and_check(None, "busy_timeout", 100, |_| Ok(()))
                    .unwrap();
            },
            true,
        ),
        (
            "later in a batch",
            |db| {
                db.execute_batch("PRAGMA foreign_keys=1; PRAGMA busy_timeout=100")
                    .unwrap();
            },
            true,
        ),
        (
            "method",
            |db| db.busy_timeout(Duration::from_millis(100)).unwrap(),
            true,
        ),
    ];
    for (name, set, too_long) in ways {
        let (_dir, db) = open_with(waiting(2_000));
        // The writer asleep with nothing to do, where a statement may run on the caller's own thread.
        thread::sleep(Duration::from_millis(20));
        set(&db);
        let session = db.begin_session().unwrap();
        thread::scope(|scope| {
            let other = scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()));
            thread::sleep(Duration::from_millis(800));
            db.end_session(session, false).unwrap();
            assert_eq!(other.join().unwrap().is_err(), too_long, "{name}");
        });
    }
}

/// A `COMMIT` that another connection refuses fails the writes sharing it once: it is nobody's fault, so running them
/// again one by one would only make each wait in turn.
#[test]
fn a_commit_refused_by_another_connection_is_waited_for_once() {
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(500))
        .writer_pragmas(GkSqlitePragmas {
            journal_mode: Some(GkJournalMode::Delete),
            ..GkSqliteConfig::default().writer_pragmas
        })
        .reader_pragmas(GkSqlitePragmas {
            journal_mode: None,
            ..GkSqliteConfig::default().reader_pragmas
        })
        .build()
        .unwrap();
    let (dir, db) = open_with(config);
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = db.clone();
    let holding = thread::spawn(move || {
        holder.writer_connection(move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    started_rx.recv().unwrap();
    // A read transaction of another connection: a rollback-journal commit waits for it.
    let other = other_connection(&dir);
    other
        .execute_batch("BEGIN; SELECT count(*) FROM t")
        .unwrap();
    let writes: Vec<_> = (0..10)
        .map(|id| db.execute_async("INSERT INTO t VALUES (?1)", [id]))
        .collect();
    let started = Instant::now();
    release_tx.send(()).unwrap();
    holding.join().unwrap().unwrap();
    for write in writes {
        assert!(matches!(block_on(write), Err(GkSqliteErrorEnum::Timeout)));
    }
    assert!(started.elapsed() < Duration::from_secs(3));
}

// ============================================================================
// Goal 2: writes share commits
// ============================================================================

#[test]
fn a_batch_without_transaction_control_is_kept_whole_or_not_at_all() {
    let (_dir, db) = open();
    assert!(
        db.execute_batch("INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)")
            .is_err()
    );
    assert_eq!(count(&db), 0);
    db.execute_batch("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)")
        .unwrap();
    assert_eq!(count(&db), 2);
}

// ============================================================================
// Goal 3: no panic kills the writer
// ============================================================================

/// The writer still writes: the sync API, and a closure.
fn writer_lives(db: &GkSqliteDb, id: i64) {
    db.execute("INSERT INTO t VALUES (?1)", [id]).unwrap();
    db.transaction(|_| Ok(())).unwrap();
}

/// A panic payload that panics again when it is dropped.
struct GkPanicsWhenDropped;

impl Drop for GkPanicsWhenDropped {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            panic!("expected by the test: the payload's own drop");
        }
    }
}

#[test]
fn a_closure_that_panics_leaves_the_writer_running() {
    let (_dir, db) = open();
    let plain: Result<(), _> = db.transaction(|_| panic!("expected by the test"));
    assert!(plain.is_err());
    writer_lives(&db, 1);
    let cursed: Result<(), _> = db.transaction(|_| std::panic::panic_any(GkPanicsWhenDropped));
    assert!(cursed.is_err());
    writer_lives(&db, 2);
    let connection: Result<(), _> =
        db.writer_connection(|_| std::panic::panic_any(GkPanicsWhenDropped));
    assert!(connection.is_err());
    writer_lives(&db, 3);
    assert!(
        db.apply_to_connections(|_, _| std::panic::panic_any(GkPanicsWhenDropped))
            .is_err()
    );
    writer_lives(&db, 4);
}

/// The writer wakes the task that waits for a reply: the executor's code, on the writer thread.
#[test]
fn a_waker_that_panics_leaves_the_writer_running() {
    struct GkPanics;
    impl std::task::Wake for GkPanics {
        fn wake(self: std::sync::Arc<Self>) {
            panic!("expected by the test: wake");
        }
    }
    let (_dir, db) = open();
    let waker = std::task::Waker::from(std::sync::Arc::new(GkPanics));
    let mut context = std::task::Context::from_waker(&waker);
    // Queued behind a session, so that the waker is in place when the writer answers.
    let session = db.begin_session().unwrap();
    let mut answered = std::pin::pin!(db.execute_async("INSERT INTO t VALUES (1)", ()));
    assert!(std::future::Future::poll(answered.as_mut(), &mut context).is_pending());
    db.end_session(session, true).unwrap();
    writer_lives(&db, 2);
    assert_eq!(count(&db), 2);
}

/// The net under everything else: the writer's own code, here made to panic by the application's logger.
#[test]
fn a_panic_anywhere_on_the_writer_thread_is_survived() {
    static ARMED: AtomicBool = AtomicBool::new(false);
    struct GkLogger;
    impl log::Log for GkLogger {
        fn enabled(&self, _: &log::Metadata<'_>) -> bool {
            true
        }
        fn log(&self, record: &log::Record<'_>) {
            if record.args().to_string().contains("was idle") && ARMED.swap(false, Ordering::SeqCst)
            {
                panic!("expected by the test: the logger");
            }
        }
        fn flush(&self) {}
    }
    log::set_logger(&GkLogger).unwrap();
    log::set_max_level(log::LevelFilter::Warn);
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    ARMED.store(true, Ordering::SeqCst);
    db.execute("BEGIN", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    thread::sleep(Duration::from_millis(500));
    assert!(!ARMED.load(Ordering::SeqCst), "it panicked");
    // The transaction is gone, its thread is told, and the writer goes on.
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (2)", ()),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    db.execute("ROLLBACK", ()).unwrap();
    writer_lives(&db, 3);
    assert_eq!(count(&db), 1);
}

// ============================================================================
// Reports as rusqlite does, where neither goal is at stake
// ============================================================================

#[test]
fn transaction_control_sent_as_a_batch_leaves_the_write_counters_alone() {
    let (_dir, db) = open();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| db.execute("INSERT INTO t VALUES (6)", ()).unwrap());
    });
    db.execute_batch("BEGIN").unwrap();
    db.execute_batch("COMMIT;").unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), (1, 1));
}

/// Once SQLite has rolled a savepoint's transaction back, ending it says so at once, whoever holds the writer.
#[test]
fn a_savepoint_whose_transaction_is_gone_does_not_wait_for_anothers() {
    let (_dir, db) = open_with(waiting(2_000));
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    let savepoint = db.savepoint().unwrap();
    assert!(
        savepoint
            .execute("INSERT OR ROLLBACK INTO t VALUES (1)", ())
            .is_err()
    );
    let session =
        thread::scope(|scope| scope.spawn(|| db.begin_session().unwrap()).join().unwrap());
    let started = Instant::now();
    let ended = savepoint.commit();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        ended.unwrap_err().to_string().contains("no such savepoint"),
        "as rusqlite says it"
    );
    db.end_session(session, false).unwrap();
}

/// A minimal executor, with a deadline.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::sleep(Duration::from_millis(1));
    }
}
