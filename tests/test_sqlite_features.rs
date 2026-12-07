//! End-to-end tests of the writer channel, pragmas, connection hook, writer thread options and the async API. Every
//! wait is bounded.

// ==== Import Definition ====

use adaptif_gatotkaca_sqlite::{
    GkConnectionRole, GkRefCounted, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqliteMsg,
    GkSqlitePragmas, GkSqliteValue, GkThreadOptions, pragma::GkSynchronous, rusqlite,
    writer::CTL_SHUTDOWN,
};
use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::Duration,
};

// ==== Helpers ====

const LIMIT: Duration = Duration::from_secs(20);

struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Minimal `block_on` with a hard deadline (no runtime dependency).
fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let deadline = std::time::Instant::now() + LIMIT;
    loop {
        // BRANCH: finished, or park until woken (bounded)
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "future did not finish"
        );
        thread::park_timeout(Duration::from_millis(50));
    }
}

/// Kills the whole test binary if it runs longer than a generous bound, so a hang can never stall CI.
fn watchdog() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        thread::spawn(|| {
            thread::sleep(Duration::from_secs(180));
            eprintln!("test_sqlite_features: watchdog expired, aborting");
            std::process::exit(1);
        });
    });
}

fn open_with(config: GkSqliteConfig) -> (tempfile::TempDir, GkRefCounted<GkSqliteDb>) {
    watchdog();
    let dir = tempfile::tempdir().unwrap();
    let db = GkSqliteDb::open(dir.path().join("f.db").to_str().unwrap(), config).unwrap();
    (dir, db)
}

/// Runs `f` on a thread and fails the test if it does not return in time.
fn bounded<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    rx.recv_timeout(LIMIT).expect("operation hung")
}

// ==== Config ====

#[test]
fn builder_rejects_invalid_config() {
    // BRANCH: zero queue size
    assert!(
        GkSqliteConfig::builder()
            .writer_queue_size(0)
            .build()
            .is_err()
    );
    // BRANCH: bad pragma extra name
    let bad = GkSqlitePragmas::writer_default().with_extra(
        "bad name;",
        adaptif_gatotkaca_sqlite::pragma::GkPragmaValue::Int(1),
    );
    assert!(
        GkSqliteConfig::builder()
            .writer_pragmas(bad)
            .build()
            .is_err()
    );
    // BRANCH: open() validates too
    let cfg = GkSqliteConfig {
        writer_queue_size: 0,
        ..GkSqliteConfig::default()
    };
    let dir = tempfile::tempdir().unwrap();
    assert!(GkSqliteDb::open(dir.path().join("x.db").to_str().unwrap(), cfg).is_err());
    // BRANCH: presets are valid
    for cfg in [
        GkSqliteConfig::throughput(),
        GkSqliteConfig::durable(),
        GkSqliteConfig::low_memory(),
    ] {
        assert!(cfg.validate().is_ok());
    }
}

#[test]
fn pragmas_and_hook_reach_both_connection_kinds() {
    static WRITERS: AtomicUsize = AtomicUsize::new(0);
    static READERS: AtomicUsize = AtomicUsize::new(0);
    let config = GkSqliteConfig::builder()
        .writer_pragmas(GkSqlitePragmas::writer_default().with_synchronous(GkSynchronous::Full))
        .reader_pragmas(GkSqlitePragmas::reader_default().with_cache_size_kib(8192))
        .on_connection_open(move |_, role| {
            // BRANCH: count per role
            match role {
                GkConnectionRole::Writer => WRITERS.fetch_add(1, Ordering::SeqCst),
                GkConnectionRole::Reader => READERS.fetch_add(1, Ordering::SeqCst),
            };
            Ok(())
        })
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();

    let sync_on_writer: i64 = db
        .transaction(|conn| Ok(conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(sync_on_writer, 2, "FULL");
    let cache: i64 =
        block_on(db.read(|conn| Ok(conn.query_row("PRAGMA cache_size", [], |r| r.get(0))?)))
            .unwrap();
    assert_eq!(cache, -8192);
    assert_eq!(WRITERS.load(Ordering::SeqCst), 1);
    assert!(READERS.load(Ordering::SeqCst) >= 1);
}

// ==== Writer channels ====

#[test]
fn writes_keep_per_thread_order_and_read_back() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute(
        "CREATE TABLE log (id INTEGER PRIMARY KEY, th INTEGER, seq INTEGER)",
        (),
    )
    .unwrap();
    let handles: Vec<_> = (0..6i64)
        .map(|th| {
            let db = db.clone();
            thread::spawn(move || {
                for seq in 0..300i64 {
                    db.execute("INSERT INTO log (th, seq) VALUES (?1, ?2)", (th, seq))
                        .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let rows = db
        .query_map("SELECT th, seq FROM log ORDER BY id", (), |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
        })
        .unwrap();
    assert_eq!(rows.len(), 6 * 300);
    let mut next = [0i64; 6];
    for (th, seq) in rows {
        assert_eq!(seq, next[th as usize], "per-thread order");
        next[th as usize] += 1;
    }
}

#[test]
fn dead_writer_reports_writer_dead_instead_of_hanging() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    let tx = db.writer_sender();
    assert!(
        tx.send(GkSqliteMsg::Control {
            cmd: CTL_SHUTDOWN,
            arg: 0,
            reply: None,
        })
        .is_ok()
    );
    let result = bounded(move || {
        // Several attempts: the first may land before the writer drains the shutdown message.
        let mut last = Ok(());
        for _ in 0..50 {
            last = db.execute("INSERT INTO t DEFAULT VALUES", ()).map(|_| ());
            // BRANCH: stop once the writer is reported dead
            if matches!(last, Err(GkSqliteErrorEnum::WriterDead)) {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        last
    });
    assert!(matches!(result, Err(GkSqliteErrorEnum::WriterDead)));
}

// ==== Async API ====

#[test]
fn async_api_round_trip() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    block_on(db.execute_async(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)",
        (),
    ))
    .unwrap();
    for i in 0..50i64 {
        let out = block_on(
            db.execute_async("INSERT INTO t (v, n) VALUES (?1, ?2)", (format!("v{i}"), i)),
        )
        .unwrap();
        assert_eq!(out.rows, 1);
    }
    // BRANCH: single row
    let v: String =
        block_on(db.query_row_async("SELECT v FROM t WHERE n = ?1", (7i64,), |r| r.get(0)))
            .unwrap();
    assert_eq!(v, "v7");
    // BRANCH: many rows
    let ns = block_on(db.query_map_async("SELECT n FROM t ORDER BY n", (), |r| r.get::<_, i64>(0)))
        .unwrap();
    assert_eq!(ns, (0..50).collect::<Vec<i64>>());
    // BRANCH: concrete records
    let recs =
        block_on(db.query_records_async("SELECT v, n FROM t WHERE n < ?1 ORDER BY n", (3i64,)))
            .unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[2].values[1], GkSqliteValue::Integer(2));
    // BRANCH: write with RETURNING goes through the writer
    let ret =
        block_on(db.query_records_async("INSERT INTO t (v, n) VALUES ('r', 99) RETURNING id", ()))
            .unwrap();
    assert_eq!(ret.len(), 1);
    // BRANCH: errors
    assert!(matches!(
        block_on(db.execute_async("BEGIN", ())),
        Err(GkSqliteErrorEnum::UseTransactionApi)
    ));
    assert!(matches!(
        block_on(db.query_row_async("INSERT INTO t (n) VALUES (1)", (), |r| r.get::<_, i64>(0))),
        Err(GkSqliteErrorEnum::InvalidInput(_))
    ));
    assert!(
        block_on(db.query_row_async("SELECT nope FROM missing", (), |r| r.get::<_, i64>(0)))
            .is_err()
    );
}

#[test]
fn an_async_read_runs_on_the_calling_thread_before_the_method_returns() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    // The closure borrows a local: it cannot outlive the call or move to another thread.
    let mut ran_on = None;
    let mut future = db.read(|_| {
        ran_on = Some(thread::current().id());
        Ok(())
    });
    assert_eq!(ran_on, Some(thread::current().id()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(&mut future).poll(&mut cx),
        Poll::Ready(Ok(()))
    ));
}

#[test]
fn async_write_then_read_sees_the_write_from_many_threads() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    block_on(db.execute_async("CREATE TABLE t (id INTEGER PRIMARY KEY, th INTEGER)", ())).unwrap();
    let handles: Vec<_> = (0..4i64)
        .map(|th| {
            let db = db.clone();
            thread::spawn(move || {
                for i in 0..200i64 {
                    let id = th * 1000 + i;
                    block_on(db.execute_async("INSERT INTO t (id, th) VALUES (?1, ?2)", (id, th)))
                        .unwrap();
                    // The acknowledged write must already be visible to an async read.
                    let got: i64 = block_on(db.query_row_async(
                        "SELECT th FROM t WHERE id = ?1",
                        (id,),
                        |r| r.get(0),
                    ))
                    .unwrap();
                    assert_eq!(got, th);
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
fn many_writes_in_flight_all_complete_by_polling() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    block_on(db.execute_async("CREATE TABLE t (n INTEGER)", ())).unwrap();
    // All sent before the first poll; then completed in reverse order.
    let writes: Vec<_> = (0..200i64)
        .map(|i| db.execute_async("INSERT INTO t (n) VALUES (?1)", (i,)))
        .collect();
    for write in writes.into_iter().rev() {
        assert_eq!(block_on(write).unwrap().rows, 1);
    }
    let count: i64 = db
        .query_row("SELECT COUNT(*) FROM t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(count, 200);
}

// ==== Writer thread options ====

#[test]
fn writer_thread_options_name_the_thread_and_run_the_hooks() {
    static STARTED: AtomicUsize = AtomicUsize::new(0);
    static STOPPED: AtomicUsize = AtomicUsize::new(0);
    let options = GkThreadOptions::default()
        .named("my-writer")
        .stack_size(512 * 1024)
        .on_start(move |_| {
            STARTED.fetch_add(1, Ordering::SeqCst);
        })
        .on_stop(move |_| {
            STOPPED.fetch_add(1, Ordering::SeqCst);
        });
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .writer_thread(options)
            .build()
            .unwrap(),
    );
    let name = db
        .transaction(|_| Ok(thread::current().name().map(str::to_owned)))
        .unwrap();
    assert_eq!(name.as_deref(), Some("my-writer-0"));
    assert_eq!(STARTED.load(Ordering::SeqCst), 1);
    // Dropping the database joins the writer, so the stop hook has run.
    drop(db);
    assert_eq!(STOPPED.load(Ordering::SeqCst), 1);
}

#[test]
fn the_stop_hook_runs_when_the_thread_panics() {
    static STOPPED: AtomicUsize = AtomicUsize::new(0);
    let options = GkThreadOptions::default().on_stop(move |_| {
        STOPPED.fetch_add(1, Ordering::SeqCst);
    });
    let handle = options
        .spawn_thread(0, || panic!("expected by the test"))
        .unwrap();
    assert!(handle.join().is_err());
    assert_eq!(STOPPED.load(Ordering::SeqCst), 1);
}

/// Counts its drops, to show when a closure's captures are freed.
struct GkProbe(&'static AtomicUsize);

impl Drop for GkProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn closures_given_to_the_database_are_freed() {
    static FREED: AtomicUsize = AtomicUsize::new(0);
    let [hook, start, run, refused] = std::array::from_fn(|_| GkProbe(&FREED));
    let config = GkSqliteConfig::builder()
        .on_connection_open(move |_, _| {
            let _ = &hook;
            Ok(())
        })
        .writer_thread(GkThreadOptions::default().on_start(move |_| {
            let _ = &start;
        }))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);

    db.transaction(move |_| {
        let _ = &run;
        Ok(())
    })
    .unwrap();
    // The writer refuses a transaction while a session is open, and never runs it.
    let session = db.begin_session().unwrap();
    let outcome = db.transaction(move |_| {
        let _ = &refused;
        Ok(())
    });
    assert!(matches!(outcome, Err(GkSqliteErrorEnum::Timeout)));
    // Answered after the refused message has been dealt with.
    db.end_session(session, false).unwrap();
    assert_eq!(
        FREED.load(Ordering::SeqCst),
        2,
        "only the two hooks are still held"
    );

    drop(db);
    assert_eq!(FREED.load(Ordering::SeqCst), 4);
}

// ==== Writer regressions ====

#[test]
fn non_autocommit_flushes_by_age_while_the_queue_stays_busy() {
    let config = GkSqliteConfig::builder()
        .autocommit_mode(false)
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (x INTEGER)", ()).unwrap();
    // Pipeline many slow-ish writes so the queue never drains; the first ack must still arrive early.
    const N: usize = 300;
    let futures: Vec<_> = (0..N)
        .map(|_| {
            db.execute_async(
                "INSERT INTO t SELECT x FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 6000) SELECT x FROM c)",
                (),
            )
        })
        .collect();
    let start = std::time::Instant::now();
    let mut first = None;
    for f in futures {
        block_on(f).unwrap();
        // BRANCH: remember when the first acknowledgement arrived
        first.get_or_insert(start.elapsed());
    }
    let total = start.elapsed();
    let first = first.unwrap();
    assert!(
        first.as_secs_f64() < total.as_secs_f64() * 0.15,
        "first ack after {first:?} of {total:?}: commits are not bounded by max_age"
    );
}

#[test]
fn dropping_a_db_with_an_open_session_does_not_hang() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t (x INTEGER)", ()).unwrap();
    let _session = db.begin_session().unwrap();
    bounded(move || drop(db));
}

#[test]
fn writes_queued_behind_an_open_session_are_answered_when_the_db_closes() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t (x INTEGER)", ()).unwrap();
    let session = db.begin_session().unwrap();
    let queued = db.execute_async("INSERT INTO t VALUES (1)", ());
    let result = bounded(move || {
        drop(db);
        block_on(queued)
    });
    assert!(result.is_err());
    let _ = session;
}

/// One row with id 1, for statements that collide with it.
fn open_seeded() -> (tempfile::TempDir, GkRefCounted<GkSqliteDb>) {
    let (dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    (dir, db)
}

fn ids(db: &GkSqliteDb) -> Vec<i64> {
    db.query_map("SELECT id FROM t ORDER BY id", (), |r| r.get(0))
        .unwrap()
}

#[test]
fn a_write_is_not_reported_failed_after_an_earlier_one_rolled_the_batch_back() {
    let (_dir, db) = open_seeded();
    // Hold the writer in a closure so the three writes below queue up and share one batch.
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = db.clone();
    let holding = thread::spawn(move || {
        holder.transaction(move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    started_rx.recv().unwrap();
    let before = db.execute_async("INSERT INTO t VALUES (2)", ());
    let rolling_back = db.execute_async("INSERT OR ROLLBACK INTO t VALUES (1)", ());
    let after = db.execute_async("INSERT INTO t VALUES (3)", ());
    release_tx.send(()).unwrap();
    holding.join().unwrap().unwrap();

    assert!(block_on(before).is_err(), "rolled back with the batch");
    assert!(block_on(rolling_back).is_err());
    assert!(block_on(after).is_ok(), "ran in a new transaction");
    assert_eq!(ids(&db), [1, 3]);
}

#[test]
fn a_session_ends_when_sqlite_rolls_its_transaction_back() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (2)", ())
        .unwrap();
    assert!(
        db.session_execute(session, "INSERT OR ROLLBACK INTO t VALUES (1)", ())
            .is_err()
    );
    // Without a transaction this would be committed on its own.
    assert!(matches!(
        db.session_execute(session, "INSERT INTO t VALUES (3)", ()),
        Err(GkSqliteErrorEnum::InvalidInput(_))
    ));
    db.execute("INSERT INTO t VALUES (4)", ()).unwrap();
    assert_eq!(ids(&db), [1, 4]);
}

#[test]
fn plain_reads_do_not_see_an_open_session() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (2)", ())
        .unwrap();
    assert_eq!(ids(&db), [1]);
    db.end_session(session, true).unwrap();
    assert_eq!(ids(&db), [1, 2]);
}

#[test]
fn text_that_is_not_utf8_is_an_error_not_an_empty_string() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    let sql = "SELECT CAST(x'ff' AS TEXT)";
    assert!(db.query_records(sql, ()).is_err());
    assert!(block_on(db.query_records_async(sql, ())).is_err());
}

#[test]
fn a_returning_write_waits_for_an_open_session_instead_of_joining_it() {
    for commit in [false, true] {
        let (_dir, db) = open_seeded();
        let session = db.begin_session().unwrap();
        // Both arrive while the session holds the writer, and keep their order.
        let plain = db.execute_async("INSERT INTO t VALUES (2)", ());
        let returning = db.query_records_async("INSERT INTO t VALUES (3) RETURNING id", ());
        db.end_session(session, commit).unwrap();
        block_on(plain).unwrap();
        assert_eq!(
            block_on(returning).unwrap()[0].values[0],
            GkSqliteValue::Integer(3)
        );
        assert_eq!(ids(&db), [1, 2, 3], "commit = {commit}");
    }
}

#[test]
fn a_pragma_read_does_not_wait_for_an_open_session() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    // The router sends these to the writer. They write nothing, so the session's own thread must not block on them.
    for sql in [
        "PRAGMA user_version",
        "PRAGMA synchronous",
        "PRAGMA journal_mode;",
    ] {
        db.query_records(sql, ()).unwrap();
    }
    db.end_session(session, true).unwrap();
}

// ==== Batches ====

#[test]
fn a_batch_is_split_the_way_sqlite_splits_it() {
    let (_dir, db) = open_seeded();
    db.execute("CREATE TABLE log (note TEXT)", ()).unwrap();
    // A semicolon inside a string, and a trigger body, which has semicolons of its own.
    db.execute_batch("INSERT INTO log VALUES ('a;b')").unwrap();
    db.execute_batch(
        "CREATE TRIGGER noted AFTER INSERT ON t BEGIN INSERT INTO log VALUES ('t'); END;
         INSERT INTO t VALUES (2);",
    )
    .unwrap();
    db.execute_batch("SELECT 'x;y'; SELECT 2;").unwrap();
    let notes: Vec<String> = db
        .query_map("SELECT note FROM log ORDER BY rowid", (), |r| r.get(0))
        .unwrap();
    assert_eq!(notes, ["a;b", "t"]);
}

// ==== Transaction control outside the transaction API ====

fn refused<T>(result: Result<T, GkSqliteErrorEnum>) -> bool {
    matches!(result, Err(GkSqliteErrorEnum::UseTransactionApi))
}

#[test]
fn a_batch_cannot_commit_the_writers_transaction() {
    let (_dir, db) = open_seeded();
    assert!(refused(
        db.execute_batch("INSERT INTO t VALUES (2); COMMIT")
    ));
    assert!(refused(
        db.execute_batch("INSERT INTO t VALUES (3); /* c */ END")
    ));
    assert!(refused(db.execute("-- c\n COMMIT", ())));
    assert!(refused(db.execute("END", ())));
    // Refused as a whole: nothing before the COMMIT stayed.
    assert_eq!(ids(&db), [1]);
}

#[test]
fn a_session_cannot_be_committed_behind_its_back() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (2)", ())
        .unwrap();
    assert!(refused(db.session_execute(session, "COMMIT", ())));
    assert!(refused(db.session_execute_batch(
        session,
        "INSERT INTO t VALUES (3); COMMIT"
    )));
    assert!(refused(db.session_query_records(session, "COMMIT", ())));
    db.end_session(session, false).unwrap();
    assert_eq!(ids(&db), [1], "the rollback undid everything");
    // Outside a session, where `execute_many` runs.
    assert!(refused(db.execute_many("COMMIT", vec![().into()])));
}

// ==== Failures that must not look like success ====

#[test]
fn a_returning_row_is_not_reported_when_its_commit_fails() {
    let config = GkSqliteConfig::builder()
        .writer_pragmas(GkSqlitePragmas::writer_default().with_foreign_keys(true))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute_batch(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY);
         CREATE TABLE child (p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    // The foreign key is checked at COMMIT, which here is the end of the statement.
    let row = db.query_row("INSERT INTO child VALUES (9) RETURNING p", (), |r| {
        r.get::<_, i64>(0)
    });
    assert!(row.is_err(), "reported {row:?} for a row that was not kept");
}

#[test]
fn a_failed_commit_keeps_its_error_code() {
    let config = GkSqliteConfig::builder()
        .writer_pragmas(GkSqlitePragmas::writer_default().with_foreign_keys(true))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute_batch(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY);
         CREATE TABLE child (p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    let error = db.execute("INSERT INTO child VALUES (9)", ()).unwrap_err();
    // BRANCH: a caller retries on BUSY, which a broken constraint must not claim to be
    let GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(failure, _)) = &error else {
        panic!("unexpected error: {error:?}");
    };
    assert_eq!(
        failure.code,
        rusqlite::ErrorCode::ConstraintViolation,
        "{error}"
    );
}

#[test]
fn a_write_that_cannot_be_undone_alone_is_not_committed() {
    let (_dir, db) = open_seeded();
    // The closure releases the writer's savepoint, so its rollback has nothing to go back to.
    let outcome: Result<(), _> = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (2)", [])?;
        conn.execute_batch("RELEASE gk_sp")?;
        Err(GkSqliteErrorEnum::InvalidInput("changed my mind"))
    });
    assert!(outcome.is_err());
    assert_eq!(ids(&db), [1]);
}

#[test]
fn a_reader_left_inside_a_transaction_is_replaced() {
    let (_dir, db) = open_seeded();
    let left_open: Result<(), _> = block_on(db.read(|conn| Ok(conn.execute_batch("BEGIN")?)));
    assert!(matches!(left_open, Err(GkSqliteErrorEnum::NotAutocommit)));
    assert_eq!(ids(&db), [1]);
}

#[test]
fn reading_from_inside_a_row_callback_is_an_error() {
    let (_dir, db) = open_seeded();
    let nested: Vec<bool> = db
        .query_map("SELECT id FROM t", (), |_| {
            Ok(db
                .query_row("SELECT 41 + 1", (), |r| r.get::<_, i64>(0))
                .is_err())
        })
        .unwrap();
    assert_eq!(nested, [true]);
}

#[test]
fn closing_reports_a_writer_that_panicked() {
    let (_dir, mut db) = open_seeded();
    let outcome: Result<(), _> = db.transaction(|_| panic!("expected by the test"));
    assert!(matches!(outcome, Err(GkSqliteErrorEnum::WriterDead)));
    assert!(matches!(
        GkSqliteDb::close(&mut db),
        Err(GkSqliteErrorEnum::WriterDead)
    ));
}

#[test]
fn a_busy_timeout_sqlite_cannot_hold_is_rejected() {
    let built = GkSqliteConfig::builder()
        .busy_timeout(Duration::MAX)
        .build();
    assert!(matches!(built, Err(GkSqliteErrorEnum::InvalidInput(_))));
}

// ==== Shutdown and memory databases ====

#[test]
fn closing_flushes_writes_other_threads_queued_without_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flush.db");
    let path = path.to_str().unwrap();
    watchdog();
    for round in 0..40 {
        let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
        db.execute("CREATE TABLE IF NOT EXISTS t (round INTEGER)", ())
            .unwrap();
        let writers: Vec<_> = (0..4)
            .map(|_| {
                let db = db.clone();
                thread::spawn(move || {
                    for _ in 0..50 {
                        // Never polled: closing the database is what has to flush it.
                        drop(db.execute_async("INSERT INTO t VALUES (?1)", (round,)));
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        drop(db);
        let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
        let kept: i64 = db
            .query_row("SELECT count(*) FROM t WHERE round = ?1", (round,), |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(kept, 200, "round {round}");
    }
}

#[test]
fn a_memory_database_can_be_read_while_it_is_written() {
    watchdog();
    let db = GkSqliteDb::open(":memory:", GkSqliteConfig::default()).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    // The writer asks for WAL, which a memory database answers with its own mode (and no warning).
    let mode: String = db
        .transaction(|conn| Ok(conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(mode, "memory");
    let writer = {
        let db = db.clone();
        thread::spawn(move || {
            for i in 0..2_000i64 {
                db.execute("INSERT INTO t VALUES (?1)", (i,)).unwrap();
            }
        })
    };
    for _ in 0..2_000 {
        db.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .unwrap();
    }
    writer.join().unwrap();
}

#[test]
fn execute_insert_with_returning_reports_the_new_row() {
    let (_dir, db) = open_seeded();
    db.execute("CREATE TABLE named (id INTEGER PRIMARY KEY, name TEXT)", ())
        .unwrap();
    db.execute("INSERT INTO named VALUES (10, 'a')", ())
        .unwrap();
    // The returned column is not a rowid, so the connection's last rowid is what counts, after the insert.
    let id = db
        .execute_insert("INSERT INTO named (name) VALUES ('b') RETURNING name", ())
        .unwrap();
    assert_eq!(id, 11);
}

#[test]
fn dropping_the_database_closes_this_threads_reader() {
    let (dir, db) = open_seeded();
    assert_eq!(ids(&db), [1]);
    drop(db);
    // SQLite removes the log when the last connection closes.
    assert!(!dir.path().join("f.db-wal").exists());
}
