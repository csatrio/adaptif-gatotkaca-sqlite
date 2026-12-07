//! End-to-end tests of the writer channel, pragmas, connection hook, writer thread options and the async API. Every
//! wait is bounded.

// ==== Import Definition ====

use adaptif_gatotkaca_sqlite::{
    GkConnectionRole, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqliteMsg, GkSqlitePragmas,
    GkSqliteValue, GkThreadOptions, pragma::GkSynchronous, writer::CTL_SHUTDOWN,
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

fn open_with(config: GkSqliteConfig) -> (tempfile::TempDir, GkSqliteDb) {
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
    let writers = Arc::new(AtomicUsize::new(0));
    let readers = Arc::new(AtomicUsize::new(0));
    let (w, r) = (writers.clone(), readers.clone());
    let config = GkSqliteConfig::builder()
        .writer_pragmas(GkSqlitePragmas::writer_default().with_synchronous(GkSynchronous::Full))
        .reader_pragmas(GkSqlitePragmas::reader_default().with_cache_size_kib(8192))
        .on_connection_open(move |_, role| {
            // BRANCH: count per role
            match role {
                GkConnectionRole::Writer => w.fetch_add(1, Ordering::SeqCst),
                GkConnectionRole::Reader => r.fetch_add(1, Ordering::SeqCst),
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
    assert_eq!(writers.load(Ordering::SeqCst), 1);
    assert!(readers.load(Ordering::SeqCst) >= 1);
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
    let db = Arc::new(db);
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
    let db = Arc::new(db);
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
    let started = Arc::new(AtomicUsize::new(0));
    let stopped = Arc::new(AtomicUsize::new(0));
    let (on_start, on_stop) = (started.clone(), stopped.clone());
    let options = GkThreadOptions::default()
        .named("my-writer")
        .stack_size(512 * 1024)
        .on_start(move |_| {
            on_start.fetch_add(1, Ordering::SeqCst);
        })
        .on_stop(move |_| {
            on_stop.fetch_add(1, Ordering::SeqCst);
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
    assert_eq!(started.load(Ordering::SeqCst), 1);
    // Dropping the database joins the writer, so the stop hook has run.
    drop(db);
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
}

#[test]
fn the_stop_hook_runs_when_the_thread_panics() {
    let stopped = Arc::new(AtomicUsize::new(0));
    let on_stop = stopped.clone();
    let options = GkThreadOptions::default().on_stop(move |_| {
        on_stop.fetch_add(1, Ordering::SeqCst);
    });
    let handle = options
        .spawn_thread(0, || panic!("expected by the test"))
        .unwrap();
    assert!(handle.join().is_err());
    assert_eq!(stopped.load(Ordering::SeqCst), 1);
}

#[test]
fn closures_given_to_the_database_are_freed() {
    let held = Arc::new(());
    let (hook, start, run, refused) = (held.clone(), held.clone(), held.clone(), held.clone());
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
        Arc::strong_count(&held),
        3,
        "only the two hooks still hold it"
    );

    drop(db);
    assert_eq!(Arc::strong_count(&held), 1);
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
fn open_seeded() -> (tempfile::TempDir, GkSqliteDb) {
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
