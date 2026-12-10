//! End-to-end tests of the writer channel, pragmas, connection hook, writer thread options and the async API. Every
//! wait is bounded.

// ==== Import Definition ====

use adaptif_gatotkaca_sqlite::{
    GkArc, GkConnectionRole, GkPanicError, GkSpinOptions, GkSqliteConfig, GkSqliteDb,
    GkSqliteErrorEnum, GkSqliteMsg, GkSqlitePragmas, GkSqliteValue, GkThreadOptions,
    pragma::GkSynchronous, rusqlite, writer::CTL_SHUTDOWN,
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

fn open_with(config: GkSqliteConfig) -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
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
    // BRANCH: a writer that locks out the readers, or refuses writes
    let exclusive = GkSqlitePragmas::writer_default()
        .with_locking_mode(adaptif_gatotkaca_sqlite::pragma::GkLockingMode::Exclusive);
    let read_only = GkSqlitePragmas::writer_default().with_query_only(true);
    for pragmas in [exclusive, read_only] {
        assert!(matches!(
            GkSqliteConfig::builder().writer_pragmas(pragmas).build(),
            Err(GkSqliteErrorEnum::InvalidInput(_))
        ));
    }
    // BRANCH: a reader that locks out the writer
    let exclusive_reader = GkSqlitePragmas::reader_default()
        .with_locking_mode(adaptif_gatotkaca_sqlite::pragma::GkLockingMode::Exclusive);
    assert!(matches!(
        GkSqliteConfig::builder()
            .reader_pragmas(exclusive_reader)
            .build(),
        Err(GkSqliteErrorEnum::InvalidInput(_))
    ));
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
fn writer_thread_options_name_the_thread() {
    let options = GkThreadOptions::default()
        .named("my-writer")
        .stack_size(512 * 1024);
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
    let [hook, run, refused] = std::array::from_fn(|_| GkProbe(&FREED));
    let config = GkSqliteConfig::builder()
        .on_connection_open(move |_, _| {
            let _ = &hook;
            Ok(())
        })
        .busy_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);

    db.transaction(move |_| {
        let _ = &run;
        Ok(())
    })
    .unwrap();
    // A transaction waits behind a session like any write. This thread holds the session, so it times out, and the
    // body never runs.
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
        "only the hook is still held"
    );

    drop(db);
    assert_eq!(FREED.load(Ordering::SeqCst), 3);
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
    // Unbounded, the first ack would come with the last (a ratio near 1); half leaves room for a loaded machine.
    assert!(
        first.as_secs_f64() < total.as_secs_f64() * 0.5,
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
fn open_seeded() -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let (dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    (dir, db)
}

/// A database whose child rows are checked against their parent at COMMIT.
fn open_with_deferred_foreign_keys() -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let config = GkSqliteConfig::builder()
        .writer_pragmas(GkSqlitePragmas::writer_default().with_foreign_keys(true))
        .build()
        .unwrap();
    let (dir, db) = open_with(config);
    db.execute_batch(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY);
         CREATE TABLE child (p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    (dir, db)
}

#[test]
fn a_statement_whose_text_sqlite_cannot_copy_is_taken_for_transaction_control() {
    // Readers may hold no string longer than 100 bytes, so SQLite cannot give back the text of the `BEGIN` below.
    let config = GkSqliteConfig::builder()
        .on_connection_open(|conn, role| {
            if role == GkConnectionRole::Reader {
                // SAFETY: a live handle of this connection, on its own thread.
                unsafe {
                    rusqlite::ffi::sqlite3_limit(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_LIMIT_LENGTH,
                        100,
                    );
                    // SQL text itself may stay longer.
                    rusqlite::ffi::sqlite3_limit(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_LIMIT_SQL_LENGTH,
                        1_000,
                    );
                };
            }
            Ok(())
        })
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    // Straight to the writer: preparing a `CREATE TABLE` on a reader would hit the reader's limit too.
    db.transaction(|conn| Ok(conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())?))
        .unwrap();
    // Read-only by SQLite's account. Taken for one without its text, the `BEGIN` would run on a reader.
    let begin = format!("SELECT 1; BEGIN /* {} */;", "long ".repeat(30));
    db.execute_batch(&begin).unwrap();
    assert!(
        db.in_transaction(),
        "the transaction is this thread's, on the writer"
    );
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    db.execute_batch("ROLLBACK").unwrap();
    assert!(ids(&db).is_empty());
}

#[test]
fn every_kind_of_write_works_with_spinning_off() {
    let config = GkSqliteConfig::builder()
        .spin(GkSpinOptions::OFF)
        .build()
        .unwrap();
    assert_eq!(config.spin, GkSpinOptions::OFF);
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    // Every wait sleeps at once: writes from several threads, each acknowledged, all kept.
    thread::scope(|scope| {
        for worker in 0..4_i64 {
            let db = &db;
            scope.spawn(move || {
                for k in 0..250_i64 {
                    db.execute("INSERT INTO t VALUES (?1)", (10 + worker * 1_000 + k,))
                        .unwrap();
                }
            });
        }
    });
    assert_eq!(ids(&db).len(), 1_000);
    let id = db
        .transaction(|conn| {
            conn.execute("INSERT INTO t VALUES (1)", ())?;
            Ok(1_i64)
        })
        .unwrap();
    db.execute_batch("BEGIN").unwrap();
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    db.execute_batch("COMMIT").unwrap();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (3)", ())
        .unwrap();
    db.end_session(session, true).unwrap();
    block_on(db.execute_async("INSERT INTO t VALUES (4)", ())).unwrap();
    assert_eq!(id, 1);
    assert_eq!(ids(&db)[..4], [1, 2, 3, 4]);

    // One side at a time.
    let writer_only = GkSqliteConfig::builder()
        .caller_spin(false)
        .build()
        .unwrap();
    assert_eq!(
        writer_only.spin,
        GkSpinOptions {
            writer: true,
            callers: false
        }
    );
    let (_dir, db) = open_with(writer_only);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .writer_spin(false)
            .build()
            .unwrap(),
    );
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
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

    // Lost with the batch: SQLite's own code for it, and no message to allocate.
    let lost = block_on(before).expect_err("rolled back with the batch");
    assert!(
        matches!(
            &lost,
            GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(e, None))
                if e.extended_code == rusqlite::ffi::SQLITE_ABORT_ROLLBACK
        ),
        "{lost:?}"
    );
    assert!(block_on(rolling_back).is_err());
    assert!(block_on(after).is_ok(), "ran in a new transaction");
    assert_eq!(ids(&db), [1, 3]);
}

#[test]
fn a_transaction_hands_back_its_result_on_every_path() {
    let (_dir, db) = open_seeded();
    // Many threads at once, each result owned and checked: every one comes back to its own caller.
    thread::scope(|scope| {
        for worker in 0..4_i64 {
            let db = &db;
            scope.spawn(move || {
                for round in 0..200_i64 {
                    let id = 10 + worker * 1_000 + round;
                    let got = db
                        .transaction(move |conn| {
                            conn.execute("INSERT INTO t VALUES (?1)", [id])?;
                            Ok(format!("{worker}:{round}"))
                        })
                        .unwrap();
                    assert_eq!(got, format!("{worker}:{round}"));
                }
            });
        }
    });
    // A body that fails hands back its error, and one that panics the panic.
    let failed = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (1)", ())?;
        Ok(vec![1_u8])
    });
    assert!(matches!(failed, Err(GkSqliteErrorEnum::SqliteError(_))));
    let panicked = db.transaction(|_| -> Result<String, GkSqliteErrorEnum> { panic!("boom") });
    assert!(matches!(
        panicked,
        Err(GkSqliteErrorEnum::Panic(GkPanicError::TRANSACTION_BODY))
    ));
    assert_eq!(db.transaction(|_| Ok(7_u64)).unwrap(), 7);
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

// ==== Transaction control in SQL ====

/// How many ids another thread sees: only what is committed.
fn committed_ids(db: &GkArc<GkSqliteDb>) -> Vec<i64> {
    thread::scope(|scope| scope.spawn(|| ids(db)).join().unwrap())
}

fn run(db: &GkSqliteDb, sql: &str) -> Result<(), GkSqliteErrorEnum> {
    db.execute(sql, ()).map(|_| ())
}

#[test]
fn begin_and_commit_make_a_transaction_of_the_calling_thread() {
    let (_dir, db) = open_seeded();
    assert!(!db.in_transaction());
    run(&db, "BEGIN").unwrap();
    assert!(db.in_transaction());
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    // The thread reads its own writes, through every sync query; others read what is committed.
    assert_eq!(ids(&db), [1, 2]);
    let count: i64 = db
        .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
    assert_eq!(db.query_records("SELECT id FROM t", ()).unwrap().len(), 2);
    assert_eq!(committed_ids(&db), [1]);
    let before = db.last_committed();
    run(&db, "COMMIT").unwrap();
    assert!(db.last_committed() > before);
    assert!(!db.in_transaction());
    assert_eq!(committed_ids(&db), [1, 2]);

    run(&db, "begin immediate transaction").unwrap();
    run(&db, "INSERT INTO t VALUES (3)").unwrap();
    run(&db, "/* undo */ ROLLBACK").unwrap();
    assert_eq!(ids(&db), [1, 2]);
    run(&db, "BEGIN").unwrap();
    run(&db, "INSERT INTO t VALUES (4)").unwrap();
    run(&db, "END").unwrap();
    assert_eq!(committed_ids(&db), [1, 2, 4]);
}

#[test]
fn savepoints_nest_and_the_outermost_release_commits() {
    let (_dir, db) = open_seeded();
    run(&db, "SAVEPOINT outer_one").unwrap();
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    run(&db, "SAVEPOINT inner_one").unwrap();
    run(&db, "INSERT INTO t VALUES (3)").unwrap();
    run(&db, "ROLLBACK TO inner_one").unwrap();
    run(&db, "RELEASE inner_one").unwrap();
    assert!(db.in_transaction());
    assert_eq!(committed_ids(&db), [1]);
    run(&db, "RELEASE outer_one").unwrap();
    assert!(!db.in_transaction());
    assert_eq!(committed_ids(&db), [1, 2]);
}

#[test]
fn a_batch_may_control_transactions() {
    let (_dir, db) = open_seeded();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (2); INSERT INTO t VALUES (3); COMMIT;")
        .unwrap();
    assert!(!db.in_transaction());
    assert_eq!(committed_ids(&db), [1, 2, 3]);
    // Control further in: the statements before it commit as SQLite would, and once only.
    db.execute_batch("INSERT INTO t VALUES (4); BEGIN; INSERT INTO t VALUES (5); ROLLBACK;")
        .unwrap();
    assert_eq!(ids(&db), [1, 2, 3, 4]);
    // A batch may leave its transaction open for later calls.
    db.execute_batch("BEGIN; INSERT INTO t VALUES (6)").unwrap();
    assert!(db.in_transaction());
    db.execute_batch("INSERT INTO t VALUES (7); COMMIT")
        .unwrap();
    assert_eq!(committed_ids(&db), [1, 2, 3, 4, 6, 7]);
}

#[test]
fn transaction_control_reports_what_sqlite_reports() {
    let (_dir, db) = open_seeded();
    for sql in ["COMMIT", "ROLLBACK", "RELEASE nothing"] {
        assert!(run(&db, sql).is_err(), "{sql}");
    }
    run(&db, "BEGIN").unwrap();
    assert!(run(&db, "BEGIN").is_err());
    // A failed statement leaves the transaction open.
    assert!(run(&db, "INSERT INTO t VALUES (1)").is_err());
    assert!(db.in_transaction());
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    run(&db, "COMMIT").unwrap();
    assert_eq!(committed_ids(&db), [1, 2]);
}

#[test]
fn writes_of_other_threads_wait_for_an_open_transaction() {
    let (_dir, db) = open_seeded();
    run(&db, "BEGIN").unwrap();
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    let handle = db.clone();
    let other = thread::spawn(move || {
        handle.execute("INSERT INTO t VALUES (3)", ()).unwrap();
        handle
            .transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (4)", [])?))
            .unwrap();
    });
    thread::sleep(Duration::from_millis(100));
    assert!(!other.is_finished(), "joined or ran beside the transaction");
    run(&db, "ROLLBACK").unwrap();
    other.join().unwrap();
    assert_eq!(ids(&db), [1, 3, 4], "the rollback took only its own");
}

#[test]
fn two_threads_may_each_begin_and_commit() {
    let (_dir, db) = open_seeded();
    thread::scope(|scope| {
        for thread_no in 0..4i64 {
            let db = &db;
            scope.spawn(move || {
                for i in 0..25i64 {
                    let id = 1000 * (thread_no + 1) + i;
                    run(db, "BEGIN").unwrap();
                    db.execute("INSERT INTO t VALUES (?1)", (id,)).unwrap();
                    run(db, "COMMIT").unwrap();
                }
            });
        }
    });
    assert_eq!(ids(&db).len(), 101);
}

#[test]
fn transaction_closures_and_execute_many_nest_in_a_transaction() {
    let (_dir, db) = open_seeded();
    run(&db, "BEGIN").unwrap();
    db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (2)", [])?))
        .unwrap();
    db.execute_many("INSERT INTO t VALUES (?1)", vec![(3,)])
        .unwrap();
    // One that fails undoes its own writes only.
    let failed = db.execute_many("INSERT INTO t VALUES (?1)", vec![(4,), (1,)]);
    assert!(failed.is_err());
    assert!(db.in_transaction());
    assert_eq!(ids(&db), [1, 2, 3]);
    assert!(matches!(
        db.begin_session(),
        Err(GkSqliteErrorEnum::InvalidInput(_))
    ));
    run(&db, "ROLLBACK").unwrap();
    assert_eq!(ids(&db), [1]);
}

#[test]
fn a_transaction_the_writer_lost_does_not_carry_on_in_autocommit() {
    let (_dir, db) = open_seeded();
    run(&db, "BEGIN").unwrap();
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    // SQLite rolls the whole transaction back.
    assert!(run(&db, "INSERT OR ROLLBACK INTO t VALUES (1)").is_err());
    assert!(!db.in_transaction());
    for sql in ["INSERT INTO t VALUES (3)", "SAVEPOINT s"] {
        assert!(
            matches!(run(&db, sql), Err(GkSqliteErrorEnum::TransactionAborted)),
            "{sql}"
        );
    }
    assert!(matches!(
        db.transaction(|_| Ok(())),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    run(&db, "ROLLBACK").unwrap();
    assert_eq!(ids(&db), [1]);
    run(&db, "INSERT INTO t VALUES (4)").unwrap();
    assert_eq!(ids(&db), [1, 4]);

    // COMMIT says that nothing was committed; BEGIN starts afresh.
    run(&db, "BEGIN").unwrap();
    assert!(run(&db, "INSERT OR ROLLBACK INTO t VALUES (1)").is_err());
    assert!(matches!(
        run(&db, "COMMIT"),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    run(&db, "BEGIN").unwrap();
    assert!(run(&db, "INSERT OR ROLLBACK INTO t VALUES (1)").is_err());
    run(&db, "BEGIN").unwrap();
    run(&db, "COMMIT").unwrap();
}

#[test]
fn an_idle_transaction_is_rolled_back_and_its_thread_is_told() {
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    run(&db, "BEGIN").unwrap();
    run(&db, "INSERT INTO t VALUES (2)").unwrap();
    // In use, it stays: the limit counts from the last statement.
    for _ in 0..3 {
        thread::sleep(Duration::from_millis(150));
        run(&db, "SELECT 1").unwrap();
    }
    assert!(db.in_transaction());
    thread::sleep(Duration::from_millis(500));
    assert!(!db.in_transaction());
    assert!(matches!(
        run(&db, "INSERT INTO t VALUES (3)"),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    run(&db, "ROLLBACK").unwrap();
    assert_eq!(ids(&db), [1]);
}

#[test]
fn a_long_statement_is_not_idleness() {
    let idle = Duration::from_millis(200);
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(idle)
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    let count = |n: i64| {
        db.query_row(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?1) SELECT count(*) FROM c",
            (n,),
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    // A statement that runs well past the limit, measured on a reader.
    let mut n = 100_000;
    loop {
        let start = std::time::Instant::now();
        count(n);
        if start.elapsed() > idle * 2 {
            break;
        }
        n *= 2;
    }
    run(&db, "BEGIN").unwrap();
    // On the writer, inside the transaction, which is in use all along.
    assert_eq!(count(n), n);
    assert!(db.in_transaction());
    run(&db, "COMMIT").unwrap();
    let session = db.begin_session().unwrap();
    db.session_query_row(
        session,
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?1) SELECT count(*) FROM c",
        (n,),
        |r| r.get::<_, i64>(0),
    )
    .unwrap();
    db.end_session(session, true).unwrap();
}

#[test]
fn writes_queued_behind_a_session_join_the_transaction_queued_before_them() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    // All four wait behind the session, in the order sent.
    let pending = [
        db.execute_async("BEGIN", ()),
        db.execute_async("INSERT INTO t VALUES (2)", ()),
        db.execute_async("INSERT INTO t VALUES (3)", ()),
        db.execute_async("COMMIT", ()),
    ];
    // Once it ends, BEGIN gives this thread the writer, and the rest run in its transaction.
    db.end_session(session, true).unwrap();
    for write in pending {
        block_on(write).unwrap();
    }
    assert!(!db.in_transaction());
    assert_eq!(committed_ids(&db), [1, 2, 3]);
}

#[test]
fn async_transaction_control_works() {
    let (_dir, db) = open_seeded();
    // Sent together, they run in order and in one transaction.
    let begin = db.execute_async("BEGIN", ());
    let insert = db.execute_async("INSERT INTO t VALUES (2)", ());
    block_on(begin).unwrap();
    block_on(insert).unwrap();
    let rows = block_on(db.query_records_async("SELECT id FROM t", ())).unwrap();
    assert_eq!(rows.len(), 2);
    // These two run on a reader, which could not see the row.
    assert!(matches!(
        block_on(db.query_row_async("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))),
        Err(GkSqliteErrorEnum::InvalidInput(_))
    ));
    block_on(db.execute_async("COMMIT", ())).unwrap();
    assert_eq!(committed_ids(&db), [1, 2]);
}

#[test]
fn a_session_ends_when_its_sql_ends_the_transaction() {
    let (_dir, db) = open_seeded();
    for (ending, kept) in [("ROLLBACK", &[1][..]), ("COMMIT", &[1, 2][..])] {
        let session = db.begin_session().unwrap();
        db.session_execute(session, "INSERT INTO t VALUES (2)", ())
            .unwrap();
        db.session_execute(session, ending, ()).unwrap();
        assert!(db.end_session(session, true).is_err(), "{ending}");
        assert_eq!(ids(&db), kept, "{ending}");
    }
}

#[test]
fn methods_that_cannot_control_transactions_say_so() {
    let (_dir, db) = open_seeded();
    let refused = |result| matches!(result, Err(GkSqliteErrorEnum::UseTransactionApi));
    assert!(refused(db.execute_many("COMMIT", vec![()]).map(drop)));
    assert!(refused(db.query_records("BEGIN", ()).map(drop)));
    assert!(!db.in_transaction());
}

// ==== Panics ====

fn panicked(result: Result<(), GkSqliteErrorEnum>, expected: GkPanicError) -> bool {
    matches!(result, Err(GkSqliteErrorEnum::Panic(code)) if code == expected)
}

#[test]
fn a_panicking_transaction_closure_leaves_the_writer_running() {
    for autocommit in [true, false] {
        let (_dir, db) = open_with(
            GkSqliteConfig::builder()
                .autocommit_mode(autocommit)
                .build()
                .unwrap(),
        );
        run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        let outcome: Result<(), _> = db.transaction(|conn| {
            conn.execute("INSERT INTO t VALUES (1)", [])?;
            panic!("expected by the test")
        });
        assert!(panicked(outcome, GkPanicError::TRANSACTION_BODY));
        run(&db, "INSERT INTO t VALUES (2)").unwrap();
        assert_eq!(ids(&db), [2], "autocommit = {autocommit}");

        // Inside the caller's own transaction, which stays open.
        run(&db, "BEGIN").unwrap();
        run(&db, "INSERT INTO t VALUES (3)").unwrap();
        let outcome: Result<(), _> = db.transaction(|conn| {
            conn.execute("INSERT INTO t VALUES (4)", [])?;
            panic!("expected by the test")
        });
        assert!(panicked(outcome, GkPanicError::TRANSACTION_BODY));
        run(&db, "COMMIT").unwrap();
        assert_eq!(ids(&db), [2, 3]);
    }
}

#[test]
fn a_panicking_connection_hook_is_an_error() {
    let writer = GkSqliteConfig::builder()
        .on_connection_open(|_, _| panic!("expected by the test"))
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hook.db");
    let opened = GkSqliteDb::open(path.to_str().unwrap(), writer).map(drop);
    assert!(panicked(opened, GkPanicError::CONNECTION_HOOK));

    let reader = GkSqliteConfig::builder()
        .on_connection_open(|_, role| {
            assert!(role == GkConnectionRole::Writer, "expected by the test");
            Ok(())
        })
        .build()
        .unwrap();
    let (_dir, db) = open_with(reader);
    let read = db.query_records("SELECT 1", ()).map(drop);
    assert!(panicked(read, GkPanicError::CONNECTION_HOOK));
}

#[test]
fn a_registration_that_panics_on_a_reader_is_named_as_one() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.apply_to_connections(|_, role| {
        assert!(role == GkConnectionRole::Writer, "expected by the test");
        Ok(())
    })
    .unwrap();
    let read = db.query_records("SELECT 1", ()).map(drop);
    assert!(panicked(read, GkPanicError::REGISTRATION));
}

#[test]
fn polling_a_completed_future_is_an_error() {
    let (_dir, db) = open_seeded();
    let mut cx = Context::from_waker(Waker::noop());
    for mut future in [
        db.execute_async("SELECT nope", ()),
        db.execute_async("INSERT INTO t VALUES (2)", ()),
    ] {
        while Pin::new(&mut future).poll(&mut cx).is_pending() {
            thread::yield_now();
        }
        let Poll::Ready(again) = Pin::new(&mut future).poll(&mut cx) else {
            panic!("pending again");
        };
        assert!(panicked(again.map(drop), GkPanicError::FUTURE_POLLED_AGAIN));
    }
}

#[test]
fn a_thread_name_with_a_nul_byte_is_an_error() {
    let options = GkThreadOptions::default().named("bad\0name");
    assert!(options.spawn_thread(0, || {}).is_err());
}

// ==== Failures that must not look like success ====

#[test]
fn a_returning_row_is_not_reported_when_its_commit_fails() {
    let (_dir, db) = open_with_deferred_foreign_keys();
    // The foreign key is checked at COMMIT, which here is the end of the statement.
    let row = db.query_row("INSERT INTO child VALUES (9) RETURNING p", (), |r| {
        r.get::<_, i64>(0)
    });
    assert!(row.is_err(), "reported {row:?} for a row that was not kept");
}

#[test]
fn a_failed_commit_keeps_its_error_code() {
    let (_dir, db) = open_with_deferred_foreign_keys();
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
fn closing_after_a_closure_panic_succeeds() {
    let (_dir, mut db) = open_seeded();
    let outcome: Result<(), _> = db.transaction(|_| panic!("expected by the test"));
    assert!(panicked(outcome, GkPanicError::TRANSACTION_BODY));
    GkSqliteDb::close(&mut db).unwrap();
}

#[test]
fn a_busy_timeout_sqlite_cannot_hold_is_rejected() {
    let built = GkSqliteConfig::builder()
        .busy_timeout(Duration::MAX)
        .build();
    assert!(matches!(built, Err(GkSqliteErrorEnum::InvalidInput(_))));
}

#[test]
fn an_idle_transaction_timeout_must_be_usable() {
    for timeout in [Duration::ZERO, Duration::MAX] {
        let built = GkSqliteConfig::builder()
            .idle_transaction_timeout(timeout)
            .build();
        assert!(
            matches!(built, Err(GkSqliteErrorEnum::InvalidInput(_))),
            "{timeout:?}"
        );
    }
}

#[test]
fn a_transaction_waits_for_another_threads_session() {
    let (_dir, db) = open_seeded();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO t VALUES (2)", ())
        .unwrap();
    thread::scope(|scope| {
        let waiting = scope
            .spawn(|| db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (3)", [])?)));
        thread::sleep(Duration::from_millis(50));
        db.end_session(session, true).unwrap();
        assert_eq!(waiting.join().unwrap().unwrap(), 1);
    });
    assert_eq!(ids(&db), [1, 2, 3]);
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

#[cfg(feature = "hooks")]
#[test]
fn a_closure_that_ends_its_own_transaction_stands_without_batching() {
    for (autocommit, autobatch) in [(true, true), (false, false)] {
        let config = GkSqliteConfig::builder()
            .autocommit_mode(autocommit)
            .autobatch(autobatch)
            .build()
            .unwrap();
        let (_dir, db) = open_with(config);
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
            .unwrap();
        assert_eq!(db.is_autobatch(), autobatch);
        thread::scope(|scope| {
            // Other callers write meanwhile: none shares the closure's transaction, so none is failed by it.
            let writers: Vec<_> = (0..4)
                .map(|n| {
                    let db = &db;
                    scope.spawn(move || {
                        for i in 0..50 {
                            db.execute("INSERT INTO t VALUES (?1)", [1000 + n * 100 + i])
                                .unwrap();
                        }
                    })
                })
                .collect();
            for i in 0..20 {
                let before = db.last_committed();
                db.transaction(move |conn| {
                    conn.execute("INSERT INTO t VALUES (?1)", [i])?;
                    conn.execute_batch("COMMIT")?;
                    Ok(())
                })
                .unwrap_or_else(|e| panic!("autocommit {autocommit}, autobatch {autobatch}: {e}"));
                assert!(
                    db.last_committed() > before,
                    "the closure's commit is published"
                );
            }
            for writer in writers {
                writer.join().unwrap();
            }
        });
        let count: i64 = db
            .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
            .unwrap();
        assert_eq!(count, 20 + 4 * 50);
    }
}

#[test]
fn batching_is_switched_at_run_time() {
    let (_dir, db) = open_seeded();
    assert!(db.is_autobatch());
    db.set_autobatch(false).unwrap();
    assert!(!db.is_autobatch());
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    db.set_autobatch(true).unwrap();
    db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
    assert_eq!(ids(&db), [1, 2, 3]);
}

#[test]
fn a_thread_that_exits_holding_a_transaction_is_rolled_back_at_once() {
    // Idle transactions would take a minute to end: the exit has to be noticed instead.
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_secs(60))
        .busy_timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    thread::scope(|scope| {
        scope
            .spawn(|| {
                db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
                assert!(db.in_transaction());
            })
            .join()
            .unwrap();
    });
    // The thread is gone: the writer rolls its transaction back before this write, which would otherwise wait for
    // it and time out.
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    assert_eq!(ids(&db), [2]);
}

#[test]
fn what_an_exited_thread_left_queued_does_not_commit_on_its_own() {
    static BUSY: AtomicUsize = AtomicUsize::new(0);
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    thread::scope(|scope| {
        let db = &db;
        // Keeps the writer busy while the thread below queues a write and exits.
        let busy = scope.spawn(move || {
            db.apply_to_connections(|_, role| {
                if role == GkConnectionRole::Writer {
                    BUSY.store(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(300));
                }
                Ok(())
            })
            .unwrap();
        });
        scope
            .spawn(move || {
                db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
                while BUSY.load(Ordering::SeqCst) == 0 {
                    thread::yield_now();
                }
                // Queued behind the busy writer; the future is dropped, the write still sent.
                drop(db.execute_async("INSERT INTO t VALUES (2)", ()));
            })
            .join()
            .unwrap();
        busy.join().unwrap();
    });
    // The exited thread's transaction was rolled back, and its queued write with it: neither row is there.
    assert_eq!(ids(&db), Vec::<i64>::new());
    db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
    assert_eq!(ids(&db), [3]);
}

#[test]
fn dropping_the_database_closes_every_threads_reader() {
    let (dir, db) = open_seeded();
    let (opened_tx, opened_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let handle = db.clone();
    // A thread that reads, gives its handle back, then stays alive doing nothing while the database drops.
    let idle = thread::spawn(move || {
        assert_eq!(ids(&handle), [1]);
        drop(handle);
        opened_tx.send(()).unwrap();
        done_rx.recv().unwrap_or(());
    });
    opened_rx.recv().unwrap();
    drop(db);
    // SQLite removes the log when the last connection closes: the idle thread's reader was closed with the database.
    assert!(!dir.path().join("f.db-wal").exists());
    drop(done_tx);
    idle.join().unwrap();
}

#[test]
fn dropping_the_database_closes_this_threads_reader() {
    let (dir, db) = open_seeded();
    assert_eq!(ids(&db), [1]);
    drop(db);
    // SQLite removes the log when the last connection closes.
    assert!(!dir.path().join("f.db-wal").exists());
}

// ==== Writes run on the calling thread ====

#[test]
fn a_write_run_on_the_calling_thread_never_overtakes_its_threads_queued_writes() {
    let (_dir, db) = open_seeded();
    db.execute("CREATE TABLE log (n INTEGER)", ()).unwrap();
    for round in 0..300i64 {
        // Queued first: the write this thread then runs, perhaps itself, must come after them.
        let queued: Vec<_> = (0..3)
            .map(|k| db.execute_async("INSERT INTO log VALUES (?1)", (round * 4 + k,)))
            .collect();
        db.execute("INSERT INTO log VALUES (?1)", (round * 4 + 3,))
            .unwrap();
        for write in queued {
            block_on(write).unwrap();
        }
        // Now and then the writer thread falls asleep, and lends its connection.
        if round % 30 == 0 {
            thread::sleep(Duration::from_millis(2));
        }
    }
    let order = db
        .query_map("SELECT n FROM log ORDER BY rowid", (), |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    assert_eq!(order, (0..1200).collect::<Vec<_>>());
}

#[test]
fn writes_on_the_calling_thread_mix_safely_with_transactions_and_sessions() {
    let (_dir, db) = open_seeded();
    db.execute("CREATE TABLE mix (who INTEGER, n INTEGER)", ())
        .unwrap();
    const ROUNDS: i64 = 200;
    thread::scope(|scope| {
        // Plain writes, which run on their own thread whenever the writer thread sleeps.
        for who in 0..3i64 {
            let db = &db;
            scope.spawn(move || {
                let mut last_seq = 0;
                for n in 0..ROUNDS {
                    let outcome = db
                        .execute("INSERT INTO mix VALUES (?1, ?2)", (who, n))
                        .unwrap();
                    assert!(
                        outcome.seq > last_seq,
                        "{who}: {} after {last_seq}",
                        outcome.seq
                    );
                    last_seq = outcome.seq;
                    if n % 50 == 0 {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            });
        }
        // A transaction in SQL, which holds the writer while it is open.
        let db_sql = &db;
        scope.spawn(move || {
            for n in 0..ROUNDS / 4 {
                run(db_sql, "BEGIN").unwrap();
                db_sql
                    .execute("INSERT INTO mix VALUES (10, ?1)", (n,))
                    .unwrap();
                db_sql
                    .execute("INSERT INTO mix VALUES (10, ?1)", (n,))
                    .unwrap();
                run(db_sql, "COMMIT").unwrap();
            }
        });
        // Closures and sessions.
        let db_tx = &db;
        scope.spawn(move || {
            for n in 0..ROUNDS / 4 {
                db_tx
                    .transaction(move |conn| {
                        Ok(conn.execute("INSERT INTO mix VALUES (11, ?1)", [n])?)
                    })
                    .unwrap();
                let session = db_tx.begin_session().unwrap();
                db_tx
                    .session_execute(session, "INSERT INTO mix VALUES (12, ?1)", (n,))
                    .unwrap();
                db_tx.end_session(session, true).unwrap();
            }
        });
    });
    let count = |who: i64| -> i64 {
        db.query_row("SELECT count(*) FROM mix WHERE who = ?1", (who,), |r| {
            r.get(0)
        })
        .unwrap()
    };
    for who in 0..3 {
        assert_eq!(count(who), ROUNDS, "{who}");
    }
    assert_eq!(count(10), ROUNDS / 2);
    assert_eq!((count(11), count(12)), (ROUNDS / 4, ROUNDS / 4));
    let check: String = db
        .query_row("PRAGMA integrity_check", (), |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

#[test]
fn a_write_run_on_the_calling_thread_is_counted_as_committed() {
    let (_dir, db) = open_seeded();
    for _ in 0..20 {
        // Asleep with nothing to do, the writer thread lends its connection.
        thread::sleep(Duration::from_millis(2));
        let before = db.last_committed();
        let outcome = db.execute("INSERT INTO t (id) VALUES (NULL)", ()).unwrap();
        assert_eq!(outcome.rows, 1);
        assert!(outcome.seq > before);
        assert_eq!(db.last_committed(), outcome.seq);
    }
}

#[test]
fn a_write_from_another_thread_stays_out_of_an_open_transaction() {
    let (_dir, db) = open_seeded();
    db.execute("CREATE TABLE kept (who TEXT)", ()).unwrap();
    // A transaction in SQL, then a session: each is rolled back while another thread writes.
    for holder in ["sql", "session"] {
        let session = match holder {
            "sql" => {
                run(&db, "BEGIN").unwrap();
                None
            }
            _ => Some(db.begin_session().unwrap()),
        };
        let inside = format!("INSERT INTO kept VALUES ('{holder}: rolled back')");
        match session {
            None => run(&db, &inside).unwrap(),
            Some(id) => {
                db.session_execute(id, &inside, ()).unwrap();
            }
        }
        thread::scope(|scope| {
            let other = scope.spawn(|| {
                db.execute(
                    "INSERT INTO kept VALUES (?1)",
                    (format!("{holder}: other"),),
                )
            });
            // The writer thread sleeps meanwhile, with the transaction open: its connection is not lent.
            thread::sleep(Duration::from_millis(100));
            match session {
                None => run(&db, "ROLLBACK").unwrap(),
                Some(id) => {
                    db.end_session(id, false).unwrap();
                }
            }
            other.join().unwrap().unwrap();
        });
    }
    let kept = db
        .query_map("SELECT who FROM kept ORDER BY rowid", (), |r| {
            r.get::<_, String>(0)
        })
        .unwrap();
    assert_eq!(kept, ["sql: other", "session: other"]);
}

#[test]
fn a_session_does_not_overtake_a_write_its_thread_queued_before_it() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (x INTEGER)").unwrap();
    let db: &GkSqliteDb = &db;
    thread::scope(|scope| {
        let (held, is_held) = mpsc::channel();
        let (go, may_go) = mpsc::channel::<()>();
        scope.spawn(move || {
            db.execute_batch("BEGIN IMMEDIATE").unwrap();
            held.send(()).unwrap();
            may_go.recv().unwrap();
            // Long enough for the write and the session below to be queued behind it.
            thread::sleep(Duration::from_millis(200));
            db.execute_batch("COMMIT").unwrap();
        });
        is_held.recv().unwrap();
        let earlier = db.execute_async("INSERT INTO t VALUES (1)", ());
        go.send(()).unwrap();
        let txn = db.unchecked_transaction().unwrap();
        let seen: i64 = txn
            .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
            .unwrap();
        txn.execute("INSERT INTO t VALUES (2)", ()).unwrap();
        txn.commit().unwrap();
        block_on(earlier).unwrap();
        assert_eq!(seen, 1, "the session saw the write queued before it");
        let order: Vec<i64> = db
            .query_map("SELECT x FROM t ORDER BY rowid", (), |r| r.get(0))
            .unwrap();
        assert_eq!(order, [1, 2]);
    });
}

#[test]
fn a_batch_whose_commit_fails_reports_sqlites_message() {
    let config = GkSqliteConfig {
        writer_pragmas: GkSqlitePragmas::writer_default().with_foreign_keys(true),
        ..GkSqliteConfig::default()
    };
    let (_dir, db) = open_with(config);
    db.execute_batch(
        "CREATE TABLE p (id INTEGER PRIMARY KEY);
         CREATE TABLE c (p INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED);",
    )
    .unwrap();
    // Checked at COMMIT, which the writer runs for the batch.
    let failed = block_on(db.execute_async("INSERT INTO c VALUES (7)", ()));
    let message = match failed {
        Err(GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(_, message))) => message,
        other => panic!("{other:?}"),
    };
    assert!(
        message
            .as_deref()
            .is_some_and(|m| m.contains("FOREIGN KEY")),
        "{message:?}"
    );
}

// ==== Reads through a pool ====

mod pooled_reads {
    use super::*;
    use adaptif_gatotkaca_sqlite::{GkDbAsyncRead, GkReadPool, GkThreadPool};
    use std::num::NonZeroUsize;

    fn pool(threads: usize, queue: usize) -> GkReadPool {
        GkReadPool::new(NonZeroUsize::new(threads).unwrap(), queue).unwrap()
    }

    fn thread_name() -> String {
        thread::current().name().unwrap_or("").to_owned()
    }

    /// Holds the pool's one thread in a read until the returned sender is used or dropped.
    fn occupy(db: &GkSqliteDb, pool: &GkReadPool) -> mpsc::Sender<()> {
        let (release, wait) = mpsc::channel::<()>();
        let (started, has_started) = mpsc::channel::<()>();
        drop(db.read_on(pool, move |_| {
            started.send(()).unwrap();
            let _ = wait.recv();
            Ok(())
        }));
        has_started.recv().unwrap();
        release
    }

    #[test]
    fn a_read_runs_on_a_thread_of_the_pool() {
        let (_dir, db) = open_seeded();
        let pool = pool(2, 4);
        let (id, name): (i64, String) =
            block_on(db.query_row_on(&pool, "SELECT id FROM t", (), |row| {
                Ok((row.get(0)?, thread_name()))
            }))
            .unwrap();
        assert_eq!(id, 1);
        assert!(name.starts_with("gk-read-"), "{name}");
        let names = block_on(db.read_on(&pool, |_| Ok(thread_name()))).unwrap();
        assert!(names.starts_with("gk-read-"));
        let ids = block_on(db.query_map_on(&pool, "SELECT id FROM t", (), |r| r.get::<_, i64>(0)))
            .unwrap();
        assert_eq!(ids, [1]);
        // A write with RETURNING still goes to the writer, from the pool's thread.
        let records =
            block_on(db.query_records_on(&pool, "INSERT INTO t VALUES (2) RETURNING id", ()))
                .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            db.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
    }

    #[test]
    fn a_read_waits_in_the_queue_while_every_thread_is_busy() {
        let (_dir, db) = open_seeded();
        let pool = pool(1, 2);
        let release = occupy(&db, &pool);
        let db_ref: &GkSqliteDb = &db;
        thread::scope(|scope| {
            scope.spawn(move || {
                thread::sleep(Duration::from_millis(100));
                release.send(()).unwrap();
            });
            // Handing the read over does not wait; its future does.
            let started = std::time::Instant::now();
            let read = db_ref.read_on(&pool, |_| Ok(thread_name()));
            assert!(
                started.elapsed() < Duration::from_millis(50),
                "the hand-over waited"
            );
            let name = block_on(read).unwrap();
            assert!(name.starts_with("gk-read-"));
            assert!(
                started.elapsed() >= Duration::from_millis(50),
                "it ran before the thread was free"
            );
        });
    }

    #[test]
    fn a_waiting_read_takes_whichever_thread_frees_first() {
        let (_dir, db) = open_seeded();
        let pool = pool(2, 2);
        let release_a = occupy(&db, &pool);
        let release_b = occupy(&db, &pool);
        let db_ref: &GkSqliteDb = &db;
        thread::scope(|scope| {
            scope.spawn(move || {
                thread::sleep(Duration::from_millis(50));
                release_b.send(()).unwrap();
            });
            // The other thread stays busy until after this read: it must not wait for that one.
            let name = block_on(db_ref.read_on(&pool, |_| Ok(thread_name()))).unwrap();
            assert!(name.starts_with("gk-read-"));
        });
        release_a.send(()).unwrap();
    }

    #[test]
    fn a_pooled_read_is_refused_inside_the_threads_transaction() {
        let (_dir, db) = open_seeded();
        let pool = pool(1, 1);
        db.execute_batch("BEGIN; INSERT INTO t VALUES (2);")
            .unwrap();
        let read =
            block_on(db.query_row_on(&pool, "SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0)));
        assert!(
            matches!(read, Err(GkSqliteErrorEnum::InvalidInput(_))),
            "{read:?}"
        );
        db.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn a_read_the_pool_drops_ends_its_future_with_an_error() {
        let (_dir, db) = open_seeded();
        struct GkRefuse;
        impl GkDbAsyncRead for GkRefuse {
            fn spawn_read<R: Send + 'static>(
                &self,
                read: impl FnOnce() -> R + Send + 'static,
            ) -> impl std::future::Future<Output = Option<R>> + Send + 'static {
                drop(read);
                std::future::ready(None)
            }
        }
        let read = block_on(db.read_on(&GkRefuse, |_| Ok(1)));
        assert!(
            matches!(read, Err(GkSqliteErrorEnum::ReadNotRun)),
            "{read:?}"
        );
    }

    #[test]
    fn a_panicking_read_is_an_error_and_the_thread_goes_on() {
        let (_dir, db) = open_seeded();
        let pool = pool(1, 4);
        let read: Result<(), _> = block_on(db.read_on(&pool, |_| panic!("expected by the test")));
        assert!(panicked(read, GkPanicError::POOLED_READ));
        let id: i64 =
            block_on(db.query_row_on(&pool, "SELECT id FROM t", (), |r| r.get(0))).unwrap();
        assert_eq!(id, 1);
    }

    #[test]
    fn dropping_the_pool_runs_what_was_queued() {
        let (_dir, db) = open_seeded();
        let pool = self::pool(1, 8);
        // The one thread is held, so that the reads are still queued when the pool is dropped.
        let release = occupy(&db, &pool);
        let reads: Vec<_> = (0..12)
            .map(|_| db.query_row_on(&pool, "SELECT id FROM t", (), |r| r.get::<_, i64>(0)))
            .collect();
        let releaser = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            release.send(()).unwrap();
        });
        drop(pool);
        releaser.join().unwrap();
        for read in reads {
            assert_eq!(block_on(read).unwrap(), 1);
        }
    }

    #[test]
    fn a_thread_pool_given_to_the_read_pool_outlives_it() {
        let (_dir, db) = open_seeded();
        let shared = GkThreadPool::new(1);
        let reads = GkReadPool::from_threadpool(shared.clone());
        // Other work of the application's, on the same threads.
        let thread = block_on(reads.get_threadpool().spawn(|| thread::current().id())).unwrap();
        let read = db.read_on(&reads, |_| Ok(thread::current().id()));
        drop(reads);
        assert_eq!(block_on(read).unwrap(), thread);
        assert_eq!(block_on(shared.spawn(|| 7)).unwrap(), 7, "still running");

        // Shut down by the application: a read handed over afterwards is not run.
        let reads = GkReadPool::from_threadpool(shared.clone());
        shared.shutdown_timeout(Duration::MAX);
        let read = block_on(db.read_on(&reads, |_| Ok(())));
        assert!(
            matches!(read, Err(GkSqliteErrorEnum::ReadNotRun)),
            "{read:?}"
        );
    }

    #[test]
    fn dropping_a_read_pool_that_made_its_threads_shuts_them_down() {
        let reads = pool(2, 4);
        assert_eq!(reads.threads(), 2);
        let shared = reads.get_threadpool().clone();
        drop(reads);
        assert_eq!(shared.stats().threads, 0);
    }

    #[test]
    fn a_read_keeps_its_database_open_until_it_has_run() {
        let dir = tempfile::tempdir().unwrap();
        let db = GkSqliteDb::open(
            dir.path().join("kept.db").to_str().unwrap(),
            GkSqliteConfig::default(),
        )
        .unwrap();
        db.execute_batch("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (5)")
            .unwrap();
        let pool = pool(1, 4);
        let release = occupy(&db, &pool);
        let read = db.query_row_on(&pool, "SELECT id FROM t", (), |r| r.get::<_, i64>(0));
        // The caller's handle goes; the queued read still has one.
        drop(db);
        release.send(()).unwrap();
        assert_eq!(block_on(read).unwrap(), 5);
    }

    #[test]
    fn reads_from_many_threads_all_run() {
        const THREADS: usize = 8;
        const READS: usize = 200;
        let (_dir, db) = open_seeded();
        let pool = pool(2, 3);
        let ran = AtomicUsize::new(0);
        let (db_ref, pool_ref, ran_ref): (&GkSqliteDb, &GkReadPool, &AtomicUsize) =
            (&db, &pool, &ran);
        thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(move || {
                    // Several in flight from each thread, so spawning threads meet in the pool's seats.
                    for _ in 0..READS / 4 {
                        let reads: Vec<_> = (0..4)
                            .map(|_| {
                                db_ref.query_row_on(pool_ref, "SELECT id FROM t", (), |r| {
                                    r.get::<_, i64>(0)
                                })
                            })
                            .collect();
                        for read in reads {
                            assert_eq!(block_on(read).unwrap(), 1);
                            ran_ref.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(ran.load(Ordering::Relaxed), THREADS * READS);
    }

    #[test]
    fn a_database_taken_out_of_its_gkarc_refuses_reads_that_would_outlive_the_call() {
        let (_dir, db) = open_seeded();
        let pool = pool(1, 4);
        // The only handle: the database comes out by value, and no longer lives where its handles pointed.
        let owned = GkArc::try_unwrap(db).ok().expect("the only handle");
        let read = block_on(owned.read_on(&pool, |_| Ok(1)));
        assert!(
            matches!(read, Err(GkSqliteErrorEnum::InvalidInput(_))),
            "{read:?}"
        );
        let begun = block_on(owned.transaction_async());
        assert!(
            matches!(begun, Err(GkSqliteErrorEnum::InvalidInput(_))),
            "{:?}",
            begun.err()
        );
        // Everything that runs on the calling thread still works, and the database closes as usual.
        assert_eq!(
            owned
                .query_row("SELECT id FROM t", (), |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        drop(owned);
    }

    #[test]
    fn a_busy_pool_does_not_block_a_task_that_forbids_blocking() {
        let (_dir, db) = open_seeded();
        let pool = pool(1, 2);
        let release = occupy(&db, &pool);
        let db_ref: &GkSqliteDb = &db;
        thread::scope(|scope| {
            scope.spawn(move || {
                thread::sleep(Duration::from_millis(50));
                release.send(()).unwrap();
            });
            // The task hands the read over and awaits it: no blocking call, so no panic.
            let read = block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
                db_ref.read_on(&pool, |_| Ok(thread_name())).await
            }));
            assert!(read.unwrap().starts_with("gk-read-"));
        });
    }
}

// ==== Async API under gk_forbid_blocking ====

#[test]
fn the_async_api_never_blocks_a_task_that_forbids_it() {
    let (_dir, db) = open_seeded();
    let pool =
        adaptif_gatotkaca_sqlite::GkReadPool::new(std::num::NonZeroUsize::new(2).unwrap(), 4)
            .unwrap();
    let db_ref: &GkSqliteDb = &db;
    let total = block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
        db_ref
            .execute_async("INSERT INTO t VALUES (?1)", (2,))
            .await
            .unwrap();
        let mut txn = db_ref.transaction_async().await.unwrap();
        txn.execute("INSERT INTO t VALUES (3)", ()).await.unwrap();
        txn.commit().await.unwrap();
        let pooled = db_ref
            .query_row_on(&pool, "SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .await
            .unwrap();
        let here = db_ref
            .query_row_async("SELECT sum(id) FROM t", (), |r| r.get::<_, i64>(0))
            .await
            .unwrap();
        (pooled, here)
    }));
    assert_eq!(total, (3, 6));
}

#[test]
fn a_blocking_reply_wait_refuses_to_block_a_task_that_forbids_it() {
    let (reply, answer) = adaptif_gatotkaca_sqlite::reply::reply_channel::<u8>();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
            answer.wait()
        }))
    }));
    assert!(panicked.is_err(), "the wait would have blocked the task");
    // A value already there is taken without waiting.
    let (reply_b, answer_b) = adaptif_gatotkaca_sqlite::reply::reply_channel::<u8>();
    reply_b.send(7);
    let got = block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
        answer_b.wait()
    }));
    assert_eq!(got, Ok(7));
    drop(reply);
}

// ==== Async transaction guards ====

mod async_guards {
    use super::*;
    use adaptif_gatotkaca_sqlite::GkAsyncTransaction;
    use std::time::Instant;

    /// A database that would hold an abandoned session for a minute, so that a test sees one left behind.
    fn open_strict() -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
        let (dir, db) = open_with(
            GkSqliteConfig::builder()
                .busy_timeout(Duration::from_secs(10))
                .idle_transaction_timeout(Duration::from_secs(60))
                .build()
                .unwrap(),
        );
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
            .unwrap();
        (dir, db)
    }

    fn count(db: &GkSqliteDb) -> i64 {
        db.query_row("SELECT count(*) FROM t", (), |r| r.get(0))
            .unwrap()
    }

    /// A write that must not wait for a session someone left open.
    fn writes_at_once(db: &GkSqliteDb, id: i64) {
        let started = Instant::now();
        db.execute("INSERT INTO t VALUES (?1)", (id,)).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the writer was held"
        );
    }

    #[test]
    fn the_guard_is_send_and_static_and_reads_its_own_writes() {
        fn send_static<T: Send + 'static>(_: &T) {}
        let (_dir, db) = open_strict();
        let mut txn = block_on(db.transaction_async()).unwrap();
        send_static(&txn);
        block_on(txn.execute("INSERT INTO t VALUES (?1)", (1,))).unwrap();
        // Moved to another thread mid-transaction, as a task moves between workers.
        let txn: GkAsyncTransaction = thread::spawn(move || {
            let mut txn = txn;
            let seen =
                block_on(txn.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0)));
            assert_eq!(seen.unwrap(), 1);
            let id = block_on(txn.execute_insert("INSERT INTO t VALUES (2)", ())).unwrap();
            assert_eq!(id, 2);
            txn
        })
        .join()
        .unwrap();
        assert_eq!(count(&db), 0, "nothing committed yet");
        block_on(txn.commit()).unwrap();
        assert_eq!(count(&db), 2);
    }

    #[test]
    fn a_dropped_guard_rolls_back_and_frees_the_writer() {
        let (_dir, db) = open_strict();
        let mut txn = block_on(db.transaction_async()).unwrap();
        block_on(txn.execute("INSERT INTO t VALUES (1)", ())).unwrap();
        drop(txn);
        writes_at_once(&db, 2);
        assert_eq!(count(&db), 1);
        let txn = block_on(db.transaction_async()).unwrap();
        block_on(txn.rollback()).unwrap();
        writes_at_once(&db, 3);
    }

    #[test]
    fn a_begin_dropped_before_its_answer_leaves_no_session() {
        let (_dir, db) = open_strict();
        let mut cx = Context::from_waker(Waker::noop());
        // Made and not polled: nothing is sent, so nothing waits for it.
        let unpolled = db.transaction_async();
        writes_at_once(&db, 200);
        drop(unpolled);
        // Polled once and dropped at once: the writer may begin it before or after the drop.
        for id in 0..50 {
            let mut begin = db.transaction_async();
            let _ = Pin::new(&mut begin).poll(&mut cx);
            drop(begin);
            writes_at_once(&db, id);
        }
        // Dropped while it waits behind another caller's transaction: it is never begun.
        let held = block_on(db.transaction_async()).unwrap();
        let mut waiting = db.transaction_async();
        assert!(Pin::new(&mut waiting).poll(&mut cx).is_pending());
        drop(waiting);
        block_on(held.commit()).unwrap();
        writes_at_once(&db, 100);
        // Answered but not polled again, then dropped: the session it began is rolled back.
        let mut begun = db.transaction_async();
        assert!(Pin::new(&mut begun).poll(&mut cx).is_pending());
        thread::sleep(Duration::from_millis(20));
        drop(begun);
        writes_at_once(&db, 101);
    }

    #[test]
    fn a_guards_futures_borrow_nothing_and_move_between_threads() {
        let (_dir, db) = open_strict();
        let mut txn = block_on(db.transaction_async()).unwrap();
        let inserted = txn.execute_insert(String::from("INSERT INTO t VALUES (9)"), ());
        let select = String::from("SELECT id FROM t");
        let one = txn.query_row(select.clone(), (), |r| r.get::<_, i64>(0));
        let all = txn.query_map(select, (), |r| r.get::<_, i64>(0));
        // Moved to another thread while the guard stays here, as a spawned task's future is.
        let (inserted, one, all) =
            thread::spawn(move || (block_on(inserted), block_on(one), block_on(all)))
                .join()
                .unwrap();
        assert_eq!(
            (inserted.unwrap(), one.unwrap(), all.unwrap()),
            (9, 9, vec![9])
        );
        block_on(txn.rollback()).unwrap();
        assert_eq!(count(&db), 0);
    }

    #[test]
    fn a_transaction_lost_to_idleness_says_so() {
        let (_dir, db) = open_with(
            GkSqliteConfig::builder()
                .idle_transaction_timeout(Duration::from_millis(100))
                .build()
                .unwrap(),
        );
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
            .unwrap();
        let mut txn = block_on(db.transaction_async()).unwrap();
        block_on(txn.execute("INSERT INTO t VALUES (1)", ())).unwrap();
        thread::sleep(Duration::from_millis(400));
        let ended = block_on(txn.commit());
        assert!(
            matches!(ended, Err(GkSqliteErrorEnum::TransactionAborted)),
            "{ended:?}"
        );
        assert_eq!(count(&db), 0);
        // A rollback of one lost so is what was asked: no error.
        let mut txn = block_on(db.transaction_async()).unwrap();
        block_on(txn.execute("INSERT INTO t VALUES (2)", ())).unwrap();
        thread::sleep(Duration::from_millis(400));
        block_on(txn.rollback()).unwrap();
    }

    #[test]
    fn a_dropped_savepoint_that_cannot_be_undone_fails_the_commit() {
        let (_dir, db) = open_strict();
        let mut txn = block_on(db.transaction_async()).unwrap();
        {
            let mut sp = block_on(txn.savepoint()).unwrap();
            block_on(sp.execute("INSERT INTO t VALUES (1)", ())).unwrap();
            // Released behind the guard's back: its undo cannot find it.
            block_on(sp.execute_batch("RELEASE _gk_sp_1")).unwrap();
        }
        let ended = block_on(txn.commit());
        assert!(
            matches!(ended, Err(GkSqliteErrorEnum::TransactionAborted)),
            "{ended:?}"
        );
        assert_eq!(count(&db), 0, "nothing of it was kept");
        writes_at_once(&db, 1);
    }

    #[test]
    fn savepoints_commit_roll_back_and_undo_when_dropped() {
        let (_dir, db) = open_strict();
        let mut txn = block_on(db.transaction_async()).unwrap();
        {
            let mut kept = block_on(txn.savepoint()).unwrap();
            block_on(kept.execute("INSERT INTO t VALUES (1)", ())).unwrap();
            {
                let mut inner = block_on(kept.savepoint()).unwrap();
                block_on(inner.execute("INSERT INTO t VALUES (2)", ())).unwrap();
                block_on(inner.rollback()).unwrap();
                block_on(inner.execute("INSERT INTO t VALUES (3)", ())).unwrap();
                block_on(inner.commit()).unwrap();
            }
            block_on(kept.commit()).unwrap();
        }
        {
            let mut dropped = block_on(txn.savepoint_with_name("dropped")).unwrap();
            block_on(dropped.execute("INSERT INTO t VALUES (4)", ())).unwrap();
            let mut nested = block_on(dropped.savepoint()).unwrap();
            block_on(nested.execute("INSERT INTO t VALUES (5)", ())).unwrap();
        }
        // Both dropped savepoints are undone before this query runs.
        let ids =
            block_on(txn.query_map("SELECT id FROM t ORDER BY id", (), |r| r.get::<_, i64>(0)))
                .unwrap();
        assert_eq!(ids, [1, 3]);
        // One whose opening future is dropped is undone too.
        drop(txn.savepoint());
        block_on(txn.execute("INSERT INTO t VALUES (6)", ())).unwrap();
        block_on(txn.commit()).unwrap();
        assert_eq!(count(&db), 3);
        writes_at_once(&db, 7);
    }
}

// ==== Blocking calls under gk_forbid_blocking ====

/// The wait panics, as documented; it must not take the process with it.
#[test]
fn a_blocking_transaction_under_gk_forbid_blocking_is_a_panic_not_an_abort() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    for on_connection in [false, true] {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
                let slow = |_: &mut rusqlite::Connection| {
                    thread::sleep(Duration::from_millis(50));
                    Ok(())
                };
                if on_connection {
                    db.writer_connection(slow)
                } else {
                    db.transaction(slow)
                }
            }))
        }));
        assert!(outcome.is_err());
    }
    db.execute_batch("CREATE TABLE still_works(a)").unwrap();
}

#[test]
fn dropping_the_last_handle_under_gk_forbid_blocking_does_not_panic() {
    for _ in 0..20 {
        let (_dir, db) = open_with(GkSqliteConfig::default());
        thread::sleep(Duration::from_millis(2));
        block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async move {
            drop(db)
        }));
    }
}

#[test]
fn a_database_attached_through_the_writer_connection_can_be_used() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.writer_connection(|conn| {
        Ok(conn.execute_batch("ATTACH ':memory:' AS aux; CREATE TABLE aux.t(x);")?)
    })
    .unwrap();
    db.execute("INSERT INTO aux.t VALUES (1)", ()).unwrap();
    let x: i64 = db
        .query_row("SELECT x FROM aux.t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(x, 1);
    assert!(db.table_exists(Some("aux"), "t").unwrap());
}

#[test]
fn a_busy_timeout_set_later_bounds_the_wait_behind_a_transaction() {
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .busy_timeout(Duration::from_millis(50))
            .build()
            .unwrap(),
    );
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    db.busy_timeout(Duration::from_secs(30)).unwrap();
    let transaction = db.unchecked_transaction().unwrap();
    thread::scope(|scope| {
        let waiting = scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()));
        thread::sleep(Duration::from_millis(300));
        transaction.commit().unwrap();
        waiting.join().unwrap().unwrap();
    });
}

/// While a caller runs a long statement on its own thread, a writer with something to do sleeps until it ends. Linux
/// only: the writer's CPU time is read from `/proc`.
#[cfg(target_os = "linux")]
#[test]
fn the_writer_sleeps_while_a_caller_runs_a_long_statement() {
    /// The user and system ticks (10 ms each) of this process's thread named `name`.
    fn ticks(name: &str) -> u64 {
        std::fs::read_dir("/proc/self/task")
            .unwrap()
            .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("stat")).ok())
            .find_map(|stat| {
                let (head, rest) = stat.rsplit_once(") ")?;
                let mut fields = rest.split(' ').skip(11).map(|f| f.parse::<u64>().ok());
                head.ends_with(name)
                    .then(|| Some(fields.next()?? + fields.next()??))?
            })
            .expect("the writer thread")
    }
    const LONG: &str = "INSERT INTO t SELECT sum(x) FROM (WITH RECURSIVE c(x) AS \
        (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000000) SELECT x FROM c)";
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .writer_thread(GkThreadOptions::default().named("seat-probe"))
            .busy_timeout(Duration::from_secs(60))
            .build()
            .unwrap(),
    );
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    // The writer goes to sleep, and lends its seat.
    thread::sleep(Duration::from_millis(50));
    thread::scope(|scope| {
        let long = scope.spawn(|| {
            let start = std::time::Instant::now();
            db.execute(LONG, ()).unwrap();
            start.elapsed()
        });
        thread::sleep(Duration::from_millis(100));
        let before = ticks("seat-probe-0");
        // Queued behind the long statement: the writer wakes and wants its seat back.
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        let burnt = Duration::from_millis(10 * (ticks("seat-probe-0") - before));
        let long = long.join().unwrap();
        assert!(
            burnt < long / 4,
            "the writer burnt {burnt:?} of a {long:?} statement"
        );
    });
}

#[test]
fn committed_schema_only_leaves_out_what_another_caller_has_not_committed() {
    for committed_only in [false, true] {
        let (_dir, db) = open_with(
            GkSqliteConfig::builder()
                .committed_schema_only(committed_only)
                .build()
                .unwrap(),
        );
        // The writer has a schema of its own: it is asked about what a reader does not find.
        db.execute("CREATE TEMP TABLE mine(a)", ()).unwrap();
        let transaction = db.unchecked_transaction().unwrap();
        transaction.execute("CREATE TABLE theirs(a)", ()).unwrap();
        let seen = thread::scope(|scope| {
            let asked = scope.spawn(|| db.table_exists(None, "theirs").unwrap());
            thread::sleep(Duration::from_millis(100));
            transaction.rollback().unwrap();
            asked.join().unwrap()
        });
        assert_eq!(seen, !committed_only);
        assert!(db.table_exists(None, "mine").unwrap());
    }
}

/// Under `gk_forbid_blocking` a guard's statement panics; dropping the guard on the way out must not abort.
#[test]
fn a_transaction_guard_dropped_under_gk_forbid_blocking_does_not_abort() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let transaction = db.unchecked_transaction().unwrap();
        block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async move {
            for _ in 0..200 {
                transaction.execute("INSERT INTO t VALUES (1)", ()).unwrap();
            }
        }))
    }));
    assert!(outcome.is_err(), "a wait was expected to be refused");
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
}

#[test]
fn a_refused_begin_session_does_not_leave_the_writer_held() {
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .busy_timeout(Duration::from_millis(300))
            .build()
            .unwrap(),
    );
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    for _ in 0..20 {
        thread::sleep(Duration::from_millis(2));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
                db.begin_session().map(|id| drop(db.end_session(id, false)))
            }))
        }));
        db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    }
}

/// A reader's connection runs destructors as it closes; they may use a database.
#[cfg(feature = "functions")]
#[test]
fn closing_a_reader_may_read_another_database() {
    thread_local! {
        static ARMED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }
    static READ: AtomicUsize = AtomicUsize::new(0);
    #[derive(Clone)]
    struct ReadsOnDrop(GkArc<GkSqliteDb>);
    impl Drop for ReadsOnDrop {
        fn drop(&mut self) {
            if ARMED.get()
                && self
                    .0
                    .query_row("SELECT 1", (), |r| r.get::<_, i64>(0))
                    .is_ok()
            {
                READ.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let (_dir_a, a) = open_with(GkSqliteConfig::default());
    let (_dir_b, b) = open_with(GkSqliteConfig::default());
    let probe = ReadsOnDrop(b.clone());
    a.create_scalar_function(
        "probe",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |_| {
            let _ = &probe;
            Ok(1_i64)
        },
    )
    .unwrap();
    // This thread's reader of `a` gets the function.
    let one: i64 = a.query_row("SELECT probe()", (), |r| r.get(0)).unwrap();
    assert_eq!(one, 1);
    ARMED.set(true);
    adaptif_gatotkaca_sqlite::GkSqliteReader::close_thread_reader(a.id());
    ARMED.set(false);
    assert_eq!(READ.load(Ordering::SeqCst), 1);
}

/// A message refused by a full queue must not be counted as queued, or the writer never lends its seat again.
#[test]
fn a_send_refused_by_a_full_queue_leaves_nothing_counted() {
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .writer_queue_size(2)
            .build()
            .unwrap(),
    );
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    let transaction = db.unchecked_transaction().unwrap();
    let mut waiting = Vec::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
            for _ in 0..10_000 {
                waiting.push(db.execute_async("INSERT INTO t VALUES (1)", ()));
            }
        }))
    }));
    assert!(outcome.is_err(), "the queue was expected to fill");
    transaction.commit().unwrap();
    for write in waiting {
        block_on(write).unwrap();
    }
    thread::sleep(Duration::from_millis(50));
    // With the writer asleep and nothing queued, this runs on this thread, which waits for nobody.
    block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
        db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    }));
}

#[test]
fn a_temporary_table_made_when_the_writer_opens_can_be_read() {
    let (_dir, db) = open_with(
        GkSqliteConfig::builder()
            .on_connection_open(|conn, role| {
                if role == GkConnectionRole::Writer {
                    conn.execute_batch("CREATE TEMP TABLE made(a); INSERT INTO made VALUES (3)")?;
                }
                Ok(())
            })
            .build()
            .unwrap(),
    );
    let a: i64 = db
        .query_row("SELECT a FROM made", (), |r| r.get(0))
        .unwrap();
    assert_eq!(a, 3);
}

/// SQLite starts a backup over when another connection commits between its steps: under steady writes it must still end.
#[cfg(feature = "backup")]
#[test]
fn a_backup_ends_while_writes_go_on() {
    let (dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch(
        "CREATE TABLE t(a); WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 2000) \
         INSERT INTO t SELECT zeroblob(1000) FROM c",
    )
    .unwrap();
    static STEPS: AtomicUsize = AtomicUsize::new(0);
    static DONE: AtomicUsize = AtomicUsize::new(0);
    thread::scope(|scope| {
        scope.spawn(|| {
            // Stops by itself, so that a backup that cannot keep up still ends and the test reports it.
            while DONE.load(Ordering::SeqCst) == 0 && STEPS.load(Ordering::SeqCst) < 500 {
                db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
            }
        });
        thread::sleep(Duration::from_millis(20));
        let copy = dir.path().join("copy.db");
        db.backup(
            "main",
            &copy,
            Some(|_: rusqlite::backup::Progress| {
                STEPS.fetch_add(1, Ordering::SeqCst);
                thread::sleep(Duration::from_millis(2));
            }),
        )
        .unwrap();
        DONE.store(1, Ordering::SeqCst);
    });
    // About 500 pages, 100 a step.
    let steps = STEPS.load(Ordering::SeqCst);
    assert!(steps < 50, "{steps} steps: the copy kept starting over");
}

#[cfg(feature = "serialize")]
#[test]
fn a_schema_named_with_a_keyword_can_be_serialized_and_looked_into() {
    let (dir, db) = open_with(GkSqliteConfig::default());
    let file = dir.path().join("order.db").to_str().unwrap().to_owned();
    db.apply_to_connections(move |conn, _| {
        conn.execute("ATTACH ?1 AS \"order\"", [&file]).map(drop)
    })
    .unwrap();
    // Every reader has the schema before the table is made.
    assert!(!db.table_exists(Some("order"), "t").unwrap());
    db.writer_connection(|conn| Ok(conn.execute_batch("CREATE TABLE \"order\".t(a)")?))
        .unwrap();
    assert!(db.table_exists(Some("order"), "t").unwrap());
    assert!(!db.serialize("order").unwrap().is_empty());
}

/// A batch refused because the thread's transaction was lost is only looked at: it must change nothing.
#[test]
fn a_refused_batch_changes_no_setting() {
    for refused in [
        "PRAGMA foreign_keys=OFF",
        "ROLLBACK; PRAGMA foreign_keys=OFF",
    ] {
        let (_dir, db) = open_with(
            GkSqliteConfig::builder()
                .idle_transaction_timeout(Duration::from_millis(50))
                .build()
                .unwrap(),
        );
        db.execute_batch("BEGIN; CREATE TABLE t(a)").unwrap();
        thread::sleep(Duration::from_millis(200));
        assert!(matches!(
            db.execute_batch(refused),
            Err(GkSqliteErrorEnum::TransactionAborted)
        ));
        let _ = db.execute_batch("ROLLBACK");
        let on: i64 = db
            .query_row("PRAGMA foreign_keys", (), |r| r.get(0))
            .unwrap();
        assert_eq!(on, 1, "{refused}");
    }
}

#[test]
fn close_reports_a_writer_that_panicked() {
    struct GkPanicWake;
    impl Wake for GkPanicWake {
        fn wake(self: Arc<Self>) {
            panic!("expected by the test");
        }
    }
    let (_dir, mut db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    {
        let transaction = db.unchecked_transaction().unwrap();
        // Queued behind the transaction, so that the waker is in place when the writer answers.
        let waker = Waker::from(Arc::new(GkPanicWake));
        let mut write = std::pin::pin!(db.execute_async("INSERT INTO t VALUES (1)", ()));
        assert!(
            write
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        transaction.commit().unwrap();
        thread::sleep(Duration::from_millis(200));
    }
    assert!(matches!(
        GkSqliteDb::close(&mut db),
        Err(GkSqliteErrorEnum::WriterDead)
    ));
}

/// SQLite calls a `CREATE ... IF NOT EXISTS` or `DROP ... IF EXISTS` of a trigger that would do nothing read-only: it
/// still goes to the writer, whatever the schema said when a reader last looked.
#[test]
fn a_conditional_trigger_statement_goes_to_the_writer_whatever_sqlite_calls_it() {
    const MAKE: &str = "CREATE TRIGGER IF NOT EXISTS tg_cond AFTER INSERT ON t BEGIN SELECT 1; END";
    const DROP: &str = "DROP TRIGGER IF EXISTS tg_cond";
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    for _ in 0..2 {
        db.execute(DROP, ()).unwrap();
        db.execute(MAKE, ()).unwrap();
        db.execute(DROP, ()).unwrap();
        db.execute_batch(DROP).unwrap();
        db.execute_batch(MAKE).unwrap();
        db.execute_batch(MAKE).unwrap();
        db.execute_batch(DROP).unwrap();
    }
    // The same text, remembered, on a database where it has work to do.
    db.execute(MAKE, ()).unwrap();
    let (_other_dir, other) = open_with(GkSqliteConfig::default());
    other.execute_batch("CREATE TABLE t(a)").unwrap();
    other.execute(MAKE, ()).unwrap();
}

#[test]
fn a_temporary_table_made_by_execute_many_is_read_back() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_many("CREATE TEMP TABLE tt_many(a)", vec![()])
        .unwrap();
    let rows: i64 = db
        .query_row("SELECT count(*) FROM tt_many", (), |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

/// The writer is told of a thread's exit by nothing: it looks, while something waits for that thread's transaction.
#[test]
fn a_write_already_waiting_runs_when_the_transaction_holder_exits() {
    let config = GkSqliteConfig {
        busy_timeout: Duration::from_secs(5),
        idle_transaction_timeout: Duration::from_secs(60),
        ..GkSqliteConfig::default()
    };
    let (_dir, db) = open_with(config);
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    let held = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
            held.wait();
            // Long enough for the write below to be waiting when this thread exits.
            std::thread::sleep(Duration::from_millis(200));
        });
        held.wait();
        db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    });
    let rows: i64 = db
        .query_row("SELECT sum(a) FROM t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 2);
}

/// Runs a statement SQLite answers by rolling the whole transaction back, and ignores its error.
fn swallow_a_rollback(conn: &rusqlite::Connection, id: i64) {
    let sql = "INSERT OR ROLLBACK INTO t VALUES (?1)";
    conn.execute(sql, [id]).unwrap();
    conn.execute(sql, [id]).unwrap_err();
}

/// A closure whose transaction SQLite rolled back is not answered `Ok`, and nothing it runs afterwards is kept.
#[test]
fn a_closure_that_ignores_a_rollback_fails_and_keeps_nothing() {
    for autocommit in [true, false] {
        let config = GkSqliteConfig {
            autocommit_mode: autocommit,
            ..GkSqliteConfig::default()
        };
        let (_dir, db) = open_with(config);
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        let outcome = db.transaction(|conn| {
            swallow_a_rollback(conn, 1);
            // On its own, outside the transaction that is gone: refused.
            assert!(conn.execute("INSERT INTO t VALUES (2)", []).is_err());
            Ok(())
        });
        assert!(
            matches!(outcome, Err(GkSqliteErrorEnum::TransactionAborted)),
            "autocommit = {autocommit}: {outcome:?}"
        );
        db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
        assert_eq!(ids(&db), [3], "autocommit = {autocommit}");
    }
}

/// Inside the caller's own transaction the loss is the thread's too: what it sends next must not commit on its own.
#[test]
fn a_closure_that_ignores_a_rollback_aborts_the_callers_transaction() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    for on_connection in [false, true] {
        db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
        let body = |conn: &mut rusqlite::Connection| {
            swallow_a_rollback(conn, 10);
            Ok(())
        };
        let outcome = if on_connection {
            db.writer_connection(body)
        } else {
            db.transaction(|conn| {
                swallow_a_rollback(conn, 10);
                Ok(())
            })
        };
        assert!(matches!(
            outcome,
            Err(GkSqliteErrorEnum::TransactionAborted)
        ));
        assert!(matches!(
            db.execute("INSERT INTO t VALUES (2)", ()),
            Err(GkSqliteErrorEnum::TransactionAborted)
        ));
        db.execute_batch("ROLLBACK").unwrap();
        assert!(ids(&db).is_empty(), "on_connection = {on_connection}");
    }
}

/// A closure that commits and then fails: the commit stands and is published.
#[cfg(feature = "hooks")]
#[test]
fn a_commit_made_by_a_failing_closure_is_published() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    let before = db.last_committed();
    let outcome: Result<(), _> = db.transaction(|conn| {
        conn.execute_batch("INSERT INTO t VALUES (1); COMMIT")?;
        Err(GkSqliteErrorEnum::InvalidInput("after the commit"))
    });
    assert!(matches!(outcome, Err(GkSqliteErrorEnum::InvalidInput(_))));
    assert!(db.last_committed() > before);
    assert_eq!(ids(&db), [1]);
}

/// Writes batched ahead of a closure that commits are in its commit, and are answered as committed.
#[cfg(feature = "hooks")]
#[test]
fn writes_batched_ahead_of_a_committing_closure_succeed() {
    let config = GkSqliteConfig {
        autocommit_mode: false,
        ..GkSqliteConfig::default()
    };
    let (_dir, db) = open_with(config);
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let holder = db.clone();
    let holding = thread::spawn(move || {
        holder.transaction(move |_| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    started_rx.recv().unwrap();
    let ahead = db.execute_async("INSERT INTO t VALUES (1)", ());
    let committer = db.clone();
    let committing =
        thread::spawn(move || committer.transaction(|conn| Ok(conn.execute_batch("COMMIT")?)));
    // So that it shares the batch. Arriving later only makes the test see less, never fail.
    thread::sleep(Duration::from_millis(100));
    release_tx.send(()).unwrap();
    holding.join().unwrap().unwrap();
    committing.join().unwrap().unwrap();
    block_on(ahead).expect("committed by the closure behind it");
    assert_eq!(ids(&db), [1]);
}

/// Without the `hooks` feature a closure cannot end the transaction it runs in: the attempt is refused, the call fails
/// and nothing the closure did is kept.
#[cfg(not(feature = "hooks"))]
#[test]
fn without_hooks_a_closure_that_ends_its_transaction_fails_and_keeps_nothing() {
    for autocommit in [true, false] {
        for sql in ["COMMIT", "END", "ROLLBACK"] {
            let config = GkSqliteConfig {
                autocommit_mode: autocommit,
                ..GkSqliteConfig::default()
            };
            let (_dir, db) = open_with(config);
            db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
                .unwrap();
            // The error ignored.
            let outcome = db.transaction(move |conn| {
                conn.execute("INSERT INTO t VALUES (1)", [])?;
                let _ = conn.execute_batch(sql);
                assert!(conn.execute("INSERT INTO t VALUES (2)", []).is_err());
                Ok(())
            });
            let case = format!("{sql}, autocommit = {autocommit}");
            assert!(
                matches!(outcome, Err(GkSqliteErrorEnum::TransactionAborted)),
                "{case}: {outcome:?}"
            );
            // The error passed on: `COMMIT` is refused, and says so the same way.
            if sql != "ROLLBACK" {
                let outcome: Result<(), _> = db.transaction(move |conn| {
                    conn.execute("INSERT INTO t VALUES (4)", [])?;
                    Ok(conn.execute_batch(sql)?)
                });
                assert!(
                    matches!(outcome, Err(GkSqliteErrorEnum::TransactionAborted)),
                    "{case}: {outcome:?}"
                );
            }
            db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
            assert_eq!(ids(&db), [3], "{case}");
        }
    }
}

/// The same inside the caller's own transaction, also when nothing was written in it, which SQLite commits without
/// asking its commit hook.
#[cfg(not(feature = "hooks"))]
#[test]
fn without_hooks_a_closure_cannot_commit_the_callers_transaction() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    for (begin, on_connection) in [
        ("BEGIN; INSERT INTO t VALUES (1)", false),
        ("BEGIN; INSERT INTO t VALUES (1)", true),
        ("BEGIN", false),
        ("BEGIN", true),
    ] {
        db.execute_batch(begin).unwrap();
        let outcome = if on_connection {
            db.writer_connection(|conn| {
                let _ = conn.execute_batch("COMMIT");
                Ok(())
            })
        } else {
            db.transaction(|conn| {
                let _ = conn.execute_batch("COMMIT");
                Ok(())
            })
        };
        let case = format!("{begin}, on_connection = {on_connection}");
        assert!(
            matches!(outcome, Err(GkSqliteErrorEnum::TransactionAborted)),
            "{case}: {outcome:?}"
        );
        assert!(
            matches!(
                db.execute("INSERT INTO t VALUES (2)", ()),
                Err(GkSqliteErrorEnum::TransactionAborted)
            ),
            "{case}"
        );
        db.execute_batch("ROLLBACK").unwrap();
        assert!(ids(&db).is_empty(), "{case}");
    }
    // Outside any transaction the connection is the closure's own: it may begin and commit.
    db.writer_connection(|conn| Ok(conn.execute_batch("BEGIN; INSERT INTO t VALUES (5); COMMIT")?))
        .unwrap();
    assert_eq!(ids(&db), [5]);
}

/// The queue keeps order per producer only: messages other threads send after a thread exited can be taken before what
/// that thread sent before it did, which must still not run on its own.
#[test]
fn what_an_exited_thread_queued_never_runs_outside_its_transaction() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(v); CREATE TABLE u(v); CREATE TABLE s(v)")
        .unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let mut leaked = 0i64;
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..64 {
                        drop(db.execute_async("INSERT INTO u VALUES (1)", ()));
                    }
                    db.execute("INSERT INTO u VALUES (1)", ()).ok();
                }
            });
        }
        for _ in 0..40 {
            thread::scope(|exiting| {
                exiting.spawn(|| {
                    db.execute("BEGIN", ()).unwrap();
                    drop(db.execute_async(
                        "INSERT INTO s WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<20000) \
                         SELECT sum(x) FROM c",
                        (),
                    ));
                    for _ in 0..200 {
                        drop(db.execute_async("INSERT INTO t VALUES (1)", ()));
                    }
                });
            });
            thread::sleep(Duration::from_millis(15));
            leaked = db
                .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
                .unwrap();
            if leaked > 0 {
                break;
            }
        }
        stop.store(true, Ordering::Relaxed);
    });
    assert_eq!(
        leaked, 0,
        "rows of a rolled back transaction were committed"
    );
}

#[test]
fn dropping_the_database_does_not_run_what_waits_behind_a_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drop.db");
    let path = path.to_str().unwrap();
    let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
    let waiting = thread::scope(|scope| {
        scope
            .spawn(|| db.execute_async("INSERT INTO t VALUES (2)", ()))
            .join()
            .unwrap()
    });
    drop(db);
    assert!(block_on(waiting).is_err());
    let db = GkSqliteDb::open(path, GkSqliteConfig::default()).unwrap();
    assert!(ids(&db).is_empty());
}

#[test]
fn execute_many_counts_only_the_rows_it_changed() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a)").unwrap();
    db.execute("INSERT INTO t VALUES (1), (2), (3)", ())
        .unwrap();
    let outcome = db
        .execute_many("DROP TABLE IF EXISTS absent", vec![(), ()])
        .unwrap();
    assert_eq!(outcome.rows, 0);
}

/// With the `hooks` feature a closure may commit. What it runs afterwards is plain autocommit: a failure there loses
/// nothing of the committed transaction.
#[cfg(feature = "hooks")]
#[test]
fn what_a_closure_runs_after_its_commit_is_its_own() {
    for autocommit in [true, false] {
        let config = GkSqliteConfig {
            autocommit_mode: autocommit,
            ..GkSqliteConfig::default()
        };
        let (_dir, db) = open_with(config);
        db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        db.transaction(|conn| {
            conn.execute("INSERT INTO t VALUES (1)", [])?;
            conn.execute_batch("COMMIT")?;
            conn.execute("INSERT INTO t VALUES (1)", []).unwrap_err();
            conn.execute("INSERT INTO t VALUES (2)", [])?;
            // A dry run.
            conn.execute_batch("BEGIN; INSERT INTO t VALUES (9); ROLLBACK")?;
            Ok(())
        })
        .unwrap();
        assert_eq!(ids(&db), [1, 2], "autocommit = {autocommit}");
        // A transaction begun after the commit is kept only if the closure succeeds.
        let failed: Result<(), _> = db.transaction(|conn| {
            conn.execute_batch(
                "INSERT INTO t VALUES (3); COMMIT; BEGIN; INSERT INTO t VALUES (4)",
            )?;
            Err(GkSqliteErrorEnum::InvalidInput("after the commit"))
        });
        assert!(matches!(failed, Err(GkSqliteErrorEnum::InvalidInput(_))));
        db.execute("INSERT INTO t VALUES (5)", ()).unwrap();
        assert_eq!(ids(&db), [1, 2, 3, 5], "autocommit = {autocommit}");
        // The same inside the thread's own transaction.
        db.execute_batch("BEGIN").unwrap();
        db.writer_connection(|conn| {
            conn.execute_batch("INSERT INTO t VALUES (6); COMMIT")?;
            conn.execute("INSERT INTO t VALUES (6)", []).unwrap_err();
            Ok(())
        })
        .unwrap();
        db.execute("INSERT INTO t VALUES (7)", ()).unwrap();
        assert_eq!(ids(&db), [1, 2, 3, 5, 6, 7], "autocommit = {autocommit}");
    }
}

fn failed() -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::InvalidInput("by the test")
}

/// Inside the thread's own transaction a connection closure is atomic, as a `transaction` closure is.
#[test]
fn a_failing_connection_closure_keeps_nothing_in_the_threads_transaction() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
    let outcome: Result<(), _> = db.writer_connection(|conn| {
        conn.execute("INSERT INTO t VALUES (2)", [])?;
        Err(failed())
    });
    assert!(outcome.is_err());
    let outcome: Result<(), _> = db.writer_connection(|conn| {
        conn.execute("INSERT INTO t VALUES (3)", [])?;
        panic!("expected by the test")
    });
    assert!(outcome.is_err());
    db.execute_batch("COMMIT").unwrap();
    assert_eq!(ids(&db), [1]);
}

/// A closure that rolls back past its own savepoint and fails takes the thread's transaction with it: the thread is
/// told.
#[test]
fn a_closure_that_cannot_be_undone_alone_aborts_the_threads_transaction() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (1); SAVEPOINT a")
        .unwrap();
    let outcome: Result<(), _> = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (2)", [])?;
        conn.execute_batch("ROLLBACK TO a")?;
        Err(failed())
    });
    assert!(outcome.is_err());
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (3)", ()),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    db.execute_batch("ROLLBACK").unwrap();
    assert!(ids(&db).is_empty());
}

#[test]
fn a_closures_savepoint_is_not_the_writers() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    let outcome: Result<(), _> = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (1)", [])?;
        conn.execute_batch("SAVEPOINT gk_sp")?;
        conn.execute("INSERT INTO t VALUES (2)", [])?;
        Err(failed())
    });
    assert!(outcome.is_err());
    assert!(ids(&db).is_empty());
}

#[test]
fn a_connection_closure_after_a_lost_transaction_is_refused_until_acknowledged() {
    let config = GkSqliteConfig {
        idle_transaction_timeout: Duration::from_millis(50),
        ..GkSqliteConfig::default()
    };
    let (_dir, db) = open_with(config);
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute_batch("BEGIN; INSERT INTO t VALUES (1)").unwrap();
    thread::sleep(Duration::from_millis(300));
    let outcome = db.writer_connection(|conn| Ok(conn.execute("INSERT INTO t VALUES (2)", [])?));
    assert!(
        matches!(outcome, Err(GkSqliteErrorEnum::TransactionAborted)),
        "{outcome:?}"
    );
    db.execute_batch("ROLLBACK").unwrap();
    db.writer_connection(|conn| Ok(conn.execute("INSERT INTO t VALUES (3)", [])?))
        .unwrap();
    assert_eq!(ids(&db), [3]);
}

/// A savepoint guard that cannot undo its writes when dropped takes the transaction with it, rather than leave them
/// for `commit`.
#[cfg(feature = "hooks")]
#[test]
fn a_dropped_savepoint_that_cannot_be_undone_is_never_committed() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Savepoint {
            operation: TransactionOperation::Rollback,
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    let mut transaction = db.unchecked_transaction().unwrap();
    {
        let savepoint = transaction.savepoint().unwrap();
        savepoint.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    }
    let committed = transaction.commit();
    assert!(
        matches!(committed, Err(GkSqliteErrorEnum::TransactionAborted)),
        "{committed:?}"
    );
    assert!(ids(&db).is_empty());
}

/// A WAL hook runs after the commit: its failure must not report committed writes as lost.
#[cfg(feature = "hooks")]
#[test]
fn a_failing_wal_hook_does_not_fail_committed_writes() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    db.wal_hook(Some(|_: &mut rusqlite::hooks::Wal, _: std::ffi::c_int| {
        Err(rusqlite::Error::InvalidQuery)
    }))
    .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (2)", [])?))
        .unwrap();
    assert_eq!(ids(&db), [1, 2]);
}
