//! Reads through a `GkReadPool` over `adaptif-gatotkaca-threadpool`'s `GkThreadPool`. Every wait is bounded.

// ==== Import Definition ====

use crate::fixtures::block_on;
use crate::fixtures::open_with;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkArc, GkDbAsyncRead, GkErrorCause, GkReadPool, GkSqliteConfig, GkSqliteDb, GkSqliteError,
    GkSqliteErrorCode,
};
use adaptif_gatotkaca_threadpool::GkThreadPool;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

// ==== Helpers ====

fn open_table(config: GkSqliteConfig) -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let (dir, db) = open_with(config);
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
        .unwrap();
    (dir, db)
}

/// One row with id 1.
fn open_seeded() -> (tempfile::TempDir, GkArc<GkSqliteDb>) {
    let (dir, db) = open_table(GkSqliteConfig::default());
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    (dir, db)
}

fn pool(threads: usize, queue: usize) -> GkReadPool<GkThreadPool> {
    let pool = GkThreadPool::builder()
        .core_threads(threads)
        .max_threads(threads)
        .keep_alive(None)
        .queue_capacity(queue)
        .thread_name("gk-read")
        .build()
        .unwrap();
    GkReadPool::with_pool(pool)
}

fn thread_name() -> String {
    thread::current().name().unwrap_or("").to_owned()
}

/// Holds the pool's one thread in a read until the returned sender is used or dropped.
fn occupy(db: &GkSqliteDb, pool: &GkReadPool<GkThreadPool>) -> mpsc::Sender<()> {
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
    let ids =
        block_on(db.query_map_on(&pool, "SELECT id FROM t", (), |r| r.get::<_, i64>(0))).unwrap();
    assert_eq!(ids, [1]);
    // A write with RETURNING still goes to the writer, from the pool's thread.
    let records =
        block_on(db.query_records_on(&pool, "INSERT INTO t VALUES (2) RETURNING id", ())).unwrap();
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
    static RELEASED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    let release = occupy(&db, &pool);
    let db_ref: &GkSqliteDb = &db;
    let (handed, was_handed) = mpsc::channel::<()>();
    thread::scope(|scope| {
        // The pool's one thread is freed once the read is handed over, or after 10 s if the hand-over waits.
        scope.spawn(move || {
            let _ = was_handed.recv_timeout(Duration::from_secs(10));
            RELEASED.store(true, Ordering::SeqCst);
            release.send(()).unwrap();
        });
        // Handing the read over does not wait; its future does.
        let read = db_ref.read_on(&pool, |_| {
            Ok((thread_name(), RELEASED.load(Ordering::SeqCst)))
        });
        assert!(!RELEASED.load(Ordering::SeqCst), "the hand-over waited");
        handed.send(()).unwrap();
        let (name, ran_after_release) = block_on(read).unwrap();
        assert!(name.starts_with("gk-read-"));
        assert!(ran_after_release, "it ran before the thread was free");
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
        matches!(
            read,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::INVALID_INPUT,
                ..
            })
        ),
        "{read:?}"
    );
    db.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn a_panicking_read_is_an_error_and_the_thread_goes_on() {
    let (_dir, db) = open_seeded();
    let pool = pool(1, 4);
    let read: Result<(), _> = block_on(db.read_on(&pool, |_| panic!("expected by the test")));
    // The panic's own text is the cause: a fixed one as it is, without a copy.
    assert!(
        matches!(
            &read,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_POOLED_READ,
                cause: GkErrorCause::Text("expected by the test"),
            })
        ),
        "{read:?}"
    );
    let read: Result<(), _> =
        block_on(db.read_on(&pool, |_| panic!("expected: {}", std::hint::black_box(7))));
    assert!(
        matches!(
            &read,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_POOLED_READ,
                cause: GkErrorCause::Message(text),
            }) if text == "expected: 7"
        ),
        "{read:?}"
    );
    let id: i64 = block_on(db.query_row_on(&pool, "SELECT id FROM t", (), |r| r.get(0))).unwrap();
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
    let reads = GkReadPool::with_pool(shared.clone());
    // Other work of the application's, on the same threads.
    let thread = block_on(reads.get_threadpool().spawn(|| thread::current().id())).unwrap();
    let read = db.read_on(&reads, |_| Ok(thread::current().id()));
    drop(reads);
    assert_eq!(block_on(read).unwrap(), thread);
    assert_eq!(block_on(shared.spawn(|| 7)).unwrap(), 7, "still running");
    assert!(
        !shared.is_shutdown(),
        "dropping a read pool given a clone shuts nothing down"
    );

    // Shut down by the application: a read handed over afterwards is not run.
    let reads = GkReadPool::with_pool(shared.clone());
    shared.shutdown_timeout(Duration::MAX);
    assert!(
        reads.get_threadpool().is_shutdown(),
        "the read pool sees the shutdown"
    );
    let read = block_on(db.read_on(&reads, |_| Ok(())));
    assert!(
        matches!(
            read,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::READ_NOT_RUN,
                ..
            })
        ),
        "{read:?}"
    );
}

#[test]
fn a_read_pool_given_the_owner_shuts_the_threads_down() {
    let owner = GkThreadPool::new(1);
    let clone = owner.clone();
    assert!(owner.is_my_pool() && !clone.is_my_pool());
    drop(GkReadPool::with_pool(owner));
    // The interface has no call to wait with: the shutdown has begun, and the threads exit on their own.
    assert!(clone.is_shutdown());
    let deadline = Instant::now() + Duration::from_secs(10);
    while clone.stats().threads != 0 {
        assert!(Instant::now() < deadline, "the threads never exited");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn a_read_keeps_its_database_open_until_it_has_run() {
    let dir = crate::fixtures::tempdir();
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
    let (db_ref, pool_ref, ran_ref): (&GkSqliteDb, &GkReadPool<GkThreadPool>, &AtomicUsize) =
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
        matches!(
            read,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::INVALID_INPUT,
                ..
            })
        ),
        "{read:?}"
    );
    let begun = block_on(owned.transaction_async());
    assert!(
        matches!(
            begun,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::INVALID_INPUT,
                ..
            })
        ),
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

#[test]
fn many_threads_spawn_on_one_pool_at_once() {
    static RAN: AtomicUsize = AtomicUsize::new(0);
    const THREADS: usize = 8;
    const SPAWNS: usize = 2_000;
    let reads = pool(2, 2);
    thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                for _ in 0..SPAWNS {
                    drop(reads.spawn_read(|| {
                        RAN.fetch_add(1, Ordering::Relaxed);
                    }));
                }
            });
        }
    });
    // The threads run every queued read before they exit.
    reads.get_threadpool().shutdown_timeout(Duration::MAX);
    assert_eq!(RAN.load(Ordering::Relaxed), THREADS * SPAWNS);
}

#[test]
fn a_pooled_read_never_blocks_a_task_that_forbids_it() {
    let (_dir, db) = open_seeded();
    let pool = pool(2, 4);
    let db_ref: &GkSqliteDb = &db;
    let count = block_on(adaptif_gatotkaca_utils::gk_forbid_blocking(async {
        db_ref
            .query_row_on(&pool, "SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .await
            .unwrap()
    }));
    assert_eq!(count, 1);
}

/// Runs a read at once, on the calling thread, and catches what escapes it as `GkReadPool`'s threads do.
struct GkInline;

impl GkDbAsyncRead for GkInline {
    fn spawn_read<R: Send + 'static>(
        &self,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> impl Future<Output = Option<R>> + Send + 'static {
        std::future::ready(std::panic::catch_unwind(std::panic::AssertUnwindSafe(read)).ok())
    }
}

/// A panic payload that panics again when dropped.
struct GkPanicsOnDrop;

impl Drop for GkPanicsOnDrop {
    fn drop(&mut self) {
        panic!("expected by the test: the payload's drop");
    }
}

#[test]
fn a_pooled_read_whose_panic_payload_panics_when_dropped_still_answers() {
    use std::{
        panic::panic_any,
        task::{Context, Poll, Waker},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("payload.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    let read = db.read_on(&GkInline, |_| -> Result<(), GkSqliteError> {
        panic_any(GkPanicsOnDrop)
    });
    let answer = std::pin::pin!(read).poll(&mut Context::from_waker(Waker::noop()));
    assert!(
        matches!(
            answer,
            Poll::Ready(Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_POOLED_READ,
                ..
            }))
        ),
        "{answer:?}"
    );
}
