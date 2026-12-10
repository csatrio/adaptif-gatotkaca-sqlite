//! Measurement (`--ignored`): reads through a [`GkReadPool`] (`query_row_on`), beside the same reads on the calling
//! thread (`query_row`) and with plain `rusqlite` (one connection per thread), on one file with the same pragmas as
//! `bench_vs_rusqlite`. Numbers are machine-specific.
//!
//! - one at a time: each client awaits every read before the next (the hand-off's round trip);
//! - pipelined: each client keeps `IN_FLIGHT` reads queued before it awaits them (the pool's throughput).
//!
//! It uses only API that has not changed since the pool came, so it also runs on older commits.
//!
//! `cargo test --release --test sqlite_bench_read_pool -- --ignored --nocapture`

// ==== Import Definition ====

use adaptif_gatotkaca_sqlite::rusqlite::{Connection, OpenFlags, params};
use adaptif_gatotkaca_sqlite::{
    GkReadPool, GkSqliteConfig, GkSqliteDb, GkSqlitePragmas, GkWhenFull,
};
use std::{
    future::Future,
    num::NonZeroUsize,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

const ROWS: i64 = 100_000;
const POINT_SQL: &str = "SELECT v, n FROM t WHERE id = ?1";
const MMAP_BYTES: i64 = 268_435_456;
const CACHE_KIB: i64 = 64_000;
/// Threads of the pool.
const POOL_THREADS: usize = 4;
/// Reads each pipelined client keeps queued.
const IN_FLIGHT: usize = 32;
/// Reads per client, one at a time and pipelined.
const SEQUENTIAL: usize = 5_000;
const PIPELINED: usize = 40_000;

// ==== Helpers ====

/// Unparks the polling thread. `Wake` takes an `Arc`: the exception AGENTS.md allows.
struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
        thread::park_timeout(Duration::from_millis(50));
    }
}

fn config() -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .writer_pragmas(
            GkSqlitePragmas::writer_default()
                .with_mmap_size(MMAP_BYTES)
                .with_cache_size_kib(CACHE_KIB),
        )
        .reader_pragmas(
            GkSqlitePragmas::reader_default()
                .with_mmap_size(MMAP_BYTES)
                .with_cache_size_kib(CACHE_KIB),
        )
        .build()
        .unwrap()
}

fn open_rusqlite(path: &str, read_only: bool) -> Connection {
    let flags = if read_only {
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let conn = Connection::open_with_flags(path, flags).unwrap();
    // BRANCH: only a writer sets the journal mode
    if !read_only {
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
    }
    conn.pragma_update(None, "mmap_size", MMAP_BYTES).unwrap();
    conn.pragma_update(None, "cache_size", -CACHE_KIB).unwrap();
    conn.set_prepared_statement_cache_capacity(256);
    conn
}

/// A fresh database file with `ROWS` rows; returns (dir, path).
fn seeded() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.db").to_str().unwrap().to_owned();
    let mut conn = open_rusqlite(&path, false);
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)")
        .unwrap();
    let tx = conn.transaction().unwrap();
    for i in 1..=ROWS {
        tx.execute(
            "INSERT INTO t (id, v, n) VALUES (?1, ?2, ?3)",
            params![i, "payload payload payload", i],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    (dir, path)
}

fn key(client: usize, k: usize) -> i64 {
    1 + ((k * 7919 + client * 131) as i64 % ROWS)
}

/// Runs `body(client)` on `clients` threads started together (no lock: they spin on a flag); reads per second of all
/// of them, `reads` each.
fn timed(clients: usize, reads: usize, body: impl Fn(usize) + Sync) -> f64 {
    let ready = AtomicUsize::new(0);
    let go = AtomicBool::new(false);
    let (ready, go, body) = (&ready, &go, &body);
    let elapsed = thread::scope(|scope| {
        let handles: Vec<_> = (0..clients)
            .map(|client| {
                scope.spawn(move || {
                    ready.fetch_add(1, Ordering::Release);
                    while !go.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    body(client);
                })
            })
            .collect();
        while ready.load(Ordering::Acquire) < clients {
            thread::yield_now();
        }
        let start = Instant::now();
        go.store(true, Ordering::Release);
        for handle in handles {
            handle.join().unwrap();
        }
        start.elapsed()
    });
    (clients * reads) as f64 / elapsed.as_secs_f64()
}

/// The median of 5 runs.
fn median(mut f: impl FnMut() -> f64) -> f64 {
    let mut runs: Vec<f64> = (0..5).map(|_| f()).collect();
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    runs[2]
}

// ==== Benchmark ====

#[test]
#[ignore]
fn pooled_reads_throughput() {
    let (_dir, path) = seeded();
    let db = GkSqliteDb::open(&path, config()).unwrap();
    let db: &GkSqliteDb = &db;
    let pool = GkReadPool::new(
        NonZeroUsize::new(POOL_THREADS).unwrap(),
        64,
        GkWhenFull::Wait,
    )
    .unwrap();
    let pool = &pool;
    // Warm every connection: the pool's threads, and the callers' own.
    for k in 0..2_000 {
        block_on(db.query_row_on(pool, POINT_SQL, (key(0, k),), |r| r.get::<_, String>(0)))
            .unwrap();
    }

    println!(
        "\nreads/s, median of 5; pool of {POOL_THREADS} threads, pipelined clients keep {IN_FLIGHT} in flight"
    );
    println!(
        "  {:<32} {:>12} {:>12} {:>12}",
        "clients", "pooled", "this thread", "rusqlite"
    );
    for clients in [1, 4, 8] {
        let pooled = median(|| {
            timed(clients, SEQUENTIAL, |c| {
                for k in 0..SEQUENTIAL {
                    let v = block_on(
                        db.query_row_on(pool, POINT_SQL, (key(c, k),), |r| r.get::<_, i64>(1)),
                    );
                    assert!(v.unwrap() > 0);
                }
            })
        });
        let here = median(|| {
            timed(clients, SEQUENTIAL, |c| {
                for k in 0..SEQUENTIAL {
                    let v: i64 = db.query_row(POINT_SQL, (key(c, k),), |r| r.get(1)).unwrap();
                    assert!(v > 0);
                }
            })
        });
        let plain = median(|| {
            timed(clients, SEQUENTIAL, |c| {
                let conn = open_rusqlite(&path, true);
                for k in 0..SEQUENTIAL {
                    let mut stmt = conn.prepare_cached(POINT_SQL).unwrap();
                    let v: i64 = stmt.query_row([key(c, k)], |r| r.get(1)).unwrap();
                    assert!(v > 0);
                }
            })
        });
        println!(
            "  {:<32} {pooled:>12.0} {here:>12.0} {plain:>12.0}",
            format!("{clients} one at a time")
        );
    }
    for clients in [1, 4, 8] {
        let pooled = median(|| {
            timed(clients, PIPELINED, |c| {
                let mut k = 0;
                while k < PIPELINED {
                    let batch: Vec<_> = (k..(k + IN_FLIGHT).min(PIPELINED))
                        .map(|k| {
                            db.query_row_on(pool, POINT_SQL, (key(c, k),), |r| r.get::<_, i64>(1))
                        })
                        .collect();
                    k += batch.len();
                    for read in batch {
                        assert!(block_on(read).unwrap() > 0);
                    }
                }
            })
        });
        println!("  {:<32} {pooled:>12.0}", format!("{clients} pipelined"));
    }
}
