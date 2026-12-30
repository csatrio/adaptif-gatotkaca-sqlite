//! Measurement (`--ignored`): this crate against plain `rusqlite` on the same file, same pragmas (WAL,
//! `synchronous=NORMAL`, 64 MB cache, 256 MB mmap). The rusqlite baseline is one connection per thread. Neither side
//! of the comparison, and nothing in the harness, takes a lock. Numbers are machine-specific.
//!
//! The last section runs the writing scenarios again with this crate's spinning off ([`GkSpinOptions::OFF`]), beside
//! spinning on and rusqlite, with the CPU cores each kept busy.
//!
//! `cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`

// ==== Import Definition ====

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::rusqlite::{Connection, OpenFlags, params};
use adaptif_gatotkaca_sqlite::{GkSpinOptions, GkSqliteConfig, GkSqliteDb, GkSqlitePragmas};
use std::{
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

const ROWS: i64 = 100_000;
const POINT_SQL: &str = "SELECT v, n FROM t WHERE id = ?1";
const INSERT_SQL: &str = "INSERT INTO t (id, v, n) VALUES (?1, ?2, ?3)";

// ==== Helpers ====

static NEXT_BASE: AtomicI64 = AtomicI64::new(1_000_000_000);

/// A fresh id range per measured run, so repeated runs on one database never collide.
fn next_base() -> i64 {
    NEXT_BASE.fetch_add(100_000_000, Ordering::Relaxed)
}

/// The page cache and memory map of every connection on both sides, readers and writers.
const MMAP_BYTES: i64 = 268_435_456;
const CACHE_KIB: i64 = 64_000;

/// This crate with the settings the rusqlite connections get: its readers have them by default, its writer is given
/// them here.
fn ours_config(spin: GkSpinOptions) -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .spin(spin)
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
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.pragma_update(None, "mmap_size", MMAP_BYTES).unwrap();
    conn.pragma_update(None, "cache_size", -CACHE_KIB).unwrap();
    conn.set_prepared_statement_cache_capacity(256);
    conn
}

/// A fresh database file with `ROWS` rows; returns (dir, path).
fn seeded() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.db").to_str().unwrap().to_owned();
    let mut conn = open_rusqlite(&path, false);
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, n INTEGER)")
        .unwrap();
    let tx = conn.transaction().unwrap();
    for i in 1..=ROWS {
        tx.execute(INSERT_SQL, params![i, "payload payload payload", i])
            .unwrap();
    }
    tx.commit().unwrap();
    drop(conn);
    (dir, path)
}

/// Starts threads together without a lock: each reports ready, then yields until the gate opens.
#[derive(Default)]
struct GkStartGate {
    ready: AtomicUsize,
    open: AtomicBool,
}

impl GkStartGate {
    fn wait(&self) {
        self.ready.fetch_add(1, Ordering::Release);
        while !self.open.load(Ordering::Acquire) {
            thread::yield_now();
        }
    }

    /// Waits for `threads` threads to be ready, opens the gate and returns when it did.
    fn release(&self, threads: usize) -> Instant {
        while self.ready.load(Ordering::Acquire) < threads {
            thread::yield_now();
        }
        let start = Instant::now();
        self.open.store(true, Ordering::Release);
        start
    }
}

/// Runs `body(thread_index, state)` on `threads` threads released together; returns wall time of the slowest.
/// `setup` makes each thread's state on that thread before the clock starts, so nothing is shared or handed over.
fn timed<S>(
    threads: usize,
    setup: impl Fn() -> S + Sync,
    body: impl Fn(usize, S) + Sync,
) -> Duration {
    let gate = GkStartGate::default();
    let start = thread::scope(|scope| {
        for i in 0..threads {
            let (gate, setup, body) = (&gate, &setup, &body);
            scope.spawn(move || {
                let state = setup();
                gate.wait();
                body(i, state);
            });
        }
        gate.release(threads)
    });
    start.elapsed()
}

fn median(mut f: impl FnMut() -> f64) -> f64 {
    let mut v: Vec<f64> = (0..3).map(|_| f()).collect();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[1]
}

/// CPU time this process has used so far, user and system.
#[cfg(unix)]
fn cpu_time() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: `getrusage` fills the struct it is given; it is read only after a success.
    let usage = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
        usage.assume_init()
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64)
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

/// Not measured here: the CPU columns read 0.
#[cfg(not(unix))]
fn cpu_time() -> Duration {
    Duration::ZERO
}

/// What `f` returns, and the CPU cores the process kept busy meanwhile, on average.
fn with_cpu<T>(f: impl FnOnce() -> T) -> (T, f64) {
    let (wall, cpu) = (Instant::now(), cpu_time());
    let out = f();
    let cores = (cpu_time() - cpu).as_secs_f64() / wall.elapsed().as_secs_f64();
    (out, cores)
}

/// [`median`] of a throughput, with the CPU cores of the run that gave it.
fn median_with_cpu(mut f: impl FnMut() -> f64) -> (f64, f64) {
    let mut v: Vec<(f64, f64)> = (0..3).map(|_| with_cpu(&mut f)).collect();
    v.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    v[1]
}

/// A row of the spinning section: throughput and CPU cores with spinning on, off, and for rusqlite.
fn spin_row(label: &str, on: (f64, f64), off: (f64, f64), std: (f64, f64)) {
    println!(
        "  {label:<20} {:>9.0} {:>5.1} {:>9.0} {:>5.1} {:>9.0} {:>5.1}   {:>5.2}x",
        on.0,
        on.1,
        off.0,
        off.1,
        std.0,
        std.1,
        off.0 / std.0
    );
}

fn row(label: &str, ours: f64, std: f64, unit: &str) {
    println!(
        "  {label:<44} {ours:>12.0} {std:>12.0}   {:>5.2}x  {unit}",
        ours / std
    );
}

// ==== Reads ====

fn reads_per_thread_rusqlite(path: &str, threads: usize, n: usize) -> f64 {
    let d = timed(
        threads,
        || open_rusqlite(path, true),
        |i, conn| {
            for k in 0..n {
                let id = 1 + ((k * 7919 + i * 131) as i64 % ROWS);
                let mut stmt = conn.prepare_cached(POINT_SQL).unwrap();
                let _: (String, i64) = stmt
                    .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
                    .unwrap();
            }
        },
    );
    (threads * n) as f64 / d.as_secs_f64()
}

fn reads_ours(db: &GkSqliteDb, threads: usize, n: usize) -> f64 {
    let read = |id: i64| {
        let _: (String, i64) = db
            .query_row(POINT_SQL, (id,), |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
    };
    // The first read of a thread opens its reader connection, so it belongs to the setup.
    let d = timed(
        threads,
        || read(1),
        |i, ()| {
            for k in 0..n {
                read(1 + ((k * 7919 + i * 131) as i64 % ROWS));
            }
        },
    );
    (threads * n) as f64 / d.as_secs_f64()
}

// ==== Writes ====

fn writes_one_client_rusqlite(path: &str, n: usize, batch: usize) -> f64 {
    let mut conn = open_rusqlite(path, false);
    let base = next_base();
    let start = Instant::now();
    // BRANCH: autocommit per statement, or explicit transactions of `batch` statements
    if batch <= 1 {
        for i in 0..n as i64 {
            conn.prepare_cached(INSERT_SQL)
                .unwrap()
                .execute(params![base + i, "payload payload payload", i])
                .unwrap();
        }
    } else {
        let mut i = 0i64;
        while (i as usize) < n {
            let tx = conn.transaction().unwrap();
            for _ in 0..batch {
                tx.prepare_cached(INSERT_SQL)
                    .unwrap()
                    .execute(params![base + i, "payload payload payload", i])
                    .unwrap();
                i += 1;
            }
            tx.commit().unwrap();
        }
    }
    n as f64 / start.elapsed().as_secs_f64()
}

fn writes_one_client_ours(db: &GkSqliteDb, n: usize) -> f64 {
    let base = next_base();
    let start = Instant::now();
    for i in 0..n as i64 {
        db.execute(INSERT_SQL, (base + i, "payload payload payload", i))
            .unwrap();
    }
    n as f64 / start.elapsed().as_secs_f64()
}

fn writes_multi_per_thread_rusqlite(path: &str, threads: usize, n: usize) -> f64 {
    let base = next_base();
    let d = timed(
        threads,
        || open_rusqlite(path, false),
        |i, conn| {
            for k in 0..n as i64 {
                let id = base + (i as i64) * 1_000_000 + k;
                conn.prepare_cached(INSERT_SQL)
                    .unwrap()
                    .execute(params![id, "x", k])
                    .unwrap();
            }
        },
    );
    (threads * n) as f64 / d.as_secs_f64()
}

fn writes_multi_ours(db: &GkSqliteDb, threads: usize, n: usize) -> f64 {
    let base = next_base();
    let d = timed(
        threads,
        || (),
        |i, ()| {
            for k in 0..n as i64 {
                let id = base + (i as i64) * 1_000_000 + k;
                db.execute(INSERT_SQL, (id, "x", k)).unwrap();
            }
        },
    );
    (threads * n) as f64 / d.as_secs_f64()
}

// ==== Mixed: writers + readers for a fixed time ====

/// Rows each writer of a mixed run may insert before its ids would reach the next writer's.
const WRITER_ID_SPAN: i64 = 10_000_000;

fn mixed(
    writers: usize,
    readers: usize,
    secs: u64,
    ours: Option<&GkSqliteDb>,
    path: &str,
) -> (f64, f64) {
    let stop = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let writes = AtomicU64::new(0);
    let gate = GkStartGate::default();
    // The scope returns once every thread has finished, so the clock is read after the last one.
    let start = thread::scope(|scope| {
        for r in 0..readers {
            let (stop, reads, gate) = (&stop, &reads, &gate);
            scope.spawn(move || {
                let conn = ours.is_none().then(|| open_rusqlite(path, true));
                gate.wait();
                let mut k = 0usize;
                let mut local = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let id = 1 + ((k * 7919 + r * 131) as i64 % ROWS);
                    // BRANCH: our engine or a per-thread rusqlite connection
                    match (&ours, &conn) {
                        (Some(db), _) => {
                            let _: (String, i64) = db
                                .query_row(POINT_SQL, (id,), |x| Ok((x.get(0)?, x.get(1)?)))
                                .unwrap();
                        }
                        (None, Some(conn)) => {
                            let _: (String, i64) = conn
                                .prepare_cached(POINT_SQL)
                                .unwrap()
                                .query_row([id], |x| Ok((x.get(0)?, x.get(1)?)))
                                .unwrap();
                        }
                        (None, None) => unreachable!(),
                    }
                    k += 1;
                    local += 1;
                }
                reads.fetch_add(local, Ordering::Relaxed);
            });
        }
        for w in 0..writers {
            let (stop, writes, gate) = (&stop, &writes, &gate);
            // Ids of its own, so that writers never collide.
            let first_id = 40_000_000 + WRITER_ID_SPAN * w as i64;
            scope.spawn(move || {
                // rusqlite: a connection per writer, which waits out the others with its busy timeout.
                let conn = ours.is_none().then(|| open_rusqlite(path, false));
                gate.wait();
                let mut i = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    let id = first_id + i;
                    // BRANCH: our engine or a dedicated rusqlite writer connection
                    match (&ours, &conn) {
                        (Some(db), _) => {
                            db.execute(INSERT_SQL, (id, "x", i)).unwrap();
                        }
                        (None, Some(conn)) => {
                            conn.prepare_cached(INSERT_SQL)
                                .unwrap()
                                .execute(params![id, "x", i])
                                .unwrap();
                        }
                        (None, None) => unreachable!(),
                    }
                    i += 1;
                }
                writes.fetch_add(i as u64, Ordering::Relaxed);
            });
        }
        let start = gate.release(readers + writers);
        thread::sleep(Duration::from_secs(secs));
        stop.store(true, Ordering::Relaxed);
        start
    });
    let el = start.elapsed().as_secs_f64();
    (
        reads.load(Ordering::Relaxed) as f64 / el,
        writes.load(Ordering::Relaxed) as f64 / el,
    )
}

// ==== Spinning off ====

/// The writing scenarios with this crate's spinning on and off, beside rusqlite, with the CPU cores each kept busy.
fn spinning_section() {
    println!(
        "\nSpinning on vs off (GkSpinOptions::OFF), with CPU cores busy; ratio is spinning off / rusqlite"
    );
    println!(
        "  {:<20} {:>9} {:>5} {:>9} {:>5} {:>9} {:>5}   {:>6}",
        "scenario", "spin on", "cores", "spin off", "cores", "rusqlite", "cores", "ratio"
    );
    let open = |path: &str, spin| GkSqliteDb::open(path, ours_config(spin)).unwrap();
    {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let (_d3, p3) = seeded();
        let (on_db, off_db) = (open(&p1, GkSpinOptions::ON), open(&p2, GkSpinOptions::OFF));
        let on = median_with_cpu(|| writes_one_client_ours(&on_db, 30_000));
        let off = median_with_cpu(|| writes_one_client_ours(&off_db, 30_000));
        let std = median_with_cpu(|| writes_one_client_rusqlite(&p3, 30_000, 1));
        spin_row("writes, 1 client", on, off, std);
    }
    for clients in [4usize, 8] {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let (_d3, p3) = seeded();
        let (on_db, off_db) = (open(&p1, GkSpinOptions::ON), open(&p2, GkSpinOptions::OFF));
        let on = median_with_cpu(|| writes_multi_ours(&on_db, clients, 10_000));
        let off = median_with_cpu(|| writes_multi_ours(&off_db, clients, 10_000));
        let std = median_with_cpu(|| writes_multi_per_thread_rusqlite(&p3, clients, 1_000));
        spin_row(&format!("writes, {clients} clients"), on, off, std);
    }
    for (writers, readers) in [(1usize, 1usize), (1, 4), (3, 4)] {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let (_d3, p3) = seeded();
        // Each database's writer stops before the next side is measured.
        let ours = |path: &str, spin| {
            let db = open(path, spin);
            with_cpu(|| mixed(writers, readers, 3, Some(&db), path))
        };
        let ((r_on, w_on), c_on) = ours(&p1, GkSpinOptions::ON);
        let ((r_off, w_off), c_off) = ours(&p2, GkSpinOptions::OFF);
        let ((r_std, w_std), c_std) = with_cpu(|| mixed(writers, readers, 3, None, &p3));
        let label = format!("{writers}w + {readers}r");
        spin_row(
            &format!("{label}: reads"),
            (r_on, c_on),
            (r_off, c_off),
            (r_std, c_std),
        );
        spin_row(
            &format!("{label}: writes"),
            (w_on, c_on),
            (w_off, c_off),
            (w_std, c_std),
        );
    }
}

// ==== The comparison ====

#[ignore]
#[test]
fn compare_with_rusqlite() {
    // Hard stop for the whole measurement.
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(600));
        eprintln!("bench_vs_rusqlite: watchdog expired");
        std::process::exit(1);
    });
    let cpus = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    println!(
        "\nthis crate vs plain rusqlite | {cpus} CPUs | {} | median of 3 | WAL, synchronous=NORMAL",
        std::env::consts::OS
    );
    println!(
        "  {:<44} {:>12} {:>12}   {:>6}",
        "scenario (higher is better)", "this crate", "rusqlite", "ratio"
    );

    let (_dir, path) = seeded();
    let db = GkSqliteDb::open(&path, ours_config(GkSpinOptions::ON)).unwrap();

    println!("\nPoint reads, reads/s total (rusqlite: one connection per thread)");
    for threads in [1usize, 4, 8] {
        let n = 50_000;
        let ours = median(|| reads_ours(&db, threads, n));
        let std = median(|| reads_per_thread_rusqlite(&path, threads, n));
        row(&format!("{threads} thread(s)"), ours, std, "reads/s");
    }
    println!("\nWrites, each insert committed and acknowledged, 1 client (txn/s)");
    {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let (_d3, p3) = seeded();
        let ours_db = GkSqliteDb::open(&p1, ours_config(GkSpinOptions::ON)).unwrap();
        let ours = median(|| writes_one_client_ours(&ours_db, 30_000));
        let std = median(|| writes_one_client_rusqlite(&p2, 30_000, 1));
        row(
            "autocommit insert vs rusqlite autocommit",
            ours,
            std,
            "txn/s",
        );
        let std_batched = median(|| writes_one_client_rusqlite(&p3, 30_000, 1000));
        row(
            "autocommit insert vs rusqlite 1000/txn",
            ours,
            std_batched,
            "inserts/s (ceiling: not acked per row)",
        );
    }

    println!("\nWrites, N clients, each insert acknowledged (txn/s total)");
    for clients in [4usize, 8] {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let ours_db = GkSqliteDb::open(&p1, ours_config(GkSpinOptions::ON)).unwrap();
        let ours = median(|| writes_multi_ours(&ours_db, clients, 10_000));
        let std_threads = median(|| writes_multi_per_thread_rusqlite(&p2, clients, 1_000));
        row(
            &format!("{clients} clients vs rusqlite connection per thread (busy)"),
            ours,
            std_threads,
            "txn/s",
        );
    }

    println!("\nMixed: N writers + N readers for 3 s (rusqlite: separate connection per thread)");
    for (writers, readers) in [(1usize, 1usize), (1, 4), (3, 4)] {
        let (_d1, p1) = seeded();
        let (_d2, p2) = seeded();
        let ours_db = GkSqliteDb::open(&p1, ours_config(GkSpinOptions::ON)).unwrap();
        let (r_ours, w_ours) = mixed(writers, readers, 3, Some(&ours_db), &p1);
        // Its writer stops before rusqlite is measured.
        drop(ours_db);
        let (r_std, w_std) = mixed(writers, readers, 3, None, &p2);
        row(
            &format!("{writers}w + {readers}r: reads/s"),
            r_ours,
            r_std,
            "reads/s",
        );
        row(
            &format!("{writers}w + {readers}r: writes/s"),
            w_ours,
            w_std,
            "writes/s",
        );
    }

    spinning_section();
}
