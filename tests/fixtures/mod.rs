//! What the tests of the suite share: a folder in memory, a database of a test's own, waits with a deadline, and one
//! engine that is loaded once for the whole run.
//!
//! [`shared`] is for a test that only reads, or writes to tables of its own name. Any other opens its own with [`open`]
//! or [`open_with`]: one that begins a transaction or a session (it holds the one writer, and every other test with
//! it), sets anything, registers or attaches anything, counts what the connection has done (`changes()` in SQL,
//! commits), needs the writer idle, or closes the database. That costs about a millisecond.

// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb};
use std::{
    future::Future,
    path::Path,
    pin::pin,
    sync::{Arc, Once, OnceLock},
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

// ============================================================================
// Folder Definition
// ============================================================================

/// A folder in memory, where the system has one that is mounted as such: SQLite waits for the disk at every checkpoint
/// and close. With `TMPDIR` set, a folder there instead (`TMPDIR=/tmp` runs the tests on the disk).
pub fn tempdir() -> TempDir {
    let memory = Path::new("/dev/shm");
    if cfg!(target_os = "linux")
        && std::env::var_os("TMPDIR").is_none()
        && let Ok(dir) = tempfile::tempdir_in(memory)
    {
        return dir;
    }
    tempfile::tempdir().unwrap()
}

// ============================================================================
// Databases Definition
// ============================================================================

/// Database `name` in `dir`.
pub fn open_in(dir: &TempDir, name: &str, config: GkSqliteConfig) -> GkArc<GkSqliteDb> {
    watchdog();
    GkSqliteDb::open(dir.path().join(name).to_str().unwrap(), config).unwrap()
}

/// A database of the test's own, in a folder of its own. Keep the folder: it goes when it is dropped.
pub fn open_with(config: GkSqliteConfig) -> (TempDir, GkArc<GkSqliteDb>) {
    let dir = tempdir();
    let db = open_in(&dir, FILE, config);
    (dir, db)
}

/// [`open_with`], with the default configuration.
pub fn open() -> (TempDir, GkArc<GkSqliteDb>) {
    open_with(GkSqliteConfig::default())
}

/// The file of [`open_with`], for a test that opens it with a connection of its own.
pub const FILE: &str = "test.db";

/// The one integer `sql` answers.
pub fn int(db: &GkSqliteDb, sql: &str) -> i64 {
    db.query_row(sql, (), |r| r.get(0)).unwrap()
}

/// The first column of every row `sql` answers.
pub fn ints(db: &GkSqliteDb, sql: &str) -> Vec<i64> {
    db.query_map(sql, (), |r| r.get(0)).unwrap()
}

// ============================================================================
// Waits Definition
// ============================================================================

struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs a future on this thread, with a deadline: there is no async runtime here.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // BRANCH: finished, or park until woken (bounded)
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::park_timeout(Duration::from_millis(20));
    }
}

/// Ends the process if the run takes longer than a generous bound, so that a hang never stalls it.
fn watchdog() {
    static STARTED: Once = Once::new();
    STARTED.call_once(|| {
        thread::spawn(|| {
            thread::sleep(Duration::from_secs(300));
            eprintln!("the tests' watchdog expired, aborting");
            std::process::exit(1);
        });
    });
}

// ============================================================================
// Shared Engine Definition
// ============================================================================

struct GkSharedEngine {
    db: GkArc<GkSqliteDb>,
    dir: TempDir,
}

static SHARED: OnceLock<GkSharedEngine> = OnceLock::new();

/// The engine every test of the run may use, opened by the first that asks, with the default configuration. The module
/// says which tests may. Name each table after its test: the others' are in the same database.
pub fn shared() -> &'static GkSqliteDb {
    let engine = SHARED.get_or_init(|| {
        let (dir, db) = open();
        // SAFETY: `remove_shared` is an `extern "C" fn()` that does not unwind.
        #[cfg(unix)]
        unsafe {
            libc::atexit(remove_shared);
        }
        GkSharedEngine { db, dir }
    });
    &engine.db
}

/// Removes the shared engine's folder as the process exits: a static is never dropped.
#[cfg(unix)]
extern "C" fn remove_shared() {
    if let Some(engine) = SHARED.get() {
        let _ = std::fs::remove_dir_all(engine.dir.path());
    }
}

#[test]
fn the_shared_engine_is_loaded_once() {
    let first: *const GkSqliteDb = shared();
    let other = thread::scope(|s| {
        s.spawn(|| std::ptr::from_ref(shared()).addr())
            .join()
            .unwrap()
    });
    assert_eq!(first.addr(), other);
}
