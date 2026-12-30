//! The one engine that is loaded once for the whole run.

// ============================================================================
// Import Definition
// ============================================================================

use super::databases::open;
use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteDb};
use std::{sync::OnceLock, thread};
use tempfile::TempDir;

// ============================================================================
// Shared Engine Definition
// ============================================================================

struct GkSharedEngine {
    db: GkArc<GkSqliteDb>,
    dir: TempDir,
}

static SHARED: OnceLock<GkSharedEngine> = OnceLock::new();

/// The engine every test of the run may use, opened by the first that asks, with the default configuration. The head of
/// `mod.rs` says which tests may. Name each table after its test: the others' are in the same database.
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
