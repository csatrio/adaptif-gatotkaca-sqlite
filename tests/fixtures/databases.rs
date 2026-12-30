//! A database of a test's own.

// ============================================================================
// Import Definition
// ============================================================================

use super::{folder::tempdir, waits::watchdog};
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb};
use tempfile::TempDir;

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

/// The file of [`open_with`].
const FILE: &str = "test.db";

/// The one integer `sql` answers.
pub fn int(db: &GkSqliteDb, sql: &str) -> i64 {
    db.query_row(sql, (), |r| r.get(0)).unwrap()
}

/// The first column of every row `sql` answers.
pub fn ints(db: &GkSqliteDb, sql: &str) -> Vec<i64> {
    db.query_map(sql, (), |r| r.get(0)).unwrap()
}
