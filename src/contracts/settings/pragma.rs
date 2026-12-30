//! Pragmas: a set of them, the values they can have, and why one is refused.

// ============================================================================
// Import Definition
// ============================================================================

use rusqlite::Connection;
use std::io;

// ============================================================================
// Type Definition
// ============================================================================

/// A typed, validated set of connection pragmas. Every field is optional: `None` leaves SQLite's default untouched.
///
/// Default (`Default::default()`): same as [`GkSqlitePragmas::none`], nothing is set.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GkSqlitePragmas {
    /// Escape hatch for pragmas without a typed field; applied last, in order.
    pub extra: Vec<(String, GkPragmaValue)>,
    /// Page cache size in KiB, emitted as a negative `cache_size`. Valid: `1..=i32::MAX` (0 is rejected: it would mean 0 pages, not 0 KiB).
    pub cache_size_kib: Option<i64>,
    /// Memory-map size in bytes (`mmap_size`). Valid: `>= 0`, 0 disables mmap.
    pub mmap_size: Option<i64>,
    /// `wal_autocheckpoint` in pages. Valid: `0..=i32::MAX`, 0 disables the automatic checkpoint.
    pub wal_autocheckpoint: Option<i64>,
    /// `journal_size_limit` in bytes. Valid: `>= -1`, -1 means no limit.
    pub journal_size_limit: Option<i64>,
    /// `journal_mode`.
    pub journal_mode: Option<GkJournalMode>,
    /// `synchronous`.
    pub synchronous: Option<GkSynchronous>,
    /// `temp_store`.
    pub temp_store: Option<GkTempStore>,
    /// `locking_mode`.
    pub locking_mode: Option<GkLockingMode>,
    /// `foreign_keys` enforcement. `None`: a connection of a database has them on, whatever the default of the SQLite that
    /// is linked.
    pub foreign_keys: Option<bool>,
    /// `query_only`: refuse writes on this connection.
    pub query_only: Option<bool>,
}

/// Why a pragma configuration was rejected. A `#[repr(transparent)]` code, no heap.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkPragmaError(pub(crate) i32);

/// `PRAGMA journal_mode`. Default: `Wal`.
///
/// WAL needs a database file: an in-memory database cannot have it, and keeps its journal in memory
/// ([`Memory`](Self::Memory)), which `GkSqliteDb::open(":memory:")` asks for by itself. A mode SQLite refuses fails the
/// open with [`JOURNAL_MODE_REFUSED`](crate::GkSqliteErrorCode::JOURNAL_MODE_REFUSED), whose message says why.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkJournalMode {
    /// Write-ahead log (readers and the writer do not block each other). Needs a database file on a filesystem with
    /// shared memory: not an in-memory database, not a network filesystem.
    #[default]
    Wal,
    /// Rollback journal, deleted after each transaction.
    Delete,
    /// Rollback journal, truncated to zero length after each transaction.
    Truncate,
    /// Rollback journal, header zeroed after each transaction.
    Persist,
    /// Rollback journal kept in memory.
    Memory,
    /// No rollback journal (no atomic rollback).
    Off,
}

/// `PRAGMA synchronous`. Default: `Full` (SQLite's own default); the writer preset uses `Normal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkSynchronous {
    /// No fsync (fastest, can corrupt on power loss).
    Off,
    /// Fewer fsyncs; safe against corruption in WAL mode.
    Normal,
    /// fsync at every commit.
    #[default]
    Full,
    /// `Full` plus an fsync of the directory.
    Extra,
}

/// `PRAGMA temp_store`. Default: `Default` (compile-time choice of SQLite).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkTempStore {
    /// Use the compile-time default.
    #[default]
    Default,
    /// Temporary tables and indices in files.
    File,
    /// Temporary tables and indices in memory.
    Memory,
}

/// `PRAGMA locking_mode`. Default: `Normal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkLockingMode {
    /// Release locks at the end of each transaction.
    #[default]
    Normal,
    /// Keep locks once taken (other connections are locked out).
    Exclusive,
}

/// Value of an `extra` pragma. Values cannot be bound in `PRAGMA`, so `Text` is restricted by `validate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GkPragmaValue {
    /// An integer, emitted as is.
    Int(i64),
    /// A boolean, emitted as `1` / `0`.
    Bool(bool),
    /// Text of at most 64 characters from `[A-Za-z0-9_.-]`.
    Text(String),
}

// ============================================================================
// Contract Definition
// ============================================================================

/// Presets of a set of pragmas, its fields one by one, and applying it.
pub trait GkPragmaSet: Sized {
    /// Nothing set: `apply` does not touch the connection.
    fn none() -> Self;

    /// The writer connection as shipped: `journal_mode=WAL`, `synchronous=NORMAL`.
    fn writer_default() -> Self;

    /// The reader connection as shipped: `query_only=ON`. Its memory map and page cache come from
    /// `GkSqliteConfig::reader_memory`, sized from the database by default.
    fn reader_default() -> Self;

    /// Writer preset for bulk throughput: WAL, `NORMAL`, `wal_autocheckpoint=4000`, memory temp store, 16384 KiB cache.
    fn writer_throughput() -> Self;

    /// Writer preset for durability: WAL with `synchronous=FULL`.
    fn writer_durable() -> Self;

    /// Reader preset for small footprint: `query_only`, 2048 KiB cache, mmap disabled.
    fn reader_low_memory() -> Self;

    /// Sets `journal_mode`.
    fn with_journal_mode(self, v: GkJournalMode) -> Self;

    /// Sets `synchronous`.
    fn with_synchronous(self, v: GkSynchronous) -> Self;

    /// Sets the page cache size in KiB.
    fn with_cache_size_kib(self, v: i64) -> Self;

    /// Sets `mmap_size` in bytes.
    fn with_mmap_size(self, v: i64) -> Self;

    /// Sets `temp_store`.
    fn with_temp_store(self, v: GkTempStore) -> Self;

    /// Sets `wal_autocheckpoint` in pages.
    fn with_wal_autocheckpoint(self, v: i64) -> Self;

    /// Sets `journal_size_limit` in bytes.
    fn with_journal_size_limit(self, v: i64) -> Self;

    /// Sets `foreign_keys`.
    fn with_foreign_keys(self, v: bool) -> Self;

    /// Sets `locking_mode`.
    fn with_locking_mode(self, v: GkLockingMode) -> Self;

    /// Sets `query_only`.
    fn with_query_only(self, v: bool) -> Self;

    /// Appends an extra pragma (validated by `validate` / `apply`).
    fn with_extra(self, name: impl Into<String>, value: GkPragmaValue) -> Self;

    /// Checks every value. This is what keeps `PRAGMA` text injection-free, since pragma values cannot be bound:
    /// extra names must match `[A-Za-z_][A-Za-z0-9_]*` (max 64), extra text `[A-Za-z0-9_.-]+` (max 64), extras
    /// must not repeat a typed pragma name (`FORBIDDEN`), typed numbers must be in their documented range.
    fn validate(&self) -> Result<(), GkPragmaError>;

    /// Validates, then applies the pragmas to `conn` in a fixed order: `journal_mode`, `synchronous`,
    /// `locking_mode`, `temp_store`, `cache_size`, `mmap_size`, `wal_autocheckpoint`, `journal_size_limit`,
    /// `foreign_keys`, `query_only`, then the extras. A validation failure is `INVALID_INPUT`.
    fn apply(&self, conn: &Connection) -> io::Result<()>;

    /// The `PRAGMA name=value` statements `apply` runs, in order. Meant for logging and tests.
    fn to_sql_statements(&self) -> Result<Vec<String>, GkPragmaError>;
}

/// A pragma value that is one of a few words.
pub trait GkPragmaKeyword {
    /// The SQL keyword for this mode.
    fn as_str(&self) -> &'static str;
}
