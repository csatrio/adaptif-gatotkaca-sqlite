//! The contracts of what a database is opened with.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkArc, GkCompactStr, GkConnectionRole, GkMemorySizing, GkSpinOptions, GkSqliteConfig,
    GkSqliteConfigBuilder, GkSqliteErrorEnum, GkSqlitePragmas, GkThreadOptions, Intrusive,
    pragma::{
        GkJournalMode, GkLockingMode, GkPragmaError, GkPragmaValue, GkSynchronous, GkTempStore,
    },
};
use rusqlite::Connection;
use std::{io, thread, time::Duration};

// ============================================================================
// Contract Definition
// ============================================================================

/// A closure run on every connection that opens, in shared storage.
pub trait GkConnectionCallback: Intrusive + Sized {
    /// Stores `f`, shared.
    fn new<F>(f: F) -> GkArc<Self>
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static;

    /// Runs it on `conn`.
    fn call(&self, conn: &Connection, role: GkConnectionRole) -> rusqlite::Result<()>;
}

/// Presets of a configuration, and its check.
pub trait GkConfiguration: Sized {
    /// Starts a builder from the defaults.
    fn builder() -> GkSqliteConfigBuilder;

    /// Favours write throughput: bigger writer cache, in-memory temp store, rarer checkpoints.
    fn throughput() -> Self;

    /// Favours durability: `synchronous=FULL` on the writer.
    fn durable() -> Self;

    /// Favours a small footprint: no mmap and a 2 MB page cache on every connection, the writer's included
    /// ([`GkMemoryBudget::SMALL`](crate::GkMemoryBudget::SMALL)).
    fn low_memory() -> Self;

    /// Checks the pieces that can be wrong before any thread or file is touched.
    fn validate(&self) -> Result<(), GkSqliteErrorEnum>;
}

/// Building a configuration step by step.
pub trait GkConfigurationBuilder: Sized {
    /// Starts from `config` instead of the defaults.
    fn from_config(config: GkSqliteConfig) -> Self;

    /// Whether `table_exists` and `column_exists` leave out what others have not committed. See
    /// [`GkSqliteConfig::committed_schema_only`].
    fn committed_schema_only(self, v: bool) -> Self;

    /// How long a wait for another's transaction or lock may last before it ends in `Timeout`.
    fn busy_timeout(self, v: Duration) -> Self;

    /// How long a transaction may go unused before it is rolled back: see
    /// [`GkSqliteConfig::idle_transaction_timeout`](crate::GkSqliteConfig::idle_transaction_timeout).
    fn idle_transaction_timeout(self, v: Duration) -> Self;

    /// The messages a thread's share of the writer queue holds before it grows: see
    /// [`GkSqliteConfig::writer_queue_size`](crate::GkSqliteConfig::writer_queue_size).
    fn writer_queue_size(self, v: usize) -> Self;

    /// Whether each drained batch is committed at once. Off, a batch also ends after 5 ms.
    fn autocommit_mode(self, v: bool) -> Self;

    /// Whether the writes of different callers may share one transaction: see [`GkSqliteConfig::autobatch`].
    fn autobatch(self, v: bool) -> Self;

    /// The pragmas of the writer's connection.
    fn writer_pragmas(self, v: GkSqlitePragmas) -> Self;

    /// The pragmas of every reader's connection.
    fn reader_pragmas(self, v: GkSqlitePragmas) -> Self;

    /// The memory map and page cache of every connection, the writer's and each reader's: [`GkMemorySizing::Auto`] (the
    /// default: sized from the database) or a [`GkMemoryBudget`](crate::GkMemoryBudget), which goes over the pragmas'
    /// values.
    fn memory(self, sizing: impl Into<GkMemorySizing>) -> Self;

    /// The memory map and page cache of each reader: [`GkMemorySizing::Auto`] (the default) or a
    /// [`GkMemoryBudget`](crate::GkMemoryBudget).
    fn reader_memory(self, sizing: impl Into<GkMemorySizing>) -> Self;

    /// The memory map and page cache of the writer: [`GkMemorySizing::Auto`] (the default) or a
    /// [`GkMemoryBudget`](crate::GkMemoryBudget).
    fn writer_memory(self, sizing: impl Into<GkMemorySizing>) -> Self;

    /// The most page cache, in KiB, [`GkMemorySizing::Auto`] gives one connection (default 65 536, 64 MB). Lower it
    /// for a small system with a large database; `i32::MAX` takes the cap away.
    fn max_auto_cache_kib(self, kib: i64) -> Self;

    /// What to run on every new connection, after its pragmas.
    fn on_connection_open<F>(self, f: F) -> Self
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static;

    /// The name and stack size of the writer thread.
    fn writer_thread(self, v: GkThreadOptions) -> Self;

    /// Whether the writer thread and blocked callers wait awake before they sleep. See [`GkSqliteConfig::spin`].
    fn spin(self, v: GkSpinOptions) -> Self;

    /// Whether the writer thread waits awake for the next write before it sleeps.
    fn writer_spin(self, v: bool) -> Self;

    /// Whether a blocked caller waits awake for its reply before it sleeps.
    fn caller_spin(self, v: bool) -> Self;

    /// Checks the configuration and returns it.
    fn build(self) -> Result<GkSqliteConfig, GkSqliteErrorEnum>;
}

/// Making a memory budget and turning it into pragmas.
pub trait GkBudget: Sized {
    /// A budget of `mmap_size` bytes of memory map and `cache_size_kib` KiB of page cache.
    fn new(mmap_size: i64, cache_size_kib: i64) -> Self;

    /// The budget [`GkMemorySizing::Auto`] gives a database whose file is `file_len` bytes long, or that has no file
    /// (`None`): [`IN_MEMORY`](crate::GkMemoryBudget::IN_MEMORY). So does an empty file (`Some(0)`), which a new
    /// database is, and a file whose size cannot be read (a warning is logged). `open` counts the `-wal` file in the
    /// size.
    ///
    /// For a file, the memory map is the file's size rounded up to a power of two of whole MB (at least 1 MB): a 4 MB
    /// database gets 4 MB, a 5 MB one 8 MB, so the whole file fits and no more is reserved. The page cache is a quarter
    /// of the map, at most `max_cache_kib` (by default
    /// [`MAX_SIZED_CACHE_KIB`](crate::GkMemoryBudget::MAX_SIZED_CACHE_KIB), set with
    /// [`GkSqliteConfigBuilder::max_auto_cache_kib`]; it also caps the cache of a database with no file). It is sized
    /// once, when the database opens: one that grows much keeps what it had until it is opened again, or until
    /// [`GkSqliteDb::set_memory`](super::GkConnectionSettings::set_memory). (SQLite caps the map at its own limit,
    /// about 2 GB.)
    fn sized_for(file_len: Option<u64>, max_cache_kib: i64) -> Self;

    /// The two pragmas that set it.
    fn pragmas(self) -> GkSqlitePragmas;

    /// Checks the values: mmap at least 0, cache from 1 KiB to `i32::MAX` KiB.
    fn validate(self) -> Result<(), GkSqliteErrorEnum>;
}

/// Preparing a connection that was just opened.
pub trait GkConnectionInit {
    /// Runs the post-open initialisation shared by writer and reader connections.
    fn initialise(&self, conn: &Connection) -> Result<(), GkSqliteErrorEnum>;
}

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
    fn with_extra(self, name: impl Into<GkCompactStr>, value: GkPragmaValue) -> Self;

    /// Checks every value. This is what keeps `PRAGMA` text injection-free, since pragma values cannot be bound:
    /// extra names must match `[A-Za-z_][A-Za-z0-9_]*` (max 64), extra text `[A-Za-z0-9_.-]+` (max 64), extras
    /// must not repeat a typed pragma name (`FORBIDDEN`), typed numbers must be in their documented range.
    fn validate(&self) -> Result<(), GkPragmaError>;

    /// Validates, then applies the pragmas to `conn` in a fixed order: `journal_mode`, `synchronous`,
    /// `locking_mode`, `temp_store`, `cache_size`, `mmap_size`, `wal_autocheckpoint`, `journal_size_limit`,
    /// `foreign_keys`, `query_only`, then the extras. A validation failure is `InvalidInput`.
    fn apply(&self, conn: &Connection) -> Result<(), GkSqliteErrorEnum>;

    /// The `PRAGMA name=value` statements `apply` runs, in order. Meant for logging and tests.
    fn to_sql_statements(&self) -> Result<Vec<String>, GkPragmaError>;
}

/// A pragma value that is one of a few words.
pub trait GkPragmaKeyword {
    /// The SQL keyword for this mode.
    fn as_str(&self) -> &'static str;
}

/// How a thread of the crate is named, sized and started.
pub trait GkThreadSettings: Sized {
    /// Sets the name prefix: thread `index` is named `"{prefix}-{index}"`.
    fn named(self, prefix: impl Into<String>) -> Self;

    /// Sets the stack size in bytes (the platform may round it up).
    fn stack_size(self, bytes: usize) -> Self;

    /// The name prefix.
    fn prefix(&self) -> &str;

    /// The configured stack size, if any.
    fn stack_size_bytes(&self) -> Option<usize>;

    /// Spawns thread number `index` running `f`: named `"{prefix}-{index}"`, with the configured stack size.
    fn spawn_thread<F: FnOnce() + Send + 'static>(
        &self,
        index: usize,
        f: F,
    ) -> io::Result<thread::JoinHandle<()>>;
}
