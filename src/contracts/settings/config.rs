//! What a database is opened with, and the contracts of building it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkArc;
use crate::contracts::{
    GkConnectionHook, GkConnectionRole, GkMemorySizing, GkSqlitePragmas, GkThreadOptions,
};
use rusqlite::Connection;
use std::io;
use std::time::Duration;

// ============================================================================
// Type Definition
// ============================================================================

/// What a database is opened with. The fields are public; [`builder`](GkConfiguration::builder) sets them one by one and
/// checks them.
#[derive(Debug, Clone)]
pub struct GkSqliteConfig {
    /// Pragmas applied to the writer connection (default: WAL + `synchronous=NORMAL`).
    pub writer_pragmas: GkSqlitePragmas,
    /// Pragmas applied to every reader connection (default: `query_only`; the memory map and page cache come from
    /// `reader_memory`, unless set here).
    pub reader_pragmas: GkSqlitePragmas,
    /// Name and stack size of the writer thread.
    pub writer_thread: GkThreadOptions,
    /// The memory map and page cache of each reader (default: sized from the database, see [`GkMemorySizing`]).
    pub reader_memory: GkMemorySizing,
    /// The memory map and page cache of the writer (default: sized from the database).
    pub writer_memory: GkMemorySizing,
    /// How long a wait for another's transaction or file lock may last before it ends in `TIMEOUT` (default: 5 s).
    pub busy_timeout: Duration,
    /// A transaction or session unused this long is rolled back (default: 15 s). While one is open every other write
    /// waits. `None` leaves it open until it is ended, and waiting callers to their `TIMEOUT`.
    pub idle_transaction_timeout: Option<Duration>,
    /// Messages each producing thread's share of the writer queue holds before it grows for a burst (and shrinks back
    /// after it). Not a bound: a send never waits for the writer.
    pub writer_queue_size: usize,
    /// The most page cache, in KiB, [`GkMemorySizing::Auto`] gives one connection (default: 65 536, 64 MB). From 1 to
    /// `i32::MAX`; `i32::MAX` leaves the cache a quarter of the map however large. A fixed budget is not capped.
    pub max_auto_cache_kib: i64,
    /// Runs on every new connection after its pragmas.
    pub on_connection_open: Option<GkArc<GkConnectionHook>>,
    /// Whether the writer thread and blocked callers wait awake a few microseconds before they sleep (default: both
    /// do). Waiting awake trades CPU for throughput while writes keep coming, about two cores for one thread writing
    /// back to back and none when idle. [`GkSpinOptions::OFF`] puts every wait to sleep at once: the least CPU, for
    /// battery-powered or CPU-limited hosts, at the cost of a wake-up per write.
    pub spin: GkSpinOptions,
    /// Whether `table_exists` and `column_exists` report only committed schema, besides the caller's own transaction
    /// (default: no).
    ///
    /// Once the writer connection has a temporary table or an attached database, they ask it about what the reader
    /// does not find. Off, it answers at once, inside whatever transaction is open on it: a table another caller has
    /// created and not committed is reported, and is gone again if that transaction rolls back. On, the question waits
    /// its turn behind that transaction instead, and fails with `TIMEOUT` after `busy_timeout`; so it does behind a
    /// session the calling thread itself holds (ask through the session's own queries then). Inside a transaction the
    /// thread opened with `BEGIN` or a guard, it is asked in that transaction.
    pub committed_schema_only: bool,
    /// Whether each batch the writer drains from its queue is committed at once (default: yes). Off, a batch also ends
    /// after 5 ms.
    pub autocommit_mode: bool,
    /// Whether the writes of different callers may share one transaction, committed together (default: yes).
    ///
    /// On, the writer takes every write waiting in its queue into one transaction and commits them with one `COMMIT`:
    /// one sync of the WAL for many writes, which is where most of the write throughput under concurrency comes from
    /// (see the benchmarks in the README). Each caller is still answered as on a connection of its own: when a failure
    /// loses the shared transaction, the writes that did not cause it run again, each alone. A `transaction` closure
    /// never shares one.
    ///
    /// Off, every write has a transaction of its own, committed before the next begins, and none is ever run twice.
    /// The price is one `COMMIT`, and with `synchronous` above `NORMAL` one sync, per write: under many concurrent
    /// writers, expect throughput to fall toward that of writes run one at a time. A lone write in autocommit mode is
    /// unaffected: it never shared a transaction. [`GkSqliteDb::set_autobatch`](crate::GkWriterControl::set_autobatch)
    /// changes it at run time.
    pub autobatch: bool,
    /// Whether each frame of the WAL is written with one call instead of two (default: no).
    ///
    /// SQLite writes a changed page to the WAL, and then the page's header with a call of its own. On, the two go out
    /// together, through a VFS of the crate's over SQLite's default one: about 5 % less time for a small write on a disk,
    /// 10 % in memory. The file is the same, for any program that reads it.
    ///
    /// The price is one guard of two. SQLite writes the header last so that a process killed between the calls leaves no
    /// new header before an old page. A process killed inside the one call can leave that; the header's checksum, which
    /// covers the page, then fails, and the unfinished commit is discarded when the database is next opened. After a
    /// power loss that checksum is what SQLite relies on either way.
    ///
    /// It saves nothing with an SQLite that writes the header first, as 3.45.1 does (the bundled one does not), and it does
    /// nothing where there is no WAL (a rollback journal, a database in memory), for a path whose URI names a
    /// `vfs`, or once the program has given SQLite another default VFS than when it was first used.
    pub join_wal_writes: bool,
}

/// Chainable construction of a [`GkSqliteConfig`]; `build()` validates it.
#[derive(Debug, Clone)]
pub struct GkSqliteConfigBuilder {
    pub(crate) config: GkSqliteConfig,
}

/// Whether threads wait awake for a moment before they sleep, for the writer thread and for blocked callers. See
/// [`GkSqliteConfig::spin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GkSpinOptions {
    /// The writer thread stays awake a few microseconds after its queue runs dry, so that the next write costs no
    /// wake-up.
    pub writer: bool,
    /// A caller blocked on the writer looks for its reply a few microseconds before it sleeps. Only a few callers in
    /// the process do at once.
    pub callers: bool,
}

// ============================================================================
// Contract Definition
// ============================================================================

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
    fn validate(&self) -> io::Result<()>;
}

/// Building a configuration step by step.
pub trait GkConfigurationBuilder: Sized {
    /// Starts from `config` instead of the defaults.
    fn from_config(config: GkSqliteConfig) -> Self;

    /// Whether `table_exists` and `column_exists` leave out what others have not committed. See
    /// [`GkSqliteConfig::committed_schema_only`].
    fn committed_schema_only(self, v: bool) -> Self;

    /// How long a wait for another's transaction or lock may last before it ends in `TIMEOUT`.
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

    /// Whether each frame of the WAL is written with one call: see [`GkSqliteConfig::join_wal_writes`].
    fn join_wal_writes(self, v: bool) -> Self;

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
    fn build(self) -> io::Result<GkSqliteConfig>;
}
