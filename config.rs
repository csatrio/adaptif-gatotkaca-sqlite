// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    contain::contain,
    erased::erased_closure,
    error::{GkPanicError, GkSqliteErrorEnum},
    pragma::{GkLockingMode, GkSqlitePragmas},
    queue::DEFAULT_WRITER_QUEUE_CAPACITY,
    thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_threadpool::GkArc;
use rusqlite::Connection;
use std::{fmt, time::Duration};

// ============================================================================
// Memory Budget Definition
// ============================================================================

/// How much memory one connection may use for the database's pages: its memory map and its page cache. Every reader
/// has its own of each, and so does the writer, so a database with N reading threads uses up to N + 1 of them.
///
/// By default ([`GkMemorySizing::Auto`]) both are sized from the database when it opens: see
/// [`sized_for`](Self::sized_for). Set them yourself with [`GkSqliteConfigBuilder::memory`] (or `reader_memory`,
/// `writer_memory`) when opening, [`GkSqliteDb::set_memory`](crate::GkSqliteDb::set_memory) and its siblings at run
/// time, and [`GkSqliteDb::set_thread_reader_memory`](crate::GkSqliteDb::set_thread_reader_memory) for one thread's
/// reader. Less cache means more reads from the file (or the OS cache); no mmap means every page is copied into the
/// cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GkMemoryBudget {
    /// The memory map in bytes (`PRAGMA mmap_size`). 0 turns it off.
    pub mmap_size: i64,
    /// The page cache in KiB (`PRAGMA cache_size = -cache_size_kib`). At least 1.
    pub cache_size_kib: i64,
}

impl GkMemoryBudget {
    /// For a server with a large database: 256 MB of mmap, 64 MB of page cache (the defaults before sizing).
    pub const LARGE: Self = Self::new(268_435_456, 64_000);
    /// For a small system: no mmap, 2 MB of page cache (SQLite's own defaults, as plain rusqlite has them).
    pub const SMALL: Self = Self::new(0, 2048);
    /// What a database with no file gets by default: 8 MB of mmap, 2 MB of page cache.
    pub const IN_MEMORY: Self = Self::new(8 << 20, 2048);
    /// The default of the most page cache [`sized_for`](Self::sized_for) gives (`GkSqliteConfig::max_auto_cache_kib`):
    /// 64 MB. Beyond it the operating system's cache, which every connection shares, serves the pages better than a
    /// copy per connection.
    pub const MAX_SIZED_CACHE_KIB: i64 = 65_536;

    pub const fn new(mmap_size: i64, cache_size_kib: i64) -> Self {
        Self {
            mmap_size,
            cache_size_kib,
        }
    }

    /// The budget [`GkMemorySizing::Auto`] gives a database whose file is `file_len` bytes long, or that has no file
    /// (`None`): [`IN_MEMORY`](Self::IN_MEMORY). So does an empty file (`Some(0)`), which a new database is, and a
    /// file whose size cannot be read (a warning is logged). `open` counts the `-wal` file in the size.
    ///
    /// For a file, the memory map is the file's size rounded up to a power of two of whole MB (at least 1 MB): a 4 MB
    /// database gets 4 MB, a 5 MB one 8 MB, so the whole file fits and no more is reserved. The page cache is a quarter
    /// of the map, at most `max_cache_kib` (by default [`MAX_SIZED_CACHE_KIB`](Self::MAX_SIZED_CACHE_KIB), set with
    /// [`GkSqliteConfigBuilder::max_auto_cache_kib`]; it also caps the cache of a database with no file). It is sized
    /// once, when the database opens: one that grows much keeps what it had until it is opened again, or until
    /// [`GkSqliteDb::set_memory`](crate::GkSqliteDb::set_memory). (SQLite caps the map at its own limit, about 2 GB.)
    pub fn sized_for(file_len: Option<u64>, max_cache_kib: i64) -> Self {
        const MB: u64 = 1 << 20;
        let max_cache_kib = max_cache_kib.max(1);
        // A new or empty file has nothing to size from yet: it gets what a database with no file gets, not a 1 MB map.
        let Some(len) = file_len.filter(|&len| len > 0) else {
            return Self::new(
                Self::IN_MEMORY.mmap_size,
                Self::IN_MEMORY.cache_size_kib.min(max_cache_kib),
            );
        };
        let mmap = len
            .div_ceil(MB)
            .max(1)
            .checked_next_power_of_two()
            .and_then(|mb| mb.checked_mul(MB))
            .map_or(i64::MAX, |bytes| i64::try_from(bytes).unwrap_or(i64::MAX));
        let cache_kib = (mmap / 4 / 1024).clamp(1, max_cache_kib);
        Self::new(mmap, cache_kib)
    }

    /// The two pragmas that set it.
    pub fn pragmas(self) -> GkSqlitePragmas {
        GkSqlitePragmas::none()
            .with_mmap_size(self.mmap_size)
            .with_cache_size_kib(self.cache_size_kib)
    }

    /// Checks the values: mmap at least 0, cache from 1 KiB to `i32::MAX` KiB.
    pub fn validate(self) -> Result<(), GkSqliteErrorEnum> {
        Ok(self.pragmas().validate()?)
    }

    /// Sets it on `pragmas`, keeping the rest.
    fn set_on(self, pragmas: &mut GkSqlitePragmas) {
        pragmas.mmap_size = Some(self.mmap_size);
        pragmas.cache_size_kib = Some(self.cache_size_kib);
    }
}

/// How a connection's memory map and page cache are chosen when the database opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GkMemorySizing {
    /// From the database: [`GkMemoryBudget::sized_for`] its file's size, or [`GkMemoryBudget::IN_MEMORY`] when it
    /// has none. An `mmap_size` or `cache_size_kib` set in the pragmas goes over it.
    #[default]
    Auto,
    /// These, over what the pragmas say.
    Fixed(GkMemoryBudget),
}

impl From<GkMemoryBudget> for GkMemorySizing {
    fn from(budget: GkMemoryBudget) -> Self {
        Self::Fixed(budget)
    }
}

impl GkMemorySizing {
    /// Sets on `pragmas` what this gives for a database whose file is `file_len` bytes long, or has none.
    /// `max_cache_kib` caps the cache `Auto` gives.
    pub(crate) fn resolve_on(
        self,
        pragmas: &mut GkSqlitePragmas,
        file_len: Option<u64>,
        max_cache_kib: i64,
    ) {
        match self {
            Self::Fixed(budget) => budget.set_on(pragmas),
            Self::Auto => {
                let sized = GkMemoryBudget::sized_for(file_len, max_cache_kib);
                // An explicit pragma is the caller's choice: it stays.
                pragmas.mmap_size.get_or_insert(sized.mmap_size);
                pragmas.cache_size_kib.get_or_insert(sized.cache_size_kib);
            }
        }
    }
}

// ============================================================================
// Connection Hook Definition
// ============================================================================

/// Which of the two connection kinds a hook is running for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GkConnectionRole {
    /// The connection owned by the dedicated writer thread.
    Writer,
    /// A thread-local read-only connection.
    Reader,
}

erased_closure!(
    /// Callback run once on every freshly opened connection, after the pragmas are applied.
    /// Use it to register custom SQL functions, collations or extensions. `new` returns it shared.
    pub struct GkConnectionHook: Fn(conn: &Connection, role: GkConnectionRole) -> rusqlite::Result<()>
);

impl fmt::Debug for GkConnectionHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GkConnectionHook(..)")
    }
}

/// SQLite holds the timeout as an `int` of milliseconds, and rusqlite panics on more.
pub(crate) fn check_busy_timeout(timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
    if timeout.as_millis() > i32::MAX as u128 {
        return Err(GkSqliteErrorEnum::InvalidInput(
            "busy_timeout must be at most i32::MAX milliseconds",
        ));
    }
    Ok(())
}

/// Zero would roll every transaction back before its first statement; the upper bound is `busy_timeout`'s, which keeps
/// the writer's deadlines far from overflowing an `Instant`.
fn check_idle_transaction_timeout(timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
    if timeout.is_zero() || timeout.as_millis() > i32::MAX as u128 {
        return Err(GkSqliteErrorEnum::InvalidInput(
            "idle_transaction_timeout must be more than 0 and at most i32::MAX milliseconds",
        ));
    }
    Ok(())
}

// ============================================================================
// Connection Options Definition
// ============================================================================

/// Everything needed to open and initialise one connection kind. Built from [`GkSqliteConfig`].
#[derive(Debug, Clone)]
pub struct GkConnectionOptions {
    pub pragmas: GkSqlitePragmas,
    pub busy_timeout: Duration,
    pub hook: Option<GkArc<GkConnectionHook>>,
    pub role: GkConnectionRole,
}

impl GkConnectionOptions {
    /// Runs the post-open initialisation shared by writer and reader connections.
    pub fn initialise(&self, conn: &Connection) -> Result<(), GkSqliteErrorEnum> {
        check_busy_timeout(self.busy_timeout)?;
        // First, so that a pragma which needs a lock waits as long as every later statement does.
        conn.busy_timeout(self.busy_timeout)?;
        self.pragmas.apply(conn)?;
        conn.set_prepared_statement_cache_capacity(crate::writer::STATEMENT_CACHE_CAPACITY);
        // BRANCH: user hook registered. It is the application's code, and runs on the writer thread for the writer:
        // contained, its panic payload included.
        if let Some(hook) = &self.hook {
            contain(|| hook.call(conn, self.role))
                .ok_or(GkSqliteErrorEnum::Panic(GkPanicError::CONNECTION_HOOK))??;
        }
        Ok(())
    }
}

// ============================================================================
// Configuration Definition
// ============================================================================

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

impl GkSpinOptions {
    /// Both wait awake: the default, for throughput.
    pub const ON: Self = Self {
        writer: true,
        callers: true,
    };
    /// Neither does: every wait sleeps at once, for the least CPU use.
    pub const OFF: Self = Self {
        writer: false,
        callers: false,
    };
}

impl Default for GkSpinOptions {
    fn default() -> Self {
        Self::ON
    }
}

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
    pub busy_timeout: Duration,
    /// A transaction or session unused this long is rolled back (default: 15 s). While one is open every other write
    /// waits. `None` leaves it open until it is ended, and waiting callers to their `Timeout`.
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
    /// its turn behind that transaction instead, and fails with `Timeout` after `busy_timeout`; so it does behind a
    /// session the calling thread itself holds (ask through the session's own queries then). Inside a transaction the
    /// thread opened with `BEGIN` or a guard, it is asked in that transaction.
    pub committed_schema_only: bool,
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
    /// unaffected: it never shared a transaction. [`GkSqliteDb::set_autobatch`](crate::GkSqliteDb::set_autobatch)
    /// changes it at run time.
    pub autobatch: bool,
}

impl Default for GkSqliteConfig {
    fn default() -> Self {
        Self {
            busy_timeout: Duration::from_secs(5),
            idle_transaction_timeout: Some(Duration::from_secs(15)),
            writer_queue_size: DEFAULT_WRITER_QUEUE_CAPACITY,
            autocommit_mode: true,
            autobatch: true,
            writer_pragmas: GkSqlitePragmas::writer_default(),
            reader_pragmas: GkSqlitePragmas::reader_default(),
            reader_memory: GkMemorySizing::Auto,
            writer_memory: GkMemorySizing::Auto,
            max_auto_cache_kib: GkMemoryBudget::MAX_SIZED_CACHE_KIB,
            on_connection_open: None,
            writer_thread: GkThreadOptions::default().named("sqlite-writer"),
            spin: GkSpinOptions::ON,
            committed_schema_only: false,
        }
    }
}

/// The smallest stack the writer thread may be given: SQLite's parser and the writer's own frames overflow less on
/// any statement (32 KiB does, in a debug build), and a stack overflow aborts the process. It is a floor, not a
/// promise: a deeply nested expression needs more, as it does on any thread that runs SQLite.
const MIN_WRITER_STACK: usize = 128 * 1024;

impl GkSqliteConfig {
    /// Starts a builder from the defaults.
    pub fn builder() -> GkSqliteConfigBuilder {
        GkSqliteConfigBuilder {
            config: Self::default(),
        }
    }

    /// Favours write throughput: bigger writer cache, in-memory temp store, rarer checkpoints.
    pub fn throughput() -> Self {
        Self {
            writer_pragmas: GkSqlitePragmas::writer_throughput(),
            ..Self::default()
        }
    }

    /// Favours durability: `synchronous=FULL` on the writer.
    pub fn durable() -> Self {
        Self {
            writer_pragmas: GkSqlitePragmas::writer_durable(),
            ..Self::default()
        }
    }

    /// Favours a small footprint: no mmap and a 2 MB page cache on every connection, the writer's included
    /// ([`GkMemoryBudget::SMALL`]).
    pub fn low_memory() -> Self {
        Self {
            reader_memory: GkMemorySizing::Fixed(GkMemoryBudget::SMALL),
            writer_memory: GkMemorySizing::Fixed(GkMemoryBudget::SMALL),
            ..Self::default()
        }
    }

    /// Checks the pieces that can be wrong before any thread or file is touched.
    pub fn validate(&self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: zero queue size cannot hold a message
        if self.writer_queue_size == 0 {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "writer_queue_size must be at least 1",
            ));
        }
        // BRANCH: a stack SQLite cannot run on: the writer thread would overflow it, which aborts the process
        if self
            .writer_thread
            .stack_size_bytes()
            .is_some_and(|bytes| bytes < MIN_WRITER_STACK)
        {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "the writer thread's stack must be at least 128 KiB",
            ));
        }
        check_busy_timeout(self.busy_timeout)?;
        if let Some(timeout) = self.idle_transaction_timeout {
            check_idle_transaction_timeout(timeout)?;
        }
        // BRANCH: a cap SQLite's cache_size cannot take
        if !(1..=i64::from(i32::MAX)).contains(&self.max_auto_cache_kib) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "max_auto_cache_kib must be from 1 to i32::MAX",
            ));
        }
        for sizing in [self.reader_memory, self.writer_memory] {
            if let GkMemorySizing::Fixed(budget) = sizing {
                budget.validate()?;
            }
        }
        self.writer_pragmas.validate()?;
        // BRANCH: an exclusive lock on the writer keeps every reader out, past `busy_timeout`, on every read
        if self.writer_pragmas.locking_mode == Some(GkLockingMode::Exclusive) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "writer locking_mode EXCLUSIVE locks out the readers",
            ));
        }
        // BRANCH: a read-only writer refuses every write
        if self.writer_pragmas.query_only == Some(true) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "writer query_only refuses every write",
            ));
        }
        self.reader_pragmas.validate()?;
        // BRANCH: an exclusive lock on a reader keeps the writer out (and, in WAL mode, fails its first write)
        if self.reader_pragmas.locking_mode == Some(GkLockingMode::Exclusive) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "reader locking_mode EXCLUSIVE locks out the writer",
            ));
        }
        Ok(())
    }

    pub(crate) fn writer_options(&self) -> GkConnectionOptions {
        GkConnectionOptions {
            role: GkConnectionRole::Writer,
            busy_timeout: self.busy_timeout,
            pragmas: self.writer_pragmas.clone(),
            hook: self.on_connection_open.clone(),
        }
    }

    pub(crate) fn reader_options(&self) -> GkConnectionOptions {
        GkConnectionOptions {
            role: GkConnectionRole::Reader,
            busy_timeout: self.busy_timeout,
            pragmas: self.reader_pragmas.clone(),
            hook: self.on_connection_open.clone(),
        }
    }
}

// ============================================================================
// Configuration Builder Definition
// ============================================================================

/// Chainable construction of a [`GkSqliteConfig`]; `build()` validates it.
#[derive(Debug, Clone)]
pub struct GkSqliteConfigBuilder {
    config: GkSqliteConfig,
}

impl GkSqliteConfigBuilder {
    pub fn from_config(config: GkSqliteConfig) -> Self {
        Self { config }
    }

    /// Whether `table_exists` and `column_exists` leave out what others have not committed. See
    /// [`GkSqliteConfig::committed_schema_only`].
    pub fn committed_schema_only(mut self, v: bool) -> Self {
        self.config.committed_schema_only = v;
        self
    }

    pub fn busy_timeout(mut self, v: Duration) -> Self {
        self.config.busy_timeout = v;
        self
    }

    pub fn idle_transaction_timeout(mut self, v: Duration) -> Self {
        self.config.idle_transaction_timeout = Some(v);
        self
    }

    pub fn writer_queue_size(mut self, v: usize) -> Self {
        self.config.writer_queue_size = v;
        self
    }

    pub fn autocommit_mode(mut self, v: bool) -> Self {
        self.config.autocommit_mode = v;
        self
    }

    /// Whether the writes of different callers may share one transaction: see [`GkSqliteConfig::autobatch`].
    pub fn autobatch(mut self, v: bool) -> Self {
        self.config.autobatch = v;
        self
    }

    pub fn writer_pragmas(mut self, v: GkSqlitePragmas) -> Self {
        self.config.writer_pragmas = v;
        self
    }

    pub fn reader_pragmas(mut self, v: GkSqlitePragmas) -> Self {
        self.config.reader_pragmas = v;
        self
    }

    /// The memory map and page cache of every connection, the writer's and each reader's: [`GkMemorySizing::Auto`]
    /// (the default: sized from the database) or a [`GkMemoryBudget`], which goes over the pragmas' values.
    pub fn memory(self, sizing: impl Into<GkMemorySizing>) -> Self {
        let sizing = sizing.into();
        self.writer_memory(sizing).reader_memory(sizing)
    }

    /// The memory map and page cache of each reader: [`GkMemorySizing::Auto`] (the default) or a
    /// [`GkMemoryBudget`].
    pub fn reader_memory(mut self, sizing: impl Into<GkMemorySizing>) -> Self {
        self.config.reader_memory = sizing.into();
        self
    }

    /// The memory map and page cache of the writer: [`GkMemorySizing::Auto`] (the default) or a [`GkMemoryBudget`].
    pub fn writer_memory(mut self, sizing: impl Into<GkMemorySizing>) -> Self {
        self.config.writer_memory = sizing.into();
        self
    }

    /// The most page cache, in KiB, [`GkMemorySizing::Auto`] gives one connection (default 65 536, 64 MB). Lower it
    /// for a small system with a large database; `i32::MAX` takes the cap away.
    pub fn max_auto_cache_kib(mut self, kib: i64) -> Self {
        self.config.max_auto_cache_kib = kib;
        self
    }

    pub fn on_connection_open<F>(mut self, f: F) -> Self
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        self.config.on_connection_open = Some(GkConnectionHook::new(f));
        self
    }

    pub fn writer_thread(mut self, v: GkThreadOptions) -> Self {
        self.config.writer_thread = v;
        self
    }

    /// Whether the writer thread and blocked callers wait awake before they sleep. See [`GkSqliteConfig::spin`].
    pub fn spin(mut self, v: GkSpinOptions) -> Self {
        self.config.spin = v;
        self
    }

    /// Whether the writer thread waits awake for the next write before it sleeps.
    pub fn writer_spin(mut self, v: bool) -> Self {
        self.config.spin.writer = v;
        self
    }

    /// Whether a blocked caller waits awake for its reply before it sleeps.
    pub fn caller_spin(mut self, v: bool) -> Self {
        self.config.spin.callers = v;
        self
    }

    pub fn build(self) -> Result<GkSqliteConfig, GkSqliteErrorEnum> {
        self.config.validate()?;
        Ok(self.config)
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    /// A panic payload whose own `Drop` panics.
    struct GkPanicsWhenDropped;

    impl Drop for GkPanicsWhenDropped {
        fn drop(&mut self) {
            panic!("expected by the test: the payload's drop");
        }
    }

    #[test]
    fn a_hook_whose_panic_payload_panics_when_dropped_is_still_a_hook_panic() {
        let options = GkConnectionOptions {
            pragmas: GkSqlitePragmas::none(),
            busy_timeout: Duration::from_secs(1),
            hook: Some(GkConnectionHook::new(|_, _| {
                std::panic::panic_any(GkPanicsWhenDropped)
            })),
            role: GkConnectionRole::Writer,
        };
        let conn = Connection::open_in_memory().unwrap();
        // The hook runs on the writer thread when it opens: nothing of the panic may get past `initialise`.
        let result = catch_unwind(AssertUnwindSafe(|| options.initialise(&conn)));
        assert!(
            matches!(
                result,
                Ok(Err(GkSqliteErrorEnum::Panic(GkPanicError::CONNECTION_HOOK)))
            ),
            "{result:?}"
        );
    }
}
