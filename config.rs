// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    erased::erased_closure,
    error::{GkPanicError, GkSqliteErrorEnum},
    pragma::{GkLockingMode, GkSqlitePragmas},
    thread_options::GkThreadOptions,
};
use adaptif_gatotkaca_utils::GkRefCounted;
use rusqlite::Connection;
use std::{
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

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
fn check_busy_timeout(timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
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
    pub hook: Option<GkRefCounted<GkConnectionHook>>,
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
        // BRANCH: user hook registered
        if let Some(hook) = &self.hook {
            catch_unwind(AssertUnwindSafe(|| hook.call(conn, self.role)))
                .map_err(|_| GkSqliteErrorEnum::Panic(GkPanicError::CONNECTION_HOOK))??;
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
    /// Pragmas applied to every reader connection (default: `query_only`, 256 MB mmap, 64 MB cache).
    pub reader_pragmas: GkSqlitePragmas,
    /// Name, stack size and start/stop hooks of the writer thread.
    pub writer_thread: GkThreadOptions,
    pub busy_timeout: Duration,
    /// How long a transaction opened with `BEGIN` or `SAVEPOINT`, or a session, may go unused before the writer rolls
    /// it back (default 15 s). Nothing else ends one whose owner forgot it, and every other write waits for it.
    pub idle_transaction_timeout: Duration,
    /// Capacity of the writer queue (per producing thread).
    pub writer_queue_size: usize,
    /// Runs on every new connection after its pragmas.
    pub on_connection_open: Option<GkRefCounted<GkConnectionHook>>,
    /// Whether the writer thread and blocked callers wait awake a few microseconds before they sleep (default: both
    /// do). Waiting awake trades CPU for throughput while writes keep coming, about two cores for one thread writing
    /// back to back and none when idle. [`GkSpinOptions::OFF`] puts every wait to sleep at once: the least CPU, for
    /// battery-powered or CPU-limited hosts, at the cost of a wake-up per write.
    pub spin: GkSpinOptions,
    pub autocommit_mode: bool,
    /// Whether the writes of different callers may share one transaction, committed together (default: yes).
    ///
    /// On, the writer takes every write waiting in its queue into one transaction and commits them with one `COMMIT`:
    /// one sync of the WAL for many writes, which is where most of the write throughput under concurrency comes from
    /// (see the benchmarks in the README). The price is a shared fate: writes in one batch are committed together, and
    /// a failure that ends the transaction (SQLite's own rollback after `INSERT OR ROLLBACK` or a full disk, a commit
    /// hook that says no, a `COMMIT` that fails) fails every write in it. Outside autocommit mode a `transaction`
    /// closure joins the batch too, so a closure that ends the transaction itself (`COMMIT`, `END`, `ROLLBACK`) fails
    /// the other writes of its batch, whether they were kept or not: the writer cannot tell which.
    ///
    /// Off, every write and every `transaction` closure has a transaction of its own, committed before the next
    /// begins: what one caller does never decides another's outcome, and a closure that ends its own transaction is
    /// answered as on a connection of its own (what it did stands). The price is one `COMMIT`, and with `synchronous`
    /// above `NORMAL` one sync, per write: under many concurrent writers, expect throughput to fall toward that of
    /// writes run one at a time. A lone write in autocommit mode is unaffected: it never shared a transaction.
    /// [`GkSqliteDb::set_autobatch`](crate::GkSqliteDb::set_autobatch) changes it at run time.
    pub autobatch: bool,
}

impl Default for GkSqliteConfig {
    fn default() -> Self {
        Self {
            busy_timeout: Duration::from_secs(5),
            idle_transaction_timeout: Duration::from_secs(15),
            writer_queue_size: 1024,
            autocommit_mode: true,
            autobatch: true,
            writer_pragmas: GkSqlitePragmas::writer_default(),
            reader_pragmas: GkSqlitePragmas::reader_default(),
            on_connection_open: None,
            writer_thread: GkThreadOptions::default().named("sqlite-writer"),
            spin: GkSpinOptions::ON,
        }
    }
}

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

    /// Favours a small footprint: 2 MB reader caches and no mmap.
    pub fn low_memory() -> Self {
        Self {
            reader_pragmas: GkSqlitePragmas::reader_low_memory(),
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
        check_busy_timeout(self.busy_timeout)?;
        check_idle_transaction_timeout(self.idle_transaction_timeout)?;
        self.writer_pragmas
            .validate()
            .map_err(|e| GkSqliteErrorEnum::InvalidInput(e.message()))?;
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
        self.reader_pragmas
            .validate()
            .map_err(|e| GkSqliteErrorEnum::InvalidInput(e.message()))?;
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

    pub fn busy_timeout(mut self, v: Duration) -> Self {
        self.config.busy_timeout = v;
        self
    }

    pub fn idle_transaction_timeout(mut self, v: Duration) -> Self {
        self.config.idle_transaction_timeout = v;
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
