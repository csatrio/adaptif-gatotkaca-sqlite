// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::helpers::{contain::contain, refcount::intrusive_refcount};
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use rusqlite::Connection;
use std::{fmt, time::Duration};

// ============================================================================
// Memory Budget Definition
// ============================================================================

impl GkMemoryBudget {
    /// For a server with a large database: 256 MB of mmap, 64 MB of page cache (the defaults before sizing).
    pub const LARGE: Self = Self {
        mmap_size: 268_435_456,
        cache_size_kib: 64_000,
    };

    /// For a small system: no mmap, 2 MB of page cache (SQLite's own defaults, as plain rusqlite has them).
    pub const SMALL: Self = Self {
        mmap_size: 0,
        cache_size_kib: 2048,
    };

    /// What a database with no file gets by default: 8 MB of mmap, 2 MB of page cache.
    pub const IN_MEMORY: Self = Self {
        mmap_size: 8 << 20,
        cache_size_kib: 2048,
    };

    /// The default of the most page cache [`sized_for`](Self::sized_for) gives (`GkSqliteConfig::max_auto_cache_kib`):
    /// 64 MB. Beyond it the operating system's cache, which every connection shares, serves the pages better than a
    /// copy per connection.
    pub const MAX_SIZED_CACHE_KIB: i64 = 65_536;

    /// Sets it on `pragmas`, keeping the rest.
    fn set_on(self, pragmas: &mut GkSqlitePragmas) {
        pragmas.mmap_size = Some(self.mmap_size);
        pragmas.cache_size_kib = Some(self.cache_size_kib);
    }
}

impl GkBudget for GkMemoryBudget {
    fn new(mmap_size: i64, cache_size_kib: i64) -> Self {
        Self {
            mmap_size,
            cache_size_kib,
        }
    }

    fn sized_for(file_len: Option<u64>, max_cache_kib: i64) -> Self {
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

    fn pragmas(self) -> GkSqlitePragmas {
        GkSqlitePragmas::none()
            .with_mmap_size(self.mmap_size)
            .with_cache_size_kib(self.cache_size_kib)
    }

    fn validate(self) -> Result<(), GkSqliteErrorEnum> {
        Ok(self.pragmas().validate()?)
    }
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

intrusive_refcount!(GkConnectionHook);

impl GkConnectionCallback for GkConnectionHook {
    fn new<F>(f: F) -> GkArc<Self>
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        Self {
            f: Box::new(f),
            refs: GkCount::new(),
        }
        .into_counted()
    }

    fn call(&self, conn: &Connection, role: GkConnectionRole) -> rusqlite::Result<()> {
        (self.f)(conn, role)
    }
}

impl fmt::Debug for GkConnectionHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(constants::CONNECTION_HOOK_DEBUG)
    }
}

/// SQLite holds the timeout as an `int` of milliseconds, and rusqlite panics on more.
pub(crate) fn check_busy_timeout(timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
    if timeout.as_millis() > i32::MAX as u128 {
        return Err(GkSqliteErrorEnum::InvalidInput(
            error::BUSY_TIMEOUT_TOO_LONG,
        ));
    }
    Ok(())
}

/// Zero would roll every transaction back before its first statement; the upper bound is `busy_timeout`'s, which keeps
/// the writer's deadlines far from overflowing an `Instant`.
fn check_idle_transaction_timeout(timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
    if timeout.is_zero() || timeout.as_millis() > i32::MAX as u128 {
        return Err(GkSqliteErrorEnum::InvalidInput(
            error::IDLE_TIMEOUT_OUT_OF_RANGE,
        ));
    }
    Ok(())
}

// ============================================================================
// Connection Options Definition
// ============================================================================

impl GkConnectionInit for GkConnectionOptions {
    fn initialise(&self, conn: &Connection) -> Result<(), GkSqliteErrorEnum> {
        check_busy_timeout(self.busy_timeout)?;
        // First, so that a pragma which needs a lock waits as long as every later statement does.
        conn.busy_timeout(self.busy_timeout)?;
        self.pragmas.apply(conn)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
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
            writer_thread: GkThreadOptions::default().named(constants::WRITER_THREAD_NAME),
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

impl GkConfiguration for GkSqliteConfig {
    fn builder() -> GkSqliteConfigBuilder {
        GkSqliteConfigBuilder {
            config: Self::default(),
        }
    }

    fn throughput() -> Self {
        Self {
            writer_pragmas: GkSqlitePragmas::writer_throughput(),
            ..Self::default()
        }
    }

    fn durable() -> Self {
        Self {
            writer_pragmas: GkSqlitePragmas::writer_durable(),
            ..Self::default()
        }
    }

    fn low_memory() -> Self {
        Self {
            reader_memory: GkMemorySizing::Fixed(GkMemoryBudget::SMALL),
            writer_memory: GkMemorySizing::Fixed(GkMemoryBudget::SMALL),
            ..Self::default()
        }
    }

    fn validate(&self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: zero queue size cannot hold a message
        if self.writer_queue_size == 0 {
            return Err(GkSqliteErrorEnum::InvalidInput(error::WRITER_QUEUE_EMPTY));
        }
        // BRANCH: a stack SQLite cannot run on: the writer thread would overflow it, which aborts the process
        if self
            .writer_thread
            .stack_size_bytes()
            .is_some_and(|bytes| bytes < MIN_WRITER_STACK)
        {
            return Err(GkSqliteErrorEnum::InvalidInput(
                error::WRITER_STACK_TOO_SMALL,
            ));
        }
        check_busy_timeout(self.busy_timeout)?;
        if let Some(timeout) = self.idle_transaction_timeout {
            check_idle_transaction_timeout(timeout)?;
        }
        // BRANCH: a cap SQLite's cache_size cannot take
        if !(1..=i64::from(i32::MAX)).contains(&self.max_auto_cache_kib) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                error::MAX_AUTO_CACHE_OUT_OF_RANGE,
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
                error::WRITER_LOCKING_EXCLUSIVE,
            ));
        }
        // BRANCH: a read-only writer refuses every write
        if self.writer_pragmas.query_only == Some(true) {
            return Err(GkSqliteErrorEnum::InvalidInput(error::WRITER_QUERY_ONLY));
        }
        self.reader_pragmas.validate()?;
        // BRANCH: an exclusive lock on a reader keeps the writer out (and, in WAL mode, fails its first write)
        if self.reader_pragmas.locking_mode == Some(GkLockingMode::Exclusive) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                error::READER_LOCKING_EXCLUSIVE,
            ));
        }
        Ok(())
    }
}

// ============================================================================
// Configuration Builder Definition
// ============================================================================

impl GkConfigurationBuilder for GkSqliteConfigBuilder {
    fn from_config(config: GkSqliteConfig) -> Self {
        Self { config }
    }

    fn committed_schema_only(mut self, v: bool) -> Self {
        self.config.committed_schema_only = v;
        self
    }

    fn busy_timeout(mut self, v: Duration) -> Self {
        self.config.busy_timeout = v;
        self
    }

    fn idle_transaction_timeout(mut self, v: Duration) -> Self {
        self.config.idle_transaction_timeout = Some(v);
        self
    }

    fn writer_queue_size(mut self, v: usize) -> Self {
        self.config.writer_queue_size = v;
        self
    }

    fn autocommit_mode(mut self, v: bool) -> Self {
        self.config.autocommit_mode = v;
        self
    }

    fn autobatch(mut self, v: bool) -> Self {
        self.config.autobatch = v;
        self
    }

    fn writer_pragmas(mut self, v: GkSqlitePragmas) -> Self {
        self.config.writer_pragmas = v;
        self
    }

    fn reader_pragmas(mut self, v: GkSqlitePragmas) -> Self {
        self.config.reader_pragmas = v;
        self
    }

    fn memory(self, sizing: impl Into<GkMemorySizing>) -> Self {
        let sizing = sizing.into();
        self.writer_memory(sizing).reader_memory(sizing)
    }

    fn reader_memory(mut self, sizing: impl Into<GkMemorySizing>) -> Self {
        self.config.reader_memory = sizing.into();
        self
    }

    fn writer_memory(mut self, sizing: impl Into<GkMemorySizing>) -> Self {
        self.config.writer_memory = sizing.into();
        self
    }

    fn max_auto_cache_kib(mut self, kib: i64) -> Self {
        self.config.max_auto_cache_kib = kib;
        self
    }

    fn on_connection_open<F>(mut self, f: F) -> Self
    where
        F: Fn(&Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        self.config.on_connection_open = Some(GkConnectionHook::new(f));
        self
    }

    fn writer_thread(mut self, v: GkThreadOptions) -> Self {
        self.config.writer_thread = v;
        self
    }

    fn spin(mut self, v: GkSpinOptions) -> Self {
        self.config.spin = v;
        self
    }

    fn writer_spin(mut self, v: bool) -> Self {
        self.config.spin.writer = v;
        self
    }

    fn caller_spin(mut self, v: bool) -> Self {
        self.config.spin.callers = v;
        self
    }

    fn build(self) -> Result<GkSqliteConfig, GkSqliteErrorEnum> {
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
