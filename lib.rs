// ============================================================================
// Import Definition
// ============================================================================

pub mod async_api;
pub mod config;
pub mod counter;
mod erased;
pub mod error;
pub mod pragma;
pub mod queue;
pub mod reader;
pub mod reply;
pub mod router;
pub mod sqltext;
mod sync_api;
pub mod thread_options;
pub mod writer;

pub use adaptif_gatotkaca_utils::{FastU64Map, SqliteFastU64Map};
pub use async_api::GkSqliteFuture;
pub use config::*;
pub use counter::*;
pub use crossbeam_utils;
pub use error::{GkSqliteError, GkSqliteErrorEnum};
pub use pragma::GkSqlitePragmas;
pub use queue::GkQueueError;
pub use reader::{GkSqliteReader, query_map, query_row};
pub use router::{is_explicit_transaction_sql, is_readonly_batch, is_readonly_statement};
pub use rusqlite;
pub use smallvec;
pub use sqltext::GkSqlText;
pub use thread_options::GkThreadOptions;
pub use writer::*;

use queue::{GkWriterQueueConfig, GkWriterTx};
use smallvec::SmallVec;
use std::{
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
};

static DB_COUNTER: AtomicU64 = AtomicU64::new(1);

// ============================================================================
// Database Handle Definition
// ============================================================================

/// Thread-safe, cheap-to-clone database connection router.
/// Its synchronous methods are in `sync_api.rs`, its asynchronous ones in [`async_api`].
/// Automatically routes read queries to thread-local connections and write
/// statements to a single dedicated writer thread.
#[derive(Clone)]
pub struct GkSqliteDb {
    inner: Arc<GkSqliteDbInner>,
}

struct GkSqliteDbInner {
    id: u64,
    path: Arc<str>,
    config: GkSqliteConfig,
    reader_options: GkConnectionOptions,
    writer: GkSqliteWriterHandle,
    committed: GkSqliteCommitCounter,
}

impl GkSqliteDbInner {
    /// Runs `f` on this thread's read-only connection for this database.
    #[inline]
    fn with_reader<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<R, GkSqliteErrorEnum>,
    {
        GkSqliteReader::with_connection(self.id, &self.path, &self.reader_options, f)
    }
}

impl GkSqliteDb {
    /// Opens or creates a new SQLite database in WAL mode with read/write routing.
    pub fn open(path: &str, config: GkSqliteConfig) -> Result<Self, GkSqliteErrorEnum> {
        config.validate()?;
        let id = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
        let normalized_path: Arc<str> = if path == ":memory:" {
            Arc::from(format!("file:mem_{}?mode=memory&cache=shared", id))
        } else {
            Arc::from(path)
        };
        let committed = GkSqliteCommitCounter::new(0);
        let writer = GkSqliteWriterHandle::new(
            &normalized_path,
            &GkWriterQueueConfig {
                capacity: config.writer_queue_size,
            },
            committed.clone(),
            config.writer_options(),
            &config.writer_thread,
        )?;

        if !config.autocommit_mode {
            writer.set_autocommit_mode(false)?;
        }

        let inner = Arc::new(GkSqliteDbInner {
            id,
            path: normalized_path,
            reader_options: config.reader_options(),
            config,
            writer,
            committed,
        });

        Ok(Self { inner })
    }

    #[inline(always)]
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    #[inline(always)]
    pub fn path(&self) -> &str {
        &self.inner.path
    }

    #[inline(always)]
    pub fn config(&self) -> &GkSqliteConfig {
        &self.inner.config
    }

    #[inline(always)]
    pub fn last_committed(&self) -> u64 {
        self.inner.committed.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn is_autocommit_mode(&self) -> bool {
        self.inner.writer.is_autocommit_mode()
    }

    /// Read-only classification of one statement. A thread-local cache answers repeats without
    /// borrowing the reader connection or calling into SQLite.
    #[inline]
    fn classify_statement(&self, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
        if let Some(readonly) = router::cached_readonly(sql) {
            // Transaction-control SQL is never cached as classified, so this is safe to short-circuit.
            return Ok(readonly);
        }
        self.inner
            .with_reader(|conn| router::is_readonly_statement(conn, sql))
    }

    /// `execute` of a read-only statement: it runs on this thread's reader and changes no rows.
    fn execute_on_reader(
        &self,
        sql: &str,
        params: &GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.inner.with_reader(|conn| {
            let mut stmt = conn.prepare_cached(sql)?;
            let _ = stmt.execute(rusqlite::params_from_iter(params.iter()))?;
            Ok(GkSqliteWriteOutcome {
                rows: 0,
                seq: self.inner.committed.load(Ordering::Acquire),
                last_insert_rowid: 0,
            })
        })
    }

    #[inline(always)]
    pub fn writer_sender(&self) -> GkWriterTx<GkSqliteMsg> {
        self.inner.writer.sender().clone()
    }

    pub fn close(&mut self) -> Result<(), GkSqliteErrorEnum> {
        GkSqliteReader::close_thread_reader(self.inner.id);
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.writer.shutdown()?;
        }
        Ok(())
    }
}

/// Runs a read-only query on `conn` and materialises every row. Shared by the sync and async paths.
pub(crate) fn records_from_conn(
    conn: &rusqlite::Connection,
    sql: &str,
    params_val: &GkSqliteParams,
) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
    let mut stmt = conn.prepare_cached(sql)?;
    let col_names: Arc<[Arc<str>]> = stmt
        .column_names()
        .map(Arc::from)
        .collect::<Vec<_>>()
        .into();
    let col_count = col_names.len();
    let mut rows = stmt.query(rusqlite::params_from_iter(params_val.iter()))?;
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        let mut values = SmallVec::with_capacity(col_count);
        for i in 0..col_count {
            let val = sql_value_from_ref(row.get_ref(i)?)?;
            values.push(val);
        }
        results.push(GkSqliteRowRecord {
            column_names: col_names.clone(),
            values,
        });
    }
    drop(rows);
    Ok(results)
}
