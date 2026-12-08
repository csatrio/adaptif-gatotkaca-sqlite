// ============================================================================
// Import Definition
// ============================================================================

pub mod async_api;
pub mod config;
mod connection_api;
pub mod counter;
mod erased;
pub mod error;
pub mod pragma;
pub mod queue;
pub mod reader;
mod refcount;
pub mod reply;
pub mod router;
pub mod setup;
mod spin;
mod sqlscan;
pub mod sqltext;
mod sync_api;
pub mod thread_options;
mod transaction_api;
pub mod writer;

pub use adaptif_gatotkaca_utils::{FastU64Map, GkRefCounted, SqliteFastU64Map};
pub use async_api::GkSqliteFuture;
pub use config::*;
pub use counter::*;
pub use crossbeam_utils;
pub use error::{GkOptionalExtension, GkPanicError, GkSqliteError, GkSqliteErrorEnum};
pub use pragma::{GkJournalMode, GkSqlitePragmas};
pub use queue::GkQueueError;
pub use reader::{GkSqliteReader, query_map, query_row};
pub use router::{is_explicit_transaction_sql, is_readonly_batch, is_readonly_statement};
pub use rusqlite;
pub use smallvec;
pub use sqltext::{GkSqlString, GkSqlText};
pub use thread_options::GkThreadOptions;
pub use transaction_api::{GkSavepoint, GkTransaction};
pub use writer::*;

use queue::{GkWriterQueueConfig, GkWriterTx};
use refcount::intrusive_refcount;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

static DB_COUNTER: AtomicU64 = AtomicU64::new(1);

// ============================================================================
// Database Handle Definition
// ============================================================================

/// Thread-safe database connection router.
/// Its synchronous methods are in `sync_api.rs`, its asynchronous ones in [`async_api`].
/// Automatically routes read queries to thread-local connections and write
/// statements to a single dedicated writer thread.
///
/// It counts its own owners: [`open`](Self::open) returns a `GkRefCounted<GkSqliteDb>`, cloning that is cheap, and the
/// writer stops with the last clone.
pub struct GkSqliteDb {
    config: GkSqliteConfig,
    reader_options: GkConnectionOptions,
    writer: GkSqliteWriterHandle,
    path: Box<str>,
    id: u64,
    committed: GkRefCounted<GkSqliteCommitCounter>,
    /// Registrations made at run time, which each reader applies before its next use.
    setup: GkRefCounted<setup::GkSetupList>,
    /// Each thread's slot of this database (its reader, its last write), closed all at once when the database drops.
    slots: GkRefCounted<reader::GkSlotRegistry>,
    refs: AtomicU32,
}

intrusive_refcount!(GkSqliteDb);

impl Drop for GkSqliteDb {
    fn drop(&mut self) {
        // Every thread's reader closes now: no thread can be using one, since none holds this database any more. Then
        // the writer stops, its connection the last, which removes the WAL.
        self.writer.close_slots(&self.slots);
    }
}

impl GkSqliteDb {
    /// Runs `f` on this thread's read-only connection for this database.
    #[inline]
    fn with_reader<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<R, GkSqliteErrorEnum>,
    {
        self.with_reader_mut(|conn| f(conn))
    }

    /// [`with_reader`](Self::with_reader), for what takes the connection mutably.
    #[inline]
    fn with_reader_mut<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteErrorEnum>,
    {
        let target = reader::GkReaderTarget {
            path: &self.path,
            options: &self.reader_options,
            setup: &self.setup,
            registry: &self.slots,
            id: self.id,
        };
        // A thread that reads but no longer writes gives back the sender slabs of databases that dropped.
        queue::sweep_thread_senders();
        let mut created = false;
        let result = GkSqliteReader::with_setup(&target, &mut created, f);
        self.slot_made(created);
        result
    }

    /// The calling thread's id for a message to the writer, with its slot of this database made first: the writer
    /// finds it there when the thread starts a transaction, and so learns when the thread exits.
    #[inline]
    pub(crate) fn caller(&self) -> GkCallerId {
        let created = reader::with_slot(self.id, &self.slots, |_, created| created);
        self.slot_made(created == Some(true));
        GkCallerId::current()
    }

    /// A thread made its slot of this database: a good time to have the writer unlink those of threads that exited,
    /// which a sleeping writer would not do by itself.
    #[inline]
    fn slot_made(&self, created: bool) {
        if created && self.slots.closed() > 0 {
            self.writer.prune_threads();
        }
    }

    /// Opens or creates a new SQLite database in WAL mode with read/write routing.
    pub fn open(
        path: &str,
        config: GkSqliteConfig,
    ) -> Result<GkRefCounted<Self>, GkSqliteErrorEnum> {
        config.validate()?;
        // BRANCH: SQLite would give the writer and every reader a database of its own
        if path.is_empty()
            || (path.starts_with("file:")
                && (path.starts_with("file::memory:") || path.contains("mode=memory"))
                && !path.contains("cache=shared"))
        {
            return Err(GkSqliteErrorEnum::InvalidInput(
                "the path gives every connection a database of its own; use \":memory:\"",
            ));
        }
        let id = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut config = config;
        // BRANCH: an in-memory database cannot have WAL: it keeps its journal in memory, which is asked for instead
        if path == ":memory:" && config.writer_pragmas.journal_mode == Some(GkJournalMode::Wal) {
            config.writer_pragmas.journal_mode = Some(GkJournalMode::Memory);
        }
        let normalized_path: Box<str> = if path == ":memory:" {
            // The `memdb` VFS shares one database between connections, with ordinary locks that wait out
            // `busy_timeout`. A shared cache fails at once while the writer is busy.
            format!("file:/gk_mem_{id}?vfs=memdb").into()
        } else {
            path.into()
        };
        let committed = GkSqliteCommitCounter::new(0);
        let setup = setup::GkSetupList::new();
        let slots = reader::GkSlotRegistry::new();
        let writer = GkSqliteWriterHandle::new(
            &normalized_path,
            &GkWriterQueueConfig {
                capacity: config.writer_queue_size,
            },
            config.writer_options(),
            &config.writer_thread,
            config.idle_transaction_timeout,
            config.spin,
            GkWriterShared {
                committed: committed.clone(),
                slots: slots.clone(),
                setup: setup.clone(),
            },
        )?;

        if !config.autocommit_mode {
            writer.set_autocommit_mode(false)?;
        }
        if !config.autobatch {
            writer.set_autobatch(false)?;
        }

        Ok(Self {
            refs: AtomicU32::new(0),
            id,
            path: normalized_path,
            reader_options: config.reader_options(),
            config,
            writer,
            committed,
            setup,
            slots,
        }
        .into_counted())
    }

    #[inline(always)]
    pub fn id(&self) -> u64 {
        self.id
    }

    #[inline(always)]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[inline(always)]
    pub fn config(&self) -> &GkSqliteConfig {
        &self.config
    }

    #[inline(always)]
    pub fn last_committed(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn is_autocommit_mode(&self) -> bool {
        self.writer.is_autocommit_mode()
    }

    /// Whether the calling thread holds a transaction it opened with `BEGIN` or `SAVEPOINT`. While it does, its
    /// statements and `query_*` calls run in that transaction, on the writer.
    #[inline]
    pub fn in_transaction(&self) -> bool {
        self.writer.holds_transaction()
    }

    /// Read-only classification of one statement. A thread-local cache answers repeats without
    /// borrowing the reader connection or calling into SQLite.
    #[inline]
    fn classify_statement(&self, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
        // BRANCH: a reader cannot see the caller's open transaction
        if self.in_transaction() {
            return Ok(false);
        }
        if let Some(readonly) = router::cached_readonly(sql) {
            // Transaction-control SQL is never cached as classified, so this is safe to short-circuit.
            return Ok(readonly);
        }
        // BRANCH: the text alone says so: no reader is needed, or opened
        if router::belongs_to_writer(sql) {
            self.make_way_for(sql);
            return Ok(false);
        }
        // The text and the cache are settled above: ask SQLite straight away.
        self.on_reader_or_writer(|conn| router::ask_sqlite(conn, sql))
    }

    /// Leaving WAL needs every other connection closed, and this thread's reader is the one that can be.
    fn make_way_for(&self, sql: &str) {
        if router::may_change_journal_mode(sql) {
            GkSqliteReader::close_thread_reader(self.id);
        }
    }

    /// Asks this thread's reader whether SQL is read-only. When it cannot prepare it but the writer connection has
    /// attached databases or temporary objects, the SQL goes to the writer, which can tell.
    fn on_reader_or_writer(
        &self,
        classify: impl FnOnce(&rusqlite::Connection) -> Result<bool, GkSqliteErrorEnum>,
    ) -> Result<bool, GkSqliteErrorEnum> {
        match self.with_reader(classify) {
            Err(GkSqliteErrorEnum::SqliteError(_)) if self.writer.has_private_schema() => Ok(false),
            result => result,
        }
    }

    /// `execute` of a read-only statement: it runs on this thread's reader and changes no rows.
    fn execute_on_reader(
        &self,
        sql: &str,
        params: &GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare_cached(sql)?;
            let bound = params.bound_to(&stmt)?;
            stmt.execute(bound)?;
            Ok(GkSqliteWriteOutcome {
                rows: 0,
                seq: self.last_committed(),
                last_insert_rowid: 0,
            })
        })
    }

    #[inline(always)]
    pub fn writer_sender(&self) -> GkRefCounted<GkWriterTx<GkSqliteMsg>> {
        self.writer.sender().clone()
    }

    /// Closes the calling thread's reader and, when `this` is the only handle, flushes and stops the writer.
    pub fn close(this: &mut GkRefCounted<Self>) -> Result<(), GkSqliteErrorEnum> {
        GkSqliteReader::close_thread_reader(this.id);
        if let Some(db) = GkRefCounted::get_mut(this) {
            // This is the only handle: no thread uses a reader of it.
            db.writer.close_slots(&db.slots);
            db.writer.shutdown()?;
        }
        Ok(())
    }
}
