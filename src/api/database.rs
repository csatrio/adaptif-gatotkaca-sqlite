//! A database as a whole: opening, closing and describing it, its owners, and what is set on its writer.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::helpers::{
    path::{database_file_len, gives_each_connection_its_own, resolved_once},
    refcount::intrusive_refcount,
};
use crate::{reader, setup};
use adaptif_gatotkaca_arc::{GkArc, GkCount};
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

// ============================================================================
// Ownership Definition
// ============================================================================

intrusive_refcount!(GkSqliteDb);

impl Drop for GkSqliteDb {
    fn drop(&mut self) {
        // Every thread's reader closes now (one in use closes when its thread is done with it). Then the writer stops,
        // its connection normally the last, which removes the WAL.
        // A panic of the writer is in the background errors: `Drop` has nobody to tell.
        let _ = self.writer.close_slots(&self.slots);
    }
}

impl GkSqliteDb {
    /// A handle of its own to this database, for work that outlives the call: a pooled read, an async transaction.
    ///
    /// `None` when this database no longer lives in the box `open` made for it: an application took it out by value
    /// (`GkArc::try_unwrap`, `GkArc::into_inner`) or swapped it through `GkArc::get_mut`. No handle can reach it then.
    pub(crate) fn counted(&self) -> Option<GkArc<Self>> {
        let this = self.this.load(Ordering::Relaxed);
        // BRANCH: moved out of its box: `this` names memory this database no longer lives in
        if !std::ptr::eq(this, self) {
            return None;
        }
        // SAFETY: `this` is from `GkArc::into_raw` in `open`, and the box it names is where `self` lives (checked
        // above), so it is alive and its count includes at least the handle the caller borrows through. The handle
        // made here only borrows that share: `ManuallyDrop` never gives it back, so `from_raw` takes nothing.
        let borrowed = std::mem::ManuallyDrop::new(unsafe { GkArc::from_raw(this) });
        // The clone adds this handle's own share.
        Some(GkArc::clone(&borrowed))
    }
}

// ============================================================================
// Opening And Closing Definition
// ============================================================================

static DB_COUNTER: AtomicU64 = AtomicU64::new(1);

impl GkDatabase for GkSqliteDb {
    fn open(path: &str, config: GkSqliteConfig) -> Result<GkArc<Self>, GkSqliteError> {
        config.validate()?;
        // BRANCH: SQLite would give the writer and every reader a database of its own
        if gives_each_connection_its_own(path) {
            return Err(GkSqliteError::invalid(error::PATH_IS_PRIVATE));
        }
        let id = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
        // Memory map and page cache, from the database's size unless set: before any connection opens, so that a new
        // file counts as empty. Resolved on the connections' options, not on the config kept: `config()` hands back
        // what the caller asked for, and a database opened with it again is sized for its own file.
        let errors = GkBackgroundErrors::new();
        let file_len = database_file_len(path)
            .map_err(|e| GkSqliteErrorCode::FILE_UNREADABLE.because(GkErrorCause::Io(e)))?;
        let mut reader_options = config.reader_options();
        let mut writer_options = config.writer_options();
        // BRANCH: an in-memory database cannot have WAL: it keeps its journal in memory, which is asked for instead
        if path == constants::MEMORY_PATH
            && writer_options.pragmas.journal_mode == Some(GkJournalMode::Wal)
        {
            writer_options.pragmas.journal_mode = Some(GkJournalMode::Memory);
        }
        let max_cache_kib = config.max_auto_cache_kib;
        config
            .reader_memory
            .resolve_on(&mut reader_options.pragmas, file_len, max_cache_kib);
        config
            .writer_memory
            .resolve_on(&mut writer_options.pragmas, file_len, max_cache_kib);
        let normalized_path: Box<str> = if path == constants::MEMORY_PATH {
            // The `memdb` VFS shares one database between connections, with ordinary locks that wait out
            // `busy_timeout`. A shared cache fails at once while the writer is busy.
            [
                constants::MEMORY_URI_PREFIX,
                GkDecimal::from(id).as_str(),
                constants::MEMORY_URI_SUFFIX,
            ]
            .concat()
            .into()
        } else {
            resolved_once(path)
        };
        let committed = GkSqliteCommitCounter::new(0);
        let setup = setup::GkSetupList::new(errors.clone());
        let slots = reader::GkSlotRegistry::new();
        let writer = GkSqliteWriterHandle::new(
            &normalized_path,
            &GkWriterQueueConfig {
                capacity: config.writer_queue_size,
            },
            writer_options,
            &config.writer_thread,
            config
                .idle_transaction_timeout
                .unwrap_or(std::time::Duration::MAX),
            config.spin,
            GkWriterShared {
                committed: committed.clone(),
                slots: slots.clone(),
                setup: setup.clone(),
                errors,
            },
        )?;

        if !config.autocommit_mode {
            writer.set_autocommit_mode(false)?;
        }
        if !config.autobatch {
            writer.set_autobatch(false)?;
        }

        let db = Self {
            refs: GkCount::new(),
            this: AtomicPtr::new(std::ptr::null_mut()),
            id,
            path: normalized_path,
            reader_options,
            config,
            writer,
            committed,
            setup,
            slots,
        }
        .into_counted();
        // The share goes out and comes back at once, so that `this` holds a pointer `into_raw` gave, as `from_raw`
        // in `counted` asks.
        let raw = GkArc::into_raw(db);
        // SAFETY: `raw` is from `into_raw` just above, taken back once, here.
        let db = unsafe { GkArc::from_raw(raw) };
        // Relaxed: the database is published to other threads only through a handle sent after this.
        db.this.store(raw.cast_mut(), Ordering::Relaxed);
        // The calling thread's reader is opened now: readers that cannot open (a reader pragma SQLite refuses, a
        // connection hook that fails for them) fail the open, not every read after it.
        db.on_reader(false, |_| Ok(()))?;
        Ok(db)
    }

    #[inline(always)]
    fn id(&self) -> u64 {
        self.id
    }

    #[inline(always)]
    fn path(&self) -> &str {
        &self.path
    }

    #[inline(always)]
    fn config(&self) -> &GkSqliteConfig {
        &self.config
    }

    #[inline(always)]
    fn last_committed(&self) -> u64 {
        self.committed.load(Ordering::Acquire)
    }

    #[inline]
    fn in_transaction(&self) -> bool {
        self.writer.holds_transaction()
    }

    #[inline(always)]
    fn background_errors(&self) -> &GkArc<GkBackgroundErrors> {
        &self.writer.errors
    }

    #[inline(always)]
    fn writer_sender(&self) -> GkArc<GkWriterTx<GkSqliteMsg>> {
        self.writer.sender().clone()
    }

    fn close(this: &mut GkArc<Self>) -> Result<(), GkSqliteError> {
        GkSqliteReader::close_thread_reader(this.id);
        if let Some(db) = GkArc::get_mut(this) {
            // The calling thread's own memory budget goes with its slot: kept, for the reader it opens next.
            let memory = reader::thread_memory(db.id);
            // This is the only handle: no thread uses a reader of it.
            let closed = db.writer.close_slots(&db.slots);
            let stopped = db.writer.shutdown();
            if memory.is_some() {
                let mut created = false;
                reader::set_thread_memory(db.id, &db.slots, memory, &mut created)?;
            }
            closed.and(stopped)?;
            // The last chance: the database is closed, but not all went well.
            return match db.background_errors().unheard() {
                Some(error) => Err(error),
                None => Ok(()),
            };
        }
        this.tell_owed()
    }

    fn open_in_memory() -> Result<GkArc<Self>, GkSqliteError> {
        Self::open(constants::MEMORY_PATH, GkSqliteConfig::default())
    }
}

// ============================================================================
// Writer Control Definition
// ============================================================================

impl GkWriterControl for GkSqliteDb {
    #[inline(always)]
    fn is_autocommit_mode(&self) -> bool {
        self.writer.is_autocommit_mode()
    }

    fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteError> {
        self.writer.set_autocommit_mode(enabled)
    }

    fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteError> {
        self.writer.set_autobatch(enabled)
    }

    fn is_autobatch(&self) -> bool {
        self.writer.is_autobatch()
    }

    fn checkpoint(&self) -> Result<(), GkSqliteError> {
        self.writer.checkpoint()
    }
}
