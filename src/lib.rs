// Banned outside tests (`src/AGENTS.md`, "Code rules"). Here and not in `[lints]`, which cannot leave the tests out.
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

// ============================================================================
// Import Definition
// ============================================================================

mod api;
pub mod contracts;
pub mod error;
mod helpers;
mod reading;
mod settings;
mod sql;
mod writing;

// The folders are private: a module's path, for users and inside the crate, is `writer`, not `writing::writer`.
pub use api::async_api;
use api::{async_transaction, sync_api, transaction_api};
pub use helpers::u64map;
use helpers::{constants, contain, erased, refcount};
pub use reading::{read_pool, reader};
pub use settings::{config, pragma, setup, thread_options};
use sql::sqlscan;
pub use sql::{counter, router, sqltext};
use writing::spin;
pub use writing::{queue, reply, writer};

pub use adaptif_gatotkaca_arc::{GkArc, GkCount, Intrusive};
pub use adaptif_gatotkaca_threadpool_interface::BlockingExecutor;
pub use adaptif_gatotkaca_utils::Backoff;
pub use async_api::GkSqliteFuture;
pub use async_transaction::{
    GkAsyncSavepoint, GkAsyncTransaction, GkBeginFuture, GkRowFuture, GkRowsFuture,
};
pub use config::*;
pub use contracts::*;
pub use counter::*;
pub use error::{GkPanicError, GkSqliteError, GkSqliteErrorEnum};
pub use pragma::{GkJournalMode, GkSqlitePragmas};
pub use queue::GkQueueError;
pub use read_pool::GkReadPool;
pub use reader::GkSqliteReader;
pub use rusqlite;
pub use sqltext::{GkSqlString, GkSqlText};
pub use thread_options::GkThreadOptions;
pub use transaction_api::{GkSavepoint, GkTransaction};
pub use u64map::{FastU64Map, GkBuildU64Hasher, GkU64Hasher, SqliteFastU64Map};
pub use writer::*;

use helpers::text::GkDecimal;
use queue::{GkWriterQueueConfig, GkWriterTx};
use refcount::intrusive_refcount;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

static DB_COUNTER: AtomicU64 = AtomicU64::new(1);

/// The size of the database file `path` names, 0 if it does not exist yet, or `None` for a database with no file (in
/// memory). A `file:` URI is read as SQLite reads it: the path before `?`, with `//` after the scheme taken as an empty
/// authority.
fn database_file_len(path: &str) -> Option<u64> {
    let file = match path.strip_prefix(constants::URI_FILE_PREFIX) {
        Some(uri) => {
            let (name, query) = split_uri(uri);
            if is_memory_name(name)
                || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true)
                || has_uri_param(query, constants::VFS, constants::MEMDB, false)
            {
                return None;
            }
            percent_decode(uri_file(name)?)?
        }
        None if path == constants::MEMORY_PATH || path.is_empty() => return None,
        None => path.to_owned(),
    };
    // The WAL holds pages not yet checkpointed into the file: a database is as large as both.
    let len_of = |file: &str| match std::fs::metadata(file) {
        Ok(meta) => Some(meta.len()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
        Err(e) => {
            log::warn!(
                "cannot read the size of {file} ({e}): its memory is sized as for a database with no file"
            );
            None
        }
    };
    let wal = [file.as_str(), constants::WAL_FILE_SUFFIX].concat();
    Some(len_of(&file)?.saturating_add(len_of(&wal)?))
}

/// The file a URI's name stands for, without its authority: `file://localhost/x` and `file:///x` name `/x`. `None` for
/// any other authority, which SQLite refuses, and so does `open`.
fn uri_file(name: &str) -> Option<&str> {
    let Some(rest) = name.strip_prefix(constants::URI_AUTHORITY_START) else {
        return Some(name);
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    (authority.is_empty() || authority == constants::LOCALHOST).then_some(path)
}

/// A URI's name and its query, without the fragment.
fn split_uri(uri: &str) -> (&str, &str) {
    let uri = uri.split_once('#').map_or(uri, |(before, _)| before);
    uri.split_once('?').unwrap_or((uri, ""))
}

/// Whether a URI's query sets `key` to `value`, read as SQLite reads it: `%XX` escapes decoded in both, and of a key
/// given twice the last one counts (`mode`, `cache`) or the first (`vfs`), as `last` says.
fn has_uri_param(query: &str, key: &str, value: &str, last: bool) -> bool {
    let mut values = query.split('&').filter_map(|param| {
        let (name, given) = param.split_once('=').unwrap_or((param, ""));
        (percent_decode(name).as_deref() == Some(key)).then(|| percent_decode(given))
    });
    let found = if last {
        values.next_back()
    } else {
        values.next()
    };
    found.flatten().as_deref() == Some(value)
}

/// Whether a URI's name is `:memory:`, escapes decoded.
fn is_memory_name(name: &str) -> bool {
    percent_decode(name).as_deref() == Some(constants::MEMORY_PATH)
}

/// A URI's name with its `%XX` escapes decoded, as SQLite decodes them. `None` when it is not UTF-8 once decoded.
fn percent_decode(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let hex = |at: usize| bytes.get(at).and_then(|b| char::from(*b).to_digit(16));
    while let Some(&byte) = bytes.get(i) {
        match (byte, hex(i + 1), hex(i + 2)) {
            // BRANCH: `%00` ends the text, as it does for SQLite
            (b'%', Some(0), Some(0)) => break,
            (b'%', Some(high), Some(low)) => {
                // Two hex digits make one byte: below 256.
                out.push(u8::try_from(high * 16 + low).ok()?);
                i += 3;
            }
            _ => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// Whether SQLite opens `path` as a database private to each connection: the empty path, a URI that names no file
/// (`file:`, a temporary database), an in-memory URI without a shared cache, or a `memdb` name that does not start with
/// `/` (only those are shared between connections).
fn gives_each_connection_its_own(path: &str) -> bool {
    let Some(uri) = path.strip_prefix(constants::URI_FILE_PREFIX) else {
        return path.is_empty();
    };
    let (name, query) = split_uri(uri);
    // BRANCH: the memdb VFS shares a database only under a name that starts with `/`
    if has_uri_param(query, constants::VFS, constants::MEMDB, false) {
        return !percent_decode(name).is_some_and(|name| name.starts_with('/'));
    }
    // BRANCH: in memory: one database only through a shared cache
    if is_memory_name(name) || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true)
    {
        return !has_uri_param(query, constants::CACHE, constants::SHARED, true);
    }
    // No file named: SQLite gives each connection a temporary database.
    uri_file(name).is_some_and(str::is_empty)
}

/// `path` with a relative file name made absolute, against the directory the process is in now. Every reader opens the
/// path when its thread first reads, which may be after the process has moved to another directory: it would open
/// another file of that name there, or none. A path that cannot be resolved (no current directory, a name that is not
/// UTF-8 once joined) is kept as given, and so is a URI for a VFS of its own, whose names are its own business.
fn resolved_once(path: &str) -> Box<str> {
    let Some(uri) = path.strip_prefix(constants::URI_FILE_PREFIX) else {
        return std::path::absolute(path)
            .ok()
            .and_then(|absolute| absolute.to_str().map(Box::from))
            .unwrap_or_else(|| path.into());
    };
    let (name, query) = split_uri(uri);
    // The VFS named, if one is: the first `vfs`, as SQLite takes it. Those of SQLite's own that name files as the
    // default one does are resolved too.
    let vfs = query.split('&').find_map(|param| {
        let (key, value) = param.split_once('=').unwrap_or((param, ""));
        (percent_decode(key).as_deref() == Some(constants::VFS)).then(|| percent_decode(value))
    });
    let names_files = match &vfs {
        None => true,
        Some(Some(vfs)) => {
            matches!(
                vfs.as_str(),
                constants::UNIX
                    | constants::UNIX_EXCL
                    | constants::UNIX_NONE
                    | constants::UNIX_DOTFILE
            )
        }
        Some(None) => false,
    };
    let in_memory = is_memory_name(name)
        || has_uri_param(query, constants::MODE, constants::MEMORY_LOWER, true);
    // BRANCH: absolute already (an authority is followed by one; a leading `/` may be written `%2F`), in memory, or
    // not ours to read
    if !names_files || in_memory || percent_decode(name).is_none_or(|name| name.starts_with('/')) {
        return path.into();
    }
    let Some(directory) = std::env::current_dir()
        .ok()
        .and_then(|directory| directory.to_str().map(str::to_owned))
    else {
        return path.into();
    };
    // What a URI reads as its own is escaped: `%`, and the `?` and `#` that would end the name.
    let mut resolved = String::with_capacity(path.len() + directory.len() + 8);
    resolved.push_str(constants::URI_FILE_PREFIX);
    for c in directory.chars() {
        match c {
            '%' => resolved.push_str(constants::ESCAPED_PERCENT),
            '?' => resolved.push_str(constants::ESCAPED_QUESTION_MARK),
            '#' => resolved.push_str(constants::ESCAPED_HASH),
            c => resolved.push(c),
        }
    }
    if !resolved.ends_with('/') {
        resolved.push('/');
    }
    resolved.push_str(uri);
    resolved.into()
}

/// Whether a read failed with SQLite's plain `SQLITE_ERROR`, which is what a table or column that is not there gives.
#[inline]
fn is_sql_error<R>(result: &Result<R, GkSqliteErrorEnum>) -> bool {
    matches!(
        result,
        Err(GkSqliteErrorEnum::SqliteError(rusqlite::Error::SqliteFailure(failure, _)))
            if failure.extended_code.get() == rusqlite::ffi::SQLITE_ERROR
    )
}

// ============================================================================
// Database Handle Definition
// ============================================================================

/// Thread-safe database connection router.
/// Its synchronous methods are in `sync_api.rs`, its asynchronous ones in [`async_api`].
/// Automatically routes read queries to thread-local connections and write
/// statements to a single dedicated writer thread.
///
/// It counts its own owners: [`open`](Self::open) returns a `GkArc<GkSqliteDb>`, cloning that is cheap, and the
/// writer stops with the last clone.
pub struct GkSqliteDb {
    config: GkSqliteConfig,
    reader_options: GkConnectionOptions,
    writer: GkSqliteWriterHandle,
    path: Box<str>,
    id: u64,
    committed: GkArc<GkSqliteCommitCounter>,
    /// Registrations made at run time, which each reader applies before its next use.
    setup: GkArc<setup::GkSetupList>,
    /// Each thread's slot of this database (its reader, its last write), closed all at once when the database drops.
    slots: GkArc<reader::GkSlotRegistry>,
    /// The box this lives in, as `Box::into_raw` gave it: the pointer a handle made from `&self` must hold, since one
    /// made from the reference could only read, and the last handle frees the box through its pointer. Set once by
    /// `open`, before the database is shared.
    this: AtomicPtr<GkSqliteDb>,
    refs: GkCount,
}

intrusive_refcount!(GkSqliteDb);

impl Drop for GkSqliteDb {
    fn drop(&mut self) {
        // Every thread's reader closes now (one in use closes when its thread is done with it). Then the writer stops,
        // its connection normally the last, which removes the WAL.
        // A panic of the writer is in the log: `Drop` has nobody to tell.
        let _ = self.writer.close_slots(&self.slots);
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
        self.on_reader(true, f)
    }

    /// Runs `f` on this thread's reader. `running`: `f` runs a read, and is not only asking whether the reader can
    /// prepare a statement (which fails every time for a table only the writer has).
    #[inline]
    fn on_reader<F, R>(&self, running: bool, f: F) -> Result<R, GkSqliteErrorEnum>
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
        let result = GkSqliteReader::with_setup(&target, &mut created, |conn| {
            let result = f(conn);
            // BRANCH: the reader could not run it, and the writer has a schema of its own. A statement prepared while
            // its table was the database's, and is the writer's alone now, fails when it is stepped: forgotten here,
            // so that the next look at the text (`reader_prepares`) prepares it anew and sends it to the writer.
            if running && is_sql_error(&result) && self.writer.has_private_schema() {
                conn.flush_prepared_statement_cache();
            }
            result
        });
        self.slot_made(created);
        result
    }

    /// Refuses a call that waits for the writer from a row callback of this thread, on a database that is not in WAL:
    /// there the writer's commit waits for the callback's own read to end, and the call for the commit, until
    /// `busy_timeout` has passed. Said at once instead.
    #[inline]
    pub(crate) fn refuse_in_callback_without_wal(&self) -> Result<(), GkSqliteErrorEnum> {
        if !self.writer.is_wal() && reader::in_row_callback(self.id) {
            return Err(GkSqliteErrorEnum::InvalidInput(
                error::WRITE_IN_ROW_CALLBACK,
            ));
        }
        Ok(())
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
        if created && self.slots.closed() > 0 && !self.writer.prune_threads() {
            // SAFETY: the writer takes no more messages, and `close_all` runs only from `Drop`, which has the database
            // to itself.
            unsafe { self.slots.prune_orphaned() };
        }
    }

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

    /// Read-only classification of one statement. A thread-local cache answers repeats without
    /// borrowing the reader connection or calling into SQLite.
    #[inline]
    fn classify_statement(&self, sql: &str) -> Result<bool, GkSqliteErrorEnum> {
        self.classify_noting(sql, &mut true)
    }

    /// [`classify_statement`](Self::classify_statement) for a call that returns no rows (`execute`). When this
    /// thread's reader could not be had to ask (a row callback of this thread holds it, it could not be opened or set
    /// up), the writer takes the statement: a write needs no reader, and one that only reads is answered there as a
    /// reader would answer it. An error of the statement's own (it does not prepare) stays its error.
    ///
    /// `None`: the reader could not be had, and nothing is known of the statement.
    pub(crate) fn classify_for_execute(
        &self,
        sql: &str,
    ) -> Result<Option<bool>, GkSqliteErrorEnum> {
        let mut had = true;
        match self.classify_noting(sql, &mut had) {
            Err(_) if !had => Ok(None),
            classified => classified.map(Some),
        }
    }

    /// [`classify_statement`](Self::classify_statement); `had` is set to `false` when the reader could not be had.
    fn classify_noting(&self, sql: &str, had: &mut bool) -> Result<bool, GkSqliteErrorEnum> {
        // BRANCH: a reader cannot see the caller's open transaction
        if self.in_transaction() {
            return Ok(false);
        }
        // BRANCH: the transaction this thread held was rolled back for being idle, and it has not been told. A read
        // would answer from outside it, without the thread's own writes and without a word: it is told here, as its
        // next write is. (The statement that ends or begins a transaction says the loss is known of.)
        if self.writer.any_lost()
            && reader::transaction_lost(self.id)
            && router::transaction_verb(sql).is_none()
        {
            return Err(GkSqliteErrorEnum::TransactionAborted);
        }
        // BRANCH: about a schema the writer may have and readers lack (a temporary table, an attached database). Before
        // the cache: the answer changed when the writer got one.
        let private_schema = self.writer.has_private_schema();
        if private_schema && router::reads_schema(sql) {
            return Ok(false);
        }
        if let Some(readonly) = router::cached_readonly(sql) {
            // BRANCH: remembered as a read, of another database of this thread perhaps, or from before the writer had a
            // schema of its own: the text may name a table only the writer has now, which the reader cannot prepare
            if readonly && private_schema {
                return self.reader_prepares(sql, had);
            }
            // Transaction-control SQL is never cached as classified, so this is safe to short-circuit.
            return Ok(readonly);
        }
        // BRANCH: the text alone says so: no reader is needed, or opened
        if router::belongs_to_writer(sql) {
            self.make_way_for(sql);
            return Ok(false);
        }
        // The text and the cache are settled above: ask SQLite straight away.
        self.on_reader_or_writer(had, |conn| router::ask_sqlite(conn, sql))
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
        had: &mut bool,
        classify: impl FnOnce(&rusqlite::Connection) -> Result<bool, GkSqliteErrorEnum>,
    ) -> Result<bool, GkSqliteErrorEnum> {
        let mut asked = false;
        let answer = self.on_reader(false, |conn| {
            asked = true;
            classify(conn)
        });
        *had = asked;
        match answer {
            Err(GkSqliteErrorEnum::SqliteError(_)) if self.writer.has_private_schema() => Ok(false),
            // BRANCH: the thread is exiting and its reader is gone (a thread-local destructor): the writer runs the
            // statement, whatever it is, instead of a write being refused for want of a reader to ask
            Err(GkSqliteErrorEnum::Panic(GkPanicError::THREAD_EXITING)) => Ok(false),
            result => result,
        }
    }

    /// Whether this thread's reader can prepare a statement known to be read-only. When it cannot, the statement goes
    /// to the writer, which has the attached databases and temporary objects the reader lacks, or reports the error.
    /// The statement stays in the reader's cache for the read that follows.
    fn reader_prepares(&self, sql: &str, had: &mut bool) -> Result<bool, GkSqliteErrorEnum> {
        let mut asked = false;
        let prepared = self.on_reader(false, |conn| {
            asked = true;
            Ok(conn.prepare_cached(sql).map(drop)?)
        });
        *had = asked;
        match prepared {
            Ok(()) => Ok(true),
            Err(GkSqliteErrorEnum::SqliteError(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Read-only classification of a batch, for one that is not the writer's by its text. With a schema of the
    /// writer's own, what an earlier look remembered is not trusted: the batch may name a table only the writer has
    /// now.
    /// `None`: the reader could not be had, and nothing is known of the batch.
    pub(crate) fn classify_batch(&self, sql: &str) -> Result<Option<bool>, GkSqliteErrorEnum> {
        let private_schema = self.writer.has_private_schema();
        let mut had = true;
        let classified = self.on_reader_or_writer(&mut had, |conn| {
            if private_schema {
                router::ask_sqlite_about_batch(conn, sql)
            } else {
                router::is_readonly_batch(conn, sql)
            }
        });
        // BRANCH: the reader could not be had: the writer runs the batch, which returns no rows wherever it runs
        match classified {
            Err(_) if !had => Ok(None),
            classified => classified.map(Some),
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
            Ok(self.read_only_outcome())
        })
    }

    /// The outcome of a read-only statement or batch run on a reader: no row changed, as of the last commit.
    fn read_only_outcome(&self) -> GkSqliteWriteOutcome {
        GkSqliteWriteOutcome {
            rows: 0,
            seq: self.last_committed(),
            last_insert_rowid: 0,
        }
    }
}

impl GkDatabase for GkSqliteDb {
    fn open(path: &str, config: GkSqliteConfig) -> Result<GkArc<Self>, GkSqliteErrorEnum> {
        config.validate()?;
        // BRANCH: SQLite would give the writer and every reader a database of its own
        if gives_each_connection_its_own(path) {
            return Err(GkSqliteErrorEnum::InvalidInput(error::PATH_IS_PRIVATE));
        }
        let id = DB_COUNTER.fetch_add(1, Ordering::Relaxed);
        // Memory map and page cache, from the database's size unless set: before any connection opens, so that a new
        // file counts as empty. Resolved on the connections' options, not on the config kept: `config()` hands back
        // what the caller asked for, and a database opened with it again is sized for its own file.
        let file_len = database_file_len(path);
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
        let setup = setup::GkSetupList::new();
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
    fn writer_sender(&self) -> GkArc<GkWriterTx<GkSqliteMsg>> {
        self.writer.sender().clone()
    }

    fn close(this: &mut GkArc<Self>) -> Result<(), GkSqliteErrorEnum> {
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
        }
        Ok(())
    }

    fn open_in_memory() -> Result<GkArc<Self>, GkSqliteErrorEnum> {
        Self::open(constants::MEMORY_PATH, GkSqliteConfig::default())
    }
}

impl GkWriterControl for GkSqliteDb {
    #[inline(always)]
    fn is_autocommit_mode(&self) -> bool {
        self.writer.is_autocommit_mode()
    }

    fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.writer.set_autocommit_mode(enabled)
    }

    fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.writer.set_autobatch(enabled)
    }

    fn is_autobatch(&self) -> bool {
        self.writer.is_autobatch()
    }

    fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum> {
        self.writer.checkpoint()
    }
}

#[cfg(test)]
mod slot_tests {
    use super::*;
    use std::thread;

    /// A thread whose only use of a database is its memory budget makes a slot too: it must be pruned.
    #[test]
    fn threads_that_only_set_their_memory_leave_no_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slots.db");
        let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
        for _ in 0..100 {
            thread::scope(|scope| {
                scope
                    .spawn(|| db.set_thread_reader_memory(None).unwrap())
                    .join()
                    .unwrap();
            });
        }
        // Nothing but the slots being made may ask for a prune: a message sent here would prune by itself. The pause
        // lets the writer finish the prunes asked for, so that the list is still while it is counted.
        thread::sleep(std::time::Duration::from_millis(200));
        assert!(db.slots.linked() < 10, "{}", db.slots.linked());
    }

    /// With the writer stopped by `close`, the threads that make slots unlink the closed ones themselves.
    #[test]
    fn threads_that_read_after_close_leave_no_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("closed.db");
        let mut db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
        GkSqliteDb::close(&mut db).unwrap();
        for _ in 0..100 {
            thread::scope(|scope| {
                scope
                    .spawn(|| {
                        db.query_row("SELECT 1", (), |r| r.get::<_, i64>(0))
                            .unwrap()
                    })
                    .join()
                    .unwrap();
            });
        }
        assert!(db.slots.linked() < 10, "{}", db.slots.linked());
    }

    /// A write that runs on the calling thread sends nothing: it frees the slabs of dropped databases all the same.
    #[test]
    fn a_write_on_the_calling_thread_frees_senders_of_dropped_databases() {
        let dir = tempfile::tempdir().unwrap();
        let open = |name: &str| {
            let path = dir.path().join(name);
            GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap()
        };
        let (a, b) = (open("a.db"), open("b.db"));
        b.execute("CREATE TABLE t(x)", ()).unwrap();
        b.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        // Queued, so that this thread gets a sender of `a`'s queue.
        a.writer
            .sender()
            .send(writer::GkSqliteMsg::Control {
                cmd: 0,
                arg: 0,
                reply: None,
            })
            .ok()
            .unwrap();
        let closed = a.writer.sender().queue_id();
        thread::scope(|scope| {
            scope.spawn(move || drop(a));
        });
        assert!(queue::holds_sender(closed));
        // `b`'s writer sleeps: the write runs here.
        thread::sleep(std::time::Duration::from_millis(100));
        b.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        assert!(!queue::holds_sender(closed));
    }
}
