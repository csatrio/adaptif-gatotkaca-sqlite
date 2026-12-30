//! The contracts of rusqlite's `Connection` as a database mirrors it.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::GkParam;
use crate::{GkConnectionRole, GkMemoryBudget, GkSqliteErrorEnum};
use rusqlite::{Connection, InterruptHandle, Row, config::DbConfig};
use std::time::Duration;

// ============================================================================
// Contract Definition
// ============================================================================

/// Reaching the connections themselves, for what rusqlite offers and this crate does not wrap.
pub trait GkConnectionAccess {
    /// Runs `f` on the writer's connection, on the writer thread, outside any transaction but the calling thread's own
    /// (it waits while another thread or a session holds one). Use it for what rusqlite offers on `&mut Connection`
    /// and this crate does not wrap. Nothing is put around `f`: it is the connection. What it writes outside a
    /// transaction is committed as it goes, also when `f` then fails; a transaction it opens and leaves open is the
    /// calling thread's, as one begun with `BEGIN`. Inside the calling thread's own transaction its writes are part
    /// of that transaction, which `f` may commit or roll back (see RUSQLITE_PARITY.md).
    ///
    /// `f` must not call back into this database: that waits for the writer thread, which is the one running `f`.
    fn writer_connection<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static;

    /// Applies `f` to every connection of this database: the writer now, and each reader before its next use
    /// (readers opened later included, after `on_connection_open`). It is how anything rusqlite sets per connection
    /// reaches all of them here. A failure on the writer is returned and the readers never see `f`; a failure on a
    /// reader is the error of that reader's next use, and is tried again at the one after.
    ///
    /// On the writer it runs at once, inside whatever transaction is open, so that a thread holding one can still
    /// register: `f` must change settings only, and touch no rows.
    ///
    /// Each call is kept, for the connections opened later: a setting changed again and again belongs in
    /// [`apply_to_connections_keyed`](Self::apply_to_connections_keyed), which keeps only the latest of a key.
    fn apply_to_connections<F>(&self, f: F) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static;

    /// [`apply_to_connections`](Self::apply_to_connections) for a setting that a later call of the same `key`
    /// replaces: a reader that has not applied this one yet applies only the latest, and the database keeps only the
    /// latest, however often the setting changes.
    ///
    /// The latest takes the place of the one it replaces: a connection opened later applies it where the key was first
    /// registered, before everything registered since. So `f` must not depend on what was registered after the first
    /// call of its key (a function, say, that it calls): the writer and the readers already open would accept it, and
    /// every reader opened later would fail.
    fn apply_to_connections_keyed<F>(&self, key: &str, f: F) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static;
}

/// Reading and setting pragmas, as rusqlite's `Connection` does.
pub trait GkPragmaStatements {
    /// The value of a pragma, as rusqlite's `pragma_query_value`: `PRAGMA schema.name`, its one row to `f`. Pragmas
    /// are about the writer's connection: readers' settings come from `reader_pragmas`.
    fn pragma_query_value<T, F>(
        &self,
        schema: Option<&str>,
        name: &str,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;

    /// Each row of a pragma that returns several, as rusqlite's `pragma_query`.
    fn pragma_query<F>(
        &self,
        schema: Option<&str>,
        name: &str,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(&Row<'_>) -> rusqlite::Result<()>;

    /// Each row of a pragma that takes an argument, such as `table_info(t)`, as rusqlite's `pragma`.
    fn pragma<F>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(&Row<'_>) -> rusqlite::Result<()>;

    /// Sets a pragma, as rusqlite's `pragma_update`: `PRAGMA schema.name = value`, any rows it returns ignored. It runs
    /// on the writer; set readers' pragmas with `reader_pragmas` or
    /// [`apply_to_connections`](crate::contracts::GkConnectionAccess::apply_to_connections).
    ///
    /// One difference: SQLite answers a `journal_mode` it cannot set (WAL on an in-memory database) with the mode it
    /// kept, not with an error; here that is [`JournalModeRefused`](GkSqliteErrorEnum::JournalModeRefused), as when
    /// the database opens.
    fn pragma_update(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
    ) -> Result<(), GkSqliteErrorEnum>;

    /// Sets a pragma and reads the one row it returns, as rusqlite's `pragma_update_and_check`.
    fn pragma_update_and_check<T, F>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>;
}

/// What a connection knows of itself and of its last write, as rusqlite's `Connection` answers it.
pub trait GkConnectionState {
    /// The rowid the writer connection reported after this thread's last synchronous write, as rusqlite's
    /// `last_insert_rowid` would on that connection: the last insert by anyone, as of that write. 0 before the first.
    /// A write through `query_*` (`INSERT ... RETURNING`) and a `transaction` closure count; the `*_async` methods do
    /// not.
    fn last_insert_rowid(&self) -> i64;

    /// The rows this thread's last synchronous write changed, as rusqlite's `changes`: for a `transaction` closure, its
    /// last `INSERT`, `UPDATE` or `DELETE`, or 0 if it changed nothing. 0 before the first write.
    fn changes(&self) -> u64;

    /// Rows changed through the writer connection since it opened, as rusqlite's `total_changes`.
    fn total_changes(&self) -> Result<u64, GkSqliteErrorEnum>;

    /// Whether the calling thread is outside any transaction of its own, as rusqlite's `is_autocommit`. Sessions and
    /// transaction guards are not the thread's: they are held by their id.
    fn is_autocommit(&self) -> bool;

    /// Whether the writer connection is in the middle of a statement, as rusqlite's `is_busy`. It is asked on the
    /// writer thread, between statements: `false`, unless a statement of the writer's is left unfinished.
    fn is_busy(&self) -> Result<bool, GkSqliteErrorEnum>;

    /// Whether database `schema` (`"main"`, `"temp"` or an attached name) is read-only for the writer, as
    /// rusqlite's `is_readonly`.
    fn is_readonly(&self, schema: &str) -> Result<bool, GkSqliteErrorEnum>;

    /// The name of the writer's database at `index` (0 is `main`, 1 is `temp`), as rusqlite's `db_name`.
    fn db_name(&self, index: usize) -> Result<String, GkSqliteErrorEnum>;

    /// Whether table `table` exists, as rusqlite's `table_exists`. Asked of this thread's reader, then of the writer
    /// when it has attached databases or temporary tables of its own; asked of the writer alone while this thread
    /// holds a transaction, which may have created it.
    ///
    /// What only the writer has may include tables of a transaction another caller has not committed yet; set
    /// [`GkSqliteConfig::committed_schema_only`](crate::GkSqliteConfig::committed_schema_only) to leave those out.
    fn table_exists(&self, schema: Option<&str>, table: &str) -> Result<bool, GkSqliteErrorEnum>;

    /// Whether column `column` of `table` exists, as rusqlite's `column_exists`; asked as
    /// [`table_exists`](Self::table_exists) is.
    fn column_exists(
        &self,
        schema: Option<&str>,
        table: &str,
        column: &str,
    ) -> Result<bool, GkSqliteErrorEnum>;

    /// Interrupts what the writer connection is running, from any thread, as rusqlite's `get_interrupt_handle`. The
    /// statement that is interrupted may be another caller's, or part of a batch of several callers' writes, which all
    /// fail. A read runs on the reading thread itself: interrupt it with its own connection's handle, inside `read`.
    fn get_interrupt_handle(&self) -> &InterruptHandle;

    /// Writes the writer's dirty pages to the database file, as rusqlite's `cache_flush`.
    fn cache_flush(&self) -> Result<(), GkSqliteErrorEnum>;

    /// Frees what memory the writer connection and this thread's reader can, as rusqlite's `release_memory`.
    fn release_memory(&self) -> Result<(), GkSqliteErrorEnum>;
}

/// Settings of every connection, or of one kind of them, at run time.
pub trait GkConnectionSettings {
    /// Sets the memory map and page cache of every connection, the writer's and every reader's, now and for the
    /// readers opened later: see [`GkMemoryBudget`](crate::GkMemoryBudget). A thread's own
    /// ([`set_thread_reader_memory`](Self::set_thread_reader_memory)) still goes over it for that thread's reader.
    fn set_memory(&self, budget: GkMemoryBudget) -> Result<(), GkSqliteErrorEnum>;

    /// Sets the memory map and page cache of every reader, now and for those opened later.
    fn set_reader_memory(&self, budget: GkMemoryBudget) -> Result<(), GkSqliteErrorEnum>;

    /// Sets the memory map and page cache of the writer.
    fn set_writer_memory(&self, budget: GkMemoryBudget) -> Result<(), GkSqliteErrorEnum>;

    /// Sets the memory map and page cache of the calling thread's reader alone, over the database's: a thread that
    /// reads little, or reads a lot, can have less, or more, than the others. It holds for this thread's reader until
    /// changed, also when the reader is opened again. `None` goes back to the database's settings.
    fn set_thread_reader_memory(
        &self,
        budget: Option<GkMemoryBudget>,
    ) -> Result<(), GkSqliteErrorEnum>;

    /// Sets the busy timeout of every connection, as rusqlite's `busy_timeout`. It replaces a busy handler.
    fn busy_timeout(&self, timeout: Duration) -> Result<(), GkSqliteErrorEnum>;

    /// Sets the busy handler of every connection, as rusqlite's `busy_handler`; `None` removes it. It replaces the busy
    /// timeout. Each connection gets a clone of `handler`.
    fn busy_handler<F>(&self, handler: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(i32) -> bool + Clone + Send + Sync + 'static;

    /// Sets the statement cache capacity of every connection, as rusqlite's `set_prepared_statement_cache_capacity`.
    fn set_prepared_statement_cache_capacity(
        &self,
        capacity: usize,
    ) -> Result<(), GkSqliteErrorEnum>;

    /// Empties the statement cache of every connection, as rusqlite's `flush_prepared_statement_cache`.
    fn flush_prepared_statement_cache(&self) -> Result<(), GkSqliteErrorEnum>;

    /// A database configuration option of the writer connection, as rusqlite's `db_config`.
    fn db_config(&self, config: DbConfig) -> Result<bool, GkSqliteErrorEnum>;

    /// Sets a database configuration option on every connection, as rusqlite's `set_db_config`. Returns the writer's
    /// new value.
    fn set_db_config(&self, config: DbConfig, on: bool) -> Result<bool, GkSqliteErrorEnum>;
}
