//! The contracts behind a cargo feature, one or more for each. A trait of its own for each feature, so that turning one
//! on adds a trait and never a method to one that is implemented already.

// ============================================================================
// Contract Definition
// ============================================================================

/// SQL functions, on every connection.
#[cfg(feature = "functions")]
pub trait GkSqlFunctions {
    /// Adds a scalar SQL function to every connection, as rusqlite's `create_scalar_function`. Each connection gets a
    /// clone of `f`.
    fn create_scalar_function<F, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        f: F,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: Fn(&mut rusqlite::functions::Context<'_>) -> rusqlite::Result<T>
            + Clone
            + Send
            + Sync
            + 'static,
        T: rusqlite::functions::SqlFnOutput;

    /// Adds an aggregate SQL function to every connection, as rusqlite's `create_aggregate_function`. Each connection
    /// gets a clone of `aggregate`.
    fn create_aggregate_function<A, D, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        aggregate: D,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        D: rusqlite::functions::Aggregate<A, T> + Clone + Send + Sync + 'static,
        T: rusqlite::functions::SqlFnOutput;

    /// Removes an SQL function from every connection, as rusqlite's `remove_function`.
    fn remove_function(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
    ) -> Result<(), crate::GkSqliteErrorEnum>;
}

/// Window functions, on every connection.
#[cfg(feature = "window")]
pub trait GkWindowFunctions {
    /// Adds an aggregate window function to every connection, as rusqlite's `create_window_function`.
    fn create_window_function<A, W, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        aggregate: W,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        W: rusqlite::functions::WindowAggregate<A, T> + Clone + Send + Sync + 'static,
        T: rusqlite::functions::SqlFnOutput;
}

/// Collations, on every connection.
#[cfg(feature = "collation")]
pub trait GkCollations {
    /// Adds a collation to every connection, as rusqlite's `create_collation`. Each connection gets a clone of
    /// `compare`.
    fn create_collation<C>(&self, name: &str, compare: C) -> Result<(), crate::GkSqliteErrorEnum>
    where
        C: Fn(&str, &str) -> std::cmp::Ordering + Clone + Send + Sync + 'static;

    /// Sets, on every connection, what to call when a statement names a collation it lacks, as rusqlite's
    /// `collation_needed`.
    fn collation_needed(
        &self,
        needed: fn(&rusqlite::Connection, &str) -> rusqlite::Result<()>,
    ) -> Result<(), crate::GkSqliteErrorEnum>;

    /// Removes a collation from every connection, as rusqlite's `remove_collation`.
    fn remove_collation(&self, name: &str) -> Result<(), crate::GkSqliteErrorEnum>;
}

/// Run-time limits.
#[cfg(feature = "limits")]
pub trait GkLimits {
    /// A run-time limit of the writer connection, as rusqlite's `limit`.
    fn limit(&self, limit: rusqlite::limits::Limit) -> Result<i32, crate::GkSqliteErrorEnum>;

    /// Sets a run-time limit on every connection, as rusqlite's `set_limit`. Returns the writer's earlier value.
    fn set_limit(
        &self,
        limit: rusqlite::limits::Limit,
        value: i32,
    ) -> Result<i32, crate::GkSqliteErrorEnum>;
}

/// Loadable extensions.
#[cfg(feature = "load_extension")]
pub trait GkExtensions {
    /// Loads an extension into every connection, as rusqlite's `load_extension` inside a `LoadExtensionGuard`:
    /// loading is allowed for the call only.
    ///
    /// # Safety
    ///
    /// As rusqlite's: the library runs code of its own in this process, on every connection's thread.
    unsafe fn load_extension(
        &self,
        path: impl AsRef<std::path::Path>,
        entry_point: Option<&str>,
    ) -> Result<(), crate::GkSqliteErrorEnum>;
}

/// Tracing.
#[cfg(feature = "trace")]
pub trait GkTracing {
    /// Traces the events in `mask` on every connection, as rusqlite's `trace_v2`; `None` stops it. Each connection
    /// gets a clone of `trace`.
    fn trace_v2<F>(
        &self,
        mask: rusqlite::trace::TraceEventCodes,
        trace: Option<F>,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::trace::TraceEvent<'_>) + Clone + Send + Sync + 'static;
}

/// Hooks on what the writer does, and on every statement.
#[cfg(feature = "hooks")]
pub trait GkHooks {
    /// Called on every commit of the writer, as rusqlite's `commit_hook`; returning `true` turns it into a rollback.
    /// The writer commits batches: one commit may carry the writes of many callers, and turning it into a rollback
    /// fails them all. `None` removes it.
    fn commit_hook<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut() -> bool + Send + 'static;

    /// Called on every rollback of the writer, as rusqlite's `rollback_hook`. The writer rolls back on its own too: a
    /// failed write's savepoint is not a rollback, but an idle transaction's end is. `None` removes it.
    fn rollback_hook<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut() + Send + 'static;

    /// Called for every row the writer inserts, updates or deletes, as rusqlite's `update_hook`. `None` removes it.
    fn update_hook<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::hooks::Action, &str, &str, i64) + Send + 'static;

    /// Called after each commit of the writer writes to the WAL, as rusqlite's `wal_hook`. `None` removes it.
    ///
    /// The commit has been made when it runs, and it may carry many callers' writes: an error it returns is logged, not
    /// given to them.
    fn wal_hook<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut(&mut rusqlite::hooks::Wal, std::ffi::c_int) -> rusqlite::Result<()>
            + Send
            + 'static;

    /// Called every `num_ops` virtual machine steps on every connection, as rusqlite's `progress_handler`; returning
    /// `true` interrupts the statement. Each connection gets a clone of `handler`; `None` removes it. It is not asked
    /// during the `BEGIN`, `SAVEPOINT`, `RELEASE`, `COMMIT` and `ROLLBACK` the writer wraps writes in, which are not
    /// the application's to cancel; it is during those the application sends.
    fn progress_handler<F>(
        &self,
        num_ops: std::ffi::c_int,
        handler: Option<F>,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut() -> bool + Clone + Send + Sync + 'static;

    /// Asked about every action a statement takes, on every connection, as rusqlite's `authorizer`. Each connection
    /// gets a clone of `hook`; `None` removes it.
    ///
    /// The writer's own statements are asked about too: it wraps writes in `BEGIN`, `SAVEPOINT`, `RELEASE`, `COMMIT`
    /// and `ROLLBACK`, so a hook that denies `Transaction` or `Savepoint` actions fails batches, closures and
    /// transactions.
    fn authorizer<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: for<'r> FnMut(rusqlite::hooks::AuthContext<'r>) -> rusqlite::hooks::Authorization
            + Clone
            + Send
            + Sync
            + 'static;
}

/// The hook called before a row changes.
#[cfg(feature = "preupdate_hook")]
pub trait GkPreupdateHook {
    /// Called before every row the writer inserts, updates or deletes, as rusqlite's `preupdate_hook`. `None` removes
    /// it.
    fn preupdate_hook<F>(&self, hook: Option<F>) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::hooks::Action, &str, &str, &rusqlite::hooks::PreUpdateCase)
            + Send
            + 'static;
}

/// Copying a database to a file and back.
#[cfg(feature = "backup")]
pub trait GkBackups {
    /// Copies database `schema` to the file at `dst_path`, as rusqlite's `backup`. It reads through this thread's
    /// reader, so it copies what is committed, and never waits for the writer.
    ///
    /// A database in WAL mode (the default for a file) is copied as it stood when the call began, held there by a read
    /// transaction, so writes go on meanwhile; the WAL is not checkpointed past that point until the copy is made. Any
    /// other (`:memory:`, a rollback journal) is started over by SQLite whenever the writer commits between two of its
    /// steps, so under steady writes it may not end: pause them, or use
    /// [`serialize`](crate::contracts::GkSerialization::serialize) for a small one.
    fn backup<F>(
        &self,
        schema: &str,
        dst_path: impl AsRef<std::path::Path>,
        progress: Option<F>,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: Fn(rusqlite::backup::Progress);

    /// Replaces database `schema` with the file at `src_path`, as rusqlite's `restore`. It runs on the writer, outside
    /// any transaction; readers see the new content at their next read.
    fn restore<F>(
        &self,
        schema: &str,
        src_path: impl AsRef<std::path::Path>,
        progress: Option<F>,
    ) -> Result<(), crate::GkSqliteErrorEnum>
    where
        F: Fn(rusqlite::backup::Progress) + Send + 'static;
}

/// Reading and writing a blob in place.
#[cfg(feature = "blob")]
pub trait GkBlobs {
    /// Opens a blob for reading on this thread's reader, as rusqlite's `blob_open(.., read_only = true)`, and runs
    /// `f` on it. It reads what is committed: not a row this thread's open transaction wrote (use
    /// [`blob_write`](Self::blob_write), or a query, for that).
    /// A database attached on the writer is refused (`InvalidInput`): no reader has it.
    fn blob_read<R>(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        row_id: i64,
        f: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<R, crate::GkSqliteErrorEnum>,
    ) -> Result<R, crate::GkSqliteErrorEnum>;

    /// Opens a blob for writing, as rusqlite's `blob_open(.., read_only = false)`, and runs `f` on it in a transaction
    /// on the writer: what `f` writes is committed with it, or rolled back if `f` fails.
    fn blob_write<R, F>(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        row_id: i64,
        f: F,
    ) -> Result<R, crate::GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<R, crate::GkSqliteErrorEnum>
            + Send
            + 'static,
        R: Send + 'static;
}

/// The bytes of a database.
#[cfg(feature = "serialize")]
pub trait GkSerialization {
    /// The bytes of database `schema` as it is committed, as rusqlite's `serialize`, copied out of this thread's
    /// reader. (`deserialize` has no counterpart: it would give one connection a private copy, not the database.)
    fn serialize(&self, schema: &str) -> Result<Vec<u8>, crate::GkSqliteErrorEnum>;
}
