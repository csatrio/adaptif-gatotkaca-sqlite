//! The methods of rusqlite's `Connection` that [`GkSqliteDb`] mirrors, beyond the ones in `sync_api.rs`.
//!
//! A rusqlite program has one connection; here there is a writer and a reader per reading thread. So:
//! - What reads the database (`table_exists`, `backup`, `serialize`, a blob read) runs on this thread's reader.
//! - What asks about or changes the connection as a writer (`is_readonly`, `total_changes`, the hooks about writes, a
//!   restore) runs on the writer, outside any transaction but the caller's own.
//! - What every connection needs (functions, collations, limits, extensions, busy and progress handlers, the
//!   authorizer, tracing, statement cache settings) is applied to the writer at once and to each reader before its
//!   next use. A callback set this way is cloned for each connection, so it must be `Clone`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::error;
use crate::helpers::constants;
use crate::{
    GkCompactStr, GkConnectionRole, GkSqliteDb, GkSqliteWriteOutcome,
    config::check_busy_timeout,
    error::GkSqliteErrorEnum,
    helpers::text::GkDecimal,
    reader,
    reply::{self, GkNoUnwind, GkStackReply},
    setup::GkConnectionSetup,
    sqlscan::{push_identifier, push_quoted_identifier, push_sql_literal},
    writer::{GkCallerId, GkSqliteMsg, GkTransactionBody},
};
use adaptif_gatotkaca_arc::GkArc;
use rusqlite::{Connection, InterruptHandle, Row, config::DbConfig};
use std::time::Duration;

/// Applies a memory budget's pragmas to a reader, as a registration does: rusqlite's error, for the reader's next use.
fn apply_memory(pragmas: &crate::GkSqlitePragmas, conn: &Connection) -> rusqlite::Result<()> {
    if let Some(mmap) = pragmas.mmap_size {
        conn.pragma_update(None, constants::MMAP_SIZE, mmap)?;
    }
    if let Some(kib) = pragmas.cache_size_kib {
        conn.pragma_update(None, constants::CACHE_SIZE, -kib)?;
    }
    Ok(())
}

/// The key of a function's registrations for one text encoding: SQLite matches the name in any case, and keeps an
/// implementation for each encoding, so that one registered for another encoding replaces nothing.
#[cfg(feature = "functions")]
fn function_key(name: &str, n_arg: std::ffi::c_int, encoding: &str) -> GkCompactStr {
    let n_arg = GkDecimal::from(n_arg);
    let parts = [constants::SLASH, n_arg.as_str(), constants::SLASH, encoding];
    let mut key = String::with_capacity(
        constants::KEY_FUNCTION_PREFIX.len()
            + name.len()
            + parts.iter().map(|part| part.len()).sum::<usize>(),
    );
    key.push_str(constants::KEY_FUNCTION_PREFIX);
    crate::helpers::text::push_ascii_lowercase(&mut key, name);
    key.extend(parts);
    key
}

/// The encodings a function is registered for, as [`function_key`] names them; `"any"` is SQLite's `SQLITE_ANY`, which
/// registers it for all three, and `"removed"` the removal, which removes it for all.
#[cfg(feature = "functions")]
const FUNCTION_ENCODINGS: [&str; 5] = [
    constants::ENCODING_UTF8,
    constants::ENCODING_UTF16LE,
    constants::ENCODING_UTF16BE,
    constants::ENCODING_ANY,
    constants::ENCODING_REMOVED,
];

/// The key of a function registered with `flags`, and the keys of the registrations it takes the place of. The
/// encoding is read as SQLite reads it: `SQLITE_UTF16` is the machine's own byte order, and none at all is UTF-8.
#[cfg(feature = "functions")]
fn function_keys(
    name: &str,
    n_arg: std::ffi::c_int,
    flags: rusqlite::functions::FunctionFlags,
) -> (GkCompactStr, Vec<GkCompactStr>) {
    /// `SQLITE_UTF8`, `SQLITE_UTF16LE`, `SQLITE_UTF16BE`, `SQLITE_UTF16` and `SQLITE_ANY`.
    const ENCODING: std::ffi::c_int = 0x07;
    let encoding = match flags.bits() & ENCODING {
        rusqlite::ffi::SQLITE_UTF16LE => constants::ENCODING_UTF16LE,
        rusqlite::ffi::SQLITE_UTF16BE => constants::ENCODING_UTF16BE,
        rusqlite::ffi::SQLITE_UTF16 if cfg!(target_endian = "little") => {
            constants::ENCODING_UTF16LE
        }
        rusqlite::ffi::SQLITE_UTF16 => constants::ENCODING_UTF16BE,
        rusqlite::ffi::SQLITE_ANY => constants::ENCODING_ANY,
        _ => constants::ENCODING_UTF8,
    };
    // One for every encoding covers the three that came before it; one for a single encoding covers only its own
    // earlier self, and is listed after (and applied over) an earlier one for all.
    let over = if encoding == constants::ENCODING_ANY {
        FUNCTION_ENCODINGS[..3]
            .iter()
            .map(|other| function_key(name, n_arg, other))
            .collect()
    } else {
        Vec::new()
    };
    (function_key(name, n_arg, encoding), over)
}

/// The key of a collation's registrations.
#[cfg(feature = "collation")]
fn collation_key(name: &str) -> GkCompactStr {
    let mut key = String::with_capacity(constants::KEY_COLLATION_PREFIX.len() + name.len());
    key.push_str(constants::KEY_COLLATION_PREFIX);
    crate::helpers::text::push_ascii_lowercase(&mut key, name);
    key
}

// ============================================================================
// Opening And Running On A Connection
// ============================================================================

impl GkSqliteDb {
    /// Remembers what this thread's write reported, for `last_insert_rowid` and `changes`.
    #[inline]
    pub(crate) fn note_write(&self, outcome: &GkSqliteWriteOutcome) {
        // `None`: the thread is exiting, and nobody will ask.
        let created = reader::note_last_write(
            self.id,
            &self.slots,
            outcome.last_insert_rowid,
            outcome.rows as u64,
        );
        self.slot_made(created == Some(true));
    }

    /// What this thread's last write reported: (rowid, changed rows). Zeros before its first.
    pub(crate) fn last_write(&self) -> (i64, u64) {
        reader::last_write(self.id).unwrap_or((0, 0))
    }

    /// Puts back what [`last_write`](Self::last_write) answered, after a call that turned out not to be a write.
    pub(crate) fn restore_last_write(&self, last_insert_rowid: i64, changes: u64) {
        let _ = reader::note_last_write(self.id, &self.slots, last_insert_rowid, changes);
    }

    /// [`writer_connection`](Self::writer_connection) for a closure that only reads or changes settings of the
    /// connection and touches no rows: it runs at once, inside whatever transaction is open, so that a thread holding a
    /// guard can still register a function.
    pub(crate) fn writer_setting<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        self.on_writer(self.caller(), true, f)
    }

    fn on_writer<F, R>(
        &self,
        caller: GkCallerId,
        setting: bool,
        f: F,
    ) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        reply::refuse_if_blocking_forbidden(
            constants::CALL_WRITER_WAIT,
            constants::INSTEAD_ASYNC_API,
        );
        let mut result = None;
        // SAFETY: the writer runs the closure, the only place that puts, before it answers the message, and never
        // after: the closure travels with the reply's sender until it runs or is dropped. `call` waits for the reply
        // with no deadline, and `GkNoUnwind` keeps a panic from leaving this frame earlier.
        let slot = unsafe { GkStackReply::new(&mut result) };
        let closure = GkTransactionBody::new(move |conn: &mut Connection| {
            slot.put(f(conn)?);
            Ok(())
        });
        let waiting = GkNoUnwind;
        let answered = self.writer.call(|reply| GkSqliteMsg::Connection {
            caller,
            closure,
            reply,
            setting,
        });
        waiting.done();
        answered?;
        result.ok_or(GkSqliteErrorEnum::WriterDead)
    }

    /// A registration of the crate's own, which replaces the one before it of the same `key`.
    fn apply_keyed<F>(&self, key: GkCompactStr, f: F) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        self.register(Some(key), Vec::new(), GkConnectionSetup::new(f))
    }

    /// [`apply_keyed`](Self::apply_keyed) of a registration that also takes the place of those of the keys `over`.
    #[cfg(feature = "functions")]
    fn apply_keyed_over<F>(
        &self,
        key: GkCompactStr,
        over: Vec<GkCompactStr>,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        self.register(Some(key), over, GkConnectionSetup::new(f))
    }

    /// Applies a registration on the writer and lists it for the readers, both on the writer thread, so that the
    /// readers apply registrations in the order the writer did.
    fn register(
        &self,
        key: Option<GkCompactStr>,
        over: Vec<GkCompactStr>,
        setup: GkArc<GkConnectionSetup>,
    ) -> Result<(), GkSqliteErrorEnum> {
        let list = self.setup.clone();
        self.writer_setting(move |conn| {
            let was_open = !conn.is_autocommit();
            setup.call(conn, GkConnectionRole::Writer)?;
            // BRANCH: it ended the transaction it ran in, or left one open; the writer fails the call, and the readers
            // must not get it
            if was_open == conn.is_autocommit() {
                return Err(GkSqliteErrorEnum::InvalidInput(
                    error::SETTING_CHANGED_TRANSACTION,
                ));
            }
            // SAFETY: a setting runs on the writer thread, the one thread that changes the list.
            unsafe { list.push_over(key, &over, setup) };
            Ok(())
        })
    }
}

impl GkConnectionAccess for GkSqliteDb {
    fn writer_connection<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        self.on_writer(self.caller(), false, f)
    }

    fn apply_to_connections<F>(&self, f: F) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        self.register(None, Vec::new(), GkConnectionSetup::new(f))
    }

    fn apply_to_connections_keyed<F>(&self, key: &str, f: F) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut Connection, GkConnectionRole) -> rusqlite::Result<()> + Send + Sync + 'static,
    {
        let key = [constants::KEY_USER_PREFIX, key].concat();
        self.apply_keyed(key, f)
    }
}

// ============================================================================
// Pragmas Definition
// ============================================================================

/// `PRAGMA schema.name`, then ` = value` or `(value)` when there is one.
fn pragma_sql(
    schema: Option<&str>,
    name: &str,
    value: Option<(crate::GkSqliteValue, bool)>,
) -> Result<String, GkSqliteErrorEnum> {
    // BRANCH: not a name, as rusqlite refuses it: quoted, SQLite would take it for a pragma it does not know, and
    // do nothing without a word (`table_info(t)` given as the name, a name with a blank in it)
    let is_name = !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !is_name {
        return Err(GkSqliteErrorEnum::from(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_MISUSE),
            Some([error::INVALID_PRAGMA_PREFIX, name, constants::DOUBLE_QUOTE].concat()),
        )));
    }
    let mut sql = String::with_capacity(32 + name.len());
    sql.push_str(constants::PRAGMA_PREFIX);
    if let Some(schema) = schema {
        push_identifier(&mut sql, schema);
        sql.push('.');
    }
    push_identifier(&mut sql, name);
    if let Some((value, assign)) = value {
        sql.push_str(if assign {
            constants::SPACED_EQUALS
        } else {
            constants::OPEN_PAREN
        });
        push_sql_literal(&mut sql, &value).map_err(GkSqliteErrorEnum::InvalidInput)?;
        if !assign {
            sql.push(')');
        }
    }
    Ok(sql)
}

/// The journal mode SQLite names `name`, any case.
fn journal_mode_named(name: &str) -> Option<crate::GkJournalMode> {
    use crate::GkJournalMode as Mode;
    [
        Mode::Wal,
        Mode::Delete,
        Mode::Truncate,
        Mode::Persist,
        Mode::Memory,
        Mode::Off,
    ]
    .into_iter()
    .find(|mode| mode.as_str().eq_ignore_ascii_case(name))
}

impl GkPragmaStatements for GkSqliteDb {
    fn pragma_query_value<T, F>(
        &self,
        schema: Option<&str>,
        name: &str,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        self.query_row(&pragma_sql(schema, name, None)?, (), f)
    }

    fn pragma_query<F>(
        &self,
        schema: Option<&str>,
        name: &str,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(&Row<'_>) -> rusqlite::Result<()>,
    {
        self.query_map(&pragma_sql(schema, name, None)?, (), f)
            .map(drop)
    }

    fn pragma<F>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(&Row<'_>) -> rusqlite::Result<()>,
    {
        let sql = pragma_sql(schema, name, Some((value.into_value()?, false)))?;
        self.query_map(&sql, (), f).map(drop)
    }

    fn pragma_update(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
    ) -> Result<(), GkSqliteErrorEnum> {
        let value = value.into_value()?;
        let requested = match &value {
            crate::GkSqliteValue::Text(mode)
                if name.eq_ignore_ascii_case(constants::JOURNAL_MODE) =>
            {
                journal_mode_named(mode)
            }
            _ => None,
        };
        let sql = pragma_sql(schema, name, Some((value, true)))?;
        let Some(requested) = requested else {
            return self.execute_batch(&sql).map(drop);
        };
        let kept: String = self.query_row(&sql, (), |row| row.get(0))?;
        // BRANCH: SQLite kept another mode
        if !kept.eq_ignore_ascii_case(requested.as_str()) {
            return Err(GkSqliteErrorEnum::JournalModeRefused { kept, requested });
        }
        Ok(())
    }

    fn pragma_update_and_check<T, F>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: impl GkParam,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let sql = pragma_sql(schema, name, Some((value.into_value()?, true)))?;
        self.query_row(&sql, (), f)
    }
}

// ============================================================================
// Connection State Definition
// ============================================================================

/// `temp` belongs to one connection: what a reader would copy is its own, empty, one, not the writer's.
#[cfg(any(feature = "backup", feature = "serialize"))]
fn refuse_temp(schema: &str) -> Result<(), GkSqliteErrorEnum> {
    if schema.eq_ignore_ascii_case(constants::TEMP) {
        return Err(GkSqliteErrorEnum::InvalidInput(
            error::TEMP_SCHEMA_NOT_COPIED,
        ));
    }
    Ok(())
}

/// Refuses a schema this thread's reader lacks: a database attached on the writer, which is the writer's alone.
#[cfg(any(feature = "backup", feature = "blob"))]
fn refuse_the_writers_own(conn: &Connection, schema: &str) -> Result<(), GkSqliteErrorEnum> {
    if reader_has(conn, schema) {
        return Ok(());
    }
    Err(GkSqliteErrorEnum::InvalidInput(error::SCHEMA_NOT_ON_READER))
}

/// Whether `conn` has a database named `schema`. One it lacks may be a database the writer attached.
#[cfg(any(feature = "backup", feature = "blob", feature = "serialize"))]
fn reader_has(conn: &Connection, schema: &str) -> bool {
    // The indexes run from `main` at 0 with no gap: the first without a name is past the last.
    (0..)
        .map_while(|index| conn.db_name(index).ok())
        .any(|name| name.eq_ignore_ascii_case(schema))
}

/// Runs `copy` on a reader holding one read transaction on `schema`, so that all it reads is the database as it stood
/// at the start.
#[cfg(any(feature = "backup", feature = "serialize"))]
fn in_read_snapshot<R>(
    conn: &mut Connection,
    schema: &str,
    copy: impl FnOnce(&mut Connection) -> rusqlite::Result<R>,
) -> Result<R, GkSqliteErrorEnum> {
    let lock = schema_sql(
        constants::SELECT_ONE_FROM_PREFIX,
        schema,
        constants::SCHEMA_TABLE_ONE_ROW,
    );
    conn.execute_batch(constants::BEGIN)?;
    // The transaction begins to read at its first statement.
    let read = conn
        .prepare(&lock)
        .and_then(|mut stmt| stmt.raw_query().next().map(drop));
    let copied = read.and_then(|()| copy(conn));
    // The transaction only read: ending it cannot lose anything, and a reader must not stay in one.
    let ended = conn.execute_batch(constants::COMMIT);
    let copied = copied?;
    ended?;
    Ok(copied)
}

/// Brings a reader's copy of the schema of `schema` (of every database it has, for `None`) up to date. SQLite's
/// metadata lookups answer from that copy without checking it, and a reader's may predate the writer's last `CREATE`;
/// running a statement checks it, and reloads it when it is stale.
fn refresh_schema(conn: &Connection, schema: Option<&str>) -> rusqlite::Result<()> {
    if let Some(name) = schema {
        return match refresh_one(conn, name) {
            // BRANCH: a schema this connection may lack (one the writer attached): the writer is asked next. Every
            // connection has `main` and `temp`, so a failure there is a failure.
            Err(_)
                if !name.eq_ignore_ascii_case(constants::MAIN)
                    && !name.eq_ignore_ascii_case(constants::TEMP) =>
            {
                Ok(())
            }
            result => result,
        };
    }
    // The indexes run from `main` at 0 with no gap: the first without a name is past the last.
    for index in 0.. {
        let Ok(name) = conn.db_name(index) else { break };
        refresh_one(conn, &name)?;
    }
    Ok(())
}

fn refresh_one(conn: &Connection, schema: &str) -> rusqlite::Result<()> {
    let sql = schema_sql(
        constants::SELECT_ONE_FROM_PREFIX,
        schema,
        constants::SCHEMA_TABLE_NO_ROWS,
    );
    conn.prepare_cached(&sql)?.raw_query().next().map(drop)
}

/// `before`, the name of database `schema`, then `after`. Quoted: a schema may be named with a keyword.
fn schema_sql(before: &str, schema: &str, after: &str) -> String {
    let mut sql = String::with_capacity(before.len() + schema.len() + after.len() + 2);
    sql.push_str(before);
    push_quoted_identifier(&mut sql, schema);
    sql.push_str(after);
    sql
}

impl GkSqliteDb {
    /// Asks the writer about its schema, as
    /// [`GkSqliteConfig::committed_schema_only`](crate::GkSqliteConfig::committed_schema_only) says: at once, or in its
    /// turn behind a transaction that is not the caller's.
    fn ask_schema<F>(&self, f: F) -> Result<bool, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut Connection) -> Result<bool, GkSqliteErrorEnum> + Send + 'static,
    {
        let setting = !self.config.committed_schema_only;
        // It only reads: outside a transaction of the thread's it goes as nobody's, so that a transaction the thread
        // lost does not refuse it as it would a closure that may write.
        let caller = if setting || self.in_transaction() {
            self.caller()
        } else {
            GkCallerId::NOBODY
        };
        self.on_writer(caller, setting, f)
    }
}

impl GkConnectionState for GkSqliteDb {
    fn last_insert_rowid(&self) -> i64 {
        self.last_write().0
    }

    fn changes(&self) -> u64 {
        self.last_write().1
    }

    fn total_changes(&self) -> Result<u64, GkSqliteErrorEnum> {
        self.writer_setting(|conn| Ok(conn.total_changes()))
    }

    fn is_autocommit(&self) -> bool {
        !self.in_transaction()
    }

    fn is_busy(&self) -> Result<bool, GkSqliteErrorEnum> {
        self.writer_setting(|conn| Ok(conn.is_busy()))
    }

    fn is_readonly(&self, schema: &str) -> Result<bool, GkSqliteErrorEnum> {
        let schema = schema.to_owned();
        self.writer_setting(move |conn| Ok(conn.is_readonly(schema.as_str())?))
    }

    fn db_name(&self, index: usize) -> Result<String, GkSqliteErrorEnum> {
        self.writer_setting(move |conn| Ok(conn.db_name(index)?))
    }

    fn table_exists(&self, schema: Option<&str>, table: &str) -> Result<bool, GkSqliteErrorEnum> {
        if !self.in_transaction()
            && self.with_reader(|conn| {
                refresh_schema(conn, schema)?;
                Ok(conn.table_exists(schema, table)?)
            })?
        {
            return Ok(true);
        }
        if !self.in_transaction() && !self.writer.has_private_schema() {
            return Ok(false);
        }
        let (schema, table) = (schema.map(str::to_owned), table.to_owned());
        self.ask_schema(move |conn| Ok(conn.table_exists(schema.as_deref(), &table)?))
    }

    fn column_exists(
        &self,
        schema: Option<&str>,
        table: &str,
        column: &str,
    ) -> Result<bool, GkSqliteErrorEnum> {
        // With no schema named, a temporary table the writer alone has hides one of the same name in `main`: the
        // reader's answer stands only when the writer has nothing of its own.
        if !self.in_transaction()
            && (schema.is_some() || !self.writer.has_private_schema())
            && self.with_reader(|conn| {
                refresh_schema(conn, schema)?;
                Ok(conn.column_exists(schema, table, column)?)
            })?
        {
            return Ok(true);
        }
        if !self.in_transaction() && !self.writer.has_private_schema() {
            return Ok(false);
        }
        let (schema, table, column) = (
            schema.map(str::to_owned),
            table.to_owned(),
            column.to_owned(),
        );
        self.ask_schema(move |conn| Ok(conn.column_exists(schema.as_deref(), &table, &column)?))
    }

    fn get_interrupt_handle(&self) -> &InterruptHandle {
        self.writer.interrupt_handle()
    }

    fn cache_flush(&self) -> Result<(), GkSqliteErrorEnum> {
        self.writer_connection(|conn| Ok(conn.cache_flush()?))
    }

    fn release_memory(&self) -> Result<(), GkSqliteErrorEnum> {
        self.writer_setting(|conn| Ok(conn.release_memory()?))?;
        self.with_reader(|conn| Ok(conn.release_memory()?))
    }
}

impl GkConnectionSettings for GkSqliteDb {
    fn set_memory(&self, budget: crate::GkMemoryBudget) -> Result<(), GkSqliteErrorEnum> {
        self.set_writer_memory(budget)?;
        self.set_reader_memory(budget)
    }

    fn set_reader_memory(&self, budget: crate::GkMemoryBudget) -> Result<(), GkSqliteErrorEnum> {
        budget.validate()?;
        let pragmas = budget.pragmas();
        self.apply_keyed(
            constants::KEY_READER_MEMORY.to_owned(),
            move |conn, role| {
                if role == GkConnectionRole::Reader {
                    apply_memory(&pragmas, conn)?;
                } else {
                    // The writer runs this first, and nothing is registered if it fails: an authorizer that denies the
                    // pragmas is reported here, not by every read to come.
                    conn.query_row(constants::SQL_CACHE_SIZE, [], |_| Ok(()))?;
                }
                Ok(())
            },
        )
    }

    fn set_writer_memory(&self, budget: crate::GkMemoryBudget) -> Result<(), GkSqliteErrorEnum> {
        budget.validate()?;
        let pragmas = budget.pragmas();
        self.writer_setting(move |conn| pragmas.apply(conn))
    }

    fn set_thread_reader_memory(
        &self,
        budget: Option<crate::GkMemoryBudget>,
    ) -> Result<(), GkSqliteErrorEnum> {
        if let Some(budget) = budget {
            budget.validate()?;
        }
        let mut created = false;
        let applied = reader::set_thread_memory(self.id, &self.slots, budget, &mut created);
        self.slot_made(created);
        applied
    }

    fn busy_timeout(&self, timeout: Duration) -> Result<(), GkSqliteErrorEnum> {
        check_busy_timeout(timeout)?;
        let flags = self.writer.flags().clone();
        self.apply_keyed(constants::KEY_BUSY.to_owned(), move |conn, role| {
            conn.busy_timeout(timeout)?;
            // BRANCH: on the writer, which also bounds how long queued work waits
            if role == GkConnectionRole::Writer {
                flags.set_busy_timeout(timeout);
            }
            Ok(())
        })
    }

    fn busy_handler<F>(&self, handler: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(i32) -> bool + Clone + Send + Sync + 'static,
    {
        self.apply_keyed(constants::KEY_BUSY.to_owned(), move |conn, _| {
            conn.busy_handler(handler.clone())
        })
    }

    fn set_prepared_statement_cache_capacity(
        &self,
        capacity: usize,
    ) -> Result<(), GkSqliteErrorEnum> {
        self.apply_keyed(constants::KEY_CACHE_CAPACITY.to_owned(), move |conn, _| {
            conn.set_prepared_statement_cache_capacity(capacity);
            Ok(())
        })
    }

    fn flush_prepared_statement_cache(&self) -> Result<(), GkSqliteErrorEnum> {
        self.apply_keyed(constants::KEY_CACHE_FLUSH.to_owned(), |conn, _| {
            conn.flush_prepared_statement_cache();
            Ok(())
        })
    }

    fn db_config(&self, config: DbConfig) -> Result<bool, GkSqliteErrorEnum> {
        self.writer_setting(move |conn| Ok(conn.db_config(config)?))
    }

    fn set_db_config(&self, config: DbConfig, on: bool) -> Result<bool, GkSqliteErrorEnum> {
        self.apply_keyed(
            [
                constants::KEY_DB_CONFIG_PREFIX,
                GkDecimal::from(config as i32).as_str(),
            ]
            .concat(),
            move |conn, _| conn.set_db_config(config, on).map(drop),
        )?;
        self.db_config(config)
    }
}

// ============================================================================
// Functions And Collations Definition
// ============================================================================

#[cfg(feature = "functions")]
impl GkSqlFunctions for GkSqliteDb {
    fn create_scalar_function<F, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        f: F,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(&mut rusqlite::functions::Context<'_>) -> rusqlite::Result<T>
            + Clone
            + Send
            + Sync
            + 'static,
        T: rusqlite::functions::SqlFnOutput,
    {
        let name = name.to_owned();
        let (key, over) = function_keys(&name, n_arg, flags);
        self.apply_keyed_over(key, over, move |conn, _| {
            conn.create_scalar_function(name.as_str(), n_arg, flags, f.clone())
        })
    }

    fn create_aggregate_function<A, D, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        aggregate: D,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        D: rusqlite::functions::Aggregate<A, T> + Clone + Send + Sync + 'static,
        T: rusqlite::functions::SqlFnOutput,
    {
        let name = name.to_owned();
        let (key, over) = function_keys(&name, n_arg, flags);
        self.apply_keyed_over(key, over, move |conn, _| {
            conn.create_aggregate_function(name.as_str(), n_arg, flags, aggregate.clone())
        })
    }

    fn remove_function(&self, name: &str, n_arg: std::ffi::c_int) -> Result<(), GkSqliteErrorEnum> {
        let name = name.to_owned();
        // Whether the writer had the function when it was removed: 0 not yet known, 1 it had, 2 it had not.
        let had = std::sync::atomic::AtomicU8::new(0);
        // The removal is for every encoding: it takes the place of each registration of the function.
        let over = FUNCTION_ENCODINGS[..4]
            .iter()
            .map(|encoding| function_key(&name, n_arg, encoding))
            .collect();
        self.apply_keyed_over(
            function_key(&name, n_arg, constants::ENCODING_REMOVED),
            over,
            move |conn, role| {
                use std::sync::atomic::Ordering;
                // BRANCH: the writer, which applies it first: it says what there was to remove
                if role == GkConnectionRole::Writer {
                    let there = conn
                        .prepare_cached(constants::SQL_FUNCTION_EXISTS)?
                        .exists((name.as_str(), n_arg))?;
                    had.store(if there { 1 } else { 2 }, Ordering::Release);
                } else if had.load(Ordering::Acquire) == 1 {
                    // A function that was there and is removed still hides one of the same name that takes any number
                    // of arguments; one that was never there does not. A reader may come to the removal without the
                    // registration it replaced in the list: registered first, the removal leaves it as it left the
                    // writer.
                    conn.create_scalar_function(
                        name.as_str(),
                        n_arg,
                        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                        |_| Ok(rusqlite::types::Null),
                    )?;
                }
                conn.remove_function(name.as_str(), n_arg)
            },
        )
    }
}

#[cfg(feature = "window")]
impl GkWindowFunctions for GkSqliteDb {
    fn create_window_function<A, W, T>(
        &self,
        name: &str,
        n_arg: std::ffi::c_int,
        flags: rusqlite::functions::FunctionFlags,
        aggregate: W,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        W: rusqlite::functions::WindowAggregate<A, T> + Clone + Send + Sync + 'static,
        T: rusqlite::functions::SqlFnOutput,
    {
        let name = name.to_owned();
        let (key, over) = function_keys(&name, n_arg, flags);
        self.apply_keyed_over(key, over, move |conn, _| {
            conn.create_window_function(name.as_str(), n_arg, flags, aggregate.clone())
        })
    }
}

#[cfg(feature = "collation")]
impl GkCollations for GkSqliteDb {
    fn create_collation<C>(&self, name: &str, compare: C) -> Result<(), GkSqliteErrorEnum>
    where
        C: Fn(&str, &str) -> std::cmp::Ordering + Clone + Send + Sync + 'static,
    {
        let name = name.to_owned();
        self.apply_keyed(collation_key(&name), move |conn, _| {
            conn.create_collation(name.as_str(), compare.clone())
        })
    }

    fn collation_needed(
        &self,
        needed: fn(&Connection, &str) -> rusqlite::Result<()>,
    ) -> Result<(), GkSqliteErrorEnum> {
        self.apply_keyed(
            constants::KEY_COLLATION_NEEDED.to_owned(),
            move |conn, _| conn.collation_needed(needed),
        )
    }

    fn remove_collation(&self, name: &str) -> Result<(), GkSqliteErrorEnum> {
        let name = name.to_owned();
        self.apply_keyed(collation_key(&name), move |conn, _| {
            conn.remove_collation(name.as_str())
        })
    }
}

// ============================================================================
// Limits, Extensions And Tracing Definition
// ============================================================================

#[cfg(feature = "limits")]
impl GkLimits for GkSqliteDb {
    fn limit(&self, limit: rusqlite::limits::Limit) -> Result<i32, GkSqliteErrorEnum> {
        self.writer_setting(move |conn| Ok(conn.limit(limit)?))
    }

    fn set_limit(
        &self,
        limit: rusqlite::limits::Limit,
        value: i32,
    ) -> Result<i32, GkSqliteErrorEnum> {
        let earlier = self.limit(limit)?;
        self.apply_keyed(
            [
                constants::KEY_LIMIT_PREFIX,
                GkDecimal::from(limit as i32).as_str(),
            ]
            .concat(),
            move |conn, _| conn.set_limit(limit, value).map(drop),
        )?;
        Ok(earlier)
    }
}

#[cfg(feature = "load_extension")]
impl GkExtensions for GkSqliteDb {
    unsafe fn load_extension(
        &self,
        path: impl AsRef<std::path::Path>,
        entry_point: Option<&str>,
    ) -> Result<(), GkSqliteErrorEnum> {
        let path = path.as_ref().to_owned();
        let entry_point = entry_point.map(str::to_owned);
        self.apply_keyed(
            [
                constants::KEY_EXTENSION_PREFIX,
                &path.to_string_lossy(),
                constants::COLON,
                entry_point.as_deref().unwrap_or(""),
            ]
            .concat(),
            move |conn, _| {
                // SAFETY: the caller's contract, for every connection.
                unsafe {
                    let _guard = rusqlite::LoadExtensionGuard::new(conn)?;
                    conn.load_extension(&path, entry_point.as_deref())
                }
            },
        )
    }
}

#[cfg(feature = "trace")]
impl GkTracing for GkSqliteDb {
    fn trace_v2<F>(
        &self,
        mask: rusqlite::trace::TraceEventCodes,
        trace: Option<F>,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::trace::TraceEvent<'_>) + Clone + Send + Sync + 'static,
    {
        self.apply_keyed(constants::KEY_TRACE.to_owned(), move |conn, _| {
            conn.trace_v2(mask, trace.clone())
        })
    }
}

// ============================================================================
// Hooks Definition
// ============================================================================

#[cfg(feature = "hooks")]
impl GkHooks for GkSqliteDb {
    fn commit_hook<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut() -> bool + Send + 'static,
    {
        self.writer_setting(move |conn| Ok(conn.commit_hook(hook)?))
    }

    fn rollback_hook<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut() + Send + 'static,
    {
        self.writer_setting(move |conn| Ok(conn.rollback_hook(hook)?))
    }

    fn update_hook<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::hooks::Action, &str, &str, i64) + Send + 'static,
    {
        self.writer_setting(move |conn| Ok(conn.update_hook(hook)?))
    }

    fn wal_hook<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(&mut rusqlite::hooks::Wal, std::ffi::c_int) -> rusqlite::Result<()>
            + Send
            + 'static,
    {
        // SQLite runs it after the commit, yet gives its error as the `COMMIT`'s: callers would be told that writes which
        // are there had failed, and send them again.
        let hook = hook.map(|mut hook| {
            move |wal: &mut rusqlite::hooks::Wal, pages: std::ffi::c_int| {
                if let Err(e) = hook(wal, pages) {
                    log::error!("the SQLite wal_hook failed, after the commit: {e}");
                }
                Ok(())
            }
        });
        self.writer_setting(move |conn| Ok(conn.wal_hook(hook)?))
    }

    fn progress_handler<F>(
        &self,
        num_ops: std::ffi::c_int,
        handler: Option<F>,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut() -> bool + Clone + Send + Sync + 'static,
    {
        self.apply_keyed(constants::KEY_PROGRESS.to_owned(), move |conn, _| {
            // Not asked during the statements the writer issues for itself: see `runs_own_statement`.
            let handler = handler
                .clone()
                .map(|mut handler| move || !crate::writer::runs_own_statement() && handler());
            conn.progress_handler(num_ops, handler)
        })
    }

    fn authorizer<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: for<'r> FnMut(rusqlite::hooks::AuthContext<'r>) -> rusqlite::hooks::Authorization
            + Clone
            + Send
            + Sync
            + 'static,
    {
        self.apply_keyed(constants::KEY_AUTHORIZER.to_owned(), move |conn, _| {
            conn.authorizer(hook.clone())
        })
    }
}

#[cfg(feature = "preupdate_hook")]
impl GkPreupdateHook for GkSqliteDb {
    fn preupdate_hook<F>(&self, hook: Option<F>) -> Result<(), GkSqliteErrorEnum>
    where
        F: FnMut(rusqlite::hooks::Action, &str, &str, &rusqlite::hooks::PreUpdateCase)
            + Send
            + 'static,
    {
        self.writer_setting(move |conn| Ok(conn.preupdate_hook(hook)?))
    }
}

// ============================================================================
// Backup, Blob And Serialize Definition
// ============================================================================

#[cfg(feature = "backup")]
impl GkBackups for GkSqliteDb {
    fn backup<F>(
        &self,
        schema: &str,
        dst_path: impl AsRef<std::path::Path>,
        progress: Option<F>,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(rusqlite::backup::Progress),
    {
        refuse_temp(schema)?;
        let dst_path = dst_path.as_ref();
        self.with_reader_mut(|conn| {
            refuse_the_writers_own(conn, schema)?;
            // BRANCH: onto the database itself: the copy would overwrite the file under the writer, and what is
            // written from then on would be lost
            if let (Some(own), Ok(dst)) = (conn.path(), std::fs::canonicalize(dst_path))
                && std::fs::canonicalize(own).is_ok_and(|own| own == dst)
            {
                return Err(GkSqliteErrorEnum::InvalidInput(error::BACKUP_ONTO_ITSELF));
            }
            let mode = schema_sql(
                constants::PRAGMA_PREFIX,
                schema,
                constants::JOURNAL_MODE_SUFFIX,
            );
            let wal =
                conn.query_row(&mode, [], |row| row.get::<_, String>(0))? == constants::WAL_LOWER;
            // BRANCH: a read transaction would keep the writer from committing until the copy is made
            if !wal {
                return Ok(conn.backup(schema, dst_path, progress)?);
            }
            in_read_snapshot(conn, schema, |conn| conn.backup(schema, dst_path, progress))
        })
    }

    fn restore<F>(
        &self,
        schema: &str,
        src_path: impl AsRef<std::path::Path>,
        progress: Option<F>,
    ) -> Result<(), GkSqliteErrorEnum>
    where
        F: Fn(rusqlite::backup::Progress) + Send + 'static,
    {
        let schema = schema.to_owned();
        let src_path = src_path.as_ref().to_owned();
        self.writer_connection(move |conn| Ok(conn.restore(schema.as_str(), src_path, progress)?))
    }
}

#[cfg(feature = "blob")]
impl GkBlobs for GkSqliteDb {
    fn blob_read<R>(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        row_id: i64,
        f: impl FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<R, GkSqliteErrorEnum>,
    ) -> Result<R, GkSqliteErrorEnum> {
        self.with_reader(|conn| {
            refuse_the_writers_own(conn, schema)?;
            // `sqlite3_blob_open` looks the table up in the reader's copy of the schema, which may predate it.
            refresh_schema(conn, Some(schema))?;
            let mut blob = conn.blob_open(schema, table, column, row_id, true)?;
            f(&mut blob)
        })
    }

    fn blob_write<R, F>(
        &self,
        schema: &str,
        table: &str,
        column: &str,
        row_id: i64,
        f: F,
    ) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::blob::Blob<'_>) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        let (schema, table, column) = (schema.to_owned(), table.to_owned(), column.to_owned());
        self.transaction(move |conn| {
            let mut blob = conn.blob_open(
                schema.as_str(),
                table.as_str(),
                column.as_str(),
                row_id,
                false,
            )?;
            f(&mut blob)
        })
    }
}

#[cfg(feature = "serialize")]
impl GkSerialization for GkSqliteDb {
    fn serialize(&self, schema: &str) -> Result<Vec<u8>, GkSqliteErrorEnum> {
        // An in-memory database's pages are one buffer every connection shares, which `serialize` hands out as it
        // is, with no lock: the writer could change it, or move it, mid-copy. A read transaction holds the lock that
        // keeps the writer from committing until the copy is made.
        refuse_temp(schema)?;
        // BRANCH: a database the writer attached, which no reader has: the writer copies it, between transactions,
        // when nothing else writes
        if self.writer.has_private_schema()
            && !self.with_reader(|conn| Ok(reader_has(conn, schema)))?
        {
            let schema = schema.to_owned();
            return self.writer_connection(move |conn| {
                let count = schema_sql(
                    constants::PRAGMA_PREFIX,
                    &schema,
                    constants::PAGE_COUNT_SUFFIX,
                );
                if conn.query_row(&count, [], |row| row.get::<_, i64>(0))? == 0 {
                    return Ok(Vec::new());
                }
                Ok(conn.serialize(schema.as_str())?.to_vec())
            });
        }
        // `serialize` takes the connection mutably.
        self.with_reader_mut(|conn| {
            in_read_snapshot(conn, schema, |conn| {
                // BRANCH: a database nothing was written to has no page, which SQLite reports as out of memory
                let count = schema_sql(
                    constants::PRAGMA_PREFIX,
                    schema,
                    constants::PAGE_COUNT_SUFFIX,
                );
                if conn.query_row(&count, [], |row| row.get::<_, i64>(0))? == 0 {
                    return Ok(Vec::new());
                }
                Ok(conn.serialize(schema)?.to_vec())
            })
        })
    }
}
