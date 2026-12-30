//! The synchronous API of [`GkSqliteDb`]: every method returns its result. Reads run on the calling thread; writes,
//! transactions and sessions block it until the writer thread has answered.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::constants;
use crate::{
    GkCompactStr, GkParams, GkSavepointAction, GkSqlText, GkSqliteDb, GkSqliteRowRecord,
    GkSqliteRows, GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    helpers::text::push_int,
    queue, reader,
    reply::{self, GkNoUnwind, GkStackReply},
    router::{self, is_explicit_transaction_sql},
    sqlscan::push_quoted_identifier,
    writer::{
        GkSqliteMsg, GkSqliteReadCommand, GkSqliteWriteCommand, GkTransactionBody,
        records_from_conn,
    },
};
use rusqlite::{Connection, Row};
use std::cell::Cell;

// ============================================================================
// Writes And Reads Definition
// ============================================================================

impl GkSqliteDb {
    /// Executes a statement: a read-only one on this thread's reader, any other on the writer.
    ///
    /// The statement is classified by its text and a thread-local cache first, then, when those cannot tell, by
    /// `conn.prepare(sql)` on the reader: not `prepare_cached`, so that a write's statement does not fill the reader's
    /// statement cache. Returns `GkSqliteWriteOutcome` containing rows affected and assigned sequence token.
    pub fn execute(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let params = params.into_params()?;
        match self.classify_for_execute(sql)? {
            Some(true) => {
                let read = self.execute_on_reader(sql, &params);
                // BRANCH: remembered as a read, and a row callback of this thread holds the reader: the writer
                // answers, as it does for a text not yet remembered
                if !reader::refused_in_callback(&read) {
                    return read;
                }
            }
            Some(false) => {
                return self.send_write(GkSqliteWriteCommand::Execute {
                    sql: GkSqlText::from_copy(sql),
                    params,
                });
            }
            None => {}
        }
        self.execute_unclassified(sql, params)
    }

    /// `execute` of a statement nothing is known of, since the thread's reader could not be had to ask: the writer
    /// runs it and says whether it wrote. One that only reads is answered as a reader answers it, and is not taken
    /// for this thread's last write.
    fn execute_unclassified(
        &self,
        sql: &str,
        params: crate::GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.refuse_in_callback_without_wal()?;
        let caller = self.caller();
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params,
        };
        let GkSqliteRows { write, records } = self
            .writer
            .call(|reply| GkSqliteMsg::ReadFallback { caller, cmd, reply })?;
        match write {
            Some(write) => {
                self.note_write(&write);
                Ok(write)
            }
            None if records.is_empty() => Ok(self.read_only_outcome()),
            None => Err(GkSqliteErrorEnum::SqliteError(
                rusqlite::Error::ExecuteReturnedResults,
            )),
        }
    }

    fn send_write(
        &self,
        cmd: GkSqliteWriteCommand,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.refuse_in_callback_without_wal()?;
        let caller = self.caller();
        // A write that runs here sends nothing, which is where a thread frees its senders of dropped databases.
        queue::sweep_thread_senders();
        // `BEGIN`, `COMMIT` and the like change no row: what the thread's last write reported stands, as `changes` does
        // on a connection.
        let control = matches!(
            &cmd,
            GkSqliteWriteCommand::Execute { sql, .. } | GkSqliteWriteCommand::ExecuteBatch { sql }
                if is_explicit_transaction_sql(sql)
                    && !sql
                        .trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace())
                        .contains(';')
        );
        // BRANCH: the writer thread sleeps with nothing to do: run the statement here, as rusqlite would
        let outcome = match self.writer.try_run_here(caller, &cmd) {
            Some(done) => done?,
            None => self
                .writer
                .call(|reply| GkSqliteMsg::Write { caller, cmd, reply })?,
        };
        if !control {
            self.note_write(&outcome);
        }
        Ok(outcome)
    }

    /// Executes an arbitrary batch of statements.
    /// Non-readonly batches are routed to the dedicated writer thread.
    ///
    /// A batch without transaction control is atomic, and shares its commit with other writes. One with `BEGIN`,
    /// `COMMIT` and the like runs as SQLite runs a script: it stops at the first error, and a transaction it leaves
    /// open stays this thread's.
    pub fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let for_writer = self.in_transaction()
            || is_explicit_transaction_sql(sql)
            || router::batch_belongs_to_writer(sql);
        if for_writer {
            self.make_way_for(sql);
        }
        let classified = if for_writer {
            Some(false)
        } else {
            self.classify_batch(sql)?
        };
        let mut known = classified.is_some();
        if classified == Some(true) {
            let read = self.with_reader(|conn| {
                conn.execute_batch(sql)?;
                Ok(self.read_only_outcome())
            });
            // BRANCH: as `execute`: the reader is held by a row callback of this thread
            if !reader::refused_in_callback(&read) {
                return read;
            }
            known = false;
        }
        // What this thread's last write reported, for a batch nothing is known of that turns out to change no row: it
        // may only have read, and is then not the thread's last write.
        let before = (!known).then(|| self.last_write());
        let outcome = self.send_write(GkSqliteWriteCommand::ExecuteBatch {
            sql: GkSqlText::from_copy(sql),
        })?;
        if let Some((last_insert_rowid, changes)) = before
            && outcome.rows == 0
        {
            self.restore_last_write(last_insert_rowid, changes);
        }
        Ok(outcome)
    }

    /// Runs an `INSERT` of one row and returns its rowid. A statement that inserts no row (`INSERT OR IGNORE` on a
    /// duplicate) or several is `StatementChangedRows(n)`, as rusqlite's `Statement::insert` has it.
    pub fn execute_insert(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<i64, GkSqliteErrorEnum> {
        inserted_rowid(self.execute(sql, params)?)
    }

    /// Runs `sql` once per set of parameters, all in one transaction: every row is written, or none.
    pub fn execute_many<P: GkParams>(
        &self,
        sql: &str,
        params: impl IntoIterator<Item = P>,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        // One text for every row: shared, so that a clone is a count, and the writer sees the same text each time.
        let shared = GkSqlText::shared(sql);
        let statements = params
            .into_iter()
            .map(|p| Ok((shared.clone(), p.into_params()?)))
            .collect::<rusqlite::Result<_>>()?;
        self.send_write(GkSqliteWriteCommand::TransactionStatements { statements })
    }

    /// Executes a read query expecting a single row on a thread-local reader connection.
    /// A write this thread was acknowledged for is already committed, so the read sees it.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let params = params.into_params()?;

        // BRANCH: Write statement returning data (e.g. INSERT ... RETURNING) -> route to writer
        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryRow {
                sql: GkSqlText::from_copy(sql),
                params,
            };
            let records = self.query_on_writer(cmd)?;
            return Self::map_first_record(records, f);
        }

        // Execute directly on thread-local reader connection
        self.with_reader(|conn| reader::query_row_bound(conn, sql, &params, f))
    }

    /// Executes a read query mapping all rows on a thread-local reader connection.
    pub fn query_map<T, P, F>(
        &self,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let params = params.into_params()?;

        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params,
            };
            let records = self.query_on_writer(cmd)?;
            return Self::map_records(records, f);
        }

        self.with_reader(|conn| reader::query_map_bound(conn, sql, &params, f))
    }

    /// Executes a read query returning concrete row records.
    pub fn query_records(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        let params_val = params.into_params()?;

        // BRANCH: Write statement returning data (e.g. INSERT RETURNING) routes to writer
        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params: params_val,
            };
            return self.query_on_writer(cmd);
        }

        // BRANCH: Execute directly on thread-local reader connection
        self.with_reader(|conn| records_from_conn(conn, sql, &params_val))
    }

    /// Runs a statement on the writer and returns its rows. When it wrote (`INSERT ... RETURNING`), the write counts
    /// for `last_insert_rowid` and `changes`, as an `execute` of it would.
    fn query_on_writer(
        &self,
        cmd: GkSqliteReadCommand,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        self.refuse_in_callback_without_wal()?;
        let caller = self.caller();
        let GkSqliteRows { write, records } = self
            .writer
            .call(|reply| GkSqliteMsg::ReadFallback { caller, cmd, reply })?;
        if let Some(write) = write {
            self.note_write(&write);
        }
        Ok(records)
    }

    /// Runs `f` over the first row the writer returned.
    pub(crate) fn map_first_record<T, F>(
        records: Vec<GkSqliteRowRecord>,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let no_rows = || GkSqliteErrorEnum::SqliteError(rusqlite::Error::QueryReturnedNoRows);
        let record = records
            .into_iter()
            .next()
            .filter(|record| !record.column_names.is_empty())
            .ok_or_else(no_rows)?;
        with_replay_connection(|conn| {
            let mut stmt = conn.prepare_cached(&replay_sql(&record.column_names))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(record.values.iter()))?;
            let row = rows.next()?.ok_or_else(no_rows)?;
            Ok(f(row)?)
        })
    }

    /// Runs `f` over every row the writer returned.
    pub(crate) fn map_records<T, F>(
        records: Vec<GkSqliteRowRecord>,
        mut f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let Some(first) = records.first().filter(|r| !r.column_names.is_empty()) else {
            return Ok(Vec::new());
        };
        let sql = replay_sql(&first.column_names);
        with_replay_connection(|conn| {
            let mut stmt = conn.prepare_cached(&sql)?;
            let mut results = Vec::with_capacity(records.len());
            for record in &records {
                let mut rows = stmt.query(rusqlite::params_from_iter(record.values.iter()))?;
                if let Some(row) = rows.next()? {
                    results.push(f(row)?);
                }
            }
            Ok(results)
        })
    }
}

/// The rowid of an insert of one row. With nothing inserted, the connection still holds an earlier one, perhaps of
/// another caller; with several, it names only the last.
pub(crate) fn inserted_rowid(outcome: GkSqliteWriteOutcome) -> Result<i64, GkSqliteErrorEnum> {
    if outcome.rows != 1 {
        return Err(GkSqliteErrorEnum::SqliteError(
            rusqlite::Error::StatementChangedRows(outcome.rows),
        ));
    }
    Ok(outcome.last_insert_rowid)
}

/// Runs `f` on an empty connection of this thread's own. It is not one of the database's: those may be locked by the
/// very transaction whose rows are being handed to the caller.
fn with_replay_connection<R>(
    f: impl FnOnce(&Connection) -> Result<R, GkSqliteErrorEnum>,
) -> Result<R, GkSqliteErrorEnum> {
    thread_local! {
        static REPLAY: Cell<Option<Connection>> = const { Cell::new(None) };
    }
    // Taken out while in use, so that a row callback may come through here again.
    let conn = match REPLAY.try_with(Cell::take).ok().flatten() {
        Some(conn) => conn,
        None => Connection::open_in_memory()?,
    };
    let result = f(&conn);
    // `Err`: the thread is exiting and has nowhere to keep it.
    let _ = REPLAY.try_with(|cell| cell.set(Some(conn)));
    result
}

/// A `SELECT` that gives bound values back under these column names. The writer returns values, and the caller's
/// closure wants a `Row`: selecting them makes one.
fn replay_sql(columns: &[GkCompactStr]) -> String {
    let mut sql = String::from(constants::SELECT_PREFIX);
    for (i, name) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(constants::COMMA_SPACE);
        }
        // Written in place: no string per column.
        sql.push('?');
        push_int(&mut sql, i + 1);
        sql.push_str(constants::AS_INFIX);
        push_quoted_identifier(&mut sql, name);
    }
    sql
}

// ============================================================================
// Transactions And Sessions Definition
// ============================================================================

impl GkSqliteDb {
    /// Executes an explicit transaction closure entirely on the dedicated writer thread.
    ///
    /// Reads performed inside this closure execute on the writer connection and will see
    /// uncommitted changes made earlier within the transaction. Reads performed outside
    /// continue executing on thread-local readers and see only committed data.
    ///
    /// STRICT CONSTRAINT: Closures must NOT perform external I/O or acquire synchronization locks.
    /// They must also NOT call back into this database (`execute`, `query_*`, `transaction`, ...): that waits for the
    /// writer thread, which is the thread running the closure, and deadlocks. Use the connection passed in.
    ///
    /// It behaves as code holding a rusqlite `Transaction` (see RUSQLITE_PARITY.md): returning `Ok` issues `COMMIT`,
    /// whose error is this call's. A closure that ended the transaction itself, or ignored that SQLite rolled it back,
    /// gets `cannot commit - no transaction is active`, and what it committed, or ran afterwards, stays. So leave
    /// `COMMIT` and `ROLLBACK` to the crate: then an error means nothing was kept.
    pub fn transaction<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        // The result comes back on this stack: the acknowledgement of the transaction already orders the threads.
        reply::refuse_if_blocking_forbidden(
            constants::CALL_TRANSACTION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.refuse_in_callback_without_wal()?;
        let mut result = None;
        // SAFETY: the writer runs the body, the only place that puts, before it acknowledges the transaction, and
        // never after: the body travels with the acknowledgement's sender until it runs or is dropped. `call` waits
        // for that acknowledgement with no deadline, and `GkNoUnwind` keeps a panic from leaving this frame earlier.
        let slot = unsafe { GkStackReply::new(&mut result) };
        let closure = GkTransactionBody::new(move |conn: &mut rusqlite::Connection| {
            slot.put(f(conn)?);
            Ok(())
        });

        let caller = self.caller();
        let waiting = GkNoUnwind;
        let acknowledged = self.writer.call(|reply| GkSqliteMsg::TransactionClosure {
            caller,
            closure,
            reply,
        });
        waiting.done();
        self.note_write(&acknowledged?);
        result.ok_or(GkSqliteErrorEnum::WriterDead)
    }

    pub fn begin_session(&self) -> Result<u64, GkSqliteErrorEnum> {
        self.begin_session_with_behavior(rusqlite::TransactionBehavior::Immediate)
    }

    /// [`begin_session`](Self::begin_session) with the `BEGIN` of `behavior`. The write lock is taken at once for
    /// `Deferred` too (`BEGIN IMMEDIATE`), so that no caller is handed `SQLITE_BUSY` later; `Exclusive` sends
    /// `BEGIN EXCLUSIVE`.
    pub fn begin_session_with_behavior(
        &self,
        behavior: rusqlite::TransactionBehavior,
    ) -> Result<u64, GkSqliteErrorEnum> {
        // Before anything is sent: a session begun for a caller that panics in the wait would be nobody's to end.
        reply::refuse_if_blocking_forbidden(
            constants::CALL_BEGIN_SESSION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        let caller = self.caller();
        self.writer.call(|reply| GkSqliteMsg::BeginSession {
            caller,
            behavior,
            reply,
        })
    }

    /// Sends a write of session `session_id`, and waits for its outcome.
    fn session_write(
        &self,
        session_id: u64,
        cmd: GkSqliteWriteCommand,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let outcome = self.writer.call(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        })?;
        self.note_write(&outcome);
        Ok(outcome)
    }

    pub fn session_execute(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let cmd = GkSqliteWriteCommand::Execute {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params()?,
        };
        self.session_write(session_id, cmd)
    }

    pub fn session_execute_insert(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<i64, GkSqliteErrorEnum> {
        inserted_rowid(self.session_execute(session_id, sql, params)?)
    }

    pub fn session_execute_batch(
        &self,
        session_id: u64,
        sql: &str,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let cmd = GkSqliteWriteCommand::ExecuteBatch {
            sql: GkSqlText::from_copy(sql),
        };
        self.session_write(session_id, cmd)
    }

    pub fn session_query_map<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params()?,
        };
        let records = self.session_query(session_id, cmd)?;
        Self::map_records(records, f)
    }

    pub fn session_query_records(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params()?,
        };
        self.session_query(session_id, cmd)
    }

    /// Runs a query in a session. When it wrote (`INSERT ... RETURNING`), the write counts for `last_insert_rowid`
    /// and `changes`, as a session's `execute` does.
    fn session_query(
        &self,
        session_id: u64,
        cmd: GkSqliteReadCommand,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        let GkSqliteRows { write, records } =
            self.writer.call(|reply| GkSqliteMsg::SessionQuery {
                session_id,
                cmd,
                reply,
            })?;
        if let Some(write) = write {
            self.note_write(&write);
        }
        Ok(records)
    }

    pub fn session_query_row<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryRow {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params()?,
        };
        let records = self.session_query(session_id, cmd)?;
        Self::map_first_record(records, f)
    }

    pub fn session_savepoint(
        &self,
        session_id: u64,
        action: GkSavepointAction,
    ) -> Result<(), GkSqliteErrorEnum> {
        self.writer.call(|reply| GkSqliteMsg::SessionSavepoint {
            session_id,
            action,
            reply,
        })
    }

    pub fn end_session(
        &self,
        session_id: u64,
        commit: bool,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.writer.call(|reply| GkSqliteMsg::EndSession {
            session_id,
            commit,
            reply: Some(reply),
        })
    }

    pub fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.writer.set_autocommit_mode(enabled)
    }

    /// Turns batching on or off at run time: see [`GkSqliteConfig::autobatch`](crate::GkSqliteConfig::autobatch).
    pub fn set_autobatch(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.writer.set_autobatch(enabled)
    }

    /// Whether writes of different callers may share a transaction.
    pub fn is_autobatch(&self) -> bool {
        self.writer.is_autobatch()
    }

    pub fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum> {
        self.writer.checkpoint()
    }
}
