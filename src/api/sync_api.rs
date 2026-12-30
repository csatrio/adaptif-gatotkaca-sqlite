//! The synchronous API of [`GkSqliteDb`]: every method returns its result. Reads run on the calling thread; writes,
//! transactions and sessions block it until the writer thread has answered.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::helpers::{blocking::refuse_if_blocking_forbidden, sql::replay_sql};
use crate::{
    error, queue, reader,
    router::{self, is_explicit_transaction_sql},
    writer::records_from_conn,
};
use rusqlite::{Connection, Row};
use std::cell::Cell;
use std::io;

// ============================================================================
// Writes And Reads Definition
// ============================================================================

impl GkSqliteDb {
    /// `execute` of a statement nothing is known of, since the thread's reader could not be had to ask: the writer
    /// runs it and says whether it wrote. One that only reads is answered as a reader answers it, and is not taken
    /// for this thread's last write.
    fn execute_unclassified(
        &self,
        sql: &str,
        params: crate::GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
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
            None => Err(GkSqliteError::from(rusqlite::Error::ExecuteReturnedResults)),
        }
    }

    fn send_write(&self, cmd: GkSqliteWriteCommand) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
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
                .call(|reply| GkSqliteMsg::Write { caller, cmd, reply })
                .inspect_err(|e| {
                    // BRANCH: a transaction that cannot be followed, begun as this thread exits. The writer refuses what
                    // the thread had queued behind it; what it sends now, told, is not that, and runs.
                    if e.is_invalid(error::SLOTLESS_TRANSACTION) && reader::thread_is_exiting() {
                        GkCallerId::renew();
                    }
                })?,
        };
        if !control {
            self.note_write(&outcome);
        }
        Ok(outcome)
    }

    /// Runs a statement on the writer and returns its rows. When it wrote (`INSERT ... RETURNING`), the write counts
    /// for `last_insert_rowid` and `changes`, as an `execute` of it would.
    fn query_on_writer(
        &self,
        cmd: GkSqliteReadCommand,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteError> {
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
    ) -> Result<T, GkSqliteError>
    where
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let no_rows = || GkSqliteError::from(rusqlite::Error::QueryReturnedNoRows);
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
    ) -> Result<Vec<T>, GkSqliteError>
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

/// What the guards run too, to end themselves: an earlier failure must not keep a transaction from being ended.
impl GkSqliteDb {
    /// `execute`, whatever failed earlier.
    pub(crate) fn execute_now(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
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

    /// `execute_batch`, whatever failed earlier.
    pub(crate) fn execute_batch_now(
        &self,
        sql: &str,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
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
}

impl GkStatements for GkSqliteDb {
    fn execute(&self, sql: &str, params: impl GkParams) -> io::Result<GkSqliteWriteOutcome> {
        self.tell_owed_before(sql)?;
        Ok(self.execute_now(sql, params)?)
    }

    fn execute_batch(&self, sql: &str) -> io::Result<GkSqliteWriteOutcome> {
        self.tell_owed_before(sql)?;
        Ok(self.execute_batch_now(sql)?)
    }

    fn execute_insert(&self, sql: &str, params: impl GkParams) -> io::Result<i64> {
        Ok(inserted_rowid(self.execute(sql, params)?)?)
    }

    fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> io::Result<T>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        self.tell_owed()?;
        let params = params.into_params().map_err(GkSqliteError::from)?;

        // BRANCH: Write statement returning data (e.g. INSERT ... RETURNING) -> route to writer
        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryRow {
                sql: GkSqlText::from_copy(sql),
                params,
            };
            let records = self.query_on_writer(cmd)?;
            return Ok(Self::map_first_record(records, f)?);
        }

        // Execute directly on thread-local reader connection
        Ok(self.with_reader(|conn| reader::query_row_bound(conn, sql, &params, f))?)
    }

    fn query_map<T, P, F>(&self, sql: &str, params: P, f: F) -> io::Result<Vec<T>>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        self.tell_owed()?;
        let params = params.into_params().map_err(GkSqliteError::from)?;

        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params,
            };
            let records = self.query_on_writer(cmd)?;
            return Ok(Self::map_records(records, f)?);
        }

        Ok(self.with_reader(|conn| reader::query_map_bound(conn, sql, &params, f))?)
    }

    fn query_records(
        &self,
        sql: &str,
        params: impl GkParams,
    ) -> io::Result<Vec<GkSqliteRowRecord>> {
        self.tell_owed()?;
        let params_val = params.into_params().map_err(GkSqliteError::from)?;

        // BRANCH: Write statement returning data (e.g. INSERT RETURNING) routes to writer
        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params: params_val,
            };
            return Ok(self.query_on_writer(cmd)?);
        }

        // BRANCH: Execute directly on thread-local reader connection
        Ok(self.with_reader(|conn| records_from_conn(conn, sql, &params_val))?)
    }

    fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> io::Result<T>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let mut f = Some(f);
        let mut value = None;
        self.query_map(sql, params, |row| match f.take() {
            Some(f) => {
                value = Some(f(row)?);
                Ok(())
            }
            None => Err(rusqlite::Error::QueryReturnedMoreThanOneRow),
        })?;
        value.ok_or_else(|| GkSqliteError::from(rusqlite::Error::QueryReturnedNoRows).into())
    }
}

impl GkDatabaseStatements for GkSqliteDb {
    fn execute_many<P: GkParams>(
        &self,
        sql: &str,
        params: impl IntoIterator<Item = P>,
    ) -> io::Result<GkSqliteWriteOutcome> {
        self.tell_owed()?;
        // One text for every row: shared, so that a clone is a count, and the writer sees the same text each time.
        let shared = GkSqlText::shared(sql);
        let statements = params
            .into_iter()
            .map(|p| Ok((shared.clone(), p.into_params()?)))
            .collect::<rusqlite::Result<_>>()
            .map_err(GkSqliteError::from)?;
        Ok(self.send_write(GkSqliteWriteCommand::TransactionStatements { statements })?)
    }

    fn query_row_and_then<T, E, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, E>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> Result<T, E>,
        E: From<io::Error>,
    {
        let mut outcome = None;
        self.query_row(sql, params, |row| {
            outcome = Some(f(row));
            Ok(())
        })?;
        // `query_row` succeeded, so the closure ran.
        outcome.unwrap_or_else(|| Err(E::from(io::Error::from(GkSqliteErrorCode::NO_ROWS))))
    }

    fn query_and_then<T, E, P, F>(&self, sql: &str, params: P, mut f: F) -> Result<Vec<T>, E>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> Result<T, E>,
        E: From<io::Error>,
    {
        let mut rows = Vec::new();
        let mut failed = None;
        let result = self.query_map(sql, params, |row| match f(row) {
            Ok(value) => {
                rows.push(value);
                Ok(())
            }
            Err(e) => {
                failed = Some(e);
                // Stops the query; the caller's error replaces it below.
                Err(rusqlite::Error::QueryReturnedNoRows)
            }
        });
        if let Some(e) = failed {
            return Err(e);
        }
        result?;
        Ok(rows)
    }
}

/// The rowid of an insert of one row. With nothing inserted, the connection still holds an earlier one, perhaps of
/// another caller; with several, it names only the last.
pub(crate) fn inserted_rowid(outcome: GkSqliteWriteOutcome) -> Result<i64, GkSqliteError> {
    if outcome.rows != 1 {
        return Err(GkSqliteError::from(rusqlite::Error::StatementChangedRows(
            outcome.rows,
        )));
    }
    Ok(outcome.last_insert_rowid)
}

/// Runs `f` on an empty connection of this thread's own. It is not one of the database's: those may be locked by the
/// very transaction whose rows are being handed to the caller.
fn with_replay_connection<R>(
    f: impl FnOnce(&Connection) -> Result<R, GkSqliteError>,
) -> Result<R, GkSqliteError> {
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

// ============================================================================
// Transactions And Sessions Definition
// ============================================================================

impl GkSqliteDb {
    /// Sends a write of session `session_id`, and waits for its outcome.
    fn session_write(
        &self,
        session_id: u64,
        cmd: GkSqliteWriteCommand,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
        self.tell_owed()?;
        let outcome = self.writer.call(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        })?;
        self.note_write(&outcome);
        Ok(outcome)
    }

    /// Runs a query in a session. When it wrote (`INSERT ... RETURNING`), the write counts for `last_insert_rowid`
    /// and `changes`, as a session's `execute` does.
    fn session_query(
        &self,
        session_id: u64,
        cmd: GkSqliteReadCommand,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteError> {
        self.tell_owed()?;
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
}

impl GkSessions for GkSqliteDb {
    fn begin_session(&self) -> io::Result<u64> {
        self.begin_session_with_behavior(rusqlite::TransactionBehavior::Immediate)
    }

    fn begin_session_with_behavior(
        &self,
        behavior: rusqlite::TransactionBehavior,
    ) -> io::Result<u64> {
        // Before anything is sent: a session begun for a caller that panics in the wait would be nobody's to end.
        refuse_if_blocking_forbidden(
            constants::CALL_BEGIN_SESSION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.tell_owed()?;
        let caller = self.caller();
        Ok(self.writer.call(|reply| GkSqliteMsg::BeginSession {
            caller,
            behavior,
            reply,
        })?)
    }

    fn session_execute(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> io::Result<GkSqliteWriteOutcome> {
        let cmd = GkSqliteWriteCommand::Execute {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params().map_err(GkSqliteError::from)?,
        };
        Ok(self.session_write(session_id, cmd)?)
    }

    fn session_execute_insert(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> io::Result<i64> {
        Ok(inserted_rowid(
            self.session_execute(session_id, sql, params)?,
        )?)
    }

    fn session_execute_batch(
        &self,
        session_id: u64,
        sql: &str,
    ) -> io::Result<GkSqliteWriteOutcome> {
        let cmd = GkSqliteWriteCommand::ExecuteBatch {
            sql: GkSqlText::from_copy(sql),
        };
        Ok(self.session_write(session_id, cmd)?)
    }

    fn session_query_map<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> io::Result<Vec<T>>
    where
        P: GkParams,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params().map_err(GkSqliteError::from)?,
        };
        let records = self.session_query(session_id, cmd)?;
        Ok(Self::map_records(records, f)?)
    }

    fn session_query_records(
        &self,
        session_id: u64,
        sql: &str,
        params: impl GkParams,
    ) -> io::Result<Vec<GkSqliteRowRecord>> {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params().map_err(GkSqliteError::from)?,
        };
        Ok(self.session_query(session_id, cmd)?)
    }

    fn session_query_row<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> io::Result<T>
    where
        P: GkParams,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryRow {
            sql: GkSqlText::from_copy(sql),
            params: params.into_params().map_err(GkSqliteError::from)?,
        };
        let records = self.session_query(session_id, cmd)?;
        Ok(Self::map_first_record(records, f)?)
    }

    fn session_savepoint(&self, session_id: u64, action: GkSavepointAction) -> io::Result<()> {
        self.tell_owed()?;
        Ok(self.writer.call(|reply| GkSqliteMsg::SessionSavepoint {
            session_id,
            action,
            reply,
        })?)
    }

    fn end_session(&self, session_id: u64, commit: bool) -> io::Result<GkSqliteWriteOutcome> {
        // BRANCH: not committed, and not left open either: the caller takes a failed end for the end
        let owed = if commit { self.tell_owed() } else { Ok(()) };
        let ended = self.writer.call(|reply| GkSqliteMsg::EndSession {
            session_id,
            commit: commit && owed.is_ok(),
            reply: Some(reply),
        });
        Ok(owed.and(ended)?)
    }
}
