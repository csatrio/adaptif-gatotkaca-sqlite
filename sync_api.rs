//! The synchronous API of [`GkSqliteDb`]: every method returns its result. Reads run on the calling thread; writes,
//! transactions and sessions block it until the writer thread has answered.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkSavepointAction, GkSqlText, GkSqliteDb, GkSqliteParams, GkSqliteRowRecord,
    GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
    reader, records_from_conn,
    reply::reply_channel,
    router::{self, is_explicit_transaction_sql},
    writer::{GkSqliteMsg, GkSqliteReadCommand, GkSqliteWriteCommand, GkTransactionBody},
};
use rusqlite::Row;
use std::sync::Arc;

// ============================================================================
// Writes And Reads Definition
// ============================================================================

impl GkSqliteDb {
    /// Executes a write statement on the dedicated writer thread.
    ///
    /// Statement is classified on the thread-local reader first via `conn.prepare(sql)`.
    /// If non-readonly, the statement is immediately dropped (preventing pollution of the
    /// reader's `prepare_cached` cache) and the payload is routed to the writer channel.
    /// Returns `GkSqliteWriteOutcome` containing rows affected and assigned sequence token.
    pub fn execute(
        &self,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let params_vec: GkSqliteParams = params.into();

        // Check for raw transaction keywords
        if is_explicit_transaction_sql(sql) {
            return Err(GkSqliteErrorEnum::UseTransactionApi);
        }

        let is_readonly = self.classify_statement(sql)?;

        if is_readonly {
            self.execute_on_reader(sql, &params_vec)
        } else {
            let cmd = GkSqliteWriteCommand::Execute {
                sql: GkSqlText::from_copy(sql),
                params: params_vec,
            };
            self.inner
                .writer
                .call(|reply| GkSqliteMsg::Write { cmd, reply })
        }
    }

    /// Executes an arbitrary batch of statements.
    /// Non-readonly batches are routed to the dedicated writer thread.
    pub fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        if is_explicit_transaction_sql(sql) {
            return Err(GkSqliteErrorEnum::UseTransactionApi);
        }

        let is_readonly = self
            .inner
            .with_reader(|conn| router::is_readonly_batch(conn, sql))?;

        if is_readonly {
            self.inner.with_reader(|conn| {
                conn.execute_batch(sql)?;
                Ok(GkSqliteWriteOutcome {
                    rows: 0,
                    seq: self.last_committed(),
                    last_insert_rowid: 0,
                })
            })
        } else {
            let cmd = GkSqliteWriteCommand::ExecuteBatch {
                sql: GkSqlText::from_copy(sql),
            };
            self.inner
                .writer
                .call(|reply| GkSqliteMsg::Write { cmd, reply })
        }
    }

    pub fn execute_insert(
        &self,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<i64, GkSqliteErrorEnum> {
        let outcome = self.execute(sql, params)?;
        Ok(outcome.last_insert_rowid)
    }

    pub fn execute_many(
        &self,
        sql: &str,
        params_vec: Vec<GkSqliteParams>,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let sql_arc = GkSqlText::from_copy(sql);
        let statements = params_vec
            .into_iter()
            .map(|p| (sql_arc.clone(), p))
            .collect();
        let cmd = GkSqliteWriteCommand::TransactionStatements { statements };
        self.inner
            .writer
            .call(|reply| GkSqliteMsg::Write { cmd, reply })
    }

    /// Executes a read query expecting a single row on a thread-local reader connection.
    /// A write this thread was acknowledged for is already committed, so the read sees it.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
    where
        P: Into<GkSqliteParams> + Clone,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        // Inspect readonly status on reader first
        let is_readonly = self.classify_statement(sql)?;

        if !is_readonly {
            // Write statement returning data (e.g. INSERT ... RETURNING) -> route to writer
            let cmd = GkSqliteReadCommand::QueryRow {
                sql: GkSqlText::from_copy(sql),
                params: params.into(),
            };
            let records = self
                .inner
                .writer
                .call(|reply| GkSqliteMsg::ReadFallback { cmd, reply })?;
            return self.map_first_record(records, f);
        }

        // Execute directly on thread-local reader connection
        self.inner.with_reader(|conn| {
            let params_converted: GkSqliteParams = params.into();
            reader::query_row(
                conn,
                sql,
                rusqlite::params_from_iter(params_converted.iter()),
                f,
            )
        })
    }

    /// Executes a read query mapping all rows on a thread-local reader connection.
    pub fn query_map<T, P, F>(
        &self,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: Into<GkSqliteParams> + Clone,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let is_readonly = self.classify_statement(sql)?;

        if !is_readonly {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params: params.into(),
            };
            let records = self
                .inner
                .writer
                .call(|reply| GkSqliteMsg::ReadFallback { cmd, reply })?;
            return self.map_records(records, f);
        }

        self.inner.with_reader(|conn| {
            let params_converted: GkSqliteParams = params.into();
            reader::query_map(
                conn,
                sql,
                rusqlite::params_from_iter(params_converted.iter()),
                f,
            )
        })
    }

    /// Executes a read query returning concrete row records.
    pub fn query_records(
        &self,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        let params_val = params.into();

        // BRANCH: Write statement returning data (e.g. INSERT RETURNING) routes to writer
        if !self.classify_statement(sql)? {
            let cmd = GkSqliteReadCommand::QueryAll {
                sql: GkSqlText::from_copy(sql),
                params: params_val,
            };
            return self
                .inner
                .writer
                .call(|reply| GkSqliteMsg::ReadFallback { cmd, reply });
        }

        // BRANCH: Execute directly on thread-local reader connection
        self.inner
            .with_reader(|conn| records_from_conn(conn, sql, &params_val))
    }

    /// Runs `f` over the first row the writer returned.
    fn map_first_record<T, F>(
        &self,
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
        self.inner.with_reader(|conn| {
            let mut stmt = conn.prepare(&replay_sql(&record.column_names))?;
            let mut rows = stmt.query(rusqlite::params_from_iter(record.values.iter()))?;
            let row = rows.next()?.ok_or_else(no_rows)?;
            Ok(f(row)?)
        })
    }

    /// Runs `f` over every row the writer returned.
    fn map_records<T, F>(
        &self,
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
        self.inner.with_reader(|conn| {
            let mut stmt = conn.prepare(&sql)?;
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

/// A `SELECT` that gives bound values back under these column names. The writer returns values, and the caller's
/// closure wants a `Row`: selecting them on a reader makes one.
fn replay_sql(columns: &[Arc<str>]) -> String {
    let mut sql = String::from("SELECT ");
    for (i, name) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!("?{} AS \"{}\"", i + 1, name.replace('"', "\"\"")));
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
    pub fn transaction<F, R>(&self, f: F) -> Result<R, GkSqliteErrorEnum>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteErrorEnum> + Send + 'static,
        R: Send + 'static,
    {
        let (res_tx, res_rx) = reply_channel();
        let closure = GkTransactionBody::new(move |conn: &mut rusqlite::Connection| {
            let res = f(conn)?;
            res_tx.send(res);
            Ok(())
        });

        self.inner
            .writer
            .call(|reply| GkSqliteMsg::TransactionClosure { closure, reply })?;
        res_rx.wait().map_err(|_| GkSqliteErrorEnum::WriterDead)
    }

    pub fn begin_session(&self) -> Result<u64, GkSqliteErrorEnum> {
        self.inner
            .writer
            .call(|reply| GkSqliteMsg::BeginSession { reply })
    }

    pub fn session_execute(
        &self,
        session_id: u64,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let cmd = GkSqliteWriteCommand::Execute {
            sql: GkSqlText::from_copy(sql),
            params: params.into(),
        };
        self.inner.writer.call(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        })
    }

    pub fn session_execute_insert(
        &self,
        session_id: u64,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<i64, GkSqliteErrorEnum> {
        let outcome = self.session_execute(session_id, sql, params)?;
        Ok(outcome.last_insert_rowid)
    }

    pub fn session_execute_batch(
        &self,
        session_id: u64,
        sql: &str,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        let cmd = GkSqliteWriteCommand::ExecuteBatch {
            sql: GkSqlText::from_copy(sql),
        };
        self.inner.writer.call(|reply| GkSqliteMsg::SessionExecute {
            session_id,
            cmd,
            reply,
        })
    }

    pub fn session_query_map<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<Vec<T>, GkSqliteErrorEnum>
    where
        P: Into<GkSqliteParams> + Clone,
        F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into(),
        };
        let records = self.inner.writer.call(|reply| GkSqliteMsg::SessionQuery {
            session_id,
            cmd,
            reply,
        })?;
        self.map_records(records, f)
    }

    pub fn session_query_records(
        &self,
        session_id: u64,
        sql: &str,
        params: impl Into<GkSqliteParams>,
    ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
        let cmd = GkSqliteReadCommand::QueryAll {
            sql: GkSqlText::from_copy(sql),
            params: params.into(),
        };
        self.inner.writer.call(|reply| GkSqliteMsg::SessionQuery {
            session_id,
            cmd,
            reply,
        })
    }

    pub fn session_query_row<T, P, F>(
        &self,
        session_id: u64,
        sql: &str,
        params: P,
        f: F,
    ) -> Result<T, GkSqliteErrorEnum>
    where
        P: Into<GkSqliteParams> + Clone,
        F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
    {
        let cmd = GkSqliteReadCommand::QueryRow {
            sql: GkSqlText::from_copy(sql),
            params: params.into(),
        };
        let records = self.inner.writer.call(|reply| GkSqliteMsg::SessionQuery {
            session_id,
            cmd,
            reply,
        })?;
        self.map_first_record(records, f)
    }

    pub fn session_savepoint(
        &self,
        session_id: u64,
        action: GkSavepointAction,
    ) -> Result<(), GkSqliteErrorEnum> {
        self.inner
            .writer
            .call(|reply| GkSqliteMsg::SessionSavepoint {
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
        self.inner.writer.call(|reply| GkSqliteMsg::EndSession {
            session_id,
            commit,
            reply: Some(reply),
        })
    }

    pub fn set_autocommit_mode(&self, enabled: bool) -> Result<(), GkSqliteErrorEnum> {
        self.inner.writer.set_autocommit_mode(enabled)
    }

    pub fn checkpoint(&self) -> Result<(), GkSqliteErrorEnum> {
        self.inner.writer.checkpoint()
    }
}
