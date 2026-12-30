//! Where a call runs: on this thread's reader or on the writer. How each is reached, and how a statement is told to be one
//! for the reader (`router.rs` reads the SQL; this asks it, and SQLite, on behalf of a database).

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::error;
use crate::helpers::connection::is_sql_error;
use crate::{queue, reader, router};

// ============================================================================
// Reader And Caller Definition
// ============================================================================

impl GkSqliteDb {
    /// Runs `f` on this thread's read-only connection for this database.
    #[inline]
    pub(crate) fn with_reader<F, R>(&self, f: F) -> Result<R, GkSqliteError>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<R, GkSqliteError>,
    {
        self.with_reader_mut(|conn| f(conn))
    }

    /// [`with_reader`](Self::with_reader), for what takes the connection mutably.
    #[inline]
    pub(crate) fn with_reader_mut<F, R>(&self, f: F) -> Result<R, GkSqliteError>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteError>,
    {
        self.on_reader(true, f)
    }

    /// Runs `f` on this thread's reader. `running`: `f` runs a read, and is not only asking whether the reader can
    /// prepare a statement (which fails every time for a table only the writer has).
    #[inline]
    pub(crate) fn on_reader<F, R>(&self, running: bool, f: F) -> Result<R, GkSqliteError>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteError>,
    {
        let target = GkReaderTarget {
            path: &self.path,
            options: &self.reader_options,
            setup: &self.setup,
            registry: &self.slots,
            id: self.id,
        };
        if running {
            self.tell_owed()?;
        }
        // A thread that reads but no longer writes gives back the sender slabs of databases that dropped.
        queue::sweep_thread_senders();
        let mut created = false;
        let result = GkSqliteReader::with_setup(&target, &mut created, |conn| {
            let result = f(conn);
            // BRANCH: the reader could not run it, and the writer has a schema of its own. A statement prepared while
            // its table was the database's, and is the writer's alone now, fails when it is stepped: forgotten here,
            // so that the next look at the text (`reader_prepares`) prepares it anew and sends it to the writer.
            if running
                && matches!(&result, Err(e) if e.sqlite_error().is_some_and(is_sql_error))
                && self.writer.has_private_schema()
            {
                conn.flush_prepared_statement_cache();
            }
            result
        });
        self.slot_made(created);
        result
    }

    /// `Err`: something failed earlier with no call to return it, and this call does. For the start of every call of the
    /// application's, before it does anything: what it would have done has not happened.
    #[inline]
    pub(crate) fn tell_owed(&self) -> Result<(), GkSqliteError> {
        // BRANCH: nearly always
        if !self.writer.errors.any_owed() {
            return Ok(());
        }
        match self.writer.errors.owed_to(GkCallerId::current().raw()) {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// [`tell_owed`](Self::tell_owed) before `sql`. Not before a `ROLLBACK`: nobody expects one to fail, and one that did
    /// not run would leave its transaction holding the writer. The next call tells it.
    #[inline]
    pub(crate) fn tell_owed_before(&self, sql: &str) -> Result<(), GkSqliteError> {
        if self.writer.errors.any_owed()
            && router::transaction_verb(sql) != Some(GkTxnVerb::Rollback)
        {
            return self.tell_owed();
        }
        Ok(())
    }

    /// Refuses a call that waits for the writer from a row callback of this thread, on a database that is not in WAL:
    /// there the writer's commit waits for the callback's own read to end, and the call for the commit, until
    /// `busy_timeout` has passed. Said at once instead.
    #[inline]
    pub(crate) fn refuse_in_callback_without_wal(&self) -> Result<(), GkSqliteError> {
        if !self.writer.is_wal() && reader::in_row_callback(self.id) {
            return Err(GkSqliteError::invalid(error::WRITE_IN_ROW_CALLBACK));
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
    pub(crate) fn slot_made(&self, created: bool) {
        if created && self.slots.closed() > 0 && !self.writer.prune_threads() {
            // SAFETY: the writer takes no more messages, and `close_all` runs only from `Drop`, which has the database
            // to itself.
            unsafe { self.slots.prune_orphaned() };
        }
    }
}

// ============================================================================
// Classification Definition
// ============================================================================

impl GkSqliteDb {
    /// Read-only classification of one statement. A thread-local cache answers repeats without
    /// borrowing the reader connection or calling into SQLite.
    #[inline]
    pub(crate) fn classify_statement(&self, sql: &str) -> Result<bool, GkSqliteError> {
        self.classify_noting(sql, &mut true)
    }

    /// [`classify_statement`](Self::classify_statement) for a call that returns no rows (`execute`). When this
    /// thread's reader could not be had to ask (a row callback of this thread holds it, it could not be opened or set
    /// up), the writer takes the statement: a write needs no reader, and one that only reads is answered there as a
    /// reader would answer it. An error of the statement's own (it does not prepare) stays its error.
    ///
    /// `None`: the reader could not be had, and nothing is known of the statement.
    pub(crate) fn classify_for_execute(&self, sql: &str) -> Result<Option<bool>, GkSqliteError> {
        let mut had = true;
        match self.classify_noting(sql, &mut had) {
            Err(_) if !had => Ok(None),
            classified => classified.map(Some),
        }
    }

    /// [`classify_statement`](Self::classify_statement); `had` is set to `false` when the reader could not be had.
    fn classify_noting(&self, sql: &str, had: &mut bool) -> Result<bool, GkSqliteError> {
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
            return Err(GkSqliteErrorCode::TRANSACTION_ABORTED.error());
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
        self.on_reader_or_writer(sql, had, |conn| router::ask_sqlite(conn, sql))
    }

    /// Leaving WAL needs every other connection closed, and this thread's reader is the one that can be.
    pub(crate) fn make_way_for(&self, sql: &str) {
        if router::may_change_journal_mode(sql) {
            GkSqliteReader::close_thread_reader(self.id);
        }
    }

    /// Asks this thread's reader whether SQL is read-only. When it cannot prepare it but the writer connection has
    /// attached databases or temporary objects, or the SQL may write, it goes to the writer, which can tell.
    /// A reader that could not be had has refused no statement: its error stays.
    fn on_reader_or_writer(
        &self,
        sql: &str,
        had: &mut bool,
        classify: impl FnOnce(&rusqlite::Connection) -> Result<bool, GkSqliteError>,
    ) -> Result<bool, GkSqliteError> {
        let mut asked = false;
        let answer = self.on_reader(false, |conn| {
            asked = true;
            classify(conn)
        });
        *had = asked;
        match answer {
            Err(e)
                if e.sqlite_error().is_some()
                    && (self.writer.has_private_schema()
                        || (asked && router::may_write_rows(sql))) =>
            {
                Ok(false)
            }
            // BRANCH: the thread is exiting and its reader is gone (a thread-local destructor): the writer runs the
            // statement, whatever it is, instead of a write being refused for want of a reader to ask
            Err(e) if e.error_code() == GkSqliteErrorCode::PANIC_THREAD_EXITING => Ok(false),
            result => result,
        }
    }

    /// Whether this thread's reader can prepare a statement known to be read-only. When it cannot, the statement goes
    /// to the writer, which has the attached databases and temporary objects the reader lacks, or reports the error.
    /// The statement stays in the reader's cache for the read that follows.
    fn reader_prepares(&self, sql: &str, had: &mut bool) -> Result<bool, GkSqliteError> {
        let mut asked = false;
        let prepared = self.on_reader(false, |conn| {
            asked = true;
            Ok(conn.prepare_cached(sql).map(drop)?)
        });
        *had = asked;
        match prepared {
            Ok(()) => Ok(true),
            Err(e) if e.sqlite_error().is_some() => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Read-only classification of a batch, for one that is not the writer's by its text. With a schema of the
    /// writer's own, what an earlier look remembered is not trusted: the batch may name a table only the writer has
    /// now.
    /// `None`: the reader could not be had, and nothing is known of the batch.
    pub(crate) fn classify_batch(&self, sql: &str) -> Result<Option<bool>, GkSqliteError> {
        let private_schema = self.writer.has_private_schema();
        let mut had = true;
        let classified = self.on_reader_or_writer(sql, &mut had, |conn| {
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
}

// ============================================================================
// Reads Without Rows Definition
// ============================================================================

impl GkSqliteDb {
    /// `execute` of a read-only statement: it runs on this thread's reader and changes no rows.
    pub(crate) fn execute_on_reader(
        &self,
        sql: &str,
        params: &GkSqliteParams,
    ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
        self.with_reader(|conn| {
            let mut stmt = conn.prepare_cached(sql)?;
            let bound = params.bound_to(&stmt)?;
            stmt.execute(bound)?;
            Ok(self.read_only_outcome())
        })
    }

    /// The outcome of a read-only statement or batch run on a reader: no row changed, as of the last commit.
    pub(crate) fn read_only_outcome(&self) -> GkSqliteWriteOutcome {
        GkSqliteWriteOutcome {
            rows: 0,
            seq: self.last_committed(),
            last_insert_rowid: 0,
        }
    }
}
