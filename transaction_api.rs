//! Transaction and savepoint guards, as rusqlite's `Transaction` and `Savepoint`: an open transaction that the guard's
//! methods write and read in, ended by `commit`, `rollback` or `finish`, or by its drop behavior when dropped.
//!
//! A guard is a session (see `begin_session`): it holds the writer until it ends, every write of other threads waits
//! for it, and the writer rolls it back after `idle_transaction_timeout` unused. Its methods may be called from any
//! thread that has the guard; reads through it run on the writer and see its uncommitted writes.

// ============================================================================
// Import Definition
// ============================================================================

use crate::{
    GkCompactStr, GkParams, GkSavepointAction, GkSqliteDb, GkSqliteRowRecord, GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum,
};
use adaptif_gatotkaca_utils::gk_allow_blocking;
use rusqlite::{DropBehavior, Row, TransactionBehavior};

// ============================================================================
// Shared Methods Definition
// ============================================================================

/// The statement methods of a guard, which run in its session.
macro_rules! session_statements {
    () => {
        /// Runs a statement in the transaction, as rusqlite's `execute`.
        pub fn execute(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
            self.db.session_execute(self.session, sql, params)
        }

        /// Runs a batch of statements in the transaction, as rusqlite's `execute_batch`.
        pub fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
            self.db.session_execute_batch(self.session, sql)
        }

        /// Runs an `INSERT` of one row in the transaction and returns its rowid.
        pub fn execute_insert(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<i64, GkSqliteErrorEnum> {
            self.db.session_execute_insert(self.session, sql, params)
        }

        /// The first row of a query, inside the transaction, as rusqlite's `query_row`.
        pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
        where
            P: GkParams,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.session_query_row(self.session, sql, params, f)
        }

        /// Every row of a query, inside the transaction.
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
            self.db.session_query_map(self.session, sql, params, f)
        }

        /// Every row of a query as values, inside the transaction.
        pub fn query_records(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
            self.db.session_query_records(self.session, sql, params)
        }

        /// The one row of a query, inside the transaction, as rusqlite's `query_one`.
        pub fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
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
            value.ok_or(GkSqliteErrorEnum::SqliteError(
                rusqlite::Error::QueryReturnedNoRows,
            ))
        }

        /// The session the guard runs in.
        pub fn session_id(&self) -> u64 {
            self.session
        }

        /// What happens when the guard is dropped without being ended.
        pub fn drop_behavior(&self) -> DropBehavior {
            self.drop_behavior
        }

        /// Sets what happens when the guard is dropped without being ended. A drop cannot return an error: with
        /// `DropBehavior::Commit`, a commit that fails is only logged, and its writes are lost unseen. Call `commit`
        /// (or `finish`) to learn whether they were kept.
        pub fn set_drop_behavior(&mut self, drop_behavior: DropBehavior) {
            self.drop_behavior = drop_behavior;
        }

        /// A savepoint inside this, as rusqlite's `savepoint`.
        pub fn savepoint(&mut self) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
            let name = format!("_gk_sp_{}", self.depth + 1);
            GkSavepoint::start(self.db, self.session, self.depth + 1, name.into(), false)
        }

        /// A savepoint of the given name inside this, as rusqlite's `savepoint_with_name`.
        pub fn savepoint_with_name(
            &mut self,
            name: &str,
        ) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
            GkSavepoint::start(self.db, self.session, self.depth + 1, name.into(), false)
        }
    };
}

/// Ends a guard that is dropped without being ended, by its drop behavior. Errors go to the log: `Drop` cannot return
/// them.
fn on_drop(
    behavior: DropBehavior,
    end: impl FnOnce(bool) -> Result<(), GkSqliteErrorEnum>,
    what: &str,
) {
    // The end is waited for, also in a task that forbids blocking: a destructor that panicked there, during the unwind
    // of another panic, would abort the process.
    let result = gk_allow_blocking(|| match behavior {
        DropBehavior::Commit => end(true),
        DropBehavior::Ignore => Ok(()),
        DropBehavior::Panic => {
            // Rolled back first: a session left open would hold up every writer of the database.
            let ended = end(false);
            // A second panic while unwinding would abort the process.
            if !std::thread::panicking() {
                panic!("{what} dropped unexpectedly");
            }
            ended
        }
        // `Rollback`, and any later kind, the safe way.
        _ => end(false),
    });
    if let Err(e) = result {
        log::error!("{what} could not be ended when dropped: {e}");
    }
}

// ============================================================================
// Transaction Definition
// ============================================================================

/// An open transaction, as rusqlite's `Transaction`. Made by [`GkSqliteDb::unchecked_transaction`] or
/// [`GkSqliteDb::transaction_with_behavior`]; rolled back when dropped, unless its drop behavior says otherwise.
pub struct GkTransaction<'db> {
    db: &'db GkSqliteDb,
    session: u64,
    /// Its nesting, always 0: savepoints in it are numbered from 1.
    depth: u32,
    drop_behavior: DropBehavior,
    /// Committed, rolled back or finished: nothing is left to do when dropped.
    done: bool,
}

impl GkTransaction<'_> {
    session_statements!();

    /// Commits the transaction, as rusqlite's `commit`.
    pub fn commit(mut self) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        self.done = true;
        self.db.end_session(self.session, true)
    }

    /// Rolls the transaction back, as rusqlite's `rollback`.
    pub fn rollback(mut self) -> Result<(), GkSqliteErrorEnum> {
        self.done = true;
        self.db.end_session(self.session, false).map(drop)
    }

    /// Ends the transaction by its drop behavior, and reports how that went, as rusqlite's `finish`.
    pub fn finish(mut self) -> Result<(), GkSqliteErrorEnum> {
        self.done = true;
        match self.drop_behavior {
            DropBehavior::Commit => self.db.end_session(self.session, true).map(drop),
            DropBehavior::Ignore => Ok(()),
            DropBehavior::Panic => {
                // Rolled back first: a session left open would hold up every writer of the database.
                let _ = self.db.end_session(self.session, false);
                panic!("the transaction was finished with DropBehavior::Panic")
            }
            _ => self.db.end_session(self.session, false).map(drop),
        }
    }
}

impl Drop for GkTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            let (db, session) = (self.db, self.session);
            on_drop(
                self.drop_behavior,
                |commit| db.end_session(session, commit).map(drop),
                "a transaction",
            );
        }
    }
}

// ============================================================================
// Savepoint Definition
// ============================================================================

/// An open savepoint, as rusqlite's `Savepoint`: inside a transaction guard, or on its own as a transaction of its own.
/// Rolled back and released when dropped, unless its drop behavior says otherwise.
pub struct GkSavepoint<'a> {
    name: GkCompactStr,
    db: &'a GkSqliteDb,
    session: u64,
    /// Its nesting: 1 for one opened in a transaction or on its own.
    depth: u32,
    drop_behavior: DropBehavior,
    /// Made on its own: it holds its session, and ends it when it ends.
    owns_session: bool,
    /// Committed or finished: nothing is left to do when dropped.
    done: bool,
}

impl<'a> GkSavepoint<'a> {
    fn start(
        db: &'a GkSqliteDb,
        session: u64,
        depth: u32,
        name: GkCompactStr,
        owns_session: bool,
    ) -> Result<Self, GkSqliteErrorEnum> {
        let opened = db.session_savepoint(session, GkSavepointAction::Savepoint(name.clone()));
        // BRANCH: a savepoint of its own that could not open leaves no session behind
        if let Err(e) = opened {
            if owns_session {
                let _ = db.end_session(session, false);
            }
            return Err(e);
        }
        Ok(Self {
            name,
            db,
            session,
            depth,
            drop_behavior: DropBehavior::Rollback,
            owns_session,
            done: false,
        })
    }

    session_statements!();

    /// The savepoint's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Keeps what was done since the savepoint and releases it, as rusqlite's `commit`. On its own, that commits.
    pub fn commit(mut self) -> Result<(), GkSqliteErrorEnum> {
        self.done = true;
        self.release()
    }

    /// Undoes what was done since the savepoint, which stays open, as rusqlite's `rollback`.
    pub fn rollback(&mut self) -> Result<(), GkSqliteErrorEnum> {
        self.db.session_savepoint(
            self.session,
            GkSavepointAction::RollbackTo(self.name.clone()),
        )
    }

    /// Ends the savepoint by its drop behavior, and reports how that went, as rusqlite's `finish`.
    pub fn finish(mut self) -> Result<(), GkSqliteErrorEnum> {
        self.done = true;
        self.end(self.drop_behavior)
    }

    fn end(&mut self, behavior: DropBehavior) -> Result<(), GkSqliteErrorEnum> {
        match behavior {
            DropBehavior::Commit => self.release(),
            DropBehavior::Ignore => Ok(()),
            DropBehavior::Panic => {
                // Rolled back first: a session left open would hold up every writer of the database.
                let _ = self.undo();
                panic!("the savepoint was finished with DropBehavior::Panic")
            }
            _ => self.undo(),
        }
    }

    /// Undoes what was done since the savepoint and ends it. On its own, that rolls its transaction back, the one
    /// statement that cannot keep anything. Inside a transaction it stops at the first error, as rusqlite does: a
    /// release after a failed `ROLLBACK TO` would keep what it was asked to undo.
    fn undo(&mut self) -> Result<(), GkSqliteErrorEnum> {
        if self.owns_session {
            return self.db.end_session(self.session, false).map(drop);
        }
        let undone = self.rollback().and_then(|()| self.release());
        // BRANCH: what was to be undone may still be there, and a drop could not say so: the whole transaction goes,
        // and its next call fails with `TransactionAborted`
        if undone.is_err() {
            self.db.abandon_session(self.session);
        }
        undone
    }

    /// Releases the savepoint, and ends its session when it holds one.
    fn release(&self) -> Result<(), GkSqliteErrorEnum> {
        let released = self
            .db
            .session_savepoint(self.session, GkSavepointAction::Release(self.name.clone()));
        if !self.owns_session {
            return released;
        }
        // Committed when released; rolled back if the release failed.
        let ended = self
            .db
            .end_session(self.session, released.is_ok())
            .map(drop);
        released.and(ended)
    }
}

impl Drop for GkSavepoint<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        // BRANCH: the program is unwinding: roll back, as rusqlite does, rather than panic again
        let behavior =
            if matches!(self.drop_behavior, DropBehavior::Panic) && std::thread::panicking() {
                DropBehavior::Rollback
            } else {
                self.drop_behavior
            };
        on_drop(
            behavior,
            |commit| {
                self.end(if commit {
                    DropBehavior::Commit
                } else {
                    DropBehavior::Rollback
                })
            },
            "a savepoint",
        );
    }
}

// ============================================================================
// Constructors Definition
// ============================================================================

impl GkSqliteDb {
    /// A transaction guard, as rusqlite's `unchecked_transaction`: `BEGIN DEFERRED`, rusqlite's default. It may be
    /// used from any thread, and does not stop the calling thread from writing outside it (those writes wait for it).
    pub fn unchecked_transaction(&self) -> Result<GkTransaction<'_>, GkSqliteErrorEnum> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    /// A transaction guard that starts with the `BEGIN` of `behavior`, as rusqlite's `transaction_with_behavior`. The
    /// writer is the only connection that writes, so the kinds differ only in when its write lock is taken.
    pub fn transaction_with_behavior(
        &self,
        behavior: TransactionBehavior,
    ) -> Result<GkTransaction<'_>, GkSqliteErrorEnum> {
        let session = self.begin_session_with_behavior(behavior)?;
        Ok(GkTransaction {
            db: self,
            session,
            depth: 0,
            drop_behavior: DropBehavior::Rollback,
            done: false,
        })
    }

    /// A savepoint of its own, as rusqlite's `Connection::savepoint`: a transaction that ends with it.
    pub fn savepoint(&self) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
        self.savepoint_with_name("_gk_sp_1")
    }

    /// [`savepoint`](Self::savepoint) with a name, as rusqlite's `savepoint_with_name`.
    pub fn savepoint_with_name(&self, name: &str) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
        let session = self.begin_session_with_behavior(TransactionBehavior::Deferred)?;
        GkSavepoint::start(self, session, 1, name.into(), true)
    }
}
