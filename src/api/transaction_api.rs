//! Transaction and savepoint guards, as rusqlite's `Transaction` and `Savepoint`.
//!
//! A guard is the calling thread's own transaction: `BEGIN` (or `SAVEPOINT`) sent by that thread, which its other
//! calls on the database join, as statements on a connection join its open transaction. Writes of other threads wait
//! for it. What the guard says and does is what SQLite answers, so it ends and fails as rusqlite's would. A guard
//! stays on its thread, as a `Transaction` does; async code uses `transaction_async`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::error;
use crate::helpers::constants;
use crate::{
    GkCompactStr, GkParams, GkSqliteDb, GkSqliteRowRecord, GkSqliteWriteOutcome,
    error::GkSqliteErrorEnum, helpers::text::GkDecimal, reply, sqlscan::push_quoted_identifier,
    writer::begin_sql,
};
use adaptif_gatotkaca_utils::gk_allow_blocking;
use rusqlite::{DropBehavior, Row, TransactionBehavior};
use std::marker::PhantomData;

// ============================================================================
// Shared Methods Definition
// ============================================================================

/// The statement methods of a guard: the database's own, which run in the thread's transaction.
macro_rules! guard_statements {
    () => {
        /// Runs a statement in the transaction, as rusqlite's `execute`.
        pub fn execute(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
            self.db.execute(sql, params)
        }

        /// Runs a batch of statements in the transaction, as rusqlite's `execute_batch`.
        pub fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
            self.db.execute_batch(sql)
        }

        /// Runs an `INSERT` of one row in the transaction and returns its rowid.
        pub fn execute_insert(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<i64, GkSqliteErrorEnum> {
            self.db.execute_insert(sql, params)
        }

        /// The first row of a query, inside the transaction, as rusqlite's `query_row`.
        pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
        where
            P: GkParams,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.query_row(sql, params, f)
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
            self.db.query_map(sql, params, f)
        }

        /// Every row of a query as values, inside the transaction.
        pub fn query_records(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteErrorEnum> {
            self.db.query_records(sql, params)
        }

        /// The one row of a query, inside the transaction, as rusqlite's `query_one`.
        pub fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteErrorEnum>
        where
            P: GkParams,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.query_one(sql, params, f)
        }

        /// What happens when the guard is dropped without being ended.
        pub fn drop_behavior(&self) -> DropBehavior {
            self.drop_behavior
        }

        /// Sets what happens when the guard is dropped without being ended. A drop cannot return an error: with
        /// `DropBehavior::Commit`, a commit that fails is only logged. Call `commit` (or `finish`) to learn whether
        /// the writes were kept.
        pub fn set_drop_behavior(&mut self, drop_behavior: DropBehavior) {
            self.drop_behavior = drop_behavior;
        }

        /// A savepoint inside this, as rusqlite's `savepoint`.
        pub fn savepoint(&mut self) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
            let depth = self.depth + 1;
            GkSavepoint::start(
                self.db,
                depth,
                [
                    constants::SAVEPOINT_NAME_PREFIX,
                    GkDecimal::from(depth).as_str(),
                ]
                .concat(),
                true,
            )
        }

        /// A savepoint of the given name inside this, as rusqlite's `savepoint_with_name`.
        pub fn savepoint_with_name(
            &mut self,
            name: &str,
        ) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
            GkSavepoint::start(self.db, self.depth + 1, name.into(), true)
        }

        /// Ends the guard by its drop behavior, and reports how that went, as rusqlite's `finish`.
        pub fn finish(mut self) -> Result<(), GkSqliteErrorEnum> {
            let ended = self.end(true);
            self.done = true;
            ended
        }
    };
}

/// Ends a guard that is dropped without being ended. Errors go to the log: `Drop` cannot return them.
fn on_drop(what: &str, end: impl FnOnce() -> Result<(), GkSqliteErrorEnum>) {
    // The end is waited for, also in a task that forbids blocking: a destructor that panicked there, during the unwind
    // of another panic, would abort the process.
    if let Err(e) = gk_allow_blocking(end) {
        log::error!("{what} could not be ended when dropped: {e}");
    }
}

impl GkSqliteDb {
    /// A statement that ends or marks a guard's transaction.
    fn control(&self, sql: &str) -> Result<(), GkSqliteErrorEnum> {
        self.execute(sql, ()).map(drop)
    }

    /// For a guard whose transaction its thread holds no more: there is nothing to undo, as for a `Transaction` on a
    /// connection back in autocommit. A `ROLLBACK` still goes, to say that a transaction rolled back for being idle
    /// is known of. Returns whether it was: the writer answers `Ok` to that, and with SQLite's "no transaction is
    /// active" for one that ended in SQL or was rolled back by SQLite.
    ///
    /// Only the guard the transaction belongs to calls this. A savepoint inside it must not: the thread would carry
    /// on in a transaction it no longer has, and what it wrote next would be committed on its own.
    fn lost_transaction_is_known(&self) -> bool {
        self.control(constants::ROLLBACK).is_ok()
    }
}

// ============================================================================
// Transaction Definition
// ============================================================================

/// An open transaction, as rusqlite's `Transaction`. Made by [`GkSqliteDb::unchecked_transaction`] or
/// [`GkSqliteDb::transaction_with_behavior`]; rolled back when dropped, unless its drop behavior says otherwise.
pub struct GkTransaction<'db> {
    db: &'db GkSqliteDb,
    /// Its nesting, always 0: savepoints in it are numbered from 1.
    depth: u32,
    drop_behavior: DropBehavior,
    /// Committed or rolled back: nothing is left to do when dropped.
    done: bool,
    /// The transaction is its thread's: the guard stays on it.
    _thread: PhantomData<*const ()>,
}

impl GkTransaction<'_> {
    guard_statements!();

    /// Commits the transaction, as rusqlite's `commit`.
    pub fn commit(mut self) -> Result<GkSqliteWriteOutcome, GkSqliteErrorEnum> {
        // BRANCH: failed, the guard is dropped as it is, and ends by its drop behavior
        let committed = self.db.execute(constants::COMMIT, ())?;
        self.done = true;
        Ok(committed)
    }

    /// Rolls the transaction back, as rusqlite's `rollback`.
    pub fn rollback(mut self) -> Result<(), GkSqliteErrorEnum> {
        self.db.control(constants::ROLLBACK)?;
        self.done = true;
        Ok(())
    }

    /// Ends the transaction by the guard's drop behavior; `finish` and a drop do the same.
    fn end(&mut self, _finishing: bool) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: ended already: by SQL, by SQLite, or for being idle
        if !self.db.in_transaction() {
            // BRANCH: rolled back for being idle, and it was to be committed: nothing of it was kept
            if self.db.lost_transaction_is_known() && self.drop_behavior == DropBehavior::Commit {
                return Err(GkSqliteErrorEnum::TransactionAborted);
            }
            return Ok(());
        }
        match self.drop_behavior {
            DropBehavior::Commit => self
                .db
                .control(constants::COMMIT)
                .or_else(|_| self.db.control(constants::ROLLBACK)),
            DropBehavior::Ignore => Ok(()),
            // A second panic while unwinding would abort the process.
            DropBehavior::Panic if !std::thread::panicking() => {
                std::panic::panic_any(error::TRANSACTION_DROPPED)
            }
            _ => self.db.control(constants::ROLLBACK),
        }
    }
}

impl Drop for GkTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            on_drop(constants::GUARD_TRANSACTION, || self.end(false));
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
    /// Its nesting: 1 for one opened in a transaction or on its own.
    depth: u32,
    drop_behavior: DropBehavior,
    /// Committed: nothing is left to do when dropped.
    done: bool,
    /// Opened with no transaction around it: it holds one, begun `IMMEDIATE`, which ends with it.
    outer: bool,
    /// The savepoint is its thread's: the guard stays on it.
    _thread: PhantomData<*const ()>,
}

impl<'a> GkSavepoint<'a> {
    /// `nested`: asked of a guard, not of the database.
    fn start(
        db: &'a GkSqliteDb,
        depth: u32,
        name: GkCompactStr,
        nested: bool,
    ) -> Result<Self, GkSqliteErrorEnum> {
        // A savepoint alone would take the write lock only when it first writes, and could be refused it then.
        let outer = !db.in_transaction();
        if outer {
            // BRANCH: the guard's transaction is gone. Rolled back for being idle, the thread has yet to be told, and
            // a `BEGIN` would take that as said and start anew, to commit what follows without what came before. A
            // `SAVEPOINT` is refused (`TransactionAborted`) until the thread has been told. Ended otherwise, it opens
            // a transaction that its release ends again: the savepoint is then one on its own, as on a connection.
            if nested {
                db.control(&named(constants::SAVEPOINT_PREFIX, &name))?;
                db.control(&named(constants::RELEASE_PREFIX, &name))?;
            }
            db.control(constants::SQL_BEGIN_IMMEDIATE)?;
        }
        if let Err(e) = db.control(&named(constants::SAVEPOINT_PREFIX, &name)) {
            if outer {
                let _ = db.control(constants::ROLLBACK);
            }
            return Err(e);
        }
        Ok(Self {
            name,
            db,
            depth,
            drop_behavior: DropBehavior::Rollback,
            done: false,
            outer,
            _thread: PhantomData,
        })
    }

    guard_statements!();

    /// The savepoint's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Keeps what was done since the savepoint and releases it, as rusqlite's `commit`. On its own, that commits.
    pub fn commit(mut self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: failed, the guard is dropped as it is, and ends by its drop behavior
        self.release()?;
        self.done = true;
        Ok(())
    }

    /// Undoes what was done since the savepoint, which stays open, as rusqlite's `rollback`.
    pub fn rollback(&mut self) -> Result<(), GkSqliteErrorEnum> {
        self.db
            .control(&named(constants::ROLLBACK_TO_PREFIX, &self.name))
    }

    fn release(&self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: the transaction is gone: said at once, not after whatever another caller holds by now
        if !self.db.in_transaction() {
            return Err(self.gone());
        }
        self.db
            .control(&named(constants::RELEASE_PREFIX, &self.name))?;
        // BRANCH: a `COMMIT` that fails (a deferred foreign key) leaves the transaction open with the savepoint
        // released already, where nothing of this guard's could undo it. On a connection the `RELEASE` itself is the
        // commit, fails, and leaves the savepoint to be rolled back: so the whole of this transaction goes, here.
        if self.outer
            && let Err(e) = self.db.control(constants::COMMIT)
        {
            if self.db.in_transaction() {
                let _ = self.db.control(constants::ROLLBACK);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Undoes and releases, stopping at the first error: a release after a failed `ROLLBACK TO` would keep what it was
    /// asked to undo.
    fn undo(&mut self) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: the transaction is this savepoint's: the whole of it goes. In one message, which stops at the first
        // error: with the savepoint gone (its transaction ended in SQL), what is open now is not this guard's, and
        // stays, as a dropped `Savepoint` leaves it.
        if self.outer {
            let mut sql = named(constants::ROLLBACK_TO_PREFIX, &self.name);
            sql.push_str(constants::THEN_ROLLBACK);
            return self.db.execute_batch(&sql).map(drop);
        }
        self.rollback()?;
        self.release()
    }

    /// Why the savepoint cannot be used once its transaction is gone: SQLite's answer about a savepoint it does not
    /// have, or, for the guard the transaction belonged to, that it was rolled back for being idle (which is then
    /// known of). A savepoint inside another guard's transaction leaves that to the other guard.
    fn gone(&self) -> GkSqliteErrorEnum {
        if self.outer && self.db.lost_transaction_is_known() {
            return GkSqliteErrorEnum::TransactionAborted;
        }
        no_savepoint(&self.name)
    }

    /// Ends the savepoint by the guard's drop behavior. `finishing`: `finish` asked, and hears of a savepoint that is
    /// gone with its transaction, as rusqlite's does; a drop only of writes that were to be kept and are lost.
    fn end(&mut self, finishing: bool) -> Result<(), GkSqliteErrorEnum> {
        // BRANCH: its transaction is gone, and it with it. (A statement about a savepoint would wait behind whatever
        // another caller holds by now, to be told there is none.)
        if !self.db.in_transaction() {
            let gone = self.gone();
            let lost = matches!(gone, GkSqliteErrorEnum::TransactionAborted);
            return match self.drop_behavior {
                DropBehavior::Commit if lost => Err(gone),
                DropBehavior::Commit | DropBehavior::Rollback if finishing => Err(gone),
                _ => Ok(()),
            };
        }
        match self.drop_behavior {
            // A release that failed and took the transaction with it (above) has undone it already.
            DropBehavior::Commit => self.release().or_else(|e| {
                if self.db.in_transaction() {
                    self.undo()
                } else if self.outer {
                    Ok(())
                } else {
                    Err(e)
                }
            }),
            DropBehavior::Ignore => Ok(()),
            DropBehavior::Panic if !std::thread::panicking() => {
                std::panic::panic_any(error::SAVEPOINT_DROPPED)
            }
            _ => self.undo(),
        }
    }
}

impl Drop for GkSavepoint<'_> {
    fn drop(&mut self) {
        if !self.done {
            on_drop(constants::GUARD_SAVEPOINT, || self.end(false));
        }
    }
}

/// SQLite's own answer about a savepoint it does not have.
fn no_savepoint(name: &str) -> GkSqliteErrorEnum {
    GkSqliteErrorEnum::from(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some([error::NO_SUCH_SAVEPOINT_PREFIX, name].concat()),
    ))
}

/// `verb` and the savepoint's name, quoted.
fn named(verb: &str, name: &str) -> String {
    let mut sql = String::with_capacity(verb.len() + name.len() + 2);
    sql.push_str(verb);
    push_quoted_identifier(&mut sql, name);
    sql
}

// ============================================================================
// Constructors Definition
// ============================================================================

impl GkSqliteDb {
    /// A transaction guard, as rusqlite's `unchecked_transaction`, which asks for `BEGIN DEFERRED`. The write lock is
    /// taken at once all the same (`BEGIN IMMEDIATE`), so that no caller is handed `SQLITE_BUSY` later.
    pub fn unchecked_transaction(&self) -> Result<GkTransaction<'_>, GkSqliteErrorEnum> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    /// A transaction guard that starts with the `BEGIN` of `behavior`, as rusqlite's `transaction_with_behavior`. It
    /// fails, as there, when the calling thread is in a transaction already.
    pub fn transaction_with_behavior(
        &self,
        behavior: TransactionBehavior,
    ) -> Result<GkTransaction<'_>, GkSqliteErrorEnum> {
        // Before anything is sent: a transaction begun for a caller that panics in the wait would be nobody's to end.
        reply::refuse_if_blocking_forbidden(
            constants::CALL_TRANSACTION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.control(begin_sql(behavior))?;
        Ok(GkTransaction {
            db: self,
            depth: 0,
            drop_behavior: DropBehavior::Rollback,
            done: false,
            _thread: PhantomData,
        })
    }

    /// A savepoint of its own, as rusqlite's `Connection::savepoint`: a transaction that ends with it, or a savepoint
    /// in the transaction the calling thread holds.
    pub fn savepoint(&self) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
        self.savepoint_with_name(constants::SAVEPOINT_NAME_FIRST)
    }

    /// [`savepoint`](Self::savepoint) with a name, as rusqlite's `savepoint_with_name`.
    pub fn savepoint_with_name(&self, name: &str) -> Result<GkSavepoint<'_>, GkSqliteErrorEnum> {
        reply::refuse_if_blocking_forbidden(
            constants::CALL_SAVEPOINT,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        GkSavepoint::start(self, 1, name.into(), false)
    }
}
