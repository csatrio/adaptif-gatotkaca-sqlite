//! Transaction and savepoint guards, as rusqlite's `Transaction` and `Savepoint`.
//!
//! A guard is the calling thread's own transaction: `BEGIN` (or `SAVEPOINT`) sent by that thread, which its other
//! calls on the database join, as statements on a connection join its open transaction. Writes of other threads wait
//! for it. What the guard says and does is what SQLite answers, so it ends and fails as rusqlite's would. A guard
//! stays on its thread, as a `Transaction` does; async code uses `transaction_async`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::constants;
use crate::contracts::*;
use crate::error;
use crate::helpers::{
    blocking::refuse_if_blocking_forbidden,
    sql::{begin_sql, savepoint_sql},
};
use crate::reply::GkStackSlot;
use adaptif_gatotkaca_utils::gk_allow_blocking;
use rusqlite::{DropBehavior, Row, TransactionBehavior};
use std::marker::PhantomData;

// ============================================================================
// Shared Methods Definition
// ============================================================================

/// The statement methods of a guard: the database's own, which run in the thread's transaction.
macro_rules! guard_statements {
    () => {
        fn execute(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
            self.db.execute(sql, params)
        }

        fn execute_batch(&self, sql: &str) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
            self.db.execute_batch(sql)
        }

        fn execute_insert(&self, sql: &str, params: impl GkParams) -> Result<i64, GkSqliteError> {
            self.db.execute_insert(sql, params)
        }

        fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteError>
        where
            P: GkParams,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.query_row(sql, params, f)
        }

        fn query_map<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<Vec<T>, GkSqliteError>
        where
            P: GkParams,
            F: FnMut(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.query_map(sql, params, f)
        }

        fn query_records(
            &self,
            sql: &str,
            params: impl GkParams,
        ) -> Result<Vec<GkSqliteRowRecord>, GkSqliteError> {
            self.db.query_records(sql, params)
        }

        fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, GkSqliteError>
        where
            P: GkParams,
            F: FnOnce(&Row<'_>) -> rusqlite::Result<T>,
        {
            self.db.query_one(sql, params, f)
        }
    };
}

macro_rules! guard_ends {
    () => {
        type Savepoint<'guard>
            = GkSavepoint<'guard>
        where
            Self: 'guard;

        fn drop_behavior(&self) -> DropBehavior {
            self.drop_behavior
        }

        fn set_drop_behavior(&mut self, drop_behavior: DropBehavior) {
            self.drop_behavior = drop_behavior;
        }

        fn savepoint(&mut self) -> Result<GkSavepoint<'_>, GkSqliteError> {
            self.db.tell_owed()?;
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

        fn savepoint_with_name(&mut self, name: &str) -> Result<GkSavepoint<'_>, GkSqliteError> {
            self.db.tell_owed()?;
            GkSavepoint::start(self.db, self.depth + 1, name.into(), true)
        }

        fn finish(mut self) -> Result<(), GkSqliteError> {
            // Said also of a commit that is refused because of an earlier failure: rolled back, below.
            let owed = match self.drop_behavior {
                DropBehavior::Commit => self.may_commit(),
                _ => Ok(()),
            };
            let ended = self.end();
            self.done = true;
            owed.and(ended)
        }
    };
}

/// Ends a guard that is dropped without being ended. `Drop` cannot return a failure: this thread's next call does, as
/// `failed`.
fn on_drop(
    db: &GkSqliteDb,
    failed: GkSqliteErrorCode,
    end: impl FnOnce() -> Result<(), GkSqliteError>,
) {
    // The end is waited for, also in a task that forbids blocking: a destructor that panicked there, during the unwind
    // of another panic, would abort the process.
    match gk_allow_blocking(end) {
        // BRANCH: the savepoint is gone, released or undone in SQL by the application: there was nothing to end
        Err(e) if e.is_no_savepoint() => {}
        Err(e) => db
            .background_errors()
            .report(GkCallerId::current().raw(), failed, e.into()),
        Ok(()) => {}
    }
}

impl GkSqliteDb {
    /// A statement that ends or marks a guard's transaction.
    fn control(&self, sql: &str) -> Result<(), GkSqliteError> {
        self.execute_now(sql, ()).map(drop)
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

impl GkTransaction<'_> {
    /// Before a commit: `Err`, something of this thread's failed earlier without being told (a savepoint inside this that
    /// could not be undone, say), and what this would commit is not what the thread believes. Then it is rolled back.
    fn may_commit(&mut self) -> Result<(), GkSqliteError> {
        never_commit_after(&mut self.drop_behavior, self.db.tell_owed())
    }

    /// Ends the transaction by the guard's drop behavior. A commit that is refused is rolled back, and is an error:
    /// rusqlite's `finish` answers `Ok`, with the writes lost.
    fn end(&mut self) -> Result<(), GkSqliteError> {
        // BRANCH: ended already: by SQL, by SQLite, or for being idle
        if !self.db.in_transaction() {
            // BRANCH: rolled back for being idle, and it was to be committed: nothing of it was kept
            if self.db.lost_transaction_is_known() && self.drop_behavior == DropBehavior::Commit {
                return Err(GkSqliteErrorCode::TRANSACTION_ABORTED.error());
            }
            return Ok(());
        }
        match self.drop_behavior {
            DropBehavior::Commit => self.db.control(constants::COMMIT).or_else(|e| {
                self.db.control(constants::ROLLBACK)?;
                Err(e)
            }),
            DropBehavior::Ignore => Ok(()),
            // A second panic while unwinding would abort the process.
            DropBehavior::Panic if !std::thread::panicking() => {
                std::panic::panic_any(error::TRANSACTION_DROPPED)
            }
            _ => self.db.control(constants::ROLLBACK),
        }
    }
}

impl GkStatements for GkTransaction<'_> {
    guard_statements!();
}

impl GkGuard for GkTransaction<'_> {
    guard_ends!();
}

impl GkTransactionGuard for GkTransaction<'_> {
    fn commit(mut self) -> Result<GkSqliteWriteOutcome, GkSqliteError> {
        self.may_commit()?;
        // BRANCH: failed, the guard is dropped as it is, and ends by its drop behavior
        let committed = self.db.execute_now(constants::COMMIT, ());
        self.done = committed.is_ok();
        never_commit_after(&mut self.drop_behavior, committed)
    }

    fn rollback(mut self) -> Result<(), GkSqliteError> {
        self.db.control(constants::ROLLBACK)?;
        self.done = true;
        Ok(())
    }
}

impl Drop for GkTransaction<'_> {
    fn drop(&mut self) {
        if !self.done {
            on_drop(self.db, GkSqliteErrorCode::TRANSACTION_NOT_ENDED, || {
                self.end()
            });
        }
    }
}

// ============================================================================
// Savepoint Definition
// ============================================================================

impl<'a> GkSavepoint<'a> {
    /// `nested`: asked of a guard, not of the database.
    fn start(
        db: &'a GkSqliteDb,
        depth: u32,
        name: GkCompactStr,
        nested: bool,
    ) -> Result<Self, GkSqliteError> {
        // A savepoint alone would take the write lock only when it first writes, and could be refused it then.
        let outer = !db.in_transaction();
        if outer {
            // BRANCH: the guard's transaction is gone. Rolled back for being idle, the thread has yet to be told, and
            // a `BEGIN` would take that as said and start anew, to commit what follows without what came before. A
            // `SAVEPOINT` is refused (`TRANSACTION_ABORTED`) until the thread has been told. Ended otherwise, it opens
            // a transaction that its release ends again: the savepoint is then one on its own, as on a connection.
            if nested {
                db.control(&savepoint_sql(constants::SAVEPOINT_PREFIX, &name))?;
                db.control(&savepoint_sql(constants::RELEASE_PREFIX, &name))?;
            }
            db.control(constants::SQL_BEGIN_IMMEDIATE)?;
        }
        if let Err(e) = db.control(&savepoint_sql(constants::SAVEPOINT_PREFIX, &name)) {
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

    fn release(&self) -> Result<(), GkSqliteError> {
        // BRANCH: the transaction is gone: said at once, not after whatever another caller holds by now
        if !self.db.in_transaction() {
            return Err(self.gone());
        }
        self.db
            .control(&savepoint_sql(constants::RELEASE_PREFIX, &self.name))?;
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
    fn undo(&mut self) -> Result<(), GkSqliteError> {
        // BRANCH: the transaction is this savepoint's: the whole of it goes. In one message, which stops at the first
        // error: with the savepoint gone (its transaction ended in SQL), what is open now is not this guard's, and
        // stays, as a dropped `Savepoint` leaves it.
        if self.outer {
            let mut sql = savepoint_sql(constants::ROLLBACK_TO_PREFIX, &self.name);
            sql.push_str(constants::THEN_ROLLBACK);
            return self.db.execute_batch_now(&sql).map(drop);
        }
        self.rollback()?;
        // Nothing is left to undo: a drop has done its work, even if the savepoint itself stays (`Drop`).
        self.done = true;
        self.release()
    }

    /// Why the savepoint cannot be used once its transaction is gone: SQLite's answer about a savepoint it does not
    /// have, or, for the guard the transaction belonged to, that it was rolled back for being idle (which is then
    /// known of). A savepoint inside another guard's transaction leaves that to the other guard.
    fn gone(&self) -> GkSqliteError {
        if self.outer && self.db.lost_transaction_is_known() {
            return GkSqliteErrorCode::TRANSACTION_ABORTED.error();
        }
        no_savepoint(&self.name)
    }

    /// As [`GkTransaction::may_commit`].
    fn may_commit(&mut self) -> Result<(), GkSqliteError> {
        never_commit_after(&mut self.drop_behavior, self.db.tell_owed())
    }

    /// Ends the savepoint by the guard's drop behavior, as [`GkTransaction::end`]. A savepoint that is gone with its
    /// transaction is an error, as for rusqlite's `finish`; a drop makes nothing of it.
    fn end(&mut self) -> Result<(), GkSqliteError> {
        // BRANCH: its transaction is gone, and it with it. (A statement about a savepoint would wait behind whatever
        // another caller holds by now, to be told there is none.)
        if !self.db.in_transaction() {
            let gone = self.gone();
            return match self.drop_behavior {
                DropBehavior::Commit | DropBehavior::Rollback => Err(gone),
                _ => Ok(()),
            };
        }
        match self.drop_behavior {
            // A release that failed and took the transaction with it (above) has undone it already.
            DropBehavior::Commit => self.release().or_else(|e| {
                if self.db.in_transaction() {
                    self.undo()?;
                }
                Err(e)
            }),
            DropBehavior::Ignore => Ok(()),
            DropBehavior::Panic if !std::thread::panicking() => {
                std::panic::panic_any(error::SAVEPOINT_DROPPED)
            }
            _ => self.undo(),
        }
    }
}

impl<'a> GkStatements for GkSavepoint<'a> {
    guard_statements!();
}

impl<'a> GkGuard for GkSavepoint<'a> {
    guard_ends!();
}

impl<'a> GkSavepointGuard for GkSavepoint<'a> {
    fn name(&self) -> &str {
        &self.name
    }

    fn commit(mut self) -> Result<(), GkSqliteError> {
        self.may_commit()?;
        // BRANCH: failed, the guard is dropped as it is, and ends by its drop behavior
        let released = self.release();
        self.done = released.is_ok();
        never_commit_after(&mut self.drop_behavior, released)
    }

    fn rollback(&mut self) -> Result<(), GkSqliteError> {
        self.db
            .control(&savepoint_sql(constants::ROLLBACK_TO_PREFIX, &self.name))
    }
}

impl Drop for GkSavepoint<'_> {
    fn drop(&mut self) {
        if !self.done {
            on_drop(
                self.db,
                GkSqliteErrorCode::SAVEPOINT_NOT_ENDED,
                || match self.end() {
                    // BRANCH: undone as it was to be, only the savepoint could not be released
                    Err(_) if self.done && self.drop_behavior != DropBehavior::Commit => Ok(()),
                    // BRANCH: undone already, with its transaction, as it was to be
                    Err(GkSqliteError {
                        code: GkSqliteErrorCode::TRANSACTION_ABORTED,
                        ..
                    }) if self.drop_behavior != DropBehavior::Commit => Ok(()),
                    ended => ended,
                },
            );
        }
    }
}

/// `result`, of a commit asked for by hand. `Err`: the caller believes nothing was committed, so the guard, dropped next,
/// must not commit after all.
fn never_commit_after<T>(
    drop_behavior: &mut DropBehavior,
    result: Result<T, GkSqliteError>,
) -> Result<T, GkSqliteError> {
    if result.is_err() && *drop_behavior == DropBehavior::Commit {
        *drop_behavior = DropBehavior::Rollback;
    }
    result
}

/// SQLite's own answer about a savepoint it does not have.
fn no_savepoint(name: &str) -> GkSqliteError {
    GkSqliteError::from(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some([error::NO_SUCH_SAVEPOINT_PREFIX, name].concat()),
    ))
}

// ============================================================================
// Constructors Definition
// ============================================================================

impl GkTransactions for GkSqliteDb {
    type Transaction<'db> = GkTransaction<'db>;
    type Savepoint<'db> = GkSavepoint<'db>;

    fn transaction<F, R>(&self, f: F) -> Result<R, GkSqliteError>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, GkSqliteError> + Send + 'static,
        R: Send + 'static,
    {
        // The result comes back on this stack: the acknowledgement of the transaction already orders the threads.
        refuse_if_blocking_forbidden(
            constants::CALL_TRANSACTION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.tell_owed()?;
        self.refuse_in_callback_without_wal()?;
        let on_stack = GkStackSlot::new();
        // SAFETY: called once, and `result` drops at the end of this frame, if not in `take`.
        let (slot, result) = unsafe { on_stack.lend() };
        let closure = GkTransactionBody::new(move |conn: &mut rusqlite::Connection| {
            slot.put(f(conn)?);
            Ok(())
        });

        let caller = self.caller();
        let acknowledged = self.writer.call(|reply| GkSqliteMsg::TransactionClosure {
            caller,
            closure,
            reply,
        })?;
        self.note_write(&acknowledged);
        result.take().ok_or(GkSqliteErrorCode::WRITER_DEAD.error())
    }

    fn unchecked_transaction(&self) -> Result<GkTransaction<'_>, GkSqliteError> {
        self.transaction_with_behavior(TransactionBehavior::Deferred)
    }

    fn transaction_with_behavior(
        &self,
        behavior: TransactionBehavior,
    ) -> Result<GkTransaction<'_>, GkSqliteError> {
        // Before anything is sent: a transaction begun for a caller that panics in the wait would be nobody's to end.
        refuse_if_blocking_forbidden(
            constants::CALL_TRANSACTION,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.tell_owed()?;
        self.control(begin_sql(behavior))?;
        Ok(GkTransaction {
            db: self,
            depth: 0,
            drop_behavior: DropBehavior::Rollback,
            done: false,
            _thread: PhantomData,
        })
    }

    fn savepoint(&self) -> Result<GkSavepoint<'_>, GkSqliteError> {
        self.savepoint_with_name(constants::SAVEPOINT_NAME_FIRST)
    }

    fn savepoint_with_name(&self, name: &str) -> Result<GkSavepoint<'_>, GkSqliteError> {
        refuse_if_blocking_forbidden(
            constants::CALL_SAVEPOINT,
            constants::INSTEAD_TRANSACTION_ASYNC,
        );
        self.tell_owed()?;
        GkSavepoint::start(self, 1, name.into(), false)
    }
}
