//! Failures that no call was waiting for: a later call returns them, before it runs.

// ============================================================================
// Import Definition
// ============================================================================

use crate::fixtures::{block_on, tempdir};
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkArc, GkBackgroundErrors, GkSqliteConfig, GkSqliteDb, GkSqliteError, GkSqliteErrorCode,
    rusqlite::DropBehavior,
};
use std::{
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

fn open_with(config: GkSqliteConfig) -> (TempDir, GkArc<GkSqliteDb>) {
    let dir = tempdir();
    let path = dir.path().join("errors.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), config).unwrap();
    db.execute_batch(
        "CREATE TABLE t (id INTEGER PRIMARY KEY);
         CREATE TABLE child (t INTEGER REFERENCES t(id) DEFERRABLE INITIALLY DEFERRED);
         PRAGMA foreign_keys = ON;",
    )
    .unwrap();
    assert_eq!(taken(db.background_errors()), None);
    (dir, db)
}

fn open() -> (TempDir, GkArc<GkSqliteDb>) {
    open_with(GkSqliteConfig::default())
}

/// The next error, waited for: the writer reports some on its own time.
fn next(errors: &GkBackgroundErrors) -> GkSqliteErrorCode {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(error) = errors.take() {
            return error.code;
        }
        assert!(Instant::now() < deadline, "no background error came");
        thread::sleep(Duration::from_millis(2));
    }
}

fn taken(errors: &GkBackgroundErrors) -> Option<GkSqliteErrorCode> {
    errors.take().map(|error| error.code)
}

fn rows(db: &GkSqliteDb) -> i64 {
    db.query_row("SELECT count(*) FROM t", (), |r| r.get(0))
        .unwrap()
}

/// What `result` says went wrong earlier, with SQLite's own message.
fn earlier<T>(result: Result<T, GkSqliteError>) -> (GkSqliteErrorCode, String) {
    let error = result
        .err()
        .expect("the call to return the earlier failure");
    assert!(error.is_background(), "{error}");
    let cause = match &error.cause {
        GkErrorCause::Text(text) => (*text).to_owned(),
        GkErrorCause::Message(text) => text.clone(),
        _ => std::error::Error::source(&error).map_or(String::new(), ToString::to_string),
    };
    assert!(error.to_string().ends_with(&cause), "{error}");
    (error.code, cause)
}

/// Loses a write: the guard was to commit it when it dropped, and a deferred foreign key refuses that.
fn lose_a_write(db: &GkSqliteDb) {
    let mut guard = db.unchecked_transaction().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
}

/// Panics when it is dropped.
struct GkPanicsOnDrop;

impl Drop for GkPanicsOnDrop {
    fn drop(&mut self) {
        if !thread::panicking() {
            panic!("expected by the test: a destructor");
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn the_next_call_returns_what_a_dropped_guard_could_not_and_does_not_run() {
    let (_dir, db) = open();
    for _ in 0..3 {
        lose_a_write(&db);
        assert!(!db.in_transaction());
        let (code, cause) = earlier(db.execute("INSERT INTO t VALUES (1)", ()));
        assert_eq!(code, GkSqliteErrorCode::TRANSACTION_NOT_ENDED);
        assert_eq!(cause, "FOREIGN KEY constraint failed");
        // Not run, and told once.
        assert_eq!(rows(&db), 0);
    }
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    assert_eq!(rows(&db), 1);
}

/// Each way into the database, a read included.
#[test]
fn every_kind_of_call_returns_it() {
    type GkCall = fn(&GkArc<GkSqliteDb>) -> Option<GkSqliteError>;
    let calls: [GkCall; 11] = [
        |db| db.query_row("SELECT 1", (), |_| Ok(())).err(),
        |db| db.query_records("SELECT 1", ()).err(),
        |db| db.execute_batch("INSERT INTO t VALUES (9)").err(),
        |db| db.execute_many("INSERT INTO t VALUES (?1)", [(9,)]).err(),
        |db| db.transaction(|_| Ok(())).err(),
        |db| db.writer_connection(|_| Ok(())).err(),
        |db| db.unchecked_transaction().err(),
        |db| db.savepoint().err(),
        |db| db.begin_session().err(),
        |db| block_on(db.execute_async("INSERT INTO t VALUES (9)", ())).err(),
        |db| block_on(db.transaction_async()).err(),
    ];
    let (_dir, db) = open();
    for (at, call) in calls.into_iter().enumerate() {
        lose_a_write(&db);
        let error = call(&db).unwrap_or_else(|| panic!("call {at} said nothing"));
        assert_eq!(error.code, GkSqliteErrorCode::TRANSACTION_NOT_ENDED, "{at}");
        assert_eq!(rows(&db), 0, "{at}");
    }
}

#[test]
fn another_thread_is_not_told_of_it() {
    let (_dir, db) = open();
    lose_a_write(&db);
    thread::scope(|scope| {
        scope.spawn(|| db.execute("INSERT INTO t VALUES (1)", ()).unwrap());
    });
    assert!(db.execute("INSERT INTO t VALUES (2)", ()).is_err());
}

/// What a commit would keep is not what the thread believes: it is rolled back. A `ROLLBACK` runs, since one that did not
/// would leave its transaction holding the writer.
#[cfg(feature = "hooks")]
#[test]
fn a_commit_after_a_failure_rolls_back_and_a_rollback_runs() {
    use adaptif_gatotkaca_sqlite::rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_dir, db) = open();
    db.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Savepoint { .. } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    // In the transaction of this thread: refused its savepoint, so dropped unrun, which panics.
    let fail = || {
        let held = GkPanicsOnDrop;
        let refused: Result<(), _> = db.transaction(move |_| {
            std::mem::forget(held);
            Ok(())
        });
        assert!(refused.is_err());
    };
    for on_drop in [DropBehavior::Commit, DropBehavior::Rollback] {
        let mut guard = db.unchecked_transaction().unwrap();
        guard.set_drop_behavior(on_drop);
        guard.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        fail();
        let (code, _) = earlier(guard.commit());
        assert_eq!(code, GkSqliteErrorCode::CLOSURE_DROP_PANICKED);
        assert!(!db.in_transaction());
        assert_eq!(rows(&db), 0);
    }
    db.execute("BEGIN", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    fail();
    db.execute("ROLLBACK", ()).unwrap();
    let (code, _) = earlier(db.execute("INSERT INTO t VALUES (1)", ()));
    assert_eq!(code, GkSqliteErrorCode::CLOSURE_DROP_PANICKED);
    assert_eq!(rows(&db), 0);
}

#[test]
fn a_dropped_savepoint_that_cannot_commit_is_told() {
    let (_dir, db) = open();
    let mut guard = db.savepoint().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
    drop(guard);
    let (code, cause) = earlier(db.execute("INSERT INTO t VALUES (1)", ()));
    assert_eq!(code, GkSqliteErrorCode::SAVEPOINT_NOT_ENDED);
    assert_eq!(cause, "FOREIGN KEY constraint failed");
    // One that can commit, and one that is to be undone, are nobody's error.
    for behavior in [DropBehavior::Commit, DropBehavior::Rollback] {
        let mut guard = db.savepoint().unwrap();
        guard.set_drop_behavior(behavior);
        guard.execute("INSERT INTO t DEFAULT VALUES", ()).unwrap();
        drop(guard);
    }
    assert_eq!(rows(&db), 1);
}

/// rusqlite's guard tries again as it drops, and may then have committed what it said it had not.
#[test]
fn a_failed_commit_is_told_once_and_not_tried_again() {
    let (_dir, db) = open();
    let mut guard = db.unchecked_transaction().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
    let refused = guard.commit().unwrap_err();
    assert_eq!(refused.code, GkSqliteErrorCode::SQLITE);
    assert_eq!(rows(&db), 0);
}

/// rusqlite's answers `Ok`, with the writes lost.
#[test]
fn finish_says_that_a_commit_was_refused() {
    let (_dir, db) = open();
    let mut guard = db.unchecked_transaction().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
    assert!(guard.finish().is_err());
    assert!(!db.in_transaction());
    assert_eq!(taken(db.background_errors()), None);
}

#[test]
fn a_session_commit_nobody_waits_for_is_told() {
    let (_dir, db) = open();
    let session = db.begin_session().unwrap();
    db.session_execute(session, "INSERT INTO child VALUES (7)", ())
        .unwrap();
    let sent = db
        .writer_sender()
        .send(adaptif_gatotkaca_sqlite::GkSqliteMsg::EndSession {
            session_id: session,
            commit: true,
            reply: None,
        });
    assert!(sent.is_ok());
    assert_eq!(
        next(db.background_errors()),
        GkSqliteErrorCode::TRANSACTION_NOT_ENDED
    );
}

/// Its thread is told by `TRANSACTION_ABORTED`, so no other call is.
#[test]
fn an_idle_transaction_is_kept_and_its_thread_told() {
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("BEGIN", ()).unwrap();
    assert_eq!(
        next(db.background_errors()),
        GkSqliteErrorCode::TRANSACTION_IDLE
    );
    let told = db.execute("INSERT INTO t VALUES (1)", ()).unwrap_err();
    assert_eq!(told.code, GkSqliteErrorCode::TRANSACTION_ABORTED);
    db.execute("ROLLBACK", ()).unwrap();
}

/// No other thread's call fails for it; closing the database says it.
#[test]
fn the_transaction_of_a_thread_that_exited_is_told_by_close() {
    let (_dir, mut db) = open();
    thread::scope(|scope| {
        scope.spawn(|| {
            db.execute("BEGIN", ()).unwrap();
            db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        });
    });
    db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
    assert_eq!(rows(&db), 1);
    let (code, _) = earlier(GkSqliteDb::close(&mut db));
    assert_eq!(code, GkSqliteErrorCode::TRANSACTION_ABANDONED);
}

#[test]
fn a_closure_that_panics_when_dropped_unrun_is_told() {
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    // The closure waits behind the session until its time is up, and is dropped unrun.
    let session = db.begin_session().unwrap();
    let held = GkPanicsOnDrop;
    let refused: Result<(), _> = db.transaction(move |_| {
        std::mem::forget(held);
        Ok(())
    });
    assert_eq!(refused.unwrap_err().code, GkSqliteErrorCode::TIMEOUT);
    db.end_session(session, false).unwrap();
    let (code, cause) = earlier(db.execute("INSERT INTO t VALUES (1)", ()));
    assert_eq!(code, GkSqliteErrorCode::CLOSURE_DROP_PANICKED);
    assert_eq!(cause, "expected by the test: a destructor");
}

#[cfg(feature = "hooks")]
#[test]
fn a_wal_hook_that_fails_is_told_and_the_commit_stands() {
    use adaptif_gatotkaca_sqlite::rusqlite;
    let (_dir, db) = open();
    db.wal_hook(Some(|_: &mut rusqlite::hooks::Wal, _: std::ffi::c_int| {
        Err(rusqlite::Error::InvalidQuery)
    }))
    .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    let (code, cause) = earlier(db.query_row("SELECT 1", (), |_| Ok(())));
    assert_eq!(code, GkSqliteErrorCode::WAL_HOOK_FAILED);
    assert_eq!(cause, rusqlite::Error::InvalidQuery.to_string());
    assert_eq!(rows(&db), 1);
}

#[cfg(feature = "hooks")]
#[test]
fn a_rollback_the_writer_cannot_make_is_reported() {
    use adaptif_gatotkaca_sqlite::rusqlite::hooks::{
        AuthAction, AuthContext, Authorization, TransactionOperation,
    };
    let (_dir, db) = open();
    db.authorizer(Some(|context: AuthContext<'_>| match context.action {
        AuthAction::Transaction {
            operation: TransactionOperation::Rollback,
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    let failed: Result<(), _> = db.transaction(|_| {
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            cause: GkErrorCause::Text("expected by the test"),
        })
    });
    assert!(failed.is_err());
    assert_eq!(
        taken(db.background_errors()),
        Some(GkSqliteErrorCode::ROLLBACK_FAILED)
    );
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
}

#[test]
fn the_handle_outlives_the_database() {
    let (_dir, db) = open();
    let errors = db.background_errors().clone();
    lose_a_write(&db);
    drop(db);
    assert_eq!(
        taken(&errors),
        Some(GkSqliteErrorCode::TRANSACTION_NOT_ENDED)
    );
    // The writer stopped as it should.
    assert_eq!(taken(&errors), None);
}

/// They do not pile up without end when nobody asks.
#[test]
fn only_so_many_are_kept() {
    let (_dir, db) = open();
    for _ in 0..100 {
        thread::scope(|scope| {
            scope.spawn(|| lose_a_write(&db));
        });
    }
    let kept = std::iter::from_fn(|| db.background_errors().take()).count();
    assert_eq!(kept, 64);
}

/// For a caller that speaks std's errors.
#[test]
fn an_error_becomes_one_of_stds_and_comes_back() {
    let (_dir, db) = open();
    let count =
        || -> std::io::Result<i64> { Ok(db.query_row("SELECT id FROM t", (), |row| row.get(0))?) };
    let error = count().unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    let own = GkSqliteError::from(error);
    assert_eq!(own.code, GkSqliteErrorCode::SQLITE);
    let foreign = GkSqliteError::from(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
    assert_eq!(foreign.code, GkSqliteErrorCode::IO);
    let timeout = std::io::Error::from(GkSqliteError::from(GkSqliteErrorCode::TIMEOUT));
    assert_eq!(timeout.kind(), std::io::ErrorKind::TimedOut);
}
