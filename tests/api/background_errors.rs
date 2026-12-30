//! Failures that no call can return are kept in the database until they are taken.

// ============================================================================
// Import Definition
// ============================================================================

use crate::fixtures::tempdir;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkArc, GkBackgroundError, GkBackgroundErrors, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum,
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
    assert_eq!(db.background_errors().take(), None);
    (dir, db)
}

fn open() -> (TempDir, GkArc<GkSqliteDb>) {
    open_with(GkSqliteConfig::default())
}

/// The next error, waited for: the writer reports some on its own time.
fn next(errors: &GkBackgroundErrors) -> GkBackgroundError {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(error) = errors.take() {
            return error;
        }
        assert!(Instant::now() < deadline, "no background error came");
        thread::sleep(Duration::from_millis(2));
    }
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
fn a_dropped_guard_that_cannot_commit_is_reported_once_however_often() {
    let (_dir, db) = open();
    for _ in 0..3 {
        let mut guard = db.unchecked_transaction().unwrap();
        guard.set_drop_behavior(DropBehavior::Commit);
        guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
        drop(guard);
        assert!(!db.in_transaction());
    }
    let errors = db.background_errors();
    let error = errors.take().unwrap();
    assert_eq!(error, GkBackgroundError::TRANSACTION_NOT_ENDED);
    assert_eq!(error.to_string(), error.message());
    assert_eq!(errors.take(), None);
}

#[test]
fn a_dropped_savepoint_that_cannot_commit_is_reported() {
    let (_dir, db) = open();
    let mut guard = db.savepoint().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
    drop(guard);
    let errors = db.background_errors();
    assert_eq!(errors.take(), Some(GkBackgroundError::SAVEPOINT_NOT_ENDED));
    // One that can commit, and one that is to be undone, are nobody's error.
    for behavior in [DropBehavior::Commit, DropBehavior::Rollback] {
        let mut guard = db.savepoint().unwrap();
        guard.set_drop_behavior(behavior);
        guard.execute("INSERT INTO t DEFAULT VALUES", ()).unwrap();
        drop(guard);
    }
    assert_eq!(errors.take(), None);
    let kept: i64 = db
        .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
        .unwrap();
    assert_eq!(kept, 1);
}

#[test]
fn a_session_commit_nobody_waits_for_is_reported() {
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
        GkBackgroundError::TRANSACTION_NOT_ENDED
    );
}

#[test]
fn an_idle_transaction_is_reported_and_its_thread_told() {
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("BEGIN", ()).unwrap();
    assert_eq!(
        next(db.background_errors()),
        GkBackgroundError::TRANSACTION_IDLE
    );
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (1)", ()),
        Err(GkSqliteErrorEnum::TransactionAborted)
    ));
    db.execute("ROLLBACK", ()).unwrap();
}

#[test]
fn the_transaction_of_a_thread_that_exited_is_reported() {
    let (_dir, db) = open();
    thread::scope(|scope| {
        scope.spawn(|| db.execute("BEGIN", ()).unwrap());
    });
    assert_eq!(
        next(db.background_errors()),
        GkBackgroundError::TRANSACTION_ABANDONED
    );
}

#[test]
fn a_closure_that_panics_when_dropped_unrun_is_reported() {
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
    assert!(matches!(refused, Err(GkSqliteErrorEnum::Timeout)));
    assert_eq!(
        db.background_errors().take(),
        Some(GkBackgroundError::CLOSURE_DROP_PANICKED)
    );
    db.end_session(session, false).unwrap();
}

#[cfg(feature = "hooks")]
#[test]
fn a_wal_hook_that_fails_is_reported_and_the_commit_stands() {
    let (_dir, db) = open();
    use adaptif_gatotkaca_sqlite::rusqlite;
    db.wal_hook(Some(|_: &mut rusqlite::hooks::Wal, _: std::ffi::c_int| {
        Err(rusqlite::Error::InvalidQuery)
    }))
    .unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    assert_eq!(
        db.background_errors().take(),
        Some(GkBackgroundError::WAL_HOOK_FAILED)
    );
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
    let failed: Result<(), _> =
        db.transaction(|_| Err(GkSqliteErrorEnum::InvalidInput("expected by the test")));
    assert!(failed.is_err());
    assert_eq!(
        db.background_errors().take(),
        Some(GkBackgroundError::ROLLBACK_FAILED)
    );
    db.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
}

#[test]
fn the_handle_outlives_the_database() {
    let (_dir, db) = open();
    let errors = db.background_errors().clone();
    let mut guard = db.unchecked_transaction().unwrap();
    guard.set_drop_behavior(DropBehavior::Commit);
    guard.execute("INSERT INTO child VALUES (7)", ()).unwrap();
    drop(guard);
    drop(db);
    assert_eq!(
        errors.take(),
        Some(GkBackgroundError::TRANSACTION_NOT_ENDED)
    );
    // The writer stopped as it should.
    assert_eq!(errors.take(), None);
}
