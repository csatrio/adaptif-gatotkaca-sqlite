//! `src/writing/writer.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::{GkArc, GkSqliteError, GkSqliteErrorCode};
use std::time::{Duration, Instant};

// ============================================================================
// Tests
// ============================================================================

/// The net under the writer's loop, for a panic of the writer's own code. Nothing the application can reach panics there, so
/// the counter of writes is started at its end: every write but the first overflows it. (Only where overflow is checked.)
#[cfg(debug_assertions)]
#[test]
fn a_panic_of_the_writers_own_code_is_survived_every_time() {
    let mut db = GkSqliteDb::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        .unwrap();
    let errors = db.background_errors().clone();
    let shared = GkWriterShared {
        committed: GkSqliteCommitCounter::new(u64::MAX - 1),
        slots: db.slots.clone(),
        setup: db.setup.clone(),
        errors: errors.clone(),
    };
    let options = db.config.writer_options();
    let options = GkConnectionOptions {
        pragmas: GkSqlitePragmas::none(),
        ..options
    };
    let writer = GkSqliteWriterHandle::new(
        &db.path,
        &GkWriterQueueConfig { capacity: 16 },
        options,
        &GkThreadOptions::default(),
        Duration::MAX,
        GkSpinOptions::default(),
        shared,
    )
    .unwrap();
    // The first writer stops here; the database stays, held by this thread's reader and the new writer.
    GkArc::get_mut(&mut db).unwrap().writer = writer;

    // The caller is woken as the panic unwinds, a moment before the writer reports it.
    let reported = || {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Some(error) = errors.take() {
                return error.code == GkSqliteErrorCode::WRITER_PANICKED;
            }
            std::thread::yield_now();
        }
        false
    };
    let lost = |result: Result<GkSqliteWriteOutcome, GkSqliteError>| {
        matches!(
            result,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::PANIC_WRITER,
                ..
            })
        )
    };
    // The last number there is goes to the `BEGIN`: the panic comes in an open transaction.
    db.execute("BEGIN", ()).unwrap();
    assert!(lost(db.execute("INSERT INTO t VALUES (1)", ())));
    assert!(reported());
    // The transaction is gone and its thread is told; the `ROLLBACK` acknowledges it.
    assert!(matches!(
        db.execute("INSERT INTO t VALUES (2)", ()),
        Err(GkSqliteError {
            code: GkSqliteErrorCode::TRANSACTION_ABORTED,
            ..
        })
    ));
    db.execute("ROLLBACK", ()).unwrap();
    for id in 0..20 {
        assert!(lost(
            db.execute_batch(&format!("INSERT INTO t VALUES ({id})"))
        ));
        assert!(reported());
    }
    // It still runs what needs no number, and nothing of the lost writes was kept.
    let kept: i64 = db
        .writer_setting(|conn| Ok(conn.query_row("SELECT count(*) FROM t", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(kept, 0);
    // `Ok`: the thread had not panicked.
    GkSqliteDb::close(&mut db).unwrap();
    assert!(errors.take().is_none());
}
