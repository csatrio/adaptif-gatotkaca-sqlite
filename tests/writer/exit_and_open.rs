//! What a thread may do while it exits (a thread-local destructor), and how `open` reads a URI.

use crate::fixtures::int;
use crate::fixtures::open_in;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkArc, GkJournalMode, GkSqliteConfig, GkSqliteDb};
use std::{
    cell::RefCell,
    sync::atomic::{AtomicI64, AtomicU32, Ordering},
    thread,
    time::Duration,
};

mod late_write {
    use super::*;

    pub static DONE: AtomicU32 = AtomicU32::new(0);
    pub static WROTE: AtomicI64 = AtomicI64::new(-1);

    /// Writes when its thread exits.
    pub struct Late(pub RefCell<Option<GkArc<GkSqliteDb>>>);

    impl Drop for Late {
        fn drop(&mut self) {
            if let Some(db) = self.0.borrow_mut().take() {
                let wrote = db.execute("INSERT INTO t VALUES (2)", ());
                WROTE.store(i64::from(wrote.is_ok()), Ordering::SeqCst);
            }
            DONE.store(1, Ordering::SeqCst);
        }
    }

    thread_local! {
        pub static LATE: Late = const { Late(RefCell::new(None)) };
    }
}

/// A thread-local value that writes when its thread exits (a buffer flushed on drop) has its write run: the thread's
/// reader and its cache of classifications are gone by then, so the writer is asked instead of the write being
/// refused with `THREAD_EXITING`.
#[test]
fn a_write_from_a_thread_local_destructor_is_run() {
    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "late.db", GkSqliteConfig::default());
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    thread::scope(|s| {
        s.spawn(|| {
            // Made before the thread first uses the database, so destroyed after the crate's own thread-locals.
            late_write::LATE.with(|late| *late.0.borrow_mut() = Some(db.clone()));
            db.execute("INSERT INTO t VALUES (2)", ()).unwrap();
        });
    });
    while late_write::DONE.load(Ordering::SeqCst) == 0 {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        late_write::WROTE.load(Ordering::SeqCst),
        1,
        "the write was refused"
    );
    assert_eq!(int(&db, "SELECT count(*) FROM t"), 2);
}

mod late_begin {
    use super::*;

    pub static DONE: AtomicU32 = AtomicU32::new(0);
    pub static BEGUN: AtomicU32 = AtomicU32::new(0);
    pub static REFUSED: AtomicU32 = AtomicU32::new(0);

    pub const TIMES: u32 = 50;

    /// Begins transactions when its thread exits, never ends one, and writes after each. It only counts: a panic in a
    /// thread-local's destructor ends the process.
    pub struct Late(pub RefCell<Option<GkArc<GkSqliteDb>>>);

    impl Drop for Late {
        fn drop(&mut self) {
            if let Some(db) = self.0.borrow_mut().take() {
                for _ in 0..TIMES {
                    let begun = db.execute_batch("BEGIN").is_ok();
                    BEGUN.fetch_add(u32::from(begun), Ordering::SeqCst);
                    let refused = db.execute("INSERT INTO t VALUES (2)", ()).is_err();
                    REFUSED.fetch_add(u32::from(refused), Ordering::SeqCst);
                }
            }
            DONE.store(1, Ordering::SeqCst);
        }
    }

    thread_local! {
        pub static LATE: Late = const { Late(RefCell::new(None)) };
    }
}

/// A `BEGIN` from a thread-local destructor is rolled back at once and answered with an error, since nothing could tell
/// later that its thread has gone. Told so, the thread's next write is on its own, and runs: also while others keep the
/// writer's queue from running empty, when it was refused as if it had been queued behind the `BEGIN`.
#[test]
fn a_begin_from_a_thread_local_destructor_is_refused_and_the_write_after_it_runs() {
    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "begun.db", GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a); CREATE TABLE busy(a)")
        .unwrap();
    thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                while late_begin::DONE.load(Ordering::SeqCst) == 0 {
                    let burst: Vec<_> = (0..64)
                        .map(|_| db.execute_async("INSERT INTO busy VALUES (1)", ()))
                        .collect();
                    for write in burst {
                        crate::fixtures::block_on(write).unwrap();
                    }
                }
            });
        }
        s.spawn(|| {
            late_begin::LATE.with(|late| *late.0.borrow_mut() = Some(db.clone()));
            db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        });
    });
    assert_eq!(late_begin::BEGUN.load(Ordering::SeqCst), 0, "begun");
    assert_eq!(late_begin::REFUSED.load(Ordering::SeqCst), 0, "refused");
    // Nothing of the thread's holds the writer.
    db.execute("INSERT INTO t VALUES (3)", ()).unwrap();
    assert_eq!(
        int(&db, "SELECT count(*) FROM t"),
        i64::from(late_begin::TIMES) + 2
    );
}

/// `open` refuses a path that gives every connection a database of its own, however the URI spells it: SQLite
/// decodes `%XX` in the name, the keys and the values, and takes the last of a repeated key. A database
/// with no name is private in a shared cache too.
#[test]
fn a_private_database_is_refused_however_its_uri_is_spelt() {
    let mut config = GkSqliteConfig::default();
    config.writer_pragmas.journal_mode = Some(GkJournalMode::Memory);
    let mut opened = Vec::new();
    for path in [
        "file:%3Amemory%3A",
        "file:hunt_a?mode=%6Demory",
        "file:hunt_b?%6Dode=memory",
        "file:hunt_c?vfs=%6Demdb",
        "file:hunt_d?mode=memory&cache=shared&cache=private",
        "file:?mode=memory&cache=shared",
        "file:/?vfs=memdb",
        "file:hunt_e?vfs=unix&vfs=memdb",
    ] {
        let Ok(db) = GkSqliteDb::open(path, config.clone()) else {
            continue;
        };
        db.execute("CREATE TABLE hunt_uri(a)", ()).unwrap();
        let read = db.query_row("SELECT count(*) FROM hunt_uri", (), |r| r.get::<_, i64>(0));
        if read.is_err() {
            opened.push(path);
        }
    }
    assert!(
        opened.is_empty(),
        "opened, and the readers have a database of their own: {opened:?}"
    );
}
