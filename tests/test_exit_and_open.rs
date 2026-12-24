//! What a thread may do while it exits (a thread-local destructor), how `open` reads a URI, and functions registered
//! for more than one text encoding.

use adaptif_gatotkaca_sqlite::{GkArc, GkJournalMode, GkSqliteConfig, GkSqliteDb};
use std::{
    cell::RefCell,
    sync::atomic::{AtomicI64, AtomicU32, Ordering},
    thread,
    time::{Duration, Instant},
};

fn open_in(dir: &tempfile::TempDir, name: &str, config: GkSqliteConfig) -> GkArc<GkSqliteDb> {
    GkSqliteDb::open(dir.path().join(name).to_str().unwrap(), config).unwrap()
}

fn int(db: &GkSqliteDb, sql: &str) -> i64 {
    db.query_row(sql, (), |r| r.get(0)).unwrap()
}

fn impatient() -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .busy_timeout(Duration::from_millis(300))
        .build()
        .unwrap()
}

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
    let dir = tempfile::tempdir().unwrap();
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

    /// Begins a transaction when its thread exits, and never ends it (a destructor that returned early, or panicked).
    pub struct Late(pub RefCell<Option<GkArc<GkSqliteDb>>>);

    impl Drop for Late {
        fn drop(&mut self) {
            if let Some(db) = self.0.borrow_mut().take() {
                let begun = db.execute_batch("BEGIN").map(|o| o.rows);
                let wrote = db.execute("INSERT INTO t VALUES (2)", ()).map(|o| o.rows);
                // The transaction cannot be followed once its thread is gone: refused, so that the write is known to be
                // on its own.
                assert!(begun.is_err() && wrote.is_ok(), "{begun:?} {wrote:?}");
            }
            DONE.store(1, Ordering::SeqCst);
        }
    }

    thread_local! {
        pub static LATE: Late = const { Late(RefCell::new(None)) };
    }
}

/// A thread that sends `BEGIN` from a thread-local destructor and exits without ending it does not hold the writer:
/// the transaction is rolled back at once and the `BEGIN` answered with an error, since nothing could tell later that
/// its thread has gone.
#[test]
fn a_begin_from_a_thread_local_destructor_does_not_outlive_its_thread() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "begun.db", impatient());
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    thread::scope(|s| {
        s.spawn(|| {
            late_begin::LATE.with(|late| *late.0.borrow_mut() = Some(db.clone()));
            db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
        });
    });
    while late_begin::DONE.load(Ordering::SeqCst) == 0 {
        thread::sleep(Duration::from_millis(1));
    }
    // The thread is gone; twenty times the 10 ms the writer needs to notice.
    thread::sleep(Duration::from_millis(200));
    let started = Instant::now();
    let mut refused = 0;
    while db.execute("INSERT INTO t VALUES (3)", ()).is_err() {
        refused += 1;
        assert!(started.elapsed() < Duration::from_secs(30), "never freed");
    }
    assert_eq!(
        refused,
        0,
        "{refused} writes timed out, for {:?}, behind the transaction of a thread that had exited",
        started.elapsed()
    );
}

/// `open` refuses a path that gives every connection a database of its own, however the URI spells it: SQLite
/// decodes `%XX` in the name, the keys and the values, and takes the last of a repeated `mode` or `cache`.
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

/// SQLite keeps one implementation of a function for each text encoding, and so does the list the readers apply:
/// registered as UTF-8 and then as UTF-16, the UTF-8 one answers on every connection, as with rusqlite.
#[cfg(feature = "functions")]
#[test]
fn a_function_registered_for_two_encodings_answers_alike_on_every_connection() {
    use adaptif_gatotkaca_sqlite::rusqlite::{self, functions::FunctionFlags};
    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain
        .create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF8, |_| Ok(8i64))
        .unwrap();
    plain
        .create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF16LE, |_| Ok(16i64))
        .unwrap();
    let expected: i64 = plain.query_row("SELECT enc_f()", [], |r| r.get(0)).unwrap();
    assert_eq!(expected, 8);

    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "enc.db", GkSqliteConfig::default());
    // This thread's reader is open before the registrations, and reads only after both; the other thread's opens
    // after them.
    assert_eq!(int(&db, "SELECT 1"), 1);
    db.create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF8, |_| Ok(8i64))
        .unwrap();
    db.create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF16LE, |_| Ok(16i64))
        .unwrap();
    let on_writer = db
        .writer_connection(|conn| Ok(conn.query_row("SELECT enc_f()", [], |r| r.get::<_, i64>(0))?))
        .unwrap();
    let on_old_reader = int(&db, "SELECT enc_f()");
    let on_new_reader = thread::scope(|s| s.spawn(|| int(&db, "SELECT enc_f()")).join().unwrap());
    assert_eq!(
        (on_writer, on_old_reader, on_new_reader),
        (expected, expected, expected),
        "(the writer, a reader open before, a reader opened after)"
    );
}
