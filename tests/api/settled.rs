//! Behaviour settled after the bug hunt: a read in a transaction lost for being idle, sequence tokens, readers tried at
//! `open`, the thread's reader memory across `close`, row callbacks without WAL, a `RELEASE` with nothing open, a
//! read-only `execute` from a row callback, and a function registered for two text encodings.

use crate::fixtures::int;
use crate::fixtures::open_with;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    GkJournalMode, GkMemoryBudget, GkPragmaValue, GkSqliteConfig, GkSqliteDb, GkSqliteError,
    GkSqlitePragmas, rusqlite,
};
use std::{
    thread,
    time::{Duration, Instant},
};

/// The page cache of this thread's reader. (`PRAGMA cache_size` as a statement asks the writer.)
fn reader_cache_size(db: &GkSqliteDb) -> i64 {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Poll, Waker},
    };
    let read = db.read(|conn| Ok(conn.pragma_query_value(None, "cache_size", |r| r.get(0))?));
    match pin!(read).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(size) => size.unwrap(),
        Poll::Pending => unreachable!("a read is complete when `read` returns"),
    }
}

/// After the idle rollback, a read through the guard does not answer from outside the transaction, without the
/// thread's own writes and without a word: it says `TransactionAborted`, as the next write does, until the guard ends.
#[test]
fn a_read_in_a_transaction_lost_for_being_idle_says_so() {
    let config = GkSqliteConfig::builder()
        .idle_transaction_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)", ())
        .unwrap();
    let tx = db.unchecked_transaction().unwrap();
    tx.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    assert_eq!(
        tx.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while db.in_transaction() {
        assert!(Instant::now() < deadline, "never rolled back");
        thread::sleep(Duration::from_millis(20));
    }
    for _ in 0..2 {
        let read = tx.query_row("SELECT count(*) FROM t", (), |r| r.get::<_, i64>(0));
        assert!(
            matches!(
                read,
                Err(GkSqliteError {
                    code: GkSqliteErrorCode::TRANSACTION_ABORTED,
                    ..
                })
            ),
            "{read:?}"
        );
    }
    let records = db.query_records("SELECT count(*) FROM t", ());
    assert!(matches!(
        records,
        Err(GkSqliteError {
            code: GkSqliteErrorCode::TRANSACTION_ABORTED,
            ..
        })
    ));
    // Another thread lost nothing, and reads.
    let other = thread::scope(|s| {
        s.spawn(|| int(&db, "SELECT count(*) FROM t"))
            .join()
            .unwrap()
    });
    assert_eq!(other, 0);
    drop(tx);
    assert_eq!(int(&db, "SELECT count(*) FROM t"), 0);
}

/// A token is handed out once: one given inside a transaction that is rolled back is not given again, and the tokens
/// of one thread only grow.
#[test]
fn a_sequence_token_is_handed_out_once() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t(x)", ()).unwrap();
    db.execute("BEGIN", ()).unwrap();
    let rolled_back = db.execute("INSERT INTO t VALUES (1)", ()).unwrap().seq;
    db.execute("ROLLBACK", ()).unwrap();
    let first = db.execute("INSERT INTO t VALUES (2)", ()).unwrap().seq;
    let second = db.execute("INSERT INTO t VALUES (3)", ()).unwrap().seq;
    assert!(
        rolled_back < first && first < second,
        "{rolled_back} {first} {second}"
    );
    assert!(db.last_committed() >= second);
    // A write that fails costs no later one its order either.
    assert!(db.execute("INSERT INTO nope VALUES (1)", ()).is_err());
    let third = db.execute("INSERT INTO t VALUES (4)", ()).unwrap().seq;
    assert!(third > second);
}

/// Readers that cannot open fail `open`, not every read after it.
#[test]
fn open_tries_the_readers_configuration() {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("readers.db");
    let reader_pragmas = GkSqlitePragmas::reader_default()
        .with_extra("no_such_pragma_of_sqlite", GkPragmaValue::Int(1));
    let config = GkSqliteConfig::builder()
        .reader_pragmas(reader_pragmas)
        .build()
        .unwrap();
    let opened = GkSqliteDb::open(path.to_str().unwrap(), config).map(drop);
    assert!(opened.is_err(), "{opened:?}");
}

/// `close` of the only handle closes the thread's reader, not its memory budget: the reader opened next has it.
#[test]
fn a_threads_own_reader_memory_survives_close() {
    let (_dir, mut db) = open_with(GkSqliteConfig::default());
    db.set_thread_reader_memory(Some(GkMemoryBudget::new(0, 1234)))
        .unwrap();
    assert_eq!(reader_cache_size(&db), -1234);
    GkSqliteDb::close(&mut db).unwrap();
    assert_eq!(reader_cache_size(&db), -1234);
}

/// Without WAL the writer's commit waits for the callback's own read: a write from a row callback is refused at once,
/// with the reason, instead of after `busy_timeout`.
#[test]
fn a_row_callback_that_writes_without_wal_is_told_at_once() {
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_secs(30))
        .writer_pragmas(GkSqlitePragmas::writer_default().with_journal_mode(GkJournalMode::Delete))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    db.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    let started = Instant::now();
    let answers = db
        .query_map("SELECT a FROM t", (), |_| {
            Ok((
                db.execute("INSERT INTO t VALUES (2)", ()).map(drop),
                db.execute_batch("INSERT INTO t VALUES (3)").map(drop),
                db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (4)", [])?))
                    .map(drop),
            ))
        })
        .unwrap();
    let refused = |r: &Result<(), GkSqliteError>| {
        matches!(
            r,
            Err(GkSqliteError {
                code: GkSqliteErrorCode::INVALID_INPUT,
                ..
            })
        )
    };
    let (one, batch, closure) = &answers[0];
    assert!(
        refused(one) && refused(batch) && refused(closure),
        "{answers:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(int(&db, "SELECT count(*) FROM t"), 1);
    // In WAL the same write runs.
    let (_dir, wal) = open_with(GkSqliteConfig::default());
    wal.execute("CREATE TABLE t(a)", ()).unwrap();
    wal.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    wal.query_map("SELECT a FROM t", (), |_| {
        wal.execute("INSERT INTO t VALUES (2)", ()).unwrap();
        Ok(())
    })
    .unwrap();
    assert_eq!(int(&wal, "SELECT count(*) FROM t"), 2);
}

/// A `RELEASE` or `ROLLBACK TO` from a thread that holds nothing is answered at once, as a connection with no
/// savepoint answers it, also while another thread holds a transaction.
#[test]
fn a_release_with_nothing_open_is_answered_at_once() {
    let config = GkSqliteConfig::builder()
        .busy_timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let (_dir, db) = open_with(config);
    db.execute("BEGIN", ()).unwrap();
    let started = Instant::now();
    thread::scope(|s| {
        s.spawn(|| {
            for sql in [
                "RELEASE x",
                "release savepoint \"x y\"",
                "ROLLBACK TO x",
                "ROLLBACK TRANSACTION TO SAVEPOINT x",
            ] {
                let answer = db.execute(sql, ()).map(drop);
                let text = format!("{answer:?}");
                assert!(text.contains("no such savepoint"), "{sql}: {text}");
            }
        });
    });
    assert!(started.elapsed() < Duration::from_secs(20));
    db.execute("ROLLBACK", ()).unwrap();
}

/// From a row callback, where the reader cannot be asked, a statement that only reads is answered as outside one, and
/// is not taken for the thread's last write.
#[test]
fn a_read_only_execute_in_a_row_callback_is_not_the_threads_last_write() {
    let (_dir, db) = open_with(GkSqliteConfig::default());
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v)", ())
        .unwrap();
    db.execute("INSERT INTO t VALUES (8, 1), (9, 1)", ())
        .unwrap();
    thread::scope(|s| {
        s.spawn(|| db.execute("INSERT INTO t VALUES (500, 1)", ()).unwrap());
    });
    let before = (db.last_insert_rowid(), db.changes());
    assert_eq!(before, (9, 2));
    let outside = db.execute("PRAGMA table_info(t)", ()).map(drop);
    assert!(outside.is_err());
    db.query_row("SELECT 1", (), |_| {
        let pragma = db.execute("PRAGMA table_info(t)", ()).map(drop);
        assert!(
            matches!(
                pragma,
                Err(GkSqliteError {
                    cause: GkErrorCause::Sqlite(rusqlite::Error::ExecuteReturnedResults),
                    ..
                })
            ),
            "{pragma:?}"
        );
        db.execute_batch("SELECT 1; SELECT 2").unwrap();
        db.execute("SELECT id FROM t WHERE id = -1", ()).ok();
        Ok(())
    })
    .unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), before);
    // A write from there still counts.
    db.query_row("SELECT 1", (), |_| {
        db.execute("INSERT INTO t VALUES (600, 1)", ()).unwrap();
        Ok(())
    })
    .unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), (600, 1));
}

/// SQLite keeps one implementation of a function for each text encoding. Registered for two, both are on every
/// connection, in the order the writer got them: the same one answers on the writer, on a reader open before and on a
/// reader opened after, as on a rusqlite connection.
#[cfg(feature = "functions")]
#[test]
fn a_function_registered_for_two_encodings_answers_alike_everywhere() {
    use rusqlite::functions::FunctionFlags;
    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain
        .create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF8, |_| Ok(8i64))
        .unwrap();
    plain
        .create_scalar_function("enc_f", 0, FunctionFlags::SQLITE_UTF16LE, |_| Ok(16i64))
        .unwrap();
    let expected: i64 = plain.query_row("SELECT enc_f()", [], |r| r.get(0)).unwrap();

    let (_dir, db) = open_with(GkSqliteConfig::default());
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
        (expected, expected, expected)
    );
    // Removed, it is gone for every encoding, everywhere.
    db.remove_function("enc_f", 0).unwrap();
    assert!(
        db.query_row("SELECT enc_f()", (), |r| r.get::<_, i64>(0))
            .is_err()
    );
    let gone_on_a_new_reader = thread::scope(|s| {
        s.spawn(|| {
            db.query_row("SELECT enc_f()", (), |r| r.get::<_, i64>(0))
                .is_err()
        })
        .join()
        .unwrap()
    });
    assert!(gone_on_a_new_reader);
}
