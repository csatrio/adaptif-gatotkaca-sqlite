//! A write from a row callback, the thread's last write asked from there, and what a caller waiting at a shutdown
//! is told.

use crate::fixtures::open;
use crate::fixtures::shared;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{
    CTL_SHUTDOWN, GkCallerId, GkReplyReceiver, GkReplySender, GkSqliteDb, GkSqliteError,
    GkSqliteErrorCode, GkSqliteMsg, GkSqliteWriteOutcome, GkTransactionBody,
};
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::Duration,
};

/// What any caller may send through `writer_sender()`.
fn shutdown(db: &GkSqliteDb) {
    let _ = db.writer_sender().send(GkSqliteMsg::Control {
        cmd: CTL_SHUTDOWN,
        arg: 0,
        reply: None,
    });
}

fn kind<T>(result: &std::io::Result<T>) -> String {
    match result {
        Ok(_) => "Ok".into(),
        Err(e) => format!("{:?}", e.error_code()),
    }
}

// ============================================================================
// Bug 1 (low: a misreported error). A blocked caller is told "the writer thread caught a panic and goes on"
// (`Panic(GkSqliteErrorCode::PANIC_WRITER)`) when the writer was in fact shut down and nothing panicked.
// ============================================================================

/// Sleeps when dropped: it only widens the window between the two steps of the writer's exit, to make the order
/// of those steps visible on every run. The second test below needs no such help.
struct GkSlowDrop;

impl Drop for GkSlowDrop {
    fn drop(&mut self) {
        thread::sleep(Duration::from_millis(300));
    }
}

/// Was: thread A holds a transaction (`BEGIN`); thread B's `execute` waits behind it (a pending job of the
/// writer); a `CTL_SHUTDOWN` arrives through the public `writer_sender()`. B returns
/// `Panic(GkSqliteErrorCode(9))`, "the writer thread caught a panic and goes on". Nothing panicked, and the writer does
/// not go on: B's next call gets `WriterDead`.
///
/// Now: `WriterDead`, as the writer promises ("their callers get `WriterDead` instead of waiting
/// forever"), as the async API answers in the same place.
#[test]
fn a_caller_waiting_behind_a_transaction_at_shutdown_is_told_the_writer_is_dead() {
    let (_dir, db) = open();
    db.execute("CREATE TABLE t(a)", ()).unwrap();
    let holding = AtomicBool::new(false);
    let release = AtomicBool::new(false);
    thread::scope(|s| {
        let holder = s.spawn(|| {
            db.execute_batch("BEGIN IMMEDIATE").unwrap();
            holding.store(true, Ordering::SeqCst);
            while !release.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
        });
        while !holding.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(1));
        }
        // The first pending job: a plain write.
        let waiter = s.spawn(|| kind(&db.execute("INSERT INTO t VALUES (3)", ())));
        thread::sleep(Duration::from_millis(100));
        // The second, dropped after the first when the writer's state goes.
        let second = s.spawn(|| {
            let slow = GkSlowDrop;
            kind(&db.transaction(move |_| {
                let _ = &slow;
                Ok(())
            }))
        });
        thread::sleep(Duration::from_millis(100));
        shutdown(&db);
        let waiter = waiter.join().unwrap();
        let second = second.join().unwrap();
        release.store(true, Ordering::SeqCst);
        holder.join().unwrap();
        eprintln!("the waiting write: {waiter}; the waiting closure: {second}");
        assert_eq!(waiter, "WRITER_DEAD");
    });
}

/// The same without the sleeping destructor: a race the waiter loses often. Measured on f20c79b, 300 rounds each:
/// 12, 46 and 27 rounds with a wrong error on 12 cores; 59, 176 and 216 under `taskset -c 0`.
#[test]
fn callers_waiting_behind_a_transaction_at_shutdown_are_told_the_writer_is_dead() {
    static WRONG: AtomicUsize = AtomicUsize::new(0);
    const ROUNDS: usize = 300;
    for _ in 0..ROUNDS {
        let (_dir, db) = open();
        db.execute("CREATE TABLE t(a)", ()).unwrap();
        let holding = AtomicBool::new(false);
        let release = AtomicBool::new(false);
        let waiting = AtomicBool::new(false);
        thread::scope(|s| {
            let holder = s.spawn(|| {
                db.execute_batch("BEGIN IMMEDIATE").unwrap();
                holding.store(true, Ordering::SeqCst);
                while !release.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
            });
            while !holding.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            let waiter = s.spawn(|| {
                waiting.store(true, Ordering::SeqCst);
                kind(&db.execute("INSERT INTO t VALUES (3)", ()))
            });
            while !waiting.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(1));
            }
            thread::sleep(Duration::from_millis(3));
            shutdown(&db);
            if waiter.join().unwrap() != "WRITER_DEAD" {
                WRONG.fetch_add(1, Ordering::SeqCst);
            }
            release.store(true, Ordering::SeqCst);
            holder.join().unwrap();
        });
    }
    let wrong = WRONG.load(Ordering::SeqCst);
    assert_eq!(
        wrong, 0,
        "{wrong} of {ROUNDS} waiters were told of a panic that never was"
    );
}

// ============================================================================
// Closures whose destructor panics, refused at a shutdown
// ============================================================================

struct GkPanicsOnDrop;

impl Drop for GkPanicsOnDrop {
    fn drop(&mut self) {
        panic!("expected by the test: a destructor");
    }
}

type GkAnswer = GkReplyReceiver<Result<GkSqliteWriteOutcome, GkSqliteError>>;

/// Sends a transaction whose closure panics as it is dropped unrun.
fn send_panicking(db: &GkSqliteDb) -> GkAnswer {
    let held = GkPanicsOnDrop;
    let closure = GkTransactionBody::new(move |_| {
        std::mem::forget(held);
        Ok(())
    });
    let (reply, answer) = GkReplySender::channel();
    let caller = GkCallerId::current();
    let sent = db.writer_sender().send(GkSqliteMsg::TransactionClosure {
        caller,
        closure,
        reply,
    });
    assert!(sent.is_ok(), "the writer takes the message");
    answer
}

/// Every one is answered, that the writer is gone, and each panic is told.
fn all_refused(db: &GkSqliteDb, answers: Vec<GkAnswer>) {
    let sent = answers.len();
    for answer in answers {
        let answer = match answer.wait_timeout(Duration::from_secs(10)) {
            Ok(answer) => answer.map_err(std::io::Error::from),
            Err(e) => Err(e.into()),
        };
        assert_eq!(
            kind(&answer),
            format!("{:?}", GkSqliteErrorCode::WRITER_DEAD)
        );
    }
    let errors = db.background_errors();
    for _ in 0..sent {
        let error = errors.take().expect("each panic is told");
        assert_eq!(error.error_code(), GkSqliteErrorCode::CLOSURE_DROP_PANICKED);
        assert!(
            error
                .to_string()
                .ends_with("expected by the test: a destructor")
        );
    }
    assert!(
        errors.take().is_none(),
        "and nothing else: the writer did not panic"
    );
}

/// They were dropped together: the second panic came while the first unwound, which ends the process.
#[test]
fn closures_that_panic_when_dropped_waiting_at_a_shutdown_are_each_told() {
    if !crate::fixtures::in_child(concat!(
        module_path!(),
        "::closures_that_panic_when_dropped_waiting_at_a_shutdown_are_each_told"
    )) {
        return;
    }
    let (_dir, db) = open();
    let _session = db.begin_session().unwrap();
    let answers = (0..3).map(|_| send_panicking(&db)).collect();
    shutdown(&db);
    all_refused(&db, answers);
}

/// Sent after the shutdown, they are still in the queue when the writer stops. The first panic leaked what was queued
/// behind it, and whoever waited for that waited for ever.
#[test]
fn closures_that_panic_when_dropped_in_the_queue_at_a_shutdown_are_each_told() {
    if !crate::fixtures::in_child(concat!(
        module_path!(),
        "::closures_that_panic_when_dropped_in_the_queue_at_a_shutdown_are_each_told"
    )) {
        return;
    }
    let (_dir, db) = open();
    let _session = db.begin_session().unwrap();
    // The writer is busy with a setting, which waits for no transaction, until all is sent.
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let (reply, stalled) = GkReplySender::channel();
    let sent = db.writer_sender().send(GkSqliteMsg::Connection {
        caller: GkCallerId::current(),
        closure: GkTransactionBody::new(move |_| {
            let _ = wait.recv();
            Ok(())
        }),
        reply,
        setting: true,
    });
    assert!(sent.is_ok(), "the writer takes the message");
    shutdown(&db);
    let answers = (0..3).map(|_| send_panicking(&db)).collect();
    go.send(()).unwrap();
    assert!(stalled.wait().unwrap().is_ok());
    all_refused(&db, answers);
}

// ============================================================================
// Bug 2 (low to medium: a wrong answer that looks right). `last_insert_rowid()` and `changes()` are wrong around
// a row callback: stale after a write made inside one, and zero when asked inside one.
// ============================================================================

/// Was: a row callback writes (`db.execute` from inside `query_row`'s closure; the README forbids only
/// reading again). The write is run, committed and reported rightly to the callback (rowid 30, 2 rows). After the
/// read returns, `db.last_insert_rowid()` and `db.changes()` still say (10, 1): the write before it.
///
/// Now: (30, 2), "the rowid the writer connection reported after this thread's last synchronous write"
///, which is also what rusqlite's connection says after the same calls.
#[test]
fn a_write_made_in_a_row_callback_is_the_threads_last_write() {
    let db = shared();
    db.execute(
        "CREATE TABLE written_in_callback(a INTEGER PRIMARY KEY, b)",
        (),
    )
    .unwrap();
    // Seen by this thread once, so that its text is not asked of the (busy) reader again: see bug 3.
    db.execute(
        "INSERT INTO written_in_callback VALUES (?1, 'y'), (?2, 'z')",
        (1, 2),
    )
    .unwrap();
    db.execute("INSERT INTO written_in_callback VALUES (10, 'x')", ())
        .unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), (10, 1));
    let reported = db
        .query_row(
            "SELECT a FROM written_in_callback WHERE a = 10",
            (),
            |row| {
                let a: i64 = row.get(0)?;
                let outcome = db
                    .execute(
                        "INSERT INTO written_in_callback VALUES (?1, 'y'), (?2, 'z')",
                        (a + 10, a + 20),
                    )
                    .unwrap();
                Ok((outcome.last_insert_rowid, outcome.rows))
            },
        )
        .unwrap();
    assert_eq!(reported, (30, 2), "the write itself is reported rightly");
    assert_eq!(
        (db.last_insert_rowid(), db.changes()),
        (30, 2),
        "the thread's last synchronous write was the one in the callback"
    );
}

/// Was: inside a row callback, `db.last_insert_rowid()` and `db.changes()` return (0, 0), whatever the
/// thread wrote before.
///
/// Now: (11, 2), the thread's last write; nothing was written since.
#[test]
fn the_threads_last_write_can_be_asked_inside_a_row_callback() {
    let db = shared();
    db.execute(
        "CREATE TABLE asked_in_callback(a INTEGER PRIMARY KEY, b)",
        (),
    )
    .unwrap();
    db.execute(
        "INSERT INTO asked_in_callback VALUES (10, 'x'), (11, 'y')",
        (),
    )
    .unwrap();
    assert_eq!((db.last_insert_rowid(), db.changes()), (11, 2));
    let inside = db
        .query_row("SELECT a FROM asked_in_callback WHERE a = 10", (), |_| {
            Ok((db.last_insert_rowid(), db.changes()))
        })
        .unwrap();
    assert_eq!(inside, (11, 2));
}

// ============================================================================
// Bug 3 (low: behaviour that depends on a cache). Whether a row callback may write depends on whether the thread
// has run that SQL text before.
// ============================================================================

/// Was: the same `INSERT` from the same row callback is refused with `InvalidInput("a read callback must
/// not read from the database again")` when the thread has not run that text before, and runs when it has. The
/// thread's cache of classifications is emptied when it reaches 4096 texts, so a write that
/// worked from a callback can start to fail later, for no reason the caller can see.
///
/// Now: one answer for one call. By the README ("a row callback must not read from the database again") a
/// write is allowed; the error names a read the caller did not make.
#[test]
fn a_write_from_a_row_callback_does_not_depend_on_what_the_thread_ran_before() {
    let db = shared();
    db.execute(
        "CREATE TABLE unseen_in_callback(a INTEGER PRIMARY KEY, b)",
        (),
    )
    .unwrap();
    db.execute("INSERT INTO unseen_in_callback VALUES (1, 'x')", ())
        .unwrap();
    let write_in_callback = |sql: &str| {
        db.query_row("SELECT a FROM unseen_in_callback WHERE a = 1", (), |_| {
            Ok(kind(&db.execute(sql, ())))
        })
        .unwrap()
    };
    let unseen = write_in_callback("INSERT INTO unseen_in_callback(b) VALUES ('first')");
    db.execute("INSERT INTO unseen_in_callback(b) VALUES ('second')", ())
        .unwrap();
    let seen = write_in_callback("INSERT INTO unseen_in_callback(b) VALUES ('second')");
    eprintln!("a text the thread never ran: {unseen}; one it ran before: {seen}");
    assert_eq!(unseen, seen);
}
