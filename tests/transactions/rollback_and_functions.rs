//! A `ROLLBACK` of the writer's own that fails (refused, or cancelled by an interrupt meant for the statement before
//! it) leaves no transaction behind; a function registered again, or removed, is the same on readers and writer.

// Built with the features its cases need: `just verify` runs the tests with all of them.
#![cfg(all(feature = "hooks", feature = "functions"))]

use crate::fixtures::open_in;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteError, rusqlite};
use rusqlite::functions::FunctionFlags;
use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

fn kind<T>(r: &Result<T, GkSqliteError>) -> String {
    match r {
        Ok(_) => "Ok".into(),
        Err(e) => format!("Err({e})"),
    }
}

/// The ids in table `t` of the file, read by plain rusqlite on a connection of its own: what is committed.
fn file_ids(dir: &tempfile::TempDir, name: &str) -> Vec<i64> {
    let conn = rusqlite::Connection::open(dir.path().join(name)).unwrap();
    let mut stmt = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[cfg(feature = "hooks")]
mod denied {
    use super::*;
    pub static DENY: AtomicBool = AtomicBool::new(false);

    /// An authorizer with a switch: while it is on, transaction control is denied.
    pub fn authorizer(ctx: rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization {
        use rusqlite::hooks::{AuthAction, Authorization};
        if DENY.load(Ordering::SeqCst) && matches!(ctx.action, AuthAction::Transaction { .. }) {
            return Authorization::Deny;
        }
        Authorization::Allow
    }
}
/// An authorizer that starts refusing transaction control while a closure's transaction is open makes the writer's
/// own `ROLLBACK` fail. The writer must not go on as if it had worked: a plain write would run inside the leftover
/// transaction, be answered `Ok`, and be lost at the next `BEGIN`. Nothing is acknowledged before it is committed.
#[cfg(feature = "hooks")]
#[test]
fn a_rollback_the_authorizer_denies_leaves_no_transaction_behind() {
    use denied::{DENY, authorizer};
    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "denied.db", GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    DENY.store(false, Ordering::SeqCst);
    db.authorizer(Some(authorizer)).unwrap();

    // The closure fails after the application started denying transaction control: the writer rolls it back.
    let failed: Result<(), _> = db.transaction(|conn| {
        conn.execute("INSERT INTO t VALUES (1)", ())?;
        DENY.store(true, Ordering::SeqCst);
        Err(GkSqliteError {
            code: GkSqliteErrorCode::INVALID_INPUT,
            cause: GkErrorCause::Text("the closure gives up"),
        })
    });
    assert!(failed.is_err());
    DENY.store(false, Ordering::SeqCst);

    // The writer sleeps with "nothing open": these run on the calling threads, through the seat.
    thread::sleep(Duration::from_millis(50));
    let second = db.execute("INSERT INTO t VALUES (2)", ());
    let third = thread::scope(|scope| {
        scope
            .spawn(|| db.execute("INSERT INTO t VALUES (3)", ()))
            .join()
            .unwrap()
    });
    let committed = file_ids(&dir, "denied.db");
    let seen: Vec<i64> = db
        .query_map("SELECT id FROM t ORDER BY id", (), |r| r.get(0))
        .unwrap();
    // A write that needs a transaction of the writer's own: it finds the stray one, and rolls everything back.
    let fourth = db.transaction(|conn| Ok(conn.execute("INSERT INTO t VALUES (4)", ())?));
    let after = file_ids(&dir, "denied.db");
    println!(
        "second {}, third {}; committed {committed:?}, reader sees {seen:?}; fourth {}; committed in the end \
         {after:?}",
        kind(&second),
        kind(&third),
        kind(&fourth)
    );
    assert!(
        second.is_ok() && third.is_ok(),
        "the authorizer allows again"
    );
    assert_eq!(
        committed,
        [2, 3],
        "writes answered Ok are committed, and the failed closure's row is not; the reader sees {seen:?}; then a \
         closure was answered {} and the file holds {after:?}",
        kind(&fourth)
    );
    assert_eq!(after, [2, 3, 4], "fourth was answered {}", kind(&fourth));
}

/// BUG (data correctness; the same root as above, by a race: on 3fd3fbf this test failed in 20 runs of 20, each
/// losing between 3 and 150 acknowledged writes of about 4000). What happens: `get_interrupt_handle().interrupt()` from another thread lands on the writer's own
/// `ROLLBACK` (then seen in the log as "SQLite ROLLBACK failed: ... interrupted"; an interrupted `ROLLBACK` rolls
/// nothing back). The `ROLLBACK`
/// fails with `interrupted`, `GkWriter::rollback` only reported it and the
/// writer goes on with its connection inside the failed closure's transaction: the next plain write is answered
/// `Ok` without being committed, as in the test above.
/// The 3fd3fbf fix exempts the writer's own statements from a `progress_handler` (`runs_own_statement`), but not
/// from `interrupt()`.
/// Expected: after any number of interrupts, a write answered `Ok` is in the file and the writer connection is in no
/// transaction once a failed closure has been answered.
#[test]
fn an_interrupt_that_lands_on_the_writers_rollback_leaves_no_transaction_behind() {
    static STOP: AtomicBool = AtomicBool::new(false);
    STOP.store(false, Ordering::SeqCst);
    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "interrupted.db", GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
        .unwrap();
    let rounds = 20_000i64;
    let (acknowledged, strays) = thread::scope(|scope| {
        let db = &db;
        scope.spawn(move || {
            let handle = db.get_interrupt_handle();
            while !STOP.load(Ordering::SeqCst) {
                handle.interrupt();
            }
        });
        let mut acknowledged = Vec::new();
        // Closures that found the connection inside a transaction left by the one before.
        let mut strays = 0;
        for round in 1..=rounds {
            // A closure that fails: the writer rolls its transaction back.
            let failed: Result<(), _> = db.transaction(|conn| {
                conn.execute("INSERT INTO t VALUES (0)", ())?;
                Err(GkSqliteError {
                    code: GkSqliteErrorCode::INVALID_INPUT,
                    cause: GkErrorCause::Text("the closure gives up"),
                })
            });
            if kind(&failed).contains("within a transaction") {
                strays += 1;
            }
            // A plain write: interrupted (an error, which is fine), or answered Ok.
            if db.execute("INSERT INTO t VALUES (?1)", (round,)).is_ok() {
                acknowledged.push(round);
            }
        }
        STOP.store(true, Ordering::SeqCst);
        (acknowledged, strays)
    });
    // With no interrupt any more: whatever is still open is rolled back by the next closure, or committed by it.
    let _ = db.transaction(|_| Ok(()));
    let committed = file_ids(&dir, "interrupted.db");
    let lost: Vec<i64> = acknowledged
        .iter()
        .copied()
        .filter(|id| !committed.contains(id))
        .collect();
    println!(
        "{} of {rounds} plain writes answered Ok; {} of them are not in the file; {strays} closures found a \
         transaction nobody held; row 0 (only ever written by failed closures) in the file: {}",
        acknowledged.len(),
        lost.len(),
        committed.contains(&0)
    );
    assert!(
        lost.is_empty() && !committed.contains(&0),
        "{} writes answered Ok are not in the file (the first: {:?}); the failed closures' row is in the file: {}; \
         {strays} closures found the writer connection inside a transaction nobody held",
        lost.len(),
        lost.first(),
        committed.contains(&0)
    );
}

/// BUG (wrong rows on readers; deterministic; a regression: the three registrations had one key before). What
/// happens: `function_key` now keys a function's registrations by text encoding too, but a
/// keyed registration replaces the older one of its key IN PLACE in the setup list, so a reader that replays the
/// list applies the registrations in another order than the writer ran them. SQLite does not keep the encodings
/// apart as the key assumes: `remove_function` (keyed as UTF-8) makes the function unusable whatever other encoding
/// is registered, and a registration for "any" encoding replaces the UTF-8 one.
///
/// Here: `h` is registered for UTF-8, then for UTF-16LE, then removed. On the writer, as on rusqlite (checked
/// below), `h()` is gone. The list is `[utf8: remove, utf16le: h]`: a reader applies the removal first (a no-op),
/// then registers the UTF-16LE one, and `SELECT h()` answers 2 there.
/// Expected: every connection answers as the writer, and as rusqlite: no such function.
#[cfg(feature = "functions")]
#[test]
fn a_removed_function_is_gone_on_the_readers_too() {
    let utf8 = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    let utf16 = FunctionFlags::SQLITE_UTF16LE | FunctionFlags::SQLITE_DETERMINISTIC;

    // rusqlite, for what is right.
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.create_scalar_function("h", 0, utf8, |_| Ok(1i64))
        .unwrap();
    conn.create_scalar_function("h", 0, utf16, |_| Ok(2i64))
        .unwrap();
    conn.remove_function("h", 0).unwrap();
    let rusqlite_says = conn.query_row("SELECT h()", [], |r| r.get::<_, i64>(0));
    assert!(rusqlite_says.is_err(), "rusqlite: {rusqlite_says:?}");

    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "functions.db", GkSqliteConfig::default());
    db.create_scalar_function("h", 0, utf8, |_| Ok(1i64))
        .unwrap();
    db.create_scalar_function("h", 0, utf16, |_| Ok(2i64))
        .unwrap();
    db.remove_function("h", 0).unwrap();
    let writer =
        db.writer_connection(|c| Ok(c.query_row("SELECT h()", [], |r| r.get::<_, i64>(0))?));
    let reader = db.query_row("SELECT h()", (), |r| r.get::<_, i64>(0));
    println!("writer: {}, reader: {reader:?}", kind(&writer));
    assert!(writer.is_err(), "the writer has no h(), as rusqlite");
    assert!(
        reader.is_err(),
        "a reader still answers h() = {reader:?} after remove_function, while the writer and rusqlite have no such \
         function"
    );
}

/// BUG (wrong rows on readers; deterministic; a regression, as above). `f` is registered for UTF-8 (answers 1), then
/// with `SQLITE_ANY` (answers 2; SQLite registers it for UTF-8, UTF-16LE and UTF-16BE, replacing the first), then
/// for UTF-8 again (answers 3). rusqlite and the writer answer 3, the latest. The setup list is `[utf8: 3, any: 2]`
/// (the third call replaced the first in place), so every reader registers 3 and then 2 over it: `SELECT f()`
/// answers 2 on a reader.
/// Expected: 3 everywhere. Cause: `function_key`, connection_api.rs:44-61 (the `"any"` key).
#[cfg(feature = "functions")]
#[test]
fn the_latest_registration_of_a_function_answers_on_the_readers_too() {
    let utf8 = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    let any = FunctionFlags::from_bits_retain(rusqlite::ffi::SQLITE_ANY)
        | FunctionFlags::SQLITE_DETERMINISTIC;

    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.create_scalar_function("f", 0, utf8, |_| Ok(1i64))
        .unwrap();
    conn.create_scalar_function("f", 0, any, |_| Ok(2i64))
        .unwrap();
    conn.create_scalar_function("f", 0, utf8, |_| Ok(3i64))
        .unwrap();
    let rusqlite_says: i64 = conn.query_row("SELECT f()", [], |r| r.get(0)).unwrap();
    assert_eq!(rusqlite_says, 3);

    let dir = crate::fixtures::tempdir();
    let db = open_in(&dir, "functions.db", GkSqliteConfig::default());
    db.create_scalar_function("f", 0, utf8, |_| Ok(1i64))
        .unwrap();
    db.create_scalar_function("f", 0, any, |_| Ok(2i64))
        .unwrap();
    db.create_scalar_function("f", 0, utf8, |_| Ok(3i64))
        .unwrap();
    let writer: i64 = db
        .writer_connection(|c| Ok(c.query_row("SELECT f()", [], |r| r.get(0))?))
        .unwrap();
    let reader: i64 = db.query_row("SELECT f()", (), |r| r.get(0)).unwrap();
    assert_eq!(writer, 3, "the writer answers as rusqlite");
    assert_eq!(
        reader, 3,
        "a reader answers with an older registration than the writer ({writer}) and rusqlite ({rusqlite_says})"
    );
}
