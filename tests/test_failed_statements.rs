//! A statement that fails and leaves rows behind that break a deferred foreign key, beside other callers' writes; a
//! removed function beside a variadic one; a read-only `execute` from a row callback.

use adaptif_gatotkaca_sqlite::{
    GkArc, GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqliteFuture, GkSqliteWriteOutcome,
};
use std::{
    future::Future,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

/// The standard library's `Wake` takes an `Arc`.
struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return v;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::park_timeout(Duration::from_millis(20));
    }
}

fn open_in(dir: &tempfile::TempDir, name: &str, config: GkSqliteConfig) -> GkArc<GkSqliteDb> {
    GkSqliteDb::open(dir.path().join(name).to_str().unwrap(), config).unwrap()
}

fn with_foreign_keys() -> GkSqliteConfig {
    GkSqliteConfig::builder()
        .on_connection_open(|c, _| {
            c.execute_batch("PRAGMA foreign_keys = ON")?;
            Ok(())
        })
        .build()
        .unwrap()
}

fn kind<T>(r: &Result<T, GkSqliteErrorEnum>) -> String {
    match r {
        Ok(_) => "Ok".into(),
        Err(GkSqliteErrorEnum::SqliteError(e)) => format!("Err({e})"),
        Err(e) => format!("Err({e:?})"),
    }
}

fn ints(db: &GkSqliteDb, sql: &str) -> Vec<i64> {
    db.query_map(sql, (), |r| r.get(0)).unwrap()
}

type GkWrite = Result<GkSqliteWriteOutcome, GkSqliteErrorEnum>;

/// Sends two statements so that the writer takes them in ONE batch (one `BEGIN IMMEDIATE` .. `COMMIT`), and returns
/// their answers. No timing is relied on: the writer is kept in a `writer_connection` closure until both are queued,
/// which is what a busy writer is at any moment under load.
fn in_one_batch(
    db: &GkSqliteDb,
    started: &'static AtomicBool,
    go: &'static AtomicBool,
    first: &str,
    second: &str,
) -> (GkWrite, GkWrite) {
    started.store(false, Ordering::SeqCst);
    go.store(false, Ordering::SeqCst);
    thread::scope(|s| {
        let busy = s.spawn(move || {
            db.writer_connection(move |_| {
                started.store(true, Ordering::SeqCst);
                while !go.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            })
            .unwrap()
        });
        while !started.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(1));
        }
        // Queued, in this order, behind the closure.
        let first: GkSqliteFuture<GkSqliteWriteOutcome> = db.execute_async(first.to_owned(), ());
        let second: GkSqliteFuture<GkSqliteWriteOutcome> = db.execute_async(second.to_owned(), ());
        go.store(true, Ordering::SeqCst);
        busy.join().unwrap();
        (block_on(first), block_on(second))
    })
}

const FK_SCHEMA: &str = "PRAGMA foreign_keys = ON;
     CREATE TABLE parent(id INTEGER PRIMARY KEY);
     CREATE TABLE child(a INTEGER UNIQUE, pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
     CREATE TABLE w(a INTEGER);
     INSERT INTO parent VALUES (1);
     INSERT INTO child VALUES (2, 1);";

/// Writes the row (1, 999), an orphan under a DEFERRED key, then fails on the UNIQUE of its second row. `OR FAIL`
/// keeps the rows written before the failure.
const ORPHANS: &str = "INSERT OR FAIL INTO child VALUES (1, 999), (2, 999)";

// Bug 1 (DATA CORRECTNESS: a write the caller was told failed is kept, beyond what rusqlite keeps).
//
// What happens: statement A (`INSERT OR FAIL`) is answered `Err(UNIQUE constraint failed)`. Its first row, an orphan
// under a deferred foreign key, stays in the writer's shared batch transaction. Statement B, queued behind it and
// taken into the same batch, inserts the missing parent. The batch's COMMIT now passes, and A's row is COMMITTED.
//
// Expected (plain rusqlite, run below): A fails and NOTHING of it is kept. On a connection of its own A is its own
// transaction: SQLite checks the deferred key when the failed statement ends, finds it broken and rolls the whole
// statement back (`FOREIGN KEY constraint failed`). B then inserts the parent; `child` holds only the row it had.
//
// Cause: writer.rs:1681, `if result.is_ok() && !self.conn.is_autocommit() && breaks_a_deferred_key(&self.conn)`.
// The "deferred key gets its own commit" rule (round 2) is applied to a write that SUCCEEDED only. A single `Execute`
// that fails runs with no savepoint (`execute_write_isolated`, writer.rs:1098: "SQLite already undoes a failed
// statement on its own"), which is not true of `OR FAIL` / `RAISE(FAIL)` (rows before the failure stay), nor of a
// statement a progress handler cancels at its very end (Bug 2b). `settle` answers the error and the
// batch goes on with the failed statement's rows, and its broken key, inside.
//
// Not a regression: the same on 9279ee1 (the round-2 fix did not cover a failed statement).
#[test]
fn rows_of_a_failed_statement_are_not_committed_when_a_later_write_mends_their_deferred_key() {
    static STARTED: AtomicBool = AtomicBool::new(false);
    static GO: AtomicBool = AtomicBool::new(false);
    const MENDS: &str = "INSERT INTO parent VALUES (999)";
    let dir = tempfile::tempdir().unwrap();
    let children = |conn: &rusqlite::Connection| -> Vec<i64> {
        conn.prepare("SELECT a FROM child ORDER BY a")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };

    // rusqlite, one connection, the same two statements.
    let plain = rusqlite::Connection::open(dir.path().join("plain.db")).unwrap();
    plain.execute_batch(FK_SCHEMA).unwrap();
    let plain_a = plain.execute(ORPHANS, []);
    let plain_b = plain.execute(MENDS, []);
    let plain_children = children(&plain);
    eprintln!("rusqlite: A {plain_a:?} | B {plain_b:?} | child rows {plain_children:?}");
    assert!(plain_a.is_err() && plain_b.is_ok());
    assert_eq!(
        plain_children,
        [2],
        "rusqlite keeps nothing of the failed statement"
    );

    let db = open_in(&dir, "crate.db", with_foreign_keys());
    db.execute_batch(FK_SCHEMA).unwrap();
    let (a, b) = in_one_batch(&db, &STARTED, &GO, ORPHANS, MENDS);
    drop(db);
    let kept = children(&rusqlite::Connection::open(dir.path().join("crate.db")).unwrap());
    eprintln!(
        "crate:    A {} | B {} | child rows {kept:?}",
        kind(&a),
        kind(&b)
    );
    assert!(a.is_err(), "A fails, as on rusqlite");
    assert!(b.is_ok(), "B is a valid write");
    assert_eq!(
        kept,
        plain_children,
        "A was answered {}, and its row (1, 999) is committed",
        kind(&a)
    );
}

// Bug 2a (a valid write is refused with another statement's error; no data is lost or wrongly kept).
//
// What happens: A as in Bug 1. B, in the same batch, is `INSERT INTO w VALUES (1)`: a table with no foreign key at
// all. B is answered `FOREIGN KEY constraint failed` and is not written.
//
// Expected (plain rusqlite, run below): A fails, B succeeds. DESIGN.md: "Each caller is answered as if it had a
// connection of its own".
//
// Cause: as Bug 1. A's orphan is still in the batch when B has
// run; `breaks_a_deferred_key` is then true for B, the innocent one, which is given "a commit of its own" that fails
// (`flush`, writer.rs:1794: with one write waiting "the failure is its own"). With two or more valid writes behind A
// the batch is run again and they succeed: it is the single one that is failed.
//
// Not a regression: the same on 9279ee1 (there the batch's COMMIT fails with B as its only write).
#[test]
fn a_valid_write_is_not_failed_for_the_orphan_of_a_failed_statement_in_its_batch() {
    static STARTED: AtomicBool = AtomicBool::new(false);
    static GO: AtomicBool = AtomicBool::new(false);
    const VALID: &str = "INSERT INTO w VALUES (1)";
    let dir = tempfile::tempdir().unwrap();

    let plain = rusqlite::Connection::open(dir.path().join("plain.db")).unwrap();
    plain.execute_batch(FK_SCHEMA).unwrap();
    let plain_a = plain.execute(ORPHANS, []);
    let plain_b = plain.execute(VALID, []);
    eprintln!("rusqlite: A {plain_a:?} | B {plain_b:?}");
    assert!(plain_a.is_err() && plain_b.is_ok());

    let db = open_in(&dir, "crate.db", with_foreign_keys());
    db.execute_batch(FK_SCHEMA).unwrap();
    let (a, b) = in_one_batch(&db, &STARTED, &GO, ORPHANS, VALID);
    let written = ints(&db, "SELECT count(*) FROM w")[0];
    eprintln!(
        "crate:    A {} | B {} | rows in w: {written}",
        kind(&a),
        kind(&b)
    );
    assert!(a.is_err());
    assert!(
        b.is_ok(),
        "`{VALID}` (no foreign key) was answered {}",
        kind(&b)
    );
    assert_eq!(written, 1);
}

// Bug 2b (the same, reached through a cancelling progress handler: the interaction the brief named).
//
// What happens: a plain orphan `INSERT` under a deferred key is cancelled by `progress_handler` at the END of the
// statement (SQLite asks the handler once more after the statement's last instruction: the row is written and the
// call still returns `interrupted`; plain rusqlite inside `BEGIN` shows the same: `Err(interrupted)`, the row in
// the open transaction). The orphan stays in the batch, and the valid write that shares the batch is answered
// `FOREIGN KEY constraint failed`.
//
// Expected: whatever the orphan is answered, `INSERT INTO w VALUES (1)` is not failed for a foreign key.
//
// Cause: as Bug 1/2a, writer.rs:1681 (`result.is_ok() &&`), writer.rs:1098 (no savepoint around one statement).
// The handler fires at its k-th call on the writer thread; every k is tried, so the test does not depend on how
// many instructions this SQLite needs (on this build: k = 16).
#[cfg(feature = "hooks")]
#[test]
fn a_valid_write_is_not_failed_for_an_orphan_cancelled_at_the_end_of_its_statement() {
    use std::sync::atomic::AtomicI64;
    static STARTED: AtomicBool = AtomicBool::new(false);
    static GO: AtomicBool = AtomicBool::new(false);
    static ARM: AtomicI64 = AtomicI64::new(0);
    /// Cancels at the `ARM`-th time it is asked on the writer thread, once.
    fn handler() -> bool {
        let on_writer = thread::current()
            .name()
            .is_some_and(|name| name.starts_with("sqlite-writer"));
        on_writer && ARM.load(Ordering::SeqCst) > 0 && ARM.fetch_sub(1, Ordering::SeqCst) == 1
    }
    const ORPHAN: &str = "INSERT INTO child VALUES (1, 999)";
    const VALID: &str = "INSERT INTO w VALUES (1)";
    let mut seen = Vec::new();
    let mut failed_for_a_key = Vec::new();
    for k in 1..=40_i64 {
        let dir = tempfile::tempdir().unwrap();
        let db = open_in(&dir, "crate.db", with_foreign_keys());
        db.execute_batch(FK_SCHEMA).unwrap();
        // Classified on this thread's reader before the handler is armed.
        let _ = db.execute(ORPHAN, ());
        db.execute(VALID, ()).unwrap();
        db.execute("DELETE FROM w", ()).unwrap();
        db.progress_handler(1, Some(handler)).unwrap();
        ARM.store(k, Ordering::SeqCst);
        let (orphan, valid) = in_one_batch(&db, &STARTED, &GO, ORPHAN, VALID);
        ARM.store(0, Ordering::SeqCst);
        db.progress_handler(0, None::<fn() -> bool>).unwrap();
        let line = format!("k={k}: orphan {} | valid {}", kind(&orphan), kind(&valid));
        if kind(&valid).contains("FOREIGN KEY") {
            failed_for_a_key.push(line.clone());
        }
        seen.push(line);
        assert!(orphan.is_err(), "the orphan is never acknowledged");
        assert_eq!(ints(&db, "SELECT count(*) FROM child WHERE pid = 999"), [0]);
    }
    eprintln!("{}", seen.join("\n"));
    assert!(
        failed_for_a_key.is_empty(),
        "`{VALID}` (no foreign key) was refused for the orphan of the statement before it:\n{}",
        failed_for_a_key.join("\n")
    );
}

// Bug 3 (wrong rows on readers / parity: a reader answers a query the writer and rusqlite refuse).
//
// What happens: `create g/0`, `create g/-1` (variadic), `remove g/0`. On rusqlite, and on the crate's WRITER,
// `SELECT g()` is now an error ("wrong number of arguments to function g()"): SQLite removes a function by leaving
// an entry without an implementation, which hides the variadic one for that number of arguments. A READER that had
// not applied `create g/0` before it was removed (every reader opened later, and every reader that did not read
// between the two calls) answers `SELECT g()` with 20, the variadic function: `query_row` on such a thread returns a
// value for a statement that fails inside the same thread's transaction (which runs on the writer).
//
// Expected: the readers answer as the writer and rusqlite do.
//
// Cause: connection_api.rs:839-848 with `function_key`: a removal REPLACES the creation of
// its key in the setup list, so a reader replays `remove_function` alone, and removing a function that the
// connection never had is a no-op in SQLite (no hiding entry is made). The key is right (operations on different
// (name, n_arg) commute); it is "the latest alone" that is not equivalent to "create, then remove".
// Suggested fix: when the removal replaces a creation of its key, replay on a reader "register a stub, then remove"
// (or keep that fact in the node), so that the hiding entry exists wherever it exists on the writer.
//
// Not a regression: the same on 9279ee1.
#[cfg(feature = "functions")]
#[test]
fn a_removed_function_hides_the_variadic_one_on_the_readers_as_on_the_writer() {
    use adaptif_gatotkaca_sqlite::rusqlite::functions::FunctionFlags;
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    const SQL: &str = "SELECT g()";
    fn ask(conn: &rusqlite::Connection) -> Result<i64, String> {
        conn.query_row(SQL, [], |r| r.get::<_, i64>(0))
            .map_err(|e| e.to_string())
    }

    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain
        .create_scalar_function("g", 0, flags, |_| Ok(10_i64))
        .unwrap();
    plain
        .create_scalar_function("g", -1, flags, |_| Ok(20_i64))
        .unwrap();
    plain.remove_function("g", 0).unwrap();
    let want = ask(&plain);
    eprintln!("rusqlite:   {want:?}");
    assert!(
        want.is_err(),
        "rusqlite: the removed g/0 hides the variadic g"
    );

    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "crate.db", GkSqliteConfig::default());
    // This thread's reader is open before the functions are made, and does not read between the calls.
    db.query_row("SELECT 1", (), |r| r.get::<_, i64>(0))
        .unwrap();
    db.create_scalar_function("g", 0, flags, |_| Ok(10_i64))
        .unwrap();
    db.create_scalar_function("g", -1, flags, |_| Ok(20_i64))
        .unwrap();
    db.remove_function("g", 0).unwrap();
    let on_writer = db.writer_connection(|c| Ok(ask(c))).unwrap();
    let old_reader = block_on(db.read(|c| Ok(ask(c)))).unwrap();
    let (new_reader, new_query_row) = thread::scope(|s| {
        s.spawn(|| {
            (
                block_on(db.read(|c| Ok(ask(c)))).unwrap(),
                db.query_row(SQL, (), |r| r.get::<_, i64>(0)),
            )
        })
        .join()
        .unwrap()
    });
    eprintln!(
        "writer:     {on_writer:?}\nold reader: {old_reader:?}\nnew reader: {new_reader:?}\nquery_row on a new thread: {}",
        match &new_query_row {
            Ok(v) => format!("Ok({v})"),
            Err(e) => format!("Err({e:?})"),
        }
    );
    assert!(on_writer.is_err(), "the writer answers as rusqlite");
    assert!(
        old_reader.is_err() && new_reader.is_err() && new_query_row.is_err(),
        "readers answer {SQL} with the variadic function: old reader {old_reader:?}, new reader {new_reader:?}; \
         rusqlite and the writer: {want:?}"
    );
}

#[test]
fn a_read_only_execute_in_a_row_callback_does_not_depend_on_what_the_thread_ran_before() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_in(&dir, "crate.db", GkSqliteConfig::default());
    db.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY, b); INSERT INTO t VALUES (1, 'x');")
        .unwrap();
    const SQL: &str = "SELECT a FROM t WHERE a > 100";
    let in_a_callback = || {
        db.query_row("SELECT 1", (), |_| Ok(kind(&db.execute(SQL, ()))))
            .unwrap()
    };
    let first = in_a_callback();
    let outside = kind(&db.execute(SQL, ()));
    let again = in_a_callback();
    eprintln!("in a callback: {first} | outside: {outside} | in a callback, again: {again}");
    assert_eq!(
        first, again,
        "the same call, before and after the thread ran the text outside a callback"
    );
}
