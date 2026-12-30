//! The mirrored `Connection` API at its edges: a progress handler that cancels, functions registered with and without
//! an encoding, attached databases, a backup onto the database itself, a writer stack too small to run on.

// Built with the features its cases need, together: `just verify` runs the tests with all of them.
#![cfg(all(
    feature = "hooks",
    feature = "functions",
    feature = "backup",
    feature = "blob",
    feature = "serialize"
))]

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb, GkThreadOptions, rusqlite};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

fn open_at(path: &std::path::Path) -> GkArc<GkSqliteDb> {
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    db.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, data BLOB)")
        .unwrap();
    db
}

fn count(conn: &rusqlite::Connection, filter: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM t WHERE {filter}"), [], |r| {
        r.get(0)
    })
    .unwrap()
}

// ============================================================================
// 1. CRITICAL: a progress handler that says "stop" during the writer's own BEGIN / ROLLBACK / COMMIT leaves the writer
//    connection inside a transaction nobody holds; every later write is acknowledged and never committed.
// ============================================================================
//
// What happens: `progress_handler(n, Some(h))` is the documented way to cancel statements. SQLite also asks the handler
// when a statement *returns* (vdbe.c, `vdbe_return:`), so `BEGIN IMMEDIATE`, `ROLLBACK`, `ROLLBACK TO` and `COMMIT`
// can come back `SQLITE_INTERRUPT` with the transaction still (or already) open. The writer takes a failed control
// statement at its word:
//   -  (`join_batch`): `exec_cached(BEGIN IMMEDIATE)?` returns the error, `batch_len` stays 0, the
//     connection is in a transaction.
//   -  (`transaction`): the same for a closure's BEGIN.
//   -  (`rollback`) and  (`sp_rollback`): a failed ROLLBACK is reported and forgotten.
// From then on the connection is not in autocommit, `batch_len == 0` and there is no lease. A plain `execute` then
// runs through `run_alone` , the seat) or `script` : `execute_one` runs the INSERT
// inside the orphan transaction, `publish`  sees `!committed && !is_autocommit()` and answers `Ok`.
// Nothing ever commits it: the rows are invisible to every reader (the writing thread's own included: no
// read-your-writes) and are rolled back when the database drops. `script` may also lease the writer to the caller
// (`hold_for`), so that `in_transaction()` turns true for a thread that never sent BEGIN and other threads time out.
//
// Expected: a write that was answered `Ok` is in the file. Plain rusqlite with the same handler and plain `execute`s
// loses none (measured in the second test); the BEGIN here is the crate's own.

/// How many cases of a sweep run at once.
const LANES: usize = 8;

/// The handler's state of one lane: cases that run beside each other do not count each other's calls.
struct GkCancel {
    calls: AtomicU64,
    from: AtomicU64,
    on: AtomicBool,
}

impl GkCancel {
    const fn new() -> Self {
        Self {
            calls: AtomicU64::new(0),
            from: AtomicU64::new(0),
            on: AtomicBool::new(false),
        }
    }

    /// "Stop" from the `from`-th time it is asked while `on` is set: sweeping `from` tries every point of a call.
    fn asked(&self) -> bool {
        self.on.load(Ordering::SeqCst)
            && self.calls.fetch_add(1, Ordering::SeqCst) >= self.from.load(Ordering::SeqCst)
    }
}

/// Runs every case, shared out over the lanes, and returns what the cases found.
fn sweep(
    lanes: &'static [GkCancel; LANES],
    cases: &[(&'static str, i32, u64)],
    run: impl Fn(&'static GkCancel, (&'static str, i32, u64)) -> Option<String> + Sync,
) -> Vec<String> {
    thread::scope(|s| {
        let running: Vec<_> = lanes
            .iter()
            .enumerate()
            .map(|(at, lane)| {
                let run = &run;
                s.spawn(move || {
                    let mine = cases.iter().skip(at).step_by(LANES);
                    mine.filter_map(|case| run(lane, *case)).collect::<Vec<_>>()
                })
            })
            .collect();
        running
            .into_iter()
            .flat_map(|r| r.join().unwrap())
            .collect()
    })
}

/// Every variant, with every number of operations between two questions, cancelled from each of 40 of them.
fn cases(all_ops: &[i32]) -> Vec<(&'static str, i32, u64)> {
    let mut cases = Vec::new();
    for variant in ["execute_many", "execute_batch"] {
        for ops in all_ops {
            cases.extend((0..40).map(|from| (variant, *ops, from)));
        }
    }
    cases
}

/// Runs one cancelled multi-statement write, then five plain writes with the handler quiet again. Returns
/// (the cancelled call succeeded, rows of it in the file, later writes acknowledged, later writes in the file,
/// later writes the writing thread could read back).
#[cfg(feature = "hooks")]
fn cancelled_then_later(
    cancel: &'static GkCancel,
    (variant, ops, from): (&str, i32, u64),
) -> (bool, i64, i64, i64, i64) {
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("api.db");
    let db = open_at(&path);
    db.progress_handler(ops, Some(move || cancel.asked()))
        .unwrap();
    cancel.calls.store(0, Ordering::SeqCst);
    cancel.from.store(from, Ordering::SeqCst);
    cancel.on.store(true, Ordering::SeqCst);
    let first = match variant {
        "execute_batch" => db
            .execute_batch("INSERT INTO t(id) VALUES (1); INSERT INTO t(id) VALUES (2);")
            .map(drop),
        _ => db
            .execute_many("INSERT INTO t(id) VALUES (?1)", [(1,), (2,)])
            .map(drop),
    };
    cancel.on.store(false, Ordering::SeqCst);
    let acknowledged = (10..15)
        .filter(|id| db.execute("INSERT INTO t(id) VALUES (?1)", (*id,)).is_ok())
        .count() as i64;
    let read_back: i64 = db
        .query_row("SELECT count(*) FROM t WHERE id >= 10", (), |r| r.get(0))
        .unwrap();
    drop(db);
    let file = rusqlite::Connection::open(&path).unwrap();
    (
        first.is_ok(),
        count(&file, "id < 10"),
        acknowledged,
        count(&file, "id >= 10"),
        read_back,
    )
}

#[cfg(feature = "hooks")]
#[test]
fn writes_acknowledged_after_a_cancelled_call_are_committed() {
    static CANCELS: [GkCancel; LANES] = [const { GkCancel::new() }; LANES];
    let lost = sweep(&CANCELS, &cases(&[1, 2, 3, 4, 5, 7, 8]), |cancel, case| {
        let (_, _, acknowledged, in_file, read_back) = cancelled_then_later(cancel, case);
        let (variant, ops, from) = case;
        (acknowledged != in_file || acknowledged != read_back).then(|| {
            format!(
                "{variant} ops={ops} from={from}: {acknowledged} acknowledged, {read_back} read back by the writing \
                 thread, {in_file} in the file after the database dropped"
            )
        })
    });
    // On f20c79b: 40 to 80 of the 560 cases on every run (which ones varies with whether the caller or the writer
    // thread ran the statement), e.g. `execute_many ops=1 from=2: 5 acknowledged, 5 read back, 0 in the file`.
    assert!(
        lost.is_empty(),
        "{} cases lost acknowledged writes:\n{}",
        lost.len(),
        lost.join("\n")
    );
}

/// The same loss with nothing but plain `execute` from six threads (the BEGIN that is interrupted is the shared
/// batch's), beside plain rusqlite doing the same writes on one connection with the same handler.
/// On f20c79b: rusqlite 0 lost; the crate lost some on 6 of 6 runs, from 9 of 1958 to 5952 of 11310 acknowledged
/// writes (how many depends on how early the first BEGIN is interrupted).
#[cfg(feature = "hooks")]
#[test]
fn plain_writes_from_several_threads_are_not_lost_under_a_cancelling_progress_handler() {
    static ASKED: AtomicU64 = AtomicU64::new(0);
    fn flaky() -> bool {
        ASKED.fetch_add(1, Ordering::Relaxed) % 50 == 1
    }
    const SQL: &str = "INSERT INTO w VALUES (?1, ?2)";

    // rusqlite: the baseline.
    let dir = crate::fixtures::tempdir();
    let mut conn = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE w(th INTEGER, i INTEGER)")
        .unwrap();
    conn.progress_handler(20, Some(flaky)).unwrap();
    let ok: Vec<bool> = (0..2000_i64)
        .map(|i| conn.execute(SQL, (0, i)).is_ok())
        .collect();
    conn.progress_handler(0, None::<fn() -> bool>).unwrap();
    // For the look at every row below.
    conn.execute_batch("CREATE INDEX wi ON w(th, i)").unwrap();
    let present = |th: i64, i: i64| -> i64 {
        conn.query_row(
            "SELECT count(*) FROM w WHERE th = ?1 AND i = ?2",
            (th, i),
            |r| r.get(0),
        )
        .unwrap()
    };
    let rusqlite_lost = (0..2000)
        .filter(|&i| ok[i as usize] && present(0, i) != 1)
        .count();
    assert_eq!(rusqlite_lost, 0, "rusqlite itself lost acknowledged writes");

    // The crate.
    let path = dir.path().join("api.db");
    let db = open_at(&path);
    db.execute_batch("CREATE TABLE w(th INTEGER, i INTEGER)")
        .unwrap();
    db.progress_handler(20, Some(flaky)).unwrap();
    let results: Vec<Vec<bool>> = thread::scope(|s| {
        let writers: Vec<_> = (0..6_i64)
            .map(|th| {
                let db = &db;
                s.spawn(move || {
                    (0..2000_i64)
                        .map(|i| db.execute(SQL, (th, i)).is_ok())
                        .collect::<Vec<bool>>()
                })
            })
            .collect();
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    drop(db);
    let file = rusqlite::Connection::open(&path).unwrap();
    file.execute_batch("CREATE INDEX wi ON w(th, i)").unwrap();
    let mut lost = 0;
    let mut acknowledged = 0;
    for (th, oks) in results.iter().enumerate() {
        for (i, ok) in oks.iter().enumerate() {
            if *ok {
                acknowledged += 1;
                let n: i64 = file
                    .query_row(
                        "SELECT count(*) FROM w WHERE th = ?1 AND i = ?2",
                        (th as i64, i as i64),
                        |r| r.get(0),
                    )
                    .unwrap();
                lost += usize::from(n != 1);
            }
        }
    }
    assert_eq!(
        lost, 0,
        "{lost} of {acknowledged} writes answered Ok are not in the file (rusqlite lost {rusqlite_lost})"
    );
}

// ============================================================================
// 2. HIGH: `execute_many` ("all rows or none") and `execute_batch` ("kept whole or not at all") are told they failed
//    and half of their rows is committed.
// ============================================================================
//
// Same family as 1: the writer's undo is itself failed by the handler, and the writer goes on as if it had worked.
// Measured: the call is answered `Err`, and one of its two rows is in the file afterwards. Read from the code (not
// traced step by step): the write's own statement is interrupted; `sp_rollback`  runs
// `ROLLBACK TO`, which the handler fails too, then `ROLLBACK`, which it fails as well ("SQLite ROLLBACK failed" is
// reported, , and returns `false`; `execute_write_isolated` drops that answer
// (`let _ = sp_rollback(conn)`, . `settle`  finds the connection still in the
// transaction, answers the error, and the batch, with the first row in it, is committed by the next `flush`. Plain
// rusqlite, measured: with the handler saying "stop", `ROLLBACK TO` and `ROLLBACK` come back `interrupted` with the
// transaction untouched in 115 and 57 of 180 tries.
//
// Expected: after `Err`, none of the call's rows is in the file (README: "`execute_many`: all rows or none";
// RUSQLITE_PARITY.md: "The batch is one transaction, kept whole or not at all"). A call that failed with *both* rows
// kept is not counted: that is SQLite reporting an interrupt after the COMMIT, which rusqlite shows too.
#[cfg(feature = "hooks")]
#[test]
fn a_cancelled_execute_many_or_batch_keeps_all_rows_or_none() {
    static CANCELS: [GkCancel; LANES] = [const { GkCancel::new() }; LANES];
    let mut half = Vec::new();
    // Which thread runs the statement (the caller, through the seat, or the writer) is a matter of timing, and decides
    // which cases show it: the sweep is repeated, up to five times, until one does. On f20c79b the test fails on 9 runs
    // of 10 (one round alone: 12 of 20), e.g. `execute_batch ops=2 from=7: answered Err, 1 of its 2 rows in the file`.
    for _round in 0..5 {
        half = sweep(&CANCELS, &cases(&[1, 2, 3]), |cancel, case| {
            let (ok, kept, ..) = cancelled_then_later(cancel, case);
            let (variant, ops, from) = case;
            (kept == 1).then(|| {
                format!(
                    "{variant} ops={ops} from={from}: answered {}, 1 of its 2 rows in the file",
                    if ok { "Ok" } else { "Err" }
                )
            })
        });
        if !half.is_empty() {
            break;
        }
    }
    assert!(half.is_empty(), "{}", half.join("\n"));
}

// ============================================================================
// 3. HIGH (wrong rows): a function registered with flags that name no text encoding (`SQLITE_DETERMINISTIC` alone, or
//    `FunctionFlags::empty()`) is keyed apart from the UTF-8 one, though SQLite treats the two as the same function.
// ============================================================================
//
// Cause: `function_key`  keys a registration by `flags.bits() & 0x07`. SQLite takes encoding
// 0 for `SQLITE_UTF8` (sqlite3CreateFunc: `default: enc = SQLITE_UTF8`), so `…/0` and `…/1` are one function in SQLite
// and two keys in the setup list. `remove_function`  always uses the `…/1` key. A keyed
// registration takes the *place* of the one it replaces (`GkSetupList::push`), so the readers replay the
// registrations in another order than the writer ran them.

/// create(no encoding) ; remove ; create(no encoding) again: the second create takes the first one's place in the
/// list, *before* the remove, so every reader ends without the function. rusqlite: the function is there, and
/// answers 2.
#[cfg(feature = "functions")]
#[test]
fn a_function_registered_without_an_encoding_flag_survives_remove_and_create_again() {
    use rusqlite::functions::FunctionFlags;
    let flags = FunctionFlags::SQLITE_DETERMINISTIC;

    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain
        .create_scalar_function("f", 0, flags, |_| Ok(1_i64))
        .unwrap();
    plain.remove_function("f", 0).unwrap();
    plain
        .create_scalar_function("f", 0, flags, |_| Ok(2_i64))
        .unwrap();
    let expected: i64 = plain.query_row("SELECT f()", [], |r| r.get(0)).unwrap();
    assert_eq!(expected, 2);

    let dir = crate::fixtures::tempdir();
    let db = open_at(&dir.path().join("api.db"));
    db.create_scalar_function("f", 0, flags, |_| Ok(1_i64))
        .unwrap();
    db.remove_function("f", 0).unwrap();
    db.create_scalar_function("f", 0, flags, |_| Ok(2_i64))
        .unwrap();
    // On f20c79b: `no such function: f`, on this thread and on every other; a write that calls f() fails as well,
    // because its text is classified on the reader.
    let got = db.query_row("SELECT f()", (), |r| r.get::<_, i64>(0));
    assert_eq!(got.ok(), Some(expected));
}

/// create(no encoding) -> 1 ; create(UTF8) -> 2 ; create(no encoding) -> 3. rusqlite and the crate's writer answer 3
/// (the last registration); every reader answers 2.
#[cfg(feature = "functions")]
#[test]
fn readers_and_the_writer_answer_with_the_same_implementation_of_a_function() {
    use rusqlite::functions::FunctionFlags;
    let (none, utf8) = (
        FunctionFlags::SQLITE_DETERMINISTIC,
        FunctionFlags::SQLITE_UTF8,
    );

    let plain = rusqlite::Connection::open_in_memory().unwrap();
    plain
        .create_scalar_function("g", 0, none, |_| Ok(1_i64))
        .unwrap();
    plain
        .create_scalar_function("g", 0, utf8, |_| Ok(2_i64))
        .unwrap();
    plain
        .create_scalar_function("g", 0, none, |_| Ok(3_i64))
        .unwrap();
    let expected: i64 = plain.query_row("SELECT g()", [], |r| r.get(0)).unwrap();
    assert_eq!(expected, 3);

    let dir = crate::fixtures::tempdir();
    let db = open_at(&dir.path().join("api.db"));
    db.create_scalar_function("g", 0, none, |_| Ok(1_i64))
        .unwrap();
    db.create_scalar_function("g", 0, utf8, |_| Ok(2_i64))
        .unwrap();
    db.create_scalar_function("g", 0, none, |_| Ok(3_i64))
        .unwrap();
    let on_writer: i64 = db
        .transaction(|conn| Ok(conn.query_row("SELECT g()", [], |r| r.get(0))?))
        .unwrap();
    let on_reader: i64 = db.query_row("SELECT g()", (), |r| r.get(0)).unwrap();
    assert_eq!(on_writer, expected);
    // On f20c79b: left 2, right 3. The same SELECT gives another value inside `transaction` than outside it.
    assert_eq!(on_reader, expected);
}

// ============================================================================
// 4. MEDIUM: `blob_read`, `backup` and `serialize` take a schema name and work for `main` only: a table of an
//    attached database (or `temp`, for `blob_read`) is "no such table" / "unknown database", though every query of
//    the same table is sent to the writer and works, and `blob_write` works.
// ============================================================================
//
// Cause: the three run on this thread's reader unconditionally , which has no
// attached databases; they have no fallback to the writer such as `table_exists` has  and
// `classify_statement` has for queries . `refresh_schema` even expects the case (connection_api.rs:
// 472-476: "a schema this connection may lack: the writer is asked next") and nothing asks the writer next.
// rusqlite: all three work on an attached database (first half of the test).
#[cfg(all(feature = "blob", feature = "backup", feature = "serialize"))]
#[test]
fn blob_read_backup_and_serialize_answer_clearly_for_an_attached_database() {
    let dir = crate::fixtures::tempdir();
    let setup = "CREATE TABLE aux.b (id INTEGER PRIMARY KEY, d BLOB); INSERT INTO aux.b VALUES (1, x'01020304');";

    let mut plain = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
    plain
        .execute_batch(&format!(
            "ATTACH DATABASE '{}' AS aux; {setup}",
            dir.path().join("r_aux.db").display()
        ))
        .unwrap();
    assert_eq!(plain.blob_open("aux", "b", "d", 1, true).unwrap().len(), 4);
    plain
        .backup(
            "aux",
            dir.path().join("r_copy.db"),
            None::<fn(rusqlite::backup::Progress)>,
        )
        .unwrap();
    assert!(!plain.serialize("aux").unwrap().is_empty());

    let db = open_at(&dir.path().join("api.db"));
    db.execute(
        &format!(
            "ATTACH DATABASE '{}' AS aux",
            dir.path().join("api_aux.db").display()
        ),
        (),
    )
    .unwrap();
    db.execute_batch(setup).unwrap();
    // Queries and blob_write reach it.
    let n: i64 = db
        .query_row("SELECT length(d) FROM aux.b", (), |r| r.get(0))
        .unwrap();
    assert_eq!(n, 4);
    db.blob_write("aux", "b", "d", 1, |blob| Ok(blob.write_at(b"ab", 0)?))
        .unwrap();

    let read = db.blob_read("aux", "b", "d", 1, |blob| Ok(blob.len()));
    let backup = db.backup(
        "aux",
        dir.path().join("api_copy.db"),
        None::<fn(rusqlite::backup::Progress)>,
    );
    let bytes = db.serialize("aux").map(|bytes| bytes.len());
    // No reader has the attached database: `serialize` is made on the writer; the two that take a closure of this
    // thread's say so, instead of `no such table`.
    let refused = |e: &std::io::Error| e.error_code() == GkSqliteErrorCode::INVALID_INPUT;
    assert!(
        read.as_ref().is_err_and(refused) && backup.as_ref().is_err_and(refused) && bytes.is_ok(),
        "blob_read: {read:?}\nbackup: {backup:?}\nserialize: {bytes:?}"
    );
}

// ============================================================================
// 6. LOW (misuse, silent data loss): `backup` onto the database's own path while writes run answers `Ok` 200 times
//    and wipes acknowledged writes.
// ============================================================================
//
// Cause: `backup`  pins a read snapshot on this thread's reader and copies it to
// `dst_path` through a second connection rusqlite opens. When `dst_path` is the database itself, whatever the writer
// committed after the snapshot was taken is overwritten with the snapshot. Nothing compares `dst_path` with
// `self.path`. A rusqlite program with one connection has no writer beside its backup, so the call is a no-op there;
// here writes beside a backup are the documented case ("writes go on meanwhile").
// Expected: `InvalidInput`, or at least no loss.
#[cfg(feature = "backup")]
#[test]
fn a_backup_onto_the_database_itself_loses_no_acknowledged_write() {
    static STOP: AtomicBool = AtomicBool::new(false);
    static ACKNOWLEDGED: AtomicU64 = AtomicU64::new(0);
    let dir = crate::fixtures::tempdir();
    let path = dir.path().join("api.db");
    let db = open_at(&path);
    thread::scope(|s| {
        let db = &db;
        s.spawn(move || {
            let mut id = 0_i64;
            while !STOP.load(Ordering::SeqCst) {
                id += 1;
                let written = db.execute(
                    "INSERT INTO t(id, name) VALUES (?1, hex(randomblob(200)))",
                    (id,),
                );
                ACKNOWLEDGED.fetch_add(u64::from(written.is_ok()), Ordering::SeqCst);
            }
        });
        // Backups beside the writes, from its 100th acknowledged write to its 1100th.
        while ACKNOWLEDGED.load(Ordering::SeqCst) < 100 {
            thread::yield_now();
        }
        while ACKNOWLEDGED.load(Ordering::SeqCst) < 1100 {
            // Refusing it would be the fix; an error is fine.
            let _ = db.backup("main", &path, None::<fn(rusqlite::backup::Progress)>);
        }
        STOP.store(true, Ordering::SeqCst);
    });
    let acknowledged = ACKNOWLEDGED.load(Ordering::SeqCst) as i64;
    let present: i64 = db
        .query_row("SELECT count(*) FROM t", (), |r| r.get(0))
        .unwrap();
    // On f20c79b: e.g. 1100 acknowledged, 1 present (10 of 10 runs).
    assert_eq!(present, acknowledged);
}

// ============================================================================
// 7. LOW (debug builds): `GkThreadOptions::stack_size` has no floor; a small one aborts the whole process when the
//    writer opens its connection, instead of failing `open`.
// ============================================================================
//
// Cause: `GkSqliteConfig::validate`  does not look at `writer_thread`, and `spawn_thread`
//  hands any size to the OS, which rounds it up to its minimum (16 KiB). In the test profile
// the writer overflows that stack inside `open` for every size up to 32 KiB: "thread 'worker-0' has overflowed its
// stack", SIGABRT, all threads gone. 64 KiB and more survive `open`, a 900-deep expression and a 900-deep recursive
// trigger; in a release build 1 byte survives too. Expected: `InvalidInput` from `validate` below a floor.
#[test]
fn a_small_writer_stack_fails_open_instead_of_aborting_the_process() {
    // The child: opens with the stack size it was given.
    if let Ok(bytes) = std::env::var("HUNT_WRITER_STACK") {
        let dir = crate::fixtures::tempdir();
        let config = GkSqliteConfig {
            writer_thread: GkThreadOptions::default().stack_size(bytes.parse().unwrap()),
            ..Default::default()
        };
        let opened = GkSqliteDb::open(dir.path().join("a.db").to_str().unwrap(), config);
        if let Ok(db) = opened {
            db.execute("CREATE TABLE z (x)", ()).unwrap();
        }
        return;
    }
    for bytes in [1_usize, 16 << 10, 32 << 10] {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "api::edges::a_small_writer_stack_fails_open_instead_of_aborting_the_process",
            ])
            .env("HUNT_WRITER_STACK", bytes.to_string())
            .output()
            .unwrap();
        // A name that matches no test passes too.
        assert!(
            !String::from_utf8_lossy(&child.stdout).contains("running 0 tests"),
            "the child found no test of that name"
        );
        assert!(
            child.status.success(),
            "stack_size({bytes}): the process died: {:?}\n{}",
            child.status,
            String::from_utf8_lossy(&child.stderr)
                .lines()
                .filter(|line| line.contains("overflow"))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
}
