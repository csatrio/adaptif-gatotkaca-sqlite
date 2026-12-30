//! What a database keeps of the threads that used it: `GkSlotRegistry` and the queue's senders, through `GkSqliteDb`.

// ============================================================================
// Import Definition
// ============================================================================

use super::super::writing::queue::holds_sender;
use crate::GkArc;
use crate::contracts::*;
use std::thread;

// ============================================================================
// Tests
// ============================================================================

/// The slots of `db` that are linked, and the one or two owners of the registry itself: each slot holds the registry.
fn slots_at_most(db: &GkSqliteDb) -> u32 {
    GkArc::strong_count(&db.slots)
}

/// A thread whose only use of a database is its memory budget makes a slot too: it must be pruned.
#[test]
fn threads_that_only_set_their_memory_leave_no_slots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slots.db");
    let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    for _ in 0..100 {
        thread::scope(|scope| {
            scope
                .spawn(|| db.set_thread_reader_memory(None).unwrap())
                .join()
                .unwrap();
        });
    }
    // Nothing but the slots being made may ask for a prune: a message sent here would prune by itself. The pause
    // lets the writer finish the prunes asked for, so that the list is still while it is counted.
    thread::sleep(std::time::Duration::from_millis(200));
    let slots = slots_at_most(&db);
    assert!(slots < 10, "{slots}");
}

/// With the writer stopped by `close`, the threads that make slots unlink the closed ones themselves.
#[test]
fn threads_that_read_after_close_leave_no_slots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("closed.db");
    let mut db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
    GkSqliteDb::close(&mut db).unwrap();
    for _ in 0..100 {
        thread::scope(|scope| {
            scope
                .spawn(|| {
                    db.query_row("SELECT 1", (), |r| r.get::<_, i64>(0))
                        .unwrap()
                })
                .join()
                .unwrap();
        });
    }
    let slots = slots_at_most(&db);
    assert!(slots < 10, "{slots}");
}

/// A write that runs on the calling thread sends nothing: it frees the slabs of dropped databases all the same.
#[test]
fn a_write_on_the_calling_thread_frees_senders_of_dropped_databases() {
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let path = dir.path().join(name);
        GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap()
    };
    let (a, b) = (open("a.db"), open("b.db"));
    b.execute("CREATE TABLE t(x)", ()).unwrap();
    b.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    // Queued, so that this thread gets a sender of `a`'s queue.
    a.writer
        .sender()
        .send(GkSqliteMsg::Control {
            cmd: 0,
            arg: 0,
            reply: None,
        })
        .ok()
        .unwrap();
    let closed = a.writer.sender().queue_id();
    thread::scope(|scope| {
        scope.spawn(move || drop(a));
    });
    assert!(holds_sender(closed));
    // `b`'s writer sleeps: the write runs here.
    thread::sleep(std::time::Duration::from_millis(100));
    b.execute("INSERT INTO t VALUES (1)", ()).unwrap();
    assert!(!holds_sender(closed));
}
