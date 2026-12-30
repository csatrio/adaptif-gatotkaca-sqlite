//! `src/settings/setup.rs`. How many registrations a list holds, retired ones included, is told by what they captured.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkArc;
use crate::contracts::*;
use crate::setup::GkSetupList;
use rusqlite::Connection;
use std::{
    cell::Cell,
    sync::atomic::{AtomicU32, Ordering},
};

// ============================================================================
// Tests
// ============================================================================

thread_local! {
    /// The registrations of this test that are not freed yet. A test runs on a thread of its own, and frees them there.
    static ALIVE: Cell<usize> = const { Cell::new(0) };
}

/// Captured by a registration, to count it while it lives.
struct GkAlive;

impl GkAlive {
    fn new() -> Self {
        ALIVE.set(ALIVE.get() + 1);
        Self
    }
}

impl Drop for GkAlive {
    fn drop(&mut self) {
        ALIVE.set(ALIVE.get() - 1);
    }
}

fn logging(n: i64) -> GkArc<GkConnectionSetup> {
    let alive = GkAlive::new();
    GkConnectionSetup::new(move |conn: &mut Connection, _| {
        let _ = &alive;
        conn.execute("INSERT INTO log VALUES (?1)", [n]).map(drop)
    })
}

/// Adds a registration that takes the place of the one of its own key alone.
///
/// # Safety
/// As [`GkSetupList::push_over`].
unsafe fn push(list: &GkSetupList, key: Option<String>, setup: GkArc<GkConnectionSetup>) {
    // SAFETY: the caller's contract.
    unsafe { list.push_over(key.map(Into::into), &[], setup) }
}

fn logged(conn: &Connection) -> Vec<i64> {
    let mut stmt = conn.prepare("SELECT n FROM log").unwrap();
    stmt.query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn log_table() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE log (n INTEGER)").unwrap();
    conn
}

#[test]
fn a_reader_catches_up_in_order_and_only_once() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let mut conn = log_table();
    let mut applied = 0;
    list.catch_up(&mut conn, &mut applied, &mut Vec::new())
        .unwrap();
    assert_eq!((list.len(), applied), (0, 0));
    // SAFETY: this test is the one thread that pushes.
    unsafe {
        push(&list, None, logging(1));
        push(&list, None, logging(2));
    }
    list.catch_up(&mut conn, &mut applied, &mut Vec::new())
        .unwrap();
    // SAFETY: as above.
    unsafe { push(&list, None, logging(3)) };
    list.catch_up(&mut conn, &mut applied, &mut Vec::new())
        .unwrap();
    list.catch_up(&mut conn, &mut applied, &mut Vec::new())
        .unwrap();
    assert_eq!((list.len(), applied), (3, 3));
    assert_eq!(logged(&conn), [1, 2, 3]);
}

#[test]
fn a_failing_registration_does_not_grow_what_a_reader_remembers() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let key = || Some("busy".to_owned());
    let failing =
        GkConnectionSetup::new(|_: &mut Connection, _| Err(rusqlite::Error::QueryReturnedNoRows));
    // SAFETY: this test is the one thread that pushes.
    unsafe {
        push(&list, key(), logging(0));
        push(&list, None, failing);
    }
    let mut conn = log_table();
    let (mut applied, mut done) = (0, Vec::new());
    for n in 1..=100 {
        // SAFETY: as above.
        unsafe { push(&list, key(), logging(n)) };
        assert!(list.catch_up(&mut conn, &mut applied, &mut done).is_err());
    }
    assert_eq!(done.len(), 1);
}

#[test]
fn a_keyed_registration_replaces_the_one_before_it_and_frees_it() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let key = || Some("busy".to_owned());
    let mut early = log_table();
    let mut early_applied = 0;
    // SAFETY: this test is the one thread that pushes.
    unsafe { push(&list, key(), logging(1)) };
    list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
        .unwrap();
    for n in 2..=100 {
        // SAFETY: as above.
        unsafe { push(&list, key(), logging(n)) };
    }
    // SAFETY: as above.
    unsafe { push(&list, None, logging(1000)) };
    // One node per key, plus the keyless one; nothing retired is left, since no reader walked meanwhile.
    assert_eq!(ALIVE.get(), 2);
    // A reader that saw the first applies only the latest of the key; a new one, only what is still listed.
    list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
        .unwrap();
    assert_eq!(logged(&early), [1, 100, 1000]);
    let mut late = log_table();
    let mut late_applied = 0;
    list.catch_up(&mut late, &mut late_applied, &mut Vec::new())
        .unwrap();
    assert_eq!(logged(&late), [100, 1000]);
    assert_eq!((early_applied, late_applied), (list.len(), list.len()));
}

#[test]
fn a_replacement_keeps_the_place_of_the_one_it_replaces() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let key = || Some("f".to_owned());
    let mut early = log_table();
    let mut early_applied = 0;
    // SAFETY: this test is the one thread that pushes.
    unsafe {
        push(&list, key(), logging(1));
        push(&list, None, logging(2));
    }
    list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
        .unwrap();
    // SAFETY: as above.
    unsafe { push(&list, key(), logging(3)) };
    // A reader that applied the first applies the new one; a new reader applies it before what came after the
    // first, as the writer had.
    list.catch_up(&mut early, &mut early_applied, &mut Vec::new())
        .unwrap();
    assert_eq!(logged(&early), [1, 2, 3]);
    let mut late = log_table();
    let mut late_applied = 0;
    list.catch_up(&mut late, &mut late_applied, &mut Vec::new())
        .unwrap();
    assert_eq!(logged(&late), [3, 2]);
}

#[test]
fn a_reader_that_failed_resumes_without_applying_twice() {
    static FAIL: AtomicU32 = AtomicU32::new(1);
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let failing = GkConnectionSetup::new(|conn: &mut Connection, _| {
        if FAIL.load(Ordering::SeqCst) == 1 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        conn.execute("INSERT INTO log VALUES (99)", []).map(drop)
    });
    // SAFETY: this test is the one thread that pushes.
    unsafe {
        push(&list, Some("a".to_owned()), logging(1));
        push(&list, None, logging(2));
        push(&list, Some("a".to_owned()), logging(3));
        push(&list, None, failing);
    }
    let mut conn = log_table();
    let (mut applied, mut done) = (0, Vec::new());
    assert!(list.catch_up(&mut conn, &mut applied, &mut done).is_err());
    FAIL.store(0, Ordering::SeqCst);
    list.catch_up(&mut conn, &mut applied, &mut done).unwrap();
    assert_eq!(logged(&conn), [3, 2, 99]);
    assert_eq!((applied, done.len()), (list.len(), 0));
}

#[test]
fn a_node_retired_while_a_reader_walks_waits_for_it() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let key = || Some("k".to_owned());
    // SAFETY: this test is the one thread that pushes.
    unsafe { push(&list, key(), logging(1)) };
    let walker = list.walk();
    // SAFETY: as above.
    unsafe { push(&list, key(), logging(2)) };
    assert_eq!(ALIVE.get(), 2, "kept while a reader walks");
    drop(walker);
    // SAFETY: as above.
    unsafe { list.reclaim() };
    assert_eq!(ALIVE.get(), 1, "freed once none does");
}

#[test]
fn readers_that_overlap_without_end_hold_back_two_epochs_at_most() {
    let list = GkSetupList::new(GkBackgroundErrors::new());
    let key = || Some("k".to_owned());
    // SAFETY: this test is the one thread that pushes.
    unsafe { push(&list, key(), logging(0)) };
    // Some reader is always walking: each counts in before the one before it counts out.
    let mut walker = list.walk();
    for n in 1..=1000 {
        // SAFETY: as above.
        unsafe { push(&list, key(), logging(n)) };
        let next = list.walk();
        drop(walker);
        walker = next;
        assert!(ALIVE.get() <= 3, "{} nodes after {n} changes", ALIVE.get());
    }
    drop(walker);
    // SAFETY: as above.
    unsafe { list.reclaim() };
    assert_eq!(ALIVE.get(), 1);
}

/// The writer thread frees them, and what the application captured may panic there.
#[test]
fn a_replaced_registration_that_panics_when_dropped_is_reported() {
    struct GkPanicsOnDrop;
    impl Drop for GkPanicsOnDrop {
        fn drop(&mut self) {
            panic!("expected by the test: a destructor");
        }
    }
    let errors = GkBackgroundErrors::new();
    let list = GkSetupList::new(errors.clone());
    let held = GkPanicsOnDrop;
    let setup = GkConnectionSetup::new(move |_, _| {
        let _held = &held;
        Ok(())
    });
    // SAFETY: this thread is the only one with the list.
    unsafe { push(&list, Some("k".to_owned()), setup) };
    assert!(errors.take().is_none());
    // SAFETY: as above.
    unsafe {
        push(
            &list,
            Some("k".to_owned()),
            GkConnectionSetup::new(|_, _| Ok(())),
        );
    }
    assert_eq!(
        errors.take().map(|error| error.error_code()),
        Some(GkSqliteErrorCode::REGISTRATION_DROP_PANICKED)
    );
}

/// Every arrangement of six registrations under keys `a`, `b`, `c` or none, then one of `a` that covers `b` too.
#[test]
fn one_registration_replaces_every_one_it_covers() {
    let keys = [None, Some("a"), Some("b"), Some("c")];
    for arrangement in 0..4_usize.pow(6) {
        let list = GkSetupList::new(GkBackgroundErrors::new());
        let mut expected: Vec<(Option<&str>, i64)> = Vec::new();
        for n in 0..6 {
            let key = keys[arrangement / 4_usize.pow(n) % 4];
            // SAFETY: this test is the one thread that pushes.
            unsafe { push(&list, key.map(str::to_owned), logging(n.into())) };
            // Its place is that of the one it replaces.
            match expected.iter_mut().find(|(k, _)| k.is_some() && *k == key) {
                Some(earlier) => earlier.1 = n.into(),
                None => expected.push((key, n.into())),
            }
        }
        // SAFETY: as above.
        unsafe { list.push_over(Some("a".into()), &["b".to_owned()], logging(9)) };
        let covered = |(key, _): &(Option<&str>, i64)| matches!(key, Some("a" | "b"));
        let place = expected.iter().position(covered).unwrap_or(expected.len());
        expected.retain(|entry| !covered(entry));
        expected.insert(place, (Some("a"), 9));

        assert_eq!(ALIVE.get(), expected.len(), "{arrangement}");
        let mut conn = log_table();
        list.catch_up(&mut conn, &mut 0, &mut Vec::new()).unwrap();
        let expected: Vec<i64> = expected.into_iter().map(|(_, n)| n).collect();
        assert_eq!(logged(&conn), expected, "{arrangement}");
    }
}
