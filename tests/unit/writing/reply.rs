//! `src/writing/reply.rs`: the slot on a waiting caller's stack.

// ============================================================================
// Import Definition
// ============================================================================

use crate::reply::GkStackSlot;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::Duration,
};

// ============================================================================
// Tests
// ============================================================================

/// The process was aborted here once: the frame could not be left with the writer still to write into it.
#[test]
fn a_panic_in_the_wait_goes_on_once_the_other_thread_has_let_go() {
    static LET_GO: AtomicBool = AtomicBool::new(false);
    let mut other = None;
    let left = catch_unwind(AssertUnwindSafe(|| {
        let slot = GkStackSlot::new();
        // SAFETY: called once, and the guard is dropped, not forgotten.
        let (reply, _wait) = unsafe { slot.lend() };
        other = Some(thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            LET_GO.store(true, Ordering::SeqCst);
            reply.put(vec![7; 100]);
        }));
        panic!("expected by the test: the wait");
    }));
    assert!(left.is_err());
    assert!(
        LET_GO.load(Ordering::SeqCst),
        "left before the other thread"
    );
    other.unwrap().join().unwrap();
}

#[test]
fn a_value_is_taken_and_a_reply_dropped_without_one_gives_none() {
    let slot = GkStackSlot::new();
    // SAFETY: called once, and the guard is dropped, not forgotten.
    let (reply, wait) = unsafe { slot.lend() };
    thread::scope(|scope| {
        scope.spawn(move || reply.put("answer".to_owned()));
    });
    assert_eq!(wait.take().as_deref(), Some("answer"));

    let slot = GkStackSlot::<String>::new();
    // SAFETY: as above.
    let (reply, wait) = unsafe { slot.lend() };
    drop(reply);
    assert_eq!(wait.take(), None);
}
