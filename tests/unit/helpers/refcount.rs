//! `src/helpers/refcount.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::refcount::intrusive_refcount;
use crate::{GkArc, GkCount};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    thread,
};

// ============================================================================
// Tests
// ============================================================================

struct GkCountsDrops<'a> {
    refs: GkCount,
    drops: &'a AtomicUsize,
}

intrusive_refcount!(impl['a] GkCountsDrops<'a>);

impl Drop for GkCountsDrops<'_> {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn the_struct_is_dropped_once_with_the_last_handle() {
    let drops = AtomicUsize::new(0);
    let first = GkCountsDrops {
        refs: GkCount::new(),
        drops: &drops,
    }
    .into_counted();
    thread::scope(|scope| {
        for _ in 0..4 {
            let handle = first.clone();
            scope.spawn(move || drop(handle.clone()));
        }
    });
    assert_eq!(GkArc::strong_count(&first), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(first);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
