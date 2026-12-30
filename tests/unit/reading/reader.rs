//! `src/reading/reader.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::GkArc;
use crate::reader::{GkSlotHandle, GkSlotRegistry, new_slot};

// ============================================================================
// Tests
// ============================================================================

/// How many of `slots` the registry holds: it has one count of each slot linked, and the handle the other.
fn linked(slots: &[GkSlotHandle]) -> usize {
    let held = slots
        .iter()
        .filter(|slot| GkArc::strong_count(&slot.0) == 2);
    held.count()
}

#[test]
fn prune_unlinks_closed_slots_anywhere_in_the_list() {
    let registry = GkSlotRegistry::new();
    // Pushed at the head: the last is first in the list.
    let slots: Vec<GkSlotHandle> = (0..4).map(|_| new_slot(&registry)).collect();
    slots[1].0.close();
    slots[2].0.close();
    assert_eq!(registry.closed(), 2);
    // SAFETY: the test is the one thread that unlinks.
    unsafe { registry.prune() };
    assert_eq!((linked(&slots), registry.closed()), (2, 0));
    slots[3].0.close();
    // SAFETY: as above.
    unsafe { registry.prune() };
    assert_eq!(linked(&slots), 1, "the head is unlinked too");
    drop(slots);
    // SAFETY: as above.
    unsafe { registry.prune() };
    // Each slot holds its registry: with none left, only this handle does.
    assert_eq!(GkArc::strong_count(&registry), 1);
}

#[test]
fn a_slot_closed_while_its_thread_uses_it_closes_when_the_thread_is_done() {
    let registry = GkSlotRegistry::new();
    let handle = new_slot(&registry);
    let using = handle.0.enter().unwrap();
    handle.0.close();
    assert!(!handle.0.is_open());
    assert_eq!(registry.closed(), 0, "not closed while in use");
    assert!(handle.0.enter().is_none());
    drop(using);
    assert_eq!(registry.closed(), 1);
    handle.0.close();
    assert_eq!(registry.closed(), 1, "closed once");
    // SAFETY: the test is the one thread that unlinks.
    unsafe { registry.close_all() };
}
