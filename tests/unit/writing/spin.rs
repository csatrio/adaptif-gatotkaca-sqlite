//! `src/writing/spin.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::helpers::blocking::cpus;
use crate::spin::{GkPause, wait_awake};
use std::time::Duration;

// ============================================================================
// Tests
// ============================================================================

#[test]
fn a_pause_grows_while_it_keeps_failing_and_stops_at_the_most() {
    let mut pause = GkPause::NONE;
    for skipped in [4, 8, 16, 16] {
        pause.failed(4, 16);
        assert_eq!((0..100).take_while(|_| !pause.allows()).count(), skipped);
    }
}

#[test]
fn a_wait_ends_with_its_window_when_nothing_comes() {
    let mut looks = 0u32;
    let found: Option<()> = wait_awake(Duration::from_micros(200), || {
        looks += 1;
        None
    });
    assert!(found.is_none() && looks > 0);
}

#[test]
fn a_wait_returns_what_it_finds() {
    let mut looks = 0u32;
    let found = wait_awake(Duration::from_secs(5), || {
        looks += 1;
        (looks == 3).then_some(looks)
    });
    // One CPU waits for nothing: it looks once and sleeps.
    assert_eq!(found, (cpus() > 1).then_some(3));
}
