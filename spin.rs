//! Staying awake a moment for another thread before sleeping. Parking and waking cost several times what a small write
//! does, so both ends of the writer queue look for a short window first: pure spinning at the start of it, then
//! yielding between looks.
//!
//! The CPU this may take is bounded. A window is a few tens of microseconds, after which the thread sleeps. Besides the
//! writer, only a few callers wait awake at a time (how many, and for how long, is set per platform below). On a single
//! CPU nobody does, since the other thread cannot run meanwhile. A yield that takes long means other work wants the CPU:
//! the thread then stops yielding for a while. A caller whose replies keep arriving after the window stops waiting
//! awake for a while too.

// ============================================================================
// Import Definition
// ============================================================================

use crossbeam_utils::Backoff;
use std::{
    cell::Cell,
    sync::atomic::{AtomicU32, Ordering},
    thread,
    time::{Duration, Instant},
};

// ============================================================================
// Platform Settings Definition
// ============================================================================

/// Linux and every platform that is not Apple's. Waking a sleeping thread is dear there, above all in a virtual
/// machine, so waiting awake pays well and more callers may do it.
#[cfg(not(target_vendor = "apple"))]
mod platform {
    use std::time::Duration;

    /// How long the writer stays awake with nothing queued.
    pub(super) const WRITER_WINDOW: Duration = Duration::from_micros(20);
    /// How long a blocked caller looks for its reply before it sleeps.
    pub(super) const REPLY_WINDOW: Duration = Duration::from_micros(20);

    /// Callers that may wait awake at once, in the whole process.
    pub(super) fn awake_callers(cpus: u32) -> u32 {
        (cpus / 4).max(1)
    }
}

/// Darwin. A wake-up is cheap there: a longer writer window or a second waiting caller adds almost no throughput, only
/// CPU use.
#[cfg(target_vendor = "apple")]
mod platform {
    use std::time::Duration;

    /// How long the writer stays awake with nothing queued.
    pub(super) const WRITER_WINDOW: Duration = Duration::from_micros(5);
    /// How long a blocked caller looks for its reply before it sleeps.
    pub(super) const REPLY_WINDOW: Duration = Duration::from_micros(20);

    /// Callers that may wait awake at once, in the whole process.
    pub(super) fn awake_callers(_cpus: u32) -> u32 {
        1
    }
}

// ============================================================================
// Constants Definition
// ============================================================================

/// How long the writer stays awake with nothing queued. The window slides: it starts again after each message, so the
/// writer sleeps only when none has come for this long.
pub(crate) const WRITER_WINDOW: Duration = platform::WRITER_WINDOW;
/// How long a thread of the read pool looks for its next read before it sleeps (the thread pool's `spin`): a caller
/// that reads one row at a time then pays no wake-up. Zero on a single CPU, where it would only be in the way.
pub(crate) fn pool_window() -> Duration {
    // BRANCH: nobody can send while this thread holds the only CPU
    if cpus() < 2 {
        Duration::ZERO
    } else {
        WRITER_WINDOW
    }
}

/// The start of a window, spent spinning. After it the thread yields between looks.
const SPIN_PHASE: Duration = Duration::from_micros(5);
/// A yield that takes this long ran other work for a while: the CPUs are busy.
const SLOW_YIELD: Duration = Duration::from_micros(100);
/// Most waits that go without yielding after slow yields.
const MAX_YIELD_PAUSE: u32 = 8192;
/// Most reply waits that sleep at once after replies kept arriving late.
const MAX_REPLY_PAUSE: u32 = 64;

// ============================================================================
// Pause Definition
// ============================================================================

/// Something that did not pay off is left alone for a number of tries, which grows while it keeps failing.
#[derive(Clone, Copy)]
struct GkPause {
    /// Tries still to be skipped.
    left: u32,
    /// How many the last failure asked to skip.
    length: u32,
}

impl GkPause {
    const NONE: Self = Self { left: 0, length: 0 };

    /// Whether to try this time.
    fn allows(&mut self) -> bool {
        let allowed = self.left == 0;
        self.left = self.left.saturating_sub(1);
        allowed
    }

    fn failed(&mut self, first: u32, most: u32) {
        self.length = self.length.saturating_mul(2).clamp(first, most);
        self.left = self.length;
    }
}

thread_local! {
    static YIELD_PAUSE: Cell<GkPause> = const { Cell::new(GkPause::NONE) };
    static REPLY_PAUSE: Cell<GkPause> = const { Cell::new(GkPause::NONE) };
}

/// Runs `f` on one of this thread's pauses. `None` while the thread is exiting and has none left.
fn with_pause<R>(
    pause: &'static thread::LocalKey<Cell<GkPause>>,
    f: impl FnOnce(&mut GkPause) -> R,
) -> Option<R> {
    pause
        .try_with(|cell| {
            let mut value = cell.get();
            let result = f(&mut value);
            cell.set(value);
            result
        })
        .ok()
}

// ============================================================================
// Waiting Definition
// ============================================================================

/// The CPUs this process may use. Asked of the system once.
fn cpus() -> u32 {
    /// 0: not asked yet.
    static CPUS: AtomicU32 = AtomicU32::new(0);
    let known = CPUS.load(Ordering::Relaxed);
    if known != 0 {
        return known;
    }
    let asked =
        thread::available_parallelism().map_or(1, |n| u32::try_from(n.get()).unwrap_or(u32::MAX));
    CPUS.store(asked, Ordering::Relaxed);
    asked
}

/// Looks for a value until `window` has passed. `None`: nothing came, and the thread should now sleep.
pub(crate) fn wait_awake<T>(window: Duration, mut look: impl FnMut() -> Option<T>) -> Option<T> {
    if let Some(found) = look() {
        return Some(found);
    }
    // BRANCH: nobody can produce the value while this thread holds the only CPU
    if cpus() < 2 {
        return None;
    }
    let may_yield = with_pause(&YIELD_PAUSE, GkPause::allows).unwrap_or(false);
    let start = Instant::now();
    let backoff = Backoff::new();
    loop {
        backoff.spin();
        if let Some(found) = look() {
            return Some(found);
        }
        let now = Instant::now();
        let waited = now.duration_since(start);
        if waited >= window {
            return None;
        }
        // BRANCH: the value is not a few microseconds away: let another thread have this CPU between looks
        if waited >= SPIN_PHASE {
            // BRANCH: the CPUs were busy lately, where a yield costs far more than a sleep and its wake-up
            if !may_yield {
                return None;
            }
            thread::yield_now();
            if now.elapsed() >= SLOW_YIELD {
                with_pause(&YIELD_PAUSE, |pause| pause.failed(64, MAX_YIELD_PAUSE));
                return look();
            }
        }
    }
}

/// [`wait_awake`] for the reply to a request. `None` at once while as many callers as the platform allows are waiting
/// awake (the writer is kept busy by then), or when this thread's replies have lately taken longer than the window (a
/// large batch, a slow disk).
pub(crate) fn wait_for_reply<T>(look: impl FnMut() -> Option<T>) -> Option<T> {
    /// Callers waiting awake now. It limits CPU use and orders nothing.
    static AWAKE: AtomicU32 = AtomicU32::new(0);
    if !with_pause(&REPLY_PAUSE, GkPause::allows).unwrap_or(false) {
        return None;
    }
    // BRANCH: no place is free
    if AWAKE.fetch_add(1, Ordering::Relaxed) >= platform::awake_callers(cpus()) {
        AWAKE.fetch_sub(1, Ordering::Relaxed);
        return None;
    }
    let found = wait_awake(platform::REPLY_WINDOW, look);
    AWAKE.fetch_sub(1, Ordering::Relaxed);
    with_pause(&REPLY_PAUSE, |pause| match found {
        Some(_) => *pause = GkPause::NONE,
        None => pause.failed(1, MAX_REPLY_PAUSE),
    });
    found
}

// ============================================================================
// Tests Definition
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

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
}
