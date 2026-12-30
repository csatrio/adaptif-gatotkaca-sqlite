//! Waits with a deadline.

// ============================================================================
// Import Definition
// ============================================================================

use std::{
    future::Future,
    pin::pin,
    sync::{Arc, Once},
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

// ============================================================================
// Waits Definition
// ============================================================================

struct GkThreadWake(thread::Thread);

impl Wake for GkThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs a future on this thread, with a deadline: there is no async runtime here.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(GkThreadWake(thread::current())));
    let mut context = Context::from_waker(&waker);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // BRANCH: finished, or park until woken (bounded)
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        assert!(Instant::now() < deadline, "future did not finish");
        thread::park_timeout(Duration::from_millis(20));
    }
}

/// Ends the process if the run takes longer than a generous bound, so that a hang never stalls it.
pub(super) fn watchdog() {
    static STARTED: Once = Once::new();
    STARTED.call_once(|| {
        thread::spawn(|| {
            thread::sleep(Duration::from_secs(300));
            eprintln!("the tests' watchdog expired, aborting");
            std::process::exit(1);
        });
    });
}
