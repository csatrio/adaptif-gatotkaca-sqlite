// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::reply::*;

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, Thread},
    time::{Duration, Instant},
};

// ============================================================================
// Test Helpers
// ============================================================================

/// Counts its drops in a counter of the test's own.
struct GkTestCounted {
    drops: &'static AtomicUsize,
}

impl Drop for GkTestCounted {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn counted(drops: &'static AtomicUsize) -> GkTestCounted {
    GkTestCounted { drops }
}

/// Waker that unparks a thread and counts wakeups.
struct GkTestThreadWaker {
    thread: Thread,
    wakes: AtomicUsize,
}

impl Wake for GkTestThreadWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.thread.unpark();
    }
}

fn thread_waker() -> (Arc<GkTestThreadWaker>, Waker) {
    let inner = Arc::new(GkTestThreadWaker {
        thread: thread::current(),
        wakes: AtomicUsize::new(0),
    });
    let waker = Waker::from(Arc::clone(&inner));
    (inner, waker)
}

/// Tiny executor: polls until ready, parking between polls, with a hard time bound.
fn block_on<F: Future>(future: F, limit: Duration) -> F::Output {
    let (_inner, waker) = thread_waker();
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    let deadline = Instant::now() + limit;
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
        let now = Instant::now();
        assert!(now < deadline, "block_on exceeded {limit:?}");
        thread::park_timeout(deadline - now);
    }
}

fn after<F: FnOnce() + Send + 'static>(delay: Duration, f: F) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        thread::sleep(delay);
        f();
    })
}

/// Runs `f` on a thread and fails the test if it does not finish within `limit`.
fn bounded<F: FnOnce() + Send + 'static>(limit: Duration, f: F) {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    rx.recv_timeout(limit)
        .unwrap_or_else(|_| panic!("test body exceeded {limit:?}"));
    handle.join().expect("test body panicked");
}

const LIMIT: Duration = Duration::from_secs(10);

// ============================================================================
// Tests
// ============================================================================

#[test]
fn error_codes_and_display() {
    assert_ne!(GkReplyError::DISCONNECTED, GkReplyError::TIMEOUT);
    assert!(
        GkReplyError::DISCONNECTED
            .message()
            .contains("disconnected")
    );
    assert!(GkReplyError::TIMEOUT.message().contains("timed out"));
    assert_eq!(
        GkReplyError::TIMEOUT.to_string(),
        GkReplyError::TIMEOUT.message()
    );
    fn text<E: std::error::Error>(error: E) -> String {
        error.to_string()
    }
    assert!(!text(GkReplyError::DISCONNECTED).is_empty());
    assert_eq!(std::mem::size_of::<GkReplyError>(), 1);
}

#[test]
fn types_are_send() {
    fn assert_send<T: Send>() {}
    assert_send::<GkReplySender<Vec<u8>>>();
    assert_send::<GkReplyReceiver<Vec<u8>>>();
    assert_send::<GkReplyReceiver<std::cell::Cell<u8>>>();
}

#[test]
fn value_sent_before_wait() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u64>::channel();
        tx.send(7);
        assert_eq!(rx.wait(), Ok(7));
    });
}

#[test]
fn value_sent_while_parked() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<String>::channel();
        let h = after(Duration::from_millis(20), move || tx.send("hi".to_string()));
        let start = Instant::now();
        assert_eq!(rx.wait().as_deref(), Ok("hi"));
        assert!(start.elapsed() >= Duration::from_millis(10));
        h.join().unwrap();
    });
}

#[test]
fn sender_dropped_before_wait() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u32>::channel();
        drop(tx);
        assert_eq!(rx.wait(), Err(GkReplyError::DISCONNECTED));
    });
}

#[test]
fn sender_dropped_while_parked() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u32>::channel();
        let h = after(Duration::from_millis(20), move || drop(tx));
        assert_eq!(rx.wait(), Err(GkReplyError::DISCONNECTED));
        h.join().unwrap();
    });
}

#[test]
fn wait_timeout_gets_value_in_time() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u8>::channel();
        let h = after(Duration::from_millis(10), move || tx.send(9));
        assert_eq!(rx.wait_timeout(Duration::from_secs(5)), Ok(9));
        h.join().unwrap();
    });
}

#[test]
fn wait_timeout_zero_and_disconnect() {
    bounded(LIMIT, || {
        let (_tx, rx) = GkReplySender::<u8>::channel();
        assert_eq!(rx.wait_timeout(Duration::ZERO), Err(GkReplyError::TIMEOUT));
        let (tx, rx) = GkReplySender::<u8>::channel();
        drop(tx);
        assert_eq!(
            rx.wait_timeout(Duration::ZERO),
            Err(GkReplyError::DISCONNECTED)
        );
        let (tx, rx) = GkReplySender::<u8>::channel();
        let h = after(Duration::from_millis(10), move || drop(tx));
        assert_eq!(
            rx.wait_timeout(Duration::from_secs(5)),
            Err(GkReplyError::DISCONNECTED)
        );
        h.join().unwrap();
    });
}

#[test]
fn wait_timeout_then_late_send_drops_value_once() {
    bounded(LIMIT, || {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let (tx, rx) = GkReplySender::<GkTestCounted>::channel();
        let value = counted(&DROPS);
        // The value is sent only once the wait has given up, however loaded the machine is.
        let (gave_up, told) = mpsc::channel::<()>();
        let h = thread::spawn(move || {
            told.recv().unwrap();
            tx.send(value);
        });
        let start = Instant::now();
        let res = rx.wait_timeout(Duration::from_millis(20));
        assert!(matches!(res, Err(GkReplyError::TIMEOUT)));
        assert!(start.elapsed() >= Duration::from_millis(20));
        gave_up.send(()).unwrap();
        h.join().unwrap();
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn wait_timeout_then_late_sender_drop_is_quiet() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u8>::channel();
        let h = after(Duration::from_millis(50), move || drop(tx));
        assert_eq!(
            rx.wait_timeout(Duration::from_millis(10)),
            Err(GkReplyError::TIMEOUT)
        );
        h.join().unwrap();
    });
}

#[test]
fn try_take_states() {
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<u32>::channel();
        assert_eq!(rx.try_take(), Ok(None));
        assert_eq!(rx.try_take(), Ok(None));
        tx.send(5);
        assert_eq!(rx.try_take(), Ok(Some(5)));
        assert_eq!(rx.try_take(), Err(GkReplyError::DISCONNECTED));

        let (tx, mut rx) = GkReplySender::<u32>::channel();
        assert_eq!(rx.try_take(), Ok(None));
        drop(tx);
        assert_eq!(rx.try_take(), Err(GkReplyError::DISCONNECTED));
        assert_eq!(rx.try_take(), Err(GkReplyError::DISCONNECTED));
    });
}

#[test]
fn future_ready_immediately() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u32>::channel();
        tx.send(1);
        assert_eq!(block_on(rx, LIMIT), Ok(1));
        let (tx, rx) = GkReplySender::<u32>::channel();
        drop(tx);
        assert_eq!(block_on(rx, LIMIT), Err(GkReplyError::DISCONNECTED));
    });
}

#[test]
fn future_value_after_first_pending() {
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<u32>::channel();
        let (inner, waker) = thread_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut rx).poll(&mut cx).is_pending());
        // Polling again with the same waker stays pending and keeps one registration.
        assert!(Pin::new(&mut rx).poll(&mut cx).is_pending());
        let h = after(Duration::from_millis(20), move || tx.send(11));
        let deadline = Instant::now() + LIMIT;
        while inner.wakes.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "never woken");
            thread::park_timeout(Duration::from_millis(50));
        }
        assert_eq!(inner.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(Pin::new(&mut rx).poll(&mut cx), Poll::Ready(Ok(11)));
        // Polling a finished future reports a disconnect instead of misbehaving.
        assert_eq!(
            Pin::new(&mut rx).poll(&mut cx),
            Poll::Ready(Err(GkReplyError::DISCONNECTED))
        );
        h.join().unwrap();
    });
}

#[test]
fn future_sender_dropped_after_pending_wakes() {
    bounded(LIMIT, || {
        let (tx, rx) = GkReplySender::<u32>::channel();
        let h = after(Duration::from_millis(20), move || drop(tx));
        assert_eq!(block_on(rx, LIMIT), Err(GkReplyError::DISCONNECTED));
        h.join().unwrap();
    });
}

#[test]
fn future_repoll_with_different_waker() {
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<u32>::channel();
        let (inner_a, waker_a) = thread_waker();
        let (inner_b, waker_b) = thread_waker();
        assert!(!waker_a.will_wake(&waker_b));
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker_a))
                .is_pending()
        );
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker_b))
                .is_pending()
        );
        // The old waker was released: only the strong counts of the live handles remain.
        assert_eq!(Arc::strong_count(&inner_a), 2); // inner_a + waker_a
        assert_eq!(Arc::strong_count(&inner_b), 3); // inner_b + waker_b + registered clone
        tx.send(3);
        assert_eq!(inner_a.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(inner_b.wakes.load(Ordering::SeqCst), 1);
        assert_eq!(
            Pin::new(&mut rx).poll(&mut Context::from_waker(&waker_a)),
            Poll::Ready(Ok(3))
        );
    });
}

#[test]
fn future_after_wait_style_registration_and_thread_slot() {
    bounded(LIMIT, || {
        // Poll registers a task waker, then the receiver is consumed by wait_timeout (which
        // must reclaim the slot and park by thread).
        let (tx, mut rx) = GkReplySender::<u32>::channel();
        let (inner, waker) = thread_waker();
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let h = after(Duration::from_millis(20), move || tx.send(8));
        assert_eq!(rx.wait_timeout(Duration::from_secs(5)), Ok(8));
        assert_eq!(inner.wakes.load(Ordering::SeqCst), 0);
        h.join().unwrap();
    });
}

#[test]
fn receiver_dropped_before_send_drops_value_once() {
    bounded(LIMIT, || {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let (tx, rx) = GkReplySender::<GkTestCounted>::channel();
        drop(rx);
        let value = counted(&DROPS);
        tx.send(value);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn receiver_dropped_after_send_drops_value_once() {
    bounded(LIMIT, || {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        let (tx, rx) = GkReplySender::<GkTestCounted>::channel();
        let value = counted(&DROPS);
        tx.send(value);
        assert_eq!(DROPS.load(Ordering::SeqCst), 0);
        drop(rx);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn received_value_is_not_double_dropped() {
    bounded(LIMIT, || {
        static FIRST: AtomicUsize = AtomicUsize::new(0);
        static SECOND: AtomicUsize = AtomicUsize::new(0);
        let (tx, rx) = GkReplySender::<GkTestCounted>::channel();
        let value = counted(&FIRST);
        tx.send(value);
        let got = rx.wait().unwrap();
        assert_eq!(FIRST.load(Ordering::SeqCst), 0);
        drop(got);
        assert_eq!(FIRST.load(Ordering::SeqCst), 1);

        let (tx, mut rx) = GkReplySender::<GkTestCounted>::channel();
        let value = counted(&SECOND);
        tx.send(value);
        let got = rx.try_take().unwrap().unwrap();
        drop(rx);
        assert_eq!(SECOND.load(Ordering::SeqCst), 0);
        drop(got);
        assert_eq!(SECOND.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn sender_dropped_after_receiver() {
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<GkTestCounted>::channel();
        let (inner, waker) = thread_waker();
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(rx);
        drop(tx);
        // Nobody is left to tell: no wake, and the waker the receiver left is released.
        assert_eq!(inner.wakes.load(Ordering::SeqCst), 0);
        assert_eq!(Arc::strong_count(&inner), 2);
    });
}

/// An unanswered sender wakes the receiver's task as it drops, which runs the executor's code: on the writer thread,
/// a waker that panics must not take the dropping thread down with it.
#[test]
fn an_unanswered_sender_whose_wake_panics_drops_quietly() {
    struct GkPanics;
    impl Wake for GkPanics {
        fn wake(self: Arc<Self>) {
            panic!("expected by the test: wake");
        }
    }
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<u8>::channel();
        let waker = Waker::from(Arc::new(GkPanics));
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(tx);
        assert_eq!(rx.try_take(), Err(GkReplyError::DISCONNECTED));
    });
}

#[test]
fn registered_waker_released_when_receiver_dropped() {
    bounded(LIMIT, || {
        let (tx, mut rx) = GkReplySender::<u8>::channel();
        let (inner, waker) = thread_waker();
        assert!(
            Pin::new(&mut rx)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(Arc::strong_count(&inner), 3);
        drop(rx);
        assert_eq!(Arc::strong_count(&inner), 2);
        tx.send(1);
        assert_eq!(inner.wakes.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn receiver_dropped_while_other_thread_sends() {
    bounded(LIMIT, || {
        static DROPS: AtomicUsize = AtomicUsize::new(0);
        for round in 1..=2_000 {
            let (tx, rx) = GkReplySender::<GkTestCounted>::channel();
            let value = counted(&DROPS);
            let h = thread::spawn(move || tx.send(value));
            drop(rx);
            h.join().unwrap();
            assert_eq!(DROPS.load(Ordering::SeqCst), round);
        }
    });
}

#[test]
fn payload_types() {
    bounded(LIMIT, || {
        // a fat pointer
        let (tx, rx) = GkReplySender::<Box<str>>::channel();
        tx.send("forty-two".into());
        assert_eq!(&*rx.wait().unwrap(), "forty-two");

        let (tx, rx) = GkReplySender::<Vec<u8>>::channel();
        let h = after(Duration::from_millis(5), move || tx.send(vec![1, 2, 3]));
        assert_eq!(rx.wait().unwrap(), vec![1, 2, 3]);
        h.join().unwrap();

        let (tx, rx) = GkReplySender::<()>::channel();
        tx.send(());
        assert_eq!(rx.wait(), Ok(()));
        let (tx, rx) = GkReplySender::<()>::channel();
        drop(tx);
        assert_eq!(rx.wait(), Err(GkReplyError::DISCONNECTED));
    });
}

/// 4 requester threads x 5_000 pairs; the receive style cycles over four (`wait` twice, the future,
/// `wait_timeout`), every odd reply is delayed (park path), every 7th sender is dropped unsent.
#[test]
fn stress_four_threads() {
    const THREADS: usize = 4;
    const ITERS: usize = 5_000;
    let (done_tx, done_rx) = mpsc::channel();
    let mut handles = Vec::new();
    for t in 0..THREADS {
        let done_tx = done_tx.clone();
        handles.push(thread::spawn(move || {
            let (req_tx, req_rx) = mpsc::channel::<(usize, GkReplySender<usize>)>();
            let responder = thread::spawn(move || {
                while let Ok((i, reply)) = req_rx.recv() {
                    // BRANCH: drop unsent / delay (park path) / immediate (spin path)
                    if i % 7 == 0 {
                        drop(reply);
                    } else {
                        if i % 2 == 1 {
                            let until = Instant::now() + Duration::from_micros(60);
                            while Instant::now() < until {
                                std::hint::spin_loop();
                            }
                        }
                        reply.send(i * 2);
                    }
                }
            });
            for i in 0..ITERS {
                let (tx, rx) = GkReplySender::<usize>::channel();
                req_tx.send((i, tx)).unwrap();
                let res = match i % 4 {
                    0 | 1 => rx.wait(),
                    2 => block_on(rx, Duration::from_secs(10)),
                    _ => rx.wait_timeout(Duration::from_secs(10)),
                };
                // BRANCH: expected disconnect or echo
                if i % 7 == 0 {
                    assert_eq!(res, Err(GkReplyError::DISCONNECTED), "thread {t} iter {i}");
                } else {
                    assert_eq!(res, Ok(i * 2), "thread {t} iter {i}");
                }
            }
            drop(req_tx);
            responder.join().unwrap();
            done_tx.send(()).unwrap();
        }));
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    for _ in 0..THREADS {
        let left = deadline.saturating_duration_since(Instant::now());
        done_rx
            .recv_timeout(left)
            .expect("stress threads did not finish in time");
    }
    for h in handles {
        h.join().unwrap();
    }
}

// ============================================================================
// Benchmark (run with --ignored --nocapture)
// ============================================================================

#[test]
#[ignore]
fn bench_round_trip() {
    const N: u64 = 1_000_000;
    const M: u64 = 200_000;

    let start = Instant::now();
    let mut sum = 0_u64;
    for i in 0..N {
        let (tx, rx) = GkReplySender::<u64>::channel();
        tx.send(i);
        sum += rx.wait().unwrap();
    }
    let ns = start.elapsed().as_nanos() as f64 / N as f64;
    println!("reply_channel same-thread create+send+wait: {ns:.1} ns (sum {sum})");

    // Two threads: requests travel over a std mpsc channel, the responder replies on the per-request reply channel.
    let (req_tx, req_rx) = mpsc::channel::<GkReplySender<u64>>();
    let responder = thread::spawn(move || {
        let mut i = 0_u64;
        while let Ok(reply) = req_rx.recv() {
            reply.send(i);
            i += 1;
        }
    });
    let start = Instant::now();
    for _ in 0..M {
        let (tx, rx) = GkReplySender::<u64>::channel();
        req_tx.send(tx).unwrap();
        rx.wait().unwrap();
    }
    let ns = start.elapsed().as_nanos() as f64 / M as f64;
    println!("reply_channel two-thread ping-pong (mpsc request transport): {ns:.1} ns");
    drop(req_tx);
    responder.join().unwrap();
}
