// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_sqlite::GkArc;
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::queue::{GkQueueError, GkWriterQueueConfig, GkWriterRx, GkWriterTx};
use std::{
    cell::RefCell,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

// Every test below has an upper bound: receives use `recv_timeout` with `LIMIT`, and joins go through `finish_within`.

const LIMIT: Duration = Duration::from_secs(20);

// ============================================================================
// Helpers
// ============================================================================

/// Both ends of one queue.
type GkEnds<T> = (GkArc<GkWriterTx<T>>, GkWriterRx<T>);

fn queue<T: Send + 'static>(capacity: usize) -> GkEnds<T> {
    GkWriterQueueConfig::default()
        .with_capacity(capacity)
        .writer_queue()
        .expect("queue is created")
}

/// Receives one message, failing the test after `LIMIT`.
fn recv_limited<T: Send + 'static>(rx: &mut GkWriterRx<T>) -> T {
    rx.recv_timeout(LIMIT).expect("a message arrives in time")
}

/// Runs `work` on its own thread and fails the test if it does not finish within `LIMIT`.
fn finish_within<R: Send + 'static>(work: impl FnOnce() -> R + Send + 'static) -> R {
    let (done_tx, done_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let _ = done_tx.send(work());
    });
    let result = done_rx
        .recv_timeout(LIMIT)
        .expect("the work finished within the time bound");
    handle.join().expect("worker thread did not panic");
    result
}

fn join_all(handles: Vec<thread::JoinHandle<()>>) {
    for handle in handles {
        handle.join().expect("producer thread did not panic");
    }
}

/// A payload of about the size of the real writer message.
#[derive(Debug)]
struct GkPayload {
    pad: [u8; 184],
    seq: u64,
    producer: u32,
}

impl GkPayload {
    fn new(producer: u32, seq: u64) -> Self {
        Self {
            producer,
            seq,
            pad: [0xAB; 184],
        }
    }
}

/// Counts its own drops.
struct GkDropCounted {
    data: Vec<u8>,
    name: String,
    drops: &'static AtomicUsize,
}

impl GkDropCounted {
    fn new(n: usize, drops: &'static AtomicUsize) -> Self {
        Self {
            data: vec![n as u8; 64 + n % 64],
            name: format!("message-{n}"),
            drops,
        }
    }
}

impl Drop for GkDropCounted {
    fn drop(&mut self) {
        assert!(!self.name.is_empty() && !self.data.is_empty());
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

// ============================================================================
// Behavior
// ============================================================================

#[test]
fn single_producer_keeps_order() {
    const COUNT: u64 = 10_000;
    let (tx, mut rx) = queue::<u64>(256);
    let producer = thread::spawn(move || {
        for seq in 0..COUNT {
            tx.send(seq).expect("receiver is alive");
        }
    });
    for expected in 0..COUNT {
        assert_eq!(recv_limited(&mut rx), expected);
    }
    producer.join().unwrap();
    assert_eq!(rx.try_recv(), None);
}

#[test]
fn many_producers_keep_per_producer_order() {
    const PRODUCERS: u32 = 8;
    const PER_PRODUCER: u64 = 5_000;
    let (tx, mut rx) = queue::<GkPayload>(512);
    let handles: Vec<_> = (0..PRODUCERS)
        .map(|producer| {
            let tx = tx.clone();
            thread::spawn(move || {
                for seq in 0..PER_PRODUCER {
                    assert!(
                        tx.send(GkPayload::new(producer, seq)).is_ok(),
                        "receiver is alive"
                    );
                }
            })
        })
        .collect();
    drop(tx);
    let mut next = vec![0u64; PRODUCERS as usize];
    for _ in 0..(PRODUCERS as u64 * PER_PRODUCER) {
        let msg = recv_limited(&mut rx);
        assert_eq!(
            msg.seq, next[msg.producer as usize],
            "producer {}",
            msg.producer
        );
        assert!(msg.pad.iter().all(|byte| *byte == 0xAB));
        next[msg.producer as usize] += 1;
    }
    join_all(handles);
    assert!(next.iter().all(|n| *n == PER_PRODUCER));
    // every handle is gone and the queue is empty
    assert_eq!(
        rx.recv_timeout(LIMIT).unwrap_err(),
        GkQueueError::DISCONNECTED
    );
}

#[test]
fn heap_payloads_are_dropped_exactly_once() {
    const COUNT: usize = 1_000;
    const RECEIVED: usize = 300;
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    let (tx, mut rx) = queue::<GkDropCounted>(2_048);
    let producer = {
        let tx = tx.clone();
        thread::spawn(move || {
            for n in 0..COUNT {
                assert!(
                    tx.send(GkDropCounted::new(n, &DROPS)).is_ok(),
                    "receiver is alive"
                );
            }
        })
    };
    producer.join().unwrap();
    // some are received and dropped by the consumer ...
    for n in 0..RECEIVED {
        let msg = recv_limited(&mut rx);
        assert_eq!(msg.name, format!("message-{n}"));
    }
    assert_eq!(DROPS.load(Ordering::SeqCst), RECEIVED);
    // ... the rest are still queued when the receiver drops
    drop(rx);
    tx.release_thread_sender();
    drop(tx);
    assert_eq!(DROPS.load(Ordering::SeqCst), COUNT, "dropped exactly once");
}

#[test]
fn queued_messages_are_dropped_when_the_receiver_drops() {
    // the sender of this very thread holds queued messages when the receiver drops
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    let (tx, rx) = queue::<GkDropCounted>(64);
    for n in 0..40 {
        assert!(
            tx.send(GkDropCounted::new(n, &DROPS)).is_ok(),
            "receiver is alive"
        );
    }
    drop(rx);
    // a send after the receiver is gone gives the value back, which the caller then drops
    let Err(back) = tx.send(GkDropCounted::new(99, &DROPS)) else {
        panic!("receiver is gone, the send must hand the value back");
    };
    assert_eq!(back.name, "message-99");
    drop(back);
    tx.release_thread_sender();
    drop(tx);
    assert_eq!(DROPS.load(Ordering::SeqCst), 41);
}

/// The capacity is a thread's slab, not a bound: a producer past it never waits for the receiver (the async API must
/// not block), and its messages still arrive in the order it sent them.
#[test]
fn a_producer_past_the_capacity_never_waits_and_keeps_its_order() {
    const CAPACITY: usize = 4;
    const TOTAL: usize = 200;
    let (tx, mut rx) = queue::<usize>(CAPACITY);
    // Nothing is received meanwhile: a producer that waited for room would never finish.
    finish_within(move || {
        for n in 0..TOTAL {
            tx.send(n).expect("receiver is alive");
        }
    });
    for expected in 0..TOTAL {
        assert_eq!(recv_limited(&mut rx), expected);
    }
}

#[test]
fn recv_timeout_reports_timeout_and_try_recv_is_none_when_empty() {
    let (tx, mut rx) = queue::<u32>(16);
    assert_eq!(rx.try_recv(), None);
    let started = Instant::now();
    let err = rx.recv_timeout(Duration::from_millis(60)).unwrap_err();
    assert_eq!(err, GkQueueError::TIMEOUT);
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert!(started.elapsed() < Duration::from_secs(5));
    tx.send(7).unwrap();
    assert_eq!(rx.try_recv(), Some(7));
    assert_eq!(rx.try_recv(), None);
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(5)).unwrap_err(),
        GkQueueError::TIMEOUT
    );
}

#[test]
fn send_after_receiver_drop_gives_the_value_back() {
    let (tx, rx) = queue::<String>(8);
    tx.send("alive".to_string()).unwrap();
    drop(rx);
    assert_eq!(tx.send("gone".to_string()), Err("gone".to_string()));
    // another thread has no sender yet: it creates one against a closed queue
    let tx2 = tx.clone();
    let result = finish_within(move || tx2.send("other".to_string()));
    assert_eq!(result, Err("other".to_string()));
}

#[test]
fn a_producer_sending_past_the_capacity_gets_its_value_back_when_the_receiver_drops() {
    let (tx, rx) = queue::<u64>(2);
    let (state_tx, state_rx) = mpsc::channel();
    let producer = thread::spawn(move || {
        let mut sent = 0u64;
        let returned = loop {
            // sends on past the capacity (the queue grows) until the receiver drops
            match tx.send(sent) {
                Ok(()) => {
                    sent += 1;
                    let _ = state_tx.send(sent);
                }
                Err(value) => break value,
            }
        };
        (sent, returned)
    });
    // wait until the producer is well past the capacity, still sending
    let mut sent = 0;
    while sent < 100 {
        sent = state_rx
            .recv_timeout(LIMIT)
            .expect("the producer sends on without waiting");
    }
    drop(rx);
    let (total, returned) = finish_within(move || producer.join().unwrap());
    assert_eq!(returned, total, "the unsent value comes back");
}

#[test]
fn creating_and_dropping_many_queues_is_fast() {
    let started = Instant::now();
    let mut live: Vec<GkEnds<GkPayload>> = Vec::new();
    for round in 0..300u64 {
        let (tx, mut rx) = queue::<GkPayload>(1_024);
        assert!(tx.send(GkPayload::new(0, round)).is_ok(), "queue is open");
        // every 10th queue stays open so the sweep has live and dead entries to tell apart
        if round % 10 == 0 {
            live.push((tx, rx));
            continue;
        }
        assert_eq!(recv_limited(&mut rx).seq, round);
        drop(rx);
        drop(tx);
    }
    // the open queues still work from this thread
    for (tx, rx) in &mut live {
        assert!(tx.send(GkPayload::new(1, 1)).is_ok(), "queue is open");
        // the message of its round first, then this one
        assert_eq!(recv_limited(rx).producer, 0);
        assert_eq!(recv_limited(rx).seq, 1);
    }
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "300 queues took {:?}",
        started.elapsed()
    );
}

#[test]
fn messages_of_exited_producers_are_delivered() {
    const PRODUCERS: u32 = 4;
    const PER_PRODUCER: u64 = 1_000;
    let (tx, mut rx) = queue::<GkPayload>(8_192);
    let handles: Vec<_> = (0..PRODUCERS)
        .map(|producer| {
            let tx = tx.clone();
            thread::spawn(move || {
                for seq in 0..PER_PRODUCER {
                    assert!(
                        tx.send(GkPayload::new(producer, seq)).is_ok(),
                        "queue is open"
                    );
                }
            })
        })
        .collect();
    join_all(handles);
    // all producers are gone, `tx` is still alive: nothing may be lost, and no disconnect yet
    let mut next = vec![0u64; PRODUCERS as usize];
    for _ in 0..(PRODUCERS as u64 * PER_PRODUCER) {
        let msg = recv_limited(&mut rx);
        assert_eq!(msg.seq, next[msg.producer as usize]);
        next[msg.producer as usize] += 1;
    }
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(80)).unwrap_err(),
        GkQueueError::TIMEOUT
    );
    drop(tx);
    assert_eq!(
        rx.recv_timeout(LIMIT).unwrap_err(),
        GkQueueError::DISCONNECTED
    );
}

#[test]
fn clones_of_the_producing_end_work_across_threads() {
    const THREADS: u32 = 6;
    const PER_THREAD: u64 = 2_000;
    let (tx, mut rx) = queue::<GkPayload>(128);
    // every clone is the same `GkWriterTx`, so the threads send through one struct at once
    let mut handles = Vec::new();
    for producer in 0..THREADS {
        let tx = tx.clone();
        handles.push(thread::spawn(move || {
            for seq in 0..PER_THREAD {
                assert!(
                    tx.send(GkPayload::new(producer, seq)).is_ok(),
                    "queue is open"
                );
            }
        }));
    }
    drop(tx);
    let mut next = vec![0u64; THREADS as usize];
    for _ in 0..(THREADS as u64 * PER_THREAD) {
        let msg = recv_limited(&mut rx);
        assert_eq!(msg.seq, next[msg.producer as usize]);
        next[msg.producer as usize] += 1;
    }
    join_all(handles);
    assert_eq!(
        rx.recv_timeout(LIMIT).unwrap_err(),
        GkQueueError::DISCONNECTED
    );
}

#[test]
fn released_sender_delivers_and_is_recreated_on_demand() {
    let (tx, mut rx) = queue::<u32>(64);
    // nothing to release yet
    tx.release_thread_sender();
    for round in 0..5u32 {
        tx.send(round * 2).unwrap();
        tx.release_thread_sender();
        tx.send(round * 2 + 1).unwrap();
    }
    let mut seen: Vec<u32> = (0..10).map(|_| recv_limited(&mut rx)).collect();
    seen.sort_unstable();
    assert_eq!(seen, (0..10).collect::<Vec<_>>());
}

#[test]
fn queues_of_different_message_types_share_a_thread() {
    let (tx_a, mut rx_a) = queue::<u64>(8);
    let (tx_b, mut rx_b) = queue::<String>(8);
    assert_ne!(tx_a.queue_id(), tx_b.queue_id());
    tx_a.send(5).unwrap();
    tx_b.send("five".to_string()).unwrap();
    tx_a.send(6).unwrap();
    assert_eq!(recv_limited(&mut rx_a), 5);
    assert_eq!(recv_limited(&mut rx_a), 6);
    assert_eq!(recv_limited(&mut rx_b), "five");
}

thread_local! {
    static AT_EXIT: RefCell<Option<GkAtExit>> = const { RefCell::new(None) };
}

/// Sends from a thread-local destructor, when the thread's own sender map may already be destroyed.
struct GkAtExit {
    tx: GkArc<GkWriterTx<u32>>,
}

impl Drop for GkAtExit {
    fn drop(&mut self) {
        self.tx.send(4242).expect("receiver is alive");
    }
}

#[test]
fn sending_while_thread_locals_are_destroyed_still_delivers() {
    let (tx, mut rx) = queue::<u32>(8);
    let worker = thread::spawn(move || {
        tx.send(1).unwrap();
        AT_EXIT.with(|slot| *slot.borrow_mut() = Some(GkAtExit { tx }));
    });
    worker.join().unwrap();
    let mut seen = vec![recv_limited(&mut rx), recv_limited(&mut rx)];
    seen.sort_unstable();
    assert_eq!(seen, vec![1, 4242]);
}

/// Sends again from its own destructor (a re-entrant send while senders are swept or released).
struct GkEcho {
    tx: Option<GkArc<GkWriterTx<GkEcho>>>,
    drops: &'static AtomicUsize,
}

impl Drop for GkEcho {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        // only the first generation echoes
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(GkEcho {
                tx: None,
                drops: self.drops,
            });
        }
    }
}

fn reentrant_send_from_a_destructor() {
    // queue A holds echoes in this thread's sender when its receiver drops; a later sweep and the release drop them
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    let (tx_a, rx_a) = queue::<GkEcho>(16);
    let (tx_b, mut rx_b) = queue::<GkEcho>(16);
    for _ in 0..4 {
        tx_a.send(GkEcho {
            tx: Some(tx_b.clone()),
            drops: &DROPS,
        })
        .ok()
        .expect("receiver is alive");
    }
    drop(rx_a);
    // the first sender for a third queue sweeps queue A's sender on this thread
    let (tx_c, mut rx_c) = queue::<u8>(4);
    tx_c.send(1).unwrap();
    assert_eq!(recv_limited(&mut rx_c), 1);
    tx_a.release_thread_sender();
    drop(tx_a);
    // the four first-generation echoes were dropped and each sent one second-generation echo to queue B
    let mut echoed = 0;
    while let Some(echo) = rx_b.try_recv() {
        echoed += 1;
        drop(echo);
    }
    assert_eq!(echoed, 4);
    assert_eq!(DROPS.load(Ordering::SeqCst), 8);
}

#[test]
fn message_destructors_may_send_while_senders_are_swept() {
    finish_within(reentrant_send_from_a_destructor);
}

#[test]
fn recv_reports_disconnect_after_the_last_handle_drops() {
    let (tx, mut rx) = queue::<u32>(8);
    let tx2 = tx.clone();
    tx.send(1).unwrap();
    drop(tx);
    // one handle is left: no disconnect yet
    assert_eq!(recv_limited(&mut rx), 1);
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(60)).unwrap_err(),
        GkQueueError::TIMEOUT
    );
    tx2.send(2).unwrap();
    // a plain blocking `recv` on another thread observes the disconnect once the last handle is gone
    let waiter = thread::spawn(move || {
        let first = rx.recv();
        let second = rx.recv();
        (first, second)
    });
    thread::sleep(Duration::from_millis(60));
    drop(tx2);
    let (first, second) = finish_within(move || waiter.join().unwrap());
    assert_eq!(first, Ok(2));
    assert_eq!(second, Err(GkQueueError::DISCONNECTED));
}

#[test]
fn zero_capacity_is_rejected_and_huge_capacity_is_clamped() {
    let err = GkWriterQueueConfig::default()
        .with_capacity(0)
        .writer_queue::<u8>()
        .expect_err("capacity 0 is invalid");
    assert_eq!(err, GkQueueError::INVALID_CONFIG);
    let (tx, mut rx) = queue::<u8>(usize::MAX);
    tx.send(9).unwrap();
    assert_eq!(recv_limited(&mut rx), 9);
}

#[test]
fn defaults_and_error_surface() {
    let config = GkWriterQueueConfig::default();
    assert_eq!(config.capacity, 1024);
    for err in [
        GkQueueError::CLOSED,
        GkQueueError::DISCONNECTED,
        GkQueueError::TIMEOUT,
        GkQueueError::OUT_OF_MEMORY,
        GkQueueError::INVALID_CONFIG,
    ] {
        assert!(!err.message().is_empty());
        assert_eq!(err.to_string(), err.message());
        assert!(err.code() != 0);
    }
    use adaptif_gatotkaca_utils::GkTreiberChannelError as Raw;
    assert_eq!(GkQueueError::from(Raw::CLOSED), GkQueueError::CLOSED);
    assert_eq!(
        GkQueueError::from(Raw::DISCONNECTED),
        GkQueueError::DISCONNECTED
    );
    assert_eq!(GkQueueError::from(Raw::TIMEOUT), GkQueueError::TIMEOUT);
    assert_eq!(
        GkQueueError::from(Raw::OUT_OF_MEMORY),
        GkQueueError::OUT_OF_MEMORY
    );
    assert_eq!(
        GkQueueError::from(Raw::INVALID_CONFIG),
        GkQueueError::INVALID_CONFIG
    );
}

// ============================================================================
// Micro-benchmark (cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_suite writer::queue -- --ignored --nocapture)
// ============================================================================

fn run_bench(producers: u32) -> f64 {
    const PER_PRODUCER: u64 = 500_000;
    let (tx, mut rx) = queue::<GkPayload>(4_096);
    let started = Instant::now();
    let handles: Vec<_> = (0..producers)
        .map(|producer| {
            let tx = tx.clone();
            thread::spawn(move || {
                for seq in 0..PER_PRODUCER {
                    assert!(
                        tx.send(GkPayload::new(producer, seq)).is_ok(),
                        "queue is open"
                    );
                }
            })
        })
        .collect();
    drop(tx);
    let total = producers as u64 * PER_PRODUCER;
    let mut received = 0u64;
    while received < total {
        let msg = rx.recv_timeout(LIMIT).expect("bench message arrives");
        std::hint::black_box(&msg);
        received += 1;
    }
    let elapsed = started.elapsed();
    join_all(handles);
    total as f64 / elapsed.as_secs_f64()
}

#[test]
#[ignore = "micro-benchmark, run with --ignored --nocapture"]
fn bench_messages_per_second() {
    println!("payload {} bytes", std::mem::size_of::<GkPayload>());
    for producers in [1u32, 4] {
        // warm-up, then the measured run
        let _ = run_bench(producers);
        let rate = run_bench(producers);
        println!("producers={producers}: {:.2} M msgs/s", rate / 1_000_000.0);
    }
}

// ============================================================================
// Sends From A Thread-Local Destructor
// ============================================================================

mod late_sends {
    use adaptif_gatotkaca_sqlite::contracts::*;
    use adaptif_gatotkaca_sqlite::queue::{GkWriterQueueConfig, GkWriterTx};
    use adaptif_gatotkaca_sqlite::{GkArc, GkSqliteConfig, GkSqliteDb};
    use std::{
        cell::RefCell,
        sync::atomic::{AtomicBool, Ordering},
        thread,
        time::{Duration, Instant},
    };

    /// Waits for a thread-local destructor to say it ran: a scope ends before its threads' destructors do.
    fn wait_for(flag: &AtomicBool) {
        let start = Instant::now();
        while !flag.load(Ordering::SeqCst) {
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "the destructor never ran"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    static QUEUE_DONE: AtomicBool = AtomicBool::new(false);
    static DB_DONE: AtomicBool = AtomicBool::new(false);

    /// Sends from its destructor, which runs after the thread's senders are gone when it was made before them.
    struct GkLateSender {
        tx: RefCell<Option<GkArc<GkWriterTx<u32>>>>,
    }

    impl Drop for GkLateSender {
        fn drop(&mut self) {
            if let Some(tx) = self.tx.borrow_mut().take() {
                for i in 1..=8 {
                    tx.send(i).unwrap();
                }
            }
            QUEUE_DONE.store(true, Ordering::SeqCst);
        }
    }

    thread_local! {
        static LATE: GkLateSender = const { GkLateSender { tx: RefCell::new(None) } };
    }

    /// A thread that sends from a thread-local destructor, after the queue's own thread-local senders were destroyed,
    /// used to get a new sender for each message, and the receiver took them in another order.
    #[test]
    fn sends_from_a_thread_local_destructor_keep_the_order_sent() {
        let (tx, mut rx) = GkWriterQueueConfig::default()
            .writer_queue::<u32>()
            .unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                // Registered first, so destroyed last: after the queue's thread-local senders.
                LATE.with(|late| *late.tx.borrow_mut() = Some(tx.clone()));
                tx.send(0).unwrap();
            });
        });
        wait_for(&QUEUE_DONE);
        let mut got = Vec::new();
        while let Some(value) = rx.try_recv() {
            rx.taken();
            got.push(value);
        }
        assert_eq!(got.len(), 9, "{got:?}");
        // What the thread sent before its senders went is another sender's: only the late sends are ordered.
        got.retain(|value| *value != 0);
        assert_eq!(got, (1..=8).collect::<Vec<_>>());
        assert_eq!(tx.queued(), 0);
    }

    struct GkLateWriter {
        db: RefCell<Option<GkArc<GkSqliteDb>>>,
    }

    impl Drop for GkLateWriter {
        fn drop(&mut self) {
            if let Some(db) = self.db.borrow_mut().take() {
                for i in 1..=50i64 {
                    // By its text a statement for the writer: no reader is needed to tell.
                    drop(db.execute_async(format!("CREATE TABLE made_{i:02}(x)"), ()));
                }
            }
            DB_DONE.store(true, Ordering::SeqCst);
        }
    }

    thread_local! {
        static LATE_DB: GkLateWriter = const { GkLateWriter { db: RefCell::new(None) } };
    }

    /// The same through the database: one thread's writes are never reordered.
    #[test]
    fn async_writes_from_a_thread_local_destructor_keep_the_order_sent() {
        let dir = crate::fixtures::tempdir();
        let path = dir.path().join("late.db");
        let db = GkSqliteDb::open(path.to_str().unwrap(), GkSqliteConfig::default()).unwrap();
        db.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, x INTEGER)",
            (),
        )
        .unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                LATE_DB.with(|late| *late.db.borrow_mut() = Some(db.clone()));
                db.execute("INSERT INTO t(x) VALUES (0)", ()).unwrap();
            });
        });
        wait_for(&DB_DONE);
        // Behind everything the thread sent.
        db.execute("INSERT INTO t(x) VALUES (51)", ()).unwrap();
        let got = db
            .query_map(
                "SELECT name FROM sqlite_master WHERE name LIKE 'made_%' ORDER BY rowid",
                (),
                |r| r.get::<_, String>(0),
            )
            .unwrap();
        let sent: Vec<String> = (1..=50).map(|i| format!("made_{i:02}")).collect();
        assert_eq!(got, sent);
    }
}
