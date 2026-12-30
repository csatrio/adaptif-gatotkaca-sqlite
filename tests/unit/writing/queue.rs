//! `src/writing/queue.rs`.

// ============================================================================
// Import Definition
// ============================================================================

use crate::contracts::*;
use crate::queue::{GROWN, GkTlsSender, SENDERS, sweep_thread_senders, writer_queue};
use std::cell::Cell;

// ============================================================================
// Tests
// ============================================================================

/// Whether this thread holds a sender of the queue `id`.
pub(crate) fn holds_sender(id: u64) -> bool {
    SENDERS.with(|cell| cell.borrow().contains_key(&id))
}

/// The nodes this thread's sender of the queue `id` holds.
fn sender_nodes(id: u64) -> Option<usize> {
    SENDERS.with(|cell| cell.borrow().get(&id).map(GkTlsSender::nodes))
}

#[test]
fn a_thread_frees_its_sender_of_a_closed_queue_at_its_next_send() {
    let config = GkWriterQueueConfig { capacity: 4 };
    let (closing_tx, closing_rx) = writer_queue::<u32>(&config).unwrap();
    let (open_tx, mut open_rx) = writer_queue::<u32>(&config).unwrap();
    closing_tx.send(1).unwrap();
    let closing = closing_tx.queue_id();
    assert!(holds_sender(closing));
    drop(closing_rx);
    // A send to another queue sees that one closed, and frees this thread's slab of it.
    open_tx.send(2).unwrap();
    assert!(!holds_sender(closing));
    assert_eq!(open_rx.try_recv(), Some(2));
    // So does a sweep on its own, for a thread that only reads.
    let (other_tx, other_rx) = writer_queue::<u32>(&config).unwrap();
    other_tx.send(3).unwrap();
    let other = other_tx.queue_id();
    drop(other_rx);
    sweep_thread_senders();
    assert!(!holds_sender(other));
}

/// Drains `rx`, telling the queue each message was taken.
fn drain(rx: &mut GkWriterRx<u32>) -> Vec<u32> {
    let mut got = Vec::new();
    while let Some(value) = rx.try_recv() {
        rx.taken();
        got.push(value);
    }
    got
}

#[test]
fn a_burst_past_the_capacity_never_waits_keeps_its_order_and_shrinks_back_after() {
    let config = GkWriterQueueConfig { capacity: 4 };
    let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
    // Nothing receives meanwhile: a bounded queue would wait at the fifth send for good.
    for i in 0..100 {
        tx.send(i).unwrap();
    }
    let id = tx.queue_id();
    assert!(
        sender_nodes(id).unwrap() > 4,
        "the sender grew for the burst"
    );
    assert_eq!(
        drain(&mut rx),
        (0..100).collect::<Vec<_>>(),
        "in the order sent"
    );
    // The first send once the burst is over gives the growth back.
    tx.send(100).unwrap();
    assert_eq!(sender_nodes(id), Some(4), "back to the slab");
    assert_eq!(drain(&mut rx), vec![100]);
}

#[test]
fn a_thread_that_only_reads_after_a_burst_shrinks_back_too() {
    let config = GkWriterQueueConfig { capacity: 4 };
    let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
    for i in 0..50 {
        tx.send(i).unwrap();
    }
    let id = tx.queue_id();
    assert!(sender_nodes(id).unwrap() > 4);
    assert_eq!(drain(&mut rx).len(), 50);
    // The database sweeps at every read.
    sweep_thread_senders();
    assert_eq!(sender_nodes(id), Some(4));
    assert!(!GROWN.with(Cell::get), "nothing is left grown to look at");
}

#[test]
fn a_thread_whose_last_send_grew_its_sender_shrinks_back_at_its_next_read() {
    let config = GkWriterQueueConfig { capacity: 4 };
    let (tx, mut rx) = writer_queue::<u32>(&config).unwrap();
    // The fifth send is the one that grows the sender, and the thread sends nothing after it.
    for i in 0..5 {
        tx.send(i).unwrap();
    }
    let id = tx.queue_id();
    assert!(sender_nodes(id).unwrap() > 4);
    assert_eq!(drain(&mut rx).len(), 5);
    sweep_thread_senders();
    assert_eq!(sender_nodes(id), Some(4));
}
