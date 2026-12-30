# AGENTS.md: the way of a write

Scope: `src/writing/`, the implementation of `contracts/writing/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).
Read `DESIGN.md`, "The write path", first.

| File | Holds |
|---|---|
| `writer.rs` | the writer thread, its seat (`GkWriterSeat`), batches, commits |
| `queue.rs` | the writer queue: the Treiber channel, many producers and one consumer |
| `reply.rs` | the reply oneshot, with pooled nodes |
| `caller.rs` | `GkCallerId`: who a message comes from |
| `spin.rs` | waiting awake before sleeping, per platform |
| `wal_file.rs` | `join_wal_writes`: a VFS that writes a frame of the WAL with one call |

## The writer thread never dies

- What is not the crate's own (closure, waker, a reply's wake or drop, a hook's or captured value's destructor) runs through
  `contain` (`helpers/contain.rs`), which also drops the panic payload.
- `recover` is a net under the loop: don't rely on it for code you can name.
- No `unwrap`, `expect` or indexing in the writer's own code.
- No recursion over what is queued: nothing a job runs calls `drain_pending`. A stack overflow is not a panic: it ends the process.
- Closures that will not run are dropped one at a time (`discard`), never with the collection that holds them.

## Writes

- One writing connection, one queue. No second of either.
- A write's own error is final: no retries. The one re-run is `run_again`: after a lost shared commit, the writes that did not
  cause it, each alone, only when certainly not committed.
- Sending never waits: a thread's share grows past `writer_queue_size` for a burst and shrinks back.
- No sleep, snooze or backoff loop around the channel.
- A command only the crate may send is a `GkSqliteMsg::Internal`, never a public `Control` number.

## The seat: a plain synchronous write on the calling thread

- Only the thread holding it touches the writer's state.
- Lent only while the writer sleeps, in autocommit mode, with no transaction, session, batch or queued work; reclaimed before
  each message.
- A caller backs off while anything is queued, so it never overtakes its own writes.
- Never for transaction control or connection statements.
- It commits alone, the one exception to shared commits, by measurement (README, "Benchmarks").
- Keep the `calling_thread` tests of `tests/api/features.rs` passing.

## No leaks

- Thread-locals keyed by queue id are swept when the queue closes (`sweep_closed`, `sweep_thread_senders`). Test:
  `a_thread_frees_its_sender_of_a_closed_queue_at_its_next_send`.
- The writer unlinks closed slots and forgets their threads (`prune_threads`).

## The WAL file

- A page is held back only as the append after the last frame, where SQLite writes the header next. Any other page goes out
  as it comes: held, it could land on another process's frame.
- No panic in an `extern "C"` function: it ends the process.
- After a change: `just miri-wal-file`. `sqlite_never_leaves_a_page_held` must fail when every page is held.

## Spinning

- Measure throughput and CPU before changing `spin.rs` (last section of `tests/bench/vs_rusqlite.rs`).
- `GkSpinOptions` turns either side off, not how a pool's threads wait. Keep `every_kind_of_write_works_with_spinning_off` passing.

Tests: `tests/writer/`, `tests/unit/writing/`, `tests/goals/`, `tests/transactions/`.
