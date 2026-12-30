# AGENTS.md: the way of a read

Scope: `src/reading/`, the implementation of `contracts/reading/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).
Read `DESIGN.md`, "The read path", first.

| File | Holds |
|---|---|
| `reader.rs` | each thread's read connection, in its slot (`GkThreadSlot`), and the registry of slots (`GkSlotRegistry`) |
| `read_pool.rs` | `GkReadPool`: reads on an executor the application passes in |

## Rules

- A read runs on the calling thread, or on a thread of the `GkDbAsyncRead` it is handed to. Nowhere else.
- The crate never retries a read.
- A thread's state of a database lives in its slot. No other thread-local keyed by database id.
- Slots do not leak: the database closes all when it drops, a thread's exit closes its own, the writer unlinks closed ones.
  Test: `dropping_the_database_closes_every_threads_reader`.

## The pool

- `GkReadPool` is generic over `BlockingExecutor`, given to `with_pool`. The crate builds no threads for it.
- `adaptif-gatotkaca-threadpool` is no dependency of the library, not even for development (owner); `tests/` has it.
- No bound and no shutdown of its own. A read waits for the executor, always: never handed back, never run elsewhere (owner).
- `spawn_read` stays generic over the closure and its result.
- No sleep, snooze or backoff loop: waiting is the executor's.

Tests: `tests/pool/`, `tests/unit/reading/`, `tests/api/routing.rs`.
