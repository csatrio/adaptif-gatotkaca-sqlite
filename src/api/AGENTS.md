# AGENTS.md: the API

Scope: `src/api/`, the implementation of `contracts/api/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).

| File | Holds |
|---|---|
| `database.rs` | opening, closing, `Drop`, owners (`counted`), `GkWriterControl` |
| `dispatch.rs` | where a call runs: this thread's reader (`with_reader`) or the writer; classification for a database |
| `sync_api.rs` | the synchronous methods |
| `async_api.rs` | `GkSqliteFuture`, `read`, `*_async`, and `*_on` (reads on a pool) |
| `transaction_api.rs` | `GkTransaction`, `GkSavepoint`: the calling thread's own `BEGIN` and `SAVEPOINT` |
| `async_transaction.rs` | the async guards and `GkBeginFuture` |
| `connection_api.rs` | rusqlite's `Connection` methods: queries, pragmas, state, settings, hooks, backup, blob, serialize |

## Rules

- `sync_api.rs` returns results; `async_api.rs` returns futures driven by `poll` alone, and never blocks.
- A future never holds an unsent message: the thread's next write could overtake it.
- A `GkBeginFuture` dropped before its answer leaves no session holding the writer (`GkBeginTicket`).
- A guard's undo sent from `Drop` is not overtaken by its next message.
- A closure given to `transaction`, `read` or `*_async` does not call back into the same `GkSqliteDb`; it uses the `conn` it
  receives. A row callback does not read from it.
- A method behind a rusqlite feature is behind the same feature here.

Tests: `tests/api/`, `tests/transactions/`, `tests/parity/rusqlite_api.rs`.
