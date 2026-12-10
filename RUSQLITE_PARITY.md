# Parity with rusqlite: transactions and commits

## ULTIMATE DESIGN GOALS (NON-NEGOTIABLE)

1. **NO CALLER SHALL SEE `SQLITE_BUSY` ("DATABASE IS LOCKED"), IN ANY CONDITION. THIS IS WHY THERE IS A WRITER THREAD.**
2. **THROUGHPUT OF READS AND WRITES UNDER MULTITHREADING SHALL BE SIGNIFICANTLY BETTER, BECAUSE THE WRITES ARE
   SERIALIZED.**

**THESE OUTRANK PARITY.** A plain `rusqlite` program with a connection per thread gets `SQLITE_BUSY` and commits one
write at a time. Copying that is not the aim.

## The parity rule

Within those goals, **do what `rusqlite` does**, as a program with one connection per caller would see it: what a call
returns and what ends up in the table. A difference is kept when a goal needs it, or when the two cannot be made the
same ([What cannot be the same](#what-cannot-be-the-same)). One that merely seems safer is not.

`tests/test_transaction_parity.rs` runs the same code through plain `rusqlite` and through this crate and compares what
the caller was told and what is in the table. The tables below describe **the code as it is now**. Parts of it copy
`rusqlite` where a goal says otherwise: they are marked, and listed under
[Where the code misses the goals today](#where-the-code-misses-the-goals-today).

## What plays which part

| rusqlite | this crate |
|---|---|
| a connection | a thread's use of a `GkSqliteDb` |
| `conn.transaction()`, work, then `commit()` on success or drop on failure | `db.transaction(\|conn\| ..)`: returning `Ok` is `commit()`, `Err` or a panic is the drop |
| `conn.savepoint()` inside an open transaction | `db.transaction(\|conn\| ..)` while your thread is inside `BEGIN` |
| `conn.unchecked_transaction()`, `Transaction`, `Savepoint`, `DropBehavior` | `db.unchecked_transaction()`, `GkTransaction`, `GkSavepoint`, the same `DropBehavior`; `!Send`, as there |
| `conn.execute("BEGIN")` and friends | `db.execute("BEGIN")` and friends; the transaction belongs to the calling thread |
| `&mut Connection` | `db.writer_connection(\|conn\| ..)` |

## Closures: `transaction` against rusqlite's `Transaction`

A closure may do anything to its transaction that code holding a `Transaction` may. It begins `DEFERRED`; the crate
then issues a real `COMMIT`, and that `COMMIT`'s own error is the answer. (`DEFERRED` breaks goal 1.)

| The closure | Caller is told | Rows kept |
|---|---|---|
| returns `Ok` | `Ok` | all |
| returns `Err`, or panics | its error (`Panic` for a panic) | none |
| rolls a savepoint back, or leaves one open | `Ok` | what the savepoints kept |
| ignores a failed statement | `Ok` | the statements that succeeded |
| sends `BEGIN` | `cannot start a transaction within a transaction` | none |
| leaves a deferred foreign key broken | `FOREIGN KEY constraint failed` | none |
| passes on the error of a rollback by SQLite (`INSERT OR ROLLBACK`, `RAISE(ROLLBACK)`) | that error | none |
| ignores a rollback by SQLite | `cannot commit - no transaction is active` | none |
| ignores it, then writes | `cannot commit - no transaction is active` | **the later writes**: they ran in autocommit |
| sends `COMMIT` | `cannot commit - no transaction is active` | **what it committed** |
| sends `COMMIT`, then writes | `cannot commit - no transaction is active` | all |
| sends `COMMIT`, then returns `Err` | its error | what it committed |
| sends `ROLLBACK` | `cannot commit - no transaction is active` | none |
| sends `ROLLBACK`, then writes | `cannot commit - no transaction is active` | the later writes |
| sends `COMMIT; BEGIN` or `ROLLBACK; BEGIN`, writes, returns `Ok` | `Ok` | what the first `COMMIT` kept, and the new transaction |
| sends `COMMIT; BEGIN`, writes, returns `Err` | its error | what was committed |

**An error from `transaction` does not always mean nothing was written**: a closure that ends its own transaction can
leave rows behind, as with `rusqlite`. Leave `COMMIT` and `ROLLBACK` to the crate, and an error means nothing was kept.

Inside your own `BEGIN` the closure is rusqlite's `savepoint()`, and ends and fails as a `Savepoint` does.

## Everything else

- **Guards** end, drop and fail as rusqlite's do, with SQLite's own errors. A statement run beside an open guard on the
  same thread joins its transaction. `DropBehavior::Panic` panics and leaves the transaction open.
- **SQL**: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` get SQLite's own answers.
- **`execute_batch`** commits statement by statement; a failure keeps what ran before it. (Costs goal 2.)
- **After SQLite rolls a transaction back**, the next statement runs on its own.
- **A transaction stays open** until it is ended, its thread exits, or the database closes. (Risks goal 1.)
- **Another caller** behind a transaction waits up to `busy_timeout` (set by `busy_timeout` or `PRAGMA busy_timeout`),
  then gets `database is locked`. (Breaks goal 1.) Its own `COMMIT` or `ROLLBACK` with nothing open is answered at once.
- **`writer_connection`** is the connection: no transaction or savepoint is put around the closure, and one it leaves
  open is your thread's.
- **Writer hooks** are asked, and told, once per write. A `wal_hook`'s error is the write's, although the write is made.
- **Writes that share a commit** (`autobatch`, an optimisation of this crate) are each answered as on a connection of
  its own: when the shared transaction is lost, those that did not cause it run again, each alone.

## Where the code misses the goals today

These are defects against the goals, not accepted differences. None is fixed yet.

| Goal | What happens now | Why | Direction of a fix |
|---|---|---|---|
| 1 | A caller that waits `busy_timeout` behind a held transaction gets `SQLITE_BUSY`, `database is locked` | Copied from `rusqlite` | Wait as long as it takes, or end the wait with an error of the crate's own |
| 1 | A `transaction` closure that reads, then writes, gets `database is locked` at once, with no wait, if another connection committed in between (another process, or a second `GkSqliteDb` on the file) | The closure begins `DEFERRED`, as `rusqlite`'s does. Guards and `BEGIN` do too | Begin the writer's transactions `IMMEDIATE` |
| 1 | A transaction nobody ends holds up every writer until their waits expire | `idle_transaction_timeout` is off by default, as on a connection | Restore a default limit |
| 1 | A read of an in-memory or rollback-journal database during a long write can fail with `database is locked` after `busy_timeout` | Without WAL a reader and the writer exclude each other | Send such reads to the writer, or hold them until it is done |
| 1 | Another process holding the file's lock longer than `busy_timeout` surfaces `SQLITE_BUSY` | The writer cannot serialize what it does not run | The writer waits and retries the lock without surfacing it; this is the one case that cannot be prevented, only waited out |
| 2 | An `execute_batch` without `BEGIN` commits each statement, and shares a commit with nobody | Copied from `rusqlite` | Run the batch in one transaction, in the shared commit |
| 2 | A `transaction` closure never shares a commit, also with `autocommit_mode` off | So that a closure's `COMMIT` decides nothing for others | Share again where the closure cannot have ended the transaction |
| 2 | While a writer hook is registered, no writes share a commit | So that the hook is asked once per write | Share, and document that a hook sees batches |
| 2 | Reads are not faster than `rusqlite`: on a Linux desktop, 0.95x to 1.00x for point reads, 0.72x beside a writer | Not investigated | Profile before changing anything |

The read figures, and the write figures in the README (1.20x with 4 clients, 1.52x with 8), were measured before the
parity changes and have not been rerun.

## What cannot be the same

| rusqlite | this crate | Why |
|---|---|---|
| `busy_handler` decides how long to wait for a lock | It is set on the connections, but work queued behind a transaction waits `busy_timeout` | The wait is in the writer's queue; a handler that sleeps would stop the writer |
| Every read on a connection sees its open transaction | `query_*` do; `read(..)` does not, and `*_async` and pooled reads refuse while your thread holds one | Those run on other connections, and a `read` closure cannot be sent to the writer |
| `random()`, `now` and other functions are evaluated once per write | Again for a write that is run again after another lost their shared commit | Nothing of the first run was committed; `autobatch(false)` avoids it |
| (no counterpart) | A hook set on the writer's `Connection` itself, not through `GkSqliteDb`, leaves writes sharing commits | The crate cannot see it |

## Beyond rusqlite

These have no counterpart, and so no behaviour to copy:

- **Sessions** (`begin_session`) and the **async guards** (`transaction_async`): a transaction held by an id, not by a
  thread. A plain call on the thread waits behind it. It ends when its transaction ends.
- **`idle_transaction_timeout`**, off unless set: a transaction unused that long is rolled back, and whoever held it
  gets `TransactionAborted` until it acknowledges.
- **`execute_many`**: all rows or none.
