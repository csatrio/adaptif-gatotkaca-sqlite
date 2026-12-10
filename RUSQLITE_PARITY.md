# Parity with rusqlite: transactions and commits

**ORDER OF PRIORITY: 1. THE ULTIMATE GOALS. 2. RUSQLITE PARITY. WHERE THEY CONFLICT, THE GOAL WINS.**

**THE ULTIMATE GOALS (NON-NEGOTIABLE):**

1. **NO CALLER SHALL SEE `SQLITE_BUSY` ("DATABASE IS LOCKED"), IN ANY CONDITION. THIS IS WHY THERE IS A WRITER THREAD.**
2. **THROUGHPUT OF READS AND WRITES UNDER MULTITHREADING SHALL BE SIGNIFICANTLY BETTER, BECAUSE THE WRITES ARE
   SERIALIZED.**
3. **NO PANIC, IN ANY CASE, SHALL EVER KILL THE LONE WRITER `std::thread`.**

The owner has decided how they rank against each other: correctness of the data comes before all three; a wait that has
to end, ends in `Timeout`; an idle transaction is rolled back; goal 1 beats goal 2; and a `transaction` closure has a
commit of its own.

Within the goals, the crate does what `rusqlite` does, as a program with one connection per caller would see it: what a
call returns and what ends up in the table. Every difference is listed here, with its reason.

`tests/test_transaction_parity.rs` runs the same code through plain `rusqlite` and through this crate and compares the
two. `tests/test_design_goals.rs` holds the goals, and the differences they need.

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

A closure may do anything to its transaction that code holding a `Transaction` may. The crate then issues a real
`COMMIT`, and that `COMMIT`'s own error is the answer.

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

## The same as rusqlite

- **Guards** end, drop and fail as rusqlite's do, with SQLite's own errors. A statement run beside an open guard on the
  same thread joins its transaction. `DropBehavior::Panic` panics and leaves the transaction open.
- **SQL**: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` get SQLite's own answers.
- **After SQLite rolls a transaction back**, the next statement runs on its own.
- **Your own `COMMIT` or `ROLLBACK` with nothing open** is answered at once, whoever else holds a transaction.
- **`writer_connection`** is the connection: no transaction or savepoint is put around the closure, and one it leaves
  open is your thread's.
- **Writes that share a commit** are each answered as on a connection of its own: when the shared transaction is lost,
  those that did not cause it run again, each alone.

## Different because a goal wins

| rusqlite | this crate | Goal |
|---|---|---|
| A caller that waited too long for a lock gets `SQLITE_BUSY` | It gets `GkSqliteErrorEnum::Timeout`, after `busy_timeout` (also set by `PRAGMA busy_timeout`) | 1 |
| `transaction()`, `unchecked_transaction()` and `BEGIN` take no lock until needed (`DEFERRED`) | They take the write lock at once (`IMMEDIATE`), also when `DEFERRED` is asked for; so does a savepoint guard with no transaction around it | 1 |
| A transaction stays open until it is ended | One idle for `idle_transaction_timeout` (15 s; `None` turns it off) is rolled back, and its owner gets `TransactionAborted` until it sends `ROLLBACK`, `COMMIT`, `RELEASE` or `BEGIN` | 1 |
| `execute_batch` without `BEGIN` commits statement by statement | The batch is one transaction, kept whole or not at all | 2 |
| A commit hook is asked once for each write | Once for each commit, which may carry many writes; `true` rolls all back. `autobatch(false)` gives one per write | 2 |
| A `wal_hook`'s error is the `COMMIT`'s | It is logged: many callers would be told that committed writes failed. A hook set on the `Connection` itself keeps rusqlite's behaviour | 2 |

## Where the code misses the goals today

Defects against the goals, not accepted differences.

| Goal | What happens now | Why | Direction of a fix |
|---|---|---|---|
| 1 | `Timeout` at once, with no wait, if another connection committed meanwhile: after `SAVEPOINT` sent as SQL, or a `BEGIN` a closure runs on its own connection | Neither takes the write lock until it writes | Take the lock at an outermost `SAVEPOINT` |
| 1 | `Timeout` when another process holds the file's lock longer than `busy_timeout` | The writer cannot serialize what it does not run | None possible beyond waiting longer |
| 1 | Behind such a lock, queued writes time out one after another, each after its own wait | Each begins on its own | Fail what is queued together |
| 2 | A `transaction` closure never shares a commit, also with `autocommit_mode` off | So that a closure's `COMMIT` decides nothing for others | None: accepted by the owner |
| 2 | Reads are not faster than `rusqlite`: on a Linux desktop, 0.95x to 1.00x for point reads, 0.72x beside a writer | Not investigated | Profile before changing anything |

The read figures, and the write figures in the README (1.20x with 4 clients, 1.52x with 8), were measured before the
changes of 2026-12-11 and have not been rerun.

## Panics (goal 3)

A panic never kills the writer thread: one in a closure fails that call (`Panic`), one in a waker is contained, and any
other is caught around the writer's loop, which rolls back what was open, answers whoever was waiting, and goes on.
Two cases no Rust code can catch, and both end the whole process rather than the writer alone: a build with
`panic = "abort"`, and a panic that unwinds into SQLite's C code (rusqlite catches the callbacks, not every destructor
SQLite runs).

## What cannot be the same

| rusqlite | this crate | Why |
|---|---|---|
| `busy_handler` decides how long to wait for a lock | It is set on the connections, but work queued behind a transaction waits `busy_timeout` | The wait is in the writer's queue; a handler that sleeps would stop the writer |
| Every read on a connection sees its open transaction | `query_*` do; `read(..)` does not, and `*_async` and pooled reads refuse while your thread holds one | Those run on other connections, and a `read` closure cannot be sent to the writer |
| `random()`, `now` and other functions are evaluated once per write | Again for a write that is run again after another lost their shared commit | Nothing of the first run was committed; `autobatch(false)` avoids it |

## Beyond rusqlite

These have no counterpart, and so no behaviour to copy:

- **Sessions** (`begin_session`) and the **async guards** (`transaction_async`): a transaction held by an id, not by a
  thread. A plain call on the thread waits behind it. It ends when its transaction ends.
- **`execute_many`**: all rows or none.
