# Parity with rusqlite: transactions and commits

**THE ULTIMATE GOALS (NON-NEGOTIABLE):**

1. **NO CALLER SHALL SEE `SQLITE_BUSY` ("DATABASE IS LOCKED"), IN ANY CONDITION. THIS IS WHY THERE IS A WRITER THREAD.**
2. **THROUGHPUT OF WRITES UNDER MULTITHREADING SHALL BE SIGNIFICANTLY BETTER, BECAUSE THE WRITES ARE SERIALIZED.
   READS SHALL BE NO SLOWER THAN PLAIN RUSQLITE.**
3. **NO PANIC, IN ANY CASE, SHALL EVER KILL THE LONE WRITER `std::thread`.**

**ORDER OF PRIORITY (the same as in [`AGENTS.md`](AGENTS.md); the higher wins): 1. CORRECTNESS OF THE DATA. 2. NO LEAKS. 3. GOAL 3.
4. GOAL 1. 5. GOAL 2. 6. RUSQLITE PARITY.**

The owner has also decided: a wait that has to end, ends in `TIMEOUT`; an idle transaction is rolled back; and a
`transaction` closure has a commit of its own.

Within the goals, the crate does what `rusqlite` does, as a program with one connection per caller would see it: what a
call returns and what ends up in the table. Every difference is listed here, with its reason.

[`tests/parity/transactions.rs`](tests/parity/transactions.rs) runs the same code through plain `rusqlite` and
through this crate and compares the two. [`tests/goals/design_goals.rs`](tests/goals/design_goals.rs) holds the goals,
and the differences they need.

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
- **A removed function** leaves, as in SQLite itself, an entry that hides a function of the same name taking any number of arguments. The list the readers apply keeps one small entry for each function removed for that reason: it is bounded by the functions an application removes, not by how often.
- **Guard savepoints** are named `_gk_sp_{depth}` (rusqlite: `_rusqlite_sp` at every depth), so a `RELEASE` or `ROLLBACK TO` sent as SQL that names one differs.
- **Writes that share a commit** are each answered as on a connection of its own: when the shared transaction is lost,
  those that did not cause it run again, each alone. A write that leaves a deferred foreign key broken gets its own
  `COMMIT` at once, and that error: what another caller writes after it cannot mend the key for it.

## Different because a goal wins

| rusqlite | this crate | Goal |
|---|---|---|
| A caller that waited too long for a lock gets `SQLITE_BUSY` | It gets `TIMEOUT`, after `busy_timeout` (also set by `PRAGMA busy_timeout`) | 1 |
| `transaction()`, `unchecked_transaction()` and `BEGIN` take no lock until needed (`DEFERRED`) | They take the write lock at once (`IMMEDIATE`), also when `DEFERRED` is asked for; so does a savepoint guard with no transaction around it | 1 |
| A `Savepoint` on its own, left open (`DropBehavior::Ignore`), is ended and committed by `RELEASE name` | The guard's savepoint sits in the `BEGIN IMMEDIATE` it took the lock with, which a `RELEASE` does not end: send `COMMIT` | 1 |
| A transaction stays open until it is ended | One idle for `idle_transaction_timeout` (15 s; `None` turns it off) is rolled back, and its owner gets `TRANSACTION_ABORTED` until it sends `ROLLBACK`, `COMMIT`, `RELEASE` or `BEGIN`. A guard says that for its own transaction only: a savepoint guard inside another guard's transaction leaves it to that guard, `savepoint()` of a guard whose transaction was lost is `TRANSACTION_ABORTED`, and so is `finish` of a guard that was to commit | 1 |
| `execute_batch` without `BEGIN` commits statement by statement | The batch is one transaction, kept whole or not at all | 2 |
| A commit hook is asked once for each write | Once for each commit, which may carry many writes. `true` rolls that commit back, and then each of its writes runs again in a commit of its own, about which the hook is asked again. `autobatch(false)` gives one per write from the start | 2 |
| Each `execute` without `BEGIN` commits on its own | Writes queued together share one commit | 2 |
| A `wal_hook`'s error is the `COMMIT`'s | The next call returns it, and does not run (`WAL_HOOK_FAILED`): many callers would be told that committed writes failed. A hook set on the `Connection` itself keeps rusqlite's behaviour | 2 |
| A dropped guard's failure is not heard of: `DropBehavior::Commit` refused, a savepoint that cannot be undone | The thread's next call returns it and does not run, and a `commit` rolls back | data |
| `finish` of a guard that was to commit is `Ok` when the commit is refused, with the writes lost | It is the commit's error | data |
| A guard with `DropBehavior::Commit` whose `commit()` failed commits again as it drops, and may succeed | It rolls back: what was said to have failed is not kept | data |
| With a system's SQLite that is compiled with foreign keys off, they are off | On, as in the bundled one, unless the pragmas turn them off | data |

## Where the code misses the goals today

Defects against the goals, not accepted differences.

| Goal | What happens now | Why | Direction of a fix |
|---|---|---|---|
| 1 | `TIMEOUT` at once, with no wait, if another connection committed meanwhile: after `SAVEPOINT` sent as SQL, or a `BEGIN` a closure runs on its own connection | Neither takes the write lock until it writes | Take the lock at an outermost `SAVEPOINT` |
| 1 | `TIMEOUT` when another process holds the file's lock longer than `busy_timeout` | The writer cannot serialize what it does not run | None possible beyond waiting longer |
| 1 | Behind such a lock, queued writes time out one after another, each after its own wait | Each begins on its own | Fail what is queued together |
| 2 | Reads are slower than `rusqlite` with four threads: on the Ryzen 5 7520U laptop, 0.70x with four readers beside one writer, and 0.83x for point reads alone (0.95x with one thread, 1.00x with eight). The Ryzen 5 4600G desktop showed 0.72x and 0.95x before 2026-12-11 | Not investigated | Profile before changing anything |
| 2 | Three writers beside four busy readers write slower than `rusqlite`: 0.91x on the Ryzen 5 7520U laptop (0.74x to 1.01x across six runs), where four or eight writers alone are 1.17x and 1.54x. The Ryzen 5 4600G desktop showed 1.24x before 2026-12-11 | Not investigated | Profile before changing anything |

The figures are those of the [README](README.md#benchmarks), measured on 2026-12-11 on a machine that was not quiet; measure on yours.

## Accepted by the owner

Not defects: the owner chose these where goals pull apart.

| Goal given way | What happens | Why |
|---|---|---|
| 2 | A `transaction` closure never shares a commit, also with `autocommit_mode` off | So that a closure's `COMMIT` decides nothing for others |
| 2 | A plain `execute` that runs on the calling thread, while the writer has nothing to do, commits alone | Two thread hand-offs cost more than the statement; under load the writer never lends its seat, and writes share commits again |

## Panics (goal 3)

A panic never kills the writer thread: one in a closure fails that call (`Panic`), one in a waker is contained, and any
other is caught around the writer's loop, which rolls back what was open, answers whoever was waiting, and goes on.
What no Rust code can catch ends the whole process rather than the writer alone:

- a build with `panic = "abort"`;
- a panic that unwinds into SQLite's C code (rusqlite catches the callbacks, not every destructor SQLite runs);
- a panic while another unwinds: in the application's panic hook, or of two values one closure captured;
- a stack overflow: an SQL expression nested deeper than the writer's stack has room for (`writer_thread`).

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
