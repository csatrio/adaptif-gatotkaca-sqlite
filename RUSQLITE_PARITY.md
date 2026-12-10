# Parity with rusqlite: transactions and commits

The rule for this crate's transaction behaviour: **do what `rusqlite` does**, as a program with one connection per
caller would see it. Where the two cannot be made the same, the difference is listed under
[What cannot be the same](#what-cannot-be-the-same). A difference that merely seems safer is not kept.

`tests/test_transaction_parity.rs` runs the same code through plain `rusqlite` and through this crate and compares what
the caller was told and what is in the table. What follows is what those tests check.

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
then issues a real `COMMIT`, and that `COMMIT`'s own error is the answer.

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
- **`execute_batch`** commits statement by statement; a failure keeps what ran before it.
- **After SQLite rolls a transaction back**, the next statement runs on its own.
- **A transaction stays open** until it is ended, its thread exits, or the database closes.
- **Another caller** behind a transaction waits up to `busy_timeout` (set by `busy_timeout` or `PRAGMA busy_timeout`),
  then gets `database is locked`. Its own `COMMIT` or `ROLLBACK` with nothing open is answered at once.
- **`writer_connection`** is the connection: no transaction or savepoint is put around the closure, and one it leaves
  open is your thread's.
- **Writer hooks** are asked, and told, once per write. A `wal_hook`'s error is the write's, although the write is made.
- **Writes that share a commit** (`autobatch`, an optimisation of this crate) are each answered as on a connection of
  its own: when the shared transaction is lost, those that did not cause it run again, each alone.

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
