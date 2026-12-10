# Parity with rusqlite: transactions and commits

The rule for this crate's transaction behaviour: **do what `rusqlite` does.** Where it cannot, or deliberately does not,
the difference is listed here with its reason. A new difference needs a reason of the same weight.

`tests/test_transaction_parity.rs` runs the same code through a plain `rusqlite::Connection` and through this crate and
compares what the caller was told and what is in the table. The tables below are what those tests check.

## What plays which part

| rusqlite | this crate |
|---|---|
| `conn.transaction()`, work, then `commit()` on success or drop on failure | `db.transaction(\|conn\| ..)`: returning `Ok` is `commit()`, `Err` or a panic is the drop |
| `conn.savepoint()` inside an open transaction | `db.transaction(\|conn\| ..)` while your thread is inside `BEGIN` |
| `conn.unchecked_transaction()`, `Transaction`, `Savepoint`, `DropBehavior` | `db.unchecked_transaction()`, `GkTransaction`, `GkSavepoint`, the same `DropBehavior` |
| `conn.execute("BEGIN")` and friends | `db.execute("BEGIN")` and friends; the transaction belongs to the calling thread |
| `&mut Connection` | `db.writer_connection(\|conn\| ..)` |

## Closures: `transaction` against rusqlite's `Transaction`

A closure may do anything to its transaction that code holding a `Transaction` may. The crate then issues a real
`COMMIT`, and that `COMMIT`'s own error is the answer. The results are the same in both `autocommit_mode` settings and
with the `hooks` feature on or off.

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
| sends `COMMIT`, then writes | `cannot commit - no transaction is active` | all: the later writes ran in autocommit |
| sends `COMMIT`, then returns `Err` | its error | what it committed |
| sends `ROLLBACK` | `cannot commit - no transaction is active` | none |
| sends `ROLLBACK`, then writes | `cannot commit - no transaction is active` | the later writes |
| sends `COMMIT; BEGIN` or `ROLLBACK; BEGIN`, writes, returns `Ok` | `Ok` | what the first `COMMIT` kept, and the new transaction |
| sends `COMMIT; BEGIN`, writes, returns `Err` | its error | what was committed; the new transaction is rolled back |

**An error from `transaction` does not always mean nothing was written.** A closure that ends its own transaction can
leave rows behind, exactly as with `rusqlite`. Return `Ok` or `Err` and leave `COMMIT` and `ROLLBACK` to the crate, and
an error means nothing was kept.

### Inside your own `BEGIN`

The closure is rusqlite's `savepoint()`. The rows above hold with these changes, as they do for a `Savepoint`:

- A closure that ends the transaction is told `no such savepoint: _gk_writer` (rusqlite names its own `_rusqlite_sp`).
- After `COMMIT; BEGIN` or `ROLLBACK; BEGIN`, you are left inside the new transaction, with the closure's writes in it,
  also when the call failed.
- If the closure's failure cannot be undone because it ended a savepoint around its own, what it left stays in your
  transaction.

## Transaction guards and SQL

Guards behave as rusqlite's: a drop rolls back (or does what `set_drop_behavior` says), `commit` after a `COMMIT` sent
through the guard is an error, a dropped savepoint is undone.

Transaction control sent as SQL gets SQLite's own answers: `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`,
`RELEASE`, `ROLLBACK TO`; `COMMIT` without `BEGIN`; `BEGIN` twice; a `COMMIT` refused by a deferred foreign key, which
leaves the transaction open to be mended; a batch or statement that fails inside `BEGIN`, which leaves it open too.

## Differences, and why

### Because one writer serves every thread

| rusqlite (a connection per thread) | this crate | Why |
|---|---|---|
| A statement run beside an open `Transaction` on the same connection joins it | While a guard or session is open, `db.execute` waits and fails with `Timeout`; use the guard's methods | A guard may move between threads; the database's own methods cannot tell whose it is |
| Another connection's write fails with `SQLITE_BUSY` after `busy_timeout` | It queues, then fails with `Timeout` after `busy_timeout` | The wait is in the writer's queue, not in SQLite |
| A transaction left open stays open | Rolled back after `idle_transaction_timeout` (15 s); the next call gets `TransactionAborted` | It holds up every other writer |
| `writer_connection` has no counterpart: you hold the connection | Outside your `BEGIN`, a transaction the closure leaves open is rolled back and the call fails | It would carry over into other callers' writes |
| (the same) | Inside your `BEGIN`, a closure that fails or panics has its writes undone; it may still `COMMIT` or `ROLLBACK` your transaction | The closure is a unit that failed |
| `busy_handler` and `PRAGMA busy_timeout` govern the wait | They change the connections, not how long queued work waits | As above |

### Because writes share commits (`autobatch`, on by default)

| rusqlite | this crate | Why |
|---|---|---|
| A rollback by SQLite, or a failed `COMMIT`, concerns your statement only | It fails every plain write batched with it; each caller is told, and none of them is kept | One `COMMIT` for many writes is where the throughput under concurrency comes from |
| A commit hook is asked once per write | Once per batch; `true` rolls all of it back | (the same) |
| A `wal_hook` error is the `COMMIT`'s error, although the commit is made | It is logged | Many callers would be told that committed writes failed, and send them again |

`autobatch(false)` removes the first two. A `transaction` closure never shares its commit.

### Chosen for safety

| rusqlite | this crate |
|---|---|
| `execute_batch` without transaction control commits statement by statement, so a failure keeps the earlier ones | The batch is one transaction: a failure keeps nothing |
| After SQLite rolls your `BEGIN` back, the next statement commits on its own | The thread's writes, and `writer_connection`, are refused with `TransactionAborted` until it sends `ROLLBACK`, `COMMIT`, `RELEASE` or `BEGIN`. `ROLLBACK` succeeds, where rusqlite says there is no transaction |
| A `Savepoint` that cannot be undone when dropped is left in place, and a later `commit` keeps its writes | The whole transaction is rolled back, and `commit` gets `TransactionAborted` |

The refusal in the second row applies when your thread already held the transaction before the message that lost it. One
batch that ends your transaction, begins another and has SQLite roll that back (`COMMIT; BEGIN; INSERT OR ROLLBACK
..`) only returns its error, as rusqlite does.

### Smaller ones

- A `transaction` closure begins with `BEGIN IMMEDIATE` (rusqlite's default is `DEFERRED`): the writer is the only
  connection that writes, so it takes the lock it will need at once. Guards and `BEGIN` sent as SQL keep their own kind.
- Reads run on other connections: a read does not see another caller's uncommitted writes, nor, outside the
  transaction's own methods, your own.
- Sessions and the async guards have no rusqlite counterpart.
