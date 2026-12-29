# The design of adaptif-gatotkaca-sqlite

What the crate is built around, and why. The rules that keep it so are in [AGENTS.md](AGENTS.md), how an
application uses it is in [README.md](README.md), and how it compares with rusqlite, gaps included, is in
[RUSQLITE_PARITY.md](RUSQLITE_PARITY.md). This file explains; where it and those disagree, they win and this file is
out of date.

## The problem

SQLite in WAL mode lets any number of connections read beside one writer, but only one connection may write at a
time. A program that gives each thread a connection of its own, as plain rusqlite invites, has its writers fight
over the file's write lock: they sleep in SQLite's busy handler, commit one at a time, and sooner or later one of them
is handed `SQLITE_BUSY` ("database is locked").

The crate removes the fight instead of retrying it. Every write goes through one connection, owned by one thread,
the writer, which commits what has queued up together. Reads stay parallel, each thread on a read-only connection of
its own. Callers see one handle, `GkSqliteDb`, that behaves as a rusqlite connection would.

A reader is opened read-only. The one exception is a database with a rollback journal in a file (not WAL): there a
read-only connection fails a read at once when it meets the journal of a transaction being rolled back, so the reader
is opened able to write and kept from it by `query_only`. It still writes no row: every write goes through the writer.

## What it is for, in order

1. **Correctness of the data.** No committed write is lost, no write the caller was told failed is kept (beyond what
   rusqlite itself keeps), one thread's writes are never reordered, no read returns wrong rows.
2. **No leaks.** Whatever a thread, a queue or a database no longer needs is freed, at the latest at the next use.
3. **No panic kills the writer.** It is the only thread that writes: if it died, every caller would fail for good.
4. **No caller sees `SQLITE_BUSY`.** A wait that has to end, ends in `Timeout`.
5. **Throughput.** Concurrent writes much faster than rusqlite; reads no slower.
6. **rusqlite parity**, wherever the above allow.

The order is the owner's ([AGENTS.md](AGENTS.md)); each section below serves one or more of these.

## The shape

```
 caller threads                                  writer thread
 ──────────────                                  ─────────────
 read  ──► this thread's reader connection       one writer connection
           (query_only, in the thread's slot)     ▲
                                                  │ BEGIN IMMEDIATE
 write ──► this thread's sender ──► Treiber ──────┤ write, write, write ...
           (FIFO per thread)        channel       │ COMMIT, publish the commit counter
                ▲                                 │ reply to each caller
                └──── reply oneshot ◄─────────────┘

 write, writer idle ──► the writer's seat: runs on the caller's thread, on the same writer connection
```

The crate starts one thread of its own, the writer. Reads run on the calling thread, or on a `GkReadPool` thread the
caller hands them to. There is no async runtime: futures are driven by `poll` alone.

## Routing: which connection runs a statement

Every statement is classified once per thread and SQL text (`router.rs`), by SQLite itself
(`sqlite3_stmt_readonly` on the thread's reader) except where the text settles it: transaction control, statements
about the connection (`PRAGMA` that sets something, `ATTACH`, `VACUUM`), and `CREATE`/`DROP`/`REINDEX`, which SQLite
can call read-only when they have nothing to do. Read-only statements run on the reader; everything else goes to the
writer. A statement that reports on the connection that runs it (`last_insert_rowid()`, `changes()`), or that reads a
temporary or attached schema only the writer has, also goes to the writer.

## The write path

**The queue.** A `GkTreiberChannel` (`queue.rs`): many producers, one consumer, lock-free. Each producing thread has
its own sender, kept in a thread-local, so the channel keeps that thread's messages in the order sent; across threads
there is no order, and a caller that needs one awaits the earlier reply. A send never waits: a thread's share of the
queue starts at `writer_queue_size` nodes and grows for a burst, then shrinks back. This is what lets the async API
never block, without letting a held-back message be overtaken.

**The batch.** The writer takes messages until the queue is empty. Writes join one transaction (`BEGIN IMMEDIATE`),
each in a savepoint of its own when it has several statements, so that one write's failure is undone alone and
answered at once. The others wait for the `COMMIT` that ends the batch: when the queue is drained, when 64 writes
have joined, at once with `autobatch` off, or after 5 ms outside autocommit mode. Anything that is not a plain write
(a closure, a checkpoint, a statement about the connection) first commits the batch, then runs on its own.

One `COMMIT` and one WAL sync for many writes is where the write throughput comes from; one connection writing is why
no caller meets the write lock.

**Each caller is answered as if it had a connection of its own.** When a failure loses the whole shared transaction
(`INSERT OR ROLLBACK`, a deferred foreign key at `COMMIT`, a commit hook that says no, a full disk), the writes that
did not cause it run again, each alone (`run_again`), and only when they are certainly not committed. That is the one
re-run in the crate: a write's own error is final.

**Read your writes.** The writer publishes the commit's sequence number with `Release` (the commit counter) before it
replies. A caller holding an acknowledgement can therefore read its write at once, on its own reader: reads never wait
for the writer and never fall back to it.

**The seat.** Two thread hand-offs cost more than a small statement on a busy machine. So while the writer thread
sleeps with nothing open and nothing queued, in autocommit mode, it lends its state (`GkWriterSeat`): a plain
synchronous `execute` then runs on the calling thread, on the same writer connection, as rusqlite would, and commits
alone. An atomic says who holds the seat; the writer takes it back before its next message, and a caller backs off
while anything is queued, so it never overtakes its own earlier writes. Under load the writer never sleeps, and
writes share commits again.

## Transactions and who holds the writer

A transaction is held by a **thread** (it sent `BEGIN` or `SAVEPOINT`, or holds a `GkTransaction` guard, as a
connection would) or by a **session** (an id, for async code and for steps not known up front; the async guards are
sessions). While one is open, the writer's lease names its holder: the holder's statements run in it, everyone else's
work queues behind it and is answered with `Timeout` after `busy_timeout`. A lease unused for
`idle_transaction_timeout` is rolled back, and its holder told `TransactionAborted` until it acknowledges; a thread
that exits holding one has it rolled back as soon as the writer notices (within about 10 ms).

Everything that may write takes the write lock when it begins (`IMMEDIATE`, also when `DEFERRED` is asked for), so
that it waits there, in the queue, instead of failing later to upgrade a read lock. A `transaction` closure runs on the
writer thread in a transaction of its own, never shared, so that what it does with its transaction decides nobody
else's outcome (inside the caller's own `BEGIN` it is a savepoint of that transaction, as rusqlite's `savepoint()`).

## The read path

A thread's state of one database (its reader connection, its last write) lives in its slot (`GkThreadSlot`,
`reader.rs`), registered with the database. The reader opens at the thread's first read and closes when the thread
exits or the database drops. Settings changed at run time (functions, limits, pragmas) go into a lock-free list
(`setup.rs`) that each reader replays before its next use; a keyed entry replaces the one before it, and a replaced
entry is freed once no reader can still stand on it.

## Async

`GkSqliteFuture` needs no runtime. A read runs when the method is called, on the calling thread, and its future is
already complete; a write is sent when the method is called, and its future waits for the reply. Neither blocks the
thread. On a runtime whose worker threads should not run SQLite, the `*_on` methods hand a read to a `GkDbAsyncRead`
(`GkReadPool` is the ready-made one, on any `BlockingExecutor` the application brings). The async guards are sessions, `Send +
'static`, and cancelling any of their futures leaves no session holding the writer.

## Containing failure

Code that is not the crate's own and runs on the writer thread (a transaction closure, a hook, a waker, a destructor
of something captured) runs inside `contain`, which turns a panic into that call's `Panic` error and drops the payload
safely. Under that, the writer loop has a net (`recover`): a panic anywhere else rolls back what was open, answers
everyone who was waiting, and the loop goes on. Every error from SQLite becomes the crate's through one conversion,
which turns a busy error into `Timeout`, so that no path can hand `SQLITE_BUSY` to a caller by mistake.

## Memory: who owns what

Shared ownership is intrusive (`GkArc`, `intrusive_refcount!`): the shared struct counts its own owners, with no
separate allocation for the count. Per-thread state is keyed so that it cannot outlive what it belongs to: a thread's
slot closes with the thread or the database, its queue sender is swept when the queue closes, a grown sender shrinks
after the burst, and a replaced registration is reclaimed after the readers that could see it have moved on. Nothing
grows with time, with threads that came and went, or with databases opened and dropped.

## Constraints that shape the code

No locks on the read or write path, no trait objects (a stored closure is a pointer with functions compiled for its
type, `erased_closure!`), no `std::sync::Arc`, fields ordered from largest to smallest: these are rules, listed in
[AGENTS.md](AGENTS.md), "Code rules".

## Where the design falls short today

Another process holding the file's lock can still make callers wait out `busy_timeout`, and reads beside a busy
writer are slower than plain rusqlite. These and the rest are listed, with what a fix would take, in
[RUSQLITE_PARITY.md](RUSQLITE_PARITY.md), "Where the code misses the goals today".
