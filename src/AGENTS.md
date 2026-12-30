# AGENTS.md: the library

Scope: everything under `src/`. The root `AGENTS.md` applies as well, its capital letters above all; this file adds the
library's own rules. Its architecture is `DESIGN.md`: read it before changing the read or write path.

## Layout

`lib.rs` is the crate root: the modules and every public path, and no code. A folder is a category and a private
module; `lib.rs` imports what is in it, so that inside the crate a module's path is `crate::writer`, not
`crate::writing::writer`. The one public module is `contracts`, which `lib.rs` re-exports whole at the root: users have no
other path. A new file goes in the folder of its subject, with a line in that folder's `mod.rs` and one in `lib.rs`, both
private.

`contracts/`: every trait, and every type that crosses the crate's boundary or that more than one folder uses, in a folder
for each folder below. Only declarations and their documentation: rules and the list of files in `contracts/AGENTS.md`. Read
it before adding a type, a trait or a public method. The folders below hold the implementations, and what is private.

`api/`: the methods of `GkSqliteDb`, by kind.

- `database.rs`: how a database opens and closes, its owners (`counted`), its `Drop`, and `GkWriterControl`.
- `dispatch.rs`: where a call runs: this thread's reader (`with_reader`) or the writer, and how a statement is classified
  for a database (the SQL itself is read in `sql/router.rs`).
- `sync_api.rs`: the synchronous methods of `GkSqliteDb`.
- `async_api.rs`: `GkSqliteFuture`, `read`, the `*_async` methods and the `*_on` methods (reads through a pool).
- `async_transaction.rs`: `GkAsyncTransaction` and `GkAsyncSavepoint`, the async guards, and `GkBeginFuture`. A
  future dropped before its answer must leave no session holding the writer (`GkBeginTicket` in `writer.rs`), and a
  guard's undo sent from `Drop` must not be overtaken by its next message.
- `connection_api.rs`: the methods of rusqlite's `Connection` that `GkSqliteDb` mirrors (queries, pragmas, state,
  every-connection settings, hooks, backup, blob, serialize), `writer_connection` and `apply_to_connections`. Those
  behind a rusqlite feature are behind the same cargo feature of this crate, which forwards it.
- `transaction_api.rs`: `GkTransaction` and `GkSavepoint`, rusqlite-style guards: the calling thread's own `BEGIN`
  and `SAVEPOINT`.

`settings/`: what a database is opened with, and what is set on its connections afterwards.

- `config.rs`: the builder, presets and `GkSqliteConfig`.
- `pragma.rs`: typed, validated pragmas; `pragma_values.rs`: the values they can have, apart because errors name them.
- `setup.rs`: the lock-free list of run-time registrations each reader applies before its next use. A keyed
  registration replaces the older one of its key; only the writer thread changes the list.
- `thread_options.rs`: `GkThreadOptions` (name prefix, stack size), for the writer thread.

`writing/`: the way of a write.

- `writer.rs`: the writer thread.
- `caller.rs`: `GkCallerId`, who a message comes from.
- `queue.rs`: the writer queue (the Treiber channel).
- `reply.rs`: the reply oneshot (the `adaptif-gatotkaca-utils` oneshot, with pooled nodes).
- `spin.rs`: how the writer and a blocked caller wait awake before sleeping, with the settings per platform. Measure
  throughput and CPU use before changing them (the last section of `tests/bench/vs_rusqlite.rs` prints both).
  `GkSpinOptions` (`config.rs`) turns either side off (not how a read pool's threads wait); keep
  `every_kind_of_write_works_with_spinning_off` (`tests/api/features.rs`) passing.

`reading/`: the way of a read.

- `reader.rs`: the thread-local read connection, in each thread's slot of a database (`GkThreadSlot`), with the
  registry of slots (`GkSlotRegistry`) the database closes when it drops.
- `read_pool.rs`: `GkDbAsyncRead` and `GkReadPool` (over `adaptif-gatotkaca-threadpool-interface`'s `BlockingExecutor`).

`sql/`: statements and values.

- `router.rs`: read and write classification.
- `sqltext.rs`: `GkSqlText`, and `GkCompactStr`.
- `counter.rs`: values, parameters, the write outcome and the commit counter.
- `rows.rs`: the rows a statement gives, as values.

`helpers/`: every helper, and nothing else: rules and the list of files in `helpers/AGENTS.md`. Read it before writing any
function that is not a method.

At the root:

- `error.rs`: `GkSqliteErrorEnum`, and every fixed error message of the crate.

## Code rules

- **No test in `src/`**, and nothing that exists only for one: no `#[test]`, no `#[cfg(test)]` (the owner's decision; `just
  check-no-tests`). The tests of private code are in `tests/unit/`, which compiles these sources and so reaches what is
  `pub(crate)`: make what it needs that, never `pub`. Examples in documentation stay, and run. `lib.rs` has no inner
  attribute and no `//!`, or `tests/unit_suite.rs` cannot take it in.
- **No code in `lib.rs` or in a `mod.rs`** (the owner's decision). They hold `mod name;`, `use`, `pub use`, attributes and
  comments: no function, type, `impl`, constant, static, macro call or inline module. Code goes in the file of its subject
  in the folder it belongs to, a new one if none fits; a helper goes in `helpers/`. `check_modules.py` checks it, in
  `just check`, for `tests/` too.
- **No leaks, ever.** This is a hard rule: a change that adds one is not finished, whatever else it fixes. Memory,
  connections, file handles, slabs and thread-local entries that a database, thread or queue no longer needs are
  freed: when it drops, or at the latest at the next use of the crate by the thread that holds them. Nothing may grow
  with time, with the number of threads that came and went, with the number of databases opened and dropped, or with
  how often a setting is changed. How the crate keeps to it, and how new code must:
  - A thread's state of one database (its reader, its last write) lives in its slot (`GkThreadSlot`, `reader.rs`).
    The database closes every slot when it drops; a thread's exit closes its own; the writer unlinks closed slots and
    forgets the threads they belonged to (`prune_threads`). Don't add another thread-local keyed by database id.
  - A list that grows with calls needs a key that replaces the older entry (`GkSetupList::push`) or a bound. A
    thread-local keyed by queue id is swept when a queue closes (`sweep_closed`, `queue.rs`).
  - Memory unlinked from a lock-free structure is freed once no reader can reach it (`reclaim`), never kept "just in
    case". `into_raw`, `Box::into_raw` and `Box::leak` each need the `from_raw` that frees them, named in a comment.
  - A new map, list, cache, slab or thread-local comes with a test that it shrinks back (see
    `dropping_the_database_closes_every_threads_reader`, `a_keyed_registration_replaces_the_one_before_it_and_frees_it`
    and `a_thread_frees_its_sender_of_a_closed_queue_at_its_next_send`). Report a leak you find; don't leave it.
- **What crosses the crate's boundary is a method of a contract** (the owner's decision): a trait of `src/contracts/`,
  for the public API as for anything another crate gives or is given. This is a hard rule, and `just check` fails on a
  `pub fn` or a `pub trait` anywhere else. How to keep to it:
  - A new public function or method is declared, with its documentation, in the trait of its subject, and implemented
    in the file of the type. Nothing is a free function: one with no `self` is an associated function of a type.
  - A method behind a cargo feature goes in a trait of that feature's own, never behind a `#[cfg]` inside a trait: a
    feature another crate turns on must not add a method to a trait someone implements.
  - A type is declared there too, with its data: every `pub` one, and one of the crate's own that more than one folder
    uses (`GkDecimal`). Its `impl` blocks are in the folder that implements it. `check_modules.py` checks it.
    What a contract returns that has a contract itself is an associated type, where another implementation would have
    its own (the guards).
  - An inherent method is `pub(crate)` at most. Inside the crate, `use crate::contracts::*`.
  - A new contract is added to `every_type_keeps_its_contracts` (`tests/api/surface.rs`) and to the README's table.
- **No import cycle, and every helper in `helpers/`** (the owner's decision). Following imports from a file never leads back
  to it, whatever re-exports lie between; a free function that uses no type and no state of the crate is a helper, and
  helpers import nothing of the rest. `scripts/check_modules.py` checks it, in `just check`, and prints the shortest
  cycle with its lines. To cut one, move what both files need to a file below both, as `rows.rs` and `caller.rs` are;
  don't hide it behind a full path or a re-export, which the check follows. `contracts/` is the exception: it names the
  crate's types, which implement it, so what it imports does not count.
- **No `unwrap()` and no `expect()` outside test code.** This is a hard rule, and `unwrap_err()` and `expect_err()` are
  under it too. Only the owner allows an exception: ask, with the reason, before writing one, and never add an `#[allow]`
  for it. Write the logic instead: return the error, `match` or `let .. else` the missing case, or give a value that is
  right (`unwrap_or`, `unwrap_or_else`). "It cannot happen" is no reason: handle it, and say in a comment why it does
  not. Clippy denies both (`[lints.clippy]` in the root `Cargo.toml`).
- **Error messages do not allocate, and live in `error.rs`.** A fixed message, for a caller or for the log, is a
  `pub(crate) const .. : &str` there ("Messages Definition"), or a literal in a `Display` there; nothing builds it at run
  time. Only a message with a value in it may be put together, and only when it fails: `[error::PREFIX, name].concat()`,
  or the format of a `log` or `panic!` line, which has to be a literal where it is used. Where a type of rusqlite's or
  the standard library's demands an owned message (`SqliteFailure`'s `String`, `io::Error::new`), the text is still a
  constant of `error.rs`.
- **Every other constant string is in `contracts/constants.rs`, once**, and is used as `constants::NAME`: SQL, keywords,
  pragma names, keys, names in `Debug` output. Look for it there before adding one. The exceptions are what has to be a
  literal (attributes, `cfg!`, format strings), the empty string, and tests. One used only behind a feature has that
  feature's `#[cfg]`.
- No `Mutex`, `RwLock`, `Condvar`, `parking_lot` or `once_cell` on the read or write path. Concurrency uses atomics,
  the Treiber channel and `reply_channel`.
- The crate starts one `std::thread`, the writer, and no other of its own accord. Reads run on the calling thread,
  or on a thread of the `GkDbAsyncRead` the caller hands them to. Don't add another thread pool, a pluggable
  executor or an MPMC queue: the writer's `GkTreiberChannel` (many producers, one consumer) is the writer's only
  queue, and reads go to a pool only through `GkDbAsyncRead`, whose `spawn_read` is generic over the closure and its
  result.
- `GkReadPool` (`read_pool.rs`) is over the `BlockingExecutor` interface of
  `adaptif-gatotkaca-threadpool-interface` (generic). The application passes the executor
  in (`with_pool`): the crate builds no threads for it.
  - `adaptif-gatotkaca-threadpool` is no dependency of the crate, not even a dev-dependency (the owner's decision).
    Tests and benchmarks that need it are in `tests/`, a crate of its own that is never published.
  - It has no bound and no shutdown of its own. A read handed to it waits for the executor, always: it is never handed
    back or run elsewhere (the owner's decision).
  - Waiting belongs to the channel and the executor: don't add sleep, snooze or backoff loops of the crate's own
    around them.
- A plain synchronous write may run on the calling thread, through the writer's seat (`GkWriterSeat` in
  `writer.rs`). Only the thread holding the seat touches the writer's state. The writer lends it only while it sleeps
  with no transaction, session, batch or queued work, in autocommit mode, and reclaims it before each message. A
  caller backs off while anything is queued, so that it never overtakes its own earlier writes. Transaction control
  and connection statements never take the seat. Keep the "calling thread" tests of `tests/api/features.rs`
  passing when changing it.
- Two APIs: `sync_api.rs` returns results, `async_api.rs` returns futures driven by `poll` alone. Don't add an async
  runtime, not even as a dev-dependency, or a blocking wait to the async API. Sending to the writer never waits: a
  thread's share of the writer queue grows past `writer_queue_size` for a burst and shrinks back after it
  (`queue.rs`). Don't hold an unsent message in a future instead: one sent later, or from another thread's sender, can
  be overtaken by the thread's next write.
- A closure passed to `transaction`, `read` or the `*_async` methods must not call back into the same
  `GkSqliteDb`, and a row callback must not read from it again. Writer-side closures use the `conn` they receive.
- Transactions and commits behave as rusqlite's do wherever the ultimate goals (top of this file) allow. Don't invent a
  rule of the crate's own: check what rusqlite does with a case in `tests/parity/transactions.rs`. A difference a
  goal needs is listed, with that goal, in `RUSQLITE_PARITY.md`. The `hooks` feature only adds the methods that
  register hooks; it changes no behaviour of the crate. A hook it registers sees what the writer does (a commit that
  carries many writes, a veto that makes them run again): those differences are listed in `RUSQLITE_PARITY.md`.
- A write's own error is final: don't add retries to the write path, and the crate never retries reads. The one
  re-run: when a shared commit is lost, the writes that did not cause it run again, each alone (`run_again` in
  `writer.rs`), and only when they are certainly not committed.
- `rusqlite` is not pinned, on purpose: the requirement has a floor and no ceiling (`>=`), so the latest release is
  used. Don't add a ceiling or pin it. When a new release breaks the build, fix the code and raise the floor. The
  re-export (`adaptif_gatotkaca_sqlite::rusqlite`) and rusqlite's types in signatures change with rusqlite: they are
  the exception to the compatibility surface below. Note a rusqlite release that changes them in CHANGELOG.md.
- The writer wraps writes in a transaction and the readers are other connections. A statement about the connection
  itself (`PRAGMA`, `ATTACH`, `VACUUM`) is routed by its text (`router.rs`) and must not be prepared on a reader.
  Add a case to `tests/parity/connection.rs` when you change that.
- The statement cache holds 256 statements per connection (`STATEMENT_CACHE_CAPACITY`). rusqlite's default of 16
  thrashes; don't lower it.
- A command only the crate may send (closing the slots, pruning) travels as `GkSqliteMsg::Internal`, whose payload
  cannot be built outside the crate, never as a public `Control` number: a public message reaches the writer from any
  caller.
- The public API is a compatibility surface, except what comes from `rusqlite` (above). Crate-defined public types
  carry the `Gk` prefix. `tests/api/surface.rs` must keep compiling. When a public path changes on purpose, update
  that test and add the change to CHANGELOG.md.
