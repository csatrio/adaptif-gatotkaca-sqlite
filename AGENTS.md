# adaptif-gatotkaca-sqlite: instructions for agents

## READ THIS FIRST

**AGENTS: READ EVERYTHING WRITTEN IN CAPITAL LETTERS IN THIS FILE VERY CAREFULLY AND THOROUGHLY BEFORE YOU PLAN, READ
OR CHANGE ANY CODE. IT IS ABSOLUTE AND NON-NEGOTIABLE.**

**THE ULTIMATE GOALS (NON-NEGOTIABLE):**

1. **NO CALLER SHALL SEE `SQLITE_BUSY` ("DATABASE IS LOCKED"), IN ANY CONDITION. THIS IS WHY THERE IS A WRITER THREAD.**
2. **THROUGHPUT OF WRITES UNDER MULTITHREADING SHALL BE SIGNIFICANTLY BETTER, BECAUSE THE WRITES ARE SERIALIZED.
   READS SHALL BE NO SLOWER THAN PLAIN RUSQLITE.**
3. **NO PANIC, IN ANY CASE, SHALL EVER KILL THE LONE WRITER `std::thread`.**

**ORDER OF PRIORITY. THIS IS THE ONE ORDER; EVERY OTHER FILE STATES THE SAME. WHERE TWO RULES CONFLICT, THE HIGHER
WINS:**

1. **CORRECTNESS OF THE DATA.**
2. **NO LEAKS** (the rule under "Code rules").
3. **GOAL 3: NO PANIC KILLS THE WRITER.** A dead writer fails every caller for good.
4. **GOAL 1: NO `SQLITE_BUSY`.**
5. **GOAL 2: THROUGHPUT.**
6. **RUSQLITE PARITY.**

**GO AFTER THE ULTIMATE GOALS. WHERE A GOAL AND RUSQLITE PARITY CONFLICT, THE GOAL WINS AND PARITY GIVES WAY. WHEN IN
DOUBT ABOUT BEHAVIOUR THE GOALS DO NOT DECIDE, FIND OUT WHAT RUSQLITE DOES, BY RUNNING IT AND NOT FROM MEMORY, AND DO
THAT. A CHANGE THAT BREAKS ANY GOAL IS NOT FINISHED.**

**DECIDED BY THE OWNER. DO NOT REOPEN THESE IN A CHANGE:**

- **THE ORDER OF PRIORITY ABOVE.**
- **CORRECTNESS OF THE DATA COMES BEFORE EVERY GOAL.** No goal is met by losing a committed write, keeping a write the
  caller was told failed (beyond what rusqlite itself keeps), reordering one thread's writes, or answering with wrong
  rows.
- **A WAIT THAT HAS TO END, ENDS IN `Timeout`**, never in `SQLITE_BUSY`.
- **AN IDLE TRANSACTION IS ROLLED BACK** (`idle_transaction_timeout`, 15 s by default, `None` turns it off).
- **GOAL 1 BEATS GOAL 2.**
- **A `transaction` CLOSURE HAS ITS OWN COMMIT.** It does not share one with other writes.
- **THE ASYNC API NEVER BLOCKS THE THREAD**, not even on a busy writer queue.
- **`rusqlite` HAS NO VERSION CEILING**, and what the crate re-exports of it is outside the compatibility promise of the
  public API.

What that asks of a change:

- No way for a caller to be handed `SQLITE_BUSY`. Every SQLite error becomes the crate's through
  `From<rusqlite::Error>` (`error.rs`), which turns it into `Timeout`: never build `SqliteError(..)` around an error
  from SQLite by hand. Mapping is the last line, not the fix: first make the busy condition impossible, then wait it out.
- Whatever may write takes the write lock when its transaction begins (`IMMEDIATE`), so that it waits there and cannot
  fail to upgrade later.
- Every write goes through the writer's connection. Don't add a second writing connection. (A write run on the calling
  thread through the writer's seat uses that same connection: see "Code rules".)
- Writes share commits. A change that gives writes a commit of their own, or commits the batch early, costs throughput:
  justify it with a measurement, or don't make it. The one such case today is the writer's seat: a write run on the
  calling thread commits alone, which is measured to beat two thread hand-offs while the writer has nothing else to
  do (README, "Benchmarks").
- Anything that runs on the writer thread and is not the crate's own (a closure, a waker, a reply's wake or drop, a
  hook's or a captured value's destructor) runs through `contain` (`contain.rs`), which also drops the panic payload
  safely. The writer loop has a net under that (`recover` in `writer.rs`). Don't rely on the net for code you can
  name, don't call user code on the writer thread outside one, and don't add a panic (`unwrap`, `expect`, indexing)
  to the writer's own code.
- Measure before and after any change to the read or write path (`sqlite_bench_vs_rusqlite`, `sqlite_bench_read_pool`),
  on a quiet machine, and report both. "Should be faster" is not a result.
- `tests/test_design_goals.rs` holds the goals' tests. They are never weakened to make a change pass.
- The code does not meet every goal everywhere today. The gaps are listed in `RUSQLITE_PARITY.md`, "Where the code
  misses the goals today": don't widen them, and take a gap off the list only with a test that shows it closed.

These instructions are for changing this repository. Why the crate is built the way it is (one writer, batches,
routing, the seat, who holds a transaction, the read path, containment, ownership) is in [DESIGN.md](DESIGN.md): read
it before changing the read or write path. How an application uses the crate (install, API, transactions, sessions,
async, errors) is in [README.md](README.md). See "Documents" at the end for what goes where.

## Gate and commands

- `just verify` is the done gate: format check, clippy with `-D warnings` (with no features, with all of them, and
  with each feature that gates code on its own), the shell lint, and the tests (with all features, then with none).
  Run it before you report work as finished, and report what it printed. Code behind a feature is built only with
  it: gate tests of it with the same `#[cfg(feature = ..)]`. A feature turns on the crate features its rusqlite
  feature turns on.
- While editing: `just check` (format check, clippy, shell lint), `just test`, `just test-watch <filter>` for one
  test, `just fmt` to format, `just build` to build.
- Benchmarks are ignored tests: `cargo test --release --test <name> -- --ignored --nocapture` (names in README.md).
- `scripts/standalone-check.sh` copies the repo alone to a scratch directory and checks it there (it needs `jq`). Run
  it after changing dependencies or manifests.
- The toolchain is pinned in `rust-toolchain.toml`. Don't change the pin in an unrelated change.
- `Cargo.lock` is git-ignored, so every fresh checkout resolves dependencies again.

## Commits

- Never commit `skills/`. It is untracked on purpose and must stay that way, whatever `.gitignore` says and whatever
  `git status` or `git add -A` suggests. Don't stage it, don't force-add it, and don't mention it in a commit. Check
  `git status` before committing, unstage `skills/` if it ever appears there, and stage explicit paths instead of the
  whole tree.

## Code rules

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
- No `Mutex`, `RwLock`, `Condvar`, `parking_lot` or `once_cell` on the read or write path. Concurrency uses atomics,
  the Treiber channel and `reply_channel`.
- No `std::sync::Arc`, in the crate or its tests. Shared ownership is intrusive: the shared struct has its own
  `refs: GkCount` field, implements the count with `intrusive_refcount!` (`refcount.rs`) and is held as
  `GkArc<ThatStruct>` (`adaptif-gatotkaca-threadpool`). Don't add a generic counted box, or a handle struct whose
  only field is the counted pointer. Tests rarely need either: use a `static` or `thread::scope`. The exception is a
  signature the standard library fixes, such as `Wake`, which takes an `Arc`.
- Tests and benchmarks use no `Mutex` either. Give each thread its own state instead of sharing it behind a lock.
- The crate starts one `std::thread`, the writer, and no other of its own accord. Reads run on the calling thread,
  or on a thread of the `GkDbAsyncRead` the caller hands them to. Don't add another thread pool, a pluggable
  executor or an MPMC queue: the writer's `GkTreiberChannel` (many producers, one consumer) is the writer's only
  queue, and reads go to a pool only through `GkDbAsyncRead`, whose `spawn_read` is generic over the closure and its
  result, never a trait object.
- `GkReadPool` (`read_pool.rs`) is the one pool the crate has: over the `BlockingExecutor` interface of `adaptif-gatotkaca-threadpool`
  (generic, static dispatch, no `dyn`): a `GkThreadPool` it builds (the default), or any executor the application passes in
  (`with_pool`, also on `GkReadPoolBuilder`). `GkThreadPool` stays for the default and for tests.
  - It keeps no ownership flag: the thread pool's owner handle alone can shut it down (threadpool 0.3.0), so `Drop`
    just calls `shutdown_timeout`, which does nothing on a clone.
  - It has no bound of its own: a read waits in the thread pool's queue. A read handed to it waits for the executor,
    always: it is never handed back or run elsewhere (the owner's decision).
  - A `GkThreadPool` is `Send + Sync`: `GkReadPool` holds one and every thread spawns on it. The library keeps each
    spawning thread's queue lane in that thread's own thread-local (freed when the thread exits, or when it spawns on
    another new pool; the last handle's dropper frees its own at once). Don't add a handle cache, a lock or a map of
    handles around it.
  - Waiting belongs to the channel and the thread pool, tuned through their builder options: don't add sleep, snooze
    or backoff loops of the crate's own around them.
- A plain synchronous write may run on the calling thread, through the writer's seat (`GkWriterSeat` in
  `writer.rs`). Only the thread holding the seat touches the writer's state. The writer lends it only while it sleeps
  with no transaction, session, batch or queued work, in autocommit mode, and reclaims it before each message. A
  caller backs off while anything is queued, so that it never overtakes its own earlier writes. Transaction control
  and connection statements never take the seat. Keep the "calling thread" tests of `tests/test_sqlite_features.rs`
  passing when changing it.
- Two APIs: `sync_api.rs` returns results, `async_api.rs` returns futures driven by `poll` alone. Don't add an async
  runtime, not even as a dev-dependency, or a blocking wait to the async API. Sending to the writer never waits: a
  thread's share of the writer queue grows past `writer_queue_size` for a burst and shrinks back after it
  (`queue.rs`). Don't hold an unsent message in a future instead: one sent later, or from another thread's sender, can
  be overtaken by the thread's next write.
- A closure passed to `transaction`, `read` or the `*_async` methods must not call back into the same
  `GkSqliteDb`, and a row callback must not read from it again. Writer-side closures use the `conn` they receive.
- Transactions and commits behave as rusqlite's do wherever the ultimate goals (top of this file) allow. Don't invent a
  rule of the crate's own: check what rusqlite does with a case in `tests/test_transaction_parity.rs`. A difference a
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
  Add a case to `tests/test_parity.rs` when you change that.
- The statement cache holds 256 statements per connection (`STATEMENT_CACHE_CAPACITY`). rusqlite's default of 16
  thrashes; don't lower it.
- A command only the crate may send (closing the slots, pruning) travels as `GkSqliteMsg::Internal`, whose payload
  cannot be built outside the crate, never as a public `Control` number: a public message reaches the writer from any
  caller.
- The public API is a compatibility surface, except what comes from `rusqlite` (above). Crate-defined public types
  carry the `Gk` prefix. `tests/api_surface.rs` must keep compiling. When a public path changes on purpose, update
  that test and add the change to CHANGELOG.md.
- `dyn` is not allowed. Don't write `dyn Trait` or `dyn Fn` in new code, in the crate, its tests or its benches. Where
  a trait object seems to be needed, write an inline `macro_rules!` inside the function or module that uses it instead:
  the macro expands to the concrete types, so the compiler sees no trait object. Agents are encouraged to do this.
  The one exception is a signature the standard library fixes, which must keep its `dyn`: today that is only
  `std::error::Error::source`. A closure that must be stored (a hook, the transaction body) goes in a type made by
  `erased_closure!` (`erased.rs`).
- Order the fields of every struct from the largest to the smallest, so any padding sits at the end. Judge a field by
  the size of its own type: `&T`, `Box<T>` and counted pointers are pointer-sized, not the size of `T`. Ties may be in
  any order; keep related fields next to each other. New structs are written ordered, and a struct you touch is
  reordered in the same change. This applies to the crate, its tests and its benches. The exceptions: a type whose
  layout is fixed by attribute, such as a `#[repr(transparent)]` newtype, and `GkScratch` in `tests/test_parity.rs`,
  whose fields are in drop order so that the database closes before its directory is removed.

## Layout

The source is flat at the repository root. `lib.rs` is the crate root (`[lib] path` in `Cargo.toml`).

- `config.rs`: the builder, presets and `GkSqliteConfig`.
- `pragma.rs`: typed, validated pragmas.
- `writer.rs`: the writer thread.
- `contain.rs`: `contain`, which keeps a panic from going further than where it happened.
- `reader.rs`: the thread-local read connection, in each thread's slot of a database (`GkThreadSlot`), with the
  registry of slots (`GkSlotRegistry`) the database closes when it drops.
- `router.rs`: read and write classification.
- `queue.rs`: the writer queue (the Treiber channel).
- `reply.rs`: the reply oneshot (the `adaptif-gatotkaca-utils` oneshot, with pooled nodes).
- `spin.rs`: how the writer and a blocked caller wait awake before sleeping, with the settings per platform. Measure
  throughput and CPU use before changing them (the last section of `tests/bench_vs_rusqlite.rs` prints both).
  `GkSpinOptions` (`config.rs`) turns either side off (not the read pool's `pool_window`); keep
  `every_kind_of_write_works_with_spinning_off` (`tests/test_sqlite_features.rs`) passing.
- `counter.rs`: values, parameters, the write outcome and the commit counter.
- `thread_options.rs`: `GkThreadOptions` (name prefix, stack size), for the writer thread and the read pool.
- `erased.rs`: `erased_closure!`, which stores a closure without a trait object.
- `sync_api.rs`: the synchronous methods of `GkSqliteDb`.
- `connection_api.rs`: the methods of rusqlite's `Connection` that `GkSqliteDb` mirrors (queries, pragmas, state,
  every-connection settings, hooks, backup, blob, serialize), `writer_connection` and `apply_to_connections`. Those
  behind a rusqlite feature are behind the same cargo feature of this crate, which forwards it.
- `transaction_api.rs`: `GkTransaction` and `GkSavepoint`, rusqlite-style guards: the calling thread's own `BEGIN`
  and `SAVEPOINT`.
- `setup.rs`: the lock-free list of run-time registrations each reader applies before its next use. A keyed
  registration replaces the older one of its key; only the writer thread changes the list.
- `async_api.rs`: `GkSqliteFuture`, `read`, the `*_async` methods and the `*_on` methods (reads through a pool).
- `async_transaction.rs`: `GkAsyncTransaction` and `GkAsyncSavepoint`, the async guards, and `GkBeginFuture`. A
  future dropped before its answer must leave no session holding the writer (`GkBeginTicket` in `writer.rs`), and a
  guard's undo sent from `Drop` must not be overtaken by its next message.
- `read_pool.rs`: `GkDbAsyncRead` and `GkReadPool` (over `adaptif-gatotkaca-threadpool`'s `BlockingExecutor`; `GkThreadPool` by default).
- `u64map.rs`: `FastU64Map` / `SqliteFastU64Map`, the identity-hashed `u64` map of the thread-local registries.
- `sqltext.rs`: `GkSqlText`.
- `sqlscan.rs`: byte-level and SIMD string helpers (blanks and comments, words, whole-word search, UTF-8, quoted
  identifiers). String work on the read and write paths goes through it; measure before changing its thresholds.
- `refcount.rs`: `intrusive_refcount!`, which makes a struct count its own owners.
- `error.rs`: `GkSqliteErrorEnum`.
- `tests/`: integration tests and benchmarks. `Cargo.toml` sets `autotests = false`, so every test file needs its own
  `[[test]]` entry.

## Lint and format

- Lint levels live in the `[lints]` tables of `Cargo.toml`. Don't silence a lint with `#[allow]` or a flag. Fix the
  code, or say why it can't be fixed.
- `missing_docs` is not enabled: about 135 public items have no docs. Enabling it means documenting them first.
- Formatting is rustfmt at the default width. `rustfmt.toml` sets only the edition. Don't reformat the tree in an
  unrelated change.
- Shell scripts use `shfmt -i 4 -ci` and must pass shellcheck.

## Documents

- `DESIGN.md`: the design and its reasons. Update it when a change alters the shape it describes (a new thread, queue,
  connection, way of committing or of holding the writer); keep the rules here and the usage in the README.
- `README.md`: the usage recipe, configuration, benchmarks and tests. Update it when the public API or its behaviour
  changes.
- `RUSQLITE_PARITY.md`: how transactions and commits compare with rusqlite, and where the code misses the design goals.
  Update it with any change to either.
- `CHANGELOG.md`: add user-visible changes to the `Unreleased` section.
- This file holds rules for agents. Don't put usage recipes here.
