# adaptif-gatotkaca-sqlite

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-sqlite.svg)](https://crates.io/crates/adaptif-gatotkaca-sqlite)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-sqlite/badge.svg)](https://docs.rs/adaptif-gatotkaca-sqlite)

Part of the adaptif-gatotkaca engine: the SQLite storage layer,
developed by [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).

A high-performance, zero-contention, lock-free SQLite read/write routing engine for Rust built over SQLite in Write-Ahead Logging (WAL) mode.

Callers see a unified connection-like handle (`GkSqliteDb`) with two APIs, a synchronous one and a poll-based asynchronous one. Queries and statements are automatically classified and routed:
- **Reads** execute lock-free on thread-local read-only connections with zero channel hops and zero thread contention.
- **Writes** route through a bounded queue (the gatotkaca Treiber channel) to a single dedicated writer thread.
- **Async reads and writes** (`execute_async`, `query_*_async`, `read`) return runtime-agnostic futures. A write future waits for the writer thread; a read runs on the calling thread and its future is already complete.
- **One thread of its own**: the writer. The crate starts no other thread, and needs no async runtime.
- **Transactions** (`db.transaction(...)`) execute directly on the writer thread inside savepoints, enabling uncommitted read-your-own-writes isolation within the transaction.

---

## Key Architectural Principles

- **Zero Lock Primitives**: Strictly no `Mutex`, `RwLock`, `Condvar`, `parking_lot`, or `once_cell`. All concurrency is orchestrated via atomic counters (`Arc<AtomicU64>`), the lock-free writer queue (`GkTreiberChannel`, many producers and one consumer) and a lock-free reply oneshot (the `adaptif-gatotkaca-utils` oneshot).
- **Low-Allocation Hot Path** (a write still allocates its SQL `Arc`; a `&'static str` SQL through the async API skips the copy):
  - Statements use structured command enums (`GkSqliteWriteCommand`, `GkSqliteReadCommand`) rather than arbitrary heap-boxed closures; the closure-based path is `transaction`. The crate stores closures without trait objects. SQL text travels as `GkSqlText`: a `&'static str` is carried without a copy.
  - Replies to the writer protocol use oneshot nodes from a per-thread `GkTreiberPool` (64 per thread and reply type, then the heap).
  - Small parameters (up to 4 arguments) and small strings (up to 24 bytes) use inline stack storage via `GkSqliteParams` (`SmallVec<[GkSqliteValue; 4]>`) and `CompactString` (SSO).
- **Native Query Classification**:
  - Statements are classified directly via SQLite's native `sqlite3_stmt_readonly` on the thread-local reader (`GkSqliteReader`).
  - Non-readonly statements are dropped immediately without entering the compiled statement cache, avoiding statement cache pollution.
  - The verdict is remembered per thread, keyed by SQL text (`router::cached_readonly`, capped at 4096 entries). A repeated statement is classified with one hash lookup: no parse and no borrow of the reader connection. 
- **Prepared Statements Everywhere**:
  - Reader and writer connections keep 256 cached statements (`STATEMENT_CACHE_CAPACITY`; rusqlite's default of 16 thrashes quickly).
  - The writer's control statements (`BEGIN IMMEDIATE`, `COMMIT`, and `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` for multi-statement commands) run through that cache with constant SQL text (the savepoint is always `gk_sp`). A single `Execute` runs without a savepoint: SQLite already undoes a failed single statement.
  - `execute_many`, `RETURNING` writes and the writer-side reads use `prepare_cached`.
  - SQL keyword checks (`BEGIN`/`COMMIT`/..., `PRAGMA ...`) compare ASCII case-insensitively in place instead of allocating an uppercased copy. `RETURNING` is detected from the prepared statement's column count, not by scanning the text.
  - `query_row`/`query_map` no longer clone and convert the parameters up front; they are converted once, on whichever path runs.
- **Causal Read-Your-Writes Consistency**:
  - Each write receives a monotonically increasing sequence token from the writer (`GkSqliteWriteOutcome`).
  - The writer commits to the WAL and publishes the sequence with `Release` memory ordering *before* it replies. A caller that holds an acknowledgement can therefore read its write at once: reads never wait and never fall back to the writer.
- **Sleep and wake, no polling**: an idle writer sleeps until a producer wakes it.

---

## Quickstart

Add `adaptif-gatotkaca-sqlite` to your `Cargo.toml`:

```toml
[dependencies]
adaptif-gatotkaca-sqlite = "0.2"
```

SQLite is bundled (`rusqlite` with the `bundled` feature), so no system library is needed.

### Basic Usage

```rust
use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteDb, GkSqliteErrorEnum, GkSqliteWriteOutcome};

fn main() -> Result<(), GkSqliteErrorEnum> {
    // Open a WAL database with read/write routing
    let db = GkSqliteDb::open("app.db", GkSqliteConfig::default())?;

    // Execute schema changes or write statements
    db.execute(
        "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, balance INTEGER);",
        (),
    )?;

    // Insert rows (zero allocation for small strings and parameters)
    let outcome: GkSqliteWriteOutcome = db.execute(
        "INSERT INTO users (name, balance) VALUES (?1, ?2);",
        ("Alice", 1000i64),
    )?;
    println!("Inserted {} row(s) with commit token {}", outcome.rows, outcome.seq);

    // Query a single row (executes on thread-local connection)
    let balance: i64 = db.query_row(
        "SELECT balance FROM users WHERE name = ?1;",
        ("Alice",),
        |row| row.get(0),
    )?;
    println!("Alice's balance: {}", balance);

    // Query multiple rows
    let users: Vec<(String, i64)> = db.query_map(
        "SELECT name, balance FROM users ORDER BY balance DESC;",
        (),
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    println!("Users: {:?}", users);

    Ok(())
}
```

### Parameters

Parameters accept:

- `()` for none,
- tuples of up to several values, such as `("alice", 3)`,
- arrays or slices of values,
- `Option<T>` for a nullable value.

Values convert from `i64`, `i32`, `usize`, `f64`, `&str`, `String`, `Vec<u8>` and `Option<T>`.

### Sync API

Writes (`execute`, `execute_batch`, `execute_insert`, `execute_many`) run on the writer thread and return once committed:

```rust
db.execute("UPDATE users SET name = ?1 WHERE id = ?2", ("bob", 1))?;
let rowid = db.execute_insert("INSERT INTO users (name) VALUES (?1)", ("carol",))?;
db.execute_batch("CREATE INDEX IF NOT EXISTS idx_users_name ON users(name);")?;
```

`execute_many` runs one statement for each set of parameters:

```rust
use adaptif_gatotkaca_sqlite::GkSqliteParams;

let rows: Vec<GkSqliteParams> = vec![("dave",).into(), ("erin",).into()];
db.execute_many("INSERT INTO users (name) VALUES (?1)", rows)?;
```

Reads run on the calling thread:

- `query_row(sql, params, |row| ..)` returns one row.
- `query_map(sql, params, |row| ..)` returns a `Vec` of rows.
- `query_records(sql, params)` returns `GkSqliteRowRecord` values, which hold the columns without a closure.

`INSERT ... RETURNING` works with `query_row` and `query_records` and is routed to the writer.

### Multi-Statement Transactions

To execute atomic transactions that view their own intermediate uncommitted modifications:

```rust
db.transaction(|conn| {
    conn.execute("UPDATE users SET balance = balance - 100 WHERE name = 'Alice';", [])?;
    conn.execute("UPDATE users SET balance = balance + 100 WHERE name = 'Bob';", [])?;
    Ok(())
})?;
```

> [!IMPORTANT]
> **Strict Transaction Requirement**: Closures passed to `db.transaction()` execute directly on the dedicated SQLite writer thread. Closures **must not** perform external network/disk I/O or acquire synchronization locks, preventing worker thread stalls. They must also **not call back into the same `GkSqliteDb`** (`execute`, `query_*`, `transaction`, ...): the nested call waits for the writer thread, which is the thread running the closure, so it deadlocks. Use the `conn` the closure receives.

Inside the closure, reads see the closure's own uncommitted writes:

```rust
let total: i64 = db.transaction(|conn| {
    conn.execute("INSERT INTO users (name) VALUES (?1)", ["frank"])?;
    conn.execute("INSERT INTO users (name) VALUES (?1)", ["grace"])?;
    let n: i64 = conn.query_row("SELECT count(*) FROM users", [], |r| r.get(0))?;
    Ok(n)
})?;
```

- Explicit `BEGIN`, `COMMIT` and `ROLLBACK` through `execute` return `UseTransactionApi`. Use `transaction` or a session instead.

### Sessions

A session keeps a transaction open across calls. Use it when the steps are not all known up front, such as a request that reads, decides, then writes:

```rust
let session = db.begin_session()?;
db.session_execute(session, "INSERT INTO users (name) VALUES (?1)", ("heidi",))?;
let outcome = db.end_session(session, true)?;   // true = commit, false = roll back
```

Writes that arrive while a session is open queue behind it, including `INSERT ... RETURNING` through `query_*`. So use the `session_*` methods for the session's own statements: a plain write from the thread that holds the session waits for it, and fails when the session is rolled back as idle. Keep sessions short. Plain `query_*` calls do not see a session's uncommitted writes; use `session_query_*`. A session ends by itself, with a rollback, when it is idle for 15 s, when SQLite rolls its transaction back (for example `INSERT OR ROLLBACK`), or when the database is dropped or closed.

### Checklist when adding it to a project

1. Open one `GkSqliteDb` at startup and clone it where needed. It is cheap to clone: clone it into each thread or task that needs it.
2. Put the schema in `execute_batch` at startup.
3. Use `execute` for single writes, and `transaction` for multi-statement writes.
4. Use `query_row` and `query_map` for reads. Use `*_async` inside async code.
5. Reads run on the thread that asks. If a long read must not block an async executor, run it on a thread of your own (for example through your runtime's blocking call).
6. Don't call the database from inside a `transaction` closure.

---

## Configuration

`GkSqliteConfig::default()` reproduces the original behaviour. Use the builder to change it; `build()` validates:

```rust
use adaptif_gatotkaca_sqlite::{
    GkSqliteConfig, GkSqliteDb, GkSqlitePragmas, GkThreadOptions, pragma::GkSynchronous,
};
use std::time::Duration;

let config = GkSqliteConfig::builder()
    .busy_timeout(Duration::from_secs(2))
    .writer_queue_size(1024)
    .writer_pragmas(GkSqlitePragmas::writer_default().with_synchronous(GkSynchronous::Full))
    .reader_pragmas(GkSqlitePragmas::reader_default().with_cache_size_kib(16_384))
    .writer_thread(GkThreadOptions::default().named("db-writer").stack_size(512 * 1024))
    .on_connection_open(|conn, role| { /* register functions, set extra state */ Ok(()) })
    .build()?;
let db = GkSqliteDb::open("app.db", config)?;
```

Presets: `GkSqliteConfig::throughput()`, `::durable()`, `::low_memory()`. `open` validates the config too.

| Option | Default | Notes |
|---|---|---|
| `busy_timeout` | 5 s | SQLite busy timeout on every connection; also bounds how long queued sessions wait. |
| `autocommit_mode` | `true` | Group-commit each drained batch (`false` also puts transaction closures into the batch; a batch ends when the queue is empty, at `max_batch`, or after 5 ms). |
| `writer_queue_size` | 1024 | The writer queue is `GkTreiberChannel` from `adaptif-gatotkaca-utils`: one sender per producing thread (created on its first write), FIFO per producer. The size is a bound **per producing thread** (about 237 KiB of preallocated slab per thread at 1024 messages (`GkSqliteMsg` is 224 bytes); lower it for many producer threads). |
| `writer_pragmas` | WAL, `synchronous=NORMAL` | `GkSqlitePragmas`: typed `journal_mode`, `synchronous`, `cache_size_kib`, `mmap_size`, `temp_store`, `wal_autocheckpoint`, `journal_size_limit`, `foreign_keys`, `locking_mode`, `query_only`, plus validated `extra` name/value pairs. Values are validated because `PRAGMA` text cannot bind parameters. |
| `reader_pragmas` | `query_only`, 256 MB mmap, 64 MB cache | `GkSqlitePragmas::reader_low_memory()` for small footprints. |
| `writer_thread` | `sqlite-writer-0` | `GkThreadOptions`: name prefix, stack size, `on_start`/`on_stop` hooks (pin cores there; the crate has no affinity dependency). |
| `on_connection_open` | none | Runs on every new writer and reader connection after its pragmas. |

### Pragmas

`GkSqlitePragmas` has typed fields for `journal_mode`, `synchronous`, `cache_size_kib`, `mmap_size`, `temp_store`, `wal_autocheckpoint` and others. Unknown pragmas go through `with_extra(name, value)`, which validates the value:

```rust
use adaptif_gatotkaca_sqlite::GkSqlitePragmas;

let pragmas = GkSqlitePragmas::writer_default();
pragmas.validate().expect("valid pragmas");
```

## Async API

The async methods return `GkSqliteFuture<T>`, a plain `std::future::Future` driven by `std::task::Waker`. Any executor that polls it will do; the crate depends on none. The future has no blocking wait: for that, use the sync API.

```rust
let n: i64 = db.query_row_async("SELECT COUNT(*) FROM users", (), |r| r.get(0)).await?;
db.execute_async("INSERT INTO users (name) VALUES (?1)", ("Bob",)).await?;
let recs = db.query_records_async("INSERT INTO users (name) VALUES ('C') RETURNING id", ()).await?;
let v = db.read(|conn| Ok(conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?)).await?;
```

Methods:

- `execute_async` (writes),
- `query_row_async` and `query_map_async` (read-only statements),
- `query_records_async` (reads, and `INSERT ... RETURNING`),
- `read(|conn| ..)` for any read work with a closure.

What happens where:

- **A read runs when you call the method**, on the calling thread, and the future you get back is complete. The closure may borrow from the caller. There is no handoff, so a long read blocks the caller: on an async runtime, wrap it in the runtime's own blocking call.
- **A write is sent to the writer thread when you call the method.** Dropping the future does not cancel it. `await` it before a read that must see it: an acknowledged write is already committed.

Reader connections are thread-local and opened on a thread's first read, so every thread that reads owns one.

---

## Errors

`GkSqliteErrorEnum` variants:

| Variant | Meaning |
|---|---|
| `SqliteError(rusqlite::Error)` | the statement failed in SQLite |
| `WriterDead` | the writer thread stopped |
| `UseTransactionApi` | explicit `BEGIN`/`COMMIT`/`ROLLBACK` sent through `execute` |
| `Timeout` | a wait exceeded its limit |
| `NotAutocommit` | the operation needs autocommit mode |
| `InvalidInput(&str)` | bad input, such as an invalid config |

A write error is final for that statement: the crate does not retry it, and neither should your code. The reader path never retries on its own either. Reads have no side effects, so you can retry them yourself if you want.

---

## Control Commands

`GkSqliteDb` exposes runtime controls:
- `db.set_autocommit_mode(bool)`: Toggle between Autocommit batching and Non-autocommit batching.
- `db.checkpoint()`: Triggers a passive WAL checkpoint (`PRAGMA wal_checkpoint(PASSIVE);`).
- `db.close()`: closes the calling thread's reader connection and, when this is the only remaining handle, flushes queued writes and stops the writer thread. Other threads' readers close when their threads exit.

---

## Benchmarks

Measured with `--release` on one laptop (8 logical CPUs, macOS, aarch64), no other load, median of 3 runs, WAL and `synchronous=NORMAL` on both sides, same 64 MB cache and 256 MB mmap. They show the shape, not guarantees: run them on your own hardware.

### This crate vs plain `rusqlite`

`cargo test --release --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`. The rusqlite baselines are the usual patterns: one connection per thread, or one `Mutex<Connection>` shared by all threads. Ratio is this crate divided by rusqlite (above 1.0 means this crate is faster).

| Scenario | This crate | rusqlite | Ratio |
|---|---:|---:|---:|
| Point reads, 1 thread (vs one connection per thread) | 692k reads/s | 714k | 0.97x |
| Point reads, 4 threads (vs one connection per thread) | 2.98M | 3.07M | 0.97x |
| Point reads, 8 threads (vs one connection per thread) | 1.41M | 1.44M | 0.98x |
| Point reads, 4 threads (vs shared `Mutex<Connection>`) | 2.96M | 405k | **7.3x** |
| Point reads, 8 threads (vs shared `Mutex<Connection>`) | 1.40M | 359k | **3.9x** |
| Writes, 1 client, every insert committed and acknowledged | 115k txn/s | 164k | 0.70x |
| Writes, 4 clients, each acknowledged (vs shared `Mutex<Connection>`) | 152k txn/s | 126k | **1.21x** |
| Writes, 4 clients, each acknowledged (vs a connection per thread, busy-waiting) | 152k txn/s | 70k | **2.18x** |
| Mixed, 1 writer + 4 readers: reads | 979k reads/s | 800k | **1.22x** |
| Mixed, 1 writer + 4 readers: writes | 24k writes/s | 45k | 0.52x |
| Mixed, 1 writer + 1 reader: reads / writes | 212k / 89k | 208k / 131k | 1.02x / 0.68x |

What this says:
- **Reads match plain rusqlite with one connection per thread** (within about 3%): routing and classification cost almost nothing. You get that without managing connections, and against the common shared-`Mutex<Connection>` pattern reads are several times faster.
- **Concurrent writers are faster** (1.2x to 2.2x): the writer thread group-commits whatever queued up while it was busy, and callers never fight over the SQLite write lock.
- **A single in-process writer is slower than calling rusqlite directly** (0.70x), and so is the writer in the mixed runs (0.5x to 0.7x): every write is a handoff to the writer thread and back, and with busy reader threads on every core that wakeup waits for a core. If one thread does all your writing and nothing else competes, direct rusqlite autocommit is faster; what you buy here is that many threads can write and read without locks, plus the async API.
- Batching 1000 inserts per explicit transaction in rusqlite reaches about 3.0M inserts/s, but those inserts are not individually acknowledged; it is a ceiling, not a like-for-like comparison. Use `execute_many` or `transaction` for that pattern here.

### Write path and writer channel

`cargo test --release --test sqlite_bench_write_path -- --ignored --nocapture` (1 client, then 4 clients): about 110k and 157k txn/s with the Treiber writer channel. SQLite itself dominates the writer. For reference, the engine measured about 91k and 140k txn/s before the 0.2.0 work (single statements no longer run inside a savepoint; replies no longer allocate a channel).

## Tests and benchmarks

All tests live in `tests/`; every Rust file is an explicit `[[test]]` target (`autotests = false`).

| Target | File | What |
|---|---|---|
| `sqlite_routing` | `tests/test_sqlite_routing.rs` | the routing/consistency invariants (12 tests) |
| `sqlite_bench_write_path` | `tests/bench_write_path.rs` | write-path measurement; an in-tests bench, `#[ignore]`d: `cargo test --release --test sqlite_bench_write_path -- --ignored --nocapture` |
| `sqlite_api_surface` | `tests/api_surface.rs` | compile test: every public path of this crate (including `FastU64Map` from `adaptif-gatotkaca-utils`) still resolves |
| `sqlite_features` | `tests/test_sqlite_features.rs` | writer channel, pragmas, connection hook, writer thread options, async API, session and batch regressions |
| `sqlite_pragma` / `sqlite_reply` / `sqlite_queue` | `tests/test_{pragma,reply,queue}.rs` | the pragma, reply-oneshot and writer-queue modules |
| `sqlite_bench_vs_rusqlite` | `tests/bench_vs_rusqlite.rs` | this crate vs plain rusqlite: reads, single and multi-client writes, mixed load (`--ignored --nocapture`) |

Run them with `cargo test` from this directory, or with `just verify`: the gate that also runs the format check, clippy and the shell lint (see the `Justfile`). `scripts/standalone-check.sh` copies this repo alone to a scratch directory (no sibling, no
`../adaptif-gatotkaca`) and runs fmt, `cargo build --all-targets`, clippy (`-D warnings`) and `cargo test` there (`STANDALONE_CHECK_ONLY=1` for `cargo check`). The scratch copy is made under `STANDALONE_TMP` (default `$HOME/standalone-check-scratch`, outside the `~/rust-dev` tree; its path is printed, it is removed on success and kept on failure or with `--keep`). The script also scans the copy for stray references to the main repo (explicit allow-list inside the script), asserts through `cargo metadata` (read with `jq`) that no `adaptif-gatotkaca-*` package comes from outside the closure, and runs `cargo clippy --all-targets -- -D warnings`. `Cargo.lock` is git-ignored in this repo, so a standalone build resolves fresh dependency versions from crates.io (main's lock file does not apply).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Copyright (c) 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
