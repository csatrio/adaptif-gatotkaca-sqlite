# adaptif-gatotkaca-sqlite

[![crates.io](https://img.shields.io/crates/v/adaptif-gatotkaca-sqlite.svg)](https://crates.io/crates/adaptif-gatotkaca-sqlite)
[![docs.rs](https://docs.rs/adaptif-gatotkaca-sqlite/badge.svg)](https://docs.rs/adaptif-gatotkaca-sqlite)

Part of the adaptif-gatotkaca engine: the SQLite storage layer,
developed by [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).

A lock-free SQLite read/write routing engine for Rust, over SQLite in Write-Ahead Logging (WAL) mode.

Callers see one connection-like handle (`GkSqliteDb`) with two APIs, a synchronous one and a poll-based asynchronous one. Each statement is classified and routed:
- **Reads** execute lock-free on thread-local read-only connections with zero channel hops and zero thread contention.
- **Writes** use one writer connection. They route through a queue (the gatotkaca Treiber channel) to a single dedicated writer thread, which commits what queued up together; a plain `execute` runs on the calling thread instead while the writer has nothing to do (see below).
- **Async reads and writes** (`execute_async`, `query_*_async`, `read`) return runtime-agnostic futures. A write future waits for the writer thread; a read runs on the calling thread and its future is already complete.
- **One thread of its own**: the writer. The crate starts no other thread, and needs no async runtime.
- **Transactions** (`db.transaction(...)`) execute directly on the writer thread, in a transaction of their own (`BEGIN IMMEDIATE` and a real `COMMIT`; a savepoint inside your own `BEGIN`), and read their own uncommitted writes.

Why it is built this way is in [DESIGN.md](DESIGN.md); how it compares with rusqlite, in [RUSQLITE_PARITY.md](RUSQLITE_PARITY.md).

---

## Key Architectural Principles

- **Zero Lock Primitives**: Strictly no `Mutex`, `RwLock`, `Condvar`, `parking_lot`, or `once_cell`. All concurrency is orchestrated via atomic counters, the lock-free writer queue (`GkTreiberChannel`, many producers and one consumer) and a lock-free reply oneshot (the `adaptif-gatotkaca-utils` oneshot).
- **Low-Allocation Hot Path** (a write still allocates its copy of the SQL; a `&'static str` SQL through the async API skips the copy):
  - Statements use structured command enums (`GkSqliteWriteCommand`, `GkSqliteReadCommand`) rather than arbitrary heap-boxed closures; the closure-based path is `transaction`. SQL text travels as `Cow<'static, str>`: a `&'static str` is carried without a copy. `execute_many` sends its SQL once, with a list of rows.
  - Replies to the writer protocol use oneshot nodes from a per-thread `GkTreiberPool` (64 per thread and reply type, then the heap).
  - Parameters are held in `GkSqliteParams` (`Vec<GkSqliteValue>`), and text values in `String`.
- **Writes on the Calling Thread When the Writer Is Idle**: a synchronous `execute` of one plain statement, while the writer thread sleeps with nothing to do (no transaction, session or batch open, nothing queued, autocommit mode), runs on the calling thread, as rusqlite would. The writer thread lends its connection through an atomic flag and takes it back before its next message; a write queued earlier by the same thread always runs first. This saves the two thread hand-offs of a write, which cost more than the statement on a machine whose cores are busy. Under load the writer never sleeps, so writes queue and share commits as before. Transaction control, statements about the connection, batches, `execute_many`, closures, sessions and the async API always use the queue.
- **Brief Waiting Before Sleeping**: waking a sleeping thread costs more than a small write, so both ends of the writer queue stay awake for a moment first, spinning and then yielding.
  - The writer's window restarts with every message, and it sleeps once the window passes without one. A blocked synchronous caller looks for its reply for 20 µs, then sleeps. Futures are polled and never spin.
  - Writer window: 20 µs, or 5 µs on Apple platforms. Callers awake at once, in the whole process: a quarter of the CPUs (at least one), or one on Apple platforms.
  - CPU cost: up to about two cores while writes keep coming (the writing threads and the writer), none when idle. Measured on a Mac: one thread writing back to back runs its writes itself and uses 0.9 cores either way; four writing threads use 1.8 cores with spinning and 1.2 without. On a single CPU nothing spins. On a busy machine the threads stop yielding, and a caller whose replies keep arriving late stops waiting awake for a while.
  - Turn it off with `.spin(GkSpinOptions::OFF)` on the config builder, or one side at a time with `.writer_spin(false)` and `.caller_spin(false)`: every wait then sleeps at once (the reply oneshot still spins well under a microsecond before it parks). See [Spinning off](#spinning-off) for what it costs.
- **Native Query Classification**:
  - Statements are classified directly via SQLite's native `sqlite3_stmt_readonly` on the thread-local reader (`GkSqliteReader`), except those whose text settles it: transaction control, statements about the connection, and `CREATE`, `DROP` and `REINDEX`, which SQLite calls read-only when they have nothing to do at the time.
  - Non-readonly statements are dropped immediately without entering the compiled statement cache, avoiding statement cache pollution.
  - The verdict is remembered per thread, keyed by SQL text (`router::cached_readonly`, capped at 4096 entries). A repeated statement is classified with one hash lookup: no parse and no borrow of the reader connection. The map hashes with foldhash rather than SipHash (`src/helpers/foldhash/`, copied from the crate).
- **Prepared Statements Everywhere**:
  - Reader and writer connections keep 256 cached statements (`STATEMENT_CACHE_CAPACITY`; rusqlite's default of 16 thrashes quickly).
  - The writer's control statements (`BEGIN IMMEDIATE`, `COMMIT`, and `SAVEPOINT`/`RELEASE`/`ROLLBACK TO` for multi-statement commands) run through that cache with constant SQL text (the savepoint is always `_gk_writer`; names that start with `_gk_` are the crate's). A single `Execute` runs without a savepoint: SQLite already undoes a failed single statement.
  - `execute_many`, `RETURNING` writes and the writer-side reads use `prepare_cached`.
  - SQL keyword checks (`BEGIN`/`COMMIT`/..., `PRAGMA ...`) work on bytes, compare ASCII case-insensitively in place, and read a statement's first keyword once per check. `RETURNING` is detected from the prepared statement's column count, not by scanning the text.
  - Searches over a whole text use SIMD (`sqlscan.rs`): `src/helpers/memchr/`, copied from the crate, for comment ends, quotes and keywords in a batch (the text folded to lowercase, then one search per keyword), `src/helpers/simdutf8/`, copied too, for the UTF-8 of text values from 32 bytes. Shorter text goes byte by byte, which is faster there. A batch's statements are read back from SQLite (a copy each) only when the batch holds a keyword that needs it.
  - `query_row`/`query_map` convert their parameters once, on whichever path runs, without cloning them first.
- **Causal Read-Your-Writes Consistency**:
  - Each write receives a monotonically increasing sequence token from the writer (`GkSqliteWriteOutcome`).
  - The writer commits to the WAL and publishes the sequence with `Release` memory ordering *before* it replies. A caller that holds an acknowledgement can therefore read its write at once: reads never wait and never fall back to the writer.
- **Sleep and wake, no polling**: an idle writer sleeps until a producer wakes it.

---

## Quickstart

Add `adaptif-gatotkaca-sqlite` to your `Cargo.toml`:

```toml
[dependencies]
adaptif-gatotkaca-sqlite = "0.9"
```

SQLite is compiled in (the feature `bundled`, on by default), so no system library is needed. To link the system's SQLite instead, which builds much faster, see [Linking the system's SQLite](#linking-the-systems-sqlite). The minimum Rust version is 1.93.

The `rusqlite` dependency has no upper bound (`>=0.44`): the crate builds against the latest release, which it re-exports as `adaptif_gatotkaca_sqlite::rusqlite`. A breaking `rusqlite` release can therefore break your build until this crate catches up; your `Cargo.lock` keeps the version you have until you update it. The re-export, and rusqlite's types in this crate's signatures (`ToSql`, `Row`, `rusqlite::Error`, ...), change with rusqlite: they are not part of this crate's compatibility promise, and its version does not change for them.

### Linking the system's SQLite

Compiling SQLite is most of a clean build. Without the feature `bundled` the crate links the SQLite that is installed, and that part is gone. On Debian or Ubuntu:

1. Install SQLite's library and header:

   ```sh
   sudo apt install libsqlite3-dev
   ```

2. Turn the default feature off in your `Cargo.toml`:

   ```toml
   [dependencies]
   adaptif-gatotkaca-sqlite = { version = "0.9", default-features = false }
   ```

3. Use the crate as always. This `src/main.rs` prints the version it is linked to:

   ```rust
   use adaptif_gatotkaca_sqlite::contracts::*;
   use adaptif_gatotkaca_sqlite::rusqlite;

   fn main() -> std::io::Result<()> {
       let db = GkSqliteDb::open("app.db", GkSqliteConfig::default())?;
       db.execute_batch("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, name TEXT)")?;
       db.execute("INSERT INTO t(name) VALUES (?1)", ("Gatotkaca",))?;
       let rows: i64 = db.query_row("SELECT count(*) FROM t", (), |r| r.get(0))?;
       println!("SQLite {}, {rows} rows", rusqlite::version());
       Ok(())
   }
   ```

4. `cargo run`. On Ubuntu 24.04 it prints `SQLite 3.45.1, 1 rows`; with `bundled` it would be 3.55.0. `ldd target/debug/<your program>` lists `libsqlite3.so.0`. The machine the program runs on needs the library too (`libsqlite3-0`), but not the header.

**What it saves**, for a clean build of that program:

| | `bundled` | System's SQLite | |
|---|---|---|---|
| `cargo build` | 14 s | 5 s | 2.8x faster |
| `cargo build --release` | 57 s | 5.3 s | 11x faster |
| Either, with everything in `sccache` | 1 to 3 s | 1 to 3 s | the same |

(Ryzen 5 4600G, Linux, the best of two to four runs, `sccache` off but for the last row. The machine was busy with other work, so take them as rough; the CPU time was 17 s against 8 s, and 64 s against about 20 s.) It is the first build that gains, and each one after `cargo clean`, on a CI machine or with a new compiler: SQLite is not compiled again after an edit of your code either way.

On other systems, the second step is the same:

| System | What to install |
|---|---|
| Fedora | `sqlite-devel` |
| macOS | nothing: the system has one |
| Windows (MSVC) | `vcpkg install sqlite3:x64-windows-static-md` (with `VCPKG_ROOT` set if it is not found), or a copy of your own: `SQLITE3_LIB_DIR` names the folder of `sqlite3.lib` |

- **One dependency that turns on rusqlite's `bundled` turns it on for all**, and SQLite is compiled in again.
- **Foreign keys are enforced either way.** Most systems' SQLite is compiled with them off, so the crate turns them on for each connection. `GkSqlitePragmas::with_foreign_keys(false)` turns them off.
- **The version is the one installed, and nothing checks it.** rusqlite is written for 3.45.3 or later. The test suite also passes with the 3.45.1 of Ubuntu 24.04. SQLite before 3.51.3 can [corrupt a database in WAL mode](https://sqlite.org/wal.html#the_wal_reset_bug) when two connections write or checkpoint at the same moment, as another process on the same file may; some distributions have the fix in an older version.
- **`join_wal_writes` saves nothing** with a version that writes a frame's header first, as 3.45.1 does.
- Other compile-time options differ too, such as `SQLITE_ENABLE_STAT4` and the full-text modules: `PRAGMA compile_options` lists them.

To work on this repository with it, `just sqlite=system test-quick`, or `export GK_SQLITE=system` for every recipe of a shell.

### Basic Usage

Everything the crate does is a method of a trait in `contracts`, so bring those into scope with `contracts::*` (the examples below leave the line out):

```rust
use adaptif_gatotkaca_sqlite::contracts::*;
use adaptif_gatotkaca_sqlite::{GkSqliteConfig, GkSqliteDb, GkSqliteWriteOutcome};

fn main() -> std::io::Result<()> {
    // Open a WAL database with read/write routing
    let db = GkSqliteDb::open("app.db", GkSqliteConfig::default())?;

    // Execute schema changes or write statements
    db.execute(
        "CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT, balance INTEGER);",
        (),
    )?;

    // Insert rows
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

### Contracts

The types (`GkSqliteDb`, `GkTransaction`, `GkSqliteConfig`, ...) and the traits that say what they can do are in `adaptif_gatotkaca_sqlite::contracts`, one trait for each subject. The crate's root has every one of them too, and there is no other path. Without the trait in scope the compiler does not find the method, and names the trait to import. Take a trait instead of a type, and the code runs on whatever keeps it: this one on a database, a transaction or a savepoint.

```rust
fn add_user(to: &impl GkStatements, name: &str) -> std::io::Result<i64> {
    to.execute_insert("INSERT INTO users (name) VALUES (?1)", (name,))
}
```

| Contracts | Of |
|---|---|
| `GkDatabase`, `GkStatements`, `GkDatabaseStatements`, `GkTransactions`, `GkSessions`, `GkWriterControl` | the database: opening, statements, transactions, sessions, the writer's modes |
| `GkAsyncDatabase`, `GkAsyncTransactions`, `GkPooledReads` | its async API, and reads through a pool |
| `GkErrorInfo`, `GkErrorCode`, `GkErrorInbox`, `GkOptionalExtension` | errors: what one is, its code, those no call returned, `optional()` |
| `GkConnectionAccess`, `GkConnectionState`, `GkConnectionSettings`, `GkPragmaStatements` | rusqlite's `Connection`, as the database mirrors it |
| `GkSqlFunctions`, `GkWindowFunctions`, `GkCollations`, `GkLimits`, `GkExtensions`, `GkTracing`, `GkHooks`, `GkBackups`, `GkBlobs`, `GkSerialization` | the same, behind their cargo features |
| `GkGuard`, `GkTransactionGuard`, `GkSavepointGuard`, and `GkAsync...` of each | the guards |
| `GkConfiguration`, `GkConfigurationBuilder`, `GkBudget`, `GkPragmaSet`, `GkThreadSettings`, ... | the settings |
| `GkParams`, `GkParam`, `GkIntoParams`, `GkParamList`, `GkSqlClassification`, ... | parameters and SQL text |
| `GkDbAsyncRead`, `GkPooling` | a pool that takes reads |

### Parameters

Parameters are anything that implements `GkParams`, as rusqlite's `Params`:

- `()` for none,
- tuples of up to 16 values, such as `("alice", 3)`,
- `gk_params![..]` for any number of values of mixed types, as rusqlite's `params!`,
- `gk_named_params! { ":id": 1, ":name": "ann" }` to bind by name, as rusqlite's `named_params!`,
- arrays, slices and `Vec`s of values, `iter.into_gk_params()` as rusqlite's `params_from_iter`, or a built `GkSqliteParams`.

A value (`GkParam`) is a number, `bool`, text, bytes, an `Option` of these, a `rusqlite::types::Value` or `ValueRef`, a reference to one of them, or `i128` with `i128_blob`. `u64` and `usize` fail above `i64::MAX` instead of storing a negative number. A value that does not convert is the error of the call (`ToSqlConversionFailure`). The macros return a `rusqlite::Result<GkSqliteParams>`, which every method takes as it is.

Any other type with rusqlite's `ToSql`, such as those of rusqlite's `chrono`, `uuid`, `time`, `url` and `jiff` features (turn the feature on in a `rusqlite` dependency of your own, see [rusqlite's API](#rusqlites-api)), binds wrapped in `GkToSql`:

```rust
db.execute("INSERT INTO events (id, at) VALUES (?1, ?2)", (GkToSql(id), GkToSql(created_at)))?;
```

The wrapper binds the value to an in-memory connection of the calling thread and reads it back, which costs one statement for each value. The connection is opened at the thread's first use and closed when the thread exits. For a type of your own that is bound often, implement `GkParam` instead: `fn into_value(self)` gives the `GkSqliteValue` directly. A pointer (rusqlite's `pointer` and `array` features) is not a value and is an error.

### Sync API

Writes (`execute`, `execute_batch`, `execute_insert`, `execute_many`) run on the writer thread and return once committed:

```rust
db.execute("UPDATE users SET name = ?1 WHERE id = ?2", ("bob", 1))?;
let rowid = db.execute_insert("INSERT INTO users (name) VALUES (?1)", ("carol",))?;
db.execute_batch("CREATE INDEX IF NOT EXISTS idx_users_name ON users(name);")?;
```

`execute_many` runs one statement for each set of parameters:

```rust
db.execute_many("INSERT INTO users (name) VALUES (?1)", [("dave",), ("erin",)])?;
```

Reads run on the calling thread:

- `query_row(sql, params, |row| ..)` returns one row.
- `query_map(sql, params, |row| ..)` returns a `Vec` of rows.
- `query_records(sql, params)` returns `GkSqliteRowRecord` values, which hold the columns without a closure.

`INSERT ... RETURNING` works with `query_row` and `query_records` and is routed to the writer.

For a row that may not be there, add `GkOptionalExtension` and call `.optional()`, as with rusqlite:

```rust
use adaptif_gatotkaca_sqlite::contracts::GkOptionalExtension;

let id: Option<i64> = db.query_row("SELECT id FROM users WHERE name = ?1", ("zoe",), |r| r.get(0)).optional()?;
```

`execute_insert` returns the new rowid, as rusqlite's `Statement::insert` does: a statement that inserts no row (such as `INSERT OR IGNORE` on a duplicate) or several is `StatementChangedRows(n)`. With `RETURNING`, the rowid is still the connection's last one, whatever the statement returns.

A row callback must not read from the database again on the same thread: it gets an `INVALID_INPUT` error. Collect the rows first, then query. It may write, in WAL; on a database without WAL (in memory, or a rollback journal) a write from a row callback is `INVALID_INPUT` too, since the writer's commit would wait for the callback's own read.

#### In-memory databases cannot use WAL

WAL keeps a log file (`-wal`) and a shared-memory index (`-shm`) beside the database file. An in-memory database has no file, so SQLite refuses WAL for it and keeps its rollback journal in memory (`journal_mode = memory`). What that means here:

- `open(":memory:", ..)` and `open_in_memory()` give a database of that handle's own, limited to 1 GiB, and ask for `GkJournalMode::Memory` themselves, in place of the default `Wal`.
- Any other in-memory path (`file:name?mode=memory&cache=shared`, or a `vfs=memdb` URI whose name starts with `/`, such as `file:/name?vfs=memdb`) keeps your `writer_pragmas`. (A `memdb` name without the `/`, like a `mode=memory` URI without `cache=shared` or without a name, gives each connection a database of its own, and `open` refuses it.) With the default (`Wal`) the open fails with `JOURNAL_MODE_REFUSED`, whose message says why and what to set: `writer_pragmas.journal_mode = Some(GkJournalMode::Memory)` (or `None`).
- Without WAL, readers and the writer take turns: a read waits for the write, transaction or session in progress, up to `busy_timeout`, instead of reading the last commit beside it. A shared-cache database (`cache=shared`) is the exception, as it is with rusqlite: its connections lock each other's tables, and SQLite answers such a lock at once with `SQLITE_LOCKED` ("database table is locked"), which `busy_timeout` does not wait for (with the `unlock_notify` feature the read waits instead, until the transaction ends). For ordinary locks, use `file:/name?vfs=memdb`. Keep in-memory databases for tests and scratch data; for reads that run beside writes, use a database file.
- A file database can be refused WAL too: on a network filesystem (NFS, SMB), in a directory where the `-wal` and `-shm` files cannot be created, or on a read-only medium. That is the same error, with a message for that case. The crate does not go on without WAL in silence: readers and the writer would block each other.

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

- A panic in the closure is caught: its writes are rolled back, the call returns `PANIC_TRANSACTION_BODY` and the writer goes on. This needs unwinding: with `panic = "abort"` in your profile the process ends instead.
- Inside the closure, `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` nest as usual. Don't `COMMIT` or `ROLLBACK` the closure's transaction: return `Ok` or `Err`.
- A closure behaves as code holding a rusqlite `Transaction`. Returning `Ok` issues `COMMIT`, whose error is the call's: a closure that ended the transaction itself, or ignored that SQLite rolled it back, gets `cannot commit - no transaction is active`. What it committed, or ran afterwards, stays. See [RUSQLITE_PARITY.md](RUSQLITE_PARITY.md).

### BEGIN, COMMIT and savepoints in SQL

`BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` and `RELEASE` work through `execute`, `execute_batch` and `execute_async`, with SQLite's own meaning and errors:

```rust
db.execute("BEGIN", ())?;
db.execute("INSERT INTO users (name) VALUES (?1)", ("ivan",))?;
let n: i64 = db.query_row("SELECT count(*) FROM users", (), |r| r.get(0))?;  // sees ivan
db.execute("COMMIT", ())?;

db.execute_batch("BEGIN; UPDATE users SET name = upper(name); COMMIT;")?;
```

The transaction belongs to **the thread that opened it**, as it would to a connection of its own (`db.in_transaction()` tells whether it holds one):

- That thread's statements and `query_*` calls run in the transaction, on the writer. `transaction` and `execute_many` nest in it.
- Writes from other threads wait until it ends, and fail with `TIMEOUT` if that takes longer than `busy_timeout`; no caller is ever handed SQLite's `database is locked`. `BEGIN` takes the write lock at once, also when it says `DEFERRED`. So does their `checkpoint`; `set_autocommit_mode` takes effect at once. Their reads go on, and see only committed data.
- `read` never sees it, and `query_row_async` and `query_map_async` return an error while it is open. Use `query_records_async`.
- A batch that fails part-way leaves its transaction open: send `ROLLBACK`. A batch without transaction control stays atomic.
- It is rolled back when unused for longer than `idle_transaction_timeout` (15 s by default), when its thread exits, or when the database closes. After a rollback for being idle, the thread's writes return `TRANSACTION_ABORTED` until it sends `ROLLBACK`, `COMMIT`, `RELEASE` or `BEGIN`. After SQLite's own rollback (as in `INSERT OR ROLLBACK`) the thread's next statement runs on its own, as on a connection.
- **Async:** ownership follows the thread, not the task. Tasks that share a thread share the transaction, and a task that moves to another thread leaves it behind. Use a session there. `await` the `BEGIN` before relying on it.
- `query_*`, `session_query_*` and `execute_many` can't run these statements (`USE_TRANSACTION_API`).

### Sessions

A session keeps a transaction open across calls. Use it when the steps are not all known up front, such as a request that reads, decides, then writes:

```rust
let session = db.begin_session()?;
db.session_execute(session, "INSERT INTO users (name) VALUES (?1)", ("heidi",))?;
let outcome = db.end_session(session, true)?;   // true = commit, false = roll back
```

A session is a transaction held by an id instead of a thread: any thread, or any async task, that has the id may use it. `COMMIT` or `ROLLBACK` sent through `session_execute` ends it.

Writes that arrive while a session is open queue behind it, including `INSERT ... RETURNING` through `query_*`, and fail with `TIMEOUT` after `busy_timeout`. So do a `transaction` and a `checkpoint`; `set_autocommit_mode` takes effect at once. So use the `session_*` methods for the session's own statements: a plain write from the thread that holds the session waits for it, and gets `TIMEOUT`. Keep sessions short. Plain `query_*` calls do not see a session's uncommitted writes; use `session_query_*`. A session ends by itself when SQLite rolls its transaction back (for example `INSERT OR ROLLBACK`), when the database is dropped or closed (with a rollback), or when it is unused for longer than `idle_transaction_timeout`.

### Coming from rusqlite

A `rusqlite` program has one connection. Here there is a writer connection and a reader connection per reading thread, and the crate routes each statement:

- **Statements about the connection** work as usual: `PRAGMA name = value`, `VACUUM`, `ATTACH`, `DETACH` run on the writer, outside any transaction where SQLite needs that. A PRAGMA set this way does not change the readers: set theirs with `reader_pragmas` or `on_connection_open`. Reading a setting back (`PRAGMA cache_size`) asks the writer, where it was set; a PRAGMA that reads the database (`user_version`, `page_count`, `table_info(t)`) runs on a reader. `SELECT last_insert_rowid()`, `changes()` and `total_changes()` run on the writer too, since they report on the connection that runs them.
- **Attached databases and temporary tables** made with `execute`, `execute_batch` or a session live on the writer connection. Reading them works, but those reads run on the writer, one at a time, and wait for an open transaction. `query_row_async` and `query_map_async` refuse them (use `query_records_async`), and `read` cannot see them. To attach a database for every connection, so that reads stay parallel, do it in `on_connection_open`. One limit: a temporary table with the name of a real one is not what plain reads see. A real table dropped and made again as a temporary or attached one is found by the writer from the second read on: the one read that meets the thread's old statement for it fails with `no such table`. `blob_read` and `backup` of such a database are `INVALID_INPUT` (they run on a reader, which lacks it: use `writer_connection`); `serialize` of one is made on the writer.
- **Leaving WAL** (`PRAGMA journal_mode = DELETE`) needs every other connection closed, so it fails once other threads have read. Set `writer_pragmas.journal_mode` when opening instead.
- **`Connection`'s own methods** are mirrored on `GkSqliteDb`: see [rusqlite's API](#rusqlites-api). What borrows one connection (`prepare`, `Statement`, `Rows`, a `Blob` kept open, the `session` extension) is reachable through `read(|conn| ..)` for reading, `transaction(|conn| ..)` for writing and `writer_connection(|conn| ..)` for the writer outside a transaction. Where transactions and commits behave differently from rusqlite, and why, is in [RUSQLITE_PARITY.md](RUSQLITE_PARITY.md).
- **Not available:** opening a database read-only or with other open flags, `deserialize` (it would give one connection a private copy), and an empty path or a private in-memory URI (each connection would get its own database).

### rusqlite's API

`GkSqliteDb` mirrors the methods of rusqlite's `Connection`, with the same names and arguments where the design allows. The ones behind a rusqlite feature are behind the same feature of this crate, which turns rusqlite's on:

```toml
adaptif-gatotkaca-sqlite = { version = "0.9", features = ["functions", "hooks", "backup"] } # or "modern-full" for all
```

Every one is off until you turn it on, and none brings another package in:

| Feature | Adds |
|---|---|
| `bundled` (on by default) | SQLite compiled in; without it, the system's is linked: see [Linking the system's SQLite](#linking-the-systems-sqlite) |
| `backup`, `blob`, `serialize` | backup and restore, blobs, serialization |
| `functions`, `window`, `collation` | SQL functions, window functions, collations |
| `hooks`, `trace` | hooks, the authorizer and the progress handler; tracing |
| `limits`, `load_extension` | run-time limits; loadable extensions |
| `i128_blob` | `i128` as a parameter |
| `extra_check` | `execute` refuses a statement that returns columns |
| `modern-full` | all of the above but `bundled` |

rusqlite's other features (`chrono`, `time`, `jiff`, `uuid`, `url`, `serde_json`, `csvtab`, `vtab`, `series`, `array`, `column_metadata`, `preupdate_hook`, `session`, ...) need no code here, so they have no feature here. Turn one on in a `rusqlite` dependency of your own, of the same version: Cargo turns it on for both.

```toml
rusqlite = { version = "0.44", default-features = false, features = ["chrono"] }
```

A type such as `chrono::NaiveDate` or `serde_json::Value` then binds wrapped in `GkToSql`, a virtual table's module is loaded with `apply_to_connections`, and what needs the writer's connection is reached through `writer_connection`.

Where each runs, since there are several connections:

| Kind | Methods | Runs on |
|---|---|---|
| Queries | `query_one`, `query_row_and_then`, `query_and_then` (collected, up to the first error) | as `query_row` |
| Pragmas | `pragma_query_value`, `pragma_query`, `pragma`, `pragma_update`, `pragma_update_and_check` | the writer (set readers' with `reader_pragmas` or `apply_to_connections`). A `journal_mode` SQLite will not set is `JOURNAL_MODE_REFUSED`, not a quiet `Ok` |
| State | `last_insert_rowid`, `changes` | the calling thread's last synchronous write |
| | `total_changes`, `is_busy`, `is_readonly`, `db_name`, `db_config`, `limit` (`limits`) | the writer, at once |
| | `is_autocommit` | the calling thread: no `BEGIN` of its own open |
| | `table_exists`, `column_exists` | this thread's reader, then the writer's temporary and attached databases (see `committed_schema_only` below) |
| | `get_interrupt_handle` | the writer's statement in progress (it may be a batch of several callers' writes) |
| Every connection | `busy_timeout`, `busy_handler`, `set_prepared_statement_cache_capacity`, `flush_prepared_statement_cache`, `set_db_config`, `set_limit` (`limits`), `create_scalar_function`, `create_aggregate_function`, `remove_function` (`functions`), `create_window_function` (`window`), `create_collation`, `collation_needed`, `remove_collation` (`collation`), `load_extension` (`load_extension`), `trace_v2` (`trace`), `progress_handler`, `authorizer` (`hooks`) | the writer at once, each reader before its next use |
| Writer hooks | `commit_hook`, `rollback_hook`, `update_hook`, `wal_hook` (`hooks`) | the writer; a commit carries a batch of writes. When a commit hook says no, each write of the batch runs again in a commit of its own, about which the hook is asked again |
| Backup | `backup` (`backup`) | this thread's reader: what is committed |
| | `restore` (`backup`) | the writer, outside any transaction |
| Blob | `blob_read`, `blob_write` (`blob`): `blob_open` with a closure | a reader; a transaction on the writer |
| Serialize | `serialize` (`serialize`), returning the bytes | this thread's reader |
| Transactions | `unchecked_transaction`, `transaction_with_behavior`, `savepoint`, `savepoint_with_name`, returning `GkTransaction` and `GkSavepoint` guards | the calling thread's own `BEGIN` or `SAVEPOINT` |
| Opening | `open_in_memory` | |

What differs:

- **A callback set on every connection is cloned for each**, so it must be `Clone + Send + Sync` (rusqlite's need only `Send`). A closure that captures nothing, or only `Clone` data, is. Hooks set on the writer alone need only `Send`.
- **`apply_to_connections(|conn, role| ..)`** applies anything else rusqlite sets per connection (a virtual table module of `vtab`, `array` or `series`, a setting this crate does not wrap) to every connection, as `on_connection_open` does at open. On the writer it runs at once, even inside an open transaction, so it must change settings only. A failure on a reader is that reader's next error. `apply_to_connections_keyed` replaces the earlier setting of its key and keeps its place: a reader opened later applies it before everything registered since, so it must not depend on any of that (a function registered after the key's first use, say), or every new reader fails.
- **`writer_connection(|conn| ..)`** runs a closure on the writer outside any transaction but the calling thread's own, for the rest of `&mut Connection`.
- **Transaction guards** are the calling thread's own transaction, as rusqlite's are its connection's: `unchecked_transaction` asks for `BEGIN DEFERRED`, as rusqlite's does, but the write lock is taken at once (`IMMEDIATE`), so that no caller gets `SQLITE_BUSY` later; the thread's other calls on the database join it, writes of other threads wait for it, and ending or dropping it does what rusqlite does, errors included. Their methods are `execute`, `execute_batch`, `execute_insert`, `query_row`, `query_map`, `query_records`, `query_one`, `savepoint`, `commit`, `rollback`, `finish` and the drop behavior. A guard stays on its thread (it is not `Send`); async code uses `transaction_async`.
- **`last_insert_rowid` and `changes`** are per thread: what the writer connection reported after the calling thread's last synchronous write, through `execute`, `execute_batch`, `execute_many`, a `query_*` call that writes (`INSERT ... RETURNING`), a `transaction` closure (its last statement's rows) or a session. `BEGIN`, `COMMIT` and the like leave them as they were. The `*_async` methods are not counted. After a write that failed, `changes` is still that of the last write that succeeded (rusqlite: 0), and after a statement that changes no row, such as `CREATE TABLE`, it is 0 (rusqlite: the count before it).

### Checklist when adding it to a project

1. Open one database at startup. `GkSqliteDb::open` returns a `GkArc<GkSqliteDb>` (the intrusive `Arc` of `adaptif-gatotkaca-arc`, re-exported), which is cheap to clone. Keep the database in it: one taken out by value (`GkArc::try_unwrap`, `GkArc::into_inner`) refuses pooled reads and `transaction_async` with `INVALID_INPUT`: clone it into each thread or task that needs it.
2. Put the schema in `execute_batch` at startup.
3. Use `execute` for single writes, and `transaction` for multi-statement writes.
4. Use `query_row` and `query_map` for reads. Use `*_async` inside async code.
5. Reads run on the thread that asks. On an async runtime, read through a pool with the `*_on` methods (`GkDbAsyncRead`, `GkReadPool`), and use `transaction_async` for transactions: thread-held `BEGIN` and the sync guards block the worker, and a `BEGIN` belongs to the thread, not the task.
6. Don't call the database from inside a `transaction` closure.

---

## Configuration

`GkSqliteConfig::default()` has the defaults in the table below. Use the builder to change them; `build()` validates:

```rust
use adaptif_gatotkaca_sqlite::{
    GkSpinOptions, GkSqliteConfig, GkSqliteDb, GkSqlitePragmas, GkSynchronous,
    GkThreadOptions,
};
use std::time::Duration;

let config = GkSqliteConfig::builder()
    .busy_timeout(Duration::from_secs(2))
    .writer_queue_size(1024)
    .writer_pragmas(GkSqlitePragmas::writer_default().with_synchronous(GkSynchronous::Full))
    .reader_pragmas(GkSqlitePragmas::reader_default().with_cache_size_kib(16_384))
    .writer_thread(GkThreadOptions::default().named("db-writer").stack_size(512 * 1024))
    .on_connection_open(|conn, role| { /* register functions, set extra state */ Ok(()) })
    .spin(GkSpinOptions::ON) // or ::OFF for the least CPU use
    .build()?;
let db = GkSqliteDb::open("app.db", config)?;
```

Presets: `GkSqliteConfig::throughput()`, `::durable()`, `::low_memory()`. `open` validates the config too.

| Option | Default | Notes |
|---|---|---|
| `busy_timeout` | 5 s | SQLite busy timeout on every connection; also how long work waits behind another's transaction before it gets `TIMEOUT` (`busy_timeout` and `PRAGMA busy_timeout` both set it). |
| `idle_transaction_timeout` | 15 s | A transaction opened with `BEGIN` or `SAVEPOINT`, or a session, unused this long (from the end of its last statement) is rolled back; its thread then gets `TRANSACTION_ABORTED`, and so does a session until it is ended, after which its id is no longer valid. Every other write waits for it, so keep it short. More than 0, at most `i32::MAX` ms; `None` turns it off. |
| `autocommit_mode` | `true` | Group-commit each drained batch (`false`: a batch also ends after 5 ms, and writes never run on the calling thread). |
| `autobatch` | `true` | Whether the writes of different callers may share one transaction. `false` gives every write a transaction of its own: no caller's failure decides another's outcome, at the cost of one commit per write. See [Batching](#batching-autobatch). `db.set_autobatch(bool)` changes it at run time. |
| `join_wal_writes` | `false` | Writes each frame of the WAL with one call instead of two: about 5 % less time for a small write on a disk, 10 % in memory. See [Joined WAL writes](#joined-wal-writes-join_wal_writes). |
| `writer_queue_size` | 1024 | The writer queue is `GkTreiberChannel` from `adaptif-gatotkaca-utils`: one sender per producing thread (created on its first write), FIFO per producer. The size is the slab **of each producing thread** (about 104 KiB, preallocated, at 1024 messages; `GkSqliteMsg` is 96 bytes; lower it for many producer threads). It is not a bound: a send never waits for the writer. A thread that has more messages queued grows by a chunk of the same size, and gives the chunks back at its first send or read once they are all taken (under steady load, after a number of calls). |
| `writer_pragmas` | WAL, `synchronous=NORMAL`, foreign keys on | `GkSqlitePragmas`: typed `journal_mode`, `synchronous`, `cache_size_kib`, `mmap_size`, `temp_store`, `wal_autocheckpoint`, `journal_size_limit`, `foreign_keys`, `locking_mode`, `query_only`, plus validated `extra` name/value pairs. Values are validated because `PRAGMA` text cannot bind parameters. |
| `reader_pragmas` | `query_only` | `GkSqlitePragmas::reader_low_memory()` for small footprints. |
| `reader_memory`, `writer_memory` | `GkMemorySizing::Auto` | The memory map and page cache: sized from the database file (mmap the file's size rounded up to a power of two MB, cache a quarter of it, at most `max_auto_cache_kib`, 64 MB by default), or 8 MB / 2 MB with no file; or a fixed `GkMemoryBudget`. Builder: `memory`, `reader_memory`, `writer_memory`. See [Memory](#memory-mmap-and-page-cache). |
| `writer_thread` | prefix `sqlite-writer` (the thread is `sqlite-writer-0`) | `GkThreadOptions`: name prefix and stack size. |
| `on_connection_open` | none | Runs on every new writer and reader connection after its pragmas. |
| `spin` | `GkSpinOptions::ON` | `GkSpinOptions { writer, callers }`: whether the writer thread waits awake for the next write, and a blocked caller for its reply, a few microseconds before sleeping. `GkSpinOptions::OFF` (or `writer_spin(false)`, `caller_spin(false)`) sleeps at once, for battery-powered or CPU-limited hosts. See [Spinning off](#spinning-off). |
| `committed_schema_only` | `false` | Whether `table_exists` / `column_exists` leave out tables of a transaction others have not committed. Off, a writer with a temporary or attached schema answers at once, and may report such a table. On, the question waits behind that transaction (`TIMEOUT` after `busy_timeout`); one the asking thread holds itself (`BEGIN`, a guard) it is asked inside. |

### Memory: mmap and page cache

Every connection has its own memory map and page cache: the writer, and one reader per thread that reads. A `GkMemoryBudget { mmap_size, cache_size_kib }` holds both (bytes of mmap, 0 for none; KiB of cache, at least 1). The builder sets them explicitly, for every connection or for the readers and the writer apart:

```rust
use adaptif_gatotkaca_sqlite::{GkMemoryBudget, GkMemorySizing, GkSqliteConfig};

let config = GkSqliteConfig::builder()
    .memory(GkMemorySizing::Auto)                       // the default: sized from the database
    .reader_memory(GkMemoryBudget::new(16 << 20, 4096)) // or fixed: 16 MB of mmap, 4 MB of cache per reader
    .writer_memory(GkMemoryBudget::SMALL)               // no mmap, 2 MB of cache
    .build()?;
```

**The default, `GkMemorySizing::Auto`, sizes them from the database when it opens**, so that a small database does not reserve memory it cannot use:

- A database with a file: the memory map is the file's size rounded up to a power of two of whole MB (at least 1 MB), and the page cache a quarter of that, at most 64 MB (the cap is `max_auto_cache_kib` in the builder: lower it for a small system with a large database, or set `i32::MAX` to take it away). A 4 MB database gets 4 MB of mmap and 1 MB of cache; a 5 MB one, 8 MB and 2 MB. The size counts the `-wal` file, and is read once, at open: a database that grows a lot keeps its budget until it is opened again or `set_memory` changes it.
- A database with no file (`:memory:`, an in-memory URI), a new or empty one: 8 MB of mmap and 2 MB of cache. (An in-memory database has nothing to map, so in effect only the cache applies.)
- An `mmap_size` or `cache_size_kib` set in `reader_pragmas` or `writer_pragmas` stays; `Auto` sizes only what is left unset. A fixed budget goes over the pragmas.

`GkMemoryBudget::sized_for(file_len, max_cache_kib)` gives the rule's result for a size, to check it. Presets: `GkMemoryBudget::SMALL` (no mmap, 2 MB of cache: SQLite's own defaults, which plain rusqlite has), `IN_MEMORY` (8 MB, 2 MB), `LARGE` (256 MB, 64 MB: for a server with a large database). `GkSqliteConfig::low_memory()` gives every connection `SMALL`.

At run time:

| Where | How |
|---|---|
| Every connection, every reader, or the writer | `db.set_memory(budget)`, `db.set_reader_memory(budget)`, `db.set_writer_memory(budget)`: the open readers take it at their next read, and those opened later too |
| One thread's reader | `db.set_thread_reader_memory(Some(budget))` on that thread: over the database's setting, also when its reader is opened again; `None` goes back |

Less cache means more reads from the file, or from the operating system's own cache, which every connection shares; no mmap means every page read is copied into the cache. A thread that reads rarely can be given a small budget while busy readers keep a large one.

### Joined WAL writes (`join_wal_writes`)

SQLite writes a changed page to the WAL with two calls: the page, then the 24 bytes of its header. With `GkSqliteConfig::builder().join_wal_writes(true)` the writer sends both in one, through a VFS of the crate's over SQLite's own. The file is the same, for every program that reads it, and so is what `synchronous` promises.

| Ryzen 5 4600G, Linux, per insert (median of 9) | Two calls | One | |
|---|---|---|---|
| Disk, 1 client | 14.9 µs | 14.1 µs | -5 % |
| Disk, 8 clients | 14.5 µs | 13.6 µs | -6 % |
| In memory (tmpfs), 1 client | 8.8 µs | 7.8 µs | -11 % |
| In memory (tmpfs), 8 clients | 7.6 µs | 6.8 µs | -10 % |

**What it gives up.** SQLite writes the header last, so that a process killed between the two calls leaves no new header before an old page. Killed inside the one call, it can leave that. The header holds a checksum of the page, which then fails, and the unfinished commit is discarded when the database is next opened; nothing that was committed before is touched. SQLite relies on the same checksum after a power loss, with or without this. It is off by default because it is one guard where SQLite has two.

It saves nothing with an SQLite that writes the header first, as 3.45.1 does; the bundled one writes it last. It does nothing without a WAL (another journal mode, a database in memory), for a URI that names a `vfs`, or once the program has given SQLite another default VFS.

### Batching (`autobatch`)

The writer commits the writes waiting in its queue together: one transaction, one `COMMIT`, one sync of the WAL for many writes. That is where most of the write throughput under concurrency comes from (see [Benchmarks](#benchmarks)). `autobatch` (on by default) says whether it may.

**With batching on**, writes in one batch share a fate:

- Each caller is answered as on a connection of its own. A write that fails (a constraint, say) is undone alone, through a savepoint, and the others are kept. When a failure loses the shared transaction (`INSERT OR ROLLBACK`, `RAISE(ROLLBACK)`, a full disk) or the `COMMIT` fails (a deferred foreign key, a commit hook that says no), the writes that did not cause it are run again, each in a transaction of its own: a function such as `random()` is evaluated again for them. A write you sent is never run again once it is committed, or once it has failed on its own.
- A `transaction` closure has a transaction of its own and never shares a commit, so what it does with its transaction decides nobody else's outcome.

**With batching off** (`GkSqliteConfig::builder().autobatch(false)`, or `db.set_autobatch(false)`), every write has a transaction of its own, committed before the next one begins:

- What one caller does never decides another's outcome.
- The price is one `COMMIT` per write, and with `synchronous = FULL` one sync per write. A lone writer loses little: with nothing else queued, its write never shared a transaction anyway. Under many concurrent writers, expect throughput to fall toward that of writes run one after the other, which can be several times lower; measure with your own workload before turning it off in a write-heavy service.

### Pragmas

`GkSqlitePragmas` has typed fields for `journal_mode`, `synchronous`, `cache_size_kib`, `mmap_size`, `temp_store`, `wal_autocheckpoint` and others. Unknown pragmas go through `with_extra(name, value)`, which validates the value; applying one SQLite does not know (a misspelt name, which SQLite would ignore) fails:

```rust
use adaptif_gatotkaca_sqlite::GkSqlitePragmas;

let pragmas = GkSqlitePragmas::writer_default();
pragmas.validate().expect("valid pragmas");
```

## Hooks

The cargo feature `hooks` (off by default) adds the methods that register hooks, as rusqlite's feature of the same name does. It changes nothing about transactions.

```toml
adaptif-gatotkaca-sqlite = { version = "0.9", features = ["hooks"] }
```

`modern-full` turns it on too. `db.commit_hook`, `db.rollback_hook`, `db.update_hook` and `db.wal_hook` register on the writer connection, and `db.authorizer` on every connection; `None` removes a hook. They are rusqlite's hooks, with what follows from one writer serving every caller:

- A commit may carry the writes of many callers: your `commit_hook` is asked once for it. Returning `true` rolls that commit back; each of its writes then runs again in a commit of its own, and the hook is asked about each (see [Batching](#batching-autobatch)).
- An error your `wal_hook` returns is a [background error](#background-errors), returned by the next call and not by the write: SQLite runs the hook after the commit.
- The writer commits, rolls back and sets savepoints of its own, which your hooks and authorizer see.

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
- **A write is sent to the writer thread when you call the method**, without waiting, however many are queued: the calling thread's share of the writer queue grows for a burst (see `writer_queue_size`), so that its writes stay in the order it sent them. Dropping the future does not cancel it. `await` it before a read that must see it: an acknowledged write is already committed.

Reader connections are thread-local and opened on a thread's first read, so every thread that reads owns one.

### Reads through a pool (`GkDbAsyncRead`)

On an async runtime, a read on the calling thread stalls that worker thread for the read's length, and every worker that reads opens a connection. The `*_on` methods hand the read to a pool instead and return a future of its result: `read_on`, `query_row_on`, `query_map_on`, `query_records_on`. Only the pool's threads read, so their number bounds the read connections, and the calling thread opens none.

A pool is anything that implements `GkDbAsyncRead`: one method, `spawn_read(&self, read)`, which takes a `FnOnce() -> R` when it is called, runs it once on a thread of its choosing (or drops it), and returns a future of `Option<R>`: `None` ends the read with `READ_NOT_RUN`. With tokio that is `let task = tokio::task::spawn_blocking(read); async move { task.await.ok() }`.

`GkReadPool` is the ready-made one. The crate builds no threads for it: `GkReadPool::with_pool(pool)` reads on any executor that implements `adaptif-gatotkaca-threadpool-interface`'s `BlockingExecutor` trait (re-exported), such as `adaptif-gatotkaca-threadpool`'s `GkThreadPool` or an adapter over another engine. Your application depends on the engine it picks. `get_threadpool()` hands the executor back, so other blocking work can share the threads. Handing a read over never waits for the read to run, and it is never handed back or run elsewhere. Shutting the executor down, and waiting for its threads, is up to it and to you: dropping a `GkReadPool` only drops the executor it holds.

```toml
[dependencies]
adaptif-gatotkaca-threadpool = "0.5.1"
```

```rust
use adaptif_gatotkaca_sqlite::GkReadPool;
use adaptif_gatotkaca_threadpool::GkThreadPool;
use std::time::Duration;

// Four reading threads that stay, and look for the next read for a moment before they sleep.
let threads = GkThreadPool::builder()
    .core_threads(4)
    .max_threads(4)
    .keep_alive(None)
    .spin(Duration::from_micros(20))
    .queue_capacity(64)
    .thread_name("gk-read")
    .build()?;
let reads = GkReadPool::with_pool(threads);
let n: i64 = db.query_row_on(&reads, "SELECT COUNT(*) FROM users", (), |r| r.get(0)).await?;
```

- The read's closure, SQL and parameters move to the pool's thread: they are `Send + 'static`. A read keeps its database open until it has run.
- While the calling thread holds a transaction (`BEGIN`), it is refused with `INVALID_INPUT`: the pool's thread could not see it. As `read`, it does not wait for earlier writes: `await` them first.
- The `*_on` methods return an `impl Future + Send + 'static`, not a `GkSqliteFuture`: it is not `Unpin` (pin it to poll it by hand), and polling it after it finished panics. Dropping it does not take the read back.
- A statement that writes (`INSERT ... RETURNING`) goes to the writer from the pool's thread, and does not change the calling thread's `last_insert_rowid` or `changes`.
- A panic in the read becomes `PANIC_POOLED_READ`; the thread goes on.
- Inside a task wrapped by `adaptif_gatotkaca_utils::gk_forbid_blocking`, `GkReplyReceiver::wait` panics instead of blocking when its value is not there yet; handing a read to a `GkReadPool` never blocks.

### Transactions in async code

`transaction_async()` (rusqlite's default, `DEFERRED`; the write lock is still taken at once, as for every transaction here) and `transaction_async_with_behavior(behavior)` return a future of a `GkAsyncTransaction`: a session, as the guards of the sync API are, whose methods return futures instead of blocking. It owns a handle to its database and belongs to no thread: it is `Send + 'static`, so a task holds it across `.await` and moves between workers with it.

```rust
let mut txn = db.transaction_async().await?;
txn.execute("INSERT INTO users (name) VALUES (?1)", ("Ann",)).await?;
let n: i64 = txn.query_row("SELECT COUNT(*) FROM users", (), |r| r.get(0)).await?; // sees the insert
{
    let mut sp = txn.savepoint().await?;
    sp.execute("DELETE FROM users", ()).await?;
    // dropped without commit: undone
}
txn.commit().await?;
```

- Methods: `execute`, `execute_batch`, `execute_insert`, `query_records`, `query_row`, `query_map` (the closure runs on the returned rows, in the polling task; their futures are `GkRowFuture` and `GkRowsFuture`), `savepoint`, `savepoint_with_name`, `commit`, `rollback`. `GkAsyncSavepoint` has the same statements, `commit` and `rollback`. Every future borrows nothing and is `Send` when its closure is.
- The `BEGIN` is sent when the `transaction_async()` future is first polled: one made early holds nothing up.
- Each statement is sent when the method is called; dropping its future does not take it back. Await each before the next: messages sent from different threads may be reordered.
- **Cancellation is safe.** A `transaction_async()` future dropped before its answer leaves no session behind: one not yet begun never is, one begun meanwhile is rolled back. A guard dropped unended is rolled back without waiting. A savepoint dropped unended (or whose opening future was dropped) is rolled back to and released ahead of the transaction's next message; one that cannot be undone stays in the transaction, as a dropped `Savepoint` whose rollback fails.
- A transaction left unused for `idle_transaction_timeout` is rolled back; its calls fail with `TRANSACTION_ABORTED` until it is ended (a `rollback` of it succeeds).
- `transaction_async` waits, without blocking, for a transaction another caller holds (up to `busy_timeout`), including a `BEGIN` the calling thread sent through `execute`.
- Writes through it do not change the thread's `last_insert_rowid` or `changes`; the outcome each method returns has them.

---

## Errors

Every call returns `std::io::Result`. `kind()` is std's, and `error_code()` (the trait `GkErrorInfo`) says exactly which error it is:

```rust
match db.execute("INSERT INTO users (id) VALUES (1)", ()) {
    Err(e) if e.error_code() == GkSqliteErrorCode::TIMEOUT => retry_later(),
    Err(e) if e.error_code().code() == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE => already_there(),
    Err(e) => eprintln!("{:?}: {e}", e.error_code()), // SQLITE_CONSTRAINT_NOTNULL: NOT NULL constraint failed: users.name
    Ok(_) => {}
}
```

The code is an `i32`. SQLite's are its own extended result codes, all positive; the crate's are the constants of `GkSqliteErrorCode`, all negative, so no number means two things. It is not the system's error number: `raw_os_error()` is `None`.

- **What is inside.** For an error of SQLite's or rusqlite's, the `rusqlite::Error` itself: `e.sqlite_error()` lends it, `e.downcast::<rusqlite::Error>()` takes it. Any other error of the crate prints its message and then its cause; a cause that is an error is its `source()`.
- **The kind.** `TimedOut` for a wait that was too long, `NotFound` for no row, `AlreadyExists` for a key that is taken, `StorageFull`, `OutOfMemory`, `ReadOnlyFilesystem`, `PermissionDenied`, `InvalidData` for a damaged file, `InvalidInput`, `NotConnected` for a writer that stopped; `Other` where std has none.
- **Closures.** One that is given a connection (`transaction`, `read`, `writer_connection`, ...) returns `Result<T, GkSqliteError>`. That is a `std::io::Error` in a wrapper of one field, there because Rust lets nobody write the conversion from `rusqlite::Error` to `std::io::Error`: with it, `?` works in the closure on rusqlite's calls and on std's. Where you call rusqlite yourself in a function that returns `std::io::Result`, write `.map_err(GkSqliteError::from)?`.
- **Cost.** An error takes two small allocations, as any `std::io::Error` with a message does; a call that works makes none for it.

| Code | Meaning |
|---|---|
| a positive number | the statement failed in SQLite: its extended result code, such as `SQLITE_CONSTRAINT_UNIQUE` |
| `NO_ROWS`, `MORE_THAN_ONE_ROW` | the query did not return the one row asked for; `optional()` makes the first an `Ok(None)` |
| `RUSQLITE` | another error of rusqlite's own, such as a column of another type: `sqlite_error()` says which |
| `TIMEOUT` | waited longer than `busy_timeout` behind another's transaction or file lock. `SQLITE_BUSY` is never returned |
| `WRITER_DEAD` | the writer thread stopped |
| `USE_TRANSACTION_API` | transaction control (`BEGIN`, `COMMIT`, ...) through a method that can't run it |
| `TRANSACTION_ABORTED` | a transaction was rolled back for being idle longer than `idle_transaction_timeout` |
| `NOT_AUTOCOMMIT` | a `read` closure left its reader inside a transaction |
| `INVALID_INPUT` | bad input, such as an invalid config |
| `UNKNOWN_PRAGMA` | an extra pragma SQLite does not know; the cause has its name |
| `JOURNAL_MODE_REFUSED` | SQLite kept another journal mode than the one asked for: WAL on an in-memory database or a filesystem without shared memory. The cause says why and what to set; see [In-memory databases cannot use WAL](#in-memory-databases-cannot-use-wal) |
| `WRITER_SPAWN`, `FILE_UNREADABLE` | the system would not start the writer thread, or tell the size of the database file, at `open` |
| `READ_NOT_RUN` | a read handed to a `GkDbAsyncRead` was dropped without being run (the pool was shut down, or refused it) |
| `IO` | neither SQLite's nor the crate's: an `std::io::Error` your own closure returned, as it was |
| `ROLLBACK_REFUSED` | the writer holds a failed transaction whose `ROLLBACK` an authorizer or a progress handler refused, and runs nothing until it can |
| `COLUMN_NAME_NOT_UTF8` | a column's name is not UTF-8 |
| `PANIC_...` | something panicked or would have: `PANIC_TRANSACTION_BODY`, `PANIC_CONNECTION_HOOK`, `PANIC_FUTURE_POLLED_AGAIN`, `PANIC_THREAD_EXITING`, ... After `PANIC_WRITER` this call is lost, a transaction open on the writer was rolled back, and the writer goes on. The cause has the message of a panic of your own code |
| the rest | an earlier failure: see [Background errors](#background-errors) |

A write error is final for that statement: the crate does not retry it, and neither should your code. The one re-run is of writes that did nothing wrong: when another write of the same batch loses the shared commit, they run again, each alone, and only when they are certainly not committed (see [Batching](#batching-autobatch)). The reader path never retries on its own. Reads have no side effects, so you can retry them yourself if you want.

### Background errors

The crate writes no log. Some failures have no call to answer: a guard that is dropped, a hook that fails after the commit. **The next call returns them**, so `?` carries them up like any other error. `e.is_background()` says that an error is one.

- **That call was not run**: nothing it would have written was written. Make it again if you still want it. An open transaction is still open. Each error is returned once.
- `commit`, `finish` and `end_session` roll back instead of committing: what the transaction built on is not what your code believes.
- A `ROLLBACK` always runs; the call after it returns the error.
- A guard's failure goes to the thread that dropped it, and to no other. One that is nobody's in particular (`WAL_HOOK_FAILED`, `REGISTRATION_DROP_PANICKED`) goes to the next call of any thread.
- `GkSqliteDb::close` returns what nobody has been told, such as a transaction whose thread exited (`TRANSACTION_ABANDONED`).

| Code | What failed |
|---|---|
| `TRANSACTION_NOT_ENDED`, `SAVEPOINT_NOT_ENDED` | a dropped guard could not end as asked: with `DropBehavior::Commit`, its writes are lost |
| `WAL_HOOK_FAILED` | your `wal_hook` returned an error; the commit stands |
| `CLOSURE_DROP_PANICKED`, `REGISTRATION_DROP_PANICKED`, `CLOSE_PANICKED` | a destructor of yours panicked: the cause is its message |
| `BUSY_TIMEOUT_NOT_READ` | what a `PRAGMA busy_timeout` set could not be read back |
| `TRANSACTION_ABANDONED`, `TRANSACTION_LOST_UNTOLD` | rolled back, and the thread that held it is gone or cannot be told |
| `TRANSACTION_IDLE`, `ROLLBACK_FAILED`, `WRITE_NOT_UNDONE_ALONE`, `WRITER_PANICKED`, `WRITER_DIED`, `WRITER_STATE_GONE` | someone was told in another way already (`TRANSACTION_ABORTED`, `WRITER_DEAD`, ...): no call returns these |

To see them all, those no call returns included, take them yourself, for a logger or a metric. What you take, no call returns:

```rust
while let Some(error) = db.background_errors().take() {
    eprintln!("{error}");
}
```

At most 64 are kept. `db.background_errors().clone()` outlives the database: ask it after the last handle is dropped, to learn how closing went.

---

## Control Commands

`GkSqliteDb` exposes runtime controls:
- `db.set_autocommit_mode(bool)`: Toggle between Autocommit batching and Non-autocommit batching.
- `db.set_autobatch(bool)`: Let the writes of different callers share a transaction, or give each its own. See [Batching](#batching-autobatch).
- `db.checkpoint()`: Triggers a passive WAL checkpoint (`PRAGMA wal_checkpoint(PASSIVE);`). It waits, up to `busy_timeout`, for an open transaction or session to end; from the thread that holds the transaction it is `INVALID_INPUT`.
- `GkSqliteDb::close(&mut db)`: closes the calling thread's reader connection and, when this is the only remaining handle, runs the queued writes and stops the writer thread (`WRITER_DEAD` if it had panicked). Dropping the last handle does the same without the result. With a session open, it is rolled back and the writes behind it fail. Other threads' readers close when their threads exit.

---

## Known limitations

Small gaps that are noted rather than closed:

- A statement is sent to the writer when it names a `pragma_...` table of a setting, so a column, table or string of your own such as `pragma_value` does that too: `query_row_async` and `query_map_async` then refuse it (use `query_records_async`).
- `SELECT * FROM pragma_cache_size` waits behind another caller's transaction; `PRAGMA cache_size` does not.
- `SELECT` from `pragma_integrity_check` or `pragma_quick_check` checks the reader's databases, not the writer's temporary or attached ones. Use the `PRAGMA` form.
- Extra pragmas are applied after `journal_mode=WAL`, so an extra `page_size` has no effect.
- Dropping an async statement's or savepoint's future does not take its message back, and it does not count as awaiting it: from another thread, a later `commit` or rollback can overtake it.
- The writer checks for a temporary or attached schema with a query of its own, which an authorizer or trace hook on the writer sees. An authorizer that refuses it only costs speed.
- Statements sent without awaiting the answer to the `BEGIN` before them (`execute_async("BEGIN")`, then writes) run on their own when that `BEGIN` fails, with `TIMEOUT` behind another transaction for one: as on a connection whose `BEGIN` failed. Await the `BEGIN`, or use `transaction_async`.
- `busy_handler` changes the connections, not how long queued work waits behind a transaction: use `busy_timeout`, or `PRAGMA busy_timeout=...`, which sets both.
- `backup` of a database that is not in WAL mode (`:memory:`, a rollback journal) starts over whenever the writer commits, so under steady writes it may not end.
- `backup` and `serialize` refuse the `temp` schema: each connection has its own.
- Inside your own `BEGIN`, a batch that ends it and begins another (`execute_batch("COMMIT; BEGIN; ...")`) and then has SQLite roll the new one back returns the error, but your thread is not marked as having lost a transaction: what it sends next commits on its own, as on a plain connection.
- A write with `RETURNING` through `query_*` whose returned value cannot be read (text that is not UTF-8) returns that error, although the write was made.

## Benchmarks

All figures are `--release`, WAL and `synchronous=NORMAL` on both sides, the same 64 MB cache and 256 MB mmap on every connection. They show the shape, not guarantees: run them on your own hardware.

### Current figures: Ryzen 5 4600G desktop (2026-12-30)

Testing rig:
- **CPU:** AMD Ryzen 5 4600G, 6 cores / 12 threads (boost up to about 4.3 GHz), 8 MiB L3.
- **Memory:** 38 GiB.
- **Storage:** NVMe SSD, ext4. The benchmark's temporary databases are under `/tmp`, on that disk, not tmpfs.
- **OS and toolchain:** Linux Mint 22.3, kernel 7.0.0-56-generic, rustc 1.100.0.
- **Setup:** WAL and `synchronous=NORMAL` on both sides. The 1-minute load average was 1.6 to 3.0 during the runs, so this is not a quiet machine. Each benchmark was run once: within a run, the benchmark takes the median of 3 for reads and writes, while its mixed rows are a single 3-second measurement. Ratios are that run's own, so they compare the two sides under the same load.

#### This crate vs plain `rusqlite`

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`. The rusqlite baseline is the usual lock-free pattern, one connection per thread; neither side takes a lock. Ratio is this crate divided by rusqlite (above 1.0 means this crate is faster).

| Scenario | This crate | rusqlite | Ratio |
|---|---:|---:|---:|
| Point reads, 1 thread | 308k reads/s | 315k | 0.98x |
| Point reads, 4 threads | 909k | 1.62M | 0.56x |
| Point reads, 8 threads | 1.82M | 2.11M | 0.86x |
| Writes, 1 client, every insert committed and acknowledged | 69.2k txn/s | 71.3k | 0.97x |
| Writes, 4 clients, each acknowledged (rusqlite connections busy-wait for the write lock) | 68.6k txn/s | 45.5k | **1.51x** |
| Writes, 8 clients, each acknowledged (as above) | 76.8k txn/s | 39.9k | **1.92x** |
| Mixed, 1 writer + 1 reader: reads / writes | 101k / 57.7k | 117k / 59.0k | 0.86x / 0.98x |
| Mixed, 1 writer + 4 readers: reads / writes | 276k / 46.8k | 371k / 49.4k | **0.75x** / 0.95x |
| Mixed, 3 writers + 4 readers: reads / writes | 326k / 51.7k | 357k / 29.8k | 0.91x / **1.73x** |

What this says, on this machine:
- **Concurrent acknowledged writers win:** 1.51x with 4 clients, 1.92x with 8, and 1.73x for three writers beside four readers. The writer commits what queued up together; rusqlite's connections wait for one another in SQLite's busy handler.
- **One writing client matches plain rusqlite** (0.97x): with the writer idle, a plain `execute` runs on the calling thread.
- **Three writers beside four readers are ahead on writes** (1.73x) in this run and slightly behind on reads (0.91x). See [RUSQLITE_PARITY.md](RUSQLITE_PARITY.md#where-the-code-misses-the-goals-today).
- **Reads are behind with four threads** (0.56x alone, 0.75x beside one busy writer), close with one (0.98x) and eight (0.86x). They are listed as goal misses in RUSQLITE_PARITY.md and have not been investigated.
- Batching 1000 inserts per explicit transaction in rusqlite reaches about 1.61M inserts/s in this run, but those inserts are not individually acknowledged: it is a ceiling, not a like-for-like comparison. Use `execute_many` or `transaction` for that pattern here.

#### Spinning off

The last section of the same benchmark runs the writing scenarios with spinning on (the default), with `GkSpinOptions::OFF`, and with rusqlite, beside the CPU cores each kept busy on average (process CPU time over wall time). Ratio is spinning off divided by rusqlite.

| Scenario | Spinning on | cores | Spinning off | cores | rusqlite | cores | Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| Writes, 1 client | 42.9k txn/s | 0.5 | 65.7k | 0.7 | 70.4k | 0.7 | 0.93x |
| Writes, 4 clients | 66.0k txn/s | 1.3 | 58.7k | 1.1 | 41.2k | 0.5 | 1.42x |
| Writes, 8 clients | 77.1k txn/s | 1.2 | 74.9k | 1.2 | 45.0k | 0.9 | 1.67x |
| Mixed, 1 writer + 1 reader: reads / writes | 105k / 58.1k | 1.7 | 112k / 56.5k | 1.7 | 113k / 59.5k | 1.6 | 0.99x / 0.95x |
| Mixed, 1 writer + 4 readers: reads / writes | 283k / 46.6k | 3.4 | 285k / 46.2k | 3.5 | 381k / 49.5k | 3.4 | 0.75x / 0.93x |
| Mixed, 3 writers + 4 readers: reads / writes | 330k / 51.5k | 3.8 | 299k / 44.6k | 3.7 | 324k / 38.6k | 3.3 | 0.92x / 1.15x |

Spinning off costs concurrent writers here (8 clients: 74.9k against 77.1k txn/s; three writers beside four readers: 44.6k against 51.5k) and saves little CPU; the single one-client spinning-on figure (42.9k) is well below the main table's 69.2k for the same scenario, showing the noise of a single run. This section runs right after the first one, so the figures of the two do not compare with each other.

#### Reads through a pool

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_read_pool -- --ignored --nocapture`: point reads through a `GkReadPool` of 4 threads (`query_row_on`), beside reads on the calling thread and plain rusqlite. "Pipelined" clients keep 32 reads in flight.

| Clients | Pooled, one at a time | This thread | rusqlite | Pooled, pipelined |
|---|---:|---:|---:|---:|
| 1 | 121k reads/s | 309k | 327k | 541k |
| 4 | 312k | 1.23M | 1.32M | 637k |
| 8 | 450k | 1.85M | 1.96M | 568k |

A read handed to a pool pays two thread hand-offs: it is for keeping a thread free, not for speed. Pipelined, the pool's 4 threads serve about 0.54M to 0.64M reads/s.

### Earlier figures: Ryzen 5 7520U laptop (2026-12-11)

Testing rig:
- **CPU:** AMD Ryzen 5 7520U (Zen 2), 4 cores / 8 threads, up to 4.39 GHz, 4 MiB L3; `performance` governor.
- **Memory:** 13 GiB.
- **Storage:** WD PC SN740 NVMe SSD, ext4. The benchmark's temporary databases are under `/tmp`, on that disk, not tmpfs.
- **OS and toolchain:** Linux Mint 22.3, kernel 7.0.0-44, rustc 1.100.0.
- **Setup:** a laptop with an editor (VS Code) open; the 1-minute load average was 3 to 5 during the runs, so this is not a quiet machine. Each benchmark was run 3 times, alternating with the previous commit's build, and every figure is the median of the 3 runs. Within a run, the benchmark already takes the median of 3 for reads and writes; its mixed rows are a single 3-second measurement. Ratios are the median of each run's own ratio, so they compare the two sides under the same load.

#### This crate vs plain `rusqlite`

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`. The rusqlite baseline is the usual lock-free pattern, one connection per thread; neither side takes a lock. Ratio is this crate divided by rusqlite (above 1.0 means this crate is faster).

| Scenario | This crate | rusqlite | Ratio |
|---|---:|---:|---:|
| Point reads, 1 thread | 270k reads/s | 285k | 0.95x |
| Point reads, 4 threads | 1.06M | 1.25M | 0.83x |
| Point reads, 8 threads | 1.94M | 1.92M | 1.00x |
| Writes, 1 client, every insert committed and acknowledged | 63.1k txn/s | 64.6k | 0.97x |
| Writes, 4 clients, each acknowledged (rusqlite connections busy-wait for the write lock) | 58.6k txn/s | 50.1k | **1.17x** |
| Writes, 8 clients, each acknowledged (as above) | 62.2k txn/s | 46.5k | **1.54x** |
| Mixed, 1 writer + 1 reader: reads / writes | 88.4k / 53.3k | 93.3k / 54.9k | 0.97x / 0.97x |
| Mixed, 1 writer + 4 readers: reads / writes | 282k / 44.7k | 392k / 44.8k | **0.70x** / 0.97x |
| Mixed, 3 writers + 4 readers: reads / writes | 385k / 35.8k | 250k / 39.6k | **1.54x** / **0.91x** |

What this says, on this machine:
- **Concurrent acknowledged writers win:** 1.17x with 4 clients and 1.54x with 8. The writer commits what queued up together; rusqlite's connections wait for one another in SQLite's busy handler. The 4-client figure is the least steady (1.17x to 1.54x across runs).
- **One writing client matches plain rusqlite** (0.97x): with the writer idle, a plain `execute` runs on the calling thread.
- **Three writers beside four readers are behind on writes** (0.91x; 0.74x to 1.01x across six runs of this and the previous commit) while their reads are well ahead (1.54x). See [RUSQLITE_PARITY.md](RUSQLITE_PARITY.md#where-the-code-misses-the-goals-today).
- **Reads are behind with four threads** (0.83x alone, 0.70x beside one busy writer), and match with one or eight. Both are listed as goal misses in RUSQLITE_PARITY.md and have not been investigated.
- Batching 1000 inserts per explicit transaction in rusqlite reaches about 1.48M inserts/s, but those inserts are not individually acknowledged: it is a ceiling, not a like-for-like comparison. Use `execute_many` or `transaction` for that pattern here.

#### Spinning off

The last section of the same benchmark runs the writing scenarios with spinning on (the default), with `GkSpinOptions::OFF`, and with rusqlite, beside the CPU cores each kept busy on average (process CPU time over wall time). Ratio is spinning off divided by rusqlite.

| Scenario | Spinning on | cores | Spinning off | cores | rusqlite | cores | Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| Writes, 1 client | 48.1k txn/s | 0.6 | 46.4k | 0.6 | 51.6k | 0.5 | 1.01x |
| Writes, 4 clients | 54.0k txn/s | 1.1 | 43.7k | 0.8 | 35.9k | 0.7 | 0.96x |
| Writes, 8 clients | 62.1k txn/s | 1.2 | 47.9k | 0.9 | 38.7k | 0.7 | 1.24x |
| Mixed, 1 writer + 1 reader: reads / writes | 89.3k / 50.4k | 1.6 | 124k / 47.0k | 1.5 | 153k / 45.6k | 1.5 | 0.94x / 0.96x |
| Mixed, 1 writer + 4 readers: reads / writes | 322k / 42.2k | 3.1 | 376k / 40.8k | 3.1 | 532k / 41.4k | 3.1 | 0.70x / 0.98x |
| Mixed, 3 writers + 4 readers: reads / writes | 388k / 39.7k | 3.3 | 360k / 34.3k | 3.2 | 262k / 42.3k | 3.1 | 1.38x / 0.80x |

Spinning off costs concurrent writers here (8 clients: 47.9k against 62.1k txn/s) and saves about a quarter of a core; it changes little for one client. This section runs right after the first one, so the figures of the two do not compare with each other.

#### Reads through a pool

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_read_pool -- --ignored --nocapture`: point reads through a `GkReadPool` of 4 threads (`query_row_on`), beside reads on the calling thread and plain rusqlite. "Pipelined" clients keep 32 reads in flight.

| Clients | Pooled, one at a time | This thread | rusqlite | Pooled, pipelined |
|---|---:|---:|---:|---:|
| 1 | 94.5k reads/s | 294k | 315k | 536k |
| 4 | 268k | 1.02M | 1.47M | 641k |
| 8 | 367k | 2.16M | 2.45M | 519k |

A read handed to a pool pays two thread hand-offs: it is for keeping a thread free, not for speed. Pipelined, the pool's 4 threads serve about 0.5M to 0.65M reads/s.

#### Write path

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_write_path -- --ignored --nocapture` (best of its runs, 1 client then 4 clients): 69.0k and 66.7k txn/s.

### Older measurements (before 2026-12-11)

These were measured before the changes of 2026-12-11 (writes that lose a shared commit run again, transactions take the write lock at once, the writer queue grows instead of making a sender wait) and on machines not rerun since. They do not compare with the figures above.

Measured with `--release` on one laptop (Apple M3, 8 logical CPUs, macOS) with only an editor open, each figure the median of 3 full runs (6 for the comparison with rusqlite), WAL and `synchronous=NORMAL` on both sides, the same 64 MB cache and 256 MB mmap on every connection, readers and writers alike. They show the shape, not guarantees: run them on your own hardware.

#### Apple M3 laptop: this crate vs plain `rusqlite`

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`. The rusqlite baseline is the usual lock-free pattern, one connection per thread; neither side of the comparison takes a lock. Ratio is this crate divided by rusqlite (above 1.0 means this crate is faster).

| Scenario | This crate | rusqlite | Ratio |
|---|---:|---:|---:|
| Point reads, 1 thread | 684k reads/s | 701k | 0.98x |
| Point reads, 4 threads | 3.02M | 2.97M | 1.02x |
| Point reads, 8 threads | 1.42M | 1.43M | 0.99x |
| Writes, 1 client, every insert committed and acknowledged | 160k txn/s | 164k | 0.98x |
| Writes, 4 clients, each acknowledged (rusqlite connections busy-wait for the write lock) | 154k txn/s | 83k | **1.86x** |
| Writes, 8 clients, each acknowledged (as above) | 159k txn/s | 59k | **2.69x** |
| Mixed, 1 writer + 4 readers: reads | 762k reads/s | 791k | 0.96x |
| Mixed, 1 writer + 4 readers: writes | 44k writes/s | 46k | 0.96x |
| Mixed, 1 writer + 1 reader: reads / writes | 199k / 126k | 206k / 130k | 0.97x / 0.97x |
| Mixed, 3 writers + 4 readers: reads | 862k reads/s | 838k | 1.03x |
| Mixed, 3 writers + 4 readers: writes | 48k writes/s | 44k | **1.09x** |

What this says:
- **Writes from one thread match plain rusqlite** (0.96x to 0.98x, alone or with readers busy): while the writer thread sleeps with nothing to do, a plain `execute` runs on the calling thread, as rusqlite does, instead of travelling to the writer thread and back. Before that, those two hand-offs cost 0.82x alone and 0.59x with four readers, where the readers kept every performance core busy and each hand-off waited for the scheduler.
- **Concurrent writers are faster** (1.86x with 4 clients, 2.7x with 8, 1.09x with three writers and four readers busy): the writer thread group-commits whatever queued up while it was busy, and callers never fight over the SQLite write lock. In rusqlite, the writer connections wait for one another's lock in SQLite's busy handler, which sleeps. This crate's throughput stays flat as clients are added (154k to 159k txn/s); rusqlite's falls and varies (single runs with 8 clients ranged from 49k to 76k).
- **Reads match plain rusqlite** (within about 4%), alone and beside busy writers: routing and classification cost almost nothing, and you get that without managing connections. Four readers beside one busy writer vary most from run to run on both sides (this crate 701k to 774k reads/s, rusqlite 638k to 855k).
- Batching 1000 inserts per explicit transaction in rusqlite reaches about 3.0M inserts/s, but those inserts are not individually acknowledged; it is a ceiling, not a like-for-like comparison. Use `execute_many` or `transaction` for that pattern here.

#### Apple M3 laptop: spinning off

The last section of the same benchmark runs the writing scenarios with spinning on (the default), with `GkSpinOptions::OFF`, and with rusqlite, beside the CPU cores each kept busy on average (process CPU time over wall time, from `getrusage`). Same laptop and settings as above, medians of 6 full runs. Ratio is spinning off divided by rusqlite.

| Scenario | Spinning on | cores | Spinning off | cores | rusqlite | cores | Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| Writes, 1 client | 162k txn/s | 0.9 | 162k | 0.9 | 165k | 0.9 | 0.98x |
| Writes, 4 clients | 154k txn/s | 1.8 | 152k | **1.2** | 82k | 0.6 | **1.87x** |
| Writes, 8 clients | 159k txn/s | 1.3 | 160k | 1.2 | 59k | 0.4 | **2.69x** |
| Mixed, 1 writer + 1 reader: reads / writes | 191k / 124k | 1.8 | 194k / 124k | 1.8 | 196k / 130k | 1.8 | 0.99x / 0.96x |
| Mixed, 1 writer + 4 readers: reads / writes | 760k / 43k | 3.5 | 670k / 43k | 3.5 | 671k / 47k | 3.6 | 1.00x / 0.92x |
| Mixed, 3 writers + 4 readers: reads / writes | 866k / 47k | 3.9 | 885k / 44k | 3.8 | 783k / 43k | 3.6 | 1.13x / 1.02x |

What this says, on this Mac:
- **Turning spinning off costs little here.** Apple's settings already keep it short (a 5 µs writer window, one caller awake at a time), and a lone writing thread runs its writes itself without waiting at all. Write throughput with spinning off stays within 1% of spinning on, except three writers beside four readers (7% fewer writes).
- **It saves CPU where writers wait on the writer thread:** four writing threads use 1.2 cores instead of 1.8 for the same throughput. In the mixed runs the busy readers dominate the CPU on every side.
- **Group commit keeps its lead without spinning:** 1.87x and 2.69x rusqlite with 4 and 8 clients, using twice to three times rusqlite's CPU, which spends most of its time asleep in SQLite's busy handler.
- The 4-reader read figures vary by more than the difference between the columns (single runs of this crate ranged from 586k to 820k reads/s, spinning on or off).
- On Linux waking a thread costs far more (see [Linux VM](#linux-vm), where waiting awake took one writing client from 31k to 231k txn/s before writes could run on the calling thread), so spinning off likely costs much more there: measure it before turning it off.

#### Apple M3 laptop: write path

`cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_write_path -- --ignored --nocapture` (1 client, then 4 clients): about 163k and 159k txn/s.

#### Linux VM

On Linux a sleeping thread takes longer to wake, so waiting awake matters more. In a Linux VM on the same laptop (8 CPUs, database on tmpfs), one client writing back to back went from 31k to 231k txn/s, and statements inside a session or a SQL transaction from 36k to 700k/s. Measure on your own hardware.

#### Linux desktop, Ryzen 5 4600G: this crate vs plain `rusqlite`

The same benchmark, `cargo test --release -p adaptif-gatotkaca-sqlite-tests --test sqlite_bench_vs_rusqlite -- --ignored --nocapture`, on a second machine. The figures above are from the Mac and do not compare with these.

Testing rig:
- **CPU:** AMD Ryzen 5 4600G, 6 cores / 12 threads (boost up to about 4.3 GHz), 8 MiB L3.
- **Memory:** 38 GB.
- **Storage:** NVMe SSD, ext4. The benchmark's temporary databases are under `/tmp`, which is on that disk, not tmpfs.
- **OS and toolchain:** Linux Mint 22.3, kernel 7.0.0-44, rustc 1.100.0, `--release`.
- **Setup:** WAL and `synchronous=NORMAL` on both sides. A desktop with an editor and a browser open. Each run started on a quiet machine, and a run during which a compiler was seen would have been discarded (none was).
- **Figures:** each is the median of 3 full runs. Within a run, the benchmark already takes the median of 3 for reads and writes; its mixed rows are a single 3-second measurement.

| Scenario | This crate | rusqlite | Ratio |
|---|---:|---:|---:|
| Point reads, 1 thread | 310k reads/s | 327k | 0.95x |
| Point reads, 4 threads | 1.58M | 1.67M | 0.95x |
| Point reads, 8 threads | 2.34M | 2.34M | 1.00x |
| Writes, 1 client, every insert committed and acknowledged | 68.7k txn/s | 70.0k | 0.98x |
| Writes, 4 clients, each acknowledged | 64.8k txn/s | 53.8k | **1.20x** |
| Writes, 8 clients, each acknowledged | 76.9k txn/s | 50.7k | **1.52x** |
| Mixed, 1 writer + 1 reader: reads / writes | 107k / 56.9k | 119k / 59.0k | 0.90x / 0.96x |
| Mixed, 1 writer + 4 readers: reads / writes | 295k / 47.4k | 407k / 48.9k | **0.72x** / 0.97x |
| Mixed, 3 writers + 4 readers: reads / writes | 334k / 50.9k | 318k / 41.1k | 1.05x / **1.24x** |

The spinning section of the same runs (spinning on, `GkSpinOptions::OFF`, rusqlite), with the CPU cores each kept busy:

| Scenario | Spinning on | cores | Spinning off | cores | rusqlite | cores | Ratio (off / rusqlite) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Writes, 1 client | 69.1k txn/s | 0.7 | 67.9k | 0.7 | 70.2k | 0.7 | 0.97x |
| Writes, 4 clients | 69.4k txn/s | 1.2 | 60.3k | 1.1 | 55.3k | 0.7 | 1.09x |
| Writes, 8 clients | 76.5k txn/s | 1.2 | 75.3k | 1.1 | 50.5k | 0.8 | 1.49x |
| Mixed, 1 writer + 1 reader: reads / writes | 105k / 56.3k | 1.6 | 106k / 57.0k | 1.7 | 117k / 59.6k | 1.6 | 0.91x / 0.96x |
| Mixed, 1 writer + 4 readers: reads / writes | 306k / 46.8k | 3.4 | 302k / 47.3k | 3.4 | 401k / 49.6k | 3.5 | 0.75x / 0.95x |
| Mixed, 3 writers + 4 readers: reads / writes | 390k / 45.3k | 3.7 | 300k / 43.9k | 3.7 | 337k / 39.3k | 3.2 | 0.89x / 1.12x |

What this says, on this machine:
- **Concurrent acknowledged writers win:** 1.20x with 4 clients, 1.52x with 8, 1.24x with three writers beside four readers. The writer commits what queued up together.
- **The 4-client figure is the least steady one:** one run of the three gave 41k txn/s (0.76x) where the others gave 65k and 68k. Why has not been investigated.
- **One writing client matches plain rusqlite** (0.98x).
- **Point reads match or are slightly behind:** 0.95x to 1.00x.
- **Four readers beside one busy writer are clearly behind (0.72x)**, in every run and with spinning on or off. Why has not been investigated.
- Spinning off changes little here and saves no CPU to speak of, so there is no case for turning it off.
- Per-row acknowledged inserts run at about 69k txn/s on both sides here, against about 160k on the Mac: plain rusqlite is just as slow, so the difference is the machine's.
- **Measure on an idle machine.** With another build compiling beside it, the mixed figures with three writers fell to a fifth in some runs, with CPU use falling with them.

## Tests and benchmarks

The tests and the benchmarks are in `tests/`, a crate of the workspace that is never published: what they need (a real thread pool) is no dependency of the library. `src/` holds no test but the examples in its documentation.

All tests of the public API but two are one binary, `sqlite_suite` (`tests/suite.rs`), so that they run beside each other and share one engine. A folder is a category, and a filter takes a folder or a file: `cargo test -p adaptif-gatotkaca-sqlite-tests --all-features parity::`.

| Folder | File | What |
|---|---|---|
| `fixtures/` | `folder.rs`, `databases.rs`, `engine.rs`, `waits.rs`, `child.rs` | what the tests share: folders in memory, a process of a test's own, a database of a test's own, the engine loaded once for the whole run (`shared`), waits with a deadline |
| `goals/` | `design_goals.rs` | the design goals: no `SQLITE_BUSY`, shared commits, no panic kills the writer |
| `parity/` | `connection.rs` | what a `rusqlite` program expects: connection statements, attached and temporary tables, parameters, rows |
| | `rusqlite_api.rs` | the mirrored `Connection` API: parameters, query and pragma helpers, state, settings on every connection, hooks, backup, blobs, serialization, guards |
| | `transactions.rs` | the same transaction code through plain `rusqlite` and through this crate, compared |
| `transactions/` | `shared_commit.rs` | a write that shares a commit is answered as on a connection of its own (a deferred foreign key); no transaction is held for a thread that has exited |
| | `guard_edges.rs` | guards in a thread-local destructor, a savepoint guard whose commit fails, a transaction sent by hand, `mode=rwc` URIs, `defer_foreign_keys` in a shared commit |
| | `failed_statements.rs` | a failed statement whose kept rows break a deferred key is not committed, nor blamed on another caller; a removed function beside a variadic one; a read-only `execute` from a row callback |
| | `rollback_and_functions.rs` | a `ROLLBACK` of the writer's own that is refused or interrupted leaves no transaction behind; functions registered again or removed answer alike on every connection |
| | `release_and_journal.rs` | reads beside rolled-back transactions on a rollback journal; a closure or async savepoint whose `RELEASE` fails keeps nothing; pragma helpers refuse what is no name |
| | `reader_and_release.rs` | a rollback-journal reader never writes and opens within `busy_timeout`; a `RELEASE` sent by hand in a session undoes nothing; removing a function that never was |
| `writer/` | `queue.rs`, `reply.rs` | the writer-queue and reply-oneshot modules |
| | `faults.rs` | a connection hook that leaves a transaction open; a `ROLLBACK` of the writer's own refused or cancelled; `execute` on a thread whose reader cannot open |
| | `callbacks_and_shutdown.rs` | writes and `last_insert_rowid` from a row callback; a caller waiting when the writer is shut down is told `WRITER_DEAD` |
| | `wal_frames.rs` | `join_wal_writes`: a commit cut at every byte is whole or gone; what was answered is there after the process is killed; another connection writes in between |
| | `exit_and_open.rs` | writes and `BEGIN` from a thread-local destructor, URIs spelt with escapes, functions registered for two encodings |
| `api/` | `features.rs` | writer channel, pragmas, connection hook, writer thread options, async API, session and batch regressions |
| | `routing.rs` | the routing/consistency invariants |
| | `pragma.rs` | the pragma module |
| | `edges.rs` | a cancelling progress handler loses no acknowledged write; function encodings; attached databases; a backup onto the database itself; the writer stack floor |
| | `settled.rs` | a read in a transaction lost for being idle; sequence tokens; readers tried at `open`; reader memory across `close`; row callbacks without WAL; a `RELEASE` with nothing open; functions for two encodings |
| | `background_errors.rs` | failures no call was waiting for: the next call returns them, before it runs; their cause is their source |
| | `surface.rs` | compile test: every public path of this crate (including `FastU64Map`, and `GkArc` from `adaptif-gatotkaca-arc`) still resolves |
| `pool/` | `pooled_reads.rs` | reads through a `GkReadPool` over a `GkThreadPool` |
| `unit/` | a file for each file of `src/` | target `sqlite_unit`: what is private, such as the queue's senders, the registrations and the slots of threads. It is the library compiled from its sources with these tests in it (`tests/unit_suite.rs`). `writing/stand_in.rs` puts a stand-in without SQLite behind the queue and the futures, for errors and interleavings (`just miri-stand-in`) |
| `process/` | `relative_path.rs` | target `sqlite_relative_path`: a relative path names one file wherever the process goes (alone in its binary: it changes the process's directory) |
| | `param_scratch.rs` | target `sqlite_param_scratch`: the per-thread connection of `GkToSql` / `from_to_sql` goes away with its thread (alone: it measures the memory of the process) |
| | `error_allocations.rs` | target `sqlite_error_allocations`: what an error allocates, made and returned by a future, and that a call that works makes none; a panic's message reaches the caller (alone: it counts in the process's allocator) |

The benchmarks are ignored tests, each a target of its own: `cargo test --release -p adaptif-gatotkaca-sqlite-tests --test <target> -- --ignored --nocapture`.

| Target | File | What |
|---|---|---|
| `sqlite_bench_vs_rusqlite` | `tests/bench/vs_rusqlite.rs` | this crate vs plain rusqlite: reads, writes from 1, 4 and 8 clients, mixed load with one or three writers |
| `sqlite_bench_write_path` | `tests/bench/write_path.rs` | write-path measurement |
| `sqlite_bench_read_pool` | `tests/bench/read_pool.rs` | reads through a `GkReadPool` (`query_row_on`), one at a time and pipelined, beside reads on the calling thread and plain rusqlite |

Run all of it with `just verify`: the full gate, which also runs the format check, clippy and the shell lint (see the `Justfile`); `just verify-quick` is the same with the tests of `just test-quick`. `just test` runs the tests alone, `just test-quick` all but the two that take 10 s each (all features only), and `just test-watch <filter>` those a filter selects. A bare `cargo test` runs only the examples in the documentation; `cargo test --workspace` runs all. On Linux the tests' databases are in memory (`/dev/shm`); `TMPDIR=/tmp just test` runs them on the disk.

`scripts/standalone-check.sh` copies this repo alone to a scratch directory (no sibling, no `../adaptif-gatotkaca`) and checks it there:

- It scans the copy for stray references to the main repo (an allow-list is in the script), and asserts through `cargo metadata` (read with `jq`) that no `adaptif-gatotkaca-*` package comes from outside the closure.
- It checks the library alone, with no features and with all: in a build with the tests, their dependencies' features would hide one missing from the library's manifest.
- It then runs `cargo fmt --check`, `cargo build --all-targets`, `cargo clippy --all-targets -- -D warnings` and `cargo test`, for the whole workspace; with `STANDALONE_CHECK_ONLY=1`, `cargo check --workspace --all-targets` instead.
- The copy is made under `STANDALONE_TMP` (default `$HOME/standalone-check-scratch`; not below a directory that holds the main repo). Its path is printed; it is removed on success and kept on failure or with `--keep`.
- `Cargo.lock` is git-ignored, so the standalone build resolves fresh dependency versions from crates.io.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

`src/helpers/foldhash/` is an altered copy of part of [foldhash](https://github.com/orlp/foldhash), copyright (c) 2024 Orson Peters, under the [Zlib license](src/helpers/foldhash/LICENSE). `src/helpers/memchr/` is one of [memchr](https://github.com/BurntSushi/memchr), copyright (c) 2015 Andrew Gallant, under its [MIT license](src/helpers/memchr/LICENSE). `src/helpers/simdutf8/` is one of [simdutf8](https://github.com/rusticstuff/simdutf8), by Hans Kratz, under its [MIT license](src/helpers/simdutf8/LICENSE).

Copyright (c) 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
