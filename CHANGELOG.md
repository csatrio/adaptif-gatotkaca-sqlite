# Changelog

## Unreleased

The crate now has one thread of its own, the writer, fed by a `GkTreiberChannel`; reads run on the caller's thread, and the async API needs no runtime. Replies use the oneshot of `adaptif-gatotkaca-utils` 0.18.1.

### Breaking
- The reader thread pool is gone: `GkReaderPool`, `GkReaderPoolConfig`, `GkReaderPoolError`, the `pool` module, and `GkReaderPool`'s `GkTreiberMpmc` queue.
- So are the pluggable executors: `GkReaderExecutor`, `GkReadJob`, `GkInlineExecutor`, `GkReadMode`, `GkSqliteConfig::read_mode`, the builder's `read_mode` and `reader_pool`, `GkTokioExecutor` and the `tokio` feature, and `GkSqliteErrorEnum::ReaderUnavailable`.
- `read` and the read-only `*_async` calls run on the calling thread before they return, as `GkReadMode::Inline` (the default) did. Their closures no longer need `Send + 'static`. To keep a long read off an async runtime's threads, wrap it in the runtime's blocking call.
- `GkChannelKind`, `GkSqliteConfig::writer_channel`, the builder's `writer_channel`, `GkWriterQueueConfig::kind` / `with_kind` and the `kind()` methods of `GkWriterTx` / `GkWriterRx` are gone: there is one writer channel.
- The `treiber-channel` feature is gone, so the crate has no Cargo features. A manifest that names it must drop it.
- `GkThreadOptions::on_start` / `on_stop` take the closure itself instead of an `Arc` of it, and `thread_options::GkThreadHook` is gone.
- `GkSqliteMsg::TransactionClosure` carries a `GkTransactionBody` (build it with `GkTransactionBody::new`) instead of a boxed closure.
- The `executor` module is now `thread_options`; `GkThreadOptions` is still exported from the crate root.
- `GkSqliteFuture::wait` is gone: the future is driven by `poll` only. Use the synchronous method to block.
- Polling a `GkSqliteFuture` that already completed from a read panics, as std's `Ready` does.
- `GkSqliteConfig::read_timeout`, the builder's `read_timeout`, `GkSqliteCommitCounter::wait_for`, `get_last_token` and `set_last_token` are gone. The writer publishes the commit before it replies, so an acknowledged write was always visible already and the wait never ran for one.
- Plain `query_*` calls no longer see the uncommitted writes of a session that the same thread wrote to. Before, they waited `read_timeout` and then read through the writer connection. Use `session_query_*`.
- `queue::TREIBER_DISCONNECT_POLL` is gone: nothing polls.
- `reply::GkReplyReceiver::is_ready` is gone. Use `try_take`.
- Reading `TEXT` that is not valid UTF-8 through `query_records` / `query_records_async` is an error. Before, it silently returned an empty string.

### Changed
- No trait objects, except in the signature of `std::error::Error::source`: stored closures and the writer queue's thread-local senders are held as a pointer with functions compiled for the concrete type.
- The reply channel is the library's oneshot. Writer-protocol replies take their node from a per-thread `GkTreiberPool`.
- Dropping the last `GkWriterTx` wakes the receiver at once. An idle writer no longer wakes every 25 ms.
- Writer batches no longer wait on a timer: a batch is committed when the queue is drained. In non-autocommit mode it is also committed before any message that is not a write or a transaction closure, and a full or 5 ms old batch is still committed while writes keep coming.
- Writes queued behind a session that is rolled back for being idle now run (unless they waited longer than `busy_timeout`). Before, they all failed with `Timeout`.

### Fixed
- When SQLite rolled a whole batch back (`OR ROLLBACK`, `RAISE(ROLLBACK)`, a full disk), later writes of that batch ran outside a transaction, were committed, and were still reported as failed.
- The same inside a session: later session statements were committed on their own. The session now ends.
- `INSERT ... RETURNING` and other writes sent through `query_*` while a session was open ran inside the session's transaction, so its rollback undid them after they had been reported as done. They now wait for the session, like `execute`. A session's own statements must use the `session_*` methods.
- A queued session whose `BEGIN` failed after an idle-session rollback was reported as `WriterDead` instead of the SQLite error.

### Removed
- The `crossbeam-channel` feature, the `crossbeam-channel` dependency (also the dev-dependency), the `crossbeam_channel` re-export and `GkChannelKind::Crossbeam` are gone. Code that enabled the feature must drop it. The crossbeam code paths in `queue.rs` are removed, and the benchmarks lose their crossbeam comparisons (the `std-threads-pool` strategy and the crossbeam rows of `test_reply`).
- The Python tests (`tests/python`), the dev-only pyo3 shim (`tests/pyshim`) and `scripts/build-pyshim.sh` are gone. `scripts/standalone-check.sh` no longer builds the shim or runs the Python runner, and it reads the `cargo metadata` output with `jq` instead of a Python script. The `.gitignore` entries for Python and the shim were removed with them.

## 0.2.0 - pluggable writer channel, reader pool, pragmas, async API

### Breaking
- The writer queue is the gatotkaca Treiber channel by default. `crossbeam_channel` is no longer a hard dependency or an unconditional re-export: enable the `crossbeam-channel` feature for `GkChannelKind::Crossbeam` and the `crossbeam_channel` re-export.
- `GkSqliteMsg` replies are `GkReplySender<..>` (a crate-owned lock-free oneshot, `reply::reply_channel`) instead of crossbeam senders; `GkSqliteDb::writer_sender()` returns `GkWriterTx<GkSqliteMsg>`; `GkSqliteWriterHandle::new` takes a `GkWriterQueueConfig`, `GkConnectionOptions` and `GkThreadOptions`.
- `GkSqliteWriteCommand` / `GkSqliteReadCommand` carry `GkSqlText` instead of `Arc<str>`.
- `GkSqliteReader::with_connection` takes `&GkConnectionOptions` instead of a path-and-timeout pair.
- `GkSqliteErrorEnum` has a new variant `ReaderUnavailable`.
- `GkSqliteConfig` gained fields (`writer_channel`, `writer_pragmas`, `reader_pragmas`, `on_connection_open`, `read_mode`, `writer_thread`); build it with `GkSqliteConfig::builder()` or `..Default::default()`.

### Added
- `config`: `GkSqliteConfig::builder()` with validation, presets `throughput()` / `durable()` / `low_memory()`, `GkConnectionHook` (`on_connection_open`).
- `pragma`: `GkSqlitePragmas` with typed, validated writer and reader pragmas and a validated `extra` escape hatch. Defaults equal the previous hard-coded values.
- `queue`: `GkWriterQueueConfig`, `GkChannelKind`, `GkWriterTx` / `GkWriterRx` over the Treiber channel (thread-local senders, FIFO per producer) or crossbeam.
- `reply`: lock-free single-use reply channel (one allocation; sender drop is reported as `WriterDead`).
- `executor` / `pool`: `GkReaderExecutor`, `GkInlineExecutor`, `GkThreadOptions`, and the lock-free `GkReaderPool` on `GkTreiberMpmc` (stuck-worker rescue, lane fallback).
- `async_api`: `GkSqliteFuture`, `read`, `execute_async`, `query_row_async`, `query_map_async`, `query_records_async`; `GkSqlText` for allocation-free constant SQL.
- Feature `tokio`: `GkTokioExecutor` (`spawn_blocking`).
- Tests: `sqlite_features`, `sqlite_pragma`, `sqlite_reply`, `sqlite_queue`, `sqlite_pool`; benchmarks `sqlite_bench_read_path` and `sqlite_bench_vs_rusqlite` (results in the README).

### Fixed
- Non-autocommit mode: the 5 ms `max_age` flush was skipped while the queue stayed non-empty (a peeked message bypassed the age check); acknowledgements now arrive within about `max_age` again.
- Dropping or closing a database with an open session no longer hangs: `CTL_SHUTDOWN` rolls the session back and stops the writer.
- Writes queued behind a session are answered when the watchdog rolls it back, and when `BEGIN IMMEDIATE` fails while draining them; before, their callers blocked.
- `GkSqliteWriterHandle::shutdown` no longer joins its own thread when the last handle is dropped on the writer thread.
- `reply::GkReplyReceiver::wait_timeout` delivers a value that arrives as the deadline passes instead of reporting a timeout.
- Documented: `transaction` closures must not call back into the same database (the nested call waits on the writer thread and deadlocks).

### Changed (performance)
- A single `Execute` no longer runs `SAVEPOINT`/`RELEASE` around itself (multi-statement commands keep them); `RETURNING` is detected from the statement's column count instead of scanning the SQL, and its row count is the number of returned rows. Edge case: a single statement using `OR FAIL` (or a trigger `RAISE(FAIL)`) that fails part-way now keeps its partial changes inside the open transaction.
- Replies no longer allocate a crossbeam channel per call.
- The built-in reader pool takes jobs from a shared chain as soon as a worker is idle (`GkReaderPoolConfig::rescue_after` defaults to zero); medium-sized reads from one caller now spread over the workers (200-row range reads, 1 caller: 50k -> about 145k reads/s). A non-zero `rescue_after` keeps the pure blocked-worker rescue.
- Write path on the development machine (`sqlite_bench_write_path`): 90.7k -> about 110k txn/s with one client, 140k -> about 157k with four.

## 0.1.0 - extracted from adaptif-gatotkaca @ 4f1fa1762dc54a87132424e0c6072ff8f1c7512b

Moved out of `crates/gatotkaca-sqlite` of the `adaptif-gatotkaca` repository together with its tests, docs and tooling (history of the moved paths kept).

### Breaking (renames)
- Package `gatotkaca-sqlite` -> `adaptif-gatotkaca-sqlite`; library `gatotkaca_sqlite` -> `adaptif_gatotkaca_sqlite`.

### Breaking (type renames)
- Every type defined in this crate carries the `Gk` prefix: `SqliteDb` -> `GkSqliteDb`, `SqliteConfig` -> `GkSqliteConfig`, `SqliteReader` -> `GkSqliteReader`, `SqliteErrorEnum` -> `GkSqliteErrorEnum` (variant names unchanged), `SqliteError` -> `GkSqliteError`, `SqliteValue`, `SqliteParams`, `SqliteWriteOutcome`, `SqliteCommitCounter`, `SqliteRowRecord`, `SqliteWriteCommand`, `SqliteReadCommand`, `SqliteMsg`, `SqliteWriterHandle`, `SavepointAction` and `CompactStr` likewise. `FastU64Map` / `SqliteFastU64Map` come from `adaptif-gatotkaca-utils` and keep their names.

### Changed
- `adaptif-gatotkaca-support` is no longer a dependency: `FastU64Map` / `SqliteFastU64Map` come from `adaptif-gatotkaca-utils` (the local `fast_hashmap` module and its test were removed); `adaptif-gatotkaca-eventfd` was added as a dependency. Public re-exports are unchanged.
- Python tests no longer need the main repo: a dev-only pyo3 shim (`tests/pyshim`, its own manifest with `pyo3`; not a dependency of the root crate, built by `scripts/build-pyshim.sh`) exposes the engine, and the `sqlite` / `aio_sqlite` / `tortoise_sqlite` Python layer is ported to `tests/python/sqlite`. The concurrency test uses a plain-HTTP stdlib server (`tests/python/http_server.py`); all TLS, Tokio-pool and core-pinning logic was removed from the tests.
