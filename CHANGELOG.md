# Changelog

## 0.9.0 - std types and errors, fewer dependencies, the system's SQLite

### Changed (breaking)
- `adaptif-gatotkaca-utils` 0.20.0, which removed its `crossbeam-utils` dependency and root `crossbeam_utils` re-export. `crossbeam-utils` is no longer a dependency of this crate, and the `crossbeam_utils` re-export is gone. Use `adaptif_gatotkaca_sqlite::Backoff` (re-exported from `adaptif-gatotkaca-utils`, in its helper module) instead of `adaptif_gatotkaca_sqlite::crossbeam_utils::Backoff`.
- `compact_str` and `smallvec` are no longer dependencies, and the `smallvec` and `counter::CompactString` re-exports are gone. `GkCompactStr` is gone: write `String`. `GkSqliteValue::Blob` holds a `Vec<u8>`, `GkSqliteParams` its values in a `Vec<GkSqliteValue>` (the tuple field is public), `GkSqliteRowRecord::values` is a `Vec<GkSqliteValue>`. `GkSqliteMsg` is 96 bytes (was 248).
- `GkSqlText`, `GkSqlString` and their traits `GkSqlSource` and `GkSharedSql` are gone: SQL text is a `std::borrow::Cow<'static, str>`. A call that passes a `&'static str` or a `String` stays as it was; write `Cow::Borrowed(sql)` for `GkSqlText::Static(sql)`, and `Cow::Owned(sql.to_owned())` for `GkSqlText::from_copy(sql)` and `GkSqlText::shared(sql)`.
- `GkSqliteWriteCommand::TransactionStatements` is `ExecuteMany { sql, rows }`: the SQL once, and the parameters of each run. For different statements in one transaction, use `transaction`.
- Names of parameters are not copied: `gk_named_params!` allocates nothing for one. `GkSqliteParams::named` takes each as a `&'static str` or a `String`; make a shorter-lived `&str` a `String`.

- Every function and method of the public API is a method of a trait in the new `contracts` module. Add `use adaptif_gatotkaca_sqlite::contracts::*;` where you call them: names and arguments are the same. What differs beyond the import:
  - Free functions became methods: `gk_params_from_iter(iter)` is `iter.into_gk_params()`, `queue::writer_queue(&config)` is `config.writer_queue()`, `reply::reply_channel()` is `GkReplySender::channel()`, `query_row(&conn, ..)` and `query_map(&conn, ..)` are `GkSqliteReader::query_row(&conn, ..)` and `::query_map`, and those of `router` are methods of `str` (`sql.is_readonly_statement(&conn)`, `sql.is_explicit_transaction_sql()`, ...).
  - `GkParam`, `GkParams`, `GkDbAsyncRead` and `GkOptionalExtension` moved to `contracts`; their names at the crate's root still work.
  - Methods that were `const fn` (`GkSqlitePragmas::with_*`, `GkMemoryBudget::new`, the errors' `code` and `message`, the pragma keywords' `as_str`) can no longer be called in a constant: a trait cannot have them. Build those values with their public fields.
  - `GkReadPool::with_pool` takes an executor that is `'static`, which reading through it needed already.
  - `queue::sweep_thread_senders` and `setup::GkConnectionSetup` are no longer public: only the crate had a use for them.
- Every public type and trait is in `contracts`, and at the crate's root; there is no other path. The modules `async_api`, `caller`, `config`, `counter`, `error`, `pragma`, `queue`, `read_pool`, `reader`, `reply`, `router`, `rows`, `setup`, `sqltext`, `thread_options`, `u64map` and `writer` are private now: write `adaptif_gatotkaca_sqlite::GkPragmaError`, not `adaptif_gatotkaca_sqlite::pragma::GkPragmaError`. A name used from the root (`GkSqliteDb`, `GkSqliteConfig`, ...) stays as it was.
- The features `csvtab`, `serde_json`, `preupdate_hook` and `session` are gone, and with `preupdate_hook` the method and trait of that name (`GkPreupdateHook`): they brought in `csv`, `serde_json` and `bindgen`, and with them the `memchr` crate. `modern-full` no longer turns the first two on. An application that needs one turns it on in a `rusqlite` dependency of its own (README, "rusqlite's API").
- The features that only passed rusqlite's on are gone: `array`, `chrono`, `column_decltype`, `column_metadata`, `jiff`, `modern_sqlite`, `pointer`, `series`, `time`, `unlock_notify`, `url`, `uuid`, `vtab` and `wal`. Turn one on in a `rusqlite` dependency of your own. With every feature on, the crate and all it depends on are 13 packages.
- `bundled` is a feature, on by default: with `default-features = false` the system's SQLite is linked. Foreign keys are enforced with it too: the crate turns them on for each connection, unless the pragmas turn them off. rusqlite's own default features are off, except `cache`.
- Every method and future returns `std::io::Result`. `GkSqliteErrorEnum` and `GkPanicError` are gone; `error_code()`, of the new trait `GkErrorInfo`, tells which error a `std::io::Error` is:
  - write `Err(e) if e.error_code() == GkSqliteErrorCode::TIMEOUT` for `Err(GkSqliteErrorEnum::Timeout)`, and `e.sqlite_error()` for the `rusqlite::Error` that was in `SqliteError(e)`. The panics are codes too (`PANIC_TRANSACTION_BODY`, ...).
  - a code is an `i32`: SQLite's own extended one, or one of the crate's, which are negative. `GkErrorCode::code` returns `i32` (it was `u8`), and `GkPragmaError`, `GkReplyError` and `GkQueueError` have numbers of the same table.
  - a closure that is given a connection returns `Result<T, GkSqliteError>`, a wrapper of `std::io::Error`, so that `?` takes rusqlite's errors and std's. In your own functions that return `std::io::Result`, rusqlite's calls need `.map_err(GkSqliteError::from)?`.
  - the error type of `query_row_and_then` and `query_and_then` needs `From<std::io::Error>`.
  - an error of SQLite's prints as rusqlite prints it, with no `SQLite error: ` before it.
- A future whose call was lost to a panic the writer caught ends in `PANIC_WRITER`, as the synchronous call does; it said `WRITER_DEAD`. `GkReplyError::PANICKED` is new.
- A column name that is not UTF-8 is `COLUMN_NAME_NOT_UTF8`, and a call refused because the writer cannot roll back `ROLLBACK_REFUSED`; they were a `rusqlite::Error`.
- Text from SQLite that is not UTF-8, read as a `GkSqliteValue`, is `FromSqlError::Utf8Error`, as for a `String`; it was `Other`.
- The crate logs nothing any more, and `log` is no longer a dependency. A failure that no call was waiting for is returned by the next call, which does not run (README, "Background errors"); `db.background_errors()` (`GkDatabase`) has them all.
- An extra pragma SQLite does not know is `UNKNOWN_PRAGMA`, with its name; it was `InvalidInput`. A database file whose size cannot be read fails `open` (`FILE_UNREADABLE`); it was a warning.
- `finish` of a guard with `DropBehavior::Commit` returns the error of a commit that is refused. It answered `Ok`, as rusqlite's does, with the writes lost.
- After a `commit` that failed, a guard with `DropBehavior::Commit` no longer commits as it drops.
- `GkReplyError` has `code()`, as the other errors do.

### Changed
- `PANIC_TRANSACTION_BODY`, `PANIC_CONNECTION_CLOSURE`, `PANIC_CONNECTION_HOOK`, `PANIC_REGISTRATION`, `PANIC_POOLED_READ` and `PANIC_WRITER_START` have the panic's message as their cause.
- `foldhash` is no longer a direct dependency: the part the crate uses is in `src/helpers/foldhash/`, under its Zlib license, so the crate's license is `(MIT OR Apache-2.0) AND MIT AND Zlib`, with the next entry. It hashes as before. rusqlite still brings the `foldhash` crate in, through `hashlink`.
- `memchr` is no longer a dependency: the part the crate uses is in `src/helpers/memchr/`, under its MIT license. It finds what it found before. No feature brings the `memchr` crate in either.
- `simdutf8` is no longer a dependency: the part the crate uses is in `src/helpers/simdutf8/`, under its MIT license. It judges text as before, with one fix of the original that no release has yet: undefined behaviour in the address it prefetches (AVX2).
- The sources are in `src/`, in a folder for each part.

### Added
- `join_wal_writes` (`GkSqliteConfig` and its builder, off by default): each frame of the WAL is written with one call instead of two, about 5 % less time for a small write on a disk and 10 % in memory. `GkConnectionOptions` has the field too: one written out by hand needs it.

### Fixed
- Many threads that sent a `BEGIN` with `execute_async` while another caller held the writer, and exited, overflowed the writer's stack, which ends the process (some 1500 with the default stack, 100 with the smallest). Their transactions are rolled back one after the other.
- Two waiting closures whose captured values panic when dropped ended the process if the writer was shut down before it ran them. Each is dropped on its own, and its panic kept as `CLOSURE_DROP_PANICKED`, which was not kept for one either.
- Such a closure still in the queue as the writer stopped could leave the callers queued behind it waiting for ever. They are answered `WRITER_DEAD`.
- A write to a view with an `INSTEAD OF` trigger was refused (`cannot modify v because it is a view`): the thread's reader, a read-only connection, cannot prepare one, and its refusal was taken for the statement's. The writer decides.
- `open` accepted some databases in memory that SQLite gives to each connection apart: a URI with no name in a shared cache (`file:?mode=memory&cache=shared`), and the `memdb` name `/`. Writes went to one database and reads to another, empty one. It refuses them, as the others.
- Of a `vfs` given twice in a URI the first was looked at; SQLite takes the last. A `memdb` name that starts with `\` is shared, and is no longer refused.
- `remove_function` of a function registered for UTF-16 only removed it on the readers and not on the writer; SQLite removes the UTF-8 implementation and no other. Removing a function twice undid on a new reader what the first removal hides. The readers follow the writer.
- `PRAGMA name.synchronous = ..` and the other settings SQLite refuses in a transaction failed in `execute_batch` for an attached database whose name has a letter that is not ASCII, a `$` or a doubled quote.
- `no such savepoint` named the wrong one for a name that starts with `savepoint` (`savepoint_1` was `_1`), or has a `$`, a doubled quote or a letter that is not ASCII; for some of those the answer waited for another thread's transaction.
- A statement behind a vertical tab was not recognised, so that a `BEGIN` there was refused with `NOT_AUTOCOMMIT`.
- The WAL of a database opened through a symbolic link was not counted when its memory was sized.
- A read right after `open` could fail with `no such table` when `on_connection_open` had given the writer a temporary table or an attached database: `open` returned before the writer had noted it.
- A write from a thread-local destructor, after a `BEGIN` there that was answered with an error, was refused with `TRANSACTION_ABORTED` when other threads kept the writer busy. It runs, as it did when they did not.
- A panic in a caller's wait for a `transaction` or `writer_connection` closure ended the process. It unwinds like any other, once the writer is done with the closure.
- If the writer's state were ever missing when the writer thread takes it back, the thread panicked and died. It stops without a panic, and callers are told `WRITER_DEAD`.
- A guard with `DropBehavior::Commit` whose commit is refused when it drops lost its writes in silence. They are still rolled back, and the thread's next call says so.
- A dropped savepoint that could not be undone left its writes in the transaction, to be committed with it. The `commit` rolls back and says so.

## 0.8.0 - the thread pool is no longer a dependency

### Changed (breaking)
- The crate no longer depends on `adaptif-gatotkaca-threadpool`, only on `adaptif-gatotkaca-threadpool-interface` (the `BlockingExecutor` trait) and `adaptif-gatotkaca-arc` (`GkArc`, `GkCount`, `Intrusive`, re-exported as before).
- `GkThreadPool` is no longer re-exported. Depend on `adaptif-gatotkaca-threadpool` (0.5 or later) to use it.
- `GkReadPool` runs on an executor the application passes to `with_pool`. It has no default type parameter any more.
- Removed: `GkReadPool::new`, `with_options`, `threads` and `builder`, and `GkReadPoolBuilder`, `GkOwnThreads`, `GkGivenPool`. README, "Reads through a pool", shows the thread pool settings `new` used.
- Dropping a `GkReadPool` no longer waits for any threads.
- The published package no longer holds the tests.

## 0.7.0 - correctness fixes: lost transactions, lost writes, rusqlite parity

### Fixed
- A read whose text this thread had already run as a read, on another database or before its table moved, failed with `no such table` when the table is one only the writer has (a temporary table, an attached database): the remembered answer sent it to the reader, with no look at whether the reader has the table. It now goes to the writer, as the same text does the first time. A table dropped and made again as a temporary or attached one is found from the second read on (README, "Attached databases and temporary tables").
- A transaction guard's loss to `idle_transaction_timeout` was acknowledged by a savepoint guard inside it, so that the owner was never told and its next writes were committed on their own:
  - a savepoint guard dropped (or ended) inside a lost transaction no longer sends the `ROLLBACK` that says the loss is known of; only the guard the transaction belongs to does;
  - `savepoint()` of a guard whose transaction was lost is `TransactionAborted`, instead of beginning a new transaction and committing in it;
  - `finish()` of a lost transaction that was to commit (`DropBehavior::Commit`) is `TransactionAborted`, not `Ok`; so is `commit()` of a savepoint guard that held the lost transaction itself.
- One thread's writes sent from a thread-local destructor, after the crate's own thread-locals were gone, arrived in another order: each got a sender of its own. They now share one sender of the queue and keep the order sent. (Such a send is still not ordered after what the thread sent before its exit began.)
- `open("file:")`, and any other URI that names no file, is refused as the empty path is: SQLite gives each connection a temporary database of its own. With the default `Wal` it was refused by accident, as `JournalModeRefused`; with a rollback journal it opened, and reads saw an empty database.
- `blob_read` of a table or column made after this thread's reader last looked at the schema failed with `no such table` every time, until some statement ran on the reader.
- `query_row` of a write that returns no row (`QueryReturnedNoRows`, with the row written, as with rusqlite) left `last_committed` behind the commit.
- An async transaction rolled back for being idle answers `TransactionAborted` until it is ended, and its `rollback()` is `Ok` whenever it comes: it was `InvalidInput` once a statement had been told of the loss. `session_execute` and the other `session_*` calls of a lost session say `TransactionAborted` until `end_session`, likewise.
- `execute("BEGIN; INSERT ...")`, and any `execute` of a `BEGIN` that does not say `IMMEDIATE` or `EXCLUSIVE` with something after it, began the transaction and dropped the rest without a word. It is `MultipleStatement`, as rusqlite's is, with nothing begun; a word SQLite does not take after `BEGIN` (`BEGIN WORK`) is its syntax error instead of a transaction.
- `execute` of an `EXPLAIN` of a write (`EXPLAIN INSERT ...`) returned `Ok` with the number of lines of the plan as the rows written. It is `ExecuteReturnedResults`, as rusqlite's is.
- `SELECT * FROM pragma_optimize` (the table-valued form of a PRAGMA that does something) ran on a reader and failed with `attempt to write a readonly database`. It runs on the writer.
- A `BEGIN` (or a `SAVEPOINT`, or a batch that leaves a transaction open) sent without waiting for its answer by a thread that exited before the writer ran it held the writer until `idle_transaction_timeout`: every other thread's writes were `Timeout` for 15 s by default, and for ever with `None`. It is rolled back at once, as the transaction of a thread that exits after its `BEGIN` ran.
- A write that leaves a deferred foreign key broken was answered `Ok` and kept when a write queued behind it, by any caller, mended the key before their shared commit; alone, and with rusqlite, it fails. It now gets a commit of its own as soon as it leaves the key broken, and its error; the writes that shared the batch run again, each alone, as after a lost commit.
- A database opened by a relative path was opened again, by that relative path, by each thread at its first read: after the process changed its directory, a new thread read another file of the same name there (while its writes went to the real one), or failed with `unable to open database file`. The path is made absolute once, in `open`, also the file of a relative `file:` URI.
- A write from a thread-local destructor whose text the thread had to ask its reader about (an `INSERT`, say) was refused with `Panic(THREAD_EXITING)` and not written. The writer is asked instead. A `BEGIN` sent from there held the writer until `idle_transaction_timeout`: it is refused (see below).
- `open` took a URI that gives each connection a database of its own when it was spelt with `%XX` escapes (`file:%3Amemory%3A`, `file:x?mode=%6Demory`, `file:x?vfs=%6Demdb`) or repeated a parameter (`cache=shared&cache=private`): the writer and every reader then had a database each. The URI is read as SQLite reads it, and refused.
- A query the writer answers (inside the thread's own transaction, a session, or a write with `RETURNING`) on a table with a column name that is not UTF-8 (a file written by another program) panicked inside rusqlite on the writer thread: the writer caught it, but the caller lost its whole transaction to `Panic(WRITER)`. It is `InvalidColumnName` for that call alone.
- `last_insert_rowid()` and `changes()` did not count a write made from a row callback, and answered 0 when asked inside one.
- A write through `execute`, `execute_batch` or `execute_async` whose text the thread had not run before failed when the thread's reader could not be asked about it: from a row callback, with `a read callback must not read from the database again` (the same write worked once its text was remembered). The writer takes such a statement.
- A caller waiting behind a transaction when the writer is shut down (`CTL_SHUTDOWN`) could be told `Panic(WRITER)`, "caught a panic and goes on", by a writer that had stopped. It is `WriterDead`.
- A `progress_handler` that cancels (returns `true`) could cancel the `BEGIN`, `SAVEPOINT`, `COMMIT` or `ROLLBACK` the writer wraps writes in, which left the writer's connection in a transaction nobody held: writes answered `Ok` after that were never committed, and an `execute_many` or `execute_batch` answered with an error could keep part of its rows. The handler is no longer asked during the writer's own control statements (it is during the application's statements, as before), and a `BEGIN` of the writer's that fails is rolled back before anything else runs.
- A savepoint guard on its own (`db.savepoint()`) whose `commit()` failed at the `COMMIT` (a deferred foreign key) left its transaction open after the guard was gone: the thread's next writes were answered `Ok` inside a transaction that could never commit, and other threads timed out. The transaction is rolled back, as rusqlite's savepoint is; `finish()` with `DropBehavior::Commit` is then `Ok`, as rusqlite's.
- A transaction whose thread cannot be followed (it exited before its `BEGIN` ran, sends it from a thread-local destructor, or sent it by hand through `writer_sender()` without ever using the database) is rolled back at once, and its `BEGIN` answered `InvalidInput`, so that what the caller writes next is known to stand on its own.
- `PRAGMA defer_foreign_keys = ON` in one caller's write deferred the foreign keys of the writes that shared its commit. A write that names the pragma gets a transaction of its own.
- A `file:` URI with `mode=rw` or `mode=rwc` opened, and then every read failed with `access mode not allowed`: the readers, which only read, now ask for `mode=ro`.
- A relative `file:` URI that names one of SQLite's own VFSes (`vfs=unix`), or has `%00` in its name, is made absolute like any other; one whose leading `/` is written `%2F` is absolute already.
- `serialize` of a database attached on the writer is made on the writer. `blob_read` and `backup` of one, which run a closure of the calling thread on its reader, say so (`InvalidInput`) instead of `no such table`.
- `backup` onto the database's own file is refused (`InvalidInput`): the copy overwrote the file under the writer, and every write after it was lost.
- An `on_connection_open` hook that left a transaction open on the writer was accepted: every write was then answered `Ok` inside that transaction and never committed. `open` fails with `InvalidInput`, as a reader's hook already did at the reader's first use.
- When a `ROLLBACK` of the writer's own could not be made (refused by an authorizer, cancelled by a progress handler set on the connection itself through `apply_to_connections`), the writer went on with its connection in a transaction nobody held, and the writes answered `Ok` after that were lost. The writer now tries the rollback again before anything runs, and until it works answers every write with that error.
- `execute`, `execute_batch` and `execute_async` on a thread whose reader cannot be opened or set up (an `on_connection_open` hook that fails for readers) failed with the reader's error; `execute_many` of the same statement worked. The writer takes the statement. (A statement that returns rows still asks the reader.)
- An `interrupt()` that landed on the writer's own `ROLLBACK` cancelled it, with the same lost writes as above: the rollback is made again.
- A statement that failed and of which SQLite kept a part (`INSERT OR FAIL` of several rows, `RAISE(FAIL)`) whose kept rows broke a deferred foreign key: the rows stayed in the shared transaction, and were committed when a write queued behind it mended the key, or failed the next caller's valid write with `FOREIGN KEY constraint failed`. The statement is answered that error itself and nothing of it is kept, as with rusqlite; the writes that shared the batch run again.
- After `create f/0`, `create f/-1`, `remove f/0`, a reader that came to the removal without the registration it replaced answered `f()` with the variadic one, where the writer and rusqlite say `wrong number of arguments`.
- A `transaction` closure run inside the thread's own transaction that returned `Ok`, and whose savepoint could then not be released (refused by an authorizer, interrupted), was answered with that error and its rows kept: the thread's `COMMIT` committed them. They are rolled back, as a rusqlite `Savepoint` that cannot commit is. The same for an async savepoint guard whose `commit()` fails. (A `RELEASE` sent by hand, through `session_savepoint` or as SQL, is a plain one.)
- On a database with a rollback journal in a file (`journal_mode` `DELETE`, `TRUNCATE` or `PERSIST`), a read beside transactions that were rolled back could fail at once with `attempt to write a readonly database` (`SQLITE_READONLY_ROLLBACK`): a read-only connection takes the journal of the next transaction for a crashed writer's. The readers of such a database are opened able to write and kept from it by `query_only` (set again after the application's own pragmas, hook and registrations have run on the connection), so that they look again and wait, as rusqlite's connection does.
- `pragma_query`, `pragma_update` and the other pragma helpers given something that is no name (`"table_info(t)"`, `"cache size"`) answered `Ok` and did nothing. It is rusqlite's `Invalid pragma` error.
- A read through a transaction guard (or any `query_*` call of the thread) after the transaction was rolled back for being idle was answered from the committed data, without the thread's own writes and without a word; only the next write said `TransactionAborted`. The read says it too, until the thread ends or begins a transaction.
- A sequence token handed out inside a transaction that was rolled back was handed out again to a later write. Tokens are handed out once; `last_committed()` moves past those of a rolled-back transaction, which are settled though not committed.
- `open` did not try the readers' configuration: a reader pragma SQLite refuses, or an `on_connection_open` hook that fails for readers, showed at the first read of every thread. The calling thread's reader is opened by `open`, which fails with its error.
- `close` of the only handle forgot the calling thread's own reader memory (`set_thread_reader_memory`).
- On a database without WAL, a write (or a closure, or a query the writer answers) from a row callback waited out `busy_timeout` and ended in `Timeout`: the writer's commit waits for the callback's own read. It is refused at once, with `InvalidInput` saying why.
- `RELEASE x` or `ROLLBACK TO x` from a thread that holds nothing waited behind another thread's transaction and ended in `Timeout`. It is `no such savepoint: x` at once, as `COMMIT` and `ROLLBACK` with nothing open already were.
- `execute` or `execute_batch` of a statement that only reads, sent from a row callback (where the thread's reader cannot be asked what the statement is), was taken for the thread's last write: `last_insert_rowid()` became another thread's rowid and `changes()` 0, and `execute("PRAGMA table_info(t)")` was `Ok`. It is answered as outside a callback.
- With rusqlite's `extra_check`, `execute` of a query with the wrong number of parameters said `ExecuteReturnedResults` on the writer; it says the parameter count, as on a reader.
- A function registered for two text encodings (`SQLITE_UTF8`, then `SQLITE_UTF16LE`) was the later one alone on the readers, which then answered with another implementation than the writer. Each encoding is listed for the readers, in the writer's order; a registration for `SQLITE_ANY` takes the place of all of them.

### Changed
- `execute` of a statement that only reads and returns rows (`SELECT`) is `ExecuteReturnedResults` on the writer too (inside a transaction, a session or an async transaction), as it already was on a reader, and as rusqlite's is. A write with `RETURNING`, and a `PRAGMA` that answers with a row, run as before.
- A `writer_thread` stack smaller than 128 KiB is refused by `validate` and `open` (`InvalidInput`): the writer overflowed a small one, which aborts the process.
- `execute` of a query that returns no row is `Ok` on the writer too (without rusqlite's `extra_check`), as on a reader and as rusqlite's; with a row it is `ExecuteReturnedResults`.
- `GkSqliteDb::path()` of a database opened by a relative path is the absolute path it was resolved to.
- As rusqlite's `Savepoint`: `finish()` of a savepoint guard whose transaction is gone (ended in SQL, or rolled back by SQLite) is `no such savepoint`, not `Ok`; and a savepoint guard on its own that is dropped after its transaction was ended in SQL leaves a transaction begun since alone, instead of rolling it back.

## 0.6.0 - the read pool over the BlockingExecutor interface

### Breaking
- `adaptif-gatotkaca-threadpool` 0.4.0. `GkReadPool<E: BlockingExecutor = GkThreadPool>` is generic over that crate's `BlockingExecutor` interface (re-exported at the root), so reads can run on any blocking executor, such as an adapter over tokio's `spawn_blocking`. `GkThreadPool` stays the default, for `new` / `with_options` and for tests.
  - `GkReadPool::from_threadpool` is replaced by `GkReadPool::with_pool(impl BlockingExecutor)`, and `get_threadpool` returns `&E`, the executor as the interface's type (`&GkThreadPool` for the default). The interface has no shutdown call: dropping a pool given to `with_pool` begins the executor's own shutdown if it owns it, and no longer waits for the threads to exit. A pool the crate built (`new`, `with_options`, `builder().build()`) still waits.

### Added
- `GkReadPool::builder()` (`GkReadPoolBuilder`): `threads`, `queue_capacity`, `options`, `build`, or `with_pool(executor)` to read on the application's own executor, which takes the place of the three thread settings.

## 0.5.0 - design goals first: no SQLITE_BUSY, no writer death, async never blocks, rusqlite 0.44

### Breaking
- `rusqlite` 0.44 or later. Its new `ToSql` cannot be asked for the value it holds, so `GkParam` is no longer implemented for every `ToSql` type. Numbers, `bool`, text, bytes, `Option`, `rusqlite::types::Value` and references to them bind as before. Wrap any other type, including those of the `chrono`, `uuid`, `serde_json`, `time`, `url` and `jiff` features, in the new `GkToSql`, or implement `GkParam` for it. `GkSqliteValue::from_to_sql` takes any `ToSql` type as before, and a `rusqlite::blob::ZeroBlob` now converts to its bytes. `rusqlite`'s own breaking changes reach the caller too: for one, `ffi::Error::extended_code` is a `NonZero<i32>`. The re-export `adaptif_gatotkaca_sqlite::rusqlite`, and rusqlite's types in this crate's signatures, follow the `rusqlite` release in use (`>=0.44`, no ceiling): they are outside this crate's compatibility promise, and a new `rusqlite` release can change them without a new version of this crate.
- The design goals come first, rusqlite parity second (see `RUSQLITE_PARITY.md`):
  - No panic kills the writer thread. A panicking waker, a panic payload that panics when dropped, or a panic anywhere else on it used to; the writer now catches them and goes on (`GkPanicError::WRITER`).
  - No caller is handed `SQLITE_BUSY`: a wait that lasts longer than `busy_timeout` ends with `GkSqliteErrorEnum::Timeout`. `PRAGMA busy_timeout`, however it is written, sets that wait.
  - `transaction` closures, guards and `BEGIN` take the write lock at once (`IMMEDIATE`), also when `DEFERRED` is asked for.
  - `idle_transaction_timeout` is `Option<Duration>`, 15 s by default.
  - `GkTransaction` and `GkSavepoint` are the calling thread's own `BEGIN` and `SAVEPOINT`, not sessions: its other calls join them, errors are SQLite's, they are `!Send`, and `session_id()` is gone. `DropBehavior::Panic` leaves the transaction open.
  - After SQLite rolls a transaction back, the thread's next write runs on its own instead of returning `TransactionAborted`.
  - A write batched with one that lost the shared commit is no longer failed with it: it runs again, alone.
  - `writer_connection` puts nothing around its closure, and a transaction it leaves open is the calling thread's.
- `transaction` closures behave as code holding a rusqlite `Transaction` (see `RUSQLITE_PARITY.md`, new). `Ok` from the closure issues `COMMIT`, and its error is the call's: a closure that ended the transaction itself, or ignored that SQLite rolled it back, used to get `Ok` and now gets `cannot commit - no transaction is active`. What it committed, or ran afterwards, stays. Inside your own `BEGIN` it behaves as a `Savepoint`.
- A `transaction` closure has a transaction of its own also with `autocommit_mode` off: it no longer shares a commit with other callers' writes.
- `adaptif-gatotkaca-utils` 0.19.0, which removed `GkRefCounted`, `GkIntrinsicRefCounted` and `FastU64Map`. Shared ownership is now `GkArc<T>` from `adaptif-gatotkaca-threadpool` (re-exported at the root with `GkCount` and `Intrusive`) instead of `GkRefCounted<T>`: `GkSqliteDb::open`, `open_in_memory`, `writer_sender`, `GkSqliteCommitCounter::new`, `GkSqlString::new`, `GkColumnNames::new`, the hooks in `GkSqliteConfig` and `GkConnectionOptions`, `GkSqliteRowRecord::column_names` and `GkSqliteDb::close` name it. Its functions are associated, as `Arc`'s are: `GkArc::as_ptr(&h)`, `GkArc::into_raw(h)`, `GkArc::get_mut(&mut h)`. `GkRefCounted` and `GkIntrinsicRefCounted` are no longer exported.
- `FastU64Map` and `SqliteFastU64Map` are defined in this crate (`u64map.rs`), with the same identity hash, on the new `GkU64Hasher` / `GkBuildU64Hasher` instead of `nohash_hasher`: `into_inner` and `Deref` name the new hasher type.
- `GkReadPool` runs on `GkThreadPool` (from `adaptif-gatotkaca-threadpool` 0.3.1; re-exported at the root) instead of one `std::sync::mpsc::sync_channel` per thread: any free thread takes the next read, so a read no longer waits behind a long one on a thread that was picked in turn. Each thread that spawns reads gets its own lock-free lane of the thread pool, kept in a thread-local by the thread pool, so spawning threads share no write path. Threads are named `{prefix}-{n}` by the thread pool.
  - It has no bound of its own and no strategy for a full pool: `GkWhenFull` (`Wait`, `RunHere`), `try_spawn` and `spawn_waiting` are removed. `spawn_read` (from `GkDbAsyncRead`) is the one way in, and never waits: a read waits in the thread pool's queue for a free thread, never handed back or run on the calling thread. The second argument of `GkReadPool::new(threads, queue_capacity)` / `with_options(threads, queue_capacity, options)` is now the thread pool's `queue_capacity` (the room each spawning thread's queue starts with), not a bound per thread.
  - `GkDbAsyncRead::spawn_read` is now `spawn_read<R>(&self, read: impl FnOnce() -> R) -> impl Future<Output = Option<R>>`, on the pool's own join handle, and `GkReadJob` is gone. `read_on`, `query_row_on`, `query_map_on` and `query_records_on` return `impl Future` instead of `GkSqliteFuture`: not `Unpin`, and a poll after completion panics instead of returning `FUTURE_POLLED_AGAIN`.
  - `GkReadPool::from_threadpool` reads on a `GkThreadPool` the application already has; `GkReadPool::get_threadpool` hands out the pool for other work. Only the owner of a `GkThreadPool` (the handle `new` or `build` returned) shuts it down: given a clone, dropping the `GkReadPool` leaves the pool running; given the owner, it shuts it down. `GkReadPool::threads` counts the threads running at the moment.
  - `GkThreadOptions` has no `on_start` / `on_stop` hooks any more, only the name prefix and the stack size; `GkReadPool::with_options` takes the same two settings. The crate no longer calls application code on its own threads' start and stop, and keeps no thread index.

### Added
- `GkSqliteErrorEnum` converts from `GkPragmaError` (to `InvalidInput`), so `?` works on `GkSqlitePragmas::validate` in a function returning the crate's error.

### Changed
- The async API never blocks the thread, also when the writer is busy: a send to the writer queue no longer waits for room. `writer_queue_size` is the slab each producing thread starts with, not a bound: a thread with more messages queued grows by a chunk of the same size, and gives the chunks back at its first send or read once they are all taken (under steady load, after as many calls as it holds messages). Its writes stay in the order it sent them. Inside `gk_forbid_blocking` a burst of `*_async` writes used to panic once the queue was full; it is sent. A synchronous call still waits for its own answer.
- Inside a task wrapped by `adaptif_gatotkaca_utils::gk_forbid_blocking`, `GkReplyReceiver::wait` (when the value is not there yet) panics instead of blocking, as the utils' own blocking calls do. Nothing changes outside such a task.
- New builder option `committed_schema_only` (default off) for `table_exists` / `column_exists`. A new public field of `GkSqliteConfig`: a struct literal without `..Default::default()` must add it.
- `GkReadPool` threads look for their next read for a moment (20 µs, 5 µs on Apple) before they sleep: about 1.5x the reads/s of a single caller reading one row at a time on Linux.

### Fixed
- `DROP TRIGGER IF EXISTS` and `CREATE TRIGGER IF NOT EXISTS` could run on a read-only connection and fail with `attempt to write a readonly database`, for good on that thread. `CREATE`, `DROP` and `REINDEX` now always go to the writer.
- A thread that exited holding a transaction could keep the file's write lock for up to an hour when nothing was queued behind it, and a write waiting behind it got `Timeout`: the exit is now noticed within 10 ms.
- The writer's list of exited threads grew for as long as its queue never emptied.
- A read can no longer panic on finding this thread's map of readers already borrowed (only possible from a destructor that reads while the map changes; no such sequence is known): it is `InvalidInput`.
- A pooled read (`read_on` and the other `*_on` methods) whose closure panicked with a payload that panics when dropped answered `ReadNotRun` instead of `Panic`.
- An `on_connection_open` hook that panicked with a payload that panics when dropped could kill the writer as it started (the open failed with `WRITER_START`), or reach the caller's read; it is now the hook's own `Panic`.
- The `config()` of an in-memory database asked for `journal_mode=MEMORY`, so a file database opened with it had no WAL.
- `execute_batch` reported 0 changed rows (`GkSqliteWriteOutcome::rows`, `changes()`); `execute` of a statement that changes no row (DDL) could report another caller's count.
- A temporary table made with `execute_many`, and a `PRAGMA temp.*` setting, were read from the reader's own `temp`.
- `column_exists` ignored a temporary table hiding a table of the same name; `table_exists` / `column_exists` with no schema answered stale about attached databases.
- A panic in a closure on a connection said its writes were rolled back; it is now `GkPanicError::CONNECTION_CLOSURE`, which promises no rollback.
- `backup("temp", ..)` returned `Ok` with an empty copy; `backup` and `serialize` now refuse `temp`. `serialize` of an empty database failed with `out of memory`.
- `set_reader_memory` under an authorizer that denies pragmas returned `Ok` and then broke every read.
- A panicking destructor of a replaced registration could stop the writer.
- Writes that a thread had queued before it exited holding a transaction could run on their own, committed, while other threads kept the writer busy.
- Dropping the database could commit writes that waited behind a transaction, which should fail.
- A `writer_connection` closure ran, and committed on its own, for a thread whose transaction had been lost and not yet acknowledged. It is refused with `TransactionAborted`, as a write is.
- A closure's own `SAVEPOINT gk_sp` collided with the writer's, keeping writes of a closure that failed. The writer's is now `_gk_writer`.
- `execute_many` of a statement that changes no row reported an earlier write's count.
- `backup` of a WAL database never finished while writes went on: it copies one snapshot now.
- `serialize` and the schema lookups failed for, or answered stale about, a schema named with an SQL keyword.
- A batch refused with `TransactionAborted` could still change a flag setting of the writer connection.
- A thread writing only on the calling thread never freed its senders of dropped databases.
- `close` returned `Ok` after the writer thread had panicked.
- Inside `gk_forbid_blocking`: dropping a transaction guard could abort the process, a refused `begin_session` left the writer held, and a send refused by a full queue stopped writes from running on the calling thread for good.
- A function or hook whose captures read a database in their `Drop` aborted the process when a reader closed.
- `pragma_*` selects run as a batch first, and `temp.sqlite_schema`, were read from the reader.
- A temporary table made by `on_connection_open` for the writer alone could not be read.
- Concurrent `busy_timeout` calls could leave the queue's wait different from the connections'.
- Threads that read after `close` left their slots behind.
- The writer thread burnt a CPU for as long as a caller ran a statement on its own thread with another write queued behind it; it sleeps now.
- `SELECT` from a setting's `pragma_*` table (`pragma_cache_size`) reported the reader's value.
- A database attached, or a temporary table made, inside a `transaction` closure could not be used outside closures.
- A statement starting with a byte order mark was not recognised: a `PRAGMA` ran on a reader and changed nothing the writer saw.
- `SELECT` from `sqlite_temp_schema` or a `pragma_*` schema function returned nothing for temporary tables.
- A batch that read `journal_mode` before changing it failed with `database is locked`.
- A read callback of one database could not read another database on the same thread.
- A database attached through `writer_connection` or a query could not be read or written afterwards.
- `busy_timeout` set at run time did not change how long queued work waits behind a transaction.
- `transaction` and `writer_connection` aborted the process inside `gk_forbid_blocking`; they panic now. Dropping the last handle there no longer panics.
- Threads that only called `set_thread_reader_memory` left their slots behind, and a reader remembered every replaced registration while another kept failing.
- A thread's own memory budget (`set_thread_reader_memory`, or the database's reader budget) that SQLite would not apply no longer leaves the reader running on the database's settings: the reader is closed with the error, and the next read opens one and applies the budget again.
- A panic on the writer thread outside a transaction body no longer leaves callers waiting forever for writes, sessions or jobs it had taken: they get `WriterDead`.
- `GkSqliteConfig` rejects `locking_mode = EXCLUSIVE` in `reader_pragmas`, as it does in `writer_pragmas`: a reader holding the file lock made the first write fail with a disk I/O error.
- A long read-only statement (over 4 KiB, such as one with a large inlined `IN` list) is no longer kept in the per-thread routing cache, and the lowercase copy of a large SQL text made for the word search is freed after the search instead of kept for the thread's life.
- A `GkSqliteDb` taken out of its handle by value (possible now through `GkArc::try_unwrap` and `GkArc::into_inner`) makes pooled reads and `transaction_async` fail with `InvalidInput` instead of making a handle from a pointer to memory the database no longer lives in.

## 0.4.0 - rusqlite's Connection API, async guards and pooled reads, memory sized from the database

### Breaking
- Parameters are `GkParams`, as rusqlite's `Params`, instead of `Into<GkSqliteParams>`: tuples, arrays, slices and `Vec`s of any `ToSql` value (`GkParam`), `gk_params_from_iter`, the macros, or a `GkSqliteParams`. Every method that took parameters changes its bound. `gk_params!` and `gk_named_params!` now return a `rusqlite::Result<GkSqliteParams>`, which the methods take as it is. `execute_many` takes any iterator of `GkParams` (a `Vec<GkSqliteParams>` still works). rusqlite's `fallible_uint` feature is on, for `u64` and `usize` values.
- `GkSqliteMsg::BeginSession` has a `behavior` field and `GkSqliteMsg::Connection` is new.
- `GkSqliteMsg::ReadFallback` answers with a `GkSqliteRows` (its rows, and the write when the statement wrote) instead of a `Vec<GkSqliteRowRecord>`.
- `GkSqliteErrorEnum` has a new variant, `JournalModeRefused { kept, requested }`: a match on it must handle it.
- A journal mode SQLite refuses fails the open with that error instead of a warning in the log. An in-memory path other than `:memory:` (`file:..?mode=memory&cache=shared`, `file:/name?vfs=memdb`) with the default `writer_pragmas` (WAL) now fails: set `journal_mode` to `GkJournalMode::Memory` or `None`. `:memory:` asks for `Memory` by itself.
- `GkSqliteReader::with_connection` is gone (readers live in per-thread slots of a database now; use `read`). `GkSqliteWriterHandle::new` is crate-private.
- `GkSqliteMsg` has a new variant, `Internal(GkInternalMsg)`, for commands only the crate can build: a match on the message type must handle it. A `Control` with one of the crate's own command numbers is refused.
- `GkSqliteConfig` has a new public field, `autobatch`, and its fields are in a new order: a struct literal without `..Default::default()` must add it.
- `GkSqliteErrorEnum` has a new variant, `WriterSpawn(std::io::Error)`: the operating system would not start the writer thread. It was `InvalidInput`, with the cause only in the log.
- `GkSqliteMsg::SessionQuery` answers with a `GkSqliteRows`, as `ReadFallback` does.
- `GkSqliteErrorEnum` has a new variant, `ReadNotRun`: a read handed to a `GkDbAsyncRead` was dropped without being run.
- `pragma_update(.., "journal_mode", mode)` fails with `JournalModeRefused` when SQLite keeps another mode, as `open` does; rusqlite's returns `Ok`.
- `GkSqlitePragmas::apply` (and so `open`) refuses an extra pragma (`with_extra`) SQLite does not know, which SQLite ignores without an error: a misspelt name did nothing, unnoticed.

### Added
- rusqlite's `Connection` API on `GkSqliteDb` (README, "rusqlite's API"): `query_one`, `query_row_and_then`, `query_and_then`; `pragma_query_value`, `pragma_query`, `pragma`, `pragma_update`, `pragma_update_and_check`; `last_insert_rowid` and `changes` (per thread), `total_changes`, `is_autocommit`, `is_busy`, `is_readonly`, `db_name`, `table_exists`, `column_exists`, `get_interrupt_handle`, `cache_flush`, `release_memory`, `busy_timeout`, `busy_handler`, `set_prepared_statement_cache_capacity`, `flush_prepared_statement_cache`, `db_config`, `set_db_config`, `open_in_memory`.
- Behind cargo features that forward rusqlite's (`functions`, `window`, `collation`, `limits`, `load_extension`, `trace`, `hooks`, `preupdate_hook`, `backup`, `blob`, `serialize`, and the rest of rusqlite's, up to `modern-full`): functions, collations, limits, extensions, tracing, the progress handler and the authorizer on every connection; commit, rollback, update, WAL and pre-update hooks on the writer; `backup` and `restore`; `blob_read` and `blob_write`; `serialize`.
- `apply_to_connections`: applies a closure to every connection, the writer at once and each reader before its next use, at run time, as `on_connection_open` does at open. `writer_connection`: runs a closure on the writer outside any transaction but the caller's own.
- Transaction guards, as rusqlite's: `unchecked_transaction`, `transaction_with_behavior`, `savepoint` and `savepoint_with_name` return `GkTransaction` and `GkSavepoint`, with nested savepoints, `commit`, `rollback`, `finish` and the drop behavior. `begin_session_with_behavior` starts a session with `BEGIN DEFERRED`, `IMMEDIATE` or `EXCLUSIVE`.
- Spinning can be turned off: `GkSqliteConfig::spin` takes a `GkSpinOptions { writer, callers }` (`ON` by default, or `OFF`), and the builder has `spin`, `writer_spin` and `caller_spin`. With it off, the writer thread and blocked callers sleep at once instead of waiting awake a few microseconds. `GkReplyReceiver::wait_asleep` is the reply wait without the window awake.
- The rusqlite comparison has a last section with spinning on, off, and rusqlite, and the CPU cores each kept busy. `libc` is a dev-dependency on Unix for it (already in the tree through `tempfile`).
- `GkSqliteConfig::autobatch` (builder `autobatch`, run time `set_autobatch` and `is_autobatch`): off, every write and `transaction` closure has a transaction of its own, so no caller's failure, or `COMMIT` inside a closure, decides another's outcome, at the cost of a commit per write. README, "Batching".
- `apply_to_connections_keyed`: a registration that a later one of the same key replaces.
- Memory budgets: `GkMemoryBudget { mmap_size, cache_size_kib }` (presets `SMALL`, `IN_MEMORY`, `LARGE`), and `GkMemorySizing::{Auto, Fixed}`, set explicitly when opening with the builder's `memory`, `reader_memory` and `writer_memory` (config fields `reader_memory`, `writer_memory`), at run time with `set_memory`, `set_reader_memory` and `set_writer_memory`, and for one thread's reader with `set_thread_reader_memory`, which goes over the database's setting. README, "Memory: mmap and page cache".
- `GkJournalMode` is re-exported at the crate root.
- Reads through a pool: the `GkDbAsyncRead` trait (`spawn_read(&self, GkReadJob)`), and `read_on`, `query_row_on`, `query_map_on` and `query_records_on`, which hand the read to one and return its future, so an async runtime's worker threads run no SQLite and open no read connections. `GkReadPool` is the default: `std` threads with bounded queues, and `GkWhenFull::{Wait, RunHere}` for when they are full, or `try_spawn` to overflow elsewhere (`spawn_blocking`). README, "Reads through a pool".
- Async transaction guards: `transaction_async` and `transaction_async_with_behavior` give a `GkBeginFuture` of a `GkAsyncTransaction`, `Send + 'static`, with savepoints (`GkAsyncSavepoint`) and methods that return futures (`GkSqliteFuture`, `GkRowFuture`, `GkRowsFuture`). The `BEGIN` is sent at the first poll. Dropping any of them, or the begin future, at any point leaves no session holding the writer. README, "Transactions in async code".
- `GkSqliteFuture` is `#[must_use]` and `Debug`: a write whose future is dropped unawaited now warns.
- A session rolled back without its asking (idle longer than `idle_transaction_timeout`) answers its next call with `TransactionAborted`, not `InvalidInput("Invalid or expired session ID")`; a rollback of it succeeds.

### Changed
- The memory map and page cache are sized from the database by default (`GkMemorySizing::Auto`), on the writer and every reader, instead of 256 MB of mmap and 64 MB of cache per reader (and SQLite's 2 MB, no mmap, on the writer). With a file: the mmap is the file's size rounded up to a power of two of whole MB (at least 1 MB), the cache a quarter of it, at most `max_auto_cache_kib` (builder `max_auto_cache_kib`, 64 MB by default). With no file: 8 MB of mmap, 2 MB of cache. It is read when the database opens. `GkSqlitePragmas::reader_default()` no longer sets either; set them there, or use `GkMemoryBudget::LARGE`, to keep the old values.
- `GkSqliteConfig::low_memory()` gives the writer no mmap and a 2 MB page cache too, not only the readers. It sets them through `reader_memory` and `writer_memory` alone, no longer through `reader_pragmas` too, so `.reader_memory(GkMemorySizing::Auto)` on it works.
- Auto sizing: a new or empty file gets what a database with no file gets (8 MB of mmap, 2 MB of cache), not 1 MB and 256 KB; the `-wal` file counts in the size; a `file:` URI is read as SQLite reads it (`%XX` escapes, `//localhost`, a `#fragment`, `mode=memory` as a parameter); a file whose size cannot be read gets the no-file budget, with a warning. The sizes are set on the connections, not written into the config: `config()` returns what was asked for, and a database opened with it again is sized for its own file.
- `just check` runs clippy with no features, with all of them, and with each feature that gates code on its own; `just test` runs with all of them.
- `GkSqliteConfig` has a new public field, `spin`: a struct literal without `..Default::default()` must add it. `GkSqliteWriterHandle::new` takes the spin options as its last argument.

### Fixed
- A crate feature turns on the crate features its rusqlite feature turns on: `window` brings `functions`, `preupdate_hook` and `session` bring `hooks`, and so on, so `--features window` alone builds and has `create_window_function`. `modern-full` turns on every crate feature it covers, not only rusqlite's.
- The `log` dependency no longer sets `release_max_level_info`, which compiled `debug!` and `trace!` out of the release builds of every application using the crate.
- Reading a connection setting through the router (`PRAGMA cache_size`, `busy_timeout`, `query_only`, `temp_store`, ...) asks the writer, where `PRAGMA x = v` set it, instead of returning the reader's value. A PRAGMA that reads the database stays on a reader. `is_state_modifying_pragma` is true for such a read.
- `SELECT last_insert_rowid()`, `changes()` and `total_changes()` run on the writer; on a reader they returned 0.
- `EXPLAIN PRAGMA ...` goes to the writer: preparing it on a reader applied the PRAGMA to that reader.
- `table_exists` and `column_exists` see what the calling thread's open transaction created.
- `serialize` of a `:memory:` database holds a read lock while it copies: the pages are one buffer every connection shares, which the writer could change or move mid-copy.
- A `writer_connection` closure that commits the calling thread's transaction publishes the commit (`last_committed`). A connection setting (`apply_to_connections`, a function registration) that ends the transaction it runs in fails, and ends the lease or the batch it ended, instead of leaving a session to write in autocommit.
- After a transaction is aborted, a lone `ROLLBACK` through `execute_batch` acknowledges it with `Ok`, as through `execute`, instead of returning `TransactionAborted`.
- A `transaction` closure that ends its own transaction (`COMMIT`, `END`, `ROLLBACK`) while it holds no other caller's write is answered with its own result and its commit published, instead of failing as aborted. That is always the case in autocommit mode and with `autobatch` off.
- `last_insert_rowid` and `changes` count a write made through `query_*` (`INSERT ... RETURNING`), and a `transaction` closure reports its last statement's rows instead of 0.
- Leaks over long runs:
  - Dropping a database closes every thread's reader at once, not only the dropping thread's; the others kept their connection (and an in-memory database's memory) until their threads exited.
  - A thread's per-database state (reader, last write) is freed with the database, and the writer forgets a thread that exited: a transaction it still held is rolled back at once instead of at `idle_transaction_timeout`, and a loss it never acknowledged no longer stays in the writer's list for good.
  - A run-time registration (`busy_timeout`, `set_limit`, a function or collation registered again or removed, `flush_prepared_statement_cache`, ...) replaces the earlier one of its kind instead of adding to a list every new reader replayed; the replaced one is freed once no reader is reading the list. Registrations reach the readers in the order the writer applied them.
  - A thread frees its writer-queue slab (about 261 KiB) of a database that dropped at its next send or read, instead of when it next made a sender or exited.
- A journal mode SQLite refuses (WAL on an in-memory database, on a network filesystem, ...) fails the open with `JournalModeRefused`, whose message says why and what to set, instead of a warning only a logger showed.
- Found by the review of the above, fixed before release:
  - A registration that replaced an earlier one of its key moved to the end of the list, so a new reader applied it after the registrations that used it (a query of a re-registered function failed on every read of that thread). A replacement now takes the place of the one it replaces, and a reader that failed part-way resumes without applying any registration twice.
  - Freeing a replaced registration derived its pointer from a shared reference: undefined behaviour under Miri's aliasing models. The raw pointer is kept instead.
  - A thread's slot could be closed while the thread used its reader: through a `Control` message any caller can build, and in a race between `clear_thread_readers` and a database dropping. A slot is now held busy while in use, and a close that comes meanwhile is finished by the thread; the crate's own commands travel in a message only it can build.
  - If the writer could not be asked to close the slots, they were closed while it might still unlink them: it is now stopped first.
  - Writes a thread queued before it exited with its transaction lost could commit on their own after the rollback; they are refused.
  - `changes` after a `transaction` closure, or a `query_*` statement judged a write, reported the connection's last change, possibly another caller's; it is 0 when the caller changed nothing.
  - A connection setting that left a transaction open left the writer stuck in it; it is rolled back and the call fails.
  - A `vfs=memdb` path whose name does not start with `/` gives each connection a database of its own, and is refused like a private in-memory URI.
  - `PRAGMA table_info` and the other schema pragmas about a temporary table or attached database ran on a reader and returned nothing: they go to the writer once it has such a schema.
  - `SELECT "changes"()`, `` `changes`() ``, `[last_insert_rowid]()` and a call with a comment before `(` ran on a reader and returned 0.
  - Closed slots of dropped databases leave a thread's map at its next use of any database, not only when it makes a new slot.
- `GkSqliteConfig::validate` refuses writer pragmas the router cannot work with: `locking_mode = EXCLUSIVE` (it locks out every reader) and `query_only = true`.
- A panic while the writer thread starts (in its `on_start` hook, for one) fails `open` with `Panic(GkPanicError::WRITER_START)`, not `WriterDead`.
- A run-time registration (`apply_to_connections`, a function) that panics on a reader is `Panic(GkPanicError::REGISTRATION)`, not `CONNECTION_HOOK`.
- A read-only `execute_batch` of `SELECT last_insert_rowid()` (or `changes()`, `total_changes()`) ran on a reader and left its answer cached, so that the same `query_row` afterwards ran there too and returned 0.
- A session (`unchecked_transaction`, `begin_session`) waiting for the writer started before writes its thread had queued earlier (`execute_async`), and did not see them; what waits for the writer now runs in arrival order.
- A query in a session that writes (`INSERT ... RETURNING`) counts for `last_insert_rowid` and `changes`.
- A failed batch `COMMIT` (a deferred foreign key, a full disk) gives every write SQLite's message, not only its code.
- `table_exists` and `column_exists` with `Some("main")` or `Some("temp")` report a failure to refresh the reader's schema instead of answering from a stale one.
- Registrations replaced while readers kept walking the list, one overlapping the next, were never freed (the reclaim waited for a moment with no reader at all): it now waits only for the readers that may stand on them (two epochs).
- A thread's first send to a queue that was closing could keep its sender, and its slab, until another queue closed.

## 0.3.0 - one writer thread, no locks or async runtime, faster writes

The crate now has one thread of its own, the writer, fed by a `GkTreiberChannel`; reads run on the caller's thread, and the async API needs no runtime. Replies use the oneshot of `adaptif-gatotkaca-utils` 0.18.1.

### Breaking
- The reader thread pool is gone: `GkReaderPool`, `GkReaderPoolConfig`, `GkReaderPoolError`, the `pool` module, and `GkReaderPool`'s `GkTreiberMpmc` queue.
- So are the pluggable executors: `GkReaderExecutor`, `GkReadJob`, `GkInlineExecutor`, `GkReadMode`, `GkSqliteConfig::read_mode`, the builder's `read_mode` and `reader_pool`, `GkTokioExecutor` and the `tokio` feature, and `GkSqliteErrorEnum::ReaderUnavailable`.
- `read` and the read-only `*_async` calls run on the calling thread before they return, as `GkReadMode::Inline` (the default) did. Their closures no longer need `Send + 'static`. To keep a long read off an async runtime's threads, wrap it in the runtime's blocking call.
- `GkChannelKind`, `GkSqliteConfig::writer_channel`, the builder's `writer_channel`, `GkWriterQueueConfig::kind` / `with_kind` and the `kind()` methods of `GkWriterTx` / `GkWriterRx` are gone: there is one writer channel.
- The `treiber-channel` feature is gone, so the crate has no Cargo features. A manifest that names it must drop it.
- The minimum Rust version is 1.93 (was 1.89).
- `rusqlite`, which the crate re-exports, is `>=0.43` with no upper bound (was `0.42`): the latest release is used.
- `GkSqliteParams` has a second, private field for parameter names: build it with a conversion or `new`, not `GkSqliteParams(..)`.
- `execute_insert` and `session_execute_insert` return `StatementChangedRows(n)` unless exactly one row was inserted, as rusqlite's `Statement::insert` does. Before, an insert of no row returned the rowid of an earlier insert, possibly another caller's, and an insert of several rows the last rowid.
- `usize` and `u64` convert to `GkSqliteValue` with `TryFrom`, which fails with `ToSqlConversionFailure` above `i64::MAX`. `From<usize>` is gone: it stored such a value as a negative number. Write `GkSqliteValue::try_from(n)?` where `gk_params![n]` took a `usize`.
- A `transaction` closure sent while a session is open waits for it, up to `busy_timeout`, like any write. Before, it failed with `Timeout` at once, without waiting.
- `checkpoint` waits, up to `busy_timeout`, for a transaction or session another caller holds, instead of failing with `Timeout` at once. From the thread that holds the transaction it is `InvalidInput`. `set_autocommit_mode` takes effect while a transaction is open instead of failing with `Timeout`.
- `GkSqliteWriterHandle::new` takes the idle transaction timeout as a last argument.
- `GkSqlText` has an `Owned(GkCompactStr)` variant, which `from_copy` and `From<String>` now give: the SQL of one call costs one allocation, none up to 24 bytes, instead of two. `GkSqlText::shared` gives the shared form, for SQL cloned many times. A `match` on `GkSqlText` needs the new arm, and `GkSqliteMsg` is 248 bytes (was 240).
- `GkColumnNames` dereferences to `[GkCompactStr]` and `GkColumnNames::new` takes a `Box<[GkCompactStr]>` (were `[Box<str>]`): a column name of up to 24 bytes no longer costs an allocation of its own.
- `PRAGMA user_version` is read on the calling thread's reader, as other values kept in the database are.
- `PRAGMA` statements that set or do something, and reads of the writer's own settings (`foreign_keys` among them), run on the writer. `query_row_async` and `query_map_async` refuse them.
- `open` rejects an empty path and private in-memory URIs: every connection got a database of its own.
- `GkThreadOptions::on_start` / `on_stop` take the closure itself instead of an `Arc` of it, and `thread_options::GkThreadHook` is gone.
- `GkSqliteMsg::TransactionClosure` carries a `GkTransactionBody` (build it with `GkTransactionBody::new`) instead of a boxed closure.
- `Arc` is replaced by intrusive reference counting: a shared type counts its own owners and is held as `GkRefCounted<T>` (re-exported from the crate root).
  - `GkSqliteDb::open` returns `GkRefCounted<GkSqliteDb>`. `GkSqliteDb` itself is not `Clone`; cloning the handle is the same cheap clone as before.
  - `close` is now an associated function: write `GkSqliteDb::close(&mut db)` instead of `db.close()`.
  - `writer_queue` and `GkSqliteDb::writer_sender` give a `GkRefCounted<GkWriterTx<_>>`.
  - `GkSqliteCommitCounter::new` and `GkConnectionHook::new` return the counted handle, and `GkSqliteWriterHandle::new`, `GkConnectionOptions::hook` and `GkSqliteConfig::on_connection_open` take it.
  - `GkSqliteRowRecord::column_names` is a `GkRefCounted<GkColumnNames>`, which dereferences to `[GkCompactStr]`.
  - `GkSqlText::Shared` holds a `GkRefCounted<GkSqlString>`, and `From<Arc<str>>` for `GkSqlText` is now `From<GkRefCounted<GkSqlString>>`.
- The `executor` module is now `thread_options`; `GkThreadOptions` is still exported from the crate root.
- `GkSqliteFuture::wait` is gone: the future is driven by `poll` only. Use the synchronous method to block.
- `GkSqliteConfig::read_timeout`, the builder's `read_timeout`, `GkSqliteCommitCounter::wait_for`, `get_last_token` and `set_last_token` are gone. The writer publishes the commit before it replies, so an acknowledged write was always visible already and the wait never ran for one.
- Plain `query_*` calls no longer see the uncommitted writes of a session that the same thread wrote to. Before, they waited `read_timeout` and then read through the writer connection. Use `session_query_*`.
- `queue::TREIBER_DISCONNECT_POLL` is gone: nothing polls.
- `reply::GkReplyReceiver::is_ready` is gone. Use `try_take`.
- Reading `TEXT` that is not valid UTF-8 through `query_records` / `query_records_async` is an error. Before, it silently returned an empty string.
- `GkSqliteMsg::Write`, `ReadFallback`, `TransactionClosure` and `BeginSession` carry the sender's `GkCallerId`.
- `GkSqliteErrorEnum` has two new variants, `Panic` and `TransactionAborted`: an exhaustive `match` must name them.
- `is_readonly_statement` and `is_readonly_batch` answer `false` for transaction control instead of `UseTransactionApi`.
- `close` returns `WriterDead` when the writer thread had panicked. Before, it returned `Ok`.
- A `busy_timeout` over `i32::MAX` milliseconds is rejected by `validate`. Before, the writer thread panicked on it.
- A `:memory:` database uses SQLite's `memdb` VFS instead of a shared cache: a read waits for the write in progress (an open session included) up to `busy_timeout`, and the database is limited to 1 GiB (SQLite's default for `memdb`).

### Added
- A synchronous `execute` of one plain statement runs on the calling thread, as rusqlite would, when the writer thread sleeps with nothing to do (no transaction, session or batch open, nothing queued, autocommit mode). The writer lends its connection through an atomic flag and takes it back before its next message; a thread's earlier queued writes still run first. One writing thread now matches rusqlite: 161k against 164k txn/s alone (was 132k), 43k against 45k writes/s beside four busy readers (was 27k). Under load the writer never sleeps, so writes still queue and share commits.
- `GkWriterTx::queued` and `GkWriterRx::taken`: a count of the messages sent that the consumer has not started on.
- Named parameters (`GkSqliteParams::named`, `gk_named_params!`), `gk_params!`, tuples of up to 16 values, and conversions from `bool`, the smaller integers, `f32`, `&[u8]`, `Cow<str>`, `Box<str>` and `rusqlite::types::Value`. `GkSqliteValue::from_to_sql` takes anything rusqlite can bind.
- `GkOptionalExtension`: `.optional()` on a query result.
- `GkSqliteConfig::idle_transaction_timeout` (builder: `idle_transaction_timeout`), 15 s by default: how long a transaction opened with `BEGIN` or `SAVEPOINT`, or a session, may go unused before the writer rolls it back. It was a fixed 15 s.
- `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` and `RELEASE` work through `execute`, `execute_batch`, `execute_async` and the `session_execute` methods, with SQLite's meaning. A transaction opened this way belongs to the thread that opened it; `GkSqliteDb::in_transaction` tells whether the calling thread holds one.
- A panic in a `transaction` closure or in the `on_connection_open` hook is caught and returned as `Panic(GkPanicError)`, a one-byte code. A panicking closure no longer stops the writer. (Under `panic = "abort"` the process still ends.)
- Polling a completed `GkSqliteFuture` returns `Panic(GkPanicError::FUTURE_POLLED_AGAIN)`, and a call from a thread-local destructor returns `Panic(GkPanicError::THREAD_EXITING)`, instead of panicking. A writer thread name with a NUL byte is an error.

### Changed
- No trait objects, except in the signature of `std::error::Error::source`: stored closures and the writer queue's thread-local senders are held as a pointer with functions compiled for the concrete type.
- The reply channel is the library's oneshot. Writer-protocol replies take their node from a per-thread `GkTreiberPool`.
- `transaction` no longer opens a second reply channel, on the heap, for the closure's result: the writer puts the result on the caller's stack before it acknowledges the transaction (about 2% more transactions per second). Writes lost with their batch are answered with SQLite's code and no message string, so failing a batch allocates nothing per write: a batch SQLite rolled back gives `SQLITE_ABORT_ROLLBACK` ("abort due to ROLLBACK"; was `SQLITE_ABORT` with a message), a failed `COMMIT` gives its own code, and its cause goes to the log.
- Dropping the last `GkWriterTx` wakes the receiver at once. An idle writer no longer wakes every 25 ms.
- Writer batches no longer wait on a timer: a batch is committed when the queue is drained. In non-autocommit mode it is also committed before any message that is not a write or a transaction closure, and a full or 5 ms old batch is still committed while writes keep coming.
- Writes queued behind a session that is rolled back for being idle now run (unless they waited longer than `busy_timeout`). Before, they all failed with `Timeout`.
- Faster writes: the writer and a blocked caller spin and yield for a few microseconds before they sleep, with settings per platform (Apple, and all others). The writer's window restarts with every message. This trades CPU for throughput while writes keep coming: about two cores for one thread writing back to back, none when idle.
- `execute_many` checks and looks up its statement once instead of once per row.
- Faster string work on every call. The classification cache hashes with foldhash and keeps short keys inline (a hit takes about 7 ns, was 15 to 20). The router reads a statement's first keyword once per check, by bytes (about 6 ns, was up to 23). Keyword searches over a batch fold it to lowercase and use `memchr`'s SIMD search (a 1 KB batch takes 0.15 µs, was 1.2). Text values of 32 bytes or more are checked as UTF-8 with `simdutf8` (a 4 KB value 3 times as fast). A batch's statements are read back from SQLite only when it holds a keyword that needs it, and savepoint names and replayed column names are quoted without intermediate strings. `memchr`, `foldhash` and `simdutf8` are now direct dependencies; all three were already in the dependency tree or the crate cache.

### Fixed
- A batch statement whose text SQLite could not copy back (out of memory, or longer than `SQLITE_LIMIT_LENGTH`) was taken for one that is not transaction control: a `BEGIN` later in a read-only batch then ran on a reader and failed with `NotAutocommit`. Such a statement now goes the cautious way: the batch goes to the writer, runs as written, and is taken to have committed.
- A writer thread that panicked while opening the database was not joined, so the panic went unrecorded; `open` now logs it before returning `WriterDead`.
- A transaction or session was rolled back as idle right after a statement in it that ran longer than the idle limit: idle time counted from the start of its last statement instead of the end.
- The writer no longer scans the queue of waiting writes after every statement of a transaction opened with `BEGIN`, and looks at the clock once per message while a transaction is open (not at all otherwise).
- The `last_insert_rowid` of a write with `RETURNING` was its first returned column whenever that was an integer: `RETURNING length(name)` reported the length.
- Another thread reading `PRAGMA user_version` saw a value an open transaction or session had set and not committed.
- A write through `query_row`, `query_map` or `query_records` (`INSERT ... RETURNING`) left `last_committed` behind.
- `VACUUM`, `PRAGMA journal_mode`, `PRAGMA synchronous` and `PRAGMA wal_checkpoint` failed, because they ran inside the writer's transaction.
- `PRAGMA foreign_keys = OFF` did nothing, and `PRAGMA recursive_triggers = ON` and other settings changed a reader instead of the writer. All reported success. Classifying a batch could also turn off a reader's `query_only`.
- `ATTACH` attached the database to one reader only, and temporary tables could not be written or read.
- After `ALTER TABLE`, `query_records` and the writer's rows kept the cached statement's old columns, silently leaving new ones out.
- On a `:memory:` database, `session_query_row` and `session_query_map` could fail with `database is locked`.
- A write or session queued behind a busy transaction was answered with `Timeout` only when that transaction ended, long after `busy_timeout`.
- When SQLite rolled a whole batch back (`OR ROLLBACK`, `RAISE(ROLLBACK)`, a full disk), later writes of that batch ran outside a transaction, were committed, and were still reported as failed.
- The same inside a session: later session statements were committed on their own. The session now ends.
- `INSERT ... RETURNING` and other writes sent through `query_*` while a session was open ran inside the session's transaction, so its rollback undid them after they had been reported as done. They now wait for the session, like `execute`. A session's own statements must use the `session_*` methods.
- A queued session whose `BEGIN` failed after an idle-session rollback was reported as `WriterDead` instead of the SQLite error.
- Closing or dropping the database could lose writes that other threads had queued without waiting for them (an unpolled `execute_async`). Everything queued now runs before the writer stops, unless a session is open.
- `INSERT ... RETURNING` through `query_row` or `session_query_row` returned a row even when the statement's `COMMIT` failed (a deferred foreign key, a full disk).
- A `COMMIT` inside `execute_batch` or a session committed the writer's transaction: other writes of the batch were then reported as rolled back although they were kept, and a session "rolled back" later was already committed.
- `execute_batch` split its SQL at every semicolon, so it rejected semicolons in strings and `CREATE TRIGGER`.
- A failed batch `COMMIT` was reported as `SQLITE_BUSY` whatever had failed. It keeps the code of the failure.
- A failed write whose savepoint could not be rolled back stayed in the batch and was committed.
- `execute_insert` with a `RETURNING` clause whose first column is not an integer gave the rowid of an earlier insert.
- A reader left inside a transaction by a `read` closure failed every later read on that thread. It is now replaced.
- Reading from inside a row callback panicked. It is an `InvalidInput` error.
- Reading a `:memory:` database during a write failed with `database table is locked`.
- Dropping the database left the dropping thread's reader connection open until the thread exited.
- A journal mode that SQLite cannot set is logged as a warning instead of being ignored.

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
