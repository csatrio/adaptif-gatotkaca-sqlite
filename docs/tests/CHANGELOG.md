# tests: changelog

What the test crate changed, newest first; and the decisions it retired. Releases are in the project's `CHANGELOG.md`.

## Changes

### 2026-12-31
- Changed: the test of the net under the writer's loop is `unit/writing/writer.rs`, no longer in `goals/design_goals.rs`. It used a
  logger that panicked, and the library logs no more: no code of the application's is left there to panic. The new one makes the
  writer's own counter overflow, again and again.
- Added: `api/background_errors.rs`, `unit/writing/reply.rs`, `unit/error.rs`.
- Changed, with what the library does now (owner: every error is returned): `finish` after a refused commit is an error, a
  `wal_hook`'s failure is the next call's, and a transaction whose savepoint could not be undone does not commit.
- Changed: `adaptif-gatotkaca-threadpool` is 0.5.1 at least: 0.5.0 depends on `crossbeam-utils`.
- Changed: the dependencies have their versions in this crate's manifest, no longer in the workspace's.
- Changed: the code of `fixtures/mod.rs` is in `folder.rs`, `databases.rs`, `engine.rs` and `waits.rs`; the names tests use
  are the same. `just check-modules` refuses code in a `mod.rs`.

### 2026-12-30
- Changed: the 37 tests in the library's files moved here: 34 to `unit/`, and to `writer/faults.rs`, `pool/pooled_reads.rs` and
  `api/surface.rs` the three that need only the public API. Those that looked at private fields count owners and what is
  freed instead; each fails when what it guards is taken out of the library.
- Added: `fixtures/`, with the engine loaded once for a run; `just test-quick`.
- Changed: `pool-tests/` and the library's `tests/` became this crate, a member of the workspace, with a folder for each
  category. The integration tests are one binary.
- Changed: the test of a cancelling progress handler is three, which run beside each other, their cases in eight lanes.
  All three fail on f20c79b, which has the bugs they are for.
- Removed: the targets `sqlite_features`, `sqlite_parity` and the like. A filter takes their place: `parity::`.

## Retired decisions

None yet.
