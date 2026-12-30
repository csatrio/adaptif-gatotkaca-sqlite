# AGENTS.md: the test crate

Scope: everything under `tests/`: the package `adaptif-gatotkaca-sqlite-tests`, a member of the workspace that is never
published. The root `AGENTS.md` applies as well; this file adds the rules of the tests. Documents: `docs/tests/`. What
each file covers: `README.md`, "Tests and benchmarks".

## Layout

- `tests/`: every test and benchmark, a crate of its own that is never published, run by
  `just verify`. A folder is a category (`goals`, `parity`, `transactions`, `writer`, `api`, `pool`); a new test goes in
  the file of its subject, and a new file in its folder's `mod.rs`. All of it is one binary (`suite.rs`), but for
  `process/`, for a test that needs a process to itself, and `bench/`. Its `[features]` mirror the root manifest's.
- `tests/fixtures/`: what tests share. A helper two files need goes there. Use `fixtures::shared()`, the engine loaded
  once, for a test that only reads or writes to tables named after it; the head of its `mod.rs` says which tests need a
  database of their own (`fixtures::open`, `open_with`). Take folders from `fixtures::tempdir()`, which is in memory. The
  tests run beside each other: none may count on being alone, and one that sets something of the process (a logger, a
  panic hook) must act only on its own threads.
- `tests/unit/`: the tests of what is private, a folder for each folder of `src/` and a file for each of its files. They are a
  binary of their own (`unit_suite.rs`), which is the library compiled once more from its sources with these tests in it: a
  path is `crate::queue::..`, not `adaptif_gatotkaca_sqlite::..`. Only what the public API cannot show is tested here;
  anything else goes in a category. What a test needs of the library is `pub(crate)` there; a field that `unsafe` code
  relies on stays private, and the test observes it from outside, as `unit/settings/setup.rs` counts what is freed.
- A `mod.rs` only declares modules and re-exports, as in `src/`: code goes in a file beside it (`just check-modules`).
- No test is in `src/` (`just check-no-tests`).

## Run

| Task | Command |
|---|---|
| While editing: all but the two long tests | `just test-quick` |
| One category, file or test | `just test-watch parity::`, `just test-watch writer::queue::` |
| Everything, with all features and with none | `just test` |
| On the disk instead of in memory | `TMPDIR=/tmp just test` |
| A benchmark, only when asked for one | `cargo test --release -p adaptif-gatotkaca-sqlite-tests --test <name> -- --ignored --nocapture` |

## Rules

- Tests and benchmarks use no `Mutex` either. Give each thread its own state instead of sharing it behind a lock.
- A test that guards against a bug has failed on the code with the bug. When such a test is rewritten, show that it still
  does: run it against the commit its comment names.
- A test is never shortened, skipped or loosened to make a run faster or a change pass. `test-quick` is the one place that
  leaves tests out, and the full gate does not use it.
- Wait for a thing, not for a time, and give every wait a deadline (`fixtures::block_on`).
- `unwrap()` and `expect()` are allowed here, and so are string literals and `format!`: those bans are the library's.
- A dependency a test needs goes in this crate's `Cargo.toml`, never in the library's.
