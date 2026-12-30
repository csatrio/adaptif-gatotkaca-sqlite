# tests: architecture

Scope: `tests/`, the package `adaptif-gatotkaca-sqlite-tests`. As built now; how it got there is in `CHANGELOG.md`.

## Purpose
Every test and benchmark of the library: against its public API, and in `unit/` of what is private. It is never published, and it takes the
dependencies the library must not have.

## Structure
- `suite.rs`: the root of `sqlite_suite`, one binary with every category as a module. Cargo runs one binary after another,
  and the tests of one binary beside each other.
- `goals/`, `parity/`, `transactions/`, `writer/`, `api/`, `pool/`: the categories.
- `unit_suite.rs`, `unit/`: a binary that is the library itself, taken in with `include!("../src/lib.rs")`, plus the tests of
  what is private. The library's features and dependencies are repeated in this crate's manifest for it.
- `process/`: a binary for each test that needs a process to itself.
- `bench/`: a binary for each benchmark, all ignored tests.
- `fixtures/`: what the tests share.

`README.md`, "Tests and benchmarks", says what each file covers.

## Data and state
- **The shared engine** (`fixtures::shared`): one file database with the default configuration, opened by the first test
  that asks and used by the rest of the run. Its folder is removed as the process exits.
- **A test's own database** (`fixtures::open`, `open_with`, `open_in`): most tests, in a folder of their own.
- **Folders** are in `/dev/shm` on Linux, unless `TMPDIR` is set.
- **The watchdog** ends the process if a run takes longer than 5 minutes.

## Dependencies
The library by path, with its features passed on under the same names, and a real thread pool for `GkReadPool`. Its other
dependencies are here too, for `unit_suite.rs`. Profiles and lint levels are the workspace's.

## Build and run
`just test-quick`, `just test-watch <filter>`, `just test`: `tests/AGENTS.md`, "Run".
