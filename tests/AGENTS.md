# AGENTS.md: the test crate

Scope: `tests/`, the package `adaptif-gatotkaca-sqlite-tests`. Above it: [root](../AGENTS.md). Documents: `docs/tests/`. What
each file covers: `README.md`, "Tests and benchmarks".

## Layout

| Folder | Binary | Holds | Rules |
|---|---|---|---|
| `fixtures/` | `suite.rs` | what tests share | [fixtures/AGENTS.md](fixtures/AGENTS.md) |
| `goals/` | `suite.rs` | the ultimate goals | [goals/AGENTS.md](goals/AGENTS.md) |
| `parity/` | `suite.rs` | comparison with rusqlite | [parity/AGENTS.md](parity/AGENTS.md) |
| `transactions/`, `writer/`, `api/`, `pool/` | `suite.rs` | the public API, by subject | this file |
| `unit/` | `unit_suite.rs` | private code | [unit/AGENTS.md](unit/AGENTS.md) |
| `process/` | one each | tests alone in their process | [process/AGENTS.md](process/AGENTS.md) |
| `bench/` | one each | benchmarks | [bench/AGENTS.md](bench/AGENTS.md) |

- A new test goes in the file of its subject; a new file in its folder's `mod.rs` and the README's table.
- `[features]` mirrors the root manifest's.
- A dependency a test needs goes in this crate's `Cargo.toml`, never in the library's. One the library gains goes here too,
  with the same version and features: `unit_suite.rs` compiles its sources.

## Run

| Task | Command |
|---|---|
| All but the two long tests | `just test-quick` |
| A category, file or test | `just test-watch parity::`, `just test-watch writer::queue::` |
| Everything, with all features and with none | `just test` |
| On the disk instead of in memory | `TMPDIR=/tmp just test` |

## Rules

- Tests run beside each other: none counts on being alone. One that sets something of the process (a logger, a panic hook) acts
  only on its own threads.
- No `Mutex`: give each thread its own state.
- A test that guards against a bug has failed on the code with the bug. Rewritten, it still does: run it against the commit its
  comment names.
- Never shorten, skip or loosen a test for speed or to make a change pass. Only `test-quick` leaves tests out.
- Wait for a thing, not for a time, always with a deadline (`fixtures::block_on`).
- `unwrap()`, `expect()`, string literals and `format!` are allowed.
