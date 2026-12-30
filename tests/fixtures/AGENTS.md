# AGENTS.md: fixtures

Scope: `tests/fixtures/`. Above it: [tests](../AGENTS.md), [root](../../AGENTS.md).

| File | Holds |
|---|---|
| `folder.rs` | `tempdir`: a folder in memory |
| `databases.rs` | `open`, `open_with`, `open_in`: a database of the test's own; `int`, `ints` |
| `engine.rs` | `shared`: the engine loaded once for the run |
| `child.rs` | `in_child`: a test in a process of its own, for what would end the process |
| `waits.rs` | `block_on`, with a deadline; the watchdog |

- A helper two test files need goes here, re-exported in `mod.rs`.
- `shared()`: only for a test that reads, or writes to tables named after it. Any other opens its own: one that begins a
  transaction or session, sets, registers or attaches anything, counts commits or changes, needs the writer idle, or closes.
- Take folders from `tempdir()` only.
