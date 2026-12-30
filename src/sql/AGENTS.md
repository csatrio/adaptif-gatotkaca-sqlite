# AGENTS.md: statements and values

Scope: `src/sql/`, the implementation of `contracts/sql/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).

| File | Holds |
|---|---|
| `router.rs` | read or write: classification by text and by SQLite |
| `sqltext.rs` | `GkSqlText`, `GkCompactStr` |
| `counter.rs` | values, parameters, the write outcome, the commit counter |
| `rows.rs` | the rows a statement gives |

## Rules

- A statement about the connection (`PRAGMA`, `ATTACH`, `VACUUM`) is routed by its text and never prepared on a reader. A
  change there needs a case in `tests/parity/connection.rs`.
- Reading SQL text is a helper's work: `helpers/sqlscan.rs`.
- What a database adds to classification (transactions, the writer's own schema) is in `api/dispatch.rs`.

Tests: `tests/api/routing.rs`, `tests/unit/sql/`, `tests/parity/connection.rs`.
