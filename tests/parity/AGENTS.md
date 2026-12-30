# AGENTS.md: parity

Scope: `tests/parity/`. Above it: [tests](../AGENTS.md), [root](../../AGENTS.md).

| File | Compares |
|---|---|
| `transactions.rs` | the same transaction code through plain `rusqlite` and this crate |
| `connection.rs` | connection statements, attached and temporary tables, parameters, rows |
| `rusqlite_api.rs` | the mirrored `Connection` API |

- Find out what rusqlite does by running it, not from memory.
- Every difference is listed in `RUSQLITE_PARITY.md`, with its reason; one that is not listed is a bug.
