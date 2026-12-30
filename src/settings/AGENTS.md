# AGENTS.md: settings

Scope: `src/settings/`, the implementation of `contracts/settings/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).

| File | Holds |
|---|---|
| `config.rs` | `GkSqliteConfig`, its builder and presets, memory sizing |
| `pragma.rs` | typed, validated pragmas |
| `pragma_values.rs` | the values they take; apart, because errors name them |
| `setup.rs` | `GkSetupList`: run-time registrations, which each reader applies before its next use |
| `thread_options.rs` | `GkThreadOptions`: the writer thread's name and stack |

## Rules

- Only the writer thread changes `GkSetupList`; readers walk it without a lock.
- A keyed registration replaces the older one of its key (`push`), which is freed once no reader can reach it (`reclaim`).
  Test: `a_keyed_registration_replaces_the_one_before_it_and_frees_it`.
- `STATEMENT_CACHE_CAPACITY` stays at 256: rusqlite's 16 thrashes.

Tests: `tests/api/pragma.rs`, `tests/unit/settings/`.
