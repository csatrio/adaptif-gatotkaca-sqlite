# AGENTS.md: contracts

Scope: `src/contracts/`, the crate's public API and what its parts share. Above it: [src](../AGENTS.md),
[root](../../AGENTS.md).

| Folder | File | Holds |
|---|---|---|
| | `constants.rs` | every constant string that is not an error message |
| `api/` | `database.rs` | `GkSqliteDb`, and opening it |
| | `statements.rs`, `connection.rs` | running statements; state and settings of the connections |
| | `transactions.rs` | transactions, savepoints, sessions, their guards |
| | `asynchronous.rs` | the async API, its guards and futures |
| | `features.rs` | a trait for each cargo feature |
| `errors/` | `error_codes.rs` | the table: each code with its name, kind and message; errors that are a number |
| | `error.rs` | how an error is made, read and converted; `GkSqliteError`; every fixed text that is a cause |
| | `background.rs` | errors no call returned |
| `settings/` | `config.rs`, `memory.rs`, `thread.rs` | configuration and builder, memory budget, writer thread |
| | `connection.rs`, `pragma.rs` | what a connection is opened with; pragmas and their values |
| `reading/` | `readers.rs`, `pool.rs` | the thread's own readers; reads on a pool |
| `sql/` | `text.rs`, `params.rs`, `value.rs` | what a statement is given |
| | `rows.rs`, `outcome.rs` | what it gives back; the commit counter |
| | `classification.rs` | what its text says of it |
| `writing/` | `message.rs`, `caller.rs`, `reply.rs` | what the writer is sent, by whom, how it answers |
| | `queue.rs`, `handle.rs` | its queue; its thread |
| `helpers/` | `decimal.rs`, `maps.rs` | the types of `src/helpers/` |

Each folder is implemented in the folder of the same name in `src/`; `errors/` holds its own implementation (owner), and is
the only one that imports `src/helpers/`. The folders have no rules of their own.

## What belongs here (owner)

- Every trait.
- Every `pub` type, and every `pub(crate)` type two parts use. A part is a folder of `src/` or a file at its root.
- A constant that is part of a type: what a field takes (`CTL_*`), a limit, a default. Associated constants stay in the `impl`.
- Every constant string but error messages: `constants.rs`, `pub(crate)`. That file imports nothing.
- Exceptions, `KEPT` in `scripts/check_modules.py`: `GkThreadSlot`, `GkSlotRegistry`, `GkSetupList`, `GkStackSlot`,
  `RandomState` (`helpers/foldhash/`). `unsafe` code relies on their private fields. Add one only for that reason, and say so.

## What does not

- An implementation: `impl`, a function body, `Drop`, `Display`. A derive stays. Exception: `errors/`.
- Anything from `src/helpers/`. Exception: `errors/`.
- A second path: no other module re-exports what is here.

## Writing one

- **Traits**
  - A public function is a method, documented here. With no `self` it is an associated function; there are no free ones.
  - A method behind a cargo feature is in that feature's own trait, never behind `#[cfg]` inside a trait.
  - What a contract returns that has a contract itself is an associated type (the guards).
  - A new one goes into `every_type_keeps_its_contracts` (`tests/api/surface.rs`) and the README's table.
- **Types**
  - A public one has the `Gk` prefix. In the file of its trait, types first, then traits.
  - Fields: `pub` if users set them, else `pub(crate)`, touched only by the files that implement the type. Exception: a bundle
    with no methods (`GkReaderTarget`, `GkWriterShared`). An invariant is in the field's comment.
  - A part only its folder uses stays there, imported by path (`crate::writer::GkWriterSeat`).
- **Documentation**: on every public item, fields and variants too (`#![deny(missing_docs)]`). Say what an implementation
  guarantees, not how. A link names the trait: `crate::GkConnectionSettings::set_memory`.
- **Imports**: by name here and in `src/helpers/`; `use crate::contracts::*` elsewhere.
- **`mod.rs`**: `pub use` for users, `pub(crate) use` for the crate. The folders are private: one path, `contracts::Name`.

## Compatibility

- The public API is a promise, except what comes from `rusqlite`. A change is a line in `CHANGELOG.md`.
- `tests/api/surface.rs` keeps compiling; update it when a path changes on purpose.

Checks: `just check-contracts check-modules`; after changing a link,
`RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`.
