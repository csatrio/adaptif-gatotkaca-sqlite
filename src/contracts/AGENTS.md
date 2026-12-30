# AGENTS.md: the contracts

Scope: `src/contracts/`. `src/AGENTS.md` and the root `AGENTS.md` apply as well.

Everything the crate shares is declared here, and only here: the traits, which say what can be done, and the types they
take and return. How it is done is in the other folders of `src/`. It is laid out as the `contracts` crate of
`adaptif-gatotkaca-snap` is, but it is a module: the types hold parts of the engine, their methods must be in the crate
that defines them, and one crate is published.

## What belongs here (the owner's rules)

- **Every trait the crate defines**, with the documentation of each method. A `pub fn` or `pub trait` elsewhere fails
  `just check-contracts`.
- **Every type that crosses a boundary**: struct, enum, union or alias.
  - A `pub` type crosses the crate's: always here.
  - A `pub(crate)` type that more than one part uses, such as `GkDecimal`: here. A part is a folder of `src/`, or a file
    at its root. One that a single part uses stays in that part.
- **A constant that is part of a type**: a number a field takes (`CTL_*`), a limit or a default of one. A type's
  associated constants (`GkPanicError::WRITER`) stay in its `impl`.
- **Every constant string that is not an error message**, once, in `constants.rs`: SQL, keywords, pragma names, keys. They
  are the crate's own, not users' (`pub(crate)`), and used as `constants::NAME`. The file imports nothing, so that
  `src/helpers/` may use it. The rule for a new one is in `src/AGENTS.md`, "Code rules".
- **The exceptions are the list `KEPT` in `scripts/check_modules.py`**: `GkThreadSlot`, `GkSlotRegistry`, `GkSetupList`
  and `GkStackReply`. `unsafe` code relies on their fields, and only a field private to the file that defines it is safe
  from the rest of the crate. (An agent's choice, not the owner's; add to it only for that reason, and say so.)

`scripts/check_modules.py` (`just check-modules`) fails on a type that is elsewhere and should be here, and on a name in
`KEPT` that no longer needs to be.

## What does not

- **No implementation**: no `impl` block, no function body, no `Drop`, no `Display`. They are in the folder of the same
  name: `contracts/sql/rows.rs` is implemented in `src/sql/`. A derive is part of the declaration and stays on it. So
  does a type made by `erased_closure!`, whose fields stay private to the file it is written in.
- **No helper**: nothing is imported from `src/helpers/` but its macros.
- **No second path**: a module elsewhere does not re-export what is here.

## Layout

A folder for each folder of `src/` that implements it, and a file for each subject. A type is in the file of the trait
it keeps, types first ("Type Definition"), then traits ("Contract Definition"). A `mod.rs` holds no code: it declares
its files and names what each one shares, `pub use` for what users get and `pub(crate) use` for the crate's own. The
folders are private modules, so that a name has one path, `contracts::Name`; the crate's root re-exports all of it.

| Folder | File | Holds |
|---|---|---|
| | `constants.rs` | every constant string that is not an error message |
| `api/` | `database.rs` | `GkSqliteDb`, and opening it |
| | `statements.rs`, `connection.rs` | running statements; the state and the settings of the connections |
| | `transactions.rs` | transactions, savepoints and sessions, with the guards |
| | `asynchronous.rs` | the async API, with its guards and futures |
| | `features.rs` | a trait for each cargo feature |
| `errors/` | `error.rs`, `codes.rs` | `GkSqliteErrorEnum`; the errors that are a number (`src/error.rs`) |
| `settings/` | `config.rs`, `memory.rs`, `thread.rs` | the configuration and its builder, the memory budget, the writer thread |
| | `connection.rs`, `pragma.rs` | what a connection is opened with and what runs on it; pragmas and their values |
| `reading/` | `readers.rs`, `pool.rs` | the thread's own readers; reads on a pool |
| `sql/` | `text.rs`, `params.rs`, `value.rs` | what a statement is given |
| | `rows.rs`, `outcome.rs` | what it gives back; the commit counter |
| | `classification.rs` | what its text says of it |
| `writing/` | `message.rs`, `caller.rs`, `reply.rs` | what the writer is sent, by whom, and how it answers |
| | `queue.rs`, `handle.rs` | its queue; its thread |
| `helpers/` | `decimal.rs`, `maps.rs` | the types of `src/helpers/`, the only ones it may import, besides `constants.rs` |

## Writing one

- **Fields.** One that users may set is `pub`. Any other is `pub(crate)`, because the implementation is in another file;
  that is not leave to touch it. Only the files that implement a type read or write its `pub(crate)` fields; the rest of
  the crate goes through its methods. The exception is a plain bundle with no methods (`GkReaderTarget`,
  `GkWriterShared`). An invariant of a field is said in its comment.
- **A part only its own folder uses** (`GkWriterSeat` in `GkSqliteWriterHandle`) stays there, `pub(crate)`, and is
  imported by its path (`crate::writer::GkWriterSeat`).
- **Documentation**: every public item has it, fields and variants too (`#![deny(missing_docs)]` in `mod.rs`). Say what
  an implementation must guarantee, not how this one does. A link to a method names the trait that has it:
  `crate::GkConnectionSettings::set_memory`, not `GkSqliteDb::set_memory`.
- **Imports**: here by name, `use crate::contracts::{A, B}`. In the implementations `use crate::contracts::*`; in
  `src/helpers/` by name, so that it shows what a helper takes.
- **A trait**: a method behind a cargo feature is in a trait of that feature (`src/AGENTS.md`, "Code rules"). A new one
  goes into `every_type_keeps_its_contracts` (`tests/api/surface.rs`) and the README's table.
- **Every public item here is the crate's public API**: a change is a line in `CHANGELOG.md`.
- Import cycles do not count what is imported here (`src/AGENTS.md`): the types and what they are made of name each
  other. Don't use that to join two files that have no need of each other.

## Checks

`just check-contracts check-modules` while working, and `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`
after changing a link; `just verify-quick` before the work is done.
