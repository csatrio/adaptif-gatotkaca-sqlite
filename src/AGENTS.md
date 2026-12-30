# AGENTS.md: the library

Scope: `src/`. Above it: [root](../AGENTS.md). Architecture: `DESIGN.md`.

## Layout

| Folder | Holds | Rules |
|---|---|---|
| `contracts/` | shared traits and types, constant strings: declarations only | [contracts/AGENTS.md](contracts/AGENTS.md) |
| `api/` | the methods of `GkSqliteDb` | [api/AGENTS.md](api/AGENTS.md) |
| `writing/` | the way of a write | [writing/AGENTS.md](writing/AGENTS.md) |
| `reading/` | the way of a read | [reading/AGENTS.md](reading/AGENTS.md) |
| `sql/` | statements and values | [sql/AGENTS.md](sql/AGENTS.md) |
| `settings/` | what a database is opened with, and what is set later | [settings/AGENTS.md](settings/AGENTS.md) |
| `helpers/` | every helper | [helpers/AGENTS.md](helpers/AGENTS.md) |
| `error.rs` | `GkSqliteError`'s implementation, the error codes and their messages, every fixed error message | below |
| `lib.rs` | modules and public paths | below |

- `contracts` is the only public module; the root re-exports all of it.
- Inside the crate a path is `crate::writer`, not `crate::writing::writer`: `lib.rs` imports it.
- A new file: a line in its folder's `mod.rs`, one in `lib.rs` if others name it by path (both private), one in the folder's
  `AGENTS.md`.
- `lib.rs` has no inner attribute and no `//!`: `tests/unit_suite.rs` includes it.

## Code rules

Structure, checked by `just check`:

- **No test in `src/`** and nothing only for one (owner). Private code is tested in `tests/unit/`: make what it needs
  `pub(crate)`, never `pub`. Examples in documentation stay.
- **What crosses the crate's boundary is a method of a trait in `contracts/`** (owner). An inherent method is `pub(crate)` at
  most.
- **A type that is `pub`, or that two folders use, is in `contracts/`** (owner).
- **Every helper is in `helpers/`** (owner): a free function that uses no type and no state of the crate.
- **No import cycle** (owner). Cut one by moving what both files need to a file below both, not with a full path or a
  re-export. What `contracts/` imports does not count.

Failure:

- **No `unwrap()`, `expect()`, `unwrap_err()` or `expect_err()`**, and no `#[allow]` for one. Only the owner grants an
  exception: ask first. Return the error, `match`, `let .. else` or `unwrap_or`; if it "cannot happen", handle it and comment
  why.
- **Error messages are constants in `error.rs` and do not allocate.** One with a value in it is built only on failure:
  `[error::PREFIX, name].concat()` as a `GkErrorCause::Message`, or the format of a `panic!`. Never `io::Error::other(text)`,
  which allocates twice more. Where an owned message is demanded (`SqliteFailure`), its text is still a constant there.
- **A caught panic is told with its message** (`contain_message`), as the cause.
- **No logging, and no `log` crate** (owner). An error is returned to the call that waits. Where none does (`Drop`, the writer
  after its answer), it is left with `GkBackgroundErrors::report`, for whose next call returns it.
- **An error is a constant of `GkSqliteErrorCode` and a cause** (owner; as `SnapError` of `adaptif-gatotkaca-snap`), never an enum
  with a variant for each. A new one: a number, a message, its name in `Debug`, a kind in `kind_of`, a row in the README.
- **An error that says "failed" is followed by no commit of what failed**, and one returned instead of running says so
  (`is_background`): `tell_owed` comes before anything a call does, `tell_owed_before` where the call may be a `ROLLBACK`.
- **Every other string is in `contracts/constants.rs`, once**, used as `constants::NAME`. Exceptions: attributes, `cfg!`,
  format strings, the empty string. One used only behind a feature has its `#[cfg]`.

**No leaks, ever.** A change that adds one is not finished.

- Memory, connections, file handles, slabs and thread-local entries are freed when their database, thread or queue drops, at
  the latest at the holding thread's next use of the crate.
- Nothing grows with time, threads that came and went, databases opened and dropped, or settings changed.
- A list that grows with calls has a key that replaces the older entry, or a bound.
- `into_raw` and `Box::leak` name, in a comment, the `from_raw` that frees them.
- Memory unlinked from a lock-free structure is freed once no reader can reach it.
- A new map, list, cache, slab or thread-local comes with a test that it shrinks back.
- Report a leak you find.
- How each part keeps to it: [reading](reading/AGENTS.md), [writing](writing/AGENTS.md), [settings](settings/AGENTS.md).

Concurrency:

- No `Mutex`, `RwLock`, `Condvar`, `parking_lot` or `once_cell` on the read or write path: atomics, the Treiber channel,
  `reply_channel`.
- The crate starts one thread, the writer. No thread pool, pluggable executor, MPMC queue or async runtime, not even as a
  dev-dependency.

rusqlite:

- Transactions and commits behave as rusqlite's wherever the goals allow. Check with a case in
  `tests/parity/transactions.rs`; list a difference a goal needs in `RUSQLITE_PARITY.md`.
- The `hooks` feature only adds methods that register hooks; it changes no behaviour. What a hook sees differently is listed in
  `RUSQLITE_PARITY.md`.
- Its requirement has a floor and no ceiling (`>=`): never pin it. When a release breaks the build, fix the code and raise the
  floor. Note one that changes the re-exported types in `CHANGELOG.md`.
