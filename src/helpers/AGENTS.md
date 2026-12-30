# AGENTS.md: the helpers

Scope: `src/helpers/`. `src/AGENTS.md` and the root `AGENTS.md` apply as well.

A helper is code that knows nothing of the crate: what it works on is text, bytes, a `rusqlite` connection, a thread. All
of them are here, and here only, so that every other part may use them and none is written twice.

## Rules (the owner's)

- **Every helper is here.** A free function that uses no type and no state of the crate, only other helpers, constants,
  the standard library or another crate, is a helper, private to one file or not. Write it here from the start.
- **A helper imports nothing of the crate but helpers.** No `use crate::error`, `crate::writer`, `crate::GkSqliteValue`:
  those files use helpers, and the two would import each other. There are two exceptions. One is the helpers' own
  types, which are in `contracts/helpers/` (`GkDecimal`, `FastU64Map`): import them by name, not with a glob. The other is
  `contracts/constants.rs`, every constant string, which imports nothing itself. The contracts use
  nothing of here but the macros.
- **No cycle in here either**: `sql.rs` uses `sqlscan.rs`, so `sqlscan.rs` does not use `sql.rs`.
- `scripts/check_modules.py` checks all three, in `just check`. Don't work around it by naming a type that is not
  needed, or by copying a helper. Run it with `--graph` to see who imports whom.

When a helper seems to need something of the crate:

| It needs | Do |
|---|---|
| to return one of the crate's errors | Return `rusqlite::Result`, an `Option`, a `bool` or the reason, and let the caller make the error. |
| a value of the crate's (`GkSqliteValue`, ...) | It is a method of that type: write it there, on top of a helper (`GkSqliteValue::push_literal` over `push_quoted`). |
| a constant kept elsewhere | Move the constant to `contracts/constants.rs`. An error message stays in `error.rs`: the caller names it. |
| state of the crate (a thread's slot, a queue) | It is no helper. It stays with that state. |

## Before adding one

Look here first, then in the standard library. Put it in the file of its subject; a new subject is a new file, with a
line in `mod.rs` and one below. A helper is `pub(crate)`, or private when only its own file uses it, says in its doc
comment what it gives, and has a unit test in its file when it does more than call something else. One used only behind a
cargo feature has that feature's `#[cfg]`.

| File | Holds |
|---|---|
| `blocking.rs` | what a thread that waits needs: whether it may block, its waiter, how many CPUs there are |
| `channel.rs` | sending on a gatotkaca channel |
| `connection.rs` | questions to a `rusqlite` connection and about its errors |
| `contain.rs` | `contain`, which keeps a panic from going further than where it happened |
| `erased.rs` | `erased_closure!`, which stores a closure without a trait object |
| `path.rs` | what a database's path or `file:` URI says |
| `refcount.rs` | `intrusive_refcount!`, which makes a struct count its own owners |
| `sql.rs` | SQL statements put together, and the keys registrations are listed under |
| `sqlscan.rs` | reading SQL text: blanks, words, names, whole-word search (SIMD); quoting; what may stand in a pragma |
| `text.rs` | building text without `format!` and `write!` (its `GkDecimal` is declared in `contracts/helpers/decimal.rs`); UTF-8 checks |
| `u64map.rs` | `FastU64Map`, the identity-hashed map of the thread-local registries |

`text.rs` and `sqlscan.rs` are on the read and write paths: measure before changing how they work or their thresholds.
How text is built (`concat`, `GkDecimal`, `push_int`, no `format!`) is said at the head of `text.rs`.
