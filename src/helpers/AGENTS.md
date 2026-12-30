# AGENTS.md: helpers

Scope: `src/helpers/`. Above it: [src](../AGENTS.md), [root](../../AGENTS.md).

| File | Holds |
|---|---|
| `blocking.rs` | whether a thread may block, its waiter, how many CPUs |
| `channel.rs` | sending on a gatotkaca channel |
| `connection.rs` | questions to a `rusqlite` connection and about its errors |
| `contain.rs` | `contain`: a panic goes no further |
| `foldhash/` | `RandomState`, the hash of maps keyed by text: vendored |
| `memchr/` | search for a byte or a word with SIMD: vendored |
| `path.rs` | what a database's path or `file:` URI says |
| `refcount.rs` | `intrusive_refcount!` |
| `simdutf8/` | whether bytes are UTF-8, with SIMD: vendored |
| `sql.rs` | SQL statements put together; keys of registrations |
| `sqlscan.rs` | reading SQL text (SIMD), quoting, what may stand in a pragma |
| `text.rs` | building text without `format!` and `write!`; UTF-8 checks |
| `u64map.rs` | `FastU64Map`, identity-hashed |

## Rules (owner)

- **Every helper is here**: a free function that uses no type and no state of the crate, private to one file or not.
- **Imports**: other helpers, `contracts/helpers/` (by name, no glob) and `contracts/constants.rs`. Nothing else of the crate.
- **No cycle** among them.
- Checked by `just check-modules`; `scripts/check_modules.py --graph` shows who imports whom. Don't work around it with a type
  that is not needed or a copy.

| A helper needs | Do |
|---|---|
| to return a crate error | return `rusqlite::Result`, `Option` or `bool`; the caller makes the error |
| a crate value (`GkSqliteValue`) | make it a method of that type, over a helper |
| a constant | move it to `contracts/constants.rs`; an error message stays in `contracts/errors/error.rs`, named by the caller |
| crate state (a slot, a queue) | it is no helper: leave it with the state |

## Vendored crates: other authors' code

| Folder | Crate | Version | License |
|---|---|---|---|
| `foldhash/` | [foldhash](https://github.com/orlp/foldhash) | 0.2.0 | Zlib |
| `memchr/` | [memchr](https://github.com/BurntSushi/memchr) | 2.8.4 | MIT |
| `simdutf8/` | [simdutf8](https://github.com/rusticstuff/simdutf8) | 0.1.5, and one later fix (`algorithm.rs`) | MIT |

- **No part of a bug hunt, review or audit** (owner): don't read, fuzz or report on them. Exception: a bug whose call stack
  leads into one. The crate's own code that calls them is not exempt.
- **No part of a simplification pass** (owner): don't shorten, restyle, merge or refactor them. What is unused is cut once, when
  the code is taken over.
- A newly vendored crate gets a row here.
- Only what the crate uses is kept (owner): no method, trait implementation, derive or platform beyond that. The compiler says
  nothing of an unused trait method or derive: look for them after taking code over.
- Keep each file's attribution and the folder's `LICENSE`. State every change to the code at the head of its file.
- The results stay the original's: `tests/unit/helpers/foldhash.rs`, `tests/unit/helpers/memchr.rs`,
  `tests/unit/helpers/simdutf8.rs`.
- Take over a fix of the original by hand; the version it is from is in `mod.rs`.
- `simdutf8/` is word for word (owner): its `#![allow]` in `mod.rs` is for that alone. Don't restyle it.
- On x86_64 the gate compiles neither `*_aarch64.rs` and `byte_fallback.rs` of `memchr/`, nor `aarch64.rs` and `neon.rs` of
  `simdutf8/`. After a change, check them in a crate of the folder alone (`--target aarch64-unknown-linux-gnu`; for
  `simdutf8/` with `RUSTFLAGS="-C target-feature=+avx2"` too).
- Not run under miri, in any recipe or gate (owner; `copied_code` in the Justfile).

## Adding one

- Look here first, then in std. File of its subject; a new file gets a line in `mod.rs` and above.
- `pub(crate)`, or private when only its file uses it. A doc comment says what it gives.
- A test in `tests/unit/helpers/`, unless it only calls something else.
- Used only behind a feature: that feature's `#[cfg]`.
- `text.rs` and `sqlscan.rs` are on the read and write paths: measure before changing how they work.
- Build text with `concat`, `GkDecimal`, `push_int`: see the head of `text.rs`.
