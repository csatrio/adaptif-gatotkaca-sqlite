# adaptif-gatotkaca-sqlite: instructions for agents

## READ THIS FIRST

**AGENTS: READ EVERYTHING WRITTEN IN CAPITAL LETTERS IN THIS FILE VERY CAREFULLY AND THOROUGHLY BEFORE YOU PLAN, READ
OR CHANGE ANY CODE. IT IS ABSOLUTE AND NON-NEGOTIABLE.**

**THE ULTIMATE GOALS (NON-NEGOTIABLE):**

1. **NO CALLER SHALL SEE `SQLITE_BUSY` ("DATABASE IS LOCKED"), IN ANY CONDITION. THIS IS WHY THERE IS A WRITER THREAD.**
2. **THROUGHPUT OF WRITES UNDER MULTITHREADING SHALL BE SIGNIFICANTLY BETTER, BECAUSE THE WRITES ARE SERIALIZED.
   READS SHALL BE NO SLOWER THAN PLAIN RUSQLITE.**
3. **NO PANIC, IN ANY CASE, SHALL EVER KILL THE LONE WRITER `std::thread`.**

**ORDER OF PRIORITY. THIS IS THE ONE ORDER; EVERY OTHER FILE STATES THE SAME. WHERE TWO RULES CONFLICT, THE HIGHER
WINS:**

1. **CORRECTNESS OF THE DATA.**
2. **NO LEAKS** (the rule in `src/AGENTS.md`).
3. **GOAL 3: NO PANIC KILLS THE WRITER.** A dead writer fails every caller for good.
4. **GOAL 1: NO `SQLITE_BUSY`.**
5. **GOAL 2: THROUGHPUT.**
6. **RUSQLITE PARITY.**

**GO AFTER THE ULTIMATE GOALS. WHERE A GOAL AND RUSQLITE PARITY CONFLICT, THE GOAL WINS AND PARITY GIVES WAY. WHEN IN
DOUBT ABOUT BEHAVIOUR THE GOALS DO NOT DECIDE, FIND OUT WHAT RUSQLITE DOES, BY RUNNING IT AND NOT FROM MEMORY, AND DO
THAT. A CHANGE THAT BREAKS ANY GOAL IS NOT FINISHED.**

**DECIDED BY THE OWNER. DO NOT REOPEN THESE IN A CHANGE:**

- **THE ORDER OF PRIORITY ABOVE.**
- **CORRECTNESS OF THE DATA COMES BEFORE EVERY GOAL.** No goal is met by losing a committed write, keeping a write the
  caller was told failed (beyond what rusqlite itself keeps), reordering one thread's writes, or answering with wrong
  rows.
- **A WAIT THAT HAS TO END, ENDS IN `Timeout`**, never in `SQLITE_BUSY`.
- **AN IDLE TRANSACTION IS ROLLED BACK** (`idle_transaction_timeout`, 15 s by default, `None` turns it off).
- **GOAL 1 BEATS GOAL 2.**
- **A `transaction` CLOSURE HAS ITS OWN COMMIT.** It does not share one with other writes.
- **THE ASYNC API NEVER BLOCKS THE THREAD**, not even on a busy writer queue.
- **`rusqlite` HAS NO VERSION CEILING**, and what the crate re-exports of it is outside the compatibility promise of the
  public API.

What that asks of a change:

- No caller is handed `SQLITE_BUSY`. SQLite errors convert through `From<rusqlite::Error>` (`src/contracts/errors/error.rs`), which makes it
  `TIMEOUT`; never put one in an `io::Error` by hand. First make the busy condition impossible, then wait it out;
  mapping is the last line.
- Whatever may write begins `IMMEDIATE`: it waits there and cannot fail to upgrade later.
- Every write goes through the writer's one connection.
- Writes share commits. A commit of its own, or an early one, needs a measurement.
- Code on the writer thread that is not the crate's own runs through `contain`; the crate's own never panics.
- Measure before and after any change to the read or write path, on a quiet machine, and report both
  ([tests/bench/AGENTS.md](tests/bench/AGENTS.md)).
- `tests/goals/design_goals.rs` is never weakened to make a change pass.
- Known gaps: `RUSQLITE_PARITY.md`, "Where the code misses the goals today". Don't widen one; remove one only with a test that
  shows it closed.

## Rule files

Read this file, then each one on the path to the folder you change. `CLAUDE.md` beside each holds only `@AGENTS.md`.

| File | Covers |
|---|---|
| [src/AGENTS.md](src/AGENTS.md) | the library: rules for all of it |
| [src/contracts/AGENTS.md](src/contracts/AGENTS.md) | shared traits and types, constant strings, the public API |
| [src/api/AGENTS.md](src/api/AGENTS.md) | the methods of `GkSqliteDb` |
| [src/writing/AGENTS.md](src/writing/AGENTS.md) | the writer thread, its queue, replies, the seat |
| [src/reading/AGENTS.md](src/reading/AGENTS.md) | the threads' readers, reads on a pool |
| [src/sql/AGENTS.md](src/sql/AGENTS.md) | routing, values, rows |
| [src/settings/AGENTS.md](src/settings/AGENTS.md) | configuration, pragmas, registrations |
| [src/helpers/AGENTS.md](src/helpers/AGENTS.md) | helpers |
| [tests/AGENTS.md](tests/AGENTS.md) | the test crate: rules for all of it |
| [tests/fixtures/AGENTS.md](tests/fixtures/AGENTS.md) | what tests share |
| [tests/unit/AGENTS.md](tests/unit/AGENTS.md) | tests of private code |
| [tests/goals/AGENTS.md](tests/goals/AGENTS.md) | tests of the ultimate goals |
| [tests/parity/AGENTS.md](tests/parity/AGENTS.md) | comparison with rusqlite |
| [tests/process/AGENTS.md](tests/process/AGENTS.md) | tests alone in their process |
| [tests/bench/AGENTS.md](tests/bench/AGENTS.md) | benchmarks |

- A rule goes in the nearest file that covers it, once. Other files link to it.
- A folder gets its own file when it has rules of its own, with a `CLAUDE.md` and a line here and in the file above it.
- Keep them short: rules and tables, no prose. Reasons go to `docs/QA.md` or `DESIGN.md`.

## Precedence

1. The user's request in the conversation. If this file forbids it, do it and say which rule was set aside.
2. The capital letters above: no nested file and no skill changes them.
3. The nested file, inside its folder.
4. This file.
5. Skills.

Rules that still conflict: prefer the more specific, the newer, the one with a reason in `docs/QA.md`, and say which was set
aside. Ask when they are equal or a decision of the owner's would change. Correct a stale document in the same change.

## Repository

A Rust library: SQLite with one writer thread and a reader for each thread that reads.

| Path | Holds |
|---|---|
| `src/` | the library `adaptif-gatotkaca-sqlite`, the one published crate |
| `tests/` | every test and benchmark, a workspace member that is never published |
| `Cargo.toml` | the library's manifest; profiles and lints for both members |
| `scripts/` | `check_modules.py` (`just check-modules`), `format_hook.sh` (`just format-file`), `standalone-check.sh` |
| `docs/` | see "Documents" |
| `temporary_planning/` | plans, untracked |

- Each member lists its own dependencies, with versions; no `[workspace.dependencies]` (owner). The library has only what
  `src/` uses. A dev-dependency has a comment saying what std cannot do.
- Don't change the pin in `rust-toolchain.toml` in an unrelated change.
- `Cargo.lock` is git-ignored: each fresh checkout resolves again.

## Taking a request

Identify context, goal, constraints and acceptance criteria. Don't invent requirements; ask when an ambiguity changes the
implementation.

## Commands

| Task | Command |
|---|---|
| **Done gate**: once before reporting or committing; report its output | `just verify-quick` |
| Full gate: only when the owner asks or before a release; say when it was not run | `just verify` |
| Lint, format check and structure checks | `just check` |
| Tests but the two long ones; one test | `just test-quick`; `just test-watch <filter>` |
| Format one `*.rs` or `*.sh` file; everything | `just format-file <file>`; `just fmt` |
| Build | `just build` |
| Any of them with the system's SQLite, which is not compiled | `just sqlite=system <recipe>`, or `export GK_SQLITE=system`. The gate before a commit is with `bundled`; run `test-quick` with both when a change depends on SQLite's version or options |
| After changing dependencies or manifests (needs `jq`) | `scripts/standalone-check.sh` |

Use the recipes, not bare `cargo`: the flags differ, and changing between them rebuilds everything (`docs/GOTCHAS.md`).

## Commits

- Commit finished work without being asked, one commit per phase, only when `just verify-quick` passes (owner).
- Pushing, merging to `main` and publishing wait for the owner.
- Never commit, stage or mention `skills/`, whatever `git status` shows. Stage explicit paths, never the whole tree.

## Rules for all Rust code

- No `std::sync::Arc`, tests included. A shared struct has a `refs: GkCount` field, `intrusive_refcount!` and is held as
  `GkArc<T>`. No generic counted box, no struct whose only field is the counted pointer. In tests, prefer a `static` or
  `thread::scope`. Exception: a signature std fixes (`Wake`).
- Struct fields go from largest to smallest, by the size of the field's own type (`&T`, `Box<T>`, `GkArc<T>`: a pointer).
  Reorder a struct you touch. Exceptions: a layout fixed by attribute, and `GkScratch` (`tests/parity/connection.rs`).
- No code in `lib.rs`, `main.rs` or `mod.rs` (owner): only `mod name;`, `use`, `pub use`, attributes, comments. Code goes in
  the file of its subject, a helper in `src/helpers/` or `tests/fixtures/`. Checked by `just check-modules`.
- Code behind a feature: its tests have the same `#[cfg(feature = ..)]`. A feature turns on what its rusqlite feature does.
- Lint levels are in `[lints]` of `Cargo.toml`. No `#[allow]`, no flag: fix the code, or say why it can't be fixed.
- `missing_docs` is on in `src/contracts/` only.
- rustfmt at its default width. Don't reformat the tree in an unrelated change.
- Shell: `shfmt -i 4 -ci`, and shellcheck passes.

## Documents

Update them in the change that makes them untrue. Index: `docs/README.md`.

| Document | Holds | Read it when |
|---|---|---|
| `DESIGN.md` | the design and its reasons | before changing the read or write path |
| `README.md` | usage, configuration, benchmarks, tests | the public API or its behaviour changes |
| `RUSQLITE_PARITY.md` | differences from rusqlite, missed goals | transactions or commits change |
| `CHANGELOG.md` | user-visible changes, under `Unreleased` | |
| `docs/QA.md` | decisions and their reasons | a decision is unclear or changes |
| `docs/GOTCHAS.md` | traps and what prevents them; add each one you fix | a build, a tool or the machine is odd |
| `docs/TODO.md` | what is pending; delete what is done | |
| `docs/NOTES.md` | the rest | |
| `docs/tests/` | the same for the test crate | a test hangs, or fails only beside others |

A plan (`temporary_planning/<topic>.md`) is needed for a decision of the owner's, a public interface change, or more than one
phase.

## Skills

Guidance pages in a separate checkout, applied by reading them. Read the page that matches the change before starting.

- Where: `git config --get gatotkaca.academy`, or `$GATOTKACA_ACADEMY`.
- Which page: `<academy>/scripts/guide.sh skills .`; for a task, `<academy>/scripts/router.sh <words>`.

## Tools

| Need | Use | Instead of |
|---|---|---|
| Search contents, find files | `rg -n 'pattern'`, `fd name` | `grep -r`, `find` |
| A field of TOML or JSON | `yq '.package.version' Cargo.toml`, `jq` | reading the file |
| What changed | `git --no-pager diff --stat`, then the one diff needed | the whole diff |
