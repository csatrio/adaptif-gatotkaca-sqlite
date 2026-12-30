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
2. **NO LEAKS** (the rule under "Code rules").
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

- No way for a caller to be handed `SQLITE_BUSY`. Every SQLite error becomes the crate's through
  `From<rusqlite::Error>` (`error.rs`), which turns it into `Timeout`: never build `SqliteError(..)` around an error
  from SQLite by hand. Mapping is the last line, not the fix: first make the busy condition impossible, then wait it out.
- Whatever may write takes the write lock when its transaction begins (`IMMEDIATE`), so that it waits there and cannot
  fail to upgrade later.
- Every write goes through the writer's connection. Don't add a second writing connection. (A write run on the calling
  thread through the writer's seat uses that same connection: see `src/AGENTS.md`, "Code rules".)
- Writes share commits. A change that gives writes a commit of their own, or commits the batch early, costs throughput:
  justify it with a measurement, or don't make it. The one such case today is the writer's seat: a write run on the
  calling thread commits alone, which is measured to beat two thread hand-offs while the writer has nothing else to
  do (README, "Benchmarks").
- Anything that runs on the writer thread and is not the crate's own (a closure, a waker, a reply's wake or drop, a
  hook's or a captured value's destructor) runs through `contain` (`contain.rs`), which also drops the panic payload
  safely. The writer loop has a net under that (`recover` in `writer.rs`). Don't rely on the net for code you can
  name, don't call user code on the writer thread outside one, and don't add a panic (`unwrap`, `expect`, indexing)
  to the writer's own code.
- Measure before and after any change to the read or write path (`sqlite_bench_vs_rusqlite`, and `sqlite_bench_read_pool`, in `tests/`),
  on a quiet machine, and report both. "Should be faster" is not a result.
- `tests/goals/design_goals.rs` holds the goals' tests. They are never weakened to make a change pass.
- The code does not meet every goal everywhere today. The gaps are listed in `RUSQLITE_PARITY.md`, "Where the code
  misses the goals today": don't widen them, and take a gap off the list only with a test that shows it closed.

# Precedence

A request from the user in the conversation wins over this file. Where it asks for something this file forbids, do what
was asked and say which rule was set aside. This file wins over any skill. `src/`, `src/contracts/`, `src/helpers/` and `tests/` have an
`AGENTS.md` of their own, which adds that folder's rules and wins for work inside it; the capital letters above are the exception: no
nested file and no skill changes them.

**Conflicts.** When two rules or documents disagree and that order does not settle it, do not follow the first one read
and do not pick silently. Prefer the more specific, the newer, the one with a recorded reason (`docs/QA.md`), and say in a
line which was set aside and why. When the reasons are equal, or the choice would change a decision of the owner's, ask.
Correct a document that lost because it had gone stale, in the same change.

# Description

A Rust library: SQLite with one writer thread and a reader for each thread that reads. One Cargo workspace of two
members: the root package, `adaptif-gatotkaca-sqlite`, which is the one crate published to crates.io, and `tests/`, which
is never published.

These instructions are for changing this repository. Why the crate is built the way it is (one writer, batches,
routing, the seat, who holds a transaction, the read path, containment, ownership) is in [DESIGN.md](DESIGN.md): read
it before changing the read or write path. How an application uses the crate (install, API, transactions, sessions,
async, errors) is in [README.md](README.md). See "Documents" at the end for what goes where.

## Taking a request

Identify the context, the goal, the constraints and the acceptance criteria. Do not invent requirements; ask when an
ambiguity changes the implementation.

## Layout

- `src/`: the library, a folder for each part. Rules and the list of files: `src/AGENTS.md`. Read it before touching
  anything there.
- `tests/`: every integration test and benchmark. Rules: `tests/AGENTS.md`.
- `Cargo.toml`: the root package and the workspace: versions (`[workspace.dependencies]`), profiles and lint levels, once
  for both members. A member takes a version with `{ workspace = true }` and never pins one of its own. A
  dev-dependency carries a comment saying what std cannot do.
- `docs/`: see "Documents".
- `scripts/`: `standalone-check.sh` (below), `format_hook.sh`, behind `just format-file`, and `check_modules.py`, which
  finds import cycles, helpers outside `src/helpers/` and shared types outside `src/contracts/` (`just check-modules`, part of `just check`; it needs `python3`).
- `temporary_planning/`: work plans, untracked by git.

## Gate and commands

- `just verify-quick` is the done gate: format check, clippy with `-D warnings` (with no features, with all of them, and
  with each feature that gates code on its own), the module and contract checks, the shell lint, and the tests with all
  features but the two that take 10 s each. Run it once before you report work as finished, and report what it printed.
- `just verify` is the full gate: the same with every test, with all features and then with none. Run it only when the owner
  asks for it, or before preparing a release (owner). Say in the report that the full gate was not run.
- Code behind a feature is built only with it: gate tests of it with the same `#[cfg(feature = ..)]`. A feature turns on
  the crate features its rusqlite feature turns on.
- While editing: `just check`, `just test-quick`, `just test-watch <filter>` for one test, `just fmt` to format,
  `just build` to build.
- Benchmarks are ignored tests: `cargo test --release -p adaptif-gatotkaca-sqlite-tests --test <name> --
  --ignored --nocapture` (names in README.md).
- `scripts/standalone-check.sh` copies the repo alone to a scratch directory and checks it there (it needs `jq`). Run
  it after changing dependencies or manifests.
- The toolchain is pinned in `rust-toolchain.toml`. Don't change the pin in an unrelated change.
- `Cargo.lock` is git-ignored, so every fresh checkout resolves dependencies again.

## Commits

- Commit finished work without waiting to be asked (owner). Work with more than one phase gets a commit for each, made
  once `just verify-quick` passes on it; work that fails the gate is not committed. Pushing, merging to `main` and publishing
  still wait for the owner's word.
- Never commit `skills/`. It is untracked on purpose and must stay that way, whatever `.gitignore` says and whatever
  `git status` or `git add -A` suggests. Don't stage it, don't force-add it, and don't mention it in a commit. Check
  `git status` before committing, unstage `skills/` if it ever appears there, and stage explicit paths instead of the
  whole tree.

## Rules for all Rust code

Those of the library alone are in `src/AGENTS.md`, those of the tests in `tests/AGENTS.md`.

- No `std::sync::Arc`, in the crate or its tests. Shared ownership is intrusive: the shared struct has its own
  `refs: GkCount` field, implements the count with `intrusive_refcount!` (`refcount.rs`) and is held as
  `GkArc<ThatStruct>` (`adaptif-gatotkaca-arc`). Don't add a generic counted box, or a handle struct whose
  only field is the counted pointer. Tests rarely need either: use a `static` or `thread::scope`. The exception is a
  signature the standard library fixes, such as `Wake`, which takes an `Arc`.
- `dyn` is not allowed. Don't write `dyn Trait` or `dyn Fn` in new code, in the crate, its tests or its benches. Where
  a trait object seems to be needed, write an inline `macro_rules!` inside the function or module that uses it instead:
  the macro expands to the concrete types, so the compiler sees no trait object. Agents are encouraged to do this.
  The one exception is a signature the standard library fixes, which must keep its `dyn`: today that is only
  `std::error::Error::source`. A closure that must be stored (a hook, the transaction body) goes in a type made by
  `erased_closure!` (`erased.rs`).
- Order the fields of every struct from the largest to the smallest, so any padding sits at the end. Judge a field by
  the size of its own type: `&T`, `Box<T>` and counted pointers are pointer-sized, not the size of `T`. Ties may be in
  any order; keep related fields next to each other. New structs are written ordered, and a struct you touch is
  reordered in the same change. This applies to the crate, its tests and its benches. The exceptions: a type whose
  layout is fixed by attribute, such as a `#[repr(transparent)]` newtype, and `GkScratch` in `tests/parity/connection.rs`,
  whose fields are in drop order so that the database closes before its directory is removed.

## Lint and format

- After an edit, `just format-file <file>` formats that file (`*.rs`, `*.sh`) as the gate wants it; `just fmt` formats
  everything. Files of any other kind are written by hand.
- Lint levels live in the `[lints]` tables of `Cargo.toml`, except the ban of `unwrap` and `expect`, which leaves tests
  out and so is an attribute in `lib.rs`. Don't silence a lint with `#[allow]` or a flag. Fix the
  code, or say why it can't be fixed.
- `missing_docs` is not enabled: about 135 public items have no docs. Enabling it means documenting them first.
- Formatting is rustfmt at the default width. `rustfmt.toml` sets only the edition. Don't reformat the tree in an
  unrelated change.
- Shell scripts use `shfmt -i 4 -ci` and must pass shellcheck.

## Documents

Read them before an architectural change, and update them in the change that makes them untrue. The index is
`docs/README.md`.

- `DESIGN.md`: the design and its reasons. Update it when a change alters the shape it describes (a new thread, queue,
  connection, way of committing or of holding the writer); keep the rules here and the usage in the README.
- `README.md`: the usage recipe, configuration, benchmarks and tests. Update it when the public API or its behaviour
  changes.
- `RUSQLITE_PARITY.md`: how transactions and commits compare with rusqlite, and where the code misses the design goals.
  Update it with any change to either.
- `CHANGELOG.md`: add user-visible changes to the `Unreleased` section.
- `docs/QA.md`: the decisions that hold now, each with its reason. `docs/GOTCHAS.md`: crashes, hangs and traps, each with
  what prevents it; add one for each you fix. `docs/TODO.md`: what is pending, and what it waits on; a line goes when it
  is done. `docs/NOTES.md`: what fits none of the others.
- `docs/tests/`: the same for the test crate, with its `ARCHITECTURE.md` and its own `CHANGELOG.md`. The library's are the
  files above; `DESIGN.md` is its architecture.
- This file holds rules for agents. Don't put usage recipes here.

**Plans.** Work that needs a decision of the owner's, changes a public interface or has more than one phase gets a plan:
`temporary_planning/<topic>.md`. A decision that outlives the work goes to `docs/QA.md`.

| Problem | Read |
|---|---|
| Why the writer, the seat, a batch or a reader works as it does | `DESIGN.md` |
| A difference from rusqlite | `RUSQLITE_PARITY.md`, then a case in `tests/parity/` |
| A build, a tool or the machine behaves oddly | `docs/GOTCHAS.md` |
| A test hangs, or fails only beside others | `docs/tests/GOTCHAS.md` |
| Why something was decided | `docs/QA.md`, `docs/tests/QA.md` |

## Skills

The gatotkaca skills academy is a separate checkout of guidance pages, read in place: nothing from it is copied here. A
skill is a page applied in the session by reading it; nothing launches it. Find the academy with
`git config --get gatotkaca.academy` (or `$GATOTKACA_ACADEMY`), then `<academy>/scripts/guide.sh skills .` prints which
page fits which kind of change, and `<academy>/scripts/router.sh <words>` finds the page and the sections for a task. Read
the page when the change matches, before you start, and no more than the task needs. The rule files here outrank every
page.

## Tools

| Need | Use | Instead of |
|---|---|---|
| Search contents, find files | `rg -n 'pattern'`, `fd name` | `grep -r`, `find` |
| A field of TOML or JSON | `yq '.package.version' Cargo.toml`, `jq` | reading the file |
| What changed | `git --no-pager diff --stat`, then the one diff needed | the whole diff |
| Any workflow | `just <recipe>` | retyping its commands |

Prefer the recipes to a bare `cargo`: they set `sccache` and `mold`, and changing between the two rebuilds everything
(`docs/GOTCHAS.md`).
