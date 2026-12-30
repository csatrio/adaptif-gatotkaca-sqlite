# QA: the decision log

The code and design decisions that hold now, each with its reason. One that changes gets a new entry; the old one is
removed from here and listed in `CHANGELOG.md`. Ids are never used again. The decisions behind the design goals are in
`AGENTS.md`, "Decided by the owner", and the reasons of the architecture in `DESIGN.md`: they are not repeated here.

| Id | Date | Decision | Why |
|---|---|---|---|
| Q1 | 2026-12-30 | No `format!` or `write!` in the library's own code (owner). One `write!` is left, in `push_real`, for a real that is not whole. | Formatting calls a function pointer for each value and may grow the string several times. The one left gives the standard library's shortest digits: another way is a new dependency, or digits of our own that may be wrong. |
| Q2 | 2026-12-30 | No `unwrap()` or `expect()` outside tests; only the owner allows an exception (owner). | A panic on the writer thread fails every caller for good. |
| Q3 | 2026-12-30 | Fixed error messages are constants of `error.rs`, and do not allocate (owner). | A failure costs no allocation, and every message is found in one place. |
| Q4 | 2026-12-30 | Every other constant string is in `src/helpers/constants.rs`, once (owner). | One spelling of each. |
| Q5 | 2026-12-30 | Digits become a `&str` through `utf8` (`src/helpers/text.rs`) (`simdutf8` from 32 bytes), not `from_utf8_unchecked` (owner). | No `unsafe` for it; the check is cheap. |
| Q6 | 2026-12-30 | If the writer's seat comes back empty, the writer logs it and stops, and callers get `WriterDead`. | It cannot go on without its connection, and a panic there would escape the net around the loop. |
| Q7 | 2026-12-30 | One crate is published, `adaptif-gatotkaca-sqlite`; its folders are private modules and every public path is re-exported at the root (owner: the one crate, the folders). | The files are sorted by part, and no user's `use` changes. |
| Q8 | 2026-12-30 | Every function and method that crosses the crate's boundary is one of a trait in `src/contracts/`; the types carry only data (owner: the contracts, and that this may break users). There are no inherent copies of them: `just check` refuses a `pub fn` elsewhere. | What the crate promises is in one place, apart from how it is kept, and users' code can be written against it. An inherent copy would be a second way in. The price is an import, and that `const fn` is not possible in a trait. |
| Q9 | 2026-12-30 | Every helper is in `src/helpers/`, which imports nothing of the rest of the crate, and no two files import each other, directly or in a circle; `scripts/check_modules.py` checks it (owner). What `src/contracts/` imports is left out. | A helper is found in one place and written once, and a file can be read and changed knowing only what is below it. The contracts are declared over the types that implement them: that circle is what a contract is. |
