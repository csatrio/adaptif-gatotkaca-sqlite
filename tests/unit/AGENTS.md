# AGENTS.md: unit tests

Scope: `tests/unit/`, tests of private code. Above it: [tests](../AGENTS.md), [root](../../AGENTS.md).

- A folder for each folder of `src/`, a file for each of its files.
- The binary is the library compiled again from its sources (`unit_suite.rs`): a path is `crate::queue::..`.
- Only what the public API cannot show. Anything else goes in a category.
- Errors, replies and interleavings of threads: with the stand-in for the writer (`writing/stand_in.rs`), which needs no
  SQLite. After a change to the queue, the replies or the futures: `just miri-stand-in`.
- The layer over the WAL file, on a VFS of the test's: `just miri-wal-file`.
- What a test needs of the library becomes `pub(crate)`, never `pub`.
- A field `unsafe` code relies on stays private: observe it from outside, as `settings/setup.rs` counts what is freed.
