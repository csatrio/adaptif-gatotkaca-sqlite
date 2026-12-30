# TODO

Pending across the repository, one item per line, with what it waits on.

- Benchmark the change to the text helpers, constants and messages against commit 944359c (`sqlite_bench_vs_rusqlite`, `sqlite_bench_write_path`), and report both: `AGENTS.md` asks it of a change to the read or write path. Waits on the owner's word.
- Measure the move of the public API and of the types into `src/contracts/` in the same comparison: every call is still resolved at compile time and no body changed, so no difference is expected, and none is measured. Waits on the owner's word.
- Measure the stored closures as `Box<dyn ..>` in the same comparison (`transaction`, and the setup of a connection): one box and one call through a pointer, as before, so no difference is expected, and none is measured. Waits on the owner's word.
- Measure the copied foldhash in the same comparison: the hashes are the crate's, and a lookup alone took as long (11.3 against 11.2 ns). Waits on the owner's word.
- Measure the copied memchr in the same comparison. Alone, against the crate: six words in 48 to 4000 bytes take 0.66 to 0.98 of its time, one byte the same, a single `find` 0.8 (48 bytes) to 1.2. Waits on the owner's word.
- Measure the change from log lines to background errors in the same comparison: an ordinary write gains no work but a pointer passed along, and a pooled read one more reference count. Waits on the owner's word.
- Two `unreachable!` are left in `src/api/async_transaction.rs`. They can panic as `expect` does, but the rule does not name them: return an error instead? Waits on the owner's decision.
- Release what `CHANGELOG.md` lists under Unreleased (it is breaking: 0.9.0). Waits on the owner.
