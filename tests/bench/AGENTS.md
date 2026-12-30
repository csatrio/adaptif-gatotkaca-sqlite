# AGENTS.md: benchmarks

Scope: `tests/bench/`. Above it: [tests](../AGENTS.md), [root](../../AGENTS.md).

| Target | File | Measures |
|---|---|---|
| `sqlite_bench_vs_rusqlite` | `vs_rusqlite.rs` | this crate against plain `rusqlite`; spinning and CPU use last |
| `sqlite_bench_read_pool` | `read_pool.rs` | reads on a pool beside reads on the calling thread |
| `sqlite_bench_write_path` | `write_path.rs` | write throughput |

```sh
cargo test --release -p adaptif-gatotkaca-sqlite-tests --test <target> -- --ignored --nocapture
```

- Run them only when asked, on an idle machine.
- A change to the read or write path is measured before and after, both reported. Not measured yet: a line in `docs/TODO.md`. "Should be faster" is not a result.
- Compare ratios to rusqlite within one run: absolute numbers swing.
- Each is an ignored test. No `Mutex`.
