# adaptif-gatotkaca-sqlite: instructions for agents

These instructions are for changing this repository. What the crate does, and how an application uses it (install,
API, transactions, sessions, async, read modes, errors), is in [README.md](README.md). Usage recipes belong in the
README; rules for working on the code belong here.

## Gate and commands

- `just verify` is the done gate: format check, clippy with `-D warnings`, the shell lint, and the tests. Run it
  before you report work as finished, and report what it printed.
- While editing: `just check` (format check, clippy, shell lint), `just test`, `just test-watch <filter>` for one
  test, `just fmt` to format, `just build` to build.
- Benchmarks are ignored tests: `cargo test --release --test <name> -- --ignored --nocapture` (names in README.md).
- `scripts/standalone-check.sh` copies the repo alone to a scratch directory and checks it there (it needs `jq`). Run
  it after changing dependencies or manifests.
- The toolchain is pinned in `rust-toolchain.toml`. Don't change the pin in an unrelated change.
- `Cargo.lock` is git-ignored, so every fresh checkout resolves dependencies again.

## Known flaky test

`dead_writer_reports_writer_dead_instead_of_hanging` (`tests/test_sqlite_features.rs`) sometimes waits out its 20 s
limit and fails: about 2 runs in 10 on the 0.15 baseline. If it fails, rerun it and say which run failed. Don't report
the gate as green on a run where it failed.

## Code rules

- No `Mutex`, `RwLock`, `Condvar`, `parking_lot` or `once_cell` on the read or write path. Concurrency uses atomics,
  the Treiber channel, `reply_channel` and `GkReaderPool` (built on `GkTreiberMpmc`).
- A closure passed to `transaction`, or to the `read` and `*_async` jobs, must not call back into the same
  `GkSqliteDb`. Writer-side closures use the `conn` they receive.
- A write error is final. Don't add retries to the write path. The crate never retries reads itself.
- The statement cache holds 256 statements per connection (`STATEMENT_CACHE_CAPACITY`). rusqlite's default of 16
  thrashes; don't lower it.
- The public API is a compatibility surface. Crate-defined public types carry the `Gk` prefix. `tests/api_surface.rs`
  must keep compiling. When a public path changes on purpose, update that test and add the change to CHANGELOG.md.
- `dyn` is not allowed. Don't write `dyn Trait` or `dyn Fn` in new code, in the crate, its tests or its benches. Where
  a trait object seems to be needed, write an inline `macro_rules!` inside the function or module that uses it instead:
  the macro expands to the concrete types, so the compiler sees no trait object. Agents are encouraged to do this.
  Exception: a signature the standard library fixes, such as `std::error::Error::source`, must keep its `dyn`.
  The crate already has `dyn` uses (for example `GkReadMode::Custom`, the connection hook and the job boxes). They
  predate this rule. Don't add new ones, and change an existing one only in a change of its own.

## Layout

The source is flat at the repository root. `lib.rs` is the crate root (`[lib] path` in `Cargo.toml`).

- `config.rs`: the builder, presets and `GkSqliteConfig`.
- `pragma.rs`: typed, validated pragmas.
- `writer.rs`: the writer thread.
- `reader.rs`: the thread-local read connection.
- `router.rs`: read and write classification.
- `queue.rs`: the writer queue (the Treiber channel).
- `reply.rs`: the lock-free reply oneshot.
- `counter.rs`: values, parameters, the write outcome and the commit counter.
- `executor.rs`: `GkReaderExecutor`, `GkReadJob` and the inline executor.
- `pool.rs`: `GkReaderPool`.
- `async_api.rs`: `GkSqliteFuture` and the `*_async` methods.
- `tokio_executor.rs`: `GkTokioExecutor` (feature `tokio`).
- `sqltext.rs`: `GkSqlText`.
- `error.rs`: `GkSqliteErrorEnum`.
- `tests/`: integration tests and benchmarks. `Cargo.toml` sets `autotests = false`, so every test file needs its own
  `[[test]]` entry.

## Lint and format

- Lint levels live in the `[lints]` tables of `Cargo.toml`. Don't silence a lint with `#[allow]` or a flag. Fix the
  code, or say why it can't be fixed.
- `undocumented_unsafe_blocks` is not enabled yet: `reply.rs` has an `unsafe impl Send` without a SAFETY comment of
  its own. Add that comment, then enable the lint in `Cargo.toml`.
- `missing_docs` is not enabled: about 135 public items have no docs. Enabling it means documenting them first.
- Formatting is rustfmt at the default width. `rustfmt.toml` sets only the edition. Don't reformat the tree in an
  unrelated change.
- Shell scripts use `shfmt -i 4 -ci` and must pass shellcheck.

## Documents

- `README.md`: the usage recipe, configuration, benchmarks and tests. Update it when the public API or its behaviour
  changes.
- `CHANGELOG.md`: add user-visible changes to the `Unreleased` section.
- This file holds rules for agents. Don't put usage recipes here.
