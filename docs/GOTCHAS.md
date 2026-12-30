# GOTCHAS

Traps of the build, the tools and the code, each with what prevents it. The test crate's own are in `docs/tests/GOTCHAS.md`.

| Symptom | Cause | What prevents it |
|---|---|---|
| A small edit rebuilds everything | `just` sets `RUSTFLAGS` (mold) and `RUSTC_WRAPPER` (sccache), a bare `cargo` does not: each change between the two is a new set of flags | Use the recipes, or export what `just --evaluate` prints |
| A new constant or message is "never used", with some features only | It is used only behind a feature | Give it the `#[cfg]` of the code that uses it; `just check` tries each feature alone |
| A new file is missing from the published crate | `include` in `Cargo.toml` is a list of what to take | Library code goes under `src/`; `cargo package --list` shows what is sent |
| SQLite is compiled although `default-features = false` is set, or `GK_SQLITE=system` | Another crate of the build turns `bundled` on, and features add up. `--all-features` does too | `tests/Cargo.toml` takes the library without its default; the recipes use `modern-full` there. `cargo tree -e features -i libsqlite3-sys` shows who asks |
