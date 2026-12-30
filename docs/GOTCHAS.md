# GOTCHAS

Traps of the build, the tools and the code, each with what prevents it. The test crate's own are in `docs/tests/GOTCHAS.md`.

| Symptom | Cause | What prevents it |
|---|---|---|
| A small edit rebuilds everything | `just` sets `RUSTFLAGS` (mold) and `RUSTC_WRAPPER` (sccache), a bare `cargo` does not: each change between the two is a new set of flags | Use the recipes, or export what `just --evaluate` prints |
| A new constant or message is "never used", with some features only | It is used only behind a feature | Give it the `#[cfg]` of the code that uses it; `just check` tries each feature alone |
| A log filter by module matches nothing after 0.8.0 | A record's target is the module's real path, with its folder: `adaptif_gatotkaca_sqlite::writing::writer` | Filter by the crate's name |
| A new file is missing from the published crate | `include` in `Cargo.toml` is a list of what to take | Library code goes under `src/`; `cargo package --list` shows what is sent |
