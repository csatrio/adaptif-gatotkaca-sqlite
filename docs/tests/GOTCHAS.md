# tests: gotchas

| Symptom | Cause | What prevents it |
|---|---|---|
| A test fails only beside others | It sets something of the process, or counts on being alone: a logger sees every test's records | Act only on the test's own threads (`goals::design_goals` names its writer thread), or make it a binary in `process/` |
| Cases of one sweep disturb each other | They share a `static` that a callback reads | Give each lane its own state (`api::edges`, `GkCancel`) |
| Every test that uses the shared engine hangs, then times out | One of them began a transaction or a session on it, and holds the one writer | Such a test opens its own database; the head of `fixtures/mod.rs` lists which must |
| No room in `/dev/shm` (a container gives it 64 MB) | The databases are in memory | `TMPDIR=/tmp just test` |
| A folder is left in `/dev/shm` | The process was killed before it could remove it | Remove it by hand: `.tmp*` |
| A new feature's tests never run | The test crate does not pass that feature on | Add it to `[features]` in `tests/Cargo.toml` too |
