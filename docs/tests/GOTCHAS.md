# tests: gotchas

| Symptom | Cause | What prevents it |
|---|---|---|
| A test fails only beside others | It sets something of the process, or counts on being alone: a panic hook sees every test's panics | Act only on the test's own threads, or make it a binary in `process/` |
| The whole run ends in `thread local panicked on drop, aborting`, with no test named | An `assert!` or `unwrap` in the destructor of a thread-local | Count or store there, and assert in the test (`writer/exit_and_open.rs`) |
| Cases of one sweep disturb each other | They share a `static` that a callback reads | Give each lane its own state (`api::edges`, `GkCancel`) |
| Every test that uses the shared engine hangs, then times out | One of them began a transaction or a session on it, and holds the one writer | Such a test opens its own database; the head of `fixtures/mod.rs` lists which must |
| No room in `/dev/shm` (a container gives it 64 MB) | The databases are in memory | `TMPDIR=/tmp just test` |
| A folder is left in `/dev/shm` | The process was killed before it could remove it | Remove it by hand: `.tmp*` |
| A new feature's tests never run | The test crate does not pass that feature on | Add it to `[features]` in `tests/Cargo.toml` too |
