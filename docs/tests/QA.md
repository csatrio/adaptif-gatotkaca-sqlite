# tests: QA, design decisions

The decisions that hold now, each with its reason. A retired one is listed in `CHANGELOG.md`.

| Id | Date | Decision | Why |
|---|---|---|---|
| T1 | 2026-12-30 | One test crate, a folder for each category, shared code in `fixtures/` (owner). | One place to look; and the library has no dependency for a test's sake, not even a dev-dependency on a thread pool. |
| T2 | 2026-12-30 | The integration tests are one binary. | They overlap instead of running file by file: 66 s became 12 s, with T3 and T4. |
| T3 | 2026-12-30 | The databases are in memory where the system has such a folder. | SQLite waits for the disk at every checkpoint and close: opening, using and dropping one took 5.2 ms on the disk, 1.4 ms in memory. |
| T4 | 2026-12-30 | SQLite is built optimised in the dev profile. | The tests that keep it busy wait for it. |
| T5 | 2026-12-30 | The engine is shared only by tests that read, or write to tables of their own name. | Any other holds the one writer, or changes what the next test sees. Sharing saves about 1 ms a test. |
| T6 | 2026-12-30 | `just test-quick` leaves out the two tests of about 10 s; the full gate, `just verify`, runs them (owner). | One looks for a race over a fixed time, the other waits as long as rusqlite does: shorter, they would prove less. |
| T7 | 2026-12-30 | No test is in `src/`; those of private code are in `unit/`, in a binary that compiles the library's sources (owner: that they are all in this crate; the way is an agent's). | Another crate sees only what is `pub`. A feature or a hidden module that opens the private parts would be published with them; compiling the sources again costs a few seconds and shows users nothing. |
