# TODO

Pending across the repository, one item per line, with what it waits on.

- Measure the stored closures as `Box<dyn ..>` against commit 944359c (`transaction`, and the setup of a connection): one box and one call through a pointer, as before, so no difference is expected, and none is measured. The benchmarks run no closure on the writer: it needs one that does. Waits on the owner's word.
- Release what `CHANGELOG.md` lists under Unreleased (it is breaking: 0.9.0). Waits on the owner.
- io_uring for SQLite's file I/O: not now (owner, 2026-12-31). Measured on the Ryzen desktop with plain system calls, no io_uring code run: an insert of one client takes 14.7 us, of which two `pwrite` 2.6, six `fcntl` locks about 3.5 (io_uring has no operation for them) and checkpoints about 2.5. A hand-off to a sleeping thread and back takes 8.4 to 8.7 (std channels, a stand-in for a ring's thread), more than the writes it would take over. Not measured: a ring the writer thread owns, which needs no hand-off. If taken up: `adaptif-gatotkaca-iouring`, as an optional feature (Linux 6.13 or newer), first for the pages of a checkpoint. Waits on the owner's word.
- Checkpoints off the writer thread: with `wal_autocheckpoint` 0 an insert took 12.1 to 12.5 us instead of 14.7, and by that figure each checkpoint (about 4000 inserts) stops the writer for some 10 ms, a pause not measured itself. It needs a second connection, which `src/writing/AGENTS.md` forbids for writing, and proof that no caller sees `SQLITE_BUSY`. Waits on the owner's word.
