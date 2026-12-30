# TODO

Pending across the repository, one item per line, with what it waits on.

- Measure the stored closures as `Box<dyn ..>` against commit 944359c (`transaction`, and the setup of a connection): one box and one call through a pointer, as before, so no difference is expected, and none is measured. The benchmarks run no closure on the writer: it needs one that does. Waits on the owner's word.
- Release what `CHANGELOG.md` lists under Unreleased (it is breaking: 0.9.0). Waits on the owner.
