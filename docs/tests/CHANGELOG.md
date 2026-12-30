# tests: changelog

What the test crate changed, newest first; and the decisions it retired. Releases are in the project's `CHANGELOG.md`.

## Changes

### 2026-12-30
- Added: `fixtures/`, with the engine loaded once for a run; `just test-quick`.
- Changed: `pool-tests/` and the library's `tests/` became this crate, a member of the workspace, with a folder for each
  category. The integration tests are one binary.
- Changed: the test of a cancelling progress handler is three, which run beside each other, their cases in eight lanes.
  All three fail on f20c79b, which has the bugs they are for.
- Removed: the targets `sqlite_features`, `sqlite_parity` and the like. A filter takes their place: `parity::`.

## Retired decisions

None yet.
