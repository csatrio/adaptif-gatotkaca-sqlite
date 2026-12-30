# docs/

The index of this repository's documents. How they are kept: `AGENTS.md`, "Documents". The rules for agents are in an
`AGENTS.md` for each folder that has its own, listed in the root one.

## The library
| Document | Holds |
|---|---|
| [../README.md](../README.md) | for users: install, API, configuration, benchmarks, the list of tests |
| [../DESIGN.md](../DESIGN.md) | the architecture and its reasons |
| [../RUSQLITE_PARITY.md](../RUSQLITE_PARITY.md) | how it compares with rusqlite, and where it misses the design goals |
| [../CHANGELOG.md](../CHANGELOG.md) | what each release changed |

## Repository-wide
| Document | Holds |
|---|---|
| [QA.md](QA.md) | the decisions that hold now, with their reasons |
| [GOTCHAS.md](GOTCHAS.md) | traps of the build, the tools and the code, and what prevents each |
| [TODO.md](TODO.md) | what is pending |
| [NOTES.md](NOTES.md) | what fits none of the others |

## Modules
| Module | Covers | Documents |
|---|---|---|
| `tests` | `tests/`, the test crate | [ARCHITECTURE](tests/ARCHITECTURE.md), [GOTCHAS](tests/GOTCHAS.md), [QA](tests/QA.md), [TODO](tests/TODO.md), [CHANGELOG](tests/CHANGELOG.md), [NOTES](tests/NOTES.md) |
