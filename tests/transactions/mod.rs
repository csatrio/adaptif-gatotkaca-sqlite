//! Transactions, savepoints and shared commits, where they fail.

mod failed_statements;
mod guard_edges;
mod reader_and_release;
mod release_and_journal;
mod rollback_and_functions;
mod shared_commit;
