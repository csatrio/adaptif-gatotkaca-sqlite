//! The writer thread: its queue, its replies, its faults, and its end.

mod callbacks_and_shutdown;
mod exit_and_open;
mod faults;
mod queue;
mod reply;
mod wal_frames;
