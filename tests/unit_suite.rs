// The unit tests. This binary is the library compiled once more, from its own sources, with the tests of `unit/` in it: that
// is how they reach what is private, while `src/` holds no test and users see nothing they should not. `include!` takes no
// file that starts with inner attributes or `//!`, so `src/lib.rs` has neither.
include!("../src/lib.rs");

mod unit;
