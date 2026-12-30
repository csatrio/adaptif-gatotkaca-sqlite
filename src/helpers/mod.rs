//! What belongs to no part of the crate alone. It imports nothing of the crate but itself and the contracts it keeps, so
//! that every part may import it (`AGENTS.md` here; `scripts/check_modules.py` checks it).

pub(crate) mod blocking;
pub(crate) mod channel;
pub(crate) mod connection;
pub(crate) mod contain;
pub(crate) mod foldhash;
pub(crate) mod memchr;
pub(crate) mod path;
pub(crate) mod refcount;
pub(crate) mod simdutf8;
pub(crate) mod sql;
pub(crate) mod sqlscan;
pub(crate) mod text;
pub(crate) mod u64map;
