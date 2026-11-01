//! Conditional cache. Metadata lives in SQLite. Bodies are written with
//! `vmsplice`/`splice` when the kernel accepts them, then io_uring `Write`.

mod store;

pub use store::SqliteCache;
