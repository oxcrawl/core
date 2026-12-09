//! Cluster state in TiKV. Large page bodies and binaries stay in the object store.
//!
//! `c4/c` crawl meta, `c4/n` crawl counters, `c4/seq/p` and `c4/seq/e` sequences,
//! `c4/i` idempotency, `c4/t` tenant index, `c4/p` page meta, `c4/e` events,
//! `c4/s` seen URLs, `c4/d` finished items, `c4/f` queued URLs, `c4/w` leases,
//! `c4/x` per-crawl frontier index, `c4/claim` partition owners, `c4/live`
//! replica heartbeats, `c4/rate` per-host tokens. `c4/u` is the usage ledger.
//! Crawl execution does not read the ledger.
//!
//! This module declares the key layout and projections. The store implementation
//! lives in [`store`].

mod frontier_keys;
mod projections;
mod public_archive;
mod publisher;
mod store;

pub use store::{DailyUsage, TikvStore};

// Child modules already name these through the parent. Visibility stays inside
// the control crate; the functions themselves remain in the store leaf.
pub(in crate::tikv) use store::{
    ControlError, Transaction, key_text, prefix_end, txn_error, txn_get, txn_put, unix_ms,
};
