//! Admit writes the frontier. Fetch replicas claim partitions and run one page
//! at a time. Quotas stay on the gateway. This service only reports a finished page.
//!
//! The worker implementation lives in [`crawl`]. This module only declares the
//! pieces and re-exports them.

pub(crate) mod direct_page;
mod discovery;
mod fenced_write;
mod lane_assignments;
pub(crate) mod metrics;
mod page_bodies;
mod page_list;
mod result_wait;
#[cfg(test)]
mod test_support;
mod trial;

mod crawl;

#[cfg(test)]
use crawl::spec_from;
pub use crawl::*;
use crawl::{
    AdmissionKind, CrawlSpec, DRAIN_GRACE, StoredPage, lane_concurrency, lane_of, lease_rejected,
    single_page_config,
};
