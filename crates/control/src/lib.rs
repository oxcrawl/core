//! Regional shared state: TiKV for tasks, ownership and usage; S3 for payloads.
//!
//! The default features are `tikv` and `s3`. Enable both to open a regional
//! [`Plane`]. Enable `local` for the PostgreSQL, memory frontier, and filesystem
//! adapters used by development fixtures. The store traits are always available.

mod blob;
mod cluster;
pub use cluster::{
    CLUSTER_PROTOCOL, ClusterContract, configured_region, crawl_owner, regional_crawl_id,
};
mod error;
mod frontier;
mod job;
mod lease;
mod ledger;
#[cfg(any(test, feature = "local"))]
mod local_postgres;
#[cfg(any(test, feature = "local"))]
mod postgres_jobs;
#[cfg(any(test, feature = "local"))]
pub use postgres_jobs::PostgresJobs;
mod publisher;
pub use lease::{active_item_lane, with_item_lease};
pub use publisher::PublisherCommand;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "tikv")]
mod tikv;
mod webhook;

pub use blob::BlobStore;
#[cfg(any(test, feature = "local"))]
pub use blob::DirBlob;
pub use error::ControlError;
#[cfg(any(test, feature = "local"))]
pub use frontier::MemoryFrontier;
pub use frontier::{
    CLAIM_REFRESH_MS, Frontier, FrontierItem, FrontierPull, LEASE_RENEW_MS, LIVE_REFRESH_MS,
    MAX_REDELIVERIES, PARTITIONS, PartitionPullMetrics, StoppedDelivery, claim_needs_refresh,
    live_needs_refresh, partition_of, partitions, unix_ms,
};
pub use job::PublicSigningRecord;
pub use job::{
    AuditAnchorClaim, AuditCursor, CrawlEvent, CrawlHeader, CrawlListingScope, CrawlProgress,
    CrawlSummary, DepartureEvidence, EventWindow, ItemFinish, JobStore, PageUsage, PageWrite,
    PublicDeparture, StoredPage, approved_policy_binding,
};
#[cfg(any(test, feature = "local"))]
pub use ledger::PostgresLedger;
pub use ledger::UsageLedger;
#[cfg(feature = "s3")]
pub use s3::S3Blob;
#[cfg(feature = "tikv")]
pub use tikv::{DailyUsage, TikvStore};
pub use webhook::{deliver, sign};

mod plane;
pub use plane::Plane;
