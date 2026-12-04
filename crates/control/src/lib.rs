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
pub use lease::with_item_lease;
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
    MAX_REDELIVERIES, PARTITIONS, StoppedDelivery, claim_needs_refresh, live_needs_refresh,
    partition_of, partitions, unix_ms,
};
pub use job::PublicSigningRecord;
pub use job::{
    AuditAnchorClaim, AuditCursor, CrawlEvent, CrawlHeader, CrawlListingScope, CrawlProgress,
    CrawlSummary, DepartureEvidence, ItemFinish, JobStore, PageUsage, PageWrite, PublicDeparture,
    StoredPage, approved_policy_binding,
};
#[cfg(any(test, feature = "local"))]
pub use ledger::PostgresLedger;
pub use ledger::UsageLedger;
#[cfg(feature = "s3")]
pub use s3::S3Blob;
#[cfg(feature = "tikv")]
pub use tikv::TikvStore;
pub use webhook::{deliver, sign};

use std::sync::Arc;

pub struct Plane {
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
    /// Daily usage counters. Crawl rows and the frontier do not read this.
    pub ledger: Arc<dyn UsageLedger>,
}

#[cfg(all(feature = "tikv", feature = "s3"))]
impl Plane {
    pub async fn open_regional(contract: ClusterContract) -> std::io::Result<Self> {
        Self::open_regional_with_blobs(contract, S3Blob::from_regional_env).await
    }

    pub async fn open_regional_signer(contract: ClusterContract) -> std::io::Result<Self> {
        Self::open_regional_with_blobs(contract, S3Blob::from_regional_audit_env).await
    }

    async fn open_regional_with_blobs(
        contract: ClusterContract,
        build_blobs: fn(&str, &str) -> Result<S3Blob, ControlError>,
    ) -> std::io::Result<Self> {
        let pd = regional_setting("OXCRAWL_TIKV_PD", "CRAWL4RS_TIKV_PD")?;
        let bucket = regional_setting("OXCRAWL_S3_BUCKET", "CRAWL4RS_S3_BUCKET")?;
        let blobs = Arc::new(
            build_blobs(&bucket, &contract.region).map_err(std::io::Error::other)?,
        );
        let store = Arc::new(
            TikvStore::connect_regional(&pd, contract)
                .await
                .map_err(std::io::Error::other)?,
        );
        Ok(Self {
            jobs: store.clone(),
            blobs,
            frontier: store.clone(),
            ledger: store,
        })
    }
}

#[cfg(all(feature = "tikv", feature = "s3"))]
fn regional_setting(name: &str, legacy: &str) -> std::io::Result<String> {
    std::env::var(name)
        .or_else(|_| std::env::var(legacy))
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("regional worker requires {name}"),
            )
        })
}
