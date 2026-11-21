//! Regional shared state: TiKV for tasks, ownership and usage; S3 for payloads.
//! The optional local control plane uses PostgreSQL for jobs and usage.
//! The default worker never falls back to local state.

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
pub use frontier::{
    CLAIM_REFRESH_MS, Frontier, FrontierItem, LEASE_RENEW_MS, LIVE_REFRESH_MS, MAX_REDELIVERIES,
    MemoryFrontier, PARTITIONS, claim_needs_refresh, live_needs_refresh, partition_of, partitions,
    unix_ms,
};
pub use job::{PublicDeparture, PublicSigningRecord};
pub use job::{
    AuditAnchorClaim, AuditCursor, CrawlEvent, CrawlHeader, CrawlProgress, CrawlSummary,
    ItemFinish, JobStore, PageWrite, StoredPage,
};
#[cfg(any(test, feature = "local"))]
pub use ledger::PostgresLedger;
pub use ledger::UsageLedger;
#[cfg(feature = "s3")]
pub use s3::S3Blob;
#[cfg(feature = "tikv")]
pub use tikv::TikvStore;
pub use webhook::{deliver, sign};

use std::path::Path;
use std::sync::Arc;

pub struct Plane {
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
    /// Daily usage counters. Crawl rows and the frontier do not read this.
    pub ledger: Arc<dyn UsageLedger>,
}

impl Plane {
    pub async fn open(data_dir: &Path) -> std::io::Result<Self> {
        let regional_blobs = open_regional_blobs()?;
        #[cfg(feature = "tikv")]
        if let Ok(pd) =
            std::env::var("OXCRAWL_TIKV_PD").or_else(|_| std::env::var("CRAWL4RS_TIKV_PD"))
        {
            if !pd.is_empty() {
                let blobs = regional_blobs.ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "regional worker requires OXCRAWL_S3_BUCKET",
                    )
                })?;
                let store = TikvStore::connect(&pd)
                    .await
                    .map_err(|err| std::io::Error::other(err.to_string()))?;
                let store = Arc::new(store);
                let jobs: Arc<dyn JobStore> = store.clone();
                let frontier: Arc<dyn Frontier> = store.clone();
                let ledger: Arc<dyn UsageLedger> = store;
                return Ok(Self {
                    jobs,
                    blobs,
                    frontier,
                    ledger,
                });
            }
        }
        #[cfg(any(test, feature = "local"))]
        {
            let dsn = std::env::var("OXCRAWL_LOCAL_POSTGRES").map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "local control storage requires OXCRAWL_LOCAL_POSTGRES",
                )
            })?;
            let ledger = Arc::new(PostgresLedger::open(&dsn).await?);
            return Ok(Self {
                jobs: Arc::new(PostgresJobs::open(&dsn).await?),
                blobs: match regional_blobs {
                    Some(blobs) => blobs,
                    None => Arc::new(DirBlob::open(data_dir.join("objects"))?),
                },
                frontier: Arc::new(MemoryFrontier::new()),
                ledger,
            });
        }
        #[cfg(not(any(test, feature = "local")))]
        {
            let _ = (data_dir, regional_blobs);
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "regional worker requires OXCRAWL_TIKV_PD; local storage is not compiled in",
            ))
        }
    }
}

fn open_regional_blobs() -> std::io::Result<Option<Arc<dyn BlobStore>>> {
    #[cfg(feature = "s3")]
    if let Ok(bucket) =
        std::env::var("OXCRAWL_S3_BUCKET").or_else(|_| std::env::var("CRAWL4RS_S3_BUCKET"))
    {
        if !bucket.is_empty() {
            let blobs =
                S3Blob::from_env(&bucket).map_err(|err| std::io::Error::other(err.to_string()))?;
            return Ok(Some(Arc::new(blobs)));
        }
    }
    Ok(None)
}
