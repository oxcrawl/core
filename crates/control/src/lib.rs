//! Admit replicas write the frontier. Fetch replicas claim partitions and run
//! the pipeline. State keys live in SQLite on one machine and in TiKV across
//! machines. HTML, screenshots, PDF, and large page bodies live in the object
//! store: a local directory, or S3 when `CRAWL4RS_S3_BUCKET` is set. Without
//! TiKV the frontier stays in this process.

mod blob;
mod error;
mod frontier;
mod job;
mod ledger;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "tikv")]
mod tikv;
mod webhook;

pub use blob::{BlobStore, DirBlob};
pub use error::ControlError;
pub use frontier::{
    unix_ms,
    Frontier, FrontierItem, MemoryFrontier, PARTITIONS, LIVE_REFRESH_MS, CLAIM_REFRESH_MS,
    LEASE_RENEW_MS, MAX_REDELIVERIES, claim_needs_refresh, live_needs_refresh, partition_of, partitions,
};
pub use job::{
    CrawlEvent, CrawlHeader, CrawlProgress, CrawlSummary, ItemFinish, JobStore, PageWrite,
    SqliteJobs, StoredPage,
};
pub use ledger::{SqliteLedger, UsageLedger};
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
        std::fs::create_dir_all(data_dir)?;
        let blobs = open_blobs(data_dir).await?;
        #[cfg(feature = "tikv")]
        if let Ok(pd) = std::env::var("OXCRAWL_TIKV_PD")
            .or_else(|_| std::env::var("CRAWL4RS_TIKV_PD"))
        {
            if !pd.is_empty() {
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
        Ok(Self {
            jobs: Arc::new(SqliteJobs::open(data_dir.join("jobs.sqlite"))?),
            blobs,
            frontier: Arc::new(MemoryFrontier::new()),
            ledger: Arc::new(SqliteLedger::open(data_dir.join("billing.sqlite"))?),
        })
    }
}

async fn open_blobs(data_dir: &Path) -> std::io::Result<Arc<dyn BlobStore>> {
    #[cfg(feature = "s3")]
    if let Ok(bucket) = std::env::var("CRAWL4RS_S3_BUCKET") {
        if !bucket.is_empty() {
            let blobs =
                S3Blob::from_env(&bucket).map_err(|err| std::io::Error::other(err.to_string()))?;
            return Ok(Arc::new(blobs));
        }
    }
    Ok(Arc::new(DirBlob::open(data_dir.join("objects"))?))
}
