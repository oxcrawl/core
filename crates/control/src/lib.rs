//! Job records, object bodies, and the host-sharded frontier.
//!
//! One machine uses SQLite, a local directory, and an in-memory frontier.
//! A cluster uses Postgres, S3, and NATS JetStream through the same traits.
//! Interactive page fetches do not enter the frontier.

mod blob;
mod error;
mod frontier;
mod job;
#[cfg(feature = "nats")]
mod nats;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "s3")]
mod s3;
mod webhook;

pub use blob::{BlobStore, DirBlob};
pub use error::ControlError;
pub use frontier::{Frontier, FrontierItem, MemoryFrontier};
pub use job::{CrawlEvent, CrawlHeader, JobStore, SqliteJobs, StoredPage};
#[cfg(feature = "nats")]
pub use nats::NatsFrontier;
#[cfg(feature = "postgres")]
pub use postgres::PostgresJobs;
#[cfg(feature = "s3")]
pub use s3::S3Blob;
pub use webhook::{deliver, sign};

use std::path::Path;
use std::sync::Arc;

pub struct Plane {
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
}

impl Plane {
    pub async fn open(data_dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let jobs = open_jobs(data_dir).await?;
        let blobs = open_blobs(data_dir).await?;
        let frontier = open_frontier().await?;
        Ok(Self { jobs, blobs, frontier })
    }
}

async fn open_jobs(data_dir: &Path) -> std::io::Result<Arc<dyn JobStore>> {
    #[cfg(feature = "postgres")]
    if let Ok(url) = std::env::var("CRAWL4RS_DATABASE_URL") {
        if url.starts_with("postgres") {
            let jobs = PostgresJobs::connect(&url)
                .await
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            return Ok(Arc::new(jobs));
        }
    }
    Ok(Arc::new(SqliteJobs::open(data_dir.join("jobs.sqlite"))?))
}

async fn open_blobs(data_dir: &Path) -> std::io::Result<Arc<dyn BlobStore>> {
    #[cfg(feature = "s3")]
    if let Ok(bucket) = std::env::var("CRAWL4RS_S3_BUCKET") {
        if !bucket.is_empty() {
            let blobs = S3Blob::from_env(&bucket)
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            return Ok(Arc::new(blobs));
        }
    }
    Ok(Arc::new(DirBlob::open(data_dir.join("objects"))?))
}

async fn open_frontier() -> std::io::Result<Arc<dyn Frontier>> {
    #[cfg(feature = "nats")]
    if let Ok(url) = std::env::var("CRAWL4RS_NATS_URL") {
        if !url.is_empty() {
            let shard = std::env::var("CRAWL4RS_SHARD")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            let frontier = NatsFrontier::connect(&url, shard)
                .await
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            return Ok(Arc::new(frontier));
        }
    }
    Ok(Arc::new(MemoryFrontier::new()))
}
