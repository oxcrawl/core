//! The regional job, blob, frontier, and ledger handles opened together.

use std::sync::Arc;

use crate::{BlobStore, Frontier, JobStore, UsageLedger};

/// Open stores for one region. Crawl rows and the frontier do not read the ledger.
pub struct Plane {
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
    /// Daily usage counters. Crawl rows and the frontier do not read this.
    pub ledger: Arc<dyn UsageLedger>,
}

#[cfg(all(feature = "tikv", feature = "s3"))]
impl Plane {
    /// Opens TiKV and S3 for `contract`'s region.
    ///
    /// # Errors
    ///
    /// Returns an error when the regional endpoints are missing or either store
    /// rejects the connection.
    pub async fn open_regional(contract: crate::ClusterContract) -> std::io::Result<Self> {
        crawl4rs_async::island::initialize();
        crawl4rs_async::island::spawn(async move {
            let pd = regional_setting("OXCRAWL_TIKV_PD", "CRAWL4RS_TIKV_PD")?;
            let bucket = regional_setting("OXCRAWL_S3_BUCKET", "CRAWL4RS_S3_BUCKET")?;
            let blobs = Arc::new(
                crate::S3Blob::from_regional_env(&bucket, &contract.region)
                    .map_err(std::io::Error::other)?,
            );
            let store = Arc::new(
                crate::TikvStore::connect_regional(&pd, contract)
                    .await
                    .map_err(std::io::Error::other)?,
            );
            Ok(Self {
                jobs: store.clone(),
                blobs,
                frontier: store.clone(),
                ledger: store,
            })
        })
        .await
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
