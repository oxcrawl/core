use crate::error::ControlError;
use async_trait::async_trait;
#[cfg(any(test, feature = "local"))]
use std::path::PathBuf;

#[async_trait]
pub trait BlobStore: Send + Sync {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError>;
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError>;
    async fn delete(&self, key: &str) -> Result<(), ControlError>;
    /// Bounded, lexically ordered object inventory for derived audit evidence, never task truth.
    async fn list_after(
        &self,
        _prefix: &str,
        _after: &str,
        _limit: usize,
    ) -> Result<Vec<String>, ControlError> {
        Err(ControlError::msg("object inventory unavailable"))
    }
}

#[cfg(any(test, feature = "local"))]
pub struct DirBlob(crawl4rs_fetch_uring::RingLocalObjects);

#[cfg(any(test, feature = "local"))]
impl DirBlob {
    pub fn open(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        crawl4rs_fetch_uring::RingLocalObjects::open(&root.into()).map(Self)
    }
}

#[cfg(any(test, feature = "local"))]
#[async_trait]
impl BlobStore for DirBlob {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        Ok(self.0.put(key, bytes).await?)
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
        Ok(self.0.get(key).await?)
    }

    async fn delete(&self, key: &str) -> Result<(), ControlError> {
        Ok(self.0.delete(key).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip_and_reject_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = DirBlob::open(dir.path()).unwrap();
        blobs.put("abc", b"hello").await.unwrap();
        assert_eq!(blobs.get("abc").await.unwrap().unwrap(), b"hello");
        assert!(blobs.get("missing").await.unwrap().is_none());
        let replacement = vec![b'x'; 256 * 1024];
        let (written, observed) = tokio::join!(blobs.put("abc", &replacement), blobs.get("abc"));
        written.unwrap();
        let observed = observed.unwrap().unwrap();
        assert!(observed == b"hello" || observed == replacement);
        assert_eq!(blobs.get("abc").await.unwrap().unwrap(), replacement);
        blobs.delete("abc").await.unwrap();
        blobs.delete("abc").await.unwrap();
        assert!(blobs.get("abc").await.unwrap().is_none());
        assert!(blobs.put("../etc", b"no").await.is_err());
    }
}
