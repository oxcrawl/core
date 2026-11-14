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
pub struct DirBlob {
    root: PathBuf,
}

#[cfg(any(test, feature = "local"))]
impl DirBlob {
    pub fn open(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn path(&self, key: &str) -> Result<PathBuf, ControlError> {
        if key.is_empty() || key.contains("..") || key.contains('/') || key.contains('\\') {
            return Err(ControlError::msg("invalid object key"));
        }
        Ok(self.root.join(key))
    }
}

#[cfg(any(test, feature = "local"))]
#[async_trait]
impl BlobStore for DirBlob {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        let path = self.path(key)?;
        let bytes = bytes.to_vec();
        tokio::task::spawn_blocking(move || std::fs::write(path, bytes))
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?
            .map_err(ControlError::from)
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
        let path = self.path(key)?;
        tokio::task::spawn_blocking(move || {
            if !path.exists() {
                return Ok(None);
            }
            std::fs::read(path).map(Some).map_err(ControlError::from)
        })
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
    }

    async fn delete(&self, key: &str) -> Result<(), ControlError> {
        let path = self.path(key)?;
        tokio::task::spawn_blocking(move || match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(ControlError::from(err)),
        })
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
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
        assert!(blobs.put("../etc", b"no").await.is_err());
    }
}
