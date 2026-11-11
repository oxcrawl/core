use crate::blob::BlobStore;
use crate::error::ControlError;
use async_trait::async_trait;
use bytes::Bytes;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use std::sync::Arc;

pub struct S3Blob {
    store: Arc<dyn ObjectStore>,
}

impl S3Blob {
    pub fn from_env(bucket: &str) -> Result<Self, ControlError> {
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_region(
                std::env::var("OXCRAWL_S3_REGION")
                    .or_else(|_| std::env::var("CRAWL4RS_S3_REGION"))
                    .unwrap_or_else(|_| "us-east-1".to_string()),
            );
        if let Ok(endpoint) =
            std::env::var("OXCRAWL_S3_ENDPOINT").or_else(|_| std::env::var("CRAWL4RS_S3_ENDPOINT"))
        {
            builder = builder.with_endpoint(endpoint).with_allow_http(true);
        }
        let store = builder
            .build()
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            store: Arc::new(store),
        })
    }
}

#[async_trait]
impl BlobStore for S3Blob {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        let path = Path::from(key);
        self.store
            .put(&path, PutPayload::from(Bytes::copy_from_slice(bytes)))
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
        let path = Path::from(key);
        match self.store.get(&path).await {
            Ok(result) => {
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                Ok(Some(bytes.to_vec()))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(ControlError::msg(err.to_string())),
        }
    }

    async fn delete(&self, key: &str) -> Result<(), ControlError> {
        let path = Path::from(key);
        match self.store.delete(&path).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(ControlError::msg(err.to_string())),
        }
    }
}
