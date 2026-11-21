use crate::blob::BlobStore;
use crate::error::ControlError;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::aws::AmazonS3ConfigKey;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::sync::Arc;

pub struct S3Blob {
    store: Arc<dyn ObjectStore>,
}

impl S3Blob {
    pub fn from_env(bucket: &str) -> Result<Self, ControlError> {
        let region = Self::configured_region().unwrap_or_else(|_| "us-east-1".to_string());
        Self::build(bucket, &region)
    }

    pub fn from_regional_env(bucket: &str, region: &str) -> Result<Self, ControlError> {
        let configured = Self::configured_region()
            .map_err(|_| ControlError::msg("regional storage requires OXCRAWL_S3_REGION"))?;
        if configured != region || bucket.trim().is_empty() {
            return Err(ControlError::msg(
                "regional storage bucket or region mismatch",
            ));
        }
        Self::build(bucket, region)
    }

    fn configured_region() -> Result<String, std::env::VarError> {
        std::env::var("OXCRAWL_S3_REGION").or_else(|_| std::env::var("CRAWL4RS_S3_REGION"))
    }

    fn build(bucket: &str, region: &str) -> Result<Self, ControlError> {
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_allow_http(false);
        let endpoint = std::env::var("OXCRAWL_S3_ENDPOINT")
            .or_else(|_| std::env::var("CRAWL4RS_S3_ENDPOINT"))
            .ok()
            .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Endpoint));
        if let Some(endpoint) = endpoint {
            let loopback_fixture = s3_endpoint_allows_http(&endpoint)?;
            builder = builder
                .with_endpoint(endpoint)
                .with_allow_http(loopback_fixture);
        }
        let store = builder
            .build()
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            store: Arc::new(store),
        })
    }
}

fn s3_endpoint_allows_http(endpoint: &str) -> Result<bool, ControlError> {
    let url = url::Url::parse(endpoint).map_err(|_| ControlError::msg("invalid S3 endpoint"))?;
    if url.host().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err(ControlError::msg("invalid S3 endpoint authority"));
    }
    match (url.scheme(), url.host()) {
        ("https", _) => Ok(false),
        // Preserve the isolated strict-startup fixture without allowing cleartext
        // access to a remote content or audit bucket.
        ("http", Some(url::Host::Ipv4(address))) if address.is_loopback() => Ok(true),
        ("http", Some(url::Host::Ipv6(address))) if address.is_loopback() => Ok(true),
        _ => Err(ControlError::msg(
            "S3 endpoint requires HTTPS outside loopback",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_literal_loopback_endpoints_allow_cleartext() {
        for url in ["http://127.0.0.1:9090", "http://[::1]:9090"] {
            assert!(s3_endpoint_allows_http(url).unwrap());
        }
        assert!(!s3_endpoint_allows_http("https://storage.example").unwrap());
        for url in [
            "http://storage.example",
            "http://localhost",
            "http://10.0.0.1",
            "http://127.0.0.1@storage.example",
            "https://user@storage.example",
        ] {
            assert!(s3_endpoint_allows_http(url).is_err(), "{url}");
        }
    }
}

#[async_trait]
impl BlobStore for S3Blob {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        let path = Path::from(key);
        let options = PutOptions {
            mode: if key.starts_with("request-audit-v1/") {
                PutMode::Create
            } else {
                PutMode::Overwrite
            },
            ..Default::default()
        };
        self.store
            .put_opts(
                &path,
                PutPayload::from(Bytes::copy_from_slice(bytes)),
                options,
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn list_after(
        &self,
        prefix: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<String>, ControlError> {
        if limit == 0 || limit > 1024 || !prefix.starts_with("request-audit-v1/") {
            return Err(ControlError::msg("invalid audit inventory bounds"));
        }
        let prefix = Path::from(prefix);
        let stream = if after.is_empty() {
            self.store.list(Some(&prefix))
        } else {
            self.store
                .list_with_offset(Some(&prefix), &Path::from(after))
        };
        stream
            .take(limit)
            .map_ok(|meta| meta.location.to_string())
            .try_collect()
            .await
            .map_err(|_| ControlError::msg("audit inventory failed"))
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
