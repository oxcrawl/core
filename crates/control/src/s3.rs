use crate::blob::BlobStore;
use crate::error::ControlError;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::aws::AmazonS3ConfigKey;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::sync::Arc;
use std::time::Instant;

pub struct S3Blob {
    store: Arc<dyn ObjectStore>,
}

impl S3Blob {
    pub fn from_env(bucket: &str) -> Result<Self, ControlError> {
        let region = Self::configured_region().unwrap_or_else(|_| "us-east-1".to_string());
        Self::build(bucket, &region, None)
    }

    pub fn from_regional_env(bucket: &str, region: &str) -> Result<Self, ControlError> {
        Self::build_regional(bucket, region, None)
    }

    pub fn from_regional_audit_env(bucket: &str, region: &str) -> Result<Self, ControlError> {
        Self::build_regional(bucket, region, Some(AuditHttpConnector))
    }

    fn build_regional(
        bucket: &str,
        region: &str,
        connector: Option<AuditHttpConnector>,
    ) -> Result<Self, ControlError> {
        let configured = Self::configured_region()
            .map_err(|_| ControlError::msg("regional storage requires OXCRAWL_S3_REGION"))?;
        if configured != region || bucket.trim().is_empty() {
            return Err(ControlError::msg(
                "regional storage bucket or region mismatch",
            ));
        }
        Self::build(bucket, region, connector)
    }

    fn configured_region() -> Result<String, std::env::VarError> {
        std::env::var("OXCRAWL_S3_REGION").or_else(|_| std::env::var("CRAWL4RS_S3_REGION"))
    }

    fn build(
        bucket: &str,
        region: &str,
        connector: Option<AuditHttpConnector>,
    ) -> Result<Self, ControlError> {
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_allow_http(false)
            .with_http_connector(StorageHttpConnector);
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
        if let Some(connector) = connector {
            builder = builder.with_http_connector(connector);
        }
        let store = builder
            .build()
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            store: Arc::new(store),
        })
    }
}

#[derive(Debug)]
struct StorageHttpConnector;

impl HttpConnector for StorageHttpConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = ReqwestConnector::default().connect(options)?;
        Ok(HttpClient::new(StorageHttpService(client)))
    }
}

#[derive(Debug)]
struct StorageHttpService(HttpClient);

#[async_trait]
impl HttpService for StorageHttpService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let operation = match request.uri().path() {
            "/latest/api/token" => "metadata_token",
            path if path.starts_with("/latest/meta-data/") => "metadata_credentials",
            path if path.contains("/request-audit-v1/") => "audit_object",
            path if path.rsplit('/').next().is_some_and(artifact_key_shape) => "artifact",
            _ => "other",
        };
        let method = request.method().clone();
        let started = Instant::now();
        let result = self.0.execute(request).await;
        let elapsed_us = started.elapsed().as_micros() as u64;
        match &result {
            Ok(response) => tracing::info!(
                %method, operation, status = response.status().as_u16(), elapsed_us,
                "S3 HTTP attempt"
            ),
            Err(error) => tracing::info!(
                %method, operation, error_kind = ?error.kind(), elapsed_us,
                "S3 HTTP attempt"
            ),
        }
        result
    }
}

fn artifact_key_shape(key: &str) -> bool {
    key.split_once('.').is_some_and(|(tenant, content)| {
        [tenant, content]
            .into_iter()
            .all(|part| part.len() == 16 && part.bytes().all(|byte| byte.is_ascii_hexdigit()))
    })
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
