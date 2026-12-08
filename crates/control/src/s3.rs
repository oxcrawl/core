use crate::blob::BlobStore;
use crate::error::ControlError;
use async_trait::async_trait;
use bytes::Bytes;
use crawl4rs_core::MAX_STORED_OBJECT_BYTES;
use futures_util::{StreamExt, TryStreamExt};
use object_store::ClientOptions;
use object_store::aws::AmazonS3Builder;
use object_store::aws::AmazonS3ConfigKey;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::path::Path;
use object_store::{GetResult, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::time::Instant;
use std::{io, sync::Arc};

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
        crawl4rs_async::island::initialize();
        // Construct the upstream client while the island runtime is entered so
        // its reqwest/Tokio internals bind to the excluded-client handle.
        crawl4rs_async::island::with_entered(|| {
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
            let store = builder
                .build()
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(Self {
                store: Arc::new(store),
            })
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

fn object_too_large() -> ControlError {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "stored object exceeds 64 MiB limit",
    )
    .into()
}

async fn read_object(result: GetResult) -> Result<Vec<u8>, ControlError> {
    let size = result.meta.size;
    if size > MAX_STORED_OBJECT_BYTES as u64 {
        return Err(object_too_large());
    }
    if result.range != (0..size) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected object range").into());
    }

    let size = size as usize;
    let mut body = result.into_stream();
    let mut output = Vec::with_capacity(size);
    while let Some(chunk) = body
        .try_next()
        .await
        .map_err(|error| ControlError::msg(error.to_string()))?
    {
        if chunk.len() > size - output.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "object body exceeds its declared size",
            )
            .into());
        }
        output.extend_from_slice(&chunk);
    }
    if output.len() != size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "object body ended before its declared size",
        )
        .into());
    }
    Ok(output)
}

#[async_trait]
impl BlobStore for S3Blob {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
        if bytes.len() > MAX_STORED_OBJECT_BYTES {
            return Err(object_too_large());
        }
        let store = Arc::clone(&self.store);
        let path = Path::from(key);
        let payload = PutPayload::from(Bytes::copy_from_slice(bytes));
        let options = PutOptions {
            mode: if key.starts_with("request-audit-v1/") {
                PutMode::Create
            } else {
                PutMode::Overwrite
            },
            ..Default::default()
        };
        crawl4rs_async::island::spawn(async move {
            store
                .put_opts(&path, payload, options)
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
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
        let store = Arc::clone(&self.store);
        let prefix = Path::from(prefix);
        let after = after.to_string();
        crawl4rs_async::island::spawn(async move {
            let stream = if after.is_empty() {
                store.list(Some(&prefix))
            } else {
                store.list_with_offset(Some(&prefix), &Path::from(after))
            };
            stream
                .take(limit)
                .map_ok(|meta| meta.location.to_string())
                .try_collect()
                .await
                .map_err(|_| ControlError::msg("audit inventory failed"))
        })
        .await
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
        let store = Arc::clone(&self.store);
        let path = Path::from(key);
        crawl4rs_async::island::spawn(async move {
            match store.get(&path).await {
                Ok(result) => read_object(result).await.map(Some),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(err) => Err(ControlError::msg(err.to_string())),
            }
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), ControlError> {
        let store = Arc::clone(&self.store);
        let path = Path::from(key);
        crawl4rs_async::island::spawn(async move {
            match store.delete(&path).await {
                Ok(()) => Ok(()),
                Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(err) => Err(ControlError::msg(err.to_string())),
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{FutureExt, stream};
    use object_store::memory::InMemory;
    use object_store::{GetResultPayload, ObjectMeta};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn object(
        size: u64,
        body: impl futures_util::Stream<Item = object_store::Result<Bytes>> + Send + 'static,
    ) -> GetResult {
        GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            meta: ObjectMeta {
                location: Path::from("fixture"),
                last_modified: Default::default(),
                size,
                e_tag: None,
                version: None,
            },
            range: 0..size,
            attributes: Default::default(),
            extensions: Default::default(),
        }
    }

    #[tokio::test]
    async fn blob_adapter_preserves_missing_objects_and_rejects_oversized_replacements() {
        let blobs = S3Blob {
            store: Arc::new(InMemory::new()),
        };
        assert!(blobs.get("page").await.unwrap().is_none());
        blobs.put("page", b"original").await.unwrap();
        let oversized = vec![0; MAX_STORED_OBJECT_BYTES + 1];
        let error = blobs.put("page", &oversized).await.unwrap_err();
        assert!(
            matches!(error, ControlError::Io(error) if error.kind() == io::ErrorKind::InvalidData)
        );
        assert_eq!(blobs.get("page").await.unwrap().unwrap(), b"original");
    }

    #[tokio::test]
    async fn object_stream_must_match_the_declared_size() {
        let chunks = [Bytes::from_static(b"abc"), Bytes::from_static(b"de")];
        let input = |size| object(size, stream::iter(chunks.clone().map(Ok)));
        assert_eq!(read_object(input(5)).await.unwrap(), b"abcde");
        let long = read_object(input(4)).await.unwrap_err();
        assert!(
            matches!(long, ControlError::Io(error) if error.kind() == io::ErrorKind::InvalidData)
        );
        let short = read_object(input(6)).await.unwrap_err();
        assert!(
            matches!(short, ControlError::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof)
        );
    }

    #[tokio::test]
    async fn oversized_object_is_rejected_before_polling_the_body() {
        let stream = stream::poll_fn(|_| panic!("oversized object body must stay unread"));
        let error = read_object(object(MAX_STORED_OBJECT_BYTES as u64 + 1, stream))
            .await
            .unwrap_err();
        assert!(
            matches!(error, ControlError::Io(error) if error.kind() == io::ErrorKind::InvalidData)
        );
    }

    #[tokio::test]
    async fn dropping_an_object_read_releases_the_pending_stream() {
        struct DropProbe(Arc<AtomicBool>);
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let probe = DropProbe(Arc::clone(&dropped));
        let body = stream::once(async { Ok(Bytes::from_static(b"abc")) }).chain(stream::once(
            async move {
                let _probe = probe;
                std::future::pending().await
            },
        ));
        {
            let mut read = std::pin::pin!(read_object(object(5, body)));
            assert!(read.as_mut().now_or_never().is_none());
            assert!(!dropped.load(Ordering::Relaxed));
        }
        assert!(dropped.load(Ordering::Relaxed));
    }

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
