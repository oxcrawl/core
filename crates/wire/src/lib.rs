//! HTTP between the public gateway and a crawl worker.
//!
//! The gateway does not link the crawler. The worker does not serve the public API.

use bytes::Bytes;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Body, Incoming};
use hyper_util::client::legacy::Client;
use oxcrawl_async::hyper_exec::IslandExecutor;
use oxcrawl_control::{CrawlEvent, CrawlHeader, StoredPage};
use oxcrawl_core::{CrawlResult, CrawlerRunConfig, MAX_STORED_OBJECT_BYTES, PageDocument};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value;

const MAX_WORKER_ERROR_BYTES: usize = 16 * 1024;
/// Maximum encoded size of a buffered legacy run or job response.
pub const MAX_LEGACY_JSON_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
/// Maximum encoded size of a crawl page list.
pub const MAX_PAGE_LIST_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
/// Maximum encoded size of one crawl event poll.
pub const MAX_EVENT_POLL_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
pub struct PageRequest {
    pub tenant: String,
    pub url: String,
    pub config: CrawlerRunConfig,
}

/// A page document or the worker that owns the request.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "The public protocol type exposes the page by value"
)]
pub enum PageResponse {
    Page { document: PageDocument },
    Remote { peer: String },
}

impl<'de> Deserialize<'de> for PageResponse {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Kind {
            Page,
            Remote,
        }

        // Decode the document directly to preserve its u128 timings.
        #[derive(Deserialize)]
        struct Envelope {
            kind: Kind,
            document: Option<PageDocument>,
            peer: Option<String>,
        }

        let envelope = Envelope::deserialize(deserializer)?;
        match envelope.kind {
            Kind::Page => envelope
                .document
                .map(|document| Self::Page { document })
                .ok_or_else(|| serde::de::Error::missing_field("document")),
            Kind::Remote => envelope
                .peer
                .map(|peer| Self::Remote { peer })
                .ok_or_else(|| serde::de::Error::missing_field("peer")),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AdmitRequest {
    pub tenant: String,
    pub urls: Vec<String>,
    pub config: CrawlerRunConfig,
    pub idempotency_key: Option<String>,
    pub webhook_url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AdmitOutcome {
    Created { crawl_id: String },
    Existing { crawl_id: String },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CrawlView {
    pub header: CrawlHeader,
    pub remaining: i64,
    pub enqueued: i64,
    pub page_limit: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PageList {
    pub pages: Vec<StoredPage>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EventPoll {
    pub events: Vec<CrawlEvent>,
    pub terminal: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunRequest {
    pub urls: Vec<String>,
    pub config: CrawlerRunConfig,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LegacyJobRequest {
    pub urls: Vec<String>,
    pub config: CrawlerRunConfig,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LegacyJobCreated {
    pub job_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LegacyJob {
    pub status: String,
    pub results: Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MapRequest {
    pub tenant: String,
    pub url: String,
    #[serde(default)]
    pub search: Option<String>,
    #[serde(default = "default_map_limit")]
    pub limit: usize,
    #[serde(default)]
    pub sitemap: String,
    #[serde(default = "default_true")]
    pub include_subdomains: bool,
}

fn default_map_limit() -> usize {
    100
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MapResponse {
    pub links: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ParseRequest {
    pub content_type: String,
    #[serde(default)]
    pub name: String,
    /// Base64 file body.
    pub bytes: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ParseResponse {
    pub markdown: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PreviewRequest {
    pub url: String,
    pub prompt: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LlmRequest {
    pub path: String,
    pub url: String,
    pub config: CrawlerRunConfig,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LlmResponse {
    pub result: String,
    pub page: Vec<CrawlResult>,
}

type Conn = hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>;

#[derive(Clone)]
pub struct WorkerClient {
    base: String,
    token: Option<String>,
    source_policy: Option<String>,
    client: Client<Conn, Full<Bytes>>,
}

impl WorkerClient {
    pub fn new(base: impl Into<String>, token: Option<String>) -> Self {
        oxcrawl_async::island::initialize();
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .expect("default TLS roots")
            .https_or_http()
            .enable_http1()
            .build();
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            token,
            source_policy: None,
            // IslandExecutor keeps Hyper connection tasks on the excluded Tokio island.
            client: Client::builder(IslandExecutor).build(connector),
        }
    }

    /// Send the reviewed policy fingerprint on admission requests to an approved-source pool.
    pub fn with_source_policy(mut self, fingerprint: String) -> Result<Self, &'static str> {
        if fingerprint.len() != 64
            || !fingerprint
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            || !self.token.as_deref().is_some_and(|token| {
                !token.is_empty() && http::HeaderValue::from_str(token).is_ok()
            })
        {
            return Err(
                "approved-source admission requires a SHA-256 fingerprint and an internal token",
            );
        }
        self.source_policy = Some(fingerprint);
        Ok(self)
    }

    pub async fn fetch_page(
        &self,
        tenant: &str,
        config: CrawlerRunConfig,
        url: &str,
    ) -> Result<PageDocument, String> {
        match self.fetch_once(tenant, config.clone(), url).await? {
            PageResponse::Page { document } => Ok(document),
            PageResponse::Remote { .. } if self.source_policy.is_some() => {
                Err("approved-source admission must stay in its configured region".into())
            }
            PageResponse::Remote { peer } => {
                let owner = Self::new(peer, self.token.clone());
                match owner.fetch_once(tenant, config, url).await? {
                    PageResponse::Page { document } => Ok(document),
                    PageResponse::Remote { peer } => Err(format!("host owner is {peer}")),
                }
            }
        }
    }

    async fn fetch_once(
        &self,
        tenant: &str,
        config: CrawlerRunConfig,
        url: &str,
    ) -> Result<PageResponse, String> {
        self.post_json(
            "/internal/pages",
            &PageRequest {
                tenant: tenant.to_string(),
                url: url.to_string(),
                config,
            },
        )
        .await
    }

    /// Submit a recursive crawl with one seed URL.
    pub async fn crawl(
        &self,
        tenant: &str,
        url: String,
        config: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        self.post_json(
            "/internal/crawl",
            &AdmitRequest {
                tenant: tenant.into(),
                urls: vec![url],
                config,
                idempotency_key,
                webhook_url,
            },
        )
        .await
    }

    /// Submit only the explicit URLs, without discovery.
    pub async fn batch_scrape(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut config: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        config.batch = true;
        self.post_json(
            "/internal/batch/scrape",
            &AdmitRequest {
                tenant: tenant.into(),
                urls,
                config,
                idempotency_key,
                webhook_url,
            },
        )
        .await
    }

    pub async fn admit(
        &self,
        tenant: &str,
        urls: Vec<String>,
        config: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        self.post_json(
            "/internal/crawls",
            &AdmitRequest {
                tenant: tenant.to_string(),
                urls,
                config,
                idempotency_key,
                webhook_url,
            },
        )
        .await
    }

    pub async fn status(&self, id: &str) -> Result<Option<CrawlView>, String> {
        self.optional_json(&format!("/internal/crawls/{id}")).await
    }

    /// Reads stored pages with sequence numbers strictly greater than `after`.
    ///
    /// Start with `after = 0` and advance to the last returned sequence number.
    /// Poll again with the same cursor when a running crawl has no new pages.
    /// The worker accepts up to 101 rows per request, including one row for
    /// callers that use lookahead to detect another page.
    ///
    /// # Errors
    ///
    /// Returns an error on a failed request or if the encoded response exceeds
    /// [`MAX_PAGE_LIST_RESPONSE_BYTES`]. Retry a size failure with the same cursor
    /// and a smaller limit.
    pub async fn pages(&self, id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, String> {
        let listed: PageList = self
            .get_json(&format!(
                "/internal/crawls/{id}/pages?after={after}&limit={limit}"
            ))
            .await?;
        Ok(listed.pages)
    }

    /// Polls for crawl events with sequence numbers strictly greater than `after`.
    ///
    /// Start at zero and advance to the last returned sequence number. Keep
    /// the cursor when a poll is empty and its `terminal` flag is false.
    ///
    /// # Errors
    ///
    /// Returns an error on request failure or if the encoded response exceeds
    /// [`MAX_EVENT_POLL_RESPONSE_BYTES`].
    pub async fn poll_events(&self, id: &str, after: i64) -> Result<EventPoll, String> {
        self.get_json(&format!("/internal/crawls/{id}/events?after={after}"))
            .await
    }

    pub async fn cancel(&self, id: &str) -> Result<bool, String> {
        let this = self.clone();
        let path = format!("/internal/crawls/{id}/cancel");
        oxcrawl_async::island::spawn(async move {
            let response = this.send(http::Method::POST, &path, None).await?;
            if response.status() == http::StatusCode::NOT_FOUND {
                return Ok(false);
            }
            if response.status().is_success() {
                return Ok(true);
            }
            Err(text_of(response).await)
        })
        .await
    }

    pub async fn artifact(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let this = self.clone();
        let path = format!("/internal/artifacts/{key}");
        oxcrawl_async::island::spawn(async move {
            let response = this.send(http::Method::GET, &path, None).await?;
            if response.status() == http::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !response.status().is_success() {
                return Err(text_of(response).await);
            }
            let bytes = limited_body(response.into_body(), MAX_STORED_OBJECT_BYTES)
                .await
                .map_err(|error| {
                    if error.is::<LengthLimitError>() {
                        "worker artifact exceeds 64 MiB limit".into()
                    } else {
                        error.to_string()
                    }
                })?;
            Ok(Some(bytes.into()))
        })
        .await
    }

    pub async fn run(
        &self,
        urls: Vec<String>,
        config: CrawlerRunConfig,
    ) -> Result<Vec<CrawlResult>, String> {
        self.post_json("/internal/legacy/run", &RunRequest { urls, config })
            .await
    }

    pub async fn legacy_stream(
        &self,
        urls: Vec<String>,
        config: CrawlerRunConfig,
    ) -> Result<Incoming, String> {
        let this = self.clone();
        oxcrawl_async::island::spawn(async move {
            let payload =
                serde_json::to_vec(&RunRequest { urls, config }).map_err(|err| err.to_string())?;
            let response = this
                .send(http::Method::POST, "/internal/legacy/stream", Some(payload))
                .await?;
            if !response.status().is_success() {
                return Err(text_of(response).await);
            }
            Ok(response.into_body())
        })
        .await
    }

    pub async fn legacy_submit(
        &self,
        urls: Vec<String>,
        config: CrawlerRunConfig,
    ) -> Result<String, String> {
        let created: LegacyJobCreated = self
            .post_json("/internal/legacy/jobs", &LegacyJobRequest { urls, config })
            .await?;
        Ok(created.job_id)
    }

    pub async fn legacy_job(&self, id: &str) -> Result<Option<LegacyJob>, String> {
        self.optional_json(&format!("/internal/legacy/jobs/{id}"))
            .await
    }

    pub async fn llm(
        &self,
        path: &str,
        url: &str,
        config: CrawlerRunConfig,
    ) -> Result<LlmResponse, String> {
        self.post_json(
            "/internal/llm",
            &LlmRequest {
                path: path.to_string(),
                url: url.to_string(),
                config,
            },
        )
        .await
    }

    pub async fn map_links(&self, request: &MapRequest) -> Result<MapResponse, String> {
        self.post_json("/internal/map", request).await
    }

    pub async fn parse_document(&self, request: &ParseRequest) -> Result<ParseResponse, String> {
        self.post_json("/internal/parse", request).await
    }

    pub async fn preview(&self, request: &PreviewRequest) -> Result<Value, String> {
        self.post_json("/internal/preview", request).await
    }

    async fn post_json<T: DeserializeOwned + Send + 'static>(
        &self,
        path: &str,
        body: &impl Serialize,
    ) -> Result<T, String> {
        let payload = serde_json::to_vec(body).map_err(|err| err.to_string())?;
        self.read_json(http::Method::POST, path, Some(payload))
            .await
    }

    async fn get_json<T: DeserializeOwned + Send + 'static>(
        &self,
        path: &str,
    ) -> Result<T, String> {
        self.read_json(http::Method::GET, path, None).await
    }

    async fn optional_json<T: DeserializeOwned + Send + 'static>(
        &self,
        path: &str,
    ) -> Result<Option<T>, String> {
        let this = self.clone();
        let path = path.to_string();
        oxcrawl_async::island::spawn(async move {
            let response = this.send(http::Method::GET, &path, None).await?;
            if response.status() == http::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !response.status().is_success() {
                return Err(text_of(response).await);
            }
            decode(response.into_body(), json_response_limit(&path))
                .await
                .map(Some)
        })
        .await
    }

    async fn read_json<T: DeserializeOwned + Send + 'static>(
        &self,
        method: http::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<T, String> {
        let this = self.clone();
        let path = path.to_string();
        oxcrawl_async::island::spawn(async move {
            let response = this.send(method, &path, body).await?;
            if !response.status().is_success() {
                return Err(text_of(response).await);
            }
            decode(response.into_body(), json_response_limit(&path)).await
        })
        .await
    }

    /// Issue one Hyper request. Call only from island-spawned helpers so
    /// nested Tokio timers/IO stay on the excluded-client runtime.
    async fn send(
        &self,
        method: http::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<hyper::Response<Incoming>, String> {
        let payload = body.unwrap_or_default();
        let admission = method == http::Method::POST
            && matches!(
                path,
                "/internal/crawls"
                    | "/internal/crawl"
                    | "/internal/batch/scrape"
                    | "/internal/pages"
            );
        let mut builder = http::Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base));
        if let Some(token) = &self.token {
            builder = builder.header("x-internal-token", token);
        }
        if admission && let Some(fingerprint) = &self.source_policy {
            builder = builder.header("x-oxcrawl-source-policy", fingerprint);
        }
        let request = builder
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(payload)))
            .map_err(|err| err.to_string())?;
        self.client
            .request(request)
            .await
            .map_err(|err| err.to_string())
    }
}

fn json_response_limit(path: &str) -> Option<usize> {
    let route = path.split_once('?').map_or(path, |(route, _)| route);
    if let Some(crawl) = route.strip_prefix("/internal/crawls/")
        && let Some((id, endpoint)) = crawl.split_once('/')
        && !id.is_empty()
    {
        match endpoint {
            "pages" => return Some(MAX_PAGE_LIST_RESPONSE_BYTES),
            "events" => return Some(MAX_EVENT_POLL_RESPONSE_BYTES),
            _ => {}
        }
    }
    (path == "/internal/legacy/run" || path.starts_with("/internal/legacy/jobs/"))
        .then_some(MAX_LEGACY_JSON_RESPONSE_BYTES)
}

async fn decode<T: DeserializeOwned + Send + 'static, B: Body<Data = Bytes>>(
    body: B,
    limit: Option<usize>,
) -> Result<T, String>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    oxcrawl_core::initialize_cpu().map_err(|error| error.to_string())?;
    let frames = match limit {
        Some(limit) => Limited::new(body, limit).collect().await.map_err(|error| {
            if error.is::<LengthLimitError>() {
                "worker JSON response exceeds its size limit".into()
            } else {
                error.to_string()
            }
        })?,
        None => body
            .collect()
            .await
            .map_err(|error| error.into().to_string())?,
    };
    oxcrawl_core::run_cpu(move || {
        serde_json::from_slice(&frames.to_bytes()).map_err(|error| error.to_string())
    })
    .await
}

async fn limited_body<B: Body<Data = Bytes>>(
    body: B,
    limit: usize,
) -> Result<Bytes, Box<dyn std::error::Error + Send + Sync>>
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    Ok(Limited::new(body, limit).collect().await?.to_bytes())
}

async fn text_of<B: Body<Data = Bytes>>(response: hyper::Response<B>) -> String
where
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let status = response.status();
    let bytes = limited_body(response.into_body(), MAX_WORKER_ERROR_BYTES)
        .await
        .unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let text = text.trim();
    if text.is_empty() {
        status.to_string()
    } else {
        text.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };

    fn complete<T>(future: impl Future<Output = T>) -> T {
        match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("the in-memory response should be ready"),
        }
    }

    #[test]
    fn crawl_result_limits_match_routes_with_query_parameters() {
        assert_eq!(
            json_response_limit("/internal/crawls/example/pages?after=1&limit=50"),
            Some(MAX_PAGE_LIST_RESPONSE_BYTES)
        );
        assert_eq!(
            json_response_limit("/internal/crawls/example/events?after=7"),
            Some(MAX_EVENT_POLL_RESPONSE_BYTES)
        );
        assert_eq!(
            json_response_limit("/internal/crawls/example/wait-page"),
            None
        );
        assert_eq!(
            json_response_limit("/internal/crawls/extra/segment/pages"),
            None
        );
    }

    #[tokio::test]
    async fn legacy_json_limit_applies_to_buffered_results_before_decoding() {
        assert_eq!(
            json_response_limit("/internal/legacy/run"),
            Some(MAX_LEGACY_JSON_RESPONSE_BYTES)
        );
        assert_eq!(
            json_response_limit("/internal/legacy/jobs/job-id"),
            Some(MAX_LEGACY_JSON_RESPONSE_BYTES)
        );
        assert_eq!(json_response_limit("/internal/legacy/stream"), None);
        assert_eq!(json_response_limit("/internal/pages"), None);

        let body = || Full::new(Bytes::from_static(br#""ok""#));
        assert_eq!(decode::<String, _>(body(), Some(4)).await.unwrap(), "ok");
        assert_eq!(
            decode::<String, _>(body(), Some(3)).await.unwrap_err(),
            "worker JSON response exceeds its size limit"
        );
    }

    #[tokio::test]
    async fn worker_json_is_decoded_on_the_cpu_pool() {
        struct WorkerThread(String);

        impl<'de> Deserialize<'de> for WorkerThread {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                assert!(
                    std::thread::current()
                        .name()
                        .is_some_and(|name| name.starts_with("oxcrawl-cpu-"))
                );
                String::deserialize(deserializer).map(Self)
            }
        }

        let response = Full::new(Bytes::from_static(br#""worker payload""#));
        let decoded: WorkerThread = decode(response, None).await.unwrap();
        assert_eq!(decoded.0, "worker payload");
        assert!(
            decode::<String, _>(Full::new(Bytes::from_static(b"{")), None)
                .await
                .is_err()
        );
    }

    #[test]
    fn bounded_response_body_accepts_exactly_its_limit() {
        let body = Full::new(Bytes::from_static(b"data"));
        assert_eq!(complete(limited_body(body.clone(), 4)).unwrap(), "data");
        assert!(
            complete(limited_body(body, 3))
                .unwrap_err()
                .is::<LengthLimitError>()
        );
    }

    #[test]
    fn worker_error_over_the_diagnostic_limit_uses_the_status() {
        let response = |bytes| {
            http::Response::builder()
                .status(http::StatusCode::BAD_GATEWAY)
                .body(Full::new(bytes))
                .unwrap()
        };
        assert_eq!(
            complete(text_of(response(Bytes::from_static(b" unavailable ")))),
            "unavailable"
        );
        assert_eq!(
            complete(text_of(response(Bytes::from(vec![
                b'a';
                MAX_WORKER_ERROR_BYTES
                    + 1
            ])))),
            http::StatusCode::BAD_GATEWAY.to_string()
        );
    }

    #[test]
    fn page_response_preserves_full_width_timings() {
        let result = CrawlResult {
            fetch_us: u128::MAX,
            process_us: u128::from(u64::MAX) + 1,
            ..CrawlResult::failure("https://example.com/", "fixture")
        };
        let response = PageResponse::Page {
            document: PageDocument::from_result(&result, Vec::new()),
        };
        let json = serde_json::to_string(&response).unwrap();
        assert!(json.starts_with(r#"{"kind":"page","document":{"#));
        let PageResponse::Page { document } = serde_json::from_str(&json).unwrap() else {
            panic!("expected a page document");
        };
        assert_eq!(document.card.fetch_us, result.fetch_us);
        assert_eq!(document.card.process_us, result.process_us);
    }

    #[test]
    fn remote_response_accepts_the_existing_envelope_and_requires_a_peer() {
        let json = r#"{"kind":"remote","peer":"http://worker.example"}"#;
        let response: PageResponse = serde_json::from_str(json).unwrap();
        assert_eq!(serde_json::to_string(&response).unwrap(), json);

        let error = serde_json::from_str::<PageResponse>(r#"{"kind":"remote"}"#).unwrap_err();
        assert!(error.to_string().contains("missing field `peer`"));
    }
}
