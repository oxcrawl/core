//! HTTP between the public gateway and a crawl worker.
//!
//! The gateway does not link the crawler. The worker does not serve the public API.

use bytes::Bytes;
use crawl4rs_control::{CrawlEvent, CrawlHeader, StoredPage};
use crawl4rs_core::{CrawlResult, CrawlerRunConfig, PageDocument};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

#[derive(Debug, Serialize, Deserialize)]
pub struct PageRequest {
    pub tenant: String,
    pub url: String,
    pub config: CrawlerRunConfig,
}

/// Serialized with an internal tag. Deserialization is manual: serde's
/// tagged-enum buffer does not accept the `u128` timings on a page.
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
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        Self {
            base: base.into().trim_end_matches('/').to_string(),
            token,
            source_policy: None,
            client: Client::builder(TokioExecutor::new()).build(connector),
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
        let value: Value = self
            .post_json(
                "/internal/pages",
                &PageRequest {
                    tenant: tenant.to_string(),
                    url: url.to_string(),
                    config,
                },
            )
            .await?;
        match value.get("kind").and_then(|kind| kind.as_str()) {
            Some("remote") => Ok(PageResponse::Remote {
                peer: value
                    .get("peer")
                    .and_then(|peer| peer.as_str())
                    .unwrap_or("")
                    .to_string(),
            }),
            Some("page") => {
                let document =
                    serde_json::from_value(value.get("document").cloned().unwrap_or(Value::Null))
                        .map_err(|err| err.to_string())?;
                Ok(PageResponse::Page { document })
            }
            _ => Err("worker page response".into()),
        }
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

    pub async fn pages(&self, id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, String> {
        let listed: PageList = self
            .get_json(&format!(
                "/internal/crawls/{id}/pages?after={after}&limit={limit}"
            ))
            .await?;
        Ok(listed.pages)
    }

    pub async fn poll_events(&self, id: &str, after: i64) -> Result<EventPoll, String> {
        self.get_json(&format!("/internal/crawls/{id}/events?after={after}"))
            .await
    }

    pub async fn cancel(&self, id: &str) -> Result<bool, String> {
        let response = self
            .send(
                http::Method::POST,
                &format!("/internal/crawls/{id}/cancel"),
                None,
            )
            .await?;
        if response.status() == http::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if response.status().is_success() {
            return Ok(true);
        }
        Err(text_of(response).await)
    }

    pub async fn artifact(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let response = self
            .send(
                http::Method::GET,
                &format!("/internal/artifacts/{key}"),
                None,
            )
            .await?;
        if response.status() == http::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(text_of(response).await);
        }
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|err| err.to_string())?
            .to_bytes();
        Ok(Some(bytes.to_vec()))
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
        let payload =
            serde_json::to_vec(&RunRequest { urls, config }).map_err(|err| err.to_string())?;
        let response = self
            .send(http::Method::POST, "/internal/legacy/stream", Some(payload))
            .await?;
        if !response.status().is_success() {
            return Err(text_of(response).await);
        }
        Ok(response.into_body())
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

    async fn post_json<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &impl Serialize,
    ) -> Result<T, String> {
        let payload = serde_json::to_vec(body).map_err(|err| err.to_string())?;
        self.read_json(http::Method::POST, path, Some(payload))
            .await
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, String> {
        self.read_json(http::Method::GET, path, None).await
    }

    async fn optional_json<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>, String> {
        let response = self.send(http::Method::GET, path, None).await?;
        if response.status() == http::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(text_of(response).await);
        }
        decode(response).await.map(Some)
    }

    async fn read_json<T: DeserializeOwned>(
        &self,
        method: http::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<T, String> {
        let response = self.send(method, path, body).await?;
        if !response.status().is_success() {
            return Err(text_of(response).await);
        }
        decode(response).await
    }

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

async fn decode<T: DeserializeOwned>(response: hyper::Response<Incoming>) -> Result<T, String> {
    let bytes = response
        .into_body()
        .collect()
        .await
        .map_err(|err| err.to_string())?
        .to_bytes();
    serde_json::from_slice(&bytes).map_err(|err| err.to_string())
}

async fn text_of(response: hyper::Response<Incoming>) -> String {
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .map(|collected| collected.to_bytes())
        .unwrap_or_default();
    let text = String::from_utf8_lossy(&bytes);
    let text = text.trim();
    if text.is_empty() {
        status.to_string()
    } else {
        text.to_string()
    }
}
