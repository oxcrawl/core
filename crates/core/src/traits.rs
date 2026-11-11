use crate::config::{BrowserConfig, CrawlerRunConfig, FetchRequest, PageHooks};
use crate::error::CrawlError;
use crate::model::{CachedPage, CrawlResult, FetchedPage, ProcessedPage};
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

#[async_trait]
pub trait Fetcher: Send + Sync {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError>;
}

pub trait PageProcessor: Send + Sync {
    fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage;
}

#[async_trait]
pub trait Extractor: Send + Sync {
    async fn parse_document(
        &self,
        bytes: Vec<u8>,
        content_type: String,
        name: String,
    ) -> Result<String, CrawlError> {
        BuiltinDocumentParser.parse(bytes, content_type, name).await
    }
    async fn extract(
        &self,
        page: &ProcessedPage,
        html: &str,
        cfg: &CrawlerRunConfig,
    ) -> Result<Option<serde_json::Value>, CrawlError>;
}

/// Parsers consume owned bytes; no local-file transport is needed.
#[async_trait]
pub trait DocumentParser: Send + Sync {
    async fn parse(
        &self,
        bytes: Vec<u8>,
        content_type: String,
        name: String,
    ) -> Result<String, CrawlError>;
}

pub struct BuiltinDocumentParser;
#[async_trait]
impl DocumentParser for BuiltinDocumentParser {
    async fn parse(
        &self,
        bytes: Vec<u8>,
        content_type: String,
        name: String,
    ) -> Result<String, CrawlError> {
        crate::run_cpu(move || crate::document_markdown(&bytes, &content_type, &name))
            .await
            .map_err(CrawlError::Other)
    }
}

#[async_trait]
pub trait CacheStore: Send + Sync {
    async fn lookup(&self, url: &str) -> Option<CachedPage>;
    async fn store(&self, page: &CrawlResult);
    async fn remove(&self, url: &str);
    async fn touch(
        &self,
        url: &str,
        etag: Option<String>,
        last_modified: Option<String>,
        fingerprint: u64,
    );
}

#[async_trait]
pub trait RobotsPolicy: Send + Sync {
    async fn sitemaps(
        &self,
        _url: &str,
        _ua: &str,
        _public_only: bool,
    ) -> Result<Vec<String>, CrawlError> {
        Ok(Vec::new())
    }
    async fn allowed(&self, url: &str, user_agent: &str) -> Result<bool, CrawlError>;
    async fn allowed_public(
        &self,
        url: &str,
        ua: &str,
        _public_only: bool,
    ) -> Result<bool, CrawlError> {
        self.allowed(url, ua).await
    }
    async fn signals_public(
        &self,
        url: &str,
        ua: &str,
        _public_only: bool,
    ) -> Result<crate::ContentSignals, CrawlError> {
        self.signals(url, ua).await
    }

    async fn signals(
        &self,
        _url: &str,
        _user_agent: &str,
    ) -> Result<crate::ContentSignals, CrawlError> {
        Ok(crate::ContentSignals::default())
    }

    /// Deprecated: authorization never overrides robots.
    /// Whether a trusted operator has configured explicit publisher permission
    /// for this URL. Request-level crawl options cannot set this override.
    fn publisher_authorized(&self, _url: &str) -> bool {
        false
    }

    /// Wait out a robots `Crawl-delay` for this host. The default is a no-op.
    async fn pace(&self, _url: &str, _user_agent: &str) -> Duration {
        Duration::ZERO
    }
}

#[async_trait]
pub trait HostLimiter: Send + Sync {
    async fn acquire(&self, host: &str);

    async fn acquire_at(&self, host: &str, _rps: Option<f64>) {
        self.acquire(host).await;
    }
}

#[async_trait]
pub trait MemoryGate: Send + Sync {
    async fn enter(&self);
    fn exit(&self);
    /// How many page fetches may overlap. The scheduler uses this as its window.
    fn limit(&self) -> usize {
        64
    }
}

/// LLM calls stay off the byte path. The default client refuses.
#[async_trait]
pub trait LlmClient: Send + Sync {
    async fn complete(&self, prompt: &str) -> Result<String, CrawlError>;
}

pub struct DisabledLlm;

#[async_trait]
impl LlmClient for DisabledLlm {
    async fn complete(&self, _prompt: &str) -> Result<String, CrawlError> {
        Err(CrawlError::Other("no llm client configured".to_string()))
    }
}

#[derive(Clone)]
pub struct Pipeline {
    pub site_policies: Arc<Vec<crate::SitePolicy>>,
    pub http: Arc<dyn Fetcher>,
    pub browser: Arc<dyn Fetcher>,
    pub cache: Arc<dyn CacheStore>,
    pub robots: Arc<dyn RobotsPolicy>,
    pub process: Arc<dyn PageProcessor>,
    pub extract: Arc<dyn Extractor>,
    pub limiter: Arc<dyn HostLimiter>,
    pub memory: Arc<dyn MemoryGate>,
    pub browser_config: BrowserConfig,
    pub default_user_agent: String,
    pub hooks: Arc<dyn PageHooks>,
    pub proxy_cursor: Arc<AtomicUsize>,
    /// When set, `FetchMode::Auto` renders JavaScript shells in this process.
    /// Access challenges are reported without browser retries.
    pub local_browser: bool,
    /// Shared 429/503 wait for every request to the same host.
    pub host_pace: Arc<HostPace>,
}

/// Per-host pause after HTTP 429 or 503. Normal requests do not wait.
pub struct HostPace {
    pub(crate) gates: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<tokio::sync::Mutex<std::time::Instant>>>,
    >,
    pub(crate) inner: std::sync::Mutex<std::collections::HashMap<String, HostDelay>>,
}

#[derive(Clone, Copy)]
pub(crate) struct HostDelay {
    pub delay: Duration,
    pub until: std::time::Instant,
    pub restricted: bool,
}

impl HostPace {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            gates: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            inner: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }
}

pub struct AllowAllRobots;

#[async_trait]
impl RobotsPolicy for AllowAllRobots {
    async fn allowed(&self, _url: &str, _user_agent: &str) -> Result<bool, CrawlError> {
        Ok(true)
    }
}

pub struct NoLimit;

#[async_trait]
impl HostLimiter for NoLimit {
    async fn acquire(&self, _host: &str) {}
}

pub struct NoMemoryGate;

#[async_trait]
impl MemoryGate for NoMemoryGate {
    async fn enter(&self) {}
    fn exit(&self) {}
}

pub struct NullCache;

#[async_trait]
impl CacheStore for NullCache {
    async fn remove(&self, _url: &str) {}
    async fn lookup(&self, _url: &str) -> Option<CachedPage> {
        None
    }
    async fn store(&self, _page: &CrawlResult) {}
    async fn touch(
        &self,
        _url: &str,
        _etag: Option<String>,
        _last_modified: Option<String>,
        _fingerprint: u64,
    ) {
    }
}
