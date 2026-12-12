use crate::config::{BrowserConfig, CrawlerRunConfig, FetchRequest, PageHooks};
use crate::error::CrawlError;
use crate::model::{CachedPage, CrawlResult, FetchedPage, ProcessedPage};
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};

/// Acquires a response for the crawl pipeline or an auxiliary client.
///
/// Implementations can be shared by concurrent callers. Dropping a fetch
/// future cancels the caller's wait. Transports must retain resources still
/// needed by submitted operations until those operations finish.
#[async_trait]
pub trait Fetcher: Send + Sync {
    /// Executes the request with its transport options and timeout.
    ///
    /// # Errors
    ///
    /// Returns a [`CrawlError`] when the request cannot produce a response.
    /// A received HTTP status can also be reported in [`FetchedPage::status`].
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
    /// Model-backed extraction uses the complete Markdown. The optional
    /// `fit_html` artifact has its own size cap.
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

/// Robots directives applied to one authorized URL.
#[derive(Debug, Clone)]
pub struct RobotsAccess {
    pub signals: crate::ContentSignals,
    pub min_interval: Duration,
    /// Earliest local send time. `None` means the declared delay exceeds the clock range.
    pub ready_at: Option<Instant>,
}

#[async_trait]
pub trait RobotsPolicy: Send + Sync {
    /// Returns `None` when robots rules deny the URL.
    /// Cache-backed implementations can derive all fields from one policy snapshot.
    async fn access(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
        local_pacing: bool,
    ) -> Result<Option<RobotsAccess>, CrawlError> {
        if !self.allowed_public(url, ua, public_only).await? {
            return Ok(None);
        }
        let signals = self.signals_public(url, ua, public_only).await?;
        let min_interval = self.min_interval_public(url, ua, public_only).await;
        let delay = if local_pacing {
            self.pace_public(url, ua, public_only).await
        } else {
            Duration::ZERO
        };
        Ok(Some(RobotsAccess {
            signals,
            min_interval,
            ready_at: Instant::now().checked_add(delay),
        }))
    }
    async fn tdm_reserved(
        &self,
        _url: &str,
        _ua: &str,
        _public_only: bool,
        _site_policies: [&[crate::SitePolicy]; 2],
    ) -> Result<bool, CrawlError> {
        Ok(false)
    }

    async fn min_interval(&self, _url: &str, _ua: &str) -> Duration {
        Duration::ZERO
    }
    /// Returns the minimum interval for the requested network scope.
    async fn min_interval_public(&self, url: &str, ua: &str, _public_only: bool) -> Duration {
        self.min_interval(url, ua).await
    }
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

    /// Returns the remaining robots delay for the requested network scope.
    async fn pace_public(&self, url: &str, ua: &str, _public_only: bool) -> Duration {
        self.pace(url, ua).await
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
    pub approved_sources: Option<Arc<crate::ApprovedSources>>,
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
    /// Local fetches skip token pacing and the shared origin lock.
    /// Publisher 429 and 503 cooldowns still apply.
    pub unpaced: bool,
}

pub(crate) const MAX_ORIGIN_GATES: usize = 4_096;
pub(crate) const MAX_ORIGIN_COOLDOWNS: usize = 4_096;
pub(crate) const COOLDOWN_OVERFLOW_BUCKETS: usize = 64;
type OriginGate = Arc<oxcrawl_async::sync::Mutex<Instant>>;

/// Coordinates in-flight requests and publisher pacing per HTTP origin.
pub struct HostPace {
    pub(crate) regional: std::sync::OnceLock<Arc<dyn crate::OriginLimiter>>,
    pub(crate) robots_regional: std::sync::OnceLock<Arc<dyn crate::OriginLimiter>>,
    gates: oxcrawl_async::sync::Mutex<std::collections::HashMap<String, OriginGate>>,
    pub(crate) inner: std::sync::Mutex<OriginCooldowns>,
}

#[derive(Clone, Copy)]
pub(crate) struct HostDelay {
    pub delay: Duration,
    pub until: std::time::Instant,
    pub restricted: bool,
}

pub(crate) struct OriginCooldowns {
    pub origins: std::collections::HashMap<String, HostDelay>,
    overflow: [Option<HostDelay>; COOLDOWN_OVERFLOW_BUCKETS],
}

impl Default for OriginCooldowns {
    fn default() -> Self {
        Self {
            origins: std::collections::HashMap::new(),
            overflow: [None; COOLDOWN_OVERFLOW_BUCKETS],
        }
    }
}

impl OriginCooldowns {
    pub(crate) fn overflow_bucket(origin: &str) -> usize {
        (xxhash_rust::xxh3::xxh3_64(origin.as_bytes()) % COOLDOWN_OVERFLOW_BUCKETS as u64) as usize
    }

    pub(crate) fn active(&self, origin: &str, now: Instant) -> Option<HostDelay> {
        self.origins
            .get(origin)
            .copied()
            .or_else(|| self.overflow[Self::overflow_bucket(origin)])
            .filter(|delay| delay.until > now)
    }

    /// Returns the responding origin's deadline. Shared overflow waits stay local.
    pub(crate) fn update(
        &mut self,
        origin: &str,
        now: Instant,
        update: impl FnOnce(Option<HostDelay>) -> HostDelay,
    ) -> Instant {
        if let Some(entry) = self.origins.get_mut(origin) {
            *entry = update(Some(*entry));
            return entry.until;
        }
        let overflow = &mut self.overflow[Self::overflow_bucket(origin)];
        let active_overflow = overflow.filter(|entry| entry.until > now);
        if active_overflow.is_none() {
            if self.origins.len() == MAX_ORIGIN_COOLDOWNS {
                self.origins.retain(|_, entry| entry.until > now);
            }
            if self.origins.len() < MAX_ORIGIN_COOLDOWNS {
                let entry = update(None);
                self.origins.insert(origin.to_owned(), entry);
                return entry.until;
            }
        }
        let entry = update(None);
        *overflow = Some(active_overflow.map_or(entry, |old| HostDelay {
            delay: entry.delay.max(old.delay),
            until: entry.until.max(old.until),
            restricted: entry.restricted || old.restricted,
        }));
        entry.until
    }
}

impl HostPace {
    pub(crate) async fn origin_gate(&self, origin: &str) -> Result<OriginGate, CrawlError> {
        let mut gates = self.gates.lock().await;
        if let Some(gate) = gates.get(origin) {
            return Ok(Arc::clone(gate));
        }
        let now = Instant::now();
        if gates.len() == MAX_ORIGIN_GATES {
            let expired = gates.iter().find_map(|(key, gate)| {
                // A second owner may be waiting to take this slot. Never split it.
                (Arc::strong_count(gate) == 1 && gate.try_lock().is_ok_and(|ready| *ready <= now))
                    .then(|| key.clone())
            });
            let Some(expired) = expired else {
                return Err(CrawlError::OriginBudgetUnavailable);
            };
            gates.remove(&expired);
        }
        let gate = Arc::new(oxcrawl_async::sync::Mutex::new(now));
        gates.insert(origin.to_owned(), Arc::clone(&gate));
        Ok(gate)
    }

    pub(crate) async fn scheduled_wait(&self, origins: [&str; 2]) -> Duration {
        let gates = self.gates.lock().await;
        let now = Instant::now();
        origins
            .into_iter()
            .map(|origin| {
                let spacing = gates
                    .get(origin)
                    .and_then(|gate| gate.try_lock().ok())
                    .map(|ready| ready.saturating_duration_since(now))
                    .unwrap_or_default();
                spacing.max(self.remaining(origin))
            })
            .max()
            .unwrap_or_default()
    }

    pub fn set_regional_limiter(
        &self,
        limiter: Arc<dyn crate::OriginLimiter>,
    ) -> Result<(), &'static str> {
        self.regional
            .set(limiter)
            .map_err(|_| "origin limiter already initialized")
    }
    pub fn set_robots_regional_limiter(
        &self,
        limiter: Arc<dyn crate::OriginLimiter>,
    ) -> Result<(), &'static str> {
        self.robots_regional
            .set(limiter)
            .map_err(|_| "robots origin limiter already initialized")
    }

    pub fn robots_wire_budget(
        &self,
        url: &str,
        min_spacing: Duration,
    ) -> Option<crate::SharedOriginBudget> {
        if crate::origin(url)
            .ok()
            .and_then(|origin| crate::page_probe_for_origin(&origin))
            .is_some()
            && let Some(limiter) = self.robots_regional.get()
        {
            return Some(crate::SharedOriginBudget {
                limiter: limiter.clone(),
                lease: None,
                min_spacing,
            });
        }
        self.wire_budget(min_spacing)
    }

    /// Publishes a retained origin-specific cooldown to the regional budget.
    /// Use [`Self::robots_response_and_defer`] when recording a new probe response.
    pub async fn defer_regional(&self, url: &str) -> Result<(), crate::CrawlError> {
        self.defer_regional_lease(
            url,
            crate::request_signing::current_request_audit().and_then(|a| a.signing_lease()),
        )
        .await
    }
    pub async fn defer_regional_lease(
        &self,
        url: &str,
        lease: Option<crate::request_signing::SigningLease>,
    ) -> Result<(), crate::CrawlError> {
        let origin = crate::origin(url)?;
        let remaining = self.same_origin_remaining(&origin);
        self.defer_observed(&origin, remaining, lease).await
    }

    pub(crate) async fn defer_observed(
        &self,
        origin: &str,
        remaining: Duration,
        lease: Option<crate::request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        if !remaining.is_zero()
            && let Some(limiter) = self.regional.get()
        {
            limiter.defer(origin, remaining, lease).await?;
        }
        Ok(())
    }
    pub fn wire_budget(&self, min_spacing: Duration) -> Option<crate::SharedOriginBudget> {
        self.regional
            .get()
            .map(|limiter| crate::SharedOriginBudget {
                limiter: limiter.clone(),
                lease: crate::request_signing::current_request_audit()
                    .and_then(|a| a.signing_lease()),
                min_spacing,
            })
    }
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            regional: std::sync::OnceLock::new(),
            robots_regional: std::sync::OnceLock::new(),
            gates: oxcrawl_async::sync::Mutex::new(std::collections::HashMap::new()),
            inner: std::sync::Mutex::new(OriginCooldowns::default()),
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
