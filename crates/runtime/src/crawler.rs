//! [`Crawler`] composition: options, pipeline wiring, and the public crawl entry points.
//!
//! The crate root only declares modules and re-exports. This leaf module owns that API.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use oxcrawl_async::sync::mpsc::{self, Sender};
use oxcrawl_core::request_signing;
use oxcrawl_core::{
    AllowAllRobots, ApprovedSources, BrowserConfig, CrawlError, CrawlResult, CrawlerRunConfig,
    DisabledLlm, FailureCode, FetchRequest, FetchedPage, Fetcher, HostLimiter, HostPace, NoHooks,
    NoLimit, NoMemoryGate, NullCache, PageProcessor, Pipeline, ProcessedPage, SitePolicy,
    default_user_agent, origin, page_probe_for_origin, with_page_probe,
};
use oxcrawl_extract::StrategyExtractor;
use oxcrawl_fetch_browser::{BrowserFetcher, BrowserPool, CdpFactory};
use oxcrawl_fetch_uring::UringEngine;
use oxcrawl_html::HtmlProcessor;
use oxcrawl_observe::AdaptiveMemory;
use oxcrawl_schedule::{RobotsCache, TokenLimiter, adaptive_crawl, deep_crawl};

use super::document;
use super::initialize_memory_monitor;
use super::kms_signing;
use super::llm_from_env;
use super::signing;

/// Dedicated broker entrypoint. Credentials and KMS transport remain owned by the ring engine.
pub fn configured_kms_signer(
    engine: Arc<UringEngine>,
) -> std::io::Result<Arc<dyn request_signing::RequestSigner>> {
    kms_signing::from_env(engine)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "broker requires KMS signing configuration",
        )
    })
}

/// Process-level settings for constructing a [`Crawler`].
pub struct Options {
    /// Trusted signer provider; signed requests additionally require a durable audit scope.
    pub request_signer: Option<Arc<dyn request_signing::RequestSigner>>,
    /// Production regional workers require signing; local library users can opt out.
    pub require_request_signing: bool,
    /// When false, compose ignores signer environment variables and
    /// `OXCRAWL_REQUEST_SIGNING_REQUIRED`. Local oxcrawl sets this false.
    pub sign_requests: bool,
    pub shards: usize,
    pub sqpoll: bool,
    /// Compatibility field; production does not use local page caching.
    pub cache_dir: PathBuf,
    pub per_host_rps: f64,
    pub max_in_flight: usize,
    /// Skip per-host token pacing and the shared origin lock.
    /// Publisher 429 and 503 cooldowns still apply.
    pub unpaced: bool,
    pub browser: BrowserConfig,
    /// HTTP workers leave this false so JavaScript shells are queued, not rendered here.
    pub local_browser: bool,
}

impl Default for Options {
    fn default() -> Self {
        let shards = std::thread::available_parallelism()
            .map(|n| n.get().min(8))
            .unwrap_or(2);
        Self {
            request_signer: None,
            require_request_signing: false,
            sign_requests: true,
            shards,
            sqpoll: std::env::var("OXCRAWL_SQPOLL").ok().as_deref() == Some("1"),
            cache_dir: PathBuf::from(".oxcrawl"),
            per_host_rps: std::env::var("OXCRAWL_RPS")
                .or_else(|_| std::env::var("OXCRAWL_RPS"))
                .ok()
                .and_then(|value| value.parse().ok())
                // A single request per second is a conservative default for
                // unsolicited crawling. Publisher directives can slow this
                // down further, but never speed it up.
                .unwrap_or(1.0),
            max_in_flight: std::env::var("OXCRAWL_MAX_IN_FLIGHT")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|n| *n >= 1)
                .unwrap_or(64),
            unpaced: false,
            browser: BrowserConfig::default(),
            local_browser: true,
        }
    }
}

/// Runs single-page, deep, or adaptive crawls through a configured pipeline.
pub struct Crawler {
    request_signer: Option<Arc<dyn request_signing::RequestSigner>>,
    pipeline: Pipeline,
    io: Option<Arc<UringEngine>>,
    browser_pool: Option<Arc<BrowserPool>>,
}

impl Crawler {
    /// Builds a crawler with caller-provided fetchers, policy, and processing.
    ///
    /// Use an injected fetcher to exercise the batch API with fixture pages.
    ///
    /// ```
    /// use async_trait::async_trait;
    /// use oxcrawl::{
    ///     CrawlError, Crawler, CrawlerRunConfig, FetchMode, FetchRequest, FetchedPage, Fetcher,
    /// };
    /// use std::sync::Arc;
    ///
    /// struct FixtureFetch;
    ///
    /// #[async_trait]
    /// impl Fetcher for FixtureFetch {
    ///     async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
    ///         Ok(FetchedPage {
    ///             url: request.url.clone(),
    ///             final_url: request.url,
    ///             status: 200,
    ///             body: b"<html><body><p>Fixture page.</p></body></html>".to_vec(),
    ///             ..FetchedPage::default()
    ///         })
    ///     }
    /// }
    ///
    /// # #[compio::main]
    /// # async fn main() {
    /// let mut pipeline = Crawler::idle().pipeline().clone();
    /// pipeline.http = Arc::new(FixtureFetch);
    /// let crawler = Crawler::from_pipeline(pipeline);
    /// let urls = ["https://example.test/first".into(), "https://example.test/second".into()];
    /// let config = CrawlerRunConfig {
    ///     fetch_mode: FetchMode::Http,
    ///     ..Default::default()
    /// };
    /// let results = crawler.arun_many(&urls, config).await;
    /// assert!(results.iter().all(|page| page.success));
    /// let returned = results.iter().map(|page| &page.url).collect::<Vec<_>>();
    /// assert_eq!(returned, urls.iter().collect::<Vec<_>>());
    /// # }
    /// ```
    pub fn from_pipeline(pipeline: Pipeline) -> Self {
        Self {
            request_signer: None,
            pipeline,
            browser_pool: None,
            io: None,
        }
    }

    /// Admit replicas do not open sockets or browsers. Calling `arun` fails the page.
    pub fn idle() -> Self {
        let fetch: Arc<dyn Fetcher> = Arc::new(IdleFetch);
        Self {
            request_signer: None,
            pipeline: Pipeline {
                approved_sources: None,
                site_policies: Arc::new(Vec::new()),
                http: fetch.clone(),
                browser: fetch,
                cache: Arc::new(NullCache),
                robots: Arc::new(AllowAllRobots),
                process: Arc::new(IdleProcess),
                extract: Arc::new(StrategyExtractor::new(Arc::new(DisabledLlm))),
                limiter: Arc::new(NoLimit),
                memory: Arc::new(NoMemoryGate),
                browser_config: BrowserConfig::default(),
                default_user_agent: default_user_agent(),
                hooks: Arc::new(NoHooks),
                proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                local_browser: false,
                host_pace: HostPace::new(),
                unpaced: false,
            },
            browser_pool: None,
            io: None,
        }
    }

    /// Loads source policy for an admission replica without starting a fetch engine.
    ///
    /// # Errors
    ///
    /// Returns an error if the required source policy is unavailable or invalid.
    pub fn idle_for_admission() -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        let mut crawler = Self::idle();
        crawler.pipeline.approved_sources = approved_sources;
        if crawler.pipeline.approved_sources.is_some() {
            crawler.pipeline.site_policies = Arc::new(site_policies_from_env()?);
        }
        Ok(crawler)
    }

    /// Starts the fetch engine from a synchronous startup path.
    ///
    /// Use [`Self::bootstrap_async`] when already running inside an async runtime.
    ///
    /// # Errors
    ///
    /// Returns an error when required configuration is invalid or the I/O and
    /// CPU resources required by the crawler cannot be initialized.
    pub fn bootstrap(opts: Options) -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        let mut engine = UringEngine::spawn(opts.shards, opts.sqpoll)?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine), approved_sources, false, false)
    }

    /// Starts the fetch engine and composes the pipeline in an async runtime.
    ///
    /// # Errors
    ///
    /// Returns an error when required configuration is invalid or startup of
    /// the memory sampler, io_uring engine, or bounded CPU executor fails.
    ///
    /// ```no_run
    /// use oxcrawl::{Crawler, CrawlerRunConfig, Options};
    ///
    /// # #[compio::main]
    /// # async fn main() -> std::io::Result<()> {
    /// let crawler = Crawler::bootstrap_async(Options {
    ///     local_browser: false,
    ///     ..Options::default()
    /// }).await?;
    /// let pages = crawler.arun("https://example.com/", CrawlerRunConfig::default()).await;
    /// for page in pages {
    ///     println!("{}: {}", page.url, page.success);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn bootstrap_async(opts: Options) -> std::io::Result<Self> {
        Self::bootstrap_async_with_unsigned_robots(opts, false).await
    }

    /// Starts the local engine without fetching `robots.txt`.
    ///
    /// Regional workers keep using [`Self::bootstrap_async`], which still
    /// enforces publisher robots policy.
    pub async fn bootstrap_async_without_robots(opts: Options) -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        initialize_memory_monitor().await?;
        let mut engine = UringEngine::start(opts.shards, opts.sqpoll).await?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine), approved_sources, false, true)
    }

    /// Starts a worker with optional unsigned public robots transport. Callers
    /// enabling it must install the regional robots limiter before serving.
    ///
    /// # Errors
    /// Returns the same startup errors as [Self::bootstrap_async].
    pub async fn bootstrap_async_with_unsigned_robots(
        opts: Options,
        unsigned_robots: bool,
    ) -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        initialize_memory_monitor().await?;
        let mut engine = UringEngine::start(opts.shards, opts.sqpoll).await?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(
            opts,
            Arc::new(engine),
            approved_sources,
            unsigned_robots,
            false,
        )
    }

    /// Loads a signer only when [`Options::sign_requests`] is set.
    ///
    /// Local oxcrawl passes `sign_requests: false`, so a machine that also has
    /// worker signer variables does not sign or refuse to start.
    fn prepare_request_signing(
        opts: &mut Options,
        signing_required_env: Result<String, std::env::VarError>,
        load_env_signer: impl FnOnce()
            -> std::io::Result<Option<Arc<dyn request_signing::RequestSigner>>>,
    ) -> std::io::Result<()> {
        if !opts.sign_requests {
            opts.request_signer = None;
            opts.browser.signed_transport = false;
            return Ok(());
        }
        if opts.request_signer.is_none() {
            opts.request_signer = load_env_signer()?;
        }
        let signing_required = match signing_required_env {
            Ok(value) if value == "1" => true,
            Ok(value) if value == "0" => false,
            Err(std::env::VarError::NotPresent) => false,
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "OXCRAWL_REQUEST_SIGNING_REQUIRED must be 0 or 1",
                ));
            }
        };
        if (signing_required || opts.require_request_signing) && opts.request_signer.is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "request signing is required but no trusted signer provider was configured",
            ));
        }
        opts.browser.signed_transport = opts.request_signer.is_some();
        Ok(())
    }

    pub(crate) fn compose(
        mut opts: Options,
        engine: Arc<UringEngine>,
        approved_sources: Option<Arc<ApprovedSources>>,
        unsigned_robots: bool,
        skip_robots: bool,
    ) -> std::io::Result<Self> {
        oxcrawl_core::initialize_cpu()?;
        oxcrawl_observe::start_memory_monitor()?;
        let signer_engine = Arc::clone(&engine);
        Self::prepare_request_signing(
            &mut opts,
            std::env::var("OXCRAWL_REQUEST_SIGNING_REQUIRED"),
            || match kms_signing::from_env(Arc::clone(&signer_engine))? {
                Some(signer) => Ok(Some(signer)),
                None => signing::from_env(signer_engine),
            },
        )?;
        let internal_http: Arc<dyn Fetcher> = engine.clone();
        let host_pace = HostPace::new();
        let http: Arc<dyn Fetcher> = match &opts.request_signer {
            Some(signer) => Arc::new(SigningFetch {
                host_pace: host_pace.clone(),
                inner: engine.clone(),
                signer: signer.clone(),
            }),
            None => engine.clone(),
        };
        let (browser, browser_pool): (Arc<dyn Fetcher>, Option<Arc<BrowserPool>>) =
            if opts.local_browser {
                oxcrawl_fetch_uring::probe_browser_startup()?;
                let pool = BrowserPool::new(Arc::new(CdpFactory));
                (Arc::new(BrowserFetcher::new(Arc::clone(&pool))), Some(pool))
            } else {
                (Arc::new(IdleFetch), None)
            };
        let browser: Arc<dyn Fetcher> = match &opts.request_signer {
            Some(signer) => Arc::new(SigningFetch {
                host_pace: host_pace.clone(),
                inner: browser,
                signer: signer.clone(),
            }),
            None => browser,
        };
        let cache = NullCache;
        for name in [
            "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES",
            "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES",
        ] {
            if std::env::var_os(name).is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "{name} is no longer supported; ask the publisher to update robots.txt or provide an authorized API"
                    ),
                ));
            }
        }
        let site_policies = site_policies_from_env()?;
        let robots: Arc<dyn oxcrawl_core::RobotsPolicy> = if skip_robots {
            Arc::new(AllowAllRobots)
        } else {
            let robots_http: Arc<dyn Fetcher> = if unsigned_robots && approved_sources.is_none() {
                Arc::new(RobotsProbeFetch {
                    direct: internal_http.clone(),
                    signed: http.clone(),
                })
            } else {
                http.clone()
            };
            let mut robots = RobotsCache::new(robots_http, opts.browser.user_agent.clone())
                .with_coordinator(host_pace.clone())
                .with_approved_sources(approved_sources.clone());
            let redis_url = std::env::var_os("OXCRAWL_ROBOTS_REDIS_URL")
                .or_else(|| std::env::var_os("OXCRAWL_REDIS_URL"))
                .unwrap_or_else(|| "redis://127.0.0.1:6379/0".into());
            if !redis_url.is_empty() {
                let invalid =
                    |message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message);
                let url = redis_url
                    .to_str()
                    .ok_or_else(|| invalid("invalid robots Redis URL"))?;
                let namespace = std::env::var_os("OXCRAWL_ROBOTS_REDIS_NAMESPACE")
                    .or_else(|| std::env::var_os("OXCRAWL_REDIS_NAMESPACE"))
                    .unwrap_or_else(|| "core-local".into());
                let namespace = namespace
                    .to_str()
                    .ok_or_else(|| invalid("invalid robots Redis namespace"))?;
                robots = robots
                    .with_shared_public_cache(url, namespace, unsigned_robots)
                    .map_err(invalid)?;
            }
            Arc::new(robots)
        };
        let extract = if approved_sources.is_some() {
            StrategyExtractor::new(Arc::new(DisabledLlm))
        } else {
            let llm = llm_from_env(internal_http.clone());
            StrategyExtractor::new(llm)
                .with_document_parser(document::parser_from_env(internal_http)?)
        };
        let pipeline = Pipeline {
            approved_sources,
            site_policies: Arc::new(site_policies),
            http,
            browser,
            cache: Arc::new(cache),
            robots,
            process: Arc::new(HtmlProcessor),
            extract: Arc::new(extract),
            limiter: {
                let limiter: Arc<dyn HostLimiter> = if opts.unpaced {
                    Arc::new(NoLimit)
                } else {
                    Arc::new(TokenLimiter::new(
                        opts.per_host_rps,
                        opts.per_host_rps.max(1.0),
                    ))
                };
                limiter
            },
            memory: AdaptiveMemory::new(1, opts.max_in_flight),
            browser_config: opts.browser.clone(),
            default_user_agent: opts.browser.user_agent,
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: opts.local_browser,
            host_pace,
            unpaced: opts.unpaced,
        };
        Ok(Self {
            request_signer: opts.request_signer,
            pipeline,
            browser_pool,
            io: Some(engine),
        })
    }

    /// Launch the resident Chromium before the browser worker takes work.
    pub async fn warm_browser(&self) -> Result<(), CrawlError> {
        let Some(pool) = &self.browser_pool else {
            return Err(CrawlError::fetch("browser pool is not configured"));
        };
        pool.warm(&self.pipeline.browser_config).await
    }

    pub fn io_ready(&self) -> bool {
        self.io.as_ref().is_none_or(|engine| engine.load().running)
    }

    pub fn io_report(&self) -> serde_json::Value {
        match &self.io {
            Some(engine) => {
                serde_json::json!({"scope": "fetch transport", "capabilities": engine.capabilities(), "load": engine.load(), "request_signing": self.signing_key_document()})
            }
            None => serde_json::json!({"scope": "fetch transport", "configured": false}),
        }
    }

    /// Current public key only. Operators must retain historical versions independently.
    pub fn signing_key_document(&self) -> Option<serde_json::Value> {
        use base64::Engine;
        self.request_signer.as_ref().map(|signer| serde_json::json!({
            "profile": "oxcrawl-request-v1", "identity": signer.identity(),
            "http_signature_algorithm": "ed25519",
            "keys": [{"kty":"OKP", "crv":"Ed25519", "kid":signer.key_id(), "use":"sig",
                "x":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signer.public_key())}]
        }))
    }

    pub async fn signing_directory(&self) -> Result<(String, Vec<(String, String)>), CrawlError> {
        let signer = self
            .request_signer
            .as_ref()
            .ok_or_else(|| CrawlError::fetch("signing unavailable"))?;
        let created = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CrawlError::fetch("invalid signing clock"))?
            .as_secs();
        type DirectoryCache = Option<(String, u64, (String, Vec<(String, String)>))>;
        static CACHE: std::sync::OnceLock<oxcrawl_async::sync::Mutex<DirectoryCache>> =
            std::sync::OnceLock::new();
        let cache_key = format!("{}:{:?}", signer.identity(), signer.public_key());
        // One bounded metadata signature in flight; concurrent directory lookups share it.
        let mut cache = CACHE
            .get_or_init(|| oxcrawl_async::sync::Mutex::new(None))
            .lock()
            .await;
        if let Some((key, until, value)) = &*cache
            && *key == cache_key
            && *until > created
        {
            return Ok(value.clone());
        }

        let identity = signer.identity().to_string();
        let key = signer.public_key().to_vec();
        let (body, base, params) = oxcrawl_core::run_cpu(move || {
            let body = oxcrawl_core::web_bot_auth::directory_body(&key)?;
            let (base, params) =
                oxcrawl_core::web_bot_auth::directory_base(&identity, &key, created)?;
            Ok::<_, CrawlError>((body, base, params))
        })
        .await?;
        let signature = signer.sign_directory(base.as_bytes().to_vec()).await?;
        let public = signer.public_key().to_vec();
        let (signature, digest) = oxcrawl_core::run_cpu(move || {
            use base64::Engine;
            oxcrawl_core::request_signing::verify_raw_signature(
                &public,
                base.as_bytes(),
                &signature,
            )?;
            let digest = base
                .lines()
                .nth(1)
                .and_then(|l| l.strip_prefix("\"content-digest\": "))
                .ok_or_else(|| CrawlError::fetch("invalid directory digest"))?
                .to_string();
            Ok::<_, CrawlError>((
                base64::engine::general_purpose::STANDARD.encode(signature),
                digest,
            ))
        })
        .await?;
        let result = (
            body,
            vec![
                ("signature-input".into(), format!("keys={params}")),
                ("signature".into(), format!("keys=:{signature}:")),
                ("content-digest".into(), digest),
            ],
        );
        *cache = Some((cache_key, created.saturating_add(30), result.clone()));
        Ok(result)
    }

    /// Internal parser/LLM RPCs are not crawl traffic and must not consume crawl signatures.
    pub fn auxiliary_fetcher(&self) -> Arc<dyn Fetcher> {
        match &self.io {
            Some(engine) => engine.clone(),
            None => self.pipeline.http.clone(),
        }
    }

    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

    /// Crawls a page or a publisher-provided RSS/Atom feed URL.
    ///
    /// Feed endpoints use the same host pacing as HTML pages and obey robots.txt.
    /// A trusted operator may explicitly authorize URL prefixes through
    /// `OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES`; per-crawl `host_rps` can lower
    /// the request rate without exceeding the crawler's configured maximum.
    /// Detected access challenges are returned as failures rather than retried
    /// through browser rendering or an alternate HTTP fingerprint.
    ///
    /// Crawl failures are represented by results with `success == false`.
    /// Use [`CrawlResult::failure_code`] for a known diagnostic code.
    /// Deep and adaptive configurations can return multiple page results.
    /// Adaptive mode takes precedence when both are configured.
    pub async fn arun(&self, url: &str, cfg: CrawlerRunConfig) -> Vec<oxcrawl_core::CrawlResult> {
        if let Err(error) = cfg.validate() {
            return vec![CrawlResult::failure_with_code(
                url,
                FailureCode::InvalidOptions,
                error,
            )];
        }
        if cfg.adaptive.is_some() {
            return adaptive_crawl(&self.pipeline, url, cfg).await;
        }
        if cfg.deep.is_some() {
            return deep_crawl(&self.pipeline, url, cfg, None).await;
        }
        vec![self.pipeline.arun(url, &cfg).await]
    }

    /// Runs a batch of single-page crawls and returns results in input order.
    ///
    /// If `cfg.configs` is populated, the first matching configuration is
    /// selected for each URL. Dropping the future cancels pending crawl futures.
    ///
    /// # Panics
    ///
    /// Panics if polled outside a Tokio runtime.
    pub async fn arun_many(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> Vec<oxcrawl_core::CrawlResult> {
        self.pipeline.arun_many(urls, &cfg).await
    }

    /// Runs single-page crawls and yields available results in completion order.
    ///
    /// When the result queue fills, the scheduler stops starting pages.
    /// Closing or dropping the receiver cancels unfinished page futures and
    /// discards URLs that have not started.
    ///
    /// ```no_run
    /// use oxcrawl::{Crawler, CrawlerRunConfig, Options};
    ///
    /// # #[compio::main]
    /// # async fn main() -> std::io::Result<()> {
    /// let crawler = Crawler::bootstrap_async(Options {
    ///     local_browser: false,
    ///     ..Options::default()
    /// }).await?;
    /// let urls = ["https://example.com/".into(), "https://example.org/".into()];
    /// let mut results = crawler.arun_many_stream(&urls, CrawlerRunConfig::default());
    /// while let Some(page) = results.recv().await {
    ///     if page.success {
    ///         println!("{}", page.markdown.raw);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if called outside the process orchestration runtime.
    pub fn arun_many_stream(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> mpsc::Receiver<oxcrawl_core::CrawlResult> {
        self.pipeline.spawn_many(urls, &cfg)
    }

    /// Writes crawl results to the supplied channel.
    ///
    /// Deep crawls publish pages as traversal progresses. Adaptive crawls
    /// publish their results after the scheduler returns. If both modes are
    /// configured, adaptive mode takes precedence, as with [`Self::arun`].
    /// Fetching waits for space in the channel before starting. Deep crawls
    /// also wait for space before each subsequent page or sitemap discovery.
    /// Read from the receiver concurrently when the channel can fill.
    /// Closing the receiver cancels pending crawl futures in all modes.
    pub async fn crawl_stream(
        &self,
        url: &str,
        cfg: CrawlerRunConfig,
        tx: Sender<oxcrawl_core::CrawlResult>,
    ) {
        if cfg.adaptive.is_none() && cfg.deep.is_some() {
            let _ = deep_crawl(&self.pipeline, url, cfg, Some(tx)).await;
            return;
        }
        oxcrawl_async::select! {
            biased;
            _ = tx.closed() => {}
            _ = async {
                let Ok(output) = tx.reserve().await else {
                    return;
                };
                if cfg.adaptive.is_some() {
                    let mut results = self.arun(url, cfg).await.into_iter();
                    let Some(first) = results.next() else {
                        return;
                    };
                    output.send(first);
                    for result in results {
                        if tx.send(result).await.is_err() {
                            break;
                        }
                    }
                } else {
                    output.send(self.pipeline.arun(url, &cfg).await);
                }
            } => {}
        }
    }
}

fn site_policies_from_env() -> std::io::Result<Vec<SitePolicy>> {
    let sites: Vec<SitePolicy> = match std::env::var("OXCRAWL_SITE_POLICIES") {
        Ok(json) => serde_json::from_str(&json).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid OXCRAWL_SITE_POLICIES: {e}"),
            )
        })?,
        Err(std::env::VarError::NotPresent) => Vec::new(),
        Err(e) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, e)),
    };
    for site in &sites {
        oxcrawl_core::origin(&site.url_prefix)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    }
    Ok(sites)
}

fn approved_sources_from_env() -> std::io::Result<Option<Arc<ApprovedSources>>> {
    read_approved_sources(
        std::env::var("OXCRAWL_APPROVED_SOURCES_REQUIRED"),
        std::env::var("OXCRAWL_APPROVED_SOURCES"),
    )
}

fn read_approved_sources(
    required: Result<String, std::env::VarError>,
    manifest: Result<String, std::env::VarError>,
) -> std::io::Result<Option<Arc<ApprovedSources>>> {
    use std::env::VarError;
    use std::io::{Error, ErrorKind::InvalidInput};

    let required = match required.as_deref() {
        Ok("1") => true,
        Ok("0") | Err(VarError::NotPresent) => false,
        _ => {
            return Err(Error::new(
                InvalidInput,
                "OXCRAWL_APPROVED_SOURCES_REQUIRED must be 0 or 1",
            ));
        }
    };
    match manifest {
        Ok(json) => ApprovedSources::from_json(&json)
            .map(|sources| Some(Arc::new(sources)))
            .map_err(|error| {
                Error::new(
                    InvalidInput,
                    format!("invalid OXCRAWL_APPROVED_SOURCES: {error}"),
                )
            }),
        Err(VarError::NotPresent) if !required => Ok(None),
        Err(VarError::NotPresent) => Err(Error::new(
            InvalidInput,
            "OXCRAWL_APPROVED_SOURCES is required by OXCRAWL_APPROVED_SOURCES_REQUIRED=1",
        )),
        Err(VarError::NotUnicode(_)) => Err(Error::new(
            InvalidInput,
            "OXCRAWL_APPROVED_SOURCES must be UTF-8",
        )),
    }
}

struct IdleFetch;

#[async_trait]
impl Fetcher for IdleFetch {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        Err(CrawlError::fetch(format!(
            "admit replica does not fetch {}",
            req.url
        )))
    }
}

struct IdleProcess;

impl PageProcessor for IdleProcess {
    fn process(&self, _page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
        ProcessedPage::default()
    }
}

/// A non-policy redirect uses the normal signed fetch during a leased crawl.
struct RobotsProbeFetch {
    direct: Arc<dyn Fetcher>,
    signed: Arc<dyn Fetcher>,
}

#[async_trait]
impl Fetcher for RobotsProbeFetch {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let literal_policy = url::Url::parse(&req.url).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.path() == "/robots.txt"
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
        });
        let page_probe = origin(&req.url)
            .ok()
            .and_then(|origin| page_probe_for_origin(&origin));
        if !literal_policy || page_probe.is_none() {
            if request_signing::current_request_audit().is_none() {
                // This typed failure leaves the cache unchanged. A leased crawl
                // can retry and follow the publisher's redirect with a signature.
                return Err(CrawlError::SignerUnavailable);
            }
            return with_page_probe(None, self.signed.fetch(req)).await;
        }
        if !req.public_only
            || req.follow_redirects
            || req.method != "GET"
            || !req.body.is_empty()
            || req.proxy.is_some()
            || req.browser.proxy.is_some()
            || req.origin_budget.is_none()
        {
            return Err(CrawlError::SignerUnavailable);
        }
        req.signing = None;
        self.direct.fetch(req).await
    }
}

#[cfg(test)]
mod robots_probe_tests {
    use super::*;
    use oxcrawl_core::{OriginLimiter, SharedOriginBudget};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Transport(AtomicUsize);

    #[async_trait]
    impl Fetcher for Transport {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            assert!(request.signing.is_none());
            assert!(request.origin_budget.is_some());
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(FetchedPage::default())
        }
    }

    struct Limiter;

    #[async_trait]
    impl OriginLimiter for Limiter {
        async fn defer(
            &self,
            _: &str,
            _: std::time::Duration,
            _: Option<request_signing::SigningLease>,
        ) -> Result<(), CrawlError> {
            Ok(())
        }

        async fn acquire(
            &self,
            _: &str,
            _: std::time::Duration,
            _: Option<request_signing::SigningLease>,
        ) -> Result<(), CrawlError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn unsigned_robots_is_limited_to_budgeted_public_policy_gets() {
        let direct = Arc::new(Transport::default());
        let signed = Arc::new(Transport::default());
        let fetch = RobotsProbeFetch {
            direct: direct.clone(),
            signed: signed.clone(),
        };
        let request = FetchRequest {
            url: "https://example.com/robots.txt".into(),
            public_only: true,
            follow_redirects: false,
            ..Default::default()
        };
        assert!(fetch.fetch(request.clone()).await.is_err());

        let mut request = request;
        request.origin_budget = Some(SharedOriginBudget {
            lease: None,
            limiter: Arc::new(Limiter),
            min_spacing: std::time::Duration::ZERO,
        });
        assert!(fetch.fetch(request.clone()).await.is_err());
        let probe = || Some(("https://example.com".into(), "trial-fixture".into()));
        with_page_probe(probe(), fetch.fetch(request.clone()))
            .await
            .unwrap();
        for url in [
            "https://example.com/page",
            "https://example.com/robots.txt?probe=true",
        ] {
            let mut redirected = request.clone();
            redirected.url = url.into();
            assert!(
                with_page_probe(probe(), fetch.fetch(redirected))
                    .await
                    .is_err()
            );
        }
        request.follow_redirects = true;
        assert!(
            with_page_probe(probe(), fetch.fetch(request))
                .await
                .is_err()
        );
        assert_eq!(direct.0.load(Ordering::Relaxed), 1);
        assert_eq!(signed.0.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod signing_options_tests {
    use super::Crawler;

    #[test]
    fn unsigned_local_options_skip_env_signing() {
        let mut opts = super::Options {
            sign_requests: false,
            require_request_signing: true,
            ..super::Options::default()
        };
        let mut loaded = false;
        Crawler::prepare_request_signing(&mut opts, Ok("1".into()), || {
            loaded = true;
            Ok(None)
        })
        .unwrap();
        assert!(!loaded);
        assert!(opts.request_signer.is_none());
        assert!(!opts.browser.signed_transport);

        let mut invalid = super::Options {
            sign_requests: false,
            ..super::Options::default()
        };
        Crawler::prepare_request_signing(&mut invalid, Ok("required".into()), || {
            panic!("local signing must not load a signer");
        })
        .unwrap();
        assert!(invalid.request_signer.is_none());
    }

    #[test]
    fn required_signing_still_fails_without_a_signer() {
        let mut opts = super::Options::default();
        assert!(opts.sign_requests);
        let error =
            Crawler::prepare_request_signing(&mut opts, Ok("1".into()), || Ok(None)).unwrap_err();
        assert!(error.to_string().contains("request signing is required"));
    }
}

/// Install context here, sign only at the final transport boundary (including redirects).
struct SigningFetch {
    host_pace: Arc<HostPace>,
    inner: Arc<dyn Fetcher>,
    signer: Arc<dyn request_signing::RequestSigner>,
}
#[async_trait]
impl Fetcher for SigningFetch {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        if req.proxy.is_some() || req.browser.proxy.is_some() {
            return Err(CrawlError::fetch(
                "signed fixed-egress crawling forbids caller-selected proxies",
            ));
        }
        req.origin_budget = self.host_pace.wire_budget(req.origin_spacing);
        req.signing = Some(request_signing::SigningContext::current(
            self.signer.clone(),
        )?);
        req.browser.signed_transport = true;
        self.inner.fetch(req).await
    }
}

/// An isolated deployment canary: no frontier, page request or local task state is opened.
pub async fn probe_configured_signer(
    engine: Arc<UringEngine>,
) -> Result<serde_json::Value, CrawlError> {
    let signer = kms_signing::from_env(engine.clone())
        .map_err(|_| CrawlError::fetch("invalid KMS probe configuration"))?
        .or(signing::from_env(engine)
            .map_err(|_| CrawlError::fetch("invalid signer probe configuration"))?)
        .ok_or_else(|| CrawlError::fetch("signer probe requires a configured backend"))?;
    request_signing::verify_signer_key(signer.clone()).await?;
    Ok(
        serde_json::json!({"scope":"signing key availability and public-key pin only","algorithm":"ed25519","key_id":signer.key_id(),"identity":signer.identity(),"verified":true}),
    )
}

#[cfg(test)]
mod approved_sources_tests {
    use super::*;
    use std::env::VarError;

    #[test]
    fn required_approved_sources_fail_closed_on_missing_or_invalid_configuration() {
        let missing = || Err(VarError::NotPresent);
        let required = || Ok("1".into());
        assert!(
            read_approved_sources(missing(), missing())
                .unwrap()
                .is_none()
        );
        assert!(
            read_approved_sources(Ok("0".into()), missing())
                .unwrap()
                .is_none()
        );
        let error = read_approved_sources(required(), missing()).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("is required"));
        assert!(read_approved_sources(Ok("true".into()), Ok("{}".into())).is_err());
        for manifest in [
            "",
            "null",
            "{}{}",
            r#"{"https://publisher.example/data":"review-1","https://publisher.example/data":"review-2"}"#,
            r#"{"https://publisher.example/data":"review-1","https://PUBLISHER.example/data":"review-2"}"#,
            r#"{"https://publisher.example/data":{"review":"review-1","fields":{"count":"number","\u0063ount":"boolean"}}}"#,
        ] {
            assert!(
                read_approved_sources(required(), Ok(manifest.into())).is_err(),
                "{manifest}"
            );
        }

        let url = "https://publisher.example/data";
        let empty = read_approved_sources(required(), Ok("{}".into()))
            .unwrap()
            .unwrap();
        assert!(empty.validate_policy_origin(url).is_err());
        let manifest = r#"{"https://publisher.example/data":{"review":"review-1","fields":{"count":"number"}}}"#;
        let sources = read_approved_sources(required(), Ok(manifest.into()))
            .unwrap()
            .unwrap();
        assert!(sources.validate_policy_origin(url).is_ok());
    }
}
