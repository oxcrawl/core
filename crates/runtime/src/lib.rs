//! Composition root. HTTP goes to the io_uring shards and falls back to hyper.
//! Browser fetches use the Chromium pool. `arun` on the pipeline stays single-page;
//! deep and adaptive crawls live in the scheduler.

use async_trait::async_trait;
use crawl4rs_cache::SqliteCache;
use crawl4rs_extract::StrategyExtractor;
use crawl4rs_fetch_browser::{BrowserFetcher, BrowserPool, CdpFactory};
use crawl4rs_fetch_tokio::TokioFetcher;
use crawl4rs_fetch_uring::UringEngine;
use crawl4rs_html::HtmlProcessor;
use crawl4rs_observe::AdaptiveMemory;
use crawl4rs_schedule::{RobotsCache, TokenLimiter, adaptive_crawl, deep_crawl};

mod llm;
pub use llm::{LlmSettings, OpenAiLlm, llm_from_env};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{self, Sender};

pub use crawl4rs_core::*;
pub use crawl4rs_observe::{memory_pressure, try_load_probe};
pub use crawl4rs_schedule::seed_sitemaps;

pub struct Options {
    pub shards: usize,
    pub sqpoll: bool,
    pub cache_dir: PathBuf,
    pub per_host_rps: f64,
    pub max_in_flight: usize,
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
            shards,
            sqpoll: std::env::var("CRAWL4RS_SQPOLL").ok().as_deref() == Some("1"),
            cache_dir: PathBuf::from(".crawl4rs"),
            per_host_rps: std::env::var("OXCRAWL_RPS")
                .or_else(|_| std::env::var("CRAWL4RS_RPS"))
                .ok()
                .and_then(|value| value.parse().ok())
                // A single request per second is a conservative default for
                // unsolicited crawling. Publisher directives can slow this
                // down further, but never speed it up.
                .unwrap_or(1.0),
            max_in_flight: std::env::var("CRAWL4RS_MAX_IN_FLIGHT")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|n| *n >= 1)
                .unwrap_or(64),
            browser: BrowserConfig::default(),
            local_browser: true,
        }
    }
}

pub struct Crawler {
    pipeline: Pipeline,
    browser_pool: Option<Arc<BrowserPool>>,
}

impl Crawler {
    pub fn from_pipeline(pipeline: Pipeline) -> Self {
        Self {
            pipeline,
            browser_pool: None,
        }
    }

    /// Admit replicas do not open sockets or browsers. Calling `arun` fails the page.
    pub fn idle() -> Self {
        let fetch: Arc<dyn Fetcher> = Arc::new(IdleFetch);
        Self {
            pipeline: Pipeline {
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
            },
            browser_pool: None,
        }
    }

    pub fn bootstrap(opts: Options) -> std::io::Result<Self> {
        let tokio_http = Arc::new(TokioFetcher::new());
        let uring = UringEngine::spawn(opts.shards, opts.sqpoll)
            .ok()
            .map(Arc::new);
        let http: Arc<dyn Fetcher> = Arc::new(HybridHttp {
            uring,
            tokio: tokio_http.clone(),
        });
        let (browser, browser_pool): (Arc<dyn Fetcher>, Option<Arc<BrowserPool>>) =
            if opts.local_browser {
                let pool = BrowserPool::new(Arc::new(CdpFactory));
                (Arc::new(BrowserFetcher::new(Arc::clone(&pool))), Some(pool))
            } else {
                (Arc::new(IdleFetch), None)
            };
        let cache = SqliteCache::open(&opts.cache_dir)?;
        // Only trusted process configuration can override robots denial.
        // For example, an authorized deployment may set:
        // OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES=https://publisher.example/
        // This requires direct publisher permission and never bypasses a
        // Cloudflare challenge or access denial.
        let authorized_prefixes = match std::env::var("OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES")
            .or_else(|_| std::env::var("CRAWL4RS_ROBOTS_AUTHORIZED_URL_PREFIXES"))
        {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => String::new(),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES is not valid Unicode",
                ));
            }
        }
        .split(',')
        .map(str::trim)
        .filter(|prefix| !prefix.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
        let robots = RobotsCache::with_authorized_prefixes(
            http.clone(),
            opts.browser.user_agent.clone(),
            authorized_prefixes,
        )
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
        let pipeline = Pipeline {
            http,
            browser,
            cache: Arc::new(cache),
            robots: Arc::new(robots),
            process: Arc::new(HtmlProcessor),
            extract: Arc::new(StrategyExtractor::new(llm_from_env())),
            limiter: Arc::new(TokenLimiter::new(
                opts.per_host_rps,
                opts.per_host_rps.max(1.0),
            )),
            memory: AdaptiveMemory::new(1, opts.max_in_flight),
            browser_config: opts.browser.clone(),
            default_user_agent: opts.browser.user_agent,
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: opts.local_browser,
            host_pace: HostPace::new(),
        };
        Ok(Self {
            pipeline,
            browser_pool,
        })
    }

    /// Launch the resident Chromium before the browser worker takes work.
    pub async fn warm_browser(&self) -> Result<(), CrawlError> {
        let Some(pool) = &self.browser_pool else {
            return Err(CrawlError::fetch("browser pool is not configured"));
        };
        pool.warm(&self.pipeline.browser_config).await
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
    pub async fn arun(&self, url: &str, cfg: CrawlerRunConfig) -> Vec<crawl4rs_core::CrawlResult> {
        if cfg.adaptive.is_some() {
            return adaptive_crawl(&self.pipeline, url, cfg).await;
        }
        if cfg.deep.is_some() {
            return deep_crawl(&self.pipeline, url, cfg, None).await;
        }
        vec![self.pipeline.arun(url, &cfg).await]
    }

    pub async fn arun_many(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> Vec<crawl4rs_core::CrawlResult> {
        self.pipeline.arun_many(urls, &cfg).await
    }

    /// Completion order. The server uses this when `config.stream` is set.
    pub fn arun_many_stream(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> mpsc::Receiver<crawl4rs_core::CrawlResult> {
        let configs = if cfg.configs.is_empty() {
            vec![cfg]
        } else {
            cfg.configs.clone()
        };
        let bound = configs
            .first()
            .map(|item| item.semaphore_count.max(1))
            .unwrap_or(1);
        let mut indexed = self.pipeline.spawn_matched(urls, &configs);
        let (tx, rx) = mpsc::channel(bound);
        tokio::spawn(async move {
            while let Some((_idx, result)) = indexed.recv().await {
                if tx.send(result).await.is_err() {
                    break;
                }
            }
        });
        rx
    }

    pub async fn crawl_stream(
        &self,
        url: &str,
        cfg: CrawlerRunConfig,
        tx: Sender<crawl4rs_core::CrawlResult>,
    ) {
        if cfg.deep.is_some() {
            let _ = deep_crawl(&self.pipeline, url, cfg, Some(tx)).await;
            return;
        }
        if cfg.adaptive.is_some() {
            for result in self.arun(url, cfg).await {
                if tx.send(result).await.is_err() {
                    return;
                }
            }
            return;
        }
        if tx.send(self.pipeline.arun(url, &cfg).await).await.is_err() {}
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

struct HybridHttp {
    uring: Option<Arc<UringEngine>>,
    tokio: Arc<TokioFetcher>,
}

#[async_trait]
impl Fetcher for HybridHttp {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, crawl4rs_core::CrawlError> {
        self.fetch_rustls(&req).await
    }
}

impl HybridHttp {
    async fn fetch_rustls(&self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        if let Some(uring) = &self.uring {
            // A blackholed address or a stalled handshake used to burn the
            // whole page timeout before hyper could answer. The shard still
            // owns the job until this await finishes, so the cap is the job
            // deadline, not a dropped receiver.
            let mut quick = req.clone();
            quick.timeout = quick.timeout.min(Duration::from_secs(2));
            match uring.fetch(quick).await {
                Ok(page) => Ok(page),
                Err(err) => {
                    tracing::debug!(%err, "uring fetch failed, falling back to hyper");
                    self.tokio.fetch(req.clone()).await
                }
            }
        } else {
            self.tokio.fetch(req.clone()).await
        }
    }
}
