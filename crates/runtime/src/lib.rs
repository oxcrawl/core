//! Composition root. Policy-controlled HTTP uses single-round-trip io_uring requests.
//! Browser fetches use the Chromium pool. `arun` on the pipeline stays single-page;
//! deep and adaptive crawls live in the scheduler.

use async_trait::async_trait;
use crawl4rs_extract::StrategyExtractor;
use crawl4rs_fetch_browser::{BrowserFetcher, BrowserPool, CdpFactory};
pub use crawl4rs_fetch_uring::UringEngine;
use crawl4rs_html::HtmlProcessor;
use crawl4rs_observe::AdaptiveMemory;
use crawl4rs_schedule::{RobotsCache, TokenLimiter, adaptive_crawl, deep_crawl};

mod document;
mod llm;
pub use llm::{LlmSettings, OpenAiLlm, llm_from_env};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc::{self, Sender};

pub use crawl4rs_core::*;
pub use crawl4rs_observe::{memory_pressure, try_load_probe};
pub use crawl4rs_schedule::seed_sitemaps;

pub struct Options {
    pub shards: usize,
    pub sqpoll: bool,
    /// Compatibility field; production does not use local page caching.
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
    io: Option<Arc<UringEngine>>,
    browser_pool: Option<Arc<BrowserPool>>,
}

impl Crawler {
    pub fn from_pipeline(pipeline: Pipeline) -> Self {
        Self {
            pipeline,
            browser_pool: None,
            io: None,
        }
    }

    /// Admit replicas do not open sockets or browsers. Calling `arun` fails the page.
    pub fn idle() -> Self {
        let fetch: Arc<dyn Fetcher> = Arc::new(IdleFetch);
        Self {
            pipeline: Pipeline {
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
            },
            browser_pool: None,
            io: None,
        }
    }

    pub fn bootstrap(opts: Options) -> std::io::Result<Self> {
        let mut engine = UringEngine::spawn(opts.shards, opts.sqpoll)?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine))
    }

    pub async fn bootstrap_async(opts: Options) -> std::io::Result<Self> {
        let mut engine = UringEngine::start(opts.shards, opts.sqpoll).await?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine))
    }

    fn compose(opts: Options, engine: Arc<UringEngine>) -> std::io::Result<Self> {
        let http: Arc<dyn Fetcher> = engine.clone();
        let (browser, browser_pool): (Arc<dyn Fetcher>, Option<Arc<BrowserPool>>) =
            if opts.local_browser {
                let pool = BrowserPool::new(Arc::new(CdpFactory));
                (Arc::new(BrowserFetcher::new(Arc::clone(&pool))), Some(pool))
            } else {
                (Arc::new(IdleFetch), None)
            };
        let cache = NullCache;
        for name in [
            "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES",
            "CRAWL4RS_ROBOTS_AUTHORIZED_URL_PREFIXES",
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
        let site_policies: Vec<crawl4rs_core::SitePolicy> =
            match std::env::var("OXCRAWL_SITE_POLICIES") {
                Ok(json) => serde_json::from_str(&json).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("invalid OXCRAWL_SITE_POLICIES: {e}"),
                    )
                })?,
                Err(std::env::VarError::NotPresent) => Vec::new(),
                Err(e) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, e)),
            };
        for site in &site_policies {
            crawl4rs_core::origin(&site.url_prefix)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        }
        let host_pace = HostPace::new();
        let robots = RobotsCache::new(http.clone(), opts.browser.user_agent.clone())
            .with_coordinator(host_pace.clone());
        let llm = llm_from_env(http.clone());
        let document_parser = document::parser_from_env(http.clone())?;
        let pipeline = Pipeline {
            site_policies: Arc::new(site_policies),
            http,
            browser,
            cache: Arc::new(cache),
            robots: Arc::new(robots),
            process: Arc::new(HtmlProcessor),
            extract: Arc::new(StrategyExtractor::new(llm).with_document_parser(document_parser)),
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
            host_pace,
        };
        Ok(Self {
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
                serde_json::json!({"scope": "fetch transport", "capabilities": engine.capabilities(), "load": engine.load()})
            }
            None => serde_json::json!({"scope": "fetch transport", "configured": false}),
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
    pub async fn arun(&self, url: &str, cfg: CrawlerRunConfig) -> Vec<crawl4rs_core::CrawlResult> {
        if let Err(error) = cfg.validate() {
            return vec![CrawlResult::failure(url, error)];
        }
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
