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
use crawl4rs_schedule::{adaptive_crawl, deep_crawl, RobotsCache, TokenLimiter};

mod llm;
pub use llm::{llm_from_env, LlmSettings, OpenAiLlm};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;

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
            per_host_rps: std::env::var("CRAWL4RS_RPS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(10.0),
            max_in_flight: 64,
            browser: BrowserConfig::default(),
        }
    }
}

pub struct Crawler {
    pipeline: Pipeline,
}

impl Crawler {
    pub fn from_pipeline(pipeline: Pipeline) -> Self {
        Self { pipeline }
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
        let pool = BrowserPool::new(Arc::new(CdpFactory));
        let browser: Arc<dyn Fetcher> = Arc::new(BrowserFetcher::new(pool));
        let cache = SqliteCache::open(&opts.cache_dir)?;
        let robots = RobotsCache::new(http.clone(), opts.browser.user_agent.clone());
        let pipeline = Pipeline {
            http,
            browser,
            cache: Arc::new(cache),
            robots: Arc::new(robots),
            process: Arc::new(HtmlProcessor),
            extract: Arc::new(StrategyExtractor::new(llm_from_env())),
            limiter: Arc::new(TokenLimiter::new(opts.per_host_rps, opts.per_host_rps.max(1.0))),
            memory: AdaptiveMemory::new(1, opts.max_in_flight),
            browser_config: opts.browser.clone(),
            default_user_agent: opts.browser.user_agent,
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        Ok(Self { pipeline })
    }

    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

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

    pub async fn crawl_stream(
        &self,
        url: &str,
        cfg: CrawlerRunConfig,
        tx: UnboundedSender<crawl4rs_core::CrawlResult>,
    ) {
        if cfg.deep.is_some() {
            let _ = deep_crawl(&self.pipeline, url, cfg, Some(tx)).await;
            return;
        }
        for result in self.arun(url, cfg).await {
            let _ = tx.send(result);
        }
    }
}

struct HybridHttp {
    uring: Option<Arc<UringEngine>>,
    tokio: Arc<TokioFetcher>,
}

#[async_trait]
impl Fetcher for HybridHttp {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, crawl4rs_core::CrawlError> {
        let page = if let Some(uring) = &self.uring {
            // A blackholed address or a stalled handshake used to burn the
            // whole page timeout before hyper could answer. The shard still
            // owns the job until this await finishes, so the cap is the job
            // deadline, not a dropped receiver.
            let mut quick = req.clone();
            quick.timeout = quick.timeout.min(Duration::from_secs(2));
            match uring.fetch(quick).await {
                Ok(page) => page,
                Err(err) => {
                    tracing::debug!(%err, "uring fetch failed, falling back to hyper");
                    self.tokio.fetch(req.clone()).await?
                }
            }
        } else {
            self.tokio.fetch(req.clone()).await?
        };
        if block_reason(page.status, &page.body).is_none() {
            return Ok(page);
        }
        match impersonate::fetch(&req).await {
            Ok(next) if block_reason(next.status, &next.body).is_none() => Ok(next),
            Ok(_) | Err(_) => Ok(page),
        }
    }
}

mod impersonate;
