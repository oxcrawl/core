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
    /// HTTP workers leave this false so a challenge is queued, not rendered here.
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
            per_host_rps: std::env::var("CRAWL4RS_RPS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(10.0),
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
        let robots = RobotsCache::new(http.clone(), opts.browser.user_agent.clone());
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
        let primary = self.fetch_rustls(&req).await;
        if matches!(&primary, Ok(page) if block_reason(page.status, &page.body).is_none()) {
            return primary;
        }
        // A rustls reset never produces a body, so the challenge check above
        // cannot reach BoringSSL on its own. Keep the impersonated page only
        // when that body is itself usable.
        adopt_fetch(primary, impersonate::fetch(&req).await)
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

fn adopt_fetch(
    primary: Result<FetchedPage, CrawlError>,
    fallback: Result<FetchedPage, CrawlError>,
) -> Result<FetchedPage, CrawlError> {
    match primary {
        Ok(page) if block_reason(page.status, &page.body).is_none() => Ok(page),
        other => match fallback {
            Ok(next) if block_reason(next.status, &next.body).is_none() => Ok(next),
            _ => other,
        },
    }
}

mod impersonate;

#[cfg(test)]
mod adopt_tests {
    use super::*;

    fn page(body: &str) -> FetchedPage {
        FetchedPage {
            status: 200,
            body: body.as_bytes().to_vec(),
            ..FetchedPage::default()
        }
    }

    #[test]
    fn clean_primary_is_kept() {
        let primary = page(
            "<html><body><p>real article text that is long enough to keep as content.</p></body></html>",
        );
        let fallback = page(
            "<html><body><p>other article text that is also long enough to keep.</p></body></html>",
        );
        let kept = adopt_fetch(Ok(primary.clone()), Ok(fallback)).unwrap();
        assert_eq!(kept.body, primary.body);
    }

    #[test]
    fn transport_error_adopts_a_clean_impersonated_page() {
        let fallback = page(
            "<html><body><p>real article text that is long enough to keep as content.</p></body></html>",
        );
        let kept = adopt_fetch(
            Err(CrawlError::fetch("connection reset")),
            Ok(fallback.clone()),
        )
        .unwrap();
        assert_eq!(kept.body, fallback.body);
    }

    #[test]
    fn transport_error_stays_when_impersonation_is_still_blocked() {
        let fallback = page("<html><body><p>Just a moment...</p></body></html>");
        let err =
            adopt_fetch(Err(CrawlError::fetch("connection reset")), Ok(fallback)).unwrap_err();
        assert!(err.to_string().contains("connection reset"));
    }
}
