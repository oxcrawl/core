//! Local measurement adapter. All publisher traffic uses the production crawler.
use async_trait::async_trait;
use crawl4rs::*;
use crawl4rs_schedule::RobotsCache;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    sync::Semaphore,
};

struct Coordinator(String);
impl Coordinator {
    async fn call(&self, op: &str, key: &str, ms: u64) -> Result<u64, CrawlError> {
        let path = self.0.clone();
        let payload = format!("{}\n", json!([op, key, ms]));
        crawl4rs_async::island::initialize();
        crawl4rs_async::island::spawn(async move {
            let mut sock = UnixStream::connect(&path).await?;
            sock.write_all(payload.as_bytes()).await?;
            let mut line = String::new();
            BufReader::new(sock).read_line(&mut line).await?;
            line.trim()
                .parse()
                .map_err(|_| CrawlError::Other("benchmark coordinator unavailable".into()))
        })
        .await
    }
}
#[async_trait]
impl OriginLimiter for Coordinator {
    async fn defer(
        &self,
        origin: &str,
        duration: Duration,
        _: Option<request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        self.call(
            "defer",
            origin,
            duration.as_millis().min(u64::MAX as u128) as u64,
        )
        .await?;
        Ok(())
    }
    async fn acquire(
        &self,
        origin: &str,
        spacing: Duration,
        _: Option<request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        loop {
            let wait = self
                .call(
                    "slot",
                    origin,
                    spacing.as_millis().clamp(1000, u64::MAX as u128) as u64,
                )
                .await?;
            if wait == 0 {
                return Ok(());
            }
            crawl4rs_async::sleep(Duration::from_millis(wait)).await;
        }
    }
}
struct Budgeted {
    inner: Arc<dyn Fetcher>,
    pace: Arc<HostPace>,
    browser: Option<Semaphore>,
}
#[async_trait]
impl Fetcher for Budgeted {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let _permit = match &self.browser {
            Some(s) => Some(s.acquire().await.unwrap()),
            None => None,
        };
        req.origin_budget = self.pace.wire_budget(req.origin_spacing);
        self.inner.fetch(req).await
    }
}
struct Policy {
    local: RobotsCache,
    coordinator: Arc<Coordinator>,
}
#[async_trait]
impl RobotsPolicy for Policy {
    async fn allowed(&self, url: &str, ua: &str) -> Result<bool, CrawlError> {
        self.allowed_public(url, ua, true).await
    }
    async fn allowed_public(&self, url: &str, ua: &str, public: bool) -> Result<bool, CrawlError> {
        let mut key = url::Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
        key.set_fragment(None);
        let allowed = self.local.allowed_public(url, ua, public).await?;
        if !allowed {
            self.coordinator.call("deny", key.as_str(), 0).await?;
        } else if self.coordinator.call("denied", key.as_str(), 0).await? != 0 {
            return Err(CrawlError::PolicyDenied("paired robots protection".into()));
        }
        Ok(allowed)
    }
    async fn min_interval(&self, url: &str, ua: &str) -> Duration {
        self.local.min_interval(url, ua).await
    }
    async fn signals_public(
        &self,
        url: &str,
        ua: &str,
        public: bool,
    ) -> Result<ContentSignals, CrawlError> {
        self.local.signals_public(url, ua, public).await
    }
    async fn pace(&self, url: &str, ua: &str) -> Duration {
        self.local.pace(url, ua).await
    }
}
struct MeasuredProcessor {
    inner: Arc<dyn PageProcessor>,
    markdown: Arc<std::sync::atomic::AtomicUsize>,
}
impl PageProcessor for MeasuredProcessor {
    fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage {
        let result = self.inner.process(page, cfg);
        self.markdown.store(
            result.markdown.raw.trim().len(),
            std::sync::atomic::Ordering::Relaxed,
        );
        result
    }
}

#[compio::main]
async fn main() {
    crawl4rs_async::orchestrator::bind();
    let coordinator = Arc::new(Coordinator(
        std::env::args().nth(1).expect("coordinator socket"),
    ));
    let owner = Crawler::bootstrap_async(Options {
        shards: 1,
        per_host_rps: 1.,
        max_in_flight: 16,
        local_browser: true,
        ..Default::default()
    })
    .await
    .expect("crawler startup");
    let mut pipeline = owner.pipeline().clone();
    pipeline
        .host_pace
        .set_regional_limiter(coordinator.clone())
        .unwrap();
    pipeline.http = Arc::new(Budgeted {
        inner: pipeline.http,
        pace: pipeline.host_pace.clone(),
        browser: None,
    });
    pipeline.browser = Arc::new(Budgeted {
        inner: pipeline.browser,
        pace: pipeline.host_pace.clone(),
        browser: Some(Semaphore::new(1)),
    });
    pipeline.robots = Arc::new(Policy {
        local: RobotsCache::new(pipeline.http.clone(), pipeline.default_user_agent.clone())
            .with_coordinator(pipeline.host_pace.clone()),
        coordinator,
    });

    let admission = Arc::new(Semaphore::new(16));
    let (job_tx, mut job_rx) = crawl4rs_async::sync::mpsc::unbounded_channel::<Value>();
    // Keep blocking stdin off the orchestration thread so in-flight crawls keep polling.
    std::thread::Builder::new()
        .name("live-worker-stdin".into())
        .spawn(move || {
            for line in io::stdin().lines() {
                let job: Value = serde_json::from_str(&line.expect("stdin")).expect("job json");
                if job_tx.send(job).is_err() {
                    break;
                }
            }
        })
        .expect("stdin reader");

    println!("ready");
    while let Some(job) = job_rx.recv().await {
        let mut pipeline = pipeline.clone();
        let permit = admission.clone().acquire_owned().await.unwrap();
        crawl4rs_async::spawn_detached(async move {
            let _permit = permit;
            let start = Instant::now();
            let mode = if job["mode"] == "auto" {
                FetchMode::Auto
            } else {
                FetchMode::Http
            };
            let cfg = CrawlerRunConfig {
                fetch_mode: mode,
                cache_mode: CacheMode::Bypass,
                public_only: true,
                check_robots_txt: true,
                page_timeout_ms: 30000,
                max_retries: 1,
                ..Default::default()
            };
            let markdown = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            pipeline.process = Arc::new(MeasuredProcessor {
                inner: pipeline.process,
                markdown: markdown.clone(),
            });
            let crawler = Crawler::from_pipeline(pipeline);
            let r = crawler
                .arun(job["url"].as_str().unwrap(), cfg)
                .await
                .remove(0);
            let row = json!({
                "id": job["id"],
                "ok": r.success,
                "markdown_bytes": markdown.load(std::sync::atomic::Ordering::Relaxed),
                "delivered_bytes": r.markdown.raw.trim().len(),
                "status": r.status_code,
                "elapsed_ms": start.elapsed().as_millis(),
                "fetch_us": (r.fetch_us > 0).then_some(r.fetch_us),
                "process_us": (r.process_us > 0).then_some(r.process_us),
                "error": r.error_message.chars().take(2048).collect::<String>(),
                "execution": r.execution,
                "content_quality": r.content_quality,
                "saving": r.policy.map(|p| p.saving_mode),
                "final_url": r.final_url,
            });
            writeln!(io::stdout().lock(), "{row}").unwrap();
        });
    }
    admission.acquire_many(16).await.unwrap().forget();
}
