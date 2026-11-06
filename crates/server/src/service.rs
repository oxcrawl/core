//! Shared crawl operations for `/v1` and the MCP tools.
//!
//! One page runs on the host owner and returns in the caller. A site crawl is
//! admitted, then filled in by this process or by the frontier worker.

use crate::meter::{Metrics, MAX_CRAWL_PAGES};
use crawl4rs::Crawler;
use crawl4rs_control::{
    BlobStore, CrawlEvent, CrawlHeader, CrawlProgress, Frontier, FrontierItem, JobStore, StoredPage,
};
use crawl4rs_core::{
    artifact_key, artifact_owned, cache_scope_for, canonical_http_url, host_name, host_of_url,
    screen_public_url, wants_browser, ArtifactRef, CrawlResult, CrawlerRunConfig, ExtractionMode,
    HostDirector, LinkSet, PageDocument,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRole {
    All,
    Http,
    Browser,
}

#[derive(Clone)]
pub struct CrawlService {
    pub crawler: Arc<Crawler>,
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
    pub role: WorkerRole,
    pub director: HostDirector,
    pub webhook_secret: Option<String>,
    pub metrics: Arc<Metrics>,
    quota: Arc<dyn Quota>,
    observer: Arc<dyn PageObserver>,
    closed: Arc<AtomicBool>,
    inflight: Arc<AtomicUsize>,
    wakes: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
}

/// Door check for a crawl or a single page. The returned guard is dropped when that work ends.
pub trait Quota: Send + Sync {
    fn reserve(&self, tenant: &str, pages: u64) -> Result<Box<dyn Send + Sync>, String>;
}

/// Finished-page notice. Implementations must not change the crawl result.
pub trait PageObserver: Send + Sync {
    fn on_page(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64);
}

struct AllowAll;

impl Quota for AllowAll {
    fn reserve(&self, _tenant: &str, _pages: u64) -> Result<Box<dyn Send + Sync>, String> {
        Ok(Box::new(()))
    }
}

struct NopObserver;

impl PageObserver for NopObserver {
    fn on_page(&self, _tenant: &str, _browser: bool, _llm: bool, _artifact_bytes: u64) {}
}

struct WorkGuard(Arc<AtomicUsize>);

impl Drop for WorkGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub enum FetchOutcome {
    Page(PageDocument),
    Remote { peer: String },
}

#[derive(Debug)]
pub enum AdmitOutcome {
    Created { crawl_id: String },
    Existing { crawl_id: String },
}

impl CrawlService {
    pub fn new(
        crawler: Arc<Crawler>,
        jobs: Arc<dyn JobStore>,
        blobs: Arc<dyn BlobStore>,
        frontier: Arc<dyn Frontier>,
        role: WorkerRole,
        director: HostDirector,
        webhook_secret: Option<String>,
    ) -> Self {
        Self {
            crawler,
            jobs,
            blobs,
            frontier,
            role,
            director,
            webhook_secret,
            metrics: Arc::new(Metrics::default()),
            quota: Arc::new(AllowAll),
            observer: Arc::new(NopObserver),
            closed: Arc::new(AtomicBool::new(false)),
            inflight: Arc::new(AtomicUsize::new(0)),
            wakes: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn charge(&mut self, quota: Arc<dyn Quota>, observer: Arc<dyn PageObserver>) {
        self.quota = quota;
        self.observer = observer;
    }

    pub fn begin_shutdown(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub async fn drain_inflight(&self, limit: Duration) {
        let started = std::time::Instant::now();
        while self.inflight.load(Ordering::Acquire) > 0 && started.elapsed() < limit {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn metrics_text(&self) -> String {
        self.metrics.render(self.inflight.load(Ordering::Acquire))
    }

    fn track(&self) -> WorkGuard {
        self.inflight.fetch_add(1, Ordering::AcqRel);
        WorkGuard(Arc::clone(&self.inflight))
    }

    fn observe_page(&self, tenant: &str, browser: bool, llm: bool, artifacts: &[ArtifactRef]) {
        let bytes = artifacts.iter().map(|artifact| artifact.bytes).sum();
        self.observer.on_page(tenant, browser, llm, bytes);
    }

    pub async fn fetch_page(&self, tenant: &str, mut cfg: CrawlerRunConfig, url: &str) -> Result<FetchOutcome, String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("unavailable: shutting down".into());
        }
        prepare_public(&mut cfg, tenant);
        self.role.allows(&cfg)?;
        screen_public_url(url).await?;
        let _charge = self.quota.reserve(tenant, 1)?;
        let _guard = self.track();
        if !self.director.is_local(url) {
            if let Some(peer) = self.director.peer(self.director.owner(url)) {
                return Ok(FetchOutcome::Remote { peer: peer.to_string() });
            }
        }
        let browser = wants_browser(&cfg);
        let llm = matches!(cfg.extraction, ExtractionMode::Llm { .. });
        let result = self
            .crawler
            .arun(url, cfg)
            .await
            .into_iter()
            .next()
            .unwrap_or_else(|| crawl4rs_core::CrawlResult::failure(url, "no page"));
        let artifacts = self.store_artifacts(tenant, &result).await;
        self.observe_page(tenant, browser, llm, &artifacts);
        Ok(FetchOutcome::Page(PageDocument::from_result(&result, artifacts)))
    }

    pub async fn admit(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        if self.closed.load(Ordering::Acquire) {
            return Err("unavailable: shutting down".into());
        }
        prepare_public(&mut cfg, tenant);
        self.role.allows(&cfg)?;
        if urls.is_empty() {
            return Err("crawl needs a url".into());
        }
        let pages = crawl_page_cap(&urls, &cfg)?;
        for url in &urls {
            screen_public_url(url).await?;
        }
        if let Some(url) = &webhook_url {
            screen_public_url(url).await?;
        }
        if let Some(id) = self.find_idempotency(tenant, idempotency_key.as_deref()).await? {
            return Ok(AdmitOutcome::Existing { crawl_id: id });
        }
        let hold = self.quota.reserve(tenant, pages)?;
        let id = Uuid::new_v4().to_string();
        let distributed = self.frontier.is_distributed();
        let (spec, page_limit) = if distributed {
            let (spec, deep_limit) = spec_from(&mut cfg);
            let page_limit = if deep_limit > 0 { deep_limit } else { urls.len() as i64 };
            (Some(spec), page_limit)
        } else {
            (None, 0)
        };
        let payload_json = match &spec {
            Some(spec) => serde_json::to_string(spec).map_err(|err| err.to_string())?,
            None => "null".into(),
        };
        self.jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: tenant.to_string(),
                status: "running".into(),
                idempotency_key,
                webhook_url: webhook_url.clone(),
                payload_json,
            })
            .await
            .map_err(|err| err.to_string())?;
        if distributed {
            let _ = spec.expect("distributed admit stores a spec");
            self.jobs
                .set_page_limit(&id, page_limit)
                .await
                .map_err(|err| err.to_string())?;
            let accepted = self.jobs.reserve(&id, &urls).await.map_err(|err| err.to_string())?;
            if accepted.is_empty() {
                let _ = self.jobs.set_status(&id, "done").await;
                self.emit(&id, "done", json!({"pages": 0})).await;
                return Ok(AdmitOutcome::Created { crawl_id: id });
            }
            let items = self.seed_items(&id, tenant, &accepted, 0);
            if let Err(err) = self.frontier.enqueue_many(items).await {
                let _ = self.jobs.set_status(&id, "failed").await;
                self.emit(&id, "failed", json!({"error": err.to_string()})).await;
                return Err(err.to_string());
            }
            self.emit(&id, "started", json!({"pages": accepted.len(), "page_limit": page_limit})).await;
            drop(hold);
        } else {
            let guard = self.track();
            let service = self.clone();
            let crawl_id = id.clone();
            tokio::spawn(async move {
                service.run_local(crawl_id, urls, cfg).await;
                drop(guard);
                drop(hold);
            });
        }
        self.metrics.crawls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(AdmitOutcome::Created { crawl_id: id })
    }

    pub async fn pages(&self, id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, String> {
        self.jobs.list_pages(id, after, limit).await.map_err(|err| err.to_string())
    }

    pub async fn events_after(&self, id: &str, after: i64) -> Result<Vec<CrawlEvent>, String> {
        self.jobs.events_after(id, after).await.map_err(|err| err.to_string())
    }

    pub async fn find_idempotency(&self, tenant: &str, key: Option<&str>) -> Result<Option<String>, String> {
        let Some(key) = key else {
            return Ok(None);
        };
        self.jobs.find_idempotency(tenant, key).await.map_err(|err| err.to_string())
    }

    pub async fn header(&self, id: &str) -> Result<Option<CrawlHeader>, String> {
        self.jobs.get(id).await.map_err(|err| err.to_string())
    }

    pub async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, String> {
        self.jobs.progress(id).await.map_err(|err| err.to_string())
    }

    pub async fn cancel(&self, id: &str) -> Result<bool, String> {
        let Some(header) = self.header(id).await? else {
            return Ok(false);
        };
        if header.status == "running" {
            self.jobs.set_status(id, "cancelled").await.map_err(|err| err.to_string())?;
            self.kick(id);
        }
        Ok(true)
    }

    pub async fn artifact(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        self.blobs.get(key).await.map_err(|err| err.to_string())
    }

    pub async fn wait(&self, id: &str) {
        let notify = self.kick_handle(id);
        let _ = tokio::time::timeout(Duration::from_secs(15), notify.notified()).await;
    }

    pub async fn legacy_submit(&self, urls: Vec<String>, cfg: CrawlerRunConfig) -> Result<String, String> {
        let id = Uuid::new_v4().to_string();
        self.jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: "legacy".into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "null".into(),
            })
            .await
            .map_err(|err| err.to_string())?;
        let jobs = Arc::clone(&self.jobs);
        let crawler = Arc::clone(&self.crawler);
        let job_id = id.clone();
        tokio::spawn(async move {
            let results = if urls.len() <= 1 {
                crawler
                    .arun(urls.first().map(String::as_str).unwrap_or(""), cfg)
                    .await
            } else {
                crawler.arun_many(&urls, cfg).await
            };
            let payload = serde_json::to_string(&results).unwrap_or_else(|_| "null".into());
            let _ = jobs.set_payload(&job_id, &payload).await;
            let _ = jobs.set_status(&job_id, "done").await;
        });
        Ok(id)
    }

    pub async fn legacy_job(&self, id: &str) -> Result<Option<(String, Value)>, String> {
        let Some(header) = self.header(id).await? else {
            return Ok(None);
        };
        let results = serde_json::from_str(&header.payload_json).unwrap_or(Value::Null);
        Ok(Some((header.status, results)))
    }

    /// Pulls the frontier for this shard. Used when NATS owns the queue.
    pub async fn drain_frontier(self: Arc<Self>, shard: u32) {
        loop {
            if self.closed.load(Ordering::Acquire) {
                break;
            }
            let pulled = self.drain_once(shard).await;
            if !pulled {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }

    /// Fetches one batch for `shard`. Returns false when the shard queue is empty.
    pub async fn drain_once(self: &Arc<Self>, shard: u32) -> bool {
        let batch = match self.frontier.pull(shard, 8).await {
            Ok(batch) => batch,
            Err(err) => {
                tracing::debug!(%err, "frontier pull");
                tokio::time::sleep(Duration::from_millis(500)).await;
                return false;
            }
        };
        if batch.is_empty() {
            return false;
        }
        let service = Arc::clone(self);
        futures_util::stream::iter(batch).for_each_concurrent(8, move |item| {
            let service = Arc::clone(&service);
            async move {
                service.run_frontier_item(&item).await;
                let _ = service.frontier.ack(&item.id).await;
            }
        }).await;
        true
    }

    async fn run_local(&self, crawl_id: String, urls: Vec<String>, cfg: CrawlerRunConfig) {
        let tenant = self
            .header(&crawl_id)
            .await
            .ok()
            .flatten()
            .map(|header| header.tenant)
            .unwrap_or_else(|| "default".into());
        self.emit(&crawl_id, "started", json!({"pages": urls.len()})).await;
        for url in urls {
            if self.is_cancelled(&crawl_id).await {
                self.emit(&crawl_id, "cancelled", json!({})).await;
                return;
            }
            let browser = wants_browser(&cfg);
            let llm = matches!(cfg.extraction, ExtractionMode::Llm { .. });
            let results = self.crawler.arun(&url, cfg.clone()).await;
            for result in results {
                let artifacts = self.store_artifacts(&tenant, &result).await;
                self.observe_page(&tenant, browser, llm, &artifacts);
                let document = PageDocument::from_result(&result, artifacts);
                let body = serde_json::to_value(&document).unwrap_or(Value::Null);
                if let Err(err) = self.jobs.append_page(&crawl_id, &body).await {
                    tracing::debug!(%err, "append page");
                }
                self.emit(&crawl_id, "page", body).await;
            }
        }
        let status = if self.is_cancelled(&crawl_id).await { "cancelled" } else { "done" };
        let _ = self.jobs.set_status(&crawl_id, status).await;
        self.emit(&crawl_id, status, json!({})).await;
    }

    async fn run_frontier_item(&self, item: &FrontierItem) {
        let _guard = self.track();
        if self.jobs.item_finished(&item.crawl_id, &item.id).await.unwrap_or(false) {
            return;
        }
        if self.is_cancelled(&item.crawl_id).await {
            self.complete_item(&item.crawl_id, &item.id).await;
            return;
        }
        let Some(spec) = self.load_spec(&item.crawl_id).await else {
            let result = CrawlResult::failure(&item.url, "crawl spec missing");
            self.record_page(&item.crawl_id, &item.tenant, false, false, &result).await;
            self.complete_item(&item.crawl_id, &item.id).await;
            return;
        };
        if let Err(err) = screen_public_url(&item.url).await {
            let result = CrawlResult::failure(&item.url, err);
            self.record_page(&item.crawl_id, &item.tenant, false, false, &result).await;
            self.complete_item(&item.crawl_id, &item.id).await;
            return;
        }
        let mut cfg = spec.config.clone();
        prepare_public(&mut cfg, &item.tenant);
        cfg.deep = None;
        cfg.adaptive = None;
        if let Err(err) = self.role.allows(&cfg) {
            let result = CrawlResult::failure(&item.url, err);
            self.record_page(&item.crawl_id, &item.tenant, false, false, &result).await;
            self.complete_item(&item.crawl_id, &item.id).await;
            return;
        }
        let browser = wants_browser(&cfg);
        let llm = matches!(cfg.extraction, ExtractionMode::Llm { .. });
        let results = self.crawler.arun(&item.url, cfg).await;
        let result = results
            .into_iter()
            .next()
            .unwrap_or_else(|| CrawlResult::failure(&item.url, "no page"));
        if retryable(&result, item.attempt) {
            let mut again = item.clone();
            again.attempt += 1;
            if self.frontier.enqueue(again).await.is_ok() {
                return;
            }
        }
        self.record_page(&item.crawl_id, &item.tenant, browser, llm, &result).await;
        let page_url = if result.final_url.is_empty() { item.url.as_str() } else { result.final_url.as_str() };
        let children = child_urls(page_url, &result.links, &spec, item.depth);
        if let Ok(accepted) = self.jobs.reserve(&item.crawl_id, &children).await {
            let items = self.seed_items(&item.crawl_id, &item.tenant, &accepted, item.depth + 1);
            if let Err(err) = self.frontier.enqueue_many(items.clone()).await {
                tracing::debug!(%err, "enqueue children");
                for child in items {
                    self.complete_item(&item.crawl_id, &child.id).await;
                }
            }
        }
        self.complete_item(&item.crawl_id, &item.id).await;
    }

    fn seed_items(&self, crawl_id: &str, tenant: &str, urls: &[String], depth: u32) -> Vec<FrontierItem> {
        urls.iter()
            .map(|url| FrontierItem {
                id: Uuid::new_v4().to_string(),
                crawl_id: crawl_id.to_string(),
                tenant: tenant.to_string(),
                host: host_of_url(url).unwrap_or_default(),
                shard: self.director.owner(url),
                url: url.clone(),
                attempt: 0,
                depth,
            })
            .collect()
    }

    async fn load_spec(&self, crawl_id: &str) -> Option<CrawlSpec> {
        let header = self.header(crawl_id).await.ok().flatten()?;
        serde_json::from_str(&header.payload_json).ok()
    }

    async fn record_page(&self, crawl_id: &str, tenant: &str, browser: bool, llm: bool, result: &CrawlResult) {
        let artifacts = self.store_artifacts(tenant, result).await;
        self.observe_page(tenant, browser, llm, &artifacts);
        let document = PageDocument::from_result(result, artifacts);
        let body = serde_json::to_value(&document).unwrap_or(Value::Null);
        if let Err(err) = self.jobs.append_page(crawl_id, &body).await {
            tracing::debug!(%err, "append page");
        }
        self.emit(crawl_id, "page", body).await;
    }

    async fn complete_item(&self, crawl_id: &str, item_id: &str) {
        match self.jobs.finish_item(crawl_id, item_id).await {
            Ok(finish) if finish.done => self.emit(crawl_id, "done", json!({"remaining": 0})).await,
            Ok(_) => {}
            Err(err) => tracing::debug!(%err, "finish item"),
        }
    }

    async fn emit(&self, crawl_id: &str, kind: &str, body: Value) {
        let webhook = self.header(crawl_id).await.ok().flatten().and_then(|header| header.webhook_url);
        match self.jobs.append_event(crawl_id, kind, &body).await {
            Ok(event) => {
                self.kick(crawl_id);
                self.spawn_webhook(webhook, &event);
            }
            Err(err) => tracing::debug!(%err, "append event"),
        }
    }

    fn spawn_webhook(&self, url: Option<String>, event: &CrawlEvent) {
        let Some(url) = url else { return };
        let secret = self.webhook_secret.clone();
        let body = serde_json::to_vec(event).unwrap_or_default();
        let metrics = Arc::clone(&self.metrics);
        tokio::spawn(async move {
            let mut delay = Duration::from_millis(200);
            for attempt in 0..4 {
                match crawl4rs_control::deliver(&url, secret.as_deref(), &body).await {
                    Ok(()) => return,
                    Err(err) => {
                        tracing::debug!(%err, attempt, "webhook");
                        if attempt == 3 {
                            metrics.webhook_fail.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            return;
                        }
                        tokio::time::sleep(delay).await;
                        delay = (delay * 3).min(Duration::from_secs(10));
                    }
                }
            }
        });
    }

    async fn is_cancelled(&self, id: &str) -> bool {
        self.header(id)
            .await
            .ok()
            .flatten()
            .is_some_and(|header| header.status == "cancelled")
    }

    pub async fn purge_tenant(&self, tenant: &str) -> Result<(), String> {
        let ids = self.jobs.tenant_crawl_ids(tenant).await.map_err(|err| err.to_string())?;
        for id in ids {
            let mut after = 0i64;
            loop {
                let pages = self.jobs.list_pages(&id, after, 100).await.map_err(|err| err.to_string())?;
                if pages.is_empty() {
                    break;
                }
                for page in &pages {
                    if let Some(artifacts) = page.body.get("artifacts").and_then(|value| value.as_array()) {
                        for artifact in artifacts {
                            if let Some(key) = artifact.get("key").and_then(|value| value.as_str()) {
                                if artifact_owned(tenant, key) {
                                    let _ = self.blobs.delete(key).await;
                                }
                            }
                        }
                    }
                    after = page.seq;
                }
            }
            self.jobs.delete_crawl(&id).await.map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    async fn store_artifacts(&self, tenant: &str, result: &crawl4rs_core::CrawlResult) -> Vec<ArtifactRef> {
        let mut refs = Vec::new();
        if !result.html.is_empty() {
            self.put_artifact(&mut refs, tenant, "html", result.html.as_bytes()).await;
        }
        if let Some(bytes) = &result.screenshot {
            self.put_artifact(&mut refs, tenant, "screenshot", bytes).await;
        }
        if let Some(bytes) = &result.pdf {
            self.put_artifact(&mut refs, tenant, "pdf", bytes).await;
        }
        if let Some(mhtml) = &result.mhtml {
            self.put_artifact(&mut refs, tenant, "mhtml", mhtml.as_bytes()).await;
        }
        refs
    }

    async fn put_artifact(&self, refs: &mut Vec<ArtifactRef>, tenant: &str, kind: &str, bytes: &[u8]) {
        let key = artifact_key(tenant, bytes);
        if self.blobs.put(&key, bytes).await.is_ok() {
            refs.push(ArtifactRef {
                kind: kind.to_string(),
                key,
                bytes: bytes.len() as u64,
            });
        }
    }

    fn kick(&self, id: &str) {
        if let Some(notify) = self.wakes.lock().ok().and_then(|map| map.get(id).cloned()) {
            notify.notify_waiters();
        }
    }

    fn kick_handle(&self, id: &str) -> Arc<Notify> {
        let mut map = self.wakes.lock().expect("wake map");
        map.entry(id.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CrawlSpec {
    config: CrawlerRunConfig,
    max_depth: u32,
    include_external: bool,
    allow_domains: Vec<String>,
    block_domains: Vec<String>,
}

fn spec_from(cfg: &mut CrawlerRunConfig) -> (CrawlSpec, i64) {
    let deep = cfg.deep.take();
    cfg.adaptive = None;
    let limit = deep.as_ref().map(|deep| deep.max_pages as i64).unwrap_or(0);
    let spec = CrawlSpec {
        max_depth: deep.as_ref().map(|deep| deep.max_depth).unwrap_or(0),
        include_external: deep.as_ref().map(|deep| deep.include_external).unwrap_or(false),
        allow_domains: deep.as_ref().map(|deep| deep.allow_domains.clone()).unwrap_or_default(),
        block_domains: deep.map(|deep| deep.block_domains).unwrap_or_default(),
        config: cfg.clone(),
    };
    (spec, limit)
}

fn child_urls(page_url: &str, links: &LinkSet, spec: &CrawlSpec, depth: u32) -> Vec<String> {
    if depth >= spec.max_depth {
        return Vec::new();
    }
    let page_host = host_of_url(page_url);
    let mut out = Vec::new();
    let mut consider = links.internal.iter().map(|link| link.href.as_str()).collect::<Vec<_>>();
    if spec.include_external {
        consider.extend(links.external.iter().map(|link| link.href.as_str()));
    }
    for href in consider {
        let Some(url) = canonical_http_url(href) else {
            continue;
        };
        let Some(host) = host_name(&url) else {
            continue;
        };
        if !spec.include_external && page_host != host_of_url(&url) {
            continue;
        }
        if !spec.allow_domains.is_empty() && !domain_matches(&host, &spec.allow_domains) {
            continue;
        }
        if domain_matches(&host, &spec.block_domains) {
            continue;
        }
        if !out.iter().any(|seen: &String| seen == &url) {
            out.push(url);
        }
    }
    out
}

fn domain_matches(host: &str, domains: &[String]) -> bool {
    domains.iter().any(|domain| {
        let domain = domain.trim().trim_start_matches('.').to_ascii_lowercase();
        host == domain || host.ends_with(&format!(".{domain}"))
    })
}

fn retryable(result: &CrawlResult, attempt: u32) -> bool {
    if attempt >= 2 || result.success {
        return false;
    }
    let message = result.error_message.to_ascii_lowercase();
    if message.contains("robots") || message.contains("blocked") {
        return false;
    }
    matches!(result.status_code, None | Some(408) | Some(429) | Some(500) | Some(502) | Some(503) | Some(504))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::Link;

    #[test]
    fn children_stay_on_the_site_and_inside_the_depth() {
        let mut cfg = CrawlerRunConfig::default();
        cfg.deep = Some(crawl4rs_core::DeepCrawlConfig {
            max_depth: 1,
            max_pages: 10,
            block_domains: vec!["ads.example.com".into()],
            ..crawl4rs_core::DeepCrawlConfig::default()
        });
        let (spec, limit) = spec_from(&mut cfg);
        assert_eq!(limit, 10);
        assert!(cfg.deep.is_none());
        let links = LinkSet {
            internal: vec![
                Link { href: "https://www.example.com/next#x".into(), ..Link::default() },
                Link { href: "https://ads.example.com/ad".into(), ..Link::default() },
                Link { href: "file:///etc/passwd".into(), ..Link::default() },
            ],
            external: vec![Link { href: "https://other.test/out".into(), ..Link::default() }],
        };
        let children = child_urls("https://example.com/a", &links, &spec, 0);
        assert_eq!(children, vec!["https://www.example.com/next".to_string()]);
        assert!(child_urls("https://example.com/a", &links, &spec, 1).is_empty());
    }
}

fn crawl_page_cap(urls: &[String], cfg: &CrawlerRunConfig) -> Result<u64, String> {
    if urls.len() > MAX_CRAWL_PAGES {
        return Err(format!("at most {MAX_CRAWL_PAGES} urls"));
    }
    if let Some(deep) = &cfg.deep {
        if deep.max_pages == 0 || deep.max_pages > MAX_CRAWL_PAGES {
            return Err(format!("max_pages must be 1..={MAX_CRAWL_PAGES}"));
        }
        return Ok(deep.max_pages as u64);
    }
    Ok(urls.len().max(1) as u64)
}

pub fn prepare_public(cfg: &mut CrawlerRunConfig, tenant: &str) {
    cfg.public_only = true;
    cfg.check_robots_txt = true;
    cfg.cache_scope = cache_scope_for(tenant, cfg);
}

pub fn worker_role_from_env() -> WorkerRole {
    match std::env::var("CRAWL4RS_WORKER_ROLE").ok().as_deref() {
        Some("http") => WorkerRole::Http,
        Some("browser") => WorkerRole::Browser,
        _ => WorkerRole::All,
    }
}

pub fn director_from_env() -> HostDirector {
    let shards = std::env::var("CRAWL4RS_SHARDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1)
        .max(1);
    let self_shard = std::env::var("CRAWL4RS_SHARD")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let peers = std::env::var("CRAWL4RS_PEERS")
        .ok()
        .map(|value| value.split(',').map(|peer| peer.trim().to_string()).filter(|peer| !peer.is_empty()).collect())
        .unwrap_or_default();
    HostDirector { shards, self_shard, peers }
}

impl WorkerRole {
    pub fn allows(self, cfg: &CrawlerRunConfig) -> Result<(), String> {
        let browser = wants_browser(cfg);
        match self {
            WorkerRole::All => Ok(()),
            WorkerRole::Http if browser => Err("this worker does not run the browser lane".into()),
            WorkerRole::Http => Ok(()),
            WorkerRole::Browser if browser => Ok(()),
            WorkerRole::Browser => Err("this worker only runs the browser lane".into()),
        }
    }
}
