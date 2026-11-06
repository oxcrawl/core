//! Shared crawl operations for `/v1` and the MCP tools.
//!
//! One page runs on the host owner and returns in the caller. A site crawl is
//! admitted, then filled in by this process or by the frontier worker.

use crawl4rs::Crawler;
use crawl4rs_control::{
    BlobStore, CrawlEvent, CrawlHeader, Frontier, FrontierItem, JobStore, StoredPage,
};
use crawl4rs_core::{
    cache_scope_for, host_of_url, object_key, screen_public_url, wants_browser, ArtifactRef,
    CrawlerRunConfig, HostDirector, PageDocument,
};
use serde_json::{json, Value};
use std::collections::HashMap;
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
    wakes: Arc<Mutex<HashMap<String, Arc<Notify>>>>,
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
            wakes: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn fetch_page(&self, tenant: &str, mut cfg: CrawlerRunConfig, url: &str) -> Result<FetchOutcome, String> {
        prepare_public(&mut cfg, tenant);
        self.role.allows(&cfg)?;
        screen_public_url(url).await?;
        if !self.director.is_local(url) {
            if let Some(peer) = self.director.peer(self.director.owner(url)) {
                return Ok(FetchOutcome::Remote { peer: peer.to_string() });
            }
        }
        let result = self
            .crawler
            .arun(url, cfg)
            .await
            .into_iter()
            .next()
            .unwrap_or_else(|| crawl4rs_core::CrawlResult::failure(url, "no page"));
        let artifacts = self.store_artifacts(&result).await;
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
        prepare_public(&mut cfg, tenant);
        self.role.allows(&cfg)?;
        if urls.is_empty() {
            return Err("crawl needs a url".into());
        }
        for url in &urls {
            screen_public_url(url).await?;
        }
        if let Some(key) = &idempotency_key {
            if let Some(id) = self
                .jobs
                .find_idempotency(tenant, key)
                .await
                .map_err(|err| err.to_string())?
            {
                return Ok(AdmitOutcome::Existing { crawl_id: id });
            }
        }
        if let Some(url) = &webhook_url {
            screen_public_url(url).await?;
        }
        let id = Uuid::new_v4().to_string();
        self.jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: tenant.to_string(),
                status: "running".into(),
                idempotency_key,
                webhook_url: webhook_url.clone(),
                payload_json: "null".into(),
            })
            .await
            .map_err(|err| err.to_string())?;
        if self.frontier.is_distributed() {
            for url in urls {
                let host = host_of_url(&url).unwrap_or_default();
                let shard = self.director.owner(&url);
                self.frontier
                    .enqueue(FrontierItem {
                        id: Uuid::new_v4().to_string(),
                        crawl_id: id.clone(),
                        tenant: tenant.to_string(),
                        url,
                        host,
                        shard,
                        attempt: 0,
                    })
                    .await
                    .map_err(|err| err.to_string())?;
            }
        } else {
            let service = self.clone();
            let crawl_id = id.clone();
            tokio::spawn(async move {
                service.run_local(crawl_id, urls, cfg).await;
            });
        }
        Ok(AdmitOutcome::Created { crawl_id: id })
    }

    pub async fn pages(&self, id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, String> {
        self.jobs.list_pages(id, after, limit).await.map_err(|err| err.to_string())
    }

    pub async fn events_after(&self, id: &str, after: i64) -> Result<Vec<CrawlEvent>, String> {
        self.jobs.events_after(id, after).await.map_err(|err| err.to_string())
    }

    pub async fn header(&self, id: &str) -> Result<Option<CrawlHeader>, String> {
        self.jobs.get(id).await.map_err(|err| err.to_string())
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
            let batch = match self.frontier.pull(shard, 8).await {
                Ok(batch) => batch,
                Err(err) => {
                    tracing::debug!(%err, "frontier pull");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };
            if batch.is_empty() {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            for item in batch {
                self.run_frontier_item(&item).await;
                let _ = self.frontier.ack(&item.id).await;
            }
        }
    }

    async fn run_local(&self, crawl_id: String, urls: Vec<String>, cfg: CrawlerRunConfig) {
        self.emit(&crawl_id, "started", json!({"pages": urls.len()})).await;
        for url in urls {
            if self.is_cancelled(&crawl_id).await {
                self.emit(&crawl_id, "cancelled", json!({})).await;
                return;
            }
            let results = self.crawler.arun(&url, cfg.clone()).await;
            for result in results {
                let artifacts = self.store_artifacts(&result).await;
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
        if self.is_cancelled(&item.crawl_id).await {
            return;
        }
        let mut cfg = CrawlerRunConfig::default();
        prepare_public(&mut cfg, &item.tenant);
        let results = self.crawler.arun(&item.url, cfg).await;
        for result in results {
            let artifacts = self.store_artifacts(&result).await;
            let document = PageDocument::from_result(&result, artifacts);
            let body = serde_json::to_value(&document).unwrap_or(Value::Null);
            let _ = self.jobs.append_page(&item.crawl_id, &body).await;
            self.emit(&item.crawl_id, "page", body).await;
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
        tokio::spawn(async move {
            if let Err(err) = crawl4rs_control::deliver(&url, secret.as_deref(), &body).await {
                tracing::debug!(%err, "webhook");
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

    async fn store_artifacts(&self, result: &crawl4rs_core::CrawlResult) -> Vec<ArtifactRef> {
        let mut refs = Vec::new();
        if !result.html.is_empty() {
            self.put_artifact(&mut refs, "html", result.html.as_bytes()).await;
        }
        if let Some(bytes) = &result.screenshot {
            self.put_artifact(&mut refs, "screenshot", bytes).await;
        }
        if let Some(bytes) = &result.pdf {
            self.put_artifact(&mut refs, "pdf", bytes).await;
        }
        if let Some(mhtml) = &result.mhtml {
            self.put_artifact(&mut refs, "mhtml", mhtml.as_bytes()).await;
        }
        refs
    }

    async fn put_artifact(&self, refs: &mut Vec<ArtifactRef>, kind: &str, bytes: &[u8]) {
        let key = object_key(bytes);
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
