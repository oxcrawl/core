//! Admit writes the frontier. Fetch replicas claim partitions and run one page
//! at a time. Quotas stay on the gateway. This service only reports a finished page.

use crawl4rs::Crawler;
use crawl4rs_control::{
    BlobStore, CLAIM_REFRESH_MS, ControlError, CrawlEvent, CrawlHeader, CrawlListingScope,
    CrawlProgress, CrawlSummary, Frontier, FrontierItem, JobStore, LEASE_RENEW_MS, LIVE_REFRESH_MS,
    MAX_REDELIVERIES, PageUsage, StoppedDelivery, StoredPage, partition_of, unix_ms,
};
use crawl4rs_core::{
    ArtifactRef, ChangeTracking, CrawlResult, CrawlerRunConfig, DNS_FAILURE_CACHE_TTL,
    DeepCrawlConfig, FailureCode, FetchMode, LinkSet, PageDocument, PathFilter, RetryClass,
    SitemapMode, artifact_key, artifact_owned, cache_scope_for, canonical_http_url, change_key,
    change_wants, host_name, host_of_url, json_diff, line_diff, origin_of,
    parse_canonical_http_url, registrable_host, screen_public_url_diagnosed, similar_key,
    wants_browser,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[cfg(test)]
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tracing::Instrument;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessRole {
    /// Write crawls and wait for page records. Does not fetch.
    Admit,
    /// Claim partitions and fetch. Does not accept crawl requests.
    Fetch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRole {
    All,
    Http,
    Browser,
}

/// Notice that a page finished. Implementations must not change the crawl result.
pub trait PageObserver: Send + Sync {
    fn on_page(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64);
}

struct TrialPeers {
    addresses: Vec<std::net::SocketAddr>,
    token: String,
    transport: Arc<dyn crawl4rs_core::Fetcher>,
    slots: Semaphore,
}

impl TrialPeers {
    async fn post(&self, path: &str, body: &[u8]) -> usize {
        self.post_with_retry(path, body, false).await
    }

    async fn post_with_retry(&self, path: &str, body: &[u8], retry_transport: bool) -> usize {
        let Ok(_permit) = self.slots.try_acquire() else {
            tracing::info!(outcome = "capacity", "trial peer notification");
            return 0;
        };
        let budget = Duration::from_millis(40);
        let deadline = tokio::time::Instant::now() + budget;
        let requests = self.addresses.iter().map(|address| async move {
            let mut request = crawl4rs_core::FetchRequest {
                url: format!("http://{address}{path}"),
                body: body.to_vec(),
                method: "POST".into(),
                follow_redirects: false,
                timeout: budget,
                headers: vec![
                    ("x-internal-token".into(), self.token.clone()),
                    ("content-type".into(), "application/json".into()),
                ],
                ..Default::default()
            };
            if !retry_transport {
                return self.transport.fetch(request).await;
            }
            let first = self.transport.fetch(request.clone()).await;
            if first.as_ref().is_err_and(|error| {
                error.retry_class() == crawl4rs_core::RetryClass::Transient
            }) {
                request.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
                if !request.timeout.is_zero() {
                    tracing::info!("retrying provisional relay after transient transport failure");
                    return self.transport.fetch(request).await;
                }
            }
            first
        });
        let Ok(responses) = tokio::time::timeout_at(deadline, futures_util::future::join_all(requests)).await
        else {
            tracing::info!(outcome = "timeout", "trial peer notification");
            return 0;
        };
        let mut accepted = 0;
        for response in responses {
            match response {
                Ok(page) => {
                    accepted += usize::from(page.status == 204);
                    tracing::info!(status = page.status, "trial peer notification");
                }
                Err(error) => {
                    tracing::info!(reason = error.failure_code().as_str(), "trial peer notification");
                }
            }
        }
        accepted
    }

    #[cfg(not(test))]
    async fn notify(&self, crawl_id: &str, item: &FrontierItem) {
        let started = Instant::now();
        let path = format!("/internal/trial-wake?lane={}&partition={}", item.lane, item.shard);
        let notified = self.post(&path, &[]).await;
        tracing::info!(%crawl_id, notified, elapsed_ms = started.elapsed().as_millis(),
            "trial fetch wake dispatched");
    }
}

struct TrialRobots {
    replica: String,
    slots: Arc<Semaphore>,
}

pub(crate) const TRIAL_RESULT_BYTES: usize = 256 * 1024;

type TrialSender = tokio::sync::oneshot::Sender<TrialResult>;

pub(crate) enum TrialResult {
    Early(PageDocument),
    Committed,
}

#[derive(Default)]
struct TrialResults {
    waiting: std::sync::Mutex<std::collections::HashMap<String, TrialWaitState>>,
}

enum TrialWaitState {
    Pending { until: Instant, committed: bool },
    Waiting(Option<TrialSender>),
}

struct PendingTrialWait<'a> {
    results: &'a TrialResults,
    id: &'a str,
    keep: bool,
}

impl Drop for PendingTrialWait<'_> {
    fn drop(&mut self) {
        if !self.keep
            && let Ok(mut waiting) = self.results.waiting.lock()
            && matches!(waiting.get(self.id), Some(TrialWaitState::Pending { .. }))
        {
            waiting.remove(self.id);
        }
    }
}

pub(crate) struct TrialResultWait {
    results: Arc<TrialResults>,
    id: String,
    pub(crate) receiver: tokio::sync::oneshot::Receiver<TrialResult>,
}

impl Drop for TrialResultWait {
    fn drop(&mut self) {
        if let Ok(mut waiting) = self.results.waiting.lock() {
            waiting.remove(&self.id);
        }
    }
}

impl TrialResults {
    fn reserve<'a>(&'a self, id: &'a str) -> Option<PendingTrialWait<'a>> {
        let mut waiting = self.waiting.lock().ok()?;
        let now = Instant::now();
        waiting.retain(
            |_, entry| !matches!(entry, TrialWaitState::Pending { until, .. } if *until <= now),
        );
        if waiting.len() >= 32 || waiting.contains_key(id) {
            return None;
        }
        // Bridge the submit response and the separate wait request. Orphaned
        // entries expire without a background task or a retained page body.
        waiting.insert(
            id.to_owned(),
            TrialWaitState::Pending {
                until: now + Duration::from_secs(5),
                committed: false,
            },
        );
        Some(PendingTrialWait {
            results: self,
            id,
            keep: false,
        })
    }

    fn wait(self: &Arc<Self>, id: &str) -> Option<TrialResultWait> {
        let mut waiting = self.waiting.lock().ok()?;
        let now = Instant::now();
        waiting.retain(
            |_, entry| !matches!(entry, TrialWaitState::Pending { until, .. } if *until <= now),
        );
        let committed = match waiting.get(id) {
            Some(TrialWaitState::Waiting(_)) => return None,
            Some(TrialWaitState::Pending { committed, .. }) => *committed,
            None if waiting.len() >= 32 => return None,
            None => false,
        };
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let sender = if committed {
            let _ = sender.send(TrialResult::Committed);
            None
        } else {
            Some(sender)
        };
        waiting.insert(id.to_owned(), TrialWaitState::Waiting(sender));
        Some(TrialResultWait {
            results: self.clone(),
            id: id.to_owned(),
            receiver,
        })
    }

    fn notify(&self, id: &str, result: TrialResult) -> bool {
        let Ok(mut waiting) = self.waiting.lock() else {
            return false;
        };
        match waiting.get_mut(id) {
            Some(TrialWaitState::Waiting(sender)) => sender
                .take()
                .is_some_and(|sender| sender.send(result).is_ok()),
            Some(TrialWaitState::Pending { until, committed })
                if *until > Instant::now() && !*committed && matches!(result, TrialResult::Committed) =>
            {
                *committed = true;
                true
            }
            _ => false,
        }
    }
}

enum AdmissionKind {
    Standard,
    Special(CrawlOperation),
    Trial {
        early_result: bool,
        probe_id: Option<Uuid>,
    },
}

struct NopObserver;

impl PageObserver for NopObserver {
    fn on_page(&self, _tenant: &str, _browser: bool, _llm: bool, _artifact_bytes: u64) {}
}

#[derive(Clone)]
pub struct CrawlService {
    pub crawler: Arc<Crawler>,
    approved_policy_fingerprint: Option<String>,
    pub jobs: Arc<dyn JobStore>,
    pub blobs: Arc<dyn BlobStore>,
    request_archive: Arc<dyn BlobStore>,
    pub frontier: Arc<dyn Frontier>,
    pub role: WorkerRole,
    pub webhook_secret: Option<String>,
    observer: Arc<dyn PageObserver>,
    /// Same-process admit→fetch wake. Cross-replica uses TiKV `c4/wake/{lane}`.
    frontier_notify: Arc<Notify>,
    frontier_wake_partitions: Arc<std::sync::Mutex<std::collections::BTreeSet<u32>>>,
    trial_wake: Option<Arc<TrialPeers>>,
    trial_result_peers: Option<Arc<TrialPeers>>,
    trial_results: Arc<TrialResults>,
    trial_robots: Option<Arc<TrialRobots>>,
    sitemap_filter_slots: Arc<Semaphore>,
    /// Display queue. Crawl tasks only enqueue; they do not read or wait on it.
    pub board: Arc<crate::departure_board::DepartureBoard>,
    /// Shared with the fetch listener so a signed-in board read can reach the
    /// process that actually crawled. Empty on a loopback worker with no token.
    board_token: Arc<std::sync::RwLock<Option<String>>>,
    /// A crawl still `running` this long after it was created is failed. Zero turns it off.
    max_age: Duration,
}

/// Attempts for a store write the crawl cannot do without.
const STORE_ATTEMPTS: u32 = 5;
/// How often a running page checks its crawl for cancellation and renews its lease.
const WATCH_EVERY: Duration = Duration::from_secs(15);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryAck {
    Required,
    Committed,
}

enum StopReason {
    Terminal,
    Expired { before: i64 },
}

/// True when a crawl created at `created_at` (unix seconds) is older than `max_age`.
/// A zero limit, or a crawl with no creation time, never expires.
fn crawl_expired(created_at: i64, now: i64, max_age: Duration) -> bool {
    if max_age.is_zero() || created_at <= 0 {
        return false;
    }
    u64::try_from(now.saturating_sub(created_at)).is_ok_and(|age| age > max_age.as_secs())
}

/// Replays a fenced write that deduplicates by delivery identity.
async fn retry_fenced_write<T, Fut>(what: &str, mut op: impl FnMut() -> Fut) -> Result<T, String>
where
    Fut: Future<Output = Result<T, ControlError>>,
{
    let mut delay = Duration::from_millis(50);
    let mut attempt = 1;
    loop {
        let err = match op().await {
            Ok(value) => return Ok(value),
            Err(err) => err,
        };
        let will_retry = attempt < STORE_ATTEMPTS && err.is_fenced_write_retryable();
        tracing::warn!(
            what,
            attempt,
            error_class = err.diagnostic_code(),
            will_retry,
            outcome = if lease_rejected(&err) {
                "rejected"
            } else {
                "unknown"
            },
            "store write failed"
        );
        if !will_retry {
            return Err(format!("{what}: {err}"));
        }
        tokio::time::sleep(delay).await;
        delay *= 2;
        attempt += 1;
    }
}

/// Largest batch one pull asks for. A lane refills as soon as slots free, not per batch.
const PULL_BATCH: usize = 64;
/// Limit how many compiled filters can wait for sitemap I/O per service.
const SITEMAP_FILTER_SLOTS: usize = 4;
pub(crate) const LEGACY_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;
const APPROVED_PAGE_RESULTS_REQUIRED: &str = "approved-source crawls require the page results API";
pub(crate) const MAX_CRAWL_PAGES: usize = 100;
/// How long shutdown waits for in-flight pages before leaving them to lease expiry.
const DRAIN_GRACE: Duration = Duration::from_secs(30);

/// Pages one lane runs at once. Overrides are capped at 128 per replica.
fn lane_concurrency(lane: &str) -> usize {
    env("DRAIN_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|n| *n >= 1)
        .map(|n: usize| n.min(128))
        .unwrap_or(if lane == "browser" { 8 } else { 128 })
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public service interface returns the page by value"
)]
pub enum FetchOutcome {
    Page(PageDocument),
    Remote { peer: String },
}

#[derive(Debug)]
pub(crate) struct RequestFailure {
    pub(crate) message: String,
    pub(crate) code: FailureCode,
    pub(crate) crawl_id: Option<String>,
}

impl RequestFailure {
    fn new(code: FailureCode, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code,
            crawl_id: None,
        }
    }

    fn for_crawl(code: FailureCode, message: impl Into<String>, crawl_id: &str) -> Self {
        Self {
            crawl_id: Some(crawl_id.to_owned()),
            ..Self::new(code, message)
        }
    }

    fn from_screen(error: crawl4rs_core::CrawlError) -> Self {
        let code = error.failure_code();
        if code == FailureCode::DnsNoPublicAddress {
            return Self::new(code, code.as_str());
        }
        Self::new(code, error.to_string())
    }
}

fn failed_item_result(
    item: &FrontierItem,
    code: FailureCode,
    message: impl Into<String>,
) -> CrawlResult {
    let mut result = CrawlResult::failure(&item.url, message);
    let mut report = item.page_execution.clone().unwrap_or_default();
    report.error_stage = Some(code.stage().into());
    report.error_code = Some(code.as_str().into());
    report.finished_at_ms = unix_ms();
    result.execution = Some(report);
    result
}

fn lease_rejected(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::LeaseMissing | ControlError::LeaseSuperseded
    )
}

fn log_crawl_id(id: &str) -> Option<&str> {
    (!id.is_empty()
        && id.len() <= 200
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_~".contains(&byte)))
    .then_some(id)
}

fn page_artifact_missing(body: &Value, field: &str, kind: &str) -> bool {
    body.get(field)
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
        && body
            .get("artifacts")
            .and_then(Value::as_array)
            .is_some_and(|refs| {
                refs.iter().any(|artifact| {
                    artifact.get("kind").and_then(Value::as_str) == Some(kind)
                        && artifact
                            .get("bytes")
                            .and_then(Value::as_u64)
                            .is_some_and(|size| size > 0)
                })
            })
}

#[derive(Debug)]
pub enum AdmitOutcome {
    Created { crawl_id: String },
    Existing { crawl_id: String },
}

impl CrawlService {
    pub(crate) fn approved_source_mode(&self) -> bool {
        self.approved_policy_fingerprint.is_some()
    }

    pub(crate) fn matches_source_policy(&self, expected: &str) -> bool {
        self.approved_policy_fingerprint.as_deref() == Some(expected)
    }

    pub fn new(
        crawler: Arc<Crawler>,
        jobs: Arc<dyn JobStore>,
        blobs: Arc<dyn BlobStore>,
        frontier: Arc<dyn Frontier>,
        role: WorkerRole,
        webhook_secret: Option<String>,
    ) -> Self {
        let board = crate::departure_board::DepartureBoard::start();
        board.attach_archive(jobs.clone());
        let approved_policy_fingerprint = crawler.pipeline().approved_policy_fingerprint();
        Self {
            crawler,
            approved_policy_fingerprint,
            jobs,
            request_archive: blobs.clone(),
            blobs,
            frontier,
            role,
            webhook_secret,
            observer: Arc::new(NopObserver),
            frontier_notify: Arc::new(Notify::new()),
            frontier_wake_partitions: Default::default(),
            trial_wake: None,
            trial_result_peers: None,
            trial_results: Arc::default(),
            trial_robots: None,
            sitemap_filter_slots: Arc::new(Semaphore::new(SITEMAP_FILTER_SLOTS)),
            board,
            board_token: Arc::new(std::sync::RwLock::new(None)),
            max_age: Duration::ZERO,
        }
    }

    pub async fn search_request_audits(
        &self,
        url: String,
        from: u64,
        to: u64,
        after: String,
    ) -> Result<serde_json::Value, crawl4rs_core::CrawlError> {
        crate::audit_anchor::search_audits(
            self.request_archive.as_ref(),
            url,
            from,
            to,
            after,
            self.approved_source_mode(),
        )
        .await
    }

    pub async fn public_request_proof(
        &self,
        id: &str,
        created: u64,
    ) -> Result<serde_json::Value, crawl4rs_core::CrawlError> {
        crate::audit_anchor::public_request_proof(
            self.jobs.as_ref(),
            self.request_archive.as_ref(),
            id,
            created,
        )
        .await
    }

    pub fn set_request_archive(&mut self, archive: Arc<dyn BlobStore>) {
        self.request_archive = archive;
    }

    pub fn set_board_token(&self, token: Option<String>) {
        *self
            .board_token
            .write()
            .unwrap_or_else(|err| err.into_inner()) = token;
    }

    pub fn board_token_matches(&self, presented: Option<&str>) -> bool {
        match self
            .board_token
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .as_deref()
        {
            Some(expected) => presented == Some(expected),
            None => true,
        }
    }

    pub(crate) fn source_policy_report(&self, presented: Option<&str>) -> Option<Value> {
        let token = self
            .board_token
            .read()
            .unwrap_or_else(|err| err.into_inner());
        let expected = token.as_deref().filter(|expected| !expected.is_empty())?;
        let presented = presented?;
        if !bool::from(presented.as_bytes().ct_eq(expected.as_bytes())) {
            return None;
        }
        let mode = if self.approved_source_mode() {
            "approved_sources"
        } else {
            "general"
        };
        Some(json!({
            "mode": mode,
            "fingerprint": self.approved_policy_fingerprint.as_deref(),
        }))
    }

    pub fn set_trial_peers(
        &mut self,
        addresses: &str,
        token: &str,
        transport: Arc<dyn crawl4rs_core::Fetcher>,
        result_peers: bool,
    ) -> Result<(), &'static str> {
        if token.is_empty() || axum::http::HeaderValue::from_str(token).is_err() {
            return Err("trial wake requires a valid internal token");
        }
        let addresses: Vec<std::net::SocketAddr> = addresses
            .split(',')
            .map(|address| address.trim().parse())
            .collect::<Result<_, _>>()
            .map_err(|_| "invalid trial wake addresses")?;
        if addresses.is_empty()
            || addresses.len() > 4
            || addresses
                .iter()
                .any(|address| !address.ip().is_loopback() || address.port() == 0)
        {
            return Err("trial wake requires one to four loopback worker addresses");
        }
        let peers = Arc::new(TrialPeers {
            addresses,
            token: token.into(),
            transport,
            slots: Semaphore::new(16),
        });
        if result_peers {
            self.trial_result_peers = Some(peers);
        } else {
            self.trial_wake = Some(peers);
        }
        Ok(())
    }

    pub fn enable_trial_robots(&mut self, replica: String) {
        if self.role != WorkerRole::All && !self.approved_source_mode() {
            self.trial_robots = Some(Arc::new(TrialRobots {
                replica,
                slots: Arc::new(Semaphore::new(8)),
            }));
        }
    }

    pub(crate) async fn forward_trial_robots(&self, url: &str, probe_id: Uuid, browser: bool) {
        if !self.approved_source_mode()
            && url.len() <= 8192
            && parse_canonical_http_url(url).is_some()
            && let Some(peers) = &self.trial_wake
            && let Ok(body) =
                serde_json::to_vec(&json!({"url": url, "probe_id": probe_id, "browser": browser}))
        {
            peers.post("/internal/trial-robots", &body).await;
        }
    }

    pub(crate) async fn start_trial_robots(
        &self,
        url: String,
        probe_id: Uuid,
        browser: bool,
    ) -> bool {
        let Some(robots) = &self.trial_robots else {
            return false;
        };
        let lane = match (self.role, browser) {
            (WorkerRole::Http, false) => "http",
            (WorkerRole::Browser, true) => "browser",
            _ => return false,
        };
        let Ok(permit) = robots.slots.clone().try_acquire_owned() else {
            return false;
        };
        if url.len() > 8192
            || !parse_canonical_http_url(&url)
                .is_some_and(|parsed| parsed.username().is_empty() && parsed.password().is_none())
        {
            return false;
        }
        let Some(host) = host_of_url(&url) else {
            return false;
        };
        if !self
            .frontier
            .owns_partition(&robots.replica, lane, partition_of(&host))
            .await
            .unwrap_or(false)
        {
            return false;
        }
        let Ok(origin) = crawl4rs_core::origin(&url) else {
            return false;
        };
        let crawler = self.crawler.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let started = Instant::now();
            let probe = async {
                let pipeline = crawler.pipeline();
                screen_public_url_diagnosed(&url).await?;
                if pipeline.site_policies.iter().any(|site| {
                    site.prohibited && crawl4rs_core::prefix_matches(&site.url_prefix, &url)
                }) {
                    return Ok(false);
                }
                pipeline
                    .robots
                    .allowed_public(&url, &pipeline.default_user_agent, true)
                    .await
            };
            let completed = matches!(
                tokio::time::timeout(
                    Duration::from_secs(12),
                    crawl4rs_core::with_page_probe(Some((origin, probe_id.to_string())), probe)
                )
                .await,
                Ok(Ok(_))
            );
            tracing::info!(
                completed,
                elapsed_ms = started.elapsed().as_millis(),
                "trial robots preflight"
            );
        });
        true
    }

    pub(crate) fn wait_trial_result(&self, id: &str) -> Option<TrialResultWait> {
        self.trial_results.wait(id)
    }

    pub(crate) fn relay_trial_result(&self, id: &str, doc: PageDocument) -> bool {
        if !doc.card.success
            || doc.markdown.is_empty()
            || !doc
                .billing
                .as_ref()
                .is_some_and(|billing| billing.crawl_id.as_deref() == Some(id))
        {
            return false;
        }
        self.notify_trial_result(id, TrialResult::Early(doc))
    }

    pub(crate) fn notify_trial_result(&self, id: &str, result: TrialResult) -> bool {
        self.trial_results.notify(id, result)
    }

    pub(crate) fn trial_fetch_token_matches(&self, presented: &str) -> bool {
        let token = self
            .board_token
            .read()
            .unwrap_or_else(|err| err.into_inner());
        self.role != WorkerRole::All
            && token.as_deref().is_some_and(|token| {
                !token.is_empty() && bool::from(token.as_bytes().ct_eq(presented.as_bytes()))
            })
    }

    pub(crate) fn notify_page_fetcher(
        &self,
        presented: &str,
        target: Option<(&str, u32)>,
    ) -> bool {
        if !self.trial_fetch_token_matches(presented) {
            return false;
        }
        if let Some((lane, partition)) = target {
            if !self.role.lanes().contains(&lane) {
                return true;
            }
            if partition < crawl4rs_control::partitions() {
                self.frontier_wake_partitions.lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .insert(partition);
            }
        }
        // A stored permit covers a wake received between two frontier polls.
        self.frontier_notify.notify_one();
        true
    }

    fn take_wake_partitions(&self, owned: &[u32]) -> Vec<u32> {
        let mut pending = self.frontier_wake_partitions.lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut hinted = Vec::new();
        pending.retain(|partition| {
            if !owned.contains(partition) {
                return false;
            }
            if hinted.len() < PULL_BATCH {
                hinted.push(*partition);
                return false;
            }
            true
        });
        hinted
    }

    pub fn set_max_age(&mut self, max_age: Duration) {
        self.max_age = max_age;
    }

    fn kick_frontier(&self) {
        self.frontier_notify.notify_waiters();
    }

    pub fn set_observer(&mut self, observer: Arc<dyn PageObserver>) {
        self.observer = observer;
    }

    #[cfg(test)]
    fn observe_page(&self, tenant: &str, browser: bool, llm: bool, artifacts: &[ArtifactRef]) {
        let bytes = artifacts.iter().map(|artifact| artifact.bytes).sum();
        self.observer.on_page(tenant, browser, llm, bytes);
    }

    pub async fn fetch_page(
        &self,
        tenant: &str,
        cfg: CrawlerRunConfig,
        url: &str,
    ) -> Result<FetchOutcome, String> {
        self.fetch_page_diagnosed(tenant, cfg, url)
            .await
            .map_err(|error| error.message)
    }

    pub(crate) async fn fetch_page_diagnosed(
        &self,
        tenant: &str,
        mut cfg: CrawlerRunConfig,
        url: &str,
    ) -> Result<FetchOutcome, RequestFailure> {
        single_page_config(&mut cfg);
        if !cfg.check_robots_txt {
            return Err(RequestFailure::new(
                FailureCode::InvalidOptions,
                "check_robots_txt=false is forbidden for network requests",
            ));
        }
        cfg.validate()
            .map_err(|error| RequestFailure::new(FailureCode::InvalidOptions, error))?;
        prepare_public(&mut cfg, tenant);
        let distributed = self.frontier.is_distributed();
        if distributed {
            // Admission screens the URL before enqueueing; do not resolve DNS twice
            // on the synchronous page request path. Workers screen again at execution.
            let started = Instant::now();
            let include_html = cfg.include_raw_html;
            let timeout = Duration::from_millis(cfg.page_timeout_ms.saturating_add(15_000));
            let urls = vec![url.to_string()];
            let active_wake = self.trial_wake.is_some() && !self.approved_source_mode();
            let watch_commit =
                active_wake && cfg.billing.is_some() && cfg.change.is_none() && !include_html;
            let admitted = if active_wake {
                self.admit_trial_diagnosed(tenant, urls, cfg, None, watch_commit, None)
                    .await?
            } else {
                self.admit_diagnosed(tenant, urls, cfg, None, None).await?
            };
            let crawl_id = match admitted {
                AdmitOutcome::Created { crawl_id } | AdmitOutcome::Existing { crawl_id } => {
                    crawl_id
                }
            };
            let admit_ms = started.elapsed().as_millis() as u64;
            let waiting = Instant::now();
            let (outcome, early) = self
                .wait_page_with_notification(&crawl_id, timeout, include_html, watch_commit, watch_commit)
                .await;
            tracing::info!(%crawl_id, admit_ms, early,
                wait_ms = waiting.elapsed().as_millis() as u64,
                total_ms = started.elapsed().as_millis() as u64,
                success = outcome.is_ok(), page_success = outcome.as_ref().ok().map(|page| page.card.success),
                "synchronous page latency");
            let mut document = outcome?;
            if !document.card.success {
                document.request_id = Some(crawl_id);
            }
            return Ok(FetchOutcome::Page(document));
        }
        #[cfg(not(test))]
        return Err(RequestFailure::new(
            FailureCode::Admission,
            "regional frontier unavailable",
        ));

        #[cfg(test)]
        {
            if cfg.billing.is_some() {
                return Err(RequestFailure::new(
                    FailureCode::InvalidOptions,
                    "publisher billing requires regional TiKV execution",
                ));
            }
            screen_public_url_diagnosed(url)
                .await
                .map_err(RequestFailure::from_screen)?;
            self.role
                .allows(&cfg, lane_of(&cfg))
                .map_err(|error| RequestFailure::new(FailureCode::WorkerRole, error))?;
            let browser = wants_browser(&cfg);
            let llm = matches!(cfg.extraction, crawl4rs_core::ExtractionMode::Llm { .. });
            let crawl_id = crawl4rs_control::regional_crawl_id();
            let result = self
                .crawler
                .arun(url, cfg.clone())
                .instrument(tracing::info_span!("page_execution", %crawl_id))
                .await
                .into_iter()
                .next()
                .unwrap_or_else(|| crawl4rs_core::CrawlResult::failure(url, "no page"));
            let result = self.decorate(tenant, &cfg, result).await;
            let artifacts = self
                .store_artifacts(tenant, &result)
                .await
                .map_err(|error| {
                    RequestFailure::for_crawl(FailureCode::ArtifactWrite, error, &crawl_id)
                })?;
            self.observe_page(tenant, browser, llm, &artifacts);
            let mut document = PageDocument::from_result(&result, artifacts);
            if !document.card.success {
                document.request_id = Some(crawl_id);
            }
            Ok(FetchOutcome::Page(document))
        }
    }

    /// Start recursive discovery from one seed. Page options remain shared with scrape.
    pub async fn crawl(
        &self,
        tenant: &str,
        url: String,
        mut cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        cfg.batch = false;
        cfg.adaptive = None;
        cfg.deep
            .get_or_insert_with(|| crawl4rs_core::DeepCrawlConfig {
                allow_subdomains: true,
                ..Default::default()
            });
        self.admit(tenant, vec![url], cfg, idempotency_key, webhook_url)
            .await
    }

    /// Scrape only the supplied URLs; discovered links and sitemaps never add work.
    pub async fn batch_scrape(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        cfg.batch_retry_503 = true;
        self.admit_scrape(tenant, urls, cfg, idempotency_key, webhook_url)
            .await
    }

    pub(crate) async fn admit_scrape(
        &self,
        tenant: &str,
        urls: Vec<String>,
        cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        self.admit_scrape_diagnosed(tenant, urls, cfg, idempotency_key, webhook_url)
            .await
            .map_err(|error| error.message)
    }

    pub(crate) async fn admit_scrape_diagnosed(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, RequestFailure> {
        single_page_config(&mut cfg);
        self.admit_diagnosed(tenant, urls, cfg, idempotency_key, webhook_url)
            .await
    }

    pub(crate) async fn admit_trial_diagnosed(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut config: CrawlerRunConfig,
        idempotency_key: Option<String>,
        early_result: bool,
        probe_id: Option<Uuid>,
    ) -> Result<AdmitOutcome, RequestFailure> {
        single_page_config(&mut config);
        self.admit_operation(
            tenant,
            urls,
            config,
            idempotency_key,
            None,
            AdmissionKind::Trial {
                early_result,
                probe_id,
            },
        )
        .await
    }

    /// Compatibility entry: traversal is selected by the legacy config fields.
    /// New callers should use `crawl`, `batch_scrape`, or `fetch_page`.
    pub async fn admit(
        &self,
        tenant: &str,
        urls: Vec<String>,
        cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, String> {
        self.admit_diagnosed(tenant, urls, cfg, idempotency_key, webhook_url)
            .await
            .map_err(|error| {
                tracing::warn!(
                    crawl_id = error.crawl_id.as_deref(),
                    stage = error.code.stage(),
                    reason = error.code.as_str(),
                    "crawl admission failed"
                );
                error.message
            })
    }

    async fn admit_diagnosed(
        &self,
        tenant: &str,
        urls: Vec<String>,
        cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
    ) -> Result<AdmitOutcome, RequestFailure> {
        self.admit_operation(
            tenant,
            urls,
            cfg,
            idempotency_key,
            webhook_url,
            AdmissionKind::Standard,
        )
        .await
    }

    async fn admit_operation(
        &self,
        tenant: &str,
        urls: Vec<String>,
        mut cfg: CrawlerRunConfig,
        idempotency_key: Option<String>,
        webhook_url: Option<String>,
        kind: AdmissionKind,
    ) -> Result<AdmitOutcome, RequestFailure> {
        let (operation, trial, probe_id) = match kind {
            AdmissionKind::Standard => (None, None, None),
            AdmissionKind::Special(operation) => (Some(operation), None, None),
            AdmissionKind::Trial {
                early_result,
                probe_id,
            } => (None, Some(early_result), probe_id),
        };
        let invalid = |message| RequestFailure::new(FailureCode::InvalidOptions, message);
        if self.approved_source_mode() && webhook_url.is_some() {
            return Err(RequestFailure::new(
                FailureCode::PolicyDenied,
                "approved-source crawls do not accept webhook destinations",
            ));
        }
        if self.approved_source_mode() && operation.is_some() {
            return Err(RequestFailure::new(
                FailureCode::PolicyDenied,
                APPROVED_PAGE_RESULTS_REQUIRED,
            ));
        }
        let admission =
            |error: ControlError| RequestFailure::new(FailureCode::Admission, error.to_string());
        if cfg.batch {
            single_page_config(&mut cfg);
        }
        if !cfg.check_robots_txt {
            return Err(invalid(
                "check_robots_txt=false is forbidden for network requests".into(),
            ));
        }
        cfg.validate().map_err(invalid)?;
        if urls.is_empty() {
            return Err(invalid("crawl needs a url".into()));
        }
        crawl_page_cap(&urls, &cfg).map_err(invalid)?;
        if let Some(deep) = cfg.deep.take() {
            cfg.deep = Some(validate_regional_traversal(deep).await.map_err(invalid)?);
        }
        cfg.public_only = true;
        let pipeline = self.crawler.pipeline();
        if pipeline.approved_sources.is_some() {
            crawl4rs_core::validate_network_config(pipeline, &cfg)
                .map_err(RequestFailure::from_screen)?;
            if cfg.c4a_script.is_some() {
                return Err(invalid(
                    "c4a_script is unavailable in approved-source mode".into(),
                ));
            }
            // The source manifest defines the projection. These options have
            // no effect on regional approved-source execution or its results.
            cfg.question = None;
            cfg.summary = false;
            cfg.bm25_query = None;
            cfg.extraction = Default::default();
            cfg.change = None;
            cfg.configs.clear();
            cfg.css_selector = None;
            cfg.target_elements.clear();
            cfg.excluded_selector = None;
            cfg.excluded_tags.clear();
            cfg.attributes.clear();
            cfg.parsers = None;
            cfg.session_id = None;
            for site in &mut cfg.site_policies {
                site.review.clear();
                site.terms_url = None;
            }
        }
        prepare_public(&mut cfg, tenant);
        let screening_deadline = tokio::time::Instant::now() + cfg.timeout();
        let mut retry_at = tokio::time::Instant::now();
        let mut pending = Vec::new();
        for url in &urls {
            pipeline
                .validate_approved_source(url, cfg.content_purpose)
                .map_err(RequestFailure::from_screen)?;
            if let Err(error) = screen_public_url_diagnosed(url).await {
                retry_at = tokio::time::Instant::now() + DNS_FAILURE_CACHE_TTL;
                if error.failure_code() != FailureCode::Dns
                    || error.retry_class() != RetryClass::Transient
                    || retry_at >= screening_deadline
                {
                    return Err(RequestFailure::from_screen(error));
                }
                pending.push((url, error));
            }
        }
        if !pending.is_empty() {
            // All pending seeds share one cache wait and one retry window.
            let deadline =
                screening_deadline.min(tokio::time::Instant::now() + Duration::from_secs(5));
            tokio::time::sleep_until(retry_at).await;
            for (url, first_error) in pending {
                if tokio::time::Instant::now() >= deadline {
                    return Err(RequestFailure::from_screen(first_error));
                }
                tokio::time::timeout_at(deadline, screen_public_url_diagnosed(url))
                    .await
                    .map_err(|_| RequestFailure::from_screen(first_error))?
                    .map_err(RequestFailure::from_screen)?;
            }
        }
        if let Some(key) = &idempotency_key
            && let Some(id) = self
                .jobs
                .find_idempotency(tenant, key)
                .await
                .map_err(admission)?
        {
            let existing = self
                .jobs
                .get(&id)
                .await
                .map_err(admission)?
                .ok_or_else(|| invalid("idempotent crawl no longer exists".into()))?;
            let policy = crawl4rs_control::approved_policy_binding(&existing.payload_json)
                .map_err(admission)?;
            if policy != self.approved_policy_fingerprint {
                return Err(invalid(
                    "idempotent crawl has a different approved source policy".into(),
                ));
            }
            return Ok(AdmitOutcome::Existing { crawl_id: id });
        }
        if let Some(url) = &webhook_url {
            screen_public_url_diagnosed(url)
                .await
                .map_err(RequestFailure::from_screen)?;
        }
        let id = crawl4rs_control::regional_crawl_id();
        if let Some(probe_id) = probe_id {
            tracing::info!(%probe_id, crawl_id = %id, stage = "admit_allocated", "page admission");
        }
        let distributed = self.frontier.is_distributed();
        if cfg.billing.is_some() && !distributed {
            return Err(invalid(
                "publisher billing requires regional TiKV execution".into(),
            ));
        }
        let (spec, page_limit) = if distributed {
            let (mut spec, deep_limit) = spec_from(&mut cfg);
            spec.approved_policy_fingerprint = self.approved_policy_fingerprint.clone();
            if !self.approved_source_mode() && urls.len() == 1 {
                spec.trial_probe_id = probe_id;
            }
            spec.trial_early_result = trial == Some(true)
                && !self.approved_source_mode()
                && urls.len() == 1
                && cfg.billing.is_some()
                && cfg.change.is_none()
                && !cfg.include_raw_html;
            spec.operation = match spec.approved_policy_fingerprint {
                Some(_) => Some(CrawlOperation::PolicyBound {
                    operation: operation.map(Box::new),
                }),
                None => operation,
            };
            let page_limit = if deep_limit > 0 {
                deep_limit
            } else {
                urls.len() as i64
            };
            (Some(spec), page_limit)
        } else {
            (None, 0)
        };
        let payload_json = match &spec {
            Some(spec) => serde_json::to_string(spec)
                .map_err(|err| RequestFailure::new(FailureCode::Admission, err.to_string()))?,
            None => "null".into(),
        };
        let header = CrawlHeader {
            id: id.clone(),
            tenant: tenant.to_string(),
            status: "running".into(),
            idempotency_key,
            webhook_url: webhook_url.clone(),
            payload_json,
            created_at: 0,
            webhook_result: None,
        };
        #[cfg(not(test))]
        {
            let items = self.seed_items(&id, tenant, &urls, lane_of(&cfg), 0);
            let wake = trial.is_some() && !self.approved_source_mode() && items.len() == 1;
            let mut registration = spec
                .as_ref()
                .filter(|spec| spec.trial_early_result)
                .and_then(|_| self.trial_results.reserve(&id));
            let outcome = self.admit_items(&header, page_limit, &items, wake).await;
            if let (Some(registration), Ok(AdmitOutcome::Created { .. })) =
                (&mut registration, &outcome)
            {
                registration.keep = true;
            }
            return outcome;
        }

        #[cfg(test)]
        {
            self.jobs.insert(&header).await.map_err(admission)?;
            let after_insert = |error: ControlError| {
                RequestFailure::for_crawl(FailureCode::Admission, error.to_string(), &id)
            };
            if distributed {
                let _ = spec.expect("distributed admit stores a spec");
                self.jobs
                    .set_page_limit(&id, page_limit)
                    .await
                    .map_err(after_insert)?;
                let accepted = self.jobs.reserve(&id, &urls).await.map_err(after_insert)?;
                if accepted.is_empty() {
                    let _ = self.jobs.set_status(&id, "done").await;
                    self.emit(&id, "done", json!({"pages": 0})).await;
                    return Ok(AdmitOutcome::Created { crawl_id: id });
                }
                let items = self.seed_items(&id, tenant, &accepted, lane_of(&cfg), 0);
                for item in &items {
                    tracing::info!(crawl_id = %id, item_id = %item.id, lane = %item.lane,
                    logical_page_id = %item.logical_page_id, at_ms = unix_ms(),
                    event = "enqueue_started", "page queue lifecycle");
                }
                if let Err(err) = self.frontier.enqueue_many(items).await {
                    let _ = self.jobs.set_status(&id, "failed").await;
                    tracing::warn!(crawl_id = %id, event = "enqueue_failed", outcome = "unknown",
                    stage = "queue", reason = "initial_enqueue_failed", "page queue lifecycle");
                    self.emit(&id, "failed", json!({"error": "crawl scheduling failed"}))
                        .await;
                    return Err(after_insert(err));
                }
                tracing::info!(crawl_id = %id, at_ms = unix_ms(), event = "enqueue_committed", outcome = "committed",
                "page queue lifecycle");
                self.kick_frontier();
                self.emit(
                    &id,
                    "started",
                    json!({"pages": accepted.len(), "page_limit": page_limit}),
                )
                .await;
            } else {
                let service = self.clone();
                let crawl_id = id.clone();
                let tenant = tenant.to_string();
                tokio::spawn(async move {
                    service.run_local(crawl_id, tenant, urls, cfg).await;
                });
            }
            Ok(AdmitOutcome::Created { crawl_id: id })
        }
    }

    #[cfg(not(test))]
    async fn admit_items(
        &self,
        header: &CrawlHeader,
        page_limit: i64,
        items: &[FrontierItem],
        trial: bool,
    ) -> Result<AdmitOutcome, RequestFailure> {
        let started = Instant::now();
        for item in items {
            tracing::info!(crawl_id = %header.id, item_id = %item.id, lane = %item.lane,
                logical_page_id = %item.logical_page_id, at_ms = unix_ms(),
                event = "enqueue_started", "page queue lifecycle");
        }
        let existing = self
            .jobs
            .admit_queued(header, page_limit, items)
            .await
            .map_err(|err| RequestFailure::new(FailureCode::Admission, err.to_string()))?;
        if let Some(crawl_id) = existing {
            return Ok(AdmitOutcome::Existing { crawl_id });
        }
        tracing::info!(crawl_id = %header.id, at_ms = unix_ms(), event = "enqueue_committed",
            outcome = "committed", elapsed_ms = started.elapsed().as_millis() as u64, "page queue lifecycle");
        if let Some(item) = items.first() {
            if let Some(wake) = self.trial_wake.as_ref().filter(|_| trial) {
                tokio::join!(self.wake_lane(&item.lane), wake.notify(&header.id, item));
            } else {
                self.wake_lane(&item.lane).await;
            }
        }
        Ok(AdmitOutcome::Created {
            crawl_id: header.id.clone(),
        })
    }

    async fn wake_lane(&self, lane: &str) {
        // The durable queue is the source of truth. A lost wake is recovered by polling.
        let _ =
            tokio::time::timeout(Duration::from_millis(250), self.frontier.signal_work(lane)).await;
        self.kick_frontier();
    }

    pub async fn pages(&self, id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, String> {
        self.page_bodies(id, after, limit, true).await
    }

    pub(crate) async fn page_bodies(
        &self,
        id: &str,
        after: i64,
        limit: i64,
        include_html: bool,
    ) -> Result<Vec<StoredPage>, String> {
        if self.header(id).await?.is_none() {
            return Ok(Vec::new());
        }
        self.load_page_bodies(id, after, limit, include_html).await
    }

    async fn load_page_bodies(
        &self,
        id: &str,
        after: i64,
        limit: i64,
        include_html: bool,
    ) -> Result<Vec<StoredPage>, String> {
        let mut pages = self
            .jobs
            .list_pages(id, after, limit)
            .await
            .inspect_err(|_| {
                tracing::warn!(
                    crawl_id = log_crawl_id(id),
                    event = "result_read_failed",
                    stage = "result_read",
                    reason = "page_list_unavailable",
                    "page delivery failed"
                )
            })
            .map_err(|err| err.to_string())?;
        for page in &mut pages {
            self.hydrate_page_body(&mut page.body, include_html).await;
            // A published reference is not a completed response until its body
            // can be read. Never silently serve a truncated card as the full page.
            if page_artifact_missing(&page.body, "markdown", "markdown") {
                tracing::warn!(
                    crawl_id = log_crawl_id(id),
                    page_seq = page.seq,
                    stage = "result_read",
                    reason = "markdown_unavailable",
                    "page delivery failed"
                );
                return Err("page markdown temporarily unavailable".into());
            }
            if include_html {
                for (field, kind) in [("html", "cleaned"), ("raw_html", "html")] {
                    if page_artifact_missing(&page.body, field, kind) {
                        tracing::warn!(
                            crawl_id = log_crawl_id(id),
                            page_seq = page.seq,
                            stage = "result_read",
                            reason = "html_unavailable",
                            field,
                            "optional page artifact unavailable"
                        );
                    }
                }
            }
        }
        Ok(pages)
    }

    pub async fn events_after(&self, id: &str, after: i64) -> Result<Vec<CrawlEvent>, String> {
        if self.header(id).await?.is_none() {
            return Ok(Vec::new());
        }
        let mut events = self
            .jobs
            .events_after(id, after)
            .await
            .map_err(|err| err.to_string())?;
        if self.approved_source_mode() {
            events.retain(|event| {
                matches!(
                    event.kind.as_str(),
                    "started" | "page" | "done" | "failed" | "cancelled" | "page_billing_completed"
                )
            });
        }
        Ok(events)
    }

    pub async fn header(&self, id: &str) -> Result<Option<CrawlHeader>, String> {
        let header = self.jobs.get(id).await.map_err(|err| err.to_string())?;
        Ok(header.filter(|row| {
            crawl4rs_control::approved_policy_binding(&row.payload_json)
                .is_ok_and(|binding| binding == self.approved_policy_fingerprint)
        }))
    }

    pub async fn list(&self, tenant: &str, limit: i64) -> Result<Vec<CrawlSummary>, String> {
        self.jobs
            .list_for_tenant_scoped(
                tenant,
                limit,
                CrawlListingScope::Policy(self.approved_policy_fingerprint.clone()),
            )
            .await
            .map_err(|err| err.to_string())
    }

    pub async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, String> {
        if self.header(id).await?.is_none() {
            return Ok(None);
        }
        self.jobs.progress(id).await.map_err(|err| err.to_string())
    }

    pub async fn cancel(&self, id: &str) -> Result<bool, String> {
        let Some(header) = self.header(id).await? else {
            return Ok(false);
        };
        if header.status == "running" {
            self.jobs
                .set_status(id, "cancelled")
                .await
                .map_err(|err| err.to_string())?;
            tracing::info!(
                crawl_id = log_crawl_id(id),
                event = "crawl_cancelled",
                outcome = "committed",
                "crawl lifecycle"
            );
        }
        Ok(true)
    }

    pub async fn artifact(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        if self.approved_source_mode() {
            return Ok(None);
        }
        self.blobs.get(key).await.map_err(|err| err.to_string())
    }

    pub async fn legacy_submit(
        &self,
        mut urls: Vec<String>,
        mut cfg: CrawlerRunConfig,
    ) -> Result<String, String> {
        let adaptive = cfg.adaptive.take();
        if cfg.deep.is_some() || adaptive.is_some() {
            urls.truncate(1);
        } else {
            single_page_config(&mut cfg);
        }
        let operation = if cfg.deep.is_none() {
            if let Some(adaptive) = adaptive {
                if adaptive.max_pages > 100 {
                    return Err("regional adaptive jobs support at most 100 pages".into());
                }
                cfg.adaptive = Some(adaptive.clone());
                CrawlOperation::Adaptive(adaptive)
            } else {
                CrawlOperation::Legacy
            }
        } else {
            CrawlOperation::Legacy
        };
        match self
            .admit_operation(
                "legacy",
                urls,
                cfg,
                None,
                None,
                AdmissionKind::Special(operation),
            )
            .await
            .map_err(|err| err.message)?
        {
            AdmitOutcome::Created { crawl_id } | AdmitOutcome::Existing { crawl_id } => {
                Ok(crawl_id)
            }
        }
    }

    pub async fn legacy_job(&self, id: &str) -> Result<Option<(String, Value)>, String> {
        if self.approved_source_mode() {
            return Ok(None);
        }
        let Some(header) = self.header(id).await? else {
            return Ok(None);
        };
        let legacy_operation =
            serde_json::from_str::<CrawlSpec>(&header.payload_json).is_ok_and(|spec| {
                matches!(
                    spec.operation(),
                    Ok(Some(CrawlOperation::Legacy | CrawlOperation::Adaptive(_)))
                )
            });
        if !legacy_operation {
            if header.tenant != "legacy" {
                return Ok(None);
            }
            let results = serde_json::from_str(&header.payload_json).unwrap_or(Value::Null);
            return Ok(Some((header.status, results)));
        }
        let mut results = Vec::new();
        let mut after = 0;
        let mut remaining = LEGACY_OUTPUT_BYTES;
        while let Some((seq, batch, bytes)) = self.legacy_next(id, after, remaining).await? {
            remaining = remaining.saturating_sub(bytes);
            results.extend(batch);
            after = seq;
        }
        Ok(Some((header.status, Value::Array(results))))
    }

    pub(crate) async fn legacy_next(
        &self,
        id: &str,
        after: i64,
        byte_limit: u64,
    ) -> Result<Option<(i64, Vec<Value>, u64)>, String> {
        if self.approved_source_mode() || self.header(id).await?.is_none() {
            return Ok(None);
        }
        let pages = self
            .jobs
            .list_pages(id, after, 1)
            .await
            .map_err(|err| err.to_string())?;
        let Some(page) = pages.into_iter().next() else {
            return Ok(None);
        };
        if let Some((results, bytes)) = self
            .operation_result(&page.body, "legacy-adaptive", byte_limit)
            .await?
        {
            return Ok(Some((
                page.seq,
                serde_json::from_value(results).map_err(|err| err.to_string())?,
                bytes,
            )));
        }
        if let Some((result, bytes)) = self
            .operation_result(&page.body, "legacy", byte_limit)
            .await?
        {
            return Ok(Some((page.seq, vec![result], bytes)));
        }
        let error = CrawlResult::failure(
            page.body
                .pointer("/card/url")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            "page execution failed",
        );
        Ok(Some((
            page.seq,
            vec![serde_json::to_value(error).map_err(|err| err.to_string())?],
            0,
        )))
    }

    async fn operation_result(
        &self,
        page: &Value,
        kind: &str,
        byte_limit: u64,
    ) -> Result<Option<(Value, u64)>, String> {
        let artifact = page
            .get("artifacts")
            .and_then(Value::as_array)
            .and_then(|refs| refs.iter().find(|entry| entry["kind"] == kind));
        let Some(artifact) = artifact else {
            return Ok(None);
        };
        let key = artifact["key"]
            .as_str()
            .ok_or("operation result key unavailable")?;
        let size = artifact["bytes"]
            .as_u64()
            .ok_or("operation result size unavailable")?;
        if size > byte_limit {
            return Err("regional operation exceeds the response size limit".into());
        }
        let bytes = self
            .blobs
            .get(key)
            .await
            .map_err(|err| err.to_string())?
            .ok_or("operation result temporarily unavailable")?;
        if bytes.len() as u64 != size {
            return Err("operation result size mismatch".into());
        }
        let payload = crawl4rs_core::run_cpu(move || serde_json::from_slice(&bytes))
            .await
            .map_err(|err| err.to_string())?;
        Ok(Some((payload, size)))
    }

    /// One independent loop per lane, so a saturated browser lane never delays the HTTP lane.
    pub async fn drain_frontier(
        self: Arc<Self>,
        replica: String,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let lanes = self
            .role
            .lanes()
            .iter()
            .map(|&lane| Arc::clone(&self).drain_lane(replica.clone(), lane, shutdown.clone()));
        futures_util::future::join_all(lanes).await;
    }

    pub async fn expire_projections(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        while !*shutdown.borrow() {
            let result = tokio::select! {
                result = self.jobs.purge_expired_projections() => result,
                _ = shutdown.changed() => return,
            };
            let wait = match result {
                Ok(0) => Duration::from_secs(30),
                Ok(_) => Duration::from_secs(1),
                Err(_) => {
                    tracing::warn!(
                        event = "projection_expiry_failed",
                        "expired field cleanup failed"
                    );
                    Duration::from_secs(30)
                }
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {},
                _ = shutdown.changed() => return,
            }
        }
    }

    /// Keeps up to [`lane_concurrency`] pages in flight. A finished page frees its slot
    /// at once and the next pull refills it, so one slow page never holds back a batch.
    /// Heartbeats and claims keep running while every slot is busy.
    /// Idle waits on same-process notify / wake epoch / 2s safety net.
    async fn drain_lane(
        self: Arc<Self>,
        replica: String,
        lane: &'static str,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let capacity = lane_concurrency(lane);
        let slots = Arc::new(Semaphore::new(capacity));
        let freed = Arc::new(Notify::new());
        let mut owned: Vec<u32> = Vec::new();
        let (mut next_live_ms, mut next_claim_ms, mut next_epoch_ms, mut wake_epoch) =
            (0u64, 0u64, 0u64, 0u64);
        let mut targeted_pulls = 0;
        while !*shutdown.borrow() {
            let now_ms = unix_ms();
            // Keep full scans advancing even under a backlog of targeted wakes.
            let use_hints = targeted_pulls < 4;
            let priority = if use_hints && slots.available_permits() > 0
                && !owned.is_empty()
                && now_ms < next_live_ms
                && now_ms < next_claim_ms
            {
                // A local hint already points to a committed partition. The
                // periodic claim remains due at its normal deadline.
                self.take_wake_partitions(&owned)
            } else {
                Vec::new()
            };
            if priority.is_empty() && now_ms >= next_epoch_ms {
                next_epoch_ms = now_ms.saturating_add(250);
                if let Ok(epoch) = self.frontier.wake_epoch(lane).await
                    && epoch > wake_epoch
                {
                    wake_epoch = epoch;
                    // New work may sit on free partitions; rebalance soon.
                    next_claim_ms = 0;
                }
            }
            if now_ms >= next_live_ms {
                if let Err(err) = self.frontier.heartbeat(&replica, lane).await {
                    tracing::debug!(%err, "frontier heartbeat");
                }
                next_live_ms = now_ms.saturating_add(LIVE_REFRESH_MS);
            }
            if now_ms >= next_claim_ms || owned.is_empty() {
                match self.frontier.claim(&replica, lane).await {
                    Ok(partitions) => owned = partitions,
                    Err(err) => tracing::debug!(%err, "frontier claim"),
                }
                next_claim_ms = now_ms.saturating_add(CLAIM_REFRESH_MS);
            }
            let free = slots.available_permits();
            let mut idle_ms = 2_000;
            if free > 0 && !owned.is_empty() {
                let started = Instant::now();
                let hinted = if use_hints && priority.is_empty() {
                    self.take_wake_partitions(&owned)
                } else {
                    priority
                };
                let limit = free.min(PULL_BATCH);
                let batch = if hinted.is_empty() {
                    None
                } else {
                    let targeted = self.frontier.pull_enqueued(&hinted, lane, limit).await;
                    if let Ok(batch) = &targeted
                        && !batch.items.is_empty()
                    {
                        tracing::info!(
                            lane, partitions = hinted.len(), delivered = batch.items.len(),
                            elapsed_us = started.elapsed().as_micros() as u64,
                            "frontier targeted pull"
                        );
                    }
                    targeted.ok().filter(|batch| !batch.items.is_empty())
                };
                let batch = match batch {
                    Some(batch) => {
                        targeted_pulls += 1;
                        Ok(batch)
                    }
                    None => {
                        targeted_pulls = 0;
                        self.frontier.pull_with_retry(&owned, lane, limit).await
                    }
                };
                match batch {
                    Ok(batch) if !batch.items.is_empty() => {
                        let elapsed_ms = started.elapsed().as_millis() as u64;
                        if elapsed_ms >= 250 {
                            tracing::info!(
                                lane,
                                elapsed_ms,
                                owned = owned.len(),
                                available_slots = free,
                                delivered = batch.items.len(),
                                "frontier pull latency"
                            );
                        }
                        for item in batch.items {
                            // Only this loop takes permits, so `pull` never returns more than are free.
                            let Ok(permit) = Arc::clone(&slots).acquire_owned().await else {
                                break;
                            };
                            let service = Arc::clone(&self);
                            let freed = Arc::clone(&freed);
                            tokio::spawn(async move {
                                service.deliver_item(&item).await;
                                drop(permit);
                                freed.notify_one();
                            });
                        }
                        continue;
                    }
                    Ok(batch) => {
                        if let Some(retry_at_ms) = batch.retry_at_ms {
                            idle_ms = idle_ms.min(retry_at_ms.saturating_sub(unix_ms()).max(1));
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, "frontier pull");
                        idle_ms = 500;
                    }
                }
            }
            if !use_hints && free > 0 && !owned.is_empty() {
                // The fairness scan may have left hints that need no new wake.
                continue;
            }
            if let Some(epoch) = crate::lane_wake::wait_for_lane_work(
                self.frontier.as_ref(),
                lane,
                wake_epoch,
                [&self.frontier_notify, &freed],
                &mut shutdown,
                Duration::from_millis(idle_ms),
            )
            .await
            {
                wake_epoch = epoch;
                next_claim_ms = 0;
            }
        }
        // Wait for in-flight pages. Anything left is re-leased once its lease expires.
        if let Ok(Ok(_drained)) =
            tokio::time::timeout(DRAIN_GRACE, slots.acquire_many(capacity as u32)).await
        {
            let handoff = tokio::time::timeout(
                Duration::from_secs(1),
                self.frontier.leave_lane(&replica, lane),
            )
            .await;
            if !matches!(handoff, Ok(Ok(()))) {
                tracing::warn!(lane, "frontier handoff incomplete; claims expire normally");
            }
        }
    }

    /// Fetches one batch from the claimed partitions. Returns false when they are empty.
    pub async fn drain_once(self: &Arc<Self>, partitions: &[u32], lane: &str) -> bool {
        let batch = match self.frontier.pull(partitions, lane, 8).await {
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
        futures_util::stream::iter(batch)
            .for_each_concurrent(8, move |item| {
                let service = Arc::clone(&service);
                async move {
                    service.deliver_item(&item).await;
                }
            })
            .await;
        true
    }

    #[cfg(test)]
    async fn run_local(
        &self,
        crawl_id: String,
        tenant: String,
        urls: Vec<String>,
        cfg: CrawlerRunConfig,
    ) {
        self.emit(&crawl_id, "started", json!({"pages": urls.len()}))
            .await;
        let mut cfg = cfg;
        if cfg.batch {
            cfg.deep = None;
            cfg.adaptive = None;
        }
        let browser = wants_browser(&cfg);
        let llm = matches!(cfg.extraction, crawl4rs_core::ExtractionMode::Llm { .. });
        for url in urls {
            if self.is_cancelled(&crawl_id).await {
                self.emit(&crawl_id, "cancelled", json!({})).await;
                return;
            }
            let results = self.crawler.arun(&url, cfg.clone()).await;
            for result in results {
                let result = self.decorate(&tenant, &cfg, result).await;
                let artifacts = match self.store_artifacts(&tenant, &result).await {
                    Ok(artifacts) => artifacts,
                    Err(error) => {
                        let _ = self.jobs.set_status(&crawl_id, "failed").await;
                        self.emit(
                            &crawl_id,
                            "failed",
                            json!({"stage":"delivery", "error":error}),
                        )
                        .await;
                        return;
                    }
                };
                self.observe_page(&tenant, browser, llm, &artifacts);
                let document = PageDocument::from_result(&result, artifacts);
                if let Err(err) = self
                    .persist_page(&crawl_id, &tenant, None, document, None)
                    .await
                {
                    let _ = self.jobs.set_status(&crawl_id, "failed").await;
                    self.emit(&crawl_id, "failed", json!({"error": err})).await;
                    return;
                }
            }
        }
        let status = if self.is_cancelled(&crawl_id).await {
            "cancelled"
        } else {
            "done"
        };
        let _ = self.jobs.set_status(&crawl_id, status).await;
        self.emit(&crawl_id, status, json!({})).await;
    }

    async fn deliver_item(&self, item: &FrontierItem) {
        let logical_page_id = if item.logical_page_id.is_empty() {
            &item.id
        } else {
            &item.logical_page_id
        };
        async {
            let started = Instant::now();
            match self.run_guarded(item).await {
                Ok(DeliveryAck::Required) => {}
                Ok(DeliveryAck::Committed) => return,
                Err(_) => {
                    tracing::warn!(
                        event = "redelivery_pending",
                        stage = "queue",
                        outcome = "unacknowledged",
                        redelivered = item.redelivered,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "item left for redelivery"
                    );
                    return;
                }
            }
            match self.frontier.ack_item(item).await {
                Ok(()) => tracing::info!(
                    event = "ack_committed",
                    outcome = "committed",
                    "page queue lifecycle"
                ),
                Err(error) if lease_rejected(&error) => tracing::warn!(
                    event = "ack_rejected",
                    stage = "queue",
                    reason = "lease_lost",
                    outcome = "rejected",
                    "page queue lifecycle"
                ),
                Err(_) => tracing::warn!(
                    event = "ack_failed",
                    stage = "queue",
                    reason = "ack_failed",
                    outcome = "unknown",
                    "page queue lifecycle"
                ),
            }
        }
        .instrument(tracing::info_span!("page_execution",
            crawl_id = %item.crawl_id, item_id = %item.id, %logical_page_id, lane = %item.lane,
            delivery = item.redelivered.saturating_add(1), partition = item.shard,
        ))
        .await;
    }

    /// Runs one item while renewing its lease and watching for cancellation. A page can take
    /// longer than the lease, and a cancelled crawl should not keep fetching.
    async fn run_guarded(&self, item: &FrontierItem) -> Result<DeliveryAck, String> {
        let audit = Arc::new(ExecutionRequestAudit {
            jobs: self.jobs.clone(),
            blobs: self.request_archive.clone(),
            item: item.clone(),
            board: Some(self.board.clone()),
            page_billing: tokio::sync::OnceCell::new(),
        });
        crawl4rs_core::request_signing::with_request_audit(
            audit,
            crawl4rs_control::with_item_lease(
                item.clone(),
                self.run_watched(item, WATCH_EVERY, Duration::from_millis(LEASE_RENEW_MS)),
            ),
        )
        .await
    }

    /// [`Self::run_guarded`] with the check and renewal intervals as parameters.
    pub(crate) async fn run_watched(
        &self,
        item: &FrontierItem,
        watch_every: Duration,
        renew_every: Duration,
    ) -> Result<DeliveryAck, String> {
        let logical_page_id = if item.logical_page_id.is_empty() {
            &item.id
        } else {
            &item.logical_page_id
        };
        tracing::info!(crawl_id = %item.crawl_id, item_id = %item.id, %logical_page_id, lane = %item.lane,
            at_ms = unix_ms(), event = "claimed", redelivered = item.redelivered,
            "page queue lifecycle");
        let mut run = Box::pin(self.run_frontier_item(item));
        let mut tick =
            tokio::time::interval_at(tokio::time::Instant::now() + watch_every, watch_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut renewed = Instant::now();
        loop {
            tokio::select! {
                outcome = &mut run => return outcome,
                _ = tick.tick() => {
                    if renewed.elapsed() >= renew_every {
                        if let Err(err) = self.frontier.renew(item).await {
                            tracing::warn!(crawl_id = %item.crawl_id, item_id = %item.id,
                                %logical_page_id, lane = %item.lane, stage = "queue",
                                event = "renew_failed", reason = if lease_rejected(&err) { "lease_lost" } else { "lease_renew_failed" },
                                outcome = if lease_rejected(&err) { "rejected" } else { "unknown" },
                                "page execution interrupted");
                            return Err(format!("execution lease lost: {err}"));
                        }
                        renewed = Instant::now();
                    }
                    if let Ok(header) = self.jobs.get(&item.crawl_id).await {
                        let Some(header) = header else {
                            return Ok(DeliveryAck::Required);
                        };
                        if header.status == "purging" {
                            return Ok(DeliveryAck::Required);
                        }
                        let Some(reason) = self.stop_reason(item, &header)? else {
                            continue;
                        };
                        drop(run);
                        tracing::info!(crawl_id = %item.crawl_id, item_id = %item.id,
                            %logical_page_id, lane = %item.lane, reason = "crawl_halted",
                            "page execution interrupted");
                        return self.finish_stopped(item, reason).await;
                    }
                }
            }
        }
    }

    fn check_execution_policy(
        &self,
        item: &FrontierItem,
        header: &CrawlHeader,
    ) -> Result<(), String> {
        if crawl4rs_control::approved_policy_binding(&header.payload_json)
            .is_ok_and(|binding| binding == self.approved_policy_fingerprint)
        {
            return Ok(());
        }
        tracing::warn!(
            event = "approved_policy_mismatch",
            crawl_id = %item.crawl_id,
            item_id = %item.id,
            "crawl execution denied by approved source policy binding"
        );
        Err("approved source policy binding mismatch".into())
    }

    /// `Ok` means the item is finished and may be acked. `Err` means a store write kept
    /// failing; the item stays leased so another pull retries it.
    async fn run_frontier_item(&self, item: &FrontierItem) -> Result<DeliveryAck, String> {
        if self
            .jobs
            .item_finished(&item.crawl_id, &item.id)
            .await
            .map_err(|err| err.to_string())?
        {
            return Ok(DeliveryAck::Required);
        }
        // Worker delivery must distinguish a missing crawl from a policy mismatch.
        let Some(header) = self
            .jobs
            .get(&item.crawl_id)
            .await
            .map_err(|err| err.to_string())?
        else {
            // The crawl was deleted. Nothing is left to finish.
            return Ok(DeliveryAck::Required);
        };
        if let Ok(created_at) = u64::try_from(header.created_at)
            && created_at > 0
        {
            tracing::info!(event = "pending_crawl_age", lane = %item.lane,
                pending_crawl_age_ms = unix_ms().saturating_sub(created_at.saturating_mul(1000)),
                redelivered = item.redelivered, "frontier delivery age");
        }
        if header.status == "purging" {
            return Ok(DeliveryAck::Required);
        }
        if let Some(reason) = self.stop_reason(item, &header)? {
            return self.finish_stopped(item, reason).await;
        }
        self.execute_frontier_item(item, &header).await?;
        Ok(DeliveryAck::Required)
    }

    async fn execute_frontier_item(
        &self,
        item: &FrontierItem,
        header: &CrawlHeader,
    ) -> Result<(), String> {
        if item.redelivered > MAX_REDELIVERIES {
            // Further deliveries only retry writing the terminal state. Keep the
            // lease available for redelivery until both writes have committed.
            self.fail_item(
                item,
                FailureCode::RedeliveryExhausted,
                "gave up after repeated redelivery".into(),
            )
            .await?;
            tracing::warn!(
                event = "redelivery_exhausted",
                stage = "queue",
                reason = "redelivery_exhausted",
                outcome = "committed",
                "page delivery reached its redelivery limit"
            );
            return Ok(());
        }
        let Ok(spec) = serde_json::from_str::<CrawlSpec>(&header.payload_json) else {
            return self
                .fail_item(
                    item,
                    FailureCode::InvalidSpec,
                    "crawl spec missing".to_string(),
                )
                .await;
        };
        let delay = match DeepCrawlConfig::checked_delay(spec.delay_ms) {
            Ok(delay) => delay,
            Err(message) => {
                return self
                    .fail_item(item, FailureCode::InvalidSpec, message.into())
                    .await;
            }
        };
        let spec = Arc::new(spec);
        let operation = spec.operation()?;
        if self.approved_source_mode() && operation.is_some() {
            return self
                .fail_item(
                    item,
                    FailureCode::PolicyDenied,
                    APPROVED_PAGE_RESULTS_REQUIRED.into(),
                )
                .await;
        }
        if let Some(CrawlOperation::Map {
            search,
            limit,
            sitemap,
            include_subdomains,
        }) = operation
        {
            let options = MapOptions {
                search: search.as_deref(),
                limit: *limit,
                sitemap: *sitemap,
                include_subdomains: *include_subdomains,
            };
            let links = self.discover_map(&item.tenant, &item.url, options).await?;
            let mut result = CrawlResult::failure(&item.url, "");
            result.success = true;
            self.record_operation(item, "map", links, &result).await?;
            return self.complete_item(&item.crawl_id, &item.id).await;
        }
        let mut cfg = spec.config.clone();
        if let Some(report) = &item.page_execution {
            cfg.execution = Some(Arc::new(crawl4rs_core::ExecutionContext {
                report: std::sync::Mutex::new(report.clone()),
            }));
        }
        prepare_public(&mut cfg, &item.tenant);
        cfg.deep = None;
        cfg.adaptive = None;
        if item.lane == "browser" {
            cfg.fetch_mode = FetchMode::Browser;
        }
        if let Err(err) = self.role.allows(&cfg, &item.lane) {
            return self.fail_item(item, FailureCode::WorkerRole, err).await;
        }
        if let Some(CrawlOperation::Adaptive(adaptive)) = operation {
            cfg.adaptive = Some(adaptive.clone());
            let pages = self.crawler.arun(&item.url, cfg).await;
            if item.lane != "browser" && pages.iter().any(|page| page.needs_browser) {
                return self.handoff_to_browser(item, None).await;
            }
            let mut result = CrawlResult::failure(&item.url, "");
            result.success = pages.iter().any(|page| page.success);
            self.record_operation(item, "legacy-adaptive", pages, &result)
                .await?;
            return self.complete_item(&item.crawl_id, &item.id).await;
        }
        let browser = wants_browser(&cfg);
        let llm = matches!(cfg.extraction, crawl4rs_core::ExtractionMode::Llm { .. });
        // The public pipeline screens before any network access (including
        // robots); repeating that DNS lookup here adds no safety.
        let acquisition = Instant::now();
        let run = self.crawler.arun(&item.url, cfg.clone());
        let probe_id = if item.redelivered == 0
            && (item.logical_page_id.is_empty() || item.logical_page_id == item.id)
        {
            spec.trial_probe_id
                .or_else(|| Uuid::parse_str(&item.id).ok())
        } else {
            // A browser handoff or redelivery starts its own outbound attempt.
            Uuid::parse_str(&item.lease_token).ok()
        };
        let results = if self.trial_robots.is_some()
            && let Some(probe_id) = probe_id
            && let Ok(origin) = crawl4rs_core::origin(&item.url)
        {
            crawl4rs_core::with_page_probe(Some((origin, probe_id.to_string())), run).await
        } else {
            run.await
        };
        tracing::info!(crawl_id = %item.crawl_id, item_id = %item.id,
            lane = %item.lane, elapsed_ms = acquisition.elapsed().as_millis() as u64,
            "page acquisition and processing latency");
        let result = results
            .into_iter()
            .next()
            .unwrap_or_else(|| failed_item_result(item, FailureCode::NoPage, "no page"));
        if result.needs_browser && item.lane != "browser" {
            return self
                .handoff_to_browser(item, result.execution.clone())
                .await;
        }
        let result = self.decorate(&item.tenant, &cfg, result).await;
        // A preview is provisional: never attach a successful delivery status.
        if cfg.emit_preview
            && result.success
            && result
                .policy
                .as_ref()
                .is_some_and(|p| p.saving_mode == crawl4rs_core::SavingMode::Full)
        {
            let card = crawl4rs_core::PageCard::from_result(&result);
            if !card.markdown.is_empty() {
                self.jobs
                    .append_event(
                        &item.crawl_id,
                        "preview",
                        &json!({"markdown": card.markdown, "title": card.title.chars().take(1024).collect::<String>()}),
                    )
                    .await
                    .inspect_err(|_| tracing::warn!(event = "preview_write_failed",
                        stage = "persistence", reason = "publication_failed", outcome = "unknown",
                        "page preview unavailable"))
                    .map_err(|e| e.to_string())?;
            }
        }

        if matches!(operation, Some(CrawlOperation::Legacy)) {
            let mut summary = CrawlResult::failure(&item.url, result.error_message.clone());
            summary.success = result.success;
            summary.status_code = result.status_code;
            self.record_operation(item, "legacy", result.clone(), &summary)
                .await?;
        } else {
            if let Some(peers) = self
                .trial_result_peers
                .as_ref()
                .filter(|_| spec.trial_early_result)
            {
                let (_, durable) = tokio::join!(
                    self.send_trial_result(peers, item, &result),
                    self.record_page(item, browser, llm, &result),
                );
                durable?;
                let accepted = peers
                    .post(
                        &format!("/internal/crawls/{}/trial-committed", item.crawl_id),
                        &[],
                    )
                    .await;
                tracing::info!(crawl_id = %item.crawl_id, accepted, "trial commit notification");
            } else {
                self.record_page(item, browser, llm, &result).await?;
            }
        }
        let depth = item.depth;
        let seed_sitemap = spec.seeds_sitemap(depth);
        let (children, filter) = if spec.follows_links(depth)
            && !(result.links.internal.is_empty() && result.links.external.is_empty())
        {
            let page_url = if result.final_url.is_empty() {
                item.url.clone()
            } else {
                result.final_url
            };
            let spec = Arc::clone(&spec);
            let retain = if seed_sitemap {
                Arc::clone(&self.sitemap_filter_slots)
                    .try_acquire_owned()
                    .ok()
            } else {
                None
            };
            let links = result.links;
            crawl4rs_core::run_cpu(move || {
                let filter = DiscoveryFilter::new(spec);
                let children = filter.child_urls(&page_url, &links);
                let retained = retain.map(|permit| RetainedSitemapFilter {
                    filter,
                    _permit: permit,
                });
                (children, retained)
            })
            .await
        } else {
            (Vec::new(), None)
        };
        if !delay.is_zero() && (!children.is_empty() || seed_sitemap) {
            tokio::time::sleep(delay).await;
        }
        if !children.is_empty() {
            let lane = lane_of(&spec.config);
            let count = self
                .enqueue_discovery(&item.crawl_id, &item.tenant, &children, lane, depth + 1)
                .await?;
            if count > 0 {
                tracing::info!(
                    event = "children_enqueued",
                    outcome = "committed",
                    child_count = count,
                    "crawl discovery"
                );
            }
        }
        // Dispatch already-known links before potentially slow sitemap discovery.
        // Keep the seed outstanding until discovery finishes so the crawl cannot
        // complete early, and keep discovery inside this item's fenced lease.
        if seed_sitemap {
            self.seed_sitemap(&item.crawl_id, &item.tenant, &item.url, spec, filter)
                .await?;
        }
        self.complete_item(&item.crawl_id, &item.id).await
    }

    async fn handoff_to_browser(
        &self,
        item: &FrontierItem,
        execution: Option<crawl4rs_core::ExecutionReport>,
    ) -> Result<(), String> {
        let mut next = item.clone();
        if next.logical_page_id.is_empty() {
            next.logical_page_id = item.id.clone();
        }
        next.id = Uuid::new_v4().to_string();
        next.lane = "browser".to_string();
        next.redelivered = 0;
        next.page_execution = execution;
        let next_id = next.id.clone();
        let handoff_started = Instant::now();
        tracing::info!(crawl_id = %item.crawl_id, item_id = %next_id,
            from_item_id = %item.id, logical_page_id = %next.logical_page_id, lane = "browser", at_ms = unix_ms(),
            event = "enqueue_started", "page queue lifecycle");
        match self.frontier.handoff(item, next).await {
            Ok(source_retired) => {
                tracing::info!(crawl_id = %item.crawl_id, item_id = %next_id,
                    from_item_id = %item.id, lane = "browser", at_ms = unix_ms(),
                    event = "enqueue_committed", outcome = "committed",
                    handoff_ms = handoff_started.elapsed().as_millis() as u64,
                    "page queue lifecycle");
                self.wake_lane("browser").await;
                if !source_retired {
                    self.jobs
                        .release_item(&item.crawl_id, &item.id)
                        .await
                        .map_err(|err| err.to_string())?;
                }
                Ok(())
            }
            Err(err) => {
                tracing::warn!(item_id = %next_id, from_item_id = %item.id, event = "handoff_failed",
                    stage = "browser_handoff", reason = if lease_rejected(&err) { "lease_lost" } else { "enqueue_failed" },
                    outcome = if lease_rejected(&err) { "rejected" } else { "unknown" }, "page execution interrupted");
                Err(format!("browser handoff could not be queued: {err}"))
            }
        }
    }

    /// Records a failed page for an item that never reached the fetcher, then closes it.
    async fn fail_item(
        &self,
        item: &FrontierItem,
        code: FailureCode,
        error: String,
    ) -> Result<(), String> {
        let result = failed_item_result(item, code, error);
        self.record_page(item, false, false, &result).await?;
        self.complete_item(&item.crawl_id, &item.id).await
    }

    fn seed_items(
        &self,
        crawl_id: &str,
        tenant: &str,
        urls: &[String],
        lane: &str,
        depth: u32,
    ) -> Vec<FrontierItem> {
        urls.iter()
            .map(|url| {
                let host = host_of_url(url).unwrap_or_default();
                FrontierItem {
                    logical_page_id: String::new(),
                    page_execution: None,
                    id: Uuid::new_v4().to_string(),
                    crawl_id: crawl_id.to_string(),
                    tenant: tenant.to_string(),
                    host: host.clone(),
                    shard: partition_of(&host),
                    url: url.clone(),
                    attempt: 0,
                    depth,
                    lane: lane.to_string(),
                    redelivered: 0,
                    lease_token: String::new(),
                }
            })
            .collect()
    }

    pub(crate) async fn wait_page_with_notification(
        &self,
        crawl_id: &str,
        timeout: Duration,
        include_html: bool,
        watch_commit: bool,
        allow_early: bool,
    ) -> (Result<PageDocument, RequestFailure>, bool) {
        let deadline = tokio::time::Instant::now() + timeout;
        let durable = self.wait_page(crawl_id, timeout, include_html);
        tokio::pin!(durable);
        if let Some(mut waiter) = watch_commit.then(|| self.wait_trial_result(crawl_id)).flatten() {
            tokio::select! {
                outcome = &mut durable => (outcome, false),
                signal = &mut waiter.receiver => match signal {
                    Ok(TrialResult::Early(document)) if allow_early => (Ok(document), true),
                    Ok(TrialResult::Committed) => {
                        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                        (self.wait_page(crawl_id, remaining, include_html).await, false)
                    }
                    _ => (durable.await, false),
                },
            }
        } else {
            (durable.await, false)
        }
    }

    pub(crate) async fn wait_page(
        &self,
        crawl_id: &str,
        timeout: Duration,
        include_html: bool,
    ) -> Result<PageDocument, RequestFailure> {
        // Page visibility is latency-sensitive; terminal-state checks are not.
        // Avoid an extra TiKV round trip on every 50ms page probe. The outer
        // deadline also covers slow storage reads and body hydration.
        let started = Instant::now();
        let mut read_us = 0u64;
        let mut reads = 0u64;
        let read_failed =
            |message| RequestFailure::for_crawl(FailureCode::ResultRead, message, crawl_id);
        let waiting = async {
            if self.header(crawl_id).await.map_err(read_failed)?.is_none() {
                return Err(RequestFailure::for_crawl(
                    FailureCode::ResultMissing,
                    "crawl unavailable in this pool",
                    crawl_id,
                ));
            }
            let mut next_status = tokio::time::Instant::now();
            let mut read_failures = 0;
            loop {
                let long_wait = started.elapsed() >= Duration::from_secs(2);
                let probe = Duration::from_millis(if long_wait { 250 } else { 50 });
                let status_probe = Duration::from_millis(if long_wait { 1_000 } else { 500 });
                let read_started = Instant::now();
                let pages = self.load_page_bodies(crawl_id, 0, 1, include_html).await;
                read_us = read_us.saturating_add(read_started.elapsed().as_micros() as u64);
                reads += 1;
                let pages = match pages {
                    Ok(pages) => {
                        read_failures = 0;
                        pages
                    }
                    Err(error) => {
                        read_failures += 1;
                        if read_failures >= STORE_ATTEMPTS {
                            return Err(read_failed(error));
                        }
                        tokio::time::sleep(probe).await;
                        continue;
                    }
                };
                if let Some(page) = pages.into_iter().next() {
                    return serde_json::from_value(page.body)
                        .map_err(|err| read_failed(err.to_string()));
                }
                if tokio::time::Instant::now() >= next_status {
                    if let Some(header) = self.header(crawl_id).await.map_err(read_failed)?
                        && header.status != "running"
                    {
                        // The page can become visible between the probe and the terminal read.
                        let pages = self
                            .load_page_bodies(crawl_id, 0, 1, include_html)
                            .await
                            .map_err(read_failed)?;
                        if let Some(page) = pages.into_iter().next() {
                            return serde_json::from_value(page.body)
                                .map_err(|err| read_failed(err.to_string()));
                        }
                        return Err(RequestFailure::for_crawl(
                            FailureCode::ResultMissing,
                            format!("crawl {} produced no page", header.status),
                            crawl_id,
                        ));
                    }
                    next_status = tokio::time::Instant::now() + status_probe;
                }
                tokio::time::sleep(probe).await;
            }
        };
        let outcome = tokio::time::timeout(timeout, waiting)
            .await
            .unwrap_or_else(|_| {
                Err(RequestFailure::for_crawl(
                    FailureCode::ResultTimeout,
                    "timed out waiting for a fetch replica",
                    crawl_id,
                ))
            });
        let failure = outcome.as_ref().err().map(|error| error.code);
        tracing::info!(%crawl_id, event = "result_read_completed", stage = "result_read",
            reads, completed_read_us = read_us, include_html,
            reason = failure.map(FailureCode::as_str),
            elapsed_ms = started.elapsed().as_millis() as u64, success = outcome.is_ok(),
            "synchronous page result reads");
        outcome
    }

    async fn record_operation<T: Serialize + Send + 'static>(
        &self,
        item: &FrontierItem,
        kind: &str,
        output: T,
        result: &CrawlResult,
    ) -> Result<(), String> {
        let encoded = crawl4rs_core::run_cpu(move || {
            let mut bytes = BoundedOutput(Vec::new());
            serde_json::to_writer(&mut bytes, &output)?;
            Ok::<_, serde_json::Error>(bytes.0)
        })
        .await;
        let bytes = match encoded {
            Ok(bytes) => bytes,
            Err(error) => {
                let failure = failed_item_result(item, FailureCode::Publication, error.to_string());
                return self.record_page(item, false, false, &failure).await;
            }
        };
        let mut refs = Vec::with_capacity(1);
        self.put_artifact(&mut refs, &item.tenant, kind, &bytes)
            .await?;
        let document = PageDocument::from_result(result, refs);
        self.persist_page(
            &item.crawl_id,
            &item.tenant,
            Some(&item.id),
            document,
            Some(PageUsage {
                browser: item.lane == "browser",
                llm: false,
                artifact_bytes: bytes.len() as u64,
            }),
        )
        .await?;
        Ok(())
    }

    async fn send_trial_result(
        &self,
        peers: &TrialPeers,
        item: &FrontierItem,
        result: &CrawlResult,
    ) {
        let skipped = |reason| {
            tracing::info!(crawl_id = %item.crawl_id, reason, "trial result relay skipped");
        };
        if item.redelivered != 0
            || !result.success
            || result.markdown.raw.is_empty()
            || result.markdown.raw.len() > TRIAL_RESULT_BYTES
            || result.screenshot.is_some()
            || result.pdf.is_some()
            || result.mhtml.is_some()
            || !result
                .policy
                .as_ref()
                .is_some_and(|policy| policy.saving_mode == crawl4rs_core::SavingMode::Full)
        {
            skipped("ineligible_result");
            return;
        }
        let Some(audit) = crawl4rs_core::request_signing::current_request_audit() else {
            skipped("audit_unavailable");
            return;
        };
        let Ok(Some(billing)) = audit.page_allocation().await else {
            skipped("billing_unavailable");
            return;
        };
        if billing.crawl_id.as_deref() != Some(item.crawl_id.as_str()) {
            skipped("billing_mismatch");
            return;
        }
        let mut doc = PageDocument::from_result(result, Vec::new());
        // Only the Markdown response can use this path. Omit bodies that the
        // gateway would discard so a large raw document cannot delay the relay.
        doc.raw_html.clear();
        doc.html.clear();
        doc.billing = Some(billing);
        let Ok(body) = serde_json::to_vec(&doc) else {
            skipped("serialization_failed");
            return;
        };
        if body.len() > TRIAL_RESULT_BYTES {
            skipped("body_limit");
            return;
        }
        match tokio::time::timeout(
            Duration::from_millis(40),
            self.frontier.verify_relay_lease(item, 40),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                skipped("lease_unavailable");
                return;
            }
            Err(_) => {
                skipped("lease_check_timeout");
                return;
            }
        }
        let accepted = peers
            // The receiver's one-shot slot makes this POST safe to retry.
            .post_with_retry(
                &format!("/internal/crawls/{}/trial-result", item.crawl_id),
                &body,
                true,
            )
            .await;
        tracing::info!(crawl_id = %item.crawl_id, accepted, "trial result relay");
    }

    /// Stores the page of one frontier item. Usage is counted once, even when the item runs twice.
    async fn record_page(
        &self,
        item: &FrontierItem,
        browser: bool,
        llm: bool,
        result: &CrawlResult,
    ) -> Result<(), String> {
        let crawl_id = &item.crawl_id;
        let item_id = &item.id;
        let logical_page_id = if item.logical_page_id.is_empty() {
            item_id
        } else {
            &item.logical_page_id
        };
        let started = Instant::now();
        if !result.success {
            let report = result.execution.as_ref();
            let code = report
                .and_then(|report| report.error_code.as_deref())
                .and_then(FailureCode::from_code)
                .unwrap_or(FailureCode::Fetch);
            tracing::warn!(%crawl_id, %item_id, %logical_page_id,
                event = "page_execution_failed", stage = code.stage(), reason = code.as_str(),
                status = result.status_code,
                fetch_attempts = report.map(|report| report.attempts.len()),
                retries_used = report.map(|report| report.retries_used),
                elapsed_ms = report.filter(|report| report.started_at_ms != 0)
                    .map(|report| report.finished_at_ms.saturating_sub(report.started_at_ms)),
                "page execution failed");
        }
        let upload = async {
            let stored = self.store_artifacts(&item.tenant, result).await;
            tracing::info!(%crawl_id, %item_id, success = stored.is_ok(),
                elapsed_ms = started.elapsed().as_millis() as u64, "page artifact writes latency");
            stored
        };
        let mut document = PageDocument::from_result(result, Vec::new());
        // The raw HTML is already part of store_artifacts. Offload the remaining
        // bodies concurrently without creating a second raw HTML upload.
        if !result.html.is_empty() {
            document.raw_html.clear();
        }
        let (stored, billing, bodies) = tokio::join!(
            upload,
            self.publication_billing(crawl_id, Some(item_id)),
            self.offload_for_publication(crawl_id, &item.tenant, Some(item_id), &mut document),
        );
        let artifacts = stored.inspect_err(|_| {
            tracing::warn!(%crawl_id, %item_id, %logical_page_id, lane = %item.lane,
                event = "artifact_write_failed", stage = "persistence", reason = "artifact_write_failed",
                outcome = "unknown", "page delivery failed");
        })?;
        let bytes: u64 = artifacts.iter().map(|artifact| artifact.bytes).sum();
        if let Some(billing) = billing? {
            document.billing = Some(billing);
        }
        bodies?;
        document.artifacts.splice(..0, artifacts);
        if self
            .persist_prepared_page(
                crawl_id,
                Some(item_id),
                document,
                Some(PageUsage {
                    browser,
                    llm,
                    artifact_bytes: bytes,
                }),
            )
            .await?
        {
            self.observer.on_page(&item.tenant, browser, llm, bytes);
        }
        tracing::info!(%crawl_id, %item_id,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "page durable publication latency");
        Ok(())
    }

    /// Offload large bodies to the object store, then write slim page meta + event.
    /// Returns whether this call wrote the page. With an `item_id` a second write for the same
    /// item is a no-op, so a redelivered item adds neither a page nor an event.
    async fn persist_page(
        &self,
        crawl_id: &str,
        tenant: &str,
        item_id: Option<&str>,
        mut document: PageDocument,
        usage: Option<PageUsage>,
    ) -> Result<bool, String> {
        if let Some(billing) = self.publication_billing(crawl_id, item_id).await? {
            document.billing = Some(billing);
        }
        self.offload_for_publication(crawl_id, tenant, item_id, &mut document)
            .await?;
        self.persist_prepared_page(crawl_id, item_id, document, usage)
            .await
    }

    async fn publication_billing(
        &self,
        crawl_id: &str,
        item_id: Option<&str>,
    ) -> Result<Option<crawl4rs_core::publisher_billing::PageBilling>, String> {
        let prepared = async {
            if item_id.is_none() {
                return Ok(None);
            }
            let header = self.jobs.get(crawl_id).await.map_err(|e| e.to_string())?
                .ok_or("missing crawl")?;
            let payload: Value = serde_json::from_str(&header.payload_json)
                .map_err(|_| "invalid crawl payload")?;
            if !payload.pointer("/config/billing").is_some_and(|value| !value.is_null()) {
                return Ok(None);
            }
            let audit = crawl4rs_core::request_signing::current_request_audit()
                .ok_or("missing page audit")?;
            // Fenced publication still validates the lease at commit time.
            let billing = audit.page_allocation().await.map_err(|e| e.to_string())?
                .ok_or("missing page billing")?;
            Ok::<_, String>(Some(billing))
        }.await;
        prepared.inspect_err(|_| {
            tracing::warn!(%crawl_id, item_id, event = "publication_preparation_failed",
                stage = "persistence", reason = "publication_failed", outcome = "failed", "page delivery failed");
        })
    }

    async fn persist_prepared_page(
        &self,
        crawl_id: &str,
        item_id: Option<&str>,
        mut document: PageDocument,
        usage: Option<PageUsage>,
    ) -> Result<bool, String> {
        let has_markdown = !document.markdown.trim().is_empty();
        if !document.card.success {
            document.request_id = Some(crawl_id.to_owned());
        }
        if let Some(execution) = &mut document.execution {
            execution.delivery = "succeeded".into();
        }
        let body = serde_json::to_value(&document).unwrap_or(Value::Null);
        let publication_failed = |_: &String| {
            tracing::warn!(%crawl_id, item_id, event = "publication_failed", stage = "persistence",
                reason = "publication_failed", outcome = "unknown", "page delivery failed");
        };
        let (page_seq, created) = match item_id {
            Some(item_id) => {
                let write = retry_fenced_write("append page", || {
                    self.jobs.publish_page(
                        crawl_id,
                        item_id,
                        &body,
                        usage.expect("queued page usage"),
                    )
                })
                .await
                .inspect_err(publication_failed)?;
                (write.seq, write.created)
            }
            None => {
                let seq = self
                    .jobs
                    .append_page(crawl_id, &body)
                    .await
                    .map_err(|err| format!("append page: {err}"))
                    .inspect_err(publication_failed)?;
                (seq, true)
            }
        };
        if !created {
            return Ok(false);
        }
        let empty_content = document.content_quality.as_ref().is_some_and(|quality| {
            quality
                .warnings
                .iter()
                .any(|warning| warning == "empty_extracted_content")
        });
        let execution = document.execution.as_ref();
        let failure = document.failure.as_ref();
        tracing::info!(%crawl_id, item_id, page_seq, event = "page_published", outcome = "committed",
            success = document.card.success, status = document.card.status_code,
            stage = failure.map(|value| value.stage.as_str()), reason = failure.map(|value| value.code.as_str()),
            elapsed_ms = execution.filter(|report| report.started_at_ms != 0)
                .map(|report| unix_ms().saturating_sub(report.started_at_ms)),
            requested_mode = execution.map(|report| report.requested_mode.as_str()),
            actual_mode = execution.and_then(|report| report.actual_mode.as_deref()),
            fetch_attempts = execution.map(|report| report.attempts.len()),
            retries_used = execution.map(|report| report.retries_used),
            upgrade_reason = execution.and_then(|report| report.upgrade_reason.as_deref()),
            policy_allowed = document.policy.as_ref().map(|policy| policy.allowed),
            has_markdown, empty_content, "page terminal outcome");
        if document.card.success && self.approved_policy_fingerprint.is_none() {
            let page_url = if document.card.final_url.is_empty() {
                document.card.url.as_str()
            } else {
                document.card.final_url.as_str()
            };
            self.board.arrive(crawl_id, item_id, page_url);
        }
        // Regional publication already commits the event with the page.
        #[cfg(test)]
        self.emit(
            crawl_id,
            "page",
            json!({
                "page_seq": page_seq,
                "url": document.card.url,
                "final_url": document.card.final_url,
                "title": document.card.title,
                "success": document.card.success,
                "status_code": document.card.status_code,
                "artifacts": document.artifacts,
            }),
        )
        .await;
        Ok(true)
    }

    async fn offload_for_publication(
        &self,
        crawl_id: &str,
        tenant: &str,
        item_id: Option<&str>,
        document: &mut PageDocument,
    ) -> Result<(), String> {
        self.offload_page_bodies(tenant, document).await.inspect_err(|_| {
            tracing::warn!(%crawl_id, item_id, event = "body_write_failed",
                stage = "persistence", reason = "artifact_write_failed", outcome = "unknown", "page delivery failed");
        })
    }

    async fn offload_page_bodies(
        &self,
        tenant: &str,
        document: &mut PageDocument,
    ) -> Result<(), String> {
        let mut objects = Vec::with_capacity(3);
        if !document.markdown.is_empty() {
            objects.push(("markdown", document.markdown.as_bytes()));
        }
        if !document.html.is_empty() {
            objects.push(("cleaned", document.html.as_bytes()));
        }
        if !document.raw_html.is_empty()
            && !document
                .artifacts
                .iter()
                .any(|artifact| artifact.kind == "html")
        {
            objects.push(("html", document.raw_html.as_bytes()));
        }
        let refs = self.store_artifact_set(tenant, objects).await?;
        document.artifacts.extend(refs);
        // S3 remains durable; a bounded inline copy avoids a read on delivery.
        if document.markdown.len() > 64 * 1024 {
            document.markdown.clear();
        }
        document.html.clear();
        document.raw_html.clear();
        Ok(())
    }

    async fn hydrate_page_body(&self, body: &mut Value, include_html: bool) {
        let Some(map) = body.as_object_mut() else {
            return;
        };
        let artifacts = map
            .get("artifacts")
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default();
        // The bounded card often already contains the complete markdown in
        // TiKV. Reuse it only when its byte length AND content hash match the
        // durable object reference; a truncated preview is never a full body.
        if map
            .get("markdown")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty()
            && let Some(preview) = map
                .get("card")
                .and_then(|card| card.get("markdown"))
                .and_then(Value::as_str)
            && !preview.is_empty()
            && preview.len() <= crawl4rs_core::CARD_MARKDOWN_CHARS * 4
            && let Some(key) = artifacts.iter().find_map(|artifact| {
                (artifact.get("kind")?.as_str()? == "markdown"
                    && artifact.get("bytes")?.as_u64()? == preview.len() as u64)
                    .then(|| artifact.get("key")?.as_str().map(str::to_string))?
            })
        {
            let preview = preview.to_string();
            let verified = crawl4rs_core::run_cpu(move || {
                let digest = crawl4rs_core::object_key(preview.as_bytes());
                (key.rsplit_once('.').map(|(_, hash)| hash) == Some(digest.as_str()))
                    .then_some(preview)
            })
            .await;
            if let Some(markdown) = verified {
                map.insert("markdown".into(), Value::String(markdown));
            }
        }
        let load = |kind: &str| -> Option<String> {
            artifacts.iter().find_map(|artifact| {
                let artifact_kind = artifact.get("kind")?.as_str()?;
                if artifact_kind != kind {
                    return None;
                }
                artifact.get("key")?.as_str().map(str::to_string)
            })
        };
        let objects: Vec<_> = [
            ("markdown", "markdown"),
            ("html", "cleaned"),
            ("raw_html", "html"),
        ]
        .into_iter()
        .filter(|(field, _)| include_html || *field == "markdown")
        .filter(|(field, _)| {
            map.get(*field)
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty()
        })
        .filter_map(|(field, kind)| load(kind).map(|key| (field, key)))
        .collect();
        let mut reads = Vec::with_capacity(objects.len());
        for (field, key) in objects {
            reads.push(async move {
                let text = self
                    .blobs
                    .get(&key)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|bytes| String::from_utf8(bytes).ok());
                (field, text)
            });
        }
        let loaded = futures_util::future::join_all(reads).await;
        for (field, text) in loaded {
            if let Some(text) = text {
                map.insert(field.into(), Value::String(text));
            }
        }
    }

    /// Closes one item. If this never lands, `remaining` never reaches zero and the crawl
    /// stays `running`, so the write is retried and a persistent failure is reported.
    async fn complete_item(&self, crawl_id: &str, item_id: &str) -> Result<(), String> {
        let finish = retry_fenced_write("finish item", || self.jobs.finish_item(crawl_id, item_id))
            .await
            .inspect_err(|_| {
                tracing::warn!(%crawl_id, %item_id, event = "finish_failed", stage = "queue",
                    reason = "item_completion_failed", outcome = "unknown", "page queue lifecycle");
            })?;
        if finish.done {
            tracing::info!(%crawl_id, %item_id, event = "crawl_completed", outcome = "committed", "crawl lifecycle");
            #[cfg(test)]
            self.emit(crawl_id, "done", json!({"remaining": 0})).await;
        }
        Ok(())
    }

    async fn emit(&self, crawl_id: &str, kind: &str, body: Value) {
        match self.jobs.append_event(crawl_id, kind, &body).await {
            Ok(_) => (),
            Err(_) => tracing::warn!(%crawl_id, event = "notification_write_failed",
                kind, outcome = "unknown", "crawl event unavailable"),
        }
    }

    #[cfg(test)]
    async fn is_cancelled(&self, id: &str) -> bool {
        self.header(id)
            .await
            .ok()
            .flatten()
            .is_some_and(|header| header.status == "cancelled")
    }

    fn stop_reason(
        &self,
        item: &FrontierItem,
        header: &CrawlHeader,
    ) -> Result<Option<StopReason>, String> {
        // A committed stop remains authoritative after a policy rotation. A
        // mismatched worker may drain stopped work but may not change live work.
        if matches!(header.status.as_str(), "cancelled" | "failed") {
            return Ok(Some(StopReason::Terminal));
        }
        self.check_execution_policy(item, header)?;
        let now = (unix_ms() / 1000) as i64;
        Ok(
            (header.status == "running" && crawl_expired(header.created_at, now, self.max_age))
                .then(|| StopReason::Expired {
                    before: now - self.max_age.as_secs() as i64,
                }),
        )
    }

    async fn finish_stopped(
        &self,
        item: &FrontierItem,
        reason: StopReason,
    ) -> Result<DeliveryAck, String> {
        let expire_before = match reason {
            StopReason::Terminal => None,
            StopReason::Expired { before } => Some(before),
        };
        let outcome = retry_fenced_write("finish stopped delivery", || {
            self.frontier.finish_stopped(item, expire_before)
        })
        .await?;
        if let Some(outcome) = outcome {
            if outcome == StoppedDelivery::Expired {
                tracing::warn!(crawl_id = %item.crawl_id, event = "crawl_expired", stage = "execution",
                    reason = "crawl_max_age", outcome = "committed", "crawl exceeded its maximum age");
            }
            tracing::info!(
                event = "ack_committed",
                outcome = "committed",
                "stopped delivery completed"
            );
            return Ok(DeliveryAck::Committed);
        }
        if expire_before.is_some() {
            self.jobs
                .set_status(&item.crawl_id, "failed")
                .await
                .map_err(|err| format!("expire crawl: {err}"))?;
            self.emit(
                &item.crawl_id,
                "failed",
                json!({"error": "crawl exceeded its maximum age"}),
            )
            .await;
        }
        self.complete_item(&item.crawl_id, &item.id).await?;
        Ok(DeliveryAck::Required)
    }

    /// Fails every crawl the previous process left `running`. Only for a process whose
    /// frontier is in memory: nothing survives a restart to finish them.
    #[cfg(test)]
    pub async fn fail_interrupted(&self) -> Result<usize, String> {
        let ids = self
            .jobs
            .interrupt_running()
            .await
            .map_err(|err| err.to_string())?;
        for id in &ids {
            self.emit(id, "failed", json!({"error": "interrupted by restart"}))
                .await;
        }
        Ok(ids.len())
    }

    pub async fn purge_tenant(&self, tenant: &str) -> Result<(), String> {
        let ids = self
            .jobs
            .tenant_crawl_ids(tenant)
            .await
            .map_err(|err| err.to_string())?;
        for id in &ids {
            self.jobs
                .set_status(id, "purging")
                .await
                .map_err(|_| "could not fence tenant crawl before deletion".to_owned())?;
        }
        for id in ids {
            let mut after = 0i64;
            loop {
                let pages = self
                    .jobs
                    .list_pages_for_purge(&id, after, 100)
                    .await
                    .map_err(|err| err.to_string())?;
                if pages.is_empty() {
                    break;
                }
                for page in &pages {
                    if let Some(change) = page.body.get("change").filter(|value| value.is_object())
                        && let Some(url) = page.body.pointer("/card/url").and_then(Value::as_str)
                        && let Some(tag) = change.get("tag").and_then(|value| match value {
                            Value::Null => Some(""),
                            value => value.as_str(),
                        })
                    {
                        // Historical page documents retain the inputs used by remember_change.
                        let key = change_key(tenant, url, tag);
                        self.blobs.delete(&key).await.map_err(|_| {
                            "could not delete tenant crawl change snapshot".to_owned()
                        })?;
                    }
                    if let Some(artifacts) = page
                        .body
                        .get("artifacts")
                        .and_then(|value| value.as_array())
                    {
                        for artifact in artifacts {
                            if let Some(key) = artifact.get("key").and_then(|value| value.as_str())
                                && artifact_owned(tenant, key)
                            {
                                // Preserve the page and its references for retry if deletion fails.
                                self.blobs.delete(key).await.map_err(|_| {
                                    "could not delete tenant crawl artifact".to_owned()
                                })?;
                            }
                        }
                    }
                    after = page.seq;
                }
            }
            self.jobs
                .delete_crawl(&id)
                .await
                .map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    async fn store_artifacts(
        &self,
        tenant: &str,
        result: &crawl4rs_core::CrawlResult,
    ) -> Result<Vec<ArtifactRef>, String> {
        let mut objects = Vec::with_capacity(4);
        if !result.html.is_empty() {
            objects.push(("html", result.html.as_bytes()));
        }
        if let Some(bytes) = &result.screenshot {
            objects.push(("screenshot", bytes.as_slice()));
        }
        if let Some(bytes) = &result.pdf {
            objects.push(("pdf", bytes.as_slice()));
        }
        if let Some(mhtml) = &result.mhtml {
            objects.push(("mhtml", mhtml.as_bytes()));
        }
        self.store_artifact_set(tenant, objects).await
    }

    /// Fixed fan-out per page, under the lane's existing admission bound. Drain
    /// every started write even on failure; publish only after all writes succeed.
    async fn store_artifact_set(
        &self,
        tenant: &str,
        objects: Vec<(&'static str, &[u8])>,
    ) -> Result<Vec<ArtifactRef>, String> {
        assert!(objects.len() <= 4, "per-page artifact fan-out");
        let mut pending = Vec::with_capacity(objects.len());
        for (kind, bytes) in objects {
            pending.push(async move {
                let mut refs = Vec::with_capacity(1);
                self.put_artifact(&mut refs, tenant, kind, bytes).await?;
                Ok::<_, String>(refs.pop().expect("one artifact"))
            });
        }
        let writes = futures_util::future::join_all(pending).await;
        writes.into_iter().collect()
    }

    async fn put_artifact(
        &self,
        refs: &mut Vec<ArtifactRef>,
        tenant: &str,
        kind: &str,
        bytes: &[u8],
    ) -> Result<(), String> {
        let key = artifact_key(tenant, bytes);
        let upload_started = Instant::now();
        let stored = self
            .blobs
            .put(&key, bytes)
            .instrument(tracing::info_span!("page_artifact", kind))
            .await;
        tracing::info!(
            kind,
            elapsed_us = upload_started.elapsed().as_micros() as u64,
            success = stored.is_ok(),
            "page artifact write"
        );
        stored.map_err(|error| format!("delivery failed for {kind}: {error}"))?;
        {
            refs.push(ArtifactRef {
                kind: kind.to_string(),
                key,
                bytes: bytes.len() as u64,
            });
        }
        Ok(())
    }

    async fn decorate(
        &self,
        tenant: &str,
        cfg: &CrawlerRunConfig,
        mut result: CrawlResult,
    ) -> CrawlResult {
        if self.crawler.pipeline().approved_sources.is_some() {
            return result;
        }
        if result
            .policy
            .as_ref()
            .is_some_and(|p| p.saving_mode != crawl4rs_core::SavingMode::Full)
        {
            if let Some(change) = &cfg.change {
                let _ = self
                    .blobs
                    .delete(&change_key(
                        tenant,
                        &result.url,
                        &change.tag.clone().unwrap_or_default(),
                    ))
                    .await;
            }
            return result;
        }
        if let Some(change) = &cfg.change {
            result.change = self.remember_change(tenant, &result, change).await;
        }
        result
    }

    async fn remember_change(
        &self,
        tenant: &str,
        result: &CrawlResult,
        change: &ChangeTracking,
    ) -> Option<serde_json::Value> {
        let tag = change.tag.clone().unwrap_or_default();
        let key = change_key(tenant, &result.url, &tag);
        let previous = self.blobs.get(&key).await.ok().flatten();
        let current = json!({
            "markdown": result.markdown.raw,
            "extracted": result.extracted,
        });
        if let Ok(bytes) = serde_json::to_vec(&current) {
            let _ = self.blobs.put(&key, &bytes).await;
        }
        let previous = previous
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .unwrap_or(serde_json::Value::Null);
        let previous_markdown = previous
            .get("markdown")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        let git = if change_wants(change, "git_diff") {
            line_diff(previous_markdown, &result.markdown.raw)
        } else {
            String::new()
        };
        let json_changes = if change_wants(change, "json") {
            json_diff(
                previous
                    .get("extracted")
                    .unwrap_or(&serde_json::Value::Null),
                result
                    .extracted
                    .as_ref()
                    .unwrap_or(&serde_json::Value::Null),
            )
        } else {
            serde_json::Value::Null
        };
        Some(json!({
            "tag": change.tag,
            "changed": !previous.is_null() && previous_markdown != result.markdown.raw,
            "git_diff": git,
            "json": json_changes,
        }))
    }

    async fn enqueue_discovery(
        &self,
        crawl_id: &str,
        tenant: &str,
        urls: &[String],
        lane: &str,
        depth: u32,
    ) -> Result<usize, String> {
        #[cfg(test)]
        let accepted = self
            .jobs
            .reserve(crawl_id, urls)
            .await
            .map_err(|err| err.to_string())?;
        #[cfg(test)]
        let urls = &accepted;
        let items = self.seed_items(crawl_id, tenant, urls, lane, depth);
        #[cfg(not(test))]
        let count = self
            .jobs
            .enqueue_discovered(crawl_id, &items)
            .await
            .map_err(|err| err.to_string())?;
        #[cfg(test)]
        let count = {
            let count = items.len();
            self.frontier
                .enqueue_many(items)
                .await
                .map_err(|err| err.to_string())?;
            count
        };
        if count > 0 {
            self.wake_lane(lane).await;
        }
        Ok(count)
    }

    async fn seed_sitemap(
        &self,
        crawl_id: &str,
        tenant: &str,
        page_url: &str,
        spec: Arc<CrawlSpec>,
        retained: Option<RetainedSitemapFilter>,
    ) -> Result<(), String> {
        let Some(origin) = origin_of(page_url) else {
            return Ok(());
        };
        let started = Instant::now();
        let urls =
            match crawl4rs::seed_sitemaps(self.crawler.pipeline(), &origin, &spec.config).await {
                Ok(urls) => urls,
                Err(error) => {
                    tracing::warn!(%crawl_id, event = "discovery_failed", stage = "discovery",
                    reason = "sitemap_fetch_failed", cause = error.failure_code().as_str(),
                    elapsed_ms = started.elapsed().as_millis() as u64, "crawl discovery");
                    return Ok(());
                }
            };
        let lane = lane_of(&spec.config);
        let urls = if urls.is_empty() {
            urls
        } else {
            let page_url = page_url.to_owned();
            crawl4rs_core::run_cpu(move || {
                let urls = urls.iter().map(String::as_str);
                match retained {
                    Some(retained) => retained.filter.urls(&page_url, urls),
                    None => DiscoveryFilter::new(spec).urls(&page_url, urls),
                }
            })
            .await
        };
        let count = self
            .enqueue_discovery(crawl_id, tenant, &urls, lane, 1)
            .await?;
        tracing::info!(%crawl_id, event = "sitemap_discovery_completed", outcome = "committed",
            discovered = urls.len(), child_count = count, elapsed_ms = started.elapsed().as_millis() as u64, "crawl discovery");
        Ok(())
    }

    pub async fn map_links(
        &self,
        tenant: &str,
        url: &str,
        search: Option<&str>,
        limit: usize,
        sitemap: SitemapMode,
        include_subdomains: bool,
    ) -> Result<Vec<String>, String> {
        if self.approved_source_mode() {
            return Err(APPROVED_PAGE_RESULTS_REQUIRED.into());
        }
        let options = MapOptions {
            search,
            limit: limit.clamp(1, 5_000),
            sitemap,
            include_subdomains,
        };
        #[cfg(test)]
        {
            crawl4rs_core::screen_public_url(url).await?;
            self.discover_map(tenant, url, options).await
        }
        #[cfg(not(test))]
        {
            let mut cfg = CrawlerRunConfig::default();
            single_page_config(&mut cfg);
            cfg.fetch_mode = FetchMode::Http;
            let timeout = cfg.timeout().saturating_mul(2) + Duration::from_secs(15);
            let op = CrawlOperation::Map {
                search: options.search.map(str::to_owned),
                limit: options.limit,
                sitemap: options.sitemap,
                include_subdomains: options.include_subdomains,
            };
            let admitted = self
                .admit_operation(
                    tenant,
                    vec![url.to_owned()],
                    cfg,
                    None,
                    None,
                    AdmissionKind::Special(op),
                )
                .await
                .map_err(|err| err.message)?;
            let (AdmitOutcome::Created { crawl_id } | AdmitOutcome::Existing { crawl_id }) =
                admitted;
            let doc = self
                .wait_page(&crawl_id, timeout, false)
                .await
                .map_err(|err| err.message)?;
            let page = serde_json::to_value(doc).map_err(|err| err.to_string())?;
            let (links, _) = self
                .operation_result(&page, "map", LEGACY_OUTPUT_BYTES)
                .await?
                .ok_or("map execution failed")?;
            serde_json::from_value(links).map_err(|err| err.to_string())
        }
    }

    async fn discover_map(
        &self,
        tenant: &str,
        url: &str,
        options: MapOptions<'_>,
    ) -> Result<Vec<String>, String> {
        let MapOptions {
            search,
            limit,
            sitemap,
            include_subdomains,
        } = options;
        let mut links = Vec::new();
        if sitemap != SitemapMode::Skip
            && let Some(origin) = origin_of(url)
            && let Ok(found) = crawl4rs::seed_sitemaps(
                self.crawler.pipeline(),
                &origin,
                &CrawlerRunConfig {
                    public_only: true,
                    fetch_mode: FetchMode::Http,
                    ..Default::default()
                },
            )
            .await
        {
            links.extend(found);
        }
        if sitemap != SitemapMode::Only {
            let mut cfg = CrawlerRunConfig::default();
            cfg.validate()?;
            prepare_public(&mut cfg, tenant);
            cfg.cache_mode = crawl4rs_core::CacheMode::Disabled;
            cfg.fetch_mode = FetchMode::Http;
            cfg.include_links = true;
            if let Some(page) = self.crawler.arun(url, cfg).await.into_iter().next() {
                links.extend(
                    page.links
                        .internal
                        .into_iter()
                        .chain(page.links.external)
                        .map(|link| link.href),
                );
            }
        }
        let root = host_of_url(url);
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        let needle = search.unwrap_or("").to_ascii_lowercase();
        for link in links {
            let Some(link) = canonical_http_url(&link) else {
                continue;
            };
            let host = host_name(&link);
            let page_host = host_name(url);
            if include_subdomains {
                if host_of_url(&link) != root {
                    continue;
                }
            } else if host != page_host {
                continue;
            }
            if !needle.is_empty() && !link.to_ascii_lowercase().contains(&needle) {
                continue;
            }
            let key = similar_key(&link, true);
            if seen.insert(key) {
                out.push(link);
            }
            if out.len() == limit {
                break;
            }
        }
        Ok(out)
    }

    pub async fn parse_document(
        &self,
        content_type: &str,
        name: &str,
        bytes: &[u8],
    ) -> Result<String, String> {
        if self.approved_source_mode() {
            return Err("document uploads are unavailable in approved-source mode".into());
        }
        if bytes.len() > 10 * 1024 * 1024 {
            return Err("file is larger than 10MB".into());
        }
        let bytes = bytes.to_vec();
        let content_type = content_type.to_owned();
        let name = name.to_owned();
        self.crawler
            .pipeline()
            .extract
            .parse_document(bytes, content_type, name)
            .await
            .map_err(|error| error.to_string())
    }

    pub fn preview(&self, prompt: &str) -> serde_json::Value {
        crawl4rs_core::preview_crawl(prompt)
    }
}

struct BoundedOutput(Vec<u8>);

impl std::io::Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.0.len().saturating_add(bytes.len()) as u64 > LEGACY_OUTPUT_BYTES {
            return Err(std::io::Error::other(
                "regional operation exceeds the response size limit",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct MapOptions<'a> {
    search: Option<&'a str>,
    limit: usize,
    sitemap: SitemapMode,
    include_subdomains: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum CrawlOperation {
    Map {
        search: Option<String>,
        limit: usize,
        sitemap: SitemapMode,
        include_subdomains: bool,
    },
    Legacy,
    Adaptive(crawl4rs_core::AdaptiveConfig),
    // Older workers reject this operation during decoding, before any fetch.
    PolicyBound {
        operation: Option<Box<CrawlOperation>>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CrawlSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operation: Option<CrawlOperation>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    trial_early_result: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trial_probe_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approved_policy_fingerprint: Option<String>,
    config: CrawlerRunConfig,
    max_depth: u32,
    include_external: bool,
    allow_domains: Vec<String>,
    block_domains: Vec<String>,
    include_paths: Vec<String>,
    exclude_paths: Vec<String>,
    regex_on_full_url: bool,
    allow_subdomains: bool,
    sitemap: SitemapMode,
    deduplicate_similar: bool,
    ignore_query: bool,
    delay_ms: u64,
    batch: bool,
}

impl CrawlSpec {
    fn seeds_sitemap(&self, depth: u32) -> bool {
        depth == 0 && !self.batch && self.max_depth > 0 && self.sitemap != SitemapMode::Skip
    }

    fn follows_links(&self, depth: u32) -> bool {
        !self.batch && self.sitemap != SitemapMode::Only && depth < self.max_depth
    }

    fn operation(&self) -> Result<Option<&CrawlOperation>, String> {
        match (&self.operation, &self.approved_policy_fingerprint) {
            (Some(CrawlOperation::PolicyBound { operation }), Some(_))
                if !matches!(
                    operation.as_deref(),
                    Some(CrawlOperation::PolicyBound { .. })
                ) =>
            {
                Ok(operation.as_deref())
            }
            (Some(CrawlOperation::PolicyBound { .. }), _) | (_, Some(_)) => {
                Err("invalid approved source policy envelope".into())
            }
            (operation, None) => Ok(operation.as_ref()),
        }
    }
}

// A scrape may return links as output, but must never schedule those links.
fn single_page_config(cfg: &mut CrawlerRunConfig) {
    cfg.batch = true;
    cfg.deep = None;
    cfg.adaptive = None;
}

async fn validate_regional_traversal(deep: DeepCrawlConfig) -> Result<DeepCrawlConfig, String> {
    if deep.checkpoint_path.is_some() || deep.resume {
        return Err(
            "deep.checkpoint_path and deep.resume are unsupported. Regional crawls retain progress by job ID".into(),
        );
    }
    if deep.strategy != crawl4rs_core::DeepStrategy::Bfs {
        return Err(
            "deep.strategy selects local SDK traversal order. Regional workers schedule pages independently".into(),
        );
    }
    if !deep.url_patterns.is_empty() {
        return Err(
            "deep.url_patterns is local-only. Regional path filtering uses deep.include_paths and deep.exclude_paths".into(),
        );
    }
    if !deep.keywords.is_empty() || deep.score_threshold != f64::NEG_INFINITY {
        return Err("deep.keywords and deep.score_threshold are local SDK options".into());
    }
    if deep.include_paths.is_empty() && deep.exclude_paths.is_empty() {
        return Ok(deep);
    }
    crawl4rs_core::run_cpu(move || {
        PathFilter::validate_patterns(&deep.include_paths, &deep.exclude_paths)?;
        Ok(deep)
    })
    .await
}

fn spec_from(cfg: &mut CrawlerRunConfig) -> (CrawlSpec, i64) {
    let deep = cfg.deep.take();
    let batch = cfg.batch;
    cfg.adaptive = None;
    let limit = deep.as_ref().map(|deep| deep.max_pages as i64).unwrap_or(0);
    let (max_depth, sitemap) = if let Some(deep) = &deep
        && !batch
    {
        match (deep.sitemap, deep.seed_sitemap) {
            (mode, true) => (deep.max_depth, mode),
            // Encode seed-only behavior using fields understood by deployed workers.
            (SitemapMode::Only, false) => (0, SitemapMode::Only),
            (_, false) => (deep.max_depth, SitemapMode::Skip),
        }
    } else {
        (0, SitemapMode::Skip)
    };
    let spec = CrawlSpec {
        operation: None,
        trial_early_result: false,
        trial_probe_id: None,
        approved_policy_fingerprint: None,
        max_depth,
        include_external: deep
            .as_ref()
            .map(|deep| deep.include_external)
            .unwrap_or(false),
        allow_domains: deep
            .as_ref()
            .map(|deep| deep.allow_domains.clone())
            .unwrap_or_default(),
        block_domains: deep
            .as_ref()
            .map(|deep| deep.block_domains.clone())
            .unwrap_or_default(),
        include_paths: deep
            .as_ref()
            .map(|deep| deep.include_paths.clone())
            .unwrap_or_default(),
        exclude_paths: deep
            .as_ref()
            .map(|deep| deep.exclude_paths.clone())
            .unwrap_or_default(),
        regex_on_full_url: deep
            .as_ref()
            .map(|deep| deep.regex_on_full_url)
            .unwrap_or(false),
        allow_subdomains: deep
            .as_ref()
            .map(|deep| deep.allow_subdomains)
            .unwrap_or(false),
        sitemap,
        deduplicate_similar: deep
            .as_ref()
            .map(|deep| deep.deduplicate_similar)
            .unwrap_or(false),
        ignore_query: deep.as_ref().map(|deep| deep.ignore_query).unwrap_or(false),
        delay_ms: deep.as_ref().map(|deep| deep.delay_ms).unwrap_or(0),
        batch,
        config: cfg.clone(),
    };
    (spec, limit)
}

struct DiscoveryFilter {
    spec: Arc<CrawlSpec>,
    allow_domains: Vec<String>,
    block_domains: Vec<String>,
    paths: PathFilter,
}

struct RetainedSitemapFilter {
    filter: DiscoveryFilter,
    _permit: OwnedSemaphorePermit,
}

impl DiscoveryFilter {
    fn new(spec: Arc<CrawlSpec>) -> Self {
        fn normalize_domains(domains: &[String]) -> Vec<String> {
            domains
                .iter()
                .map(|domain| domain.trim().trim_start_matches('.').to_ascii_lowercase())
                .collect()
        }

        Self {
            allow_domains: normalize_domains(&spec.allow_domains),
            block_domains: normalize_domains(&spec.block_domains),
            paths: PathFilter::new(
                &spec.include_paths,
                &spec.exclude_paths,
                spec.regex_on_full_url,
            ),
            spec,
        }
    }

    fn child_urls(&self, page_url: &str, links: &LinkSet) -> Vec<String> {
        self.urls(
            page_url,
            links
                .internal
                .iter()
                .chain(&links.external)
                .map(|link| link.href.as_str()),
        )
    }

    fn urls<'a>(&self, page_url: &str, urls: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let spec = &self.spec;
        let page_host = if spec.include_external {
            None
        } else if spec.allow_subdomains {
            host_of_url(page_url)
        } else {
            host_name(page_url)
        };
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for href in urls {
            let Some(url) = parse_canonical_http_url(href) else {
                continue;
            };
            let Some(raw_host) = url.host_str() else {
                continue;
            };
            let host = raw_host.trim_end_matches('.');
            let in_scope = spec.include_external
                || if spec.allow_subdomains {
                    page_host.as_deref() == Some(registrable_host(raw_host).as_str())
                } else {
                    page_host.as_deref() == Some(host)
                };
            if !in_scope {
                continue;
            }
            if !self.allow_domains.is_empty() && !domain_matches(host, &self.allow_domains) {
                continue;
            }
            if domain_matches(host, &self.block_domains) || !self.paths.allows(&url, url.as_str()) {
                continue;
            }
            let url: String = url.into();
            let key = if spec.deduplicate_similar || spec.ignore_query {
                crawl4rs_core::discovery_url_key(&url, spec.deduplicate_similar, spec.ignore_query)
            } else {
                url.clone()
            };
            if seen.insert(key) {
                out.push(url);
                if out.len() == MAX_CRAWL_PAGES {
                    break;
                }
            }
        }
        out
    }
}

fn domain_matches(host: &str, domains: &[String]) -> bool {
    domains.iter().any(|domain| {
        host == domain
            || host
                .strip_suffix(domain)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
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
    cfg.cache_scope = cache_scope_for(tenant, cfg);
}

/// Reads the worker process role from `OXCRAWL_ROLE` or its legacy alias.
///
/// # Errors
///
/// Returns an error unless the configured value is `admit` or `fetch`.
pub fn process_role_from_env() -> Result<ProcessRole, &'static str> {
    match env("ROLE").ok().as_deref() {
        Some("admit") => Ok(ProcessRole::Admit),
        Some("fetch") => Ok(ProcessRole::Fetch),
        _ => Err("OXCRAWL_ROLE must be admit or fetch"),
    }
}

pub fn new_replica_id() -> String {
    Uuid::new_v4().to_string()
}

/// Reads the lane assigned to a fetch worker from `OXCRAWL_WORKER_ROLE`.
///
/// # Errors
///
/// Returns an error unless the configured value is `http` or `browser`.
pub fn worker_role_from_env() -> Result<WorkerRole, &'static str> {
    match env("WORKER_ROLE").ok().as_deref() {
        Some("http") => Ok(WorkerRole::Http),
        Some("browser") => Ok(WorkerRole::Browser),
        _ => Err("fetch workers require OXCRAWL_WORKER_ROLE=http or browser"),
    }
}

fn env(suffix: &str) -> Result<String, std::env::VarError> {
    match std::env::var(format!("OXCRAWL_{suffix}")) {
        Err(std::env::VarError::NotPresent) => std::env::var(format!("CRAWL4RS_{suffix}")),
        value => value,
    }
}

fn lane_of(cfg: &CrawlerRunConfig) -> &'static str {
    if wants_browser(cfg) {
        "browser"
    } else {
        "http"
    }
}

impl WorkerRole {
    fn lanes(self) -> &'static [&'static str] {
        match self {
            WorkerRole::Http => &["http"],
            WorkerRole::Browser => &["browser"],
            WorkerRole::All => &["http", "browser"],
        }
    }

    pub fn allows(self, cfg: &CrawlerRunConfig, lane: &str) -> Result<(), String> {
        let browser = wants_browser(cfg) || lane == "browser";
        match self {
            WorkerRole::All => Ok(()),
            WorkerRole::Http if browser => Err("this worker does not run the browser lane".into()),
            WorkerRole::Http => Ok(()),
            WorkerRole::Browser if browser => Ok(()),
            WorkerRole::Browser => Err("this worker only runs the browser lane".into()),
        }
    }
}

/// Capture the delivery token explicitly: browser authorization uses child Tokio tasks.
pub(crate) struct ExecutionRequestAudit {
    pub(crate) jobs: Arc<dyn JobStore>,
    pub(crate) blobs: Arc<dyn BlobStore>,
    pub(crate) item: FrontierItem,
    pub(crate) board: Option<Arc<crate::departure_board::DepartureBoard>>,
    pub(crate) page_billing:
        tokio::sync::OnceCell<Option<crawl4rs_core::publisher_billing::PageBilling>>,
}
#[async_trait::async_trait]
impl crawl4rs_core::request_signing::RequestAudit for ExecutionRequestAudit {
    async fn preview(
        &self,
        markdown: String,
        title: String,
    ) -> Result<(), crawl4rs_core::CrawlError> {
        if markdown.chars().count() > 8000 || title.len() > 4096 {
            return Err(crawl4rs_core::CrawlError::fetch("preview bound exceeded"));
        }
        crawl4rs_control::with_item_lease(
            self.item.clone(),
            self.jobs.append_event(
                &self.item.crawl_id,
                "preview",
                &json!({"markdown":markdown,"title":title}),
            ),
        )
        .await
        .map_err(|e| crawl4rs_core::CrawlError::fetch(e.to_string()))?;
        Ok(())
    }
    async fn page_allocation(
        &self,
    ) -> Result<Option<crawl4rs_core::publisher_billing::PageBilling>, crawl4rs_core::CrawlError>
    {
        let id = if self.item.logical_page_id.is_empty() {
            &self.item.id
        } else {
            &self.item.logical_page_id
        };
        // The allocation is immutable within this delivery. Signing and
        // publishing still validate the lease at their durable writes.
        self.page_billing
            .get_or_try_init(|| async {
                crawl4rs_control::with_item_lease(self.item.clone(), self.jobs.page_billing(id))
                    .await
                    .map_err(|e| crawl4rs_core::CrawlError::fetch(e.to_string()))
            })
            .await
            .cloned()
    }

    async fn billing_for(
        &self,
        url: &str,
        resource: bool,
    ) -> Result<
        Option<crawl4rs_core::publisher_billing::BillingAuthorization>,
        crawl4rs_core::CrawlError,
    > {
        let read_header = async {
            self.jobs
                .get(&self.item.crawl_id)
                .await
                .map_err(|err| crawl4rs_core::CrawlError::fetch(err.to_string()))?
                .ok_or_else(|| crawl4rs_core::CrawlError::fetch("missing billing crawl"))
        };
        let (header, page) = tokio::try_join!(read_header, self.page_allocation())?;
        let spec: CrawlSpec = serde_json::from_str(&header.payload_json)
            .map_err(|_| crawl4rs_core::CrawlError::fetch("invalid billing crawl"))?;
        let budget = spec
            .config
            .billing
            .ok_or_else(|| crawl4rs_core::CrawlError::fetch("missing trusted billing context"))?;
        let page = page.ok_or_else(|| crawl4rs_core::CrawlError::fetch("missing page billing"))?;
        budget.authorize(&page, url, resource).map(Some)
    }

    fn signing_lease(&self) -> Option<crawl4rs_core::request_signing::SigningLease> {
        Some(crawl4rs_core::request_signing::SigningLease {
            crawl_id: self.item.crawl_id.clone(),
            item_id: self.item.id.clone(),
            partition: self.item.shard,
            token: self.item.lease_token.clone(),
        })
    }
    async fn authorize(
        &self,
        record: crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<(), crawl4rs_core::CrawlError> {
        let started = Instant::now();
        let private = crawl4rs_control::with_item_lease(
            self.item.clone(),
            self.jobs.begin_request_audit(&self.item.crawl_id, &record),
        )
        .await
        .map_err(|error| crawl4rs_core::CrawlError::fetch(error.to_string()))?;
        let fenced = Instant::now();
        let key = format!(
            "request-audit-v1/records/{:012}/{}.json",
            record.created / 60,
            record.request_id
        );
        let profile = if private {
            crawl4rs_core::request_signing::PRIVATE_AUDIT_PROFILE
        } else {
            "oxcrawl-audit-v1"
        };
        let envelope = json!({"profile":profile, "authorization":record});
        let bytes = serde_json::to_vec(&envelope)
            .map_err(|_| crawl4rs_core::CrawlError::fetch("request audit serialization failed"))?;
        // Validate ownership before creating an archive object; publish its index only under
        // the same delivery token afterwards. A lease lost during S3 upload leaves an orphan,
        // never an authorized send. Prefix-scoped retention cleans up such orphans.
        self.blobs
            .put(&key, &bytes)
            .instrument(tracing::info_span!(
                "request_audit_archive",
                crawl_id = %self.item.crawl_id,
                item_id = %self.item.id,
            ))
            .await
            .map_err(|_| {
                crawl4rs_core::CrawlError::fetch("request audit archive failed; send blocked")
            })?;
        let archived = Instant::now();
        let board_note = (
            record.request_id.clone(),
            record.signature.clone(),
            record.signature_input.clone(),
        );
        let mut body = serde_json::to_value(record)
            .map_err(|_| crawl4rs_core::CrawlError::fetch("request audit serialization failed"))?;
        body["archive_key"] = json!(key);
        crawl4rs_control::with_item_lease(
            self.item.clone(),
            self.jobs
                .append_event(&self.item.crawl_id, "request_authorized", &body),
        )
        .await
        .map_err(|_| {
            crawl4rs_core::CrawlError::fetch("durable fenced request authorization failed")
        })?;
        tracing::info!(
            crawl_id = %self.item.crawl_id,
            item_id = %self.item.id,
            event = "request_audit_latency",
            preparation_fence_us = fenced.duration_since(started).as_micros() as u64,
            archive_us = archived.duration_since(fenced).as_micros() as u64,
            commit_us = archived.elapsed().as_micros() as u64,
            "request audit latency"
        );
        if !private && let Some(board) = &self.board {
            board.remember(&self.item.id, &board_note.0, &board_note.1, &board_note.2);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use crawl4rs_core::Link;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct DelayedBlobs {
        objects: Mutex<HashMap<String, Vec<u8>>>,
        completed: AtomicUsize,
        reads: AtomicUsize,
        deletes: AtomicUsize,
        fail_first_read: bool,
        fail_first_delete: bool,
        fail: bool,
    }

    #[async_trait]
    impl BlobStore for DelayedBlobs {
        async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
            tokio::time::sleep(Duration::from_millis(100)).await;
            self.completed.fetch_add(1, Ordering::Relaxed);
            if self.fail && bytes == b"fail" {
                return Err(ControlError::msg("injected object failure"));
            }
            self.objects
                .lock()
                .unwrap()
                .insert(key.into(), bytes.to_vec());
            Ok(())
        }

        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
            let previous = self.reads.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(100)).await;
            if self.fail_first_read && previous == 0 {
                return Err(ControlError::msg("injected retryable object read failure"));
            }
            Ok(self.objects.lock().unwrap().get(key).cloned())
        }

        async fn delete(&self, key: &str) -> Result<(), ControlError> {
            if self.fail_first_delete && self.deletes.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(ControlError::msg("injected object deletion failure"));
            }
            self.objects.lock().unwrap().remove(key);
            Ok(())
        }
    }

    async fn object_service(blobs: Arc<dyn BlobStore>) -> CrawlService {
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        CrawlService::new(
            Arc::new(Crawler::from_pipeline(crate::tests::pipeline())),
            Arc::new(jobs),
            blobs,
            Arc::new(crawl4rs_control::MemoryFrontier::new()),
            WorkerRole::All,
            None,
        )
    }

    #[tokio::test]
    async fn provisional_relay_retries_only_transient_transport_errors() {
        use crawl4rs_core::{CrawlError, FetchRequest, FetchedPage, Fetcher};
        use std::{collections::VecDeque, io, sync::Mutex};

        struct Transport(Mutex<VecDeque<Result<FetchedPage, CrawlError>>>);

        #[async_trait::async_trait]
        impl Fetcher for Transport {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(request.timeout <= Duration::from_millis(40));
                assert_eq!(request.method, "POST");
                self.0.lock().unwrap().pop_front().unwrap()
            }
        }

        let reset = || Err(CrawlError::Io(io::Error::from(io::ErrorKind::ConnectionReset)));
        let status = |status| Ok(FetchedPage { status, ..Default::default() });
        for (responses, accepted) in [
            (VecDeque::from([reset(), status(204)]), 1),
            (VecDeque::from([status(503)]), 0),
            (VecDeque::from([reset(), reset()]), 0),
        ] {
            let transport = Arc::new(Transport(Mutex::new(responses)));
            let peers = TrialPeers {
                addresses: vec!["127.0.0.1:1".parse().unwrap()],
                token: "fixture".into(),
                transport: transport.clone(),
                slots: Semaphore::new(1),
            };
            assert_eq!(peers.post_with_retry("/trial-result", b"page", true).await, accepted);
            assert!(transport.0.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn trial_relay_is_single_delivery_and_removes_disconnected_waiters() {
        use crawl4rs_core::publisher_billing::{Funding, PageBilling};

        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        let id = "trial-crawl";
        let mut result = CrawlResult::failure("https://example.com/", "");
        result.success = true;
        result.markdown.raw = "Ready".into();
        let mut doc = PageDocument::from_result(&result, Vec::new());
        doc.billing = Some(PageBilling {
            credit: None,
            page_id: "trial-page".into(),
            crawl_id: Some(id.into()),
            reservation: "trial-reservation".into(),
            entrypoint: "fetch".into(),
            funding: Funding::Bonus,
        });

        let mut waiter = service.wait_trial_result(id).unwrap();
        assert!(service.wait_trial_result(id).is_none());
        assert!(!service.relay_trial_result("other", doc.clone()));
        assert!(service.relay_trial_result(id, doc.clone()));
        assert!(matches!(
            (&mut waiter.receiver).await.unwrap(),
            TrialResult::Early(document) if document.markdown == "Ready"
        ));
        assert!(!service.relay_trial_result(id, doc.clone()));
        assert!(service.wait_trial_result(id).is_none());
        drop(waiter);

        let replacement = service.wait_trial_result(id).unwrap();
        drop(replacement);
        assert!(!service.relay_trial_result(id, doc));
        assert!(service.wait_trial_result(id).is_some());
    }

    #[tokio::test]
    async fn trial_commit_notification_wakes_only_the_registered_crawl() {
        let results = Arc::new(TrialResults::default());
        let mut waiter = results.wait("first").unwrap();
        let mut other = results.wait("second").unwrap();

        assert!(results.notify("first", TrialResult::Committed));
        assert!(matches!((&mut waiter.receiver).await, Ok(TrialResult::Committed)));
        assert!(other.receiver.try_recv().is_err());
        assert!(!results.notify("first", TrialResult::Committed));

        drop(other);
        assert!(!results.notify("second", TrialResult::Committed));
        assert!(results.wait("second").is_some());

        let mut pending = results.reserve("before-submit").unwrap();
        assert!(results.notify("before-submit", TrialResult::Committed));
        pending.keep = true;
        drop(pending);
        let mut waiter = results.wait("before-submit").unwrap();
        assert!(matches!((&mut waiter.receiver).await, Ok(TrialResult::Committed)));

        drop(results.reserve("cancelled-submit").unwrap());
        assert!(!results.notify("cancelled-submit", TrialResult::Committed));
    }

    #[tokio::test]
    async fn trial_wake_requires_fetch_role_and_keeps_a_notify_permit() {
        let mut service = object_service(Arc::new(DelayedBlobs::default())).await;
        let notified = service.frontier_notify.clone();
        service.role = WorkerRole::Http;
        assert!(!service.notify_page_fetcher("fixture-token", None));
        service.set_board_token(Some("fixture-token".into()));
        assert!(!service.notify_page_fetcher("wrong", None));
        assert!(service.notify_page_fetcher("fixture-token", Some(("http", 10))));
        assert!(service.notify_page_fetcher("fixture-token", Some(("http", 10))));
        assert!(service.notify_page_fetcher("fixture-token", Some(("http", 11))));
        assert!(service.notify_page_fetcher("fixture-token", Some(("browser", 12))));
        assert!(service.notify_page_fetcher("fixture-token", Some(("http", u32::MAX))));
        assert!(!service.notify_page_fetcher("wrong", Some(("http", 13))));
        assert_eq!(service.take_wake_partitions(&[10, 12, 13, u32::MAX]), vec![10]);
        assert!(service.take_wake_partitions(&[10, 11]).is_empty());
        tokio::time::timeout(Duration::from_secs(1), notified.notified())
            .await
            .expect("wake received before subscribing must be retained");
        service.role = WorkerRole::Browser;
        assert!(service.notify_page_fetcher("fixture-token", None));
        service.role = WorkerRole::All;
        assert!(!service.notify_page_fetcher("fixture-token", None));
    }

    #[tokio::test]
    async fn invalid_regional_path_patterns_report_the_field_before_admission() {
        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        let tenant = "invalid-regex-fixture";
        for (deep, field) in [
            (
                DeepCrawlConfig {
                    include_paths: vec!["/docs".into(), "[private-fixture".into()],
                    ..Default::default()
                },
                "deep.include_paths[1]",
            ),
            (
                DeepCrawlConfig {
                    exclude_paths: vec!["[private-fixture".into()],
                    ..Default::default()
                },
                "deep.exclude_paths[0]",
            ),
        ] {
            let error = service
                .admit_diagnosed(
                    tenant,
                    vec!["http://127.0.0.1/".into()],
                    CrawlerRunConfig {
                        deep: Some(deep),
                        ..Default::default()
                    },
                    Some(field.into()),
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, FailureCode::InvalidOptions);
            assert_eq!(error.message, format!("{field} is not a supported regex"));
            assert!(
                service
                    .jobs
                    .find_idempotency(tenant, field)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            service
                .jobs
                .list_for_tenant(tenant, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn regional_admission_rejects_local_traversal_options_before_screening_or_persisting() {
        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        let tenant = "local-traversal-fixture";
        let cases = [
            (
                DeepCrawlConfig {
                    strategy: crawl4rs_core::DeepStrategy::Dfs,
                    ..Default::default()
                },
                "deep.strategy",
            ),
            (
                DeepCrawlConfig {
                    url_patterns: vec!["/docs/*".into()],
                    ..Default::default()
                },
                "deep.url_patterns",
            ),
            (
                DeepCrawlConfig {
                    keywords: vec!["rust".into()],
                    ..Default::default()
                },
                "deep.keywords",
            ),
            (
                DeepCrawlConfig {
                    score_threshold: 0.5,
                    ..Default::default()
                },
                "deep.score_threshold",
            ),
            (
                DeepCrawlConfig {
                    checkpoint_path: Some("local.json".into()),
                    ..Default::default()
                },
                "deep.checkpoint_path",
            ),
            (
                DeepCrawlConfig {
                    resume: true,
                    ..Default::default()
                },
                "deep.resume",
            ),
        ];
        for (deep, option) in cases {
            // An address that screening would reject makes validation order observable.
            let error = service
                .admit_diagnosed(
                    tenant,
                    vec!["http://127.0.0.1/".into()],
                    CrawlerRunConfig {
                        deep: Some(deep),
                        ..Default::default()
                    },
                    Some(option.into()),
                    None,
                )
                .await
                .unwrap_err();
            assert_eq!(error.code, FailureCode::InvalidOptions);
            assert!(error.message.contains(option), "{}", error.message);
            assert!(
                service
                    .jobs
                    .find_idempotency(tenant, option)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert!(
            service
                .jobs
                .list_for_tenant(tenant, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn regional_delay_does_not_hold_terminal_pages_or_invalid_persisted_jobs() {
        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        for (delay_ms, expected_code) in [(300_000, None), (u64::MAX, Some("invalid_crawl_spec"))] {
            let id = crawl4rs_control::regional_crawl_id();
            let tenant = "regional-delay-fixture";
            let urls = ["https://example.com/leaf".to_owned()];
            let (mut spec, _) = spec_from(&mut CrawlerRunConfig {
                deep: Some(DeepCrawlConfig::default()),
                ..Default::default()
            });
            // The separate delay field is how previously admitted specs persist it.
            spec.delay_ms = delay_ms;
            service
                .jobs
                .insert(&CrawlHeader {
                    id: id.clone(),
                    tenant: tenant.into(),
                    status: "running".into(),
                    idempotency_key: None,
                    webhook_url: None,
                    payload_json: serde_json::to_string(&spec).unwrap(),
                    created_at: 0,
                    webhook_result: None,
                })
                .await
                .unwrap();
            service.jobs.set_page_limit(&id, 1).await.unwrap();
            assert_eq!(service.jobs.reserve(&id, &urls).await.unwrap(), urls);
            let item = service
                .seed_items(&id, tenant, &urls, "http", spec.max_depth)
                .remove(0);

            tokio::time::timeout(Duration::from_secs(5), service.run_frontier_item(&item))
                .await
                .expect("terminal delivery should settle without waiting for discovery")
                .unwrap();

            let pages = service.pages(&id, 0, 2).await.unwrap();
            assert_eq!(pages.len(), 1);
            let page = &pages[0].body;
            assert_eq!(page["failure"]["code"].as_str(), expected_code);
            assert_eq!(
                page["card"]["success"].as_bool(),
                Some(expected_code.is_none())
            );
            assert!(service.jobs.item_finished(&id, &item.id).await.unwrap());
            assert_eq!(service.jobs.get(&id).await.unwrap().unwrap().status, "done");
        }
    }

    #[tokio::test]
    async fn approved_source_admission_rejects_an_unreviewed_webhook_before_persisting() {
        let mut service = object_service(Arc::new(DelayedBlobs::default())).await;
        service.approved_policy_fingerprint = Some("a".repeat(64));
        let tenant = "approved-webhook-fixture";
        let error = service
            .admit_diagnosed(
                tenant,
                vec!["https://publisher.invalid/feed.json".into()],
                CrawlerRunConfig::default(),
                Some("webhook-test".into()),
                Some("https://recipient.invalid/hook?token=fixture-only".into()),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, FailureCode::PolicyDenied);
        assert_eq!(
            error.message,
            "approved-source crawls do not accept webhook destinations"
        );
        assert!(
            service
                .jobs
                .list_for_tenant(tenant, 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            service
                .jobs
                .find_idempotency(tenant, "webhook-test")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn approved_source_queue_omits_unused_request_text() {
        let url = "https://93.184.215.14/approved";
        let blocked = "https://93.184.215.14/blocked";
        let entry = json!({
            "review": "fixture", "purpose": "ai_input", "fields": {"count": "number"}
        });
        let manifest = json!({(url): entry, (blocked): entry});
        let mut pipeline = crate::tests::pipeline();
        pipeline.approved_sources = Some(Arc::new(
            crawl4rs_core::ApprovedSources::from_json(&manifest.to_string()).unwrap(),
        ));
        let service = CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline)),
            Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await),
            Arc::new(DelayedBlobs::default()),
            Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
            WorkerRole::Http,
            None,
        );
        let cfg = CrawlerRunConfig {
            content_purpose: crawl4rs_core::ContentPurpose::AiInput,
            fetch_mode: FetchMode::Http,
            saving_mode: crawl4rs_core::SavingMode::Immediate,
            host_rps: Some(0.25),
            page_timeout_ms: 1_234,
            session_id: Some("omit-fixture-session".into()),
            site_policies: vec![crawl4rs_core::SitePolicy {
                url_prefix: blocked.into(),
                terms_url: Some("https://93.184.215.14/terms?ref=omit-fixture-terms".into()),
                review: "omit-fixture-site-review".into(),
                prohibited: true,
            }],
            question: Some("omit-fixture-question".into()),
            bm25_query: Some("omit-fixture-query".into()),
            css_selector: Some("#omit-fixture-selector".into()),
            target_elements: vec!["#omit-fixture-target".into()],
            excluded_selector: Some("#omit-fixture-excluded".into()),
            excluded_tags: vec!["omit-fixture-tag".into()],
            attributes: vec![crawl4rs_core::AttributeSelector {
                selector: "#omit-fixture-attribute".into(),
                attribute: "id".into(),
            }],
            extraction: serde_json::from_value(
                json!({"llm": {"instruction": "omit-fixture-instruction"}}),
            )
            .unwrap(),
            change: Some(ChangeTracking {
                tag: Some("omit-fixture-change".into()),
                ..Default::default()
            }),
            configs: vec![CrawlerRunConfig {
                bm25_query: Some("omit-fixture-nested".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let error = service
            .admit_diagnosed(
                "approved-queue-fixture",
                vec![url.into()],
                CrawlerRunConfig {
                    c4a_script: Some("omit-fixture-script".into()),
                    ..cfg.clone()
                },
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, FailureCode::InvalidOptions);
        assert!(
            service
                .jobs
                .list_for_tenant("approved-queue-fixture", 1)
                .await
                .unwrap()
                .is_empty()
        );
        let AdmitOutcome::Created { crawl_id } = service
            .admit_diagnosed("approved-queue-fixture", vec![url.into()], cfg, None, None)
            .await
            .unwrap()
        else {
            panic!("expected a new crawl")
        };
        let persisted = service
            .jobs
            .get(&crawl_id)
            .await
            .unwrap()
            .unwrap()
            .payload_json;
        assert!(!persisted.contains("omit-fixture"));
        let spec: CrawlSpec = serde_json::from_str(&persisted).unwrap();
        assert_eq!(
            spec.config.content_purpose,
            crawl4rs_core::ContentPurpose::AiInput
        );
        assert_eq!(
            spec.config.saving_mode,
            crawl4rs_core::SavingMode::Immediate
        );
        assert_eq!(spec.config.host_rps, Some(0.25));
        assert_eq!(spec.config.page_timeout_ms, 1_234);
        assert!(spec.config.session_id.is_none());
        assert_eq!(spec.config.cache_scope, "public");
        assert_eq!(spec.config.site_policies.len(), 1);
        let site = &spec.config.site_policies[0];
        assert_eq!(site.url_prefix, blocked);
        assert!(site.prohibited);
        let result = service.crawler.pipeline().arun(blocked, &spec.config).await;
        assert!(!result.success);
        assert_eq!(
            result.error_message,
            "site policy prohibits automated collection"
        );
    }

    #[tokio::test]
    async fn approved_source_pool_blocks_compatibility_exports() {
        let blobs = Arc::new(DelayedBlobs::default());
        let mut service = object_service(blobs.clone()).await;
        let fingerprint = "a".repeat(64);
        service.approved_policy_fingerprint = Some(fingerprint.clone());
        let url = "https://publisher.invalid/feed.json";
        for adaptive in [None, Some(crawl4rs_core::AdaptiveConfig::default())] {
            let cfg = CrawlerRunConfig {
                adaptive,
                ..Default::default()
            };
            assert_eq!(
                service
                    .legacy_submit(vec![url.into()], cfg)
                    .await
                    .unwrap_err(),
                APPROVED_PAGE_RESULTS_REQUIRED,
            );
        }
        let tenant = "approved-export-fixture";
        assert_eq!(
            service
                .map_links(tenant, url, None, 10, SitemapMode::Skip, false)
                .await
                .unwrap_err(),
            APPROVED_PAGE_RESULTS_REQUIRED,
        );

        let id = crawl4rs_control::regional_crawl_id();
        let (mut spec, _) = spec_from(&mut CrawlerRunConfig::default());
        spec.approved_policy_fingerprint = Some(fingerprint);
        spec.operation = Some(CrawlOperation::PolicyBound {
            operation: Some(Box::new(CrawlOperation::Legacy)),
        });
        service
            .jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: tenant.into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: serde_json::to_string(&spec).unwrap(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let item = service
            .seed_items(&id, tenant, &[url.into()], "http", 0)
            .remove(0);
        service.run_frontier_item(&item).await.unwrap();
        let page = service.pages(&id, 0, 1).await.unwrap().remove(0);
        assert_eq!(page.body["failure"]["code"], "policy_denied");
        assert!(page.body["artifacts"].as_array().unwrap().is_empty());
        assert!(service.legacy_job(&id).await.unwrap().is_none());
        assert!(
            service
                .legacy_next(&id, 0, LEGACY_OUTPUT_BYTES)
                .await
                .unwrap()
                .is_none()
        );
        assert!(blobs.objects.lock().unwrap().is_empty());
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn approved_source_page_stays_out_of_public_departure_board() {
        let public = object_service(Arc::new(DelayedBlobs::default())).await;
        let mut approved = public.clone();
        approved.approved_policy_fingerprint = Some("a".repeat(64));
        let inputs = [
            (&approved, "https://publisher.example/approved-source"),
            (&public, "https://public.example/general-crawl"),
        ];
        let mut public_id = String::new();
        for (service, url) in inputs {
            let id = crawl4rs_control::regional_crawl_id();
            if service.approved_policy_fingerprint.is_none() {
                public_id.clone_from(&id);
            }
            let tenant = "departure-privacy-fixture";
            service
                .jobs
                .insert(&CrawlHeader {
                    id: id.clone(),
                    tenant: tenant.into(),
                    status: "running".into(),
                    idempotency_key: None,
                    webhook_url: None,
                    payload_json: "{}".into(),
                    created_at: 0,
                    webhook_result: None,
                })
                .await
                .unwrap();
            let mut result = CrawlResult::failure(url, "");
            result.success = true;
            let document = PageDocument::from_result(&result, vec![]);
            assert!(
                service
                    .persist_page(&id, tenant, None, document, None)
                    .await
                    .unwrap()
            );
            assert_eq!(service.jobs.list_pages(&id, 0, 2).await.unwrap().len(), 1);
        }
        let snapshot = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let snapshot = public.board.public_json();
                if snapshot["entries"]
                    .as_array()
                    .is_some_and(|entries| !entries.is_empty())
                {
                    break snapshot;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let entries = snapshot["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["url"], inputs[1].1);
        assert_eq!(entries[0]["crawl_id"], public_id);
    }

    #[tokio::test]
    async fn result_reads_are_scoped_to_the_active_source_policy() {
        let blobs = Arc::new(DelayedBlobs::default());
        let general = object_service(blobs.clone()).await;
        let mut approved = general.clone();
        approved.approved_policy_fingerprint = Some("a".repeat(64));
        let mut rotated = approved.clone();
        rotated.approved_policy_fingerprint = Some("b".repeat(64));
        let general_id = crawl4rs_control::regional_crawl_id();
        let approved_id = crawl4rs_control::regional_crawl_id();
        let tenant = "result-isolation-fixture";
        let private_payload = json!({
            "approved_policy_fingerprint": "a".repeat(64),
            "operation": {"PolicyBound": {"operation": null}}
        });
        for (id, payload) in [(&general_id, json!({})), (&approved_id, private_payload)] {
            general
                .jobs
                .insert(&CrawlHeader {
                    id: id.clone(),
                    tenant: tenant.into(),
                    status: "done".into(),
                    idempotency_key: None,
                    webhook_url: None,
                    payload_json: payload.to_string(),
                    created_at: 0,
                    webhook_result: None,
                })
                .await
                .unwrap();
            general
                .jobs
                .append_page(id, &json!({"extracted": {"count": 7}}))
                .await
                .unwrap();
            if id == &approved_id {
                general
                    .jobs
                    .append_event(
                        id,
                        "request_authorizing",
                        &json!({"request_id":"audit-fixture"}),
                    )
                    .await
                    .unwrap();
                general
                    .jobs
                    .append_event(
                        id,
                        "request_authorized",
                        &json!({"signature":"private-fixture"}),
                    )
                    .await
                    .unwrap();
            }
            general
                .jobs
                .append_event(id, "page", &json!({"seq": 1}))
                .await
                .unwrap();
        }
        for (pool, visible, foreign) in [
            (&approved, &approved_id, &general_id),
            (&general, &general_id, &approved_id),
        ] {
            assert!(pool.header(visible).await.unwrap().is_some());
            assert_eq!(pool.list(tenant, 1).await.unwrap()[0].id, *visible);
            assert_eq!(
                pool.pages(visible, 0, 1).await.unwrap()[0].body["extracted"]["count"],
                7
            );
            let events = pool.events_after(visible, 0).await.unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].kind, "page");
            assert!(
                pool.events_after(visible, events[0].seq)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(pool.header(foreign).await.unwrap().is_none());
            assert!(pool.progress(foreign).await.unwrap().is_none());
            assert!(pool.pages(foreign, 0, 1).await.unwrap().is_empty());
            assert!(pool.events_after(foreign, 0).await.unwrap().is_empty());
            assert!(!pool.cancel(foreign).await.unwrap());
        }
        assert_eq!(
            general
                .jobs
                .events_after(&approved_id, 0)
                .await
                .unwrap()
                .len(),
            3
        );

        assert!(rotated.list(tenant, 50).await.unwrap().is_empty());
        for id in [&approved_id, &general_id] {
            assert!(rotated.header(id).await.unwrap().is_none());
            assert!(rotated.progress(id).await.unwrap().is_none());
            assert!(rotated.pages(id, 0, 1).await.unwrap().is_empty());
            assert!(rotated.events_after(id, 0).await.unwrap().is_empty());
            assert!(rotated.legacy_job(id).await.unwrap().is_none());
            assert!(!rotated.cancel(id).await.unwrap());
        }

        blobs
            .put("general-old-artifact", b"old full body")
            .await
            .unwrap();
        assert_eq!(
            general
                .artifact("general-old-artifact")
                .await
                .unwrap()
                .unwrap(),
            b"old full body"
        );
        assert!(
            approved
                .artifact("general-old-artifact")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn queued_policy_binding_is_checked_before_operation_execution() {
        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        let id = crawl4rs_control::regional_crawl_id();
        let tenant = "policy-binding-fixture";
        let (mut spec, _) = spec_from(&mut CrawlerRunConfig::default());
        spec.approved_policy_fingerprint = Some("a".repeat(64));
        spec.operation = Some(CrawlOperation::PolicyBound {
            operation: Some(Box::new(CrawlOperation::Legacy)),
        });
        assert!(matches!(spec.operation(), Ok(Some(CrawlOperation::Legacy))));
        #[derive(Deserialize)]
        enum OldOperation {
            Legacy,
        }
        let mut wire = serde_json::to_value(&spec).unwrap();
        let old_reader = serde_json::from_value::<Option<OldOperation>>(wire["operation"].take());
        assert!(old_reader.is_err());
        service
            .jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: tenant.into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: serde_json::to_string(&spec).unwrap(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let mut item = service
            .seed_items(
                &id,
                tenant,
                &["https://example.test/approved".to_owned()],
                "http",
                0,
            )
            .remove(0);
        let error = service.run_frontier_item(&item).await.unwrap_err();
        assert_eq!(error, "approved source policy binding mismatch");
        item.redelivered = MAX_REDELIVERIES + 1;
        let error = service.run_frontier_item(&item).await.unwrap_err();
        assert_eq!(error, "approved source policy binding mismatch");
        assert!(service.jobs.list_pages(&id, 0, 1).await.unwrap().is_empty());
        assert!(!service.jobs.item_finished(&id, &item.id).await.unwrap());

        let mut previous_pool = service.clone();
        previous_pool.approved_policy_fingerprint = Some("a".repeat(64));
        assert!(previous_pool.cancel(&id).await.unwrap());
        service.run_frontier_item(&item).await.unwrap();
        assert!(service.jobs.item_finished(&id, &item.id).await.unwrap());
        assert_eq!(
            service.jobs.get(&id).await.unwrap().unwrap().status,
            "cancelled"
        );
        assert!(service.jobs.list_pages(&id, 0, 1).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn tenant_purge_retains_object_references_until_delete_succeeds() {
        let blobs = Arc::new(DelayedBlobs {
            fail_first_delete: true,
            ..Default::default()
        });
        let service = object_service(blobs.clone()).await;
        let id = crawl4rs_control::regional_crawl_id();
        let tenant = "tenant-purge-fixture";
        service
            .jobs
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: tenant.into(),
                status: "done".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "{}".into(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let bytes = b"test artifact";
        let key = artifact_key(tenant, bytes);
        let url = "https://publisher.invalid/feed";
        let default_snapshot = change_key(tenant, url, "");
        let tagged_snapshot = change_key(tenant, url, "daily");
        let unrelated = change_key(tenant, url, "unregistered");
        blobs.put(&key, bytes).await.unwrap();
        for snapshot in [&default_snapshot, &tagged_snapshot, &unrelated] {
            blobs.put(snapshot, b"fixture snapshot").await.unwrap();
        }
        service
            .jobs
            .append_page(
                &id,
                &json!({
                    "artifacts": [{"key": key}],
                    "card": {"url": url, "final_url": "https://publisher.invalid/redirected"},
                    "change": {"tag": null, "changed": true},
                }),
            )
            .await
            .unwrap();
        service
            .jobs
            .append_page(
                &id,
                &json!({
                    "card": {"url": url}, "change": {"tag": "daily", "changed": false},
                }),
            )
            .await
            .unwrap();

        assert_eq!(
            service.purge_tenant(tenant).await.unwrap_err(),
            "could not delete tenant crawl change snapshot"
        );
        assert!(
            service
                .jobs
                .list_pages(&id, 0, 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            service
                .jobs
                .list_pages_for_purge(&id, 0, 10)
                .await
                .unwrap()
                .len(),
            2
        );
        assert!(
            service
                .jobs
                .append_event(&id, "preview", &json!({}))
                .await
                .is_err()
        );
        service.jobs.set_status(&id, "running").await.unwrap();
        assert_eq!(
            service.header(&id).await.unwrap().unwrap().status,
            "purging"
        );
        assert!(blobs.get(&key).await.unwrap().is_some());
        service.purge_tenant(tenant).await.unwrap();
        assert!(service.header(&id).await.unwrap().is_none());
        assert!(blobs.get(&key).await.unwrap().is_none());
        assert!(blobs.get(&default_snapshot).await.unwrap().is_none());
        assert!(blobs.get(&tagged_snapshot).await.unwrap().is_none());
        assert!(blobs.get(&unrelated).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn body_write_failure_logs_correlation_without_private_details() {
        use std::io::{self, Write};
        use tracing::instrument::WithSubscriber;

        #[derive(Clone, Default)]
        struct Logs(Arc<Mutex<Vec<u8>>>);
        impl Write for Logs {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().write(data)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let service = object_service(Arc::new(DelayedBlobs {
            fail: true,
            ..Default::default()
        }))
        .await;
        let id = crawl4rs_control::regional_crawl_id();
        let mut document = PageDocument::from_result(
            &CrawlResult::failure(
                "https://example.com/?token=private",
                "private transport error",
            ),
            vec![],
        );
        document.markdown = "fail".into();
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let result = service
            .persist_page(&id, "private-tenant", None, document, None)
            .with_subscriber(subscriber)
            .await;

        assert!(result.unwrap_err().contains("injected object failure"));
        let bytes = logs.0.lock().unwrap();
        let output = std::str::from_utf8(&bytes).unwrap();
        assert!(output.contains(&format!("crawl_id={id}")));
        assert!(output.contains("body_write_failed"));
        assert!(output.contains("artifact_write_failed"));
        assert!(!output.contains("page_published"));
        assert!(!output.contains("private"));
        assert!(!output.contains("injected object failure"));
    }

    #[tokio::test]
    async fn page_bodies_upload_and_hydrate_in_one_object_round_trip_each() {
        let blobs = Arc::new(DelayedBlobs::default());
        let service = object_service(blobs.clone()).await;
        tokio::time::pause();
        let mut document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        document.markdown = "markdown body".into();
        document.html = "cleaned body".into();
        document.raw_html = "raw body".into();
        let expected = serde_json::to_value(&document).unwrap();
        let started = tokio::time::Instant::now();
        service
            .offload_page_bodies("tenant", &mut document)
            .await
            .unwrap();
        assert!(
            (Duration::from_millis(100)..=Duration::from_millis(101)).contains(&started.elapsed())
        );
        assert_eq!(blobs.completed.load(Ordering::Relaxed), 3);
        assert!(
            !document.markdown.is_empty()
                && document.html.is_empty()
                && document.raw_html.is_empty()
        );
        let mut body = serde_json::to_value(document).unwrap();
        let started = tokio::time::Instant::now();
        service.hydrate_page_body(&mut body, true).await;
        assert!(
            (Duration::from_millis(100)..=Duration::from_millis(101)).contains(&started.elapsed())
        );
        for field in ["markdown", "html", "raw_html"] {
            assert_eq!(body[field], expected[field]);
        }
        let mut markdown_only = body.clone();
        for field in ["markdown", "html", "raw_html"] {
            markdown_only[field] = json!("");
        }
        let reads = blobs.reads.load(Ordering::Relaxed);
        service.hydrate_page_body(&mut markdown_only, false).await;
        assert_eq!(blobs.reads.load(Ordering::Relaxed) - reads, 1);
        assert_eq!(markdown_only["markdown"], expected["markdown"]);
        assert_eq!(markdown_only["html"], "");
        assert_eq!(markdown_only["raw_html"], "");
        // Existing inline fields must not be replaced by an object read.
        body["markdown"] = json!("inline");
        service.hydrate_page_body(&mut body, true).await;
        assert_eq!(body["markdown"], "inline");
    }

    #[tokio::test]
    async fn queued_publication_preserves_one_reference_per_body() {
        let blobs = Arc::new(DelayedBlobs::default());
        let service = object_service(blobs.clone()).await;
        let id = crawl4rs_control::regional_crawl_id();
        service.jobs.insert(&CrawlHeader {
            id: id.clone(),
            tenant: "tenant".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        }).await.unwrap();
        let url = "https://example.com/";
        let item = service.seed_items(&id, "tenant", &[url.to_owned()], "http", 0).remove(0);
        let mut result = CrawlResult::failure(url, "fixture");
        result.include_raw_html = true;
        result.html = "raw body".into();
        result.cleaned_html = "clean body".into();
        result.markdown.raw = "markdown body".into();

        service.record_page(&item, false, false, &result).await.unwrap();

        let published = service.wait_page(&id, Duration::from_secs(1), true).await.unwrap();
        let kinds: Vec<_> = published.artifacts.iter().map(|artifact| artifact.kind.as_str()).collect();
        assert_eq!(kinds, ["html", "markdown", "cleaned"]);
        assert_eq!(blobs.completed.load(Ordering::Relaxed), 3);
        assert_eq!(published.raw_html, result.html);
        assert_eq!(published.html, result.cleaned_html);
        assert_eq!(published.markdown, result.markdown.raw);
    }

    #[tokio::test]
    async fn synchronous_result_timeout_keeps_the_id_for_a_later_committed_page() {
        let service = object_service(Arc::new(DelayedBlobs::default())).await;
        let id = crawl4rs_control::regional_crawl_id();
        let header = CrawlHeader {
            id: id.clone(),
            tenant: "tenant".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        };
        service.jobs.insert(&header).await.unwrap();
        let error = service
            .wait_page(&id, Duration::ZERO, false)
            .await
            .unwrap_err();
        assert_eq!(error.crawl_id.as_deref(), Some(id.as_str()));
        assert_eq!(error.code, FailureCode::ResultTimeout);

        let document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        assert!(
            service
                .persist_page(&id, "tenant", None, document, None)
                .await
                .unwrap()
        );
        let page = service
            .wait_page(&id, Duration::from_secs(5), false)
            .await
            .unwrap();
        assert_eq!(page.request_id.as_deref(), Some(id.as_str()));
        assert_eq!(service.pages(&id, 0, 10).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn synchronous_result_read_recovers_from_a_temporary_missing_body() {
        let blobs = Arc::new(DelayedBlobs {
            fail_first_read: true,
            ..Default::default()
        });
        let service = object_service(blobs.clone()).await;
        let header = crawl4rs_control::CrawlHeader {
            id: "read-retry-fixture".into(),
            tenant: "tenant".into(),
            status: "done".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        };
        service.jobs.insert(&header).await.unwrap();
        let document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        let mut body = serde_json::to_value(document).unwrap();
        body["artifacts"] = json!([{
            "kind": "markdown", "key": "markdown-object", "bytes": 13
        }]);
        blobs
            .objects
            .lock()
            .unwrap()
            .insert("markdown-object".into(), b"full markdown".to_vec());
        service.jobs.append_page(&header.id, &body).await.unwrap();

        let page = service
            .wait_page(&header.id, Duration::from_secs(5), false)
            .await
            .unwrap();
        assert_eq!(page.markdown, "full markdown");
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn page_read_requires_full_markdown_and_can_omit_html_objects() {
        let blobs = Arc::new(DelayedBlobs::default());
        let service = object_service(blobs.clone()).await;
        tokio::time::pause();
        let header = crawl4rs_control::CrawlHeader {
            id: "read-fixture".into(),
            tenant: "tenant".into(),
            status: "done".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        };
        service.jobs.insert(&header).await.unwrap();
        blobs
            .objects
            .lock()
            .unwrap()
            .insert("markdown-object".into(), b"full markdown".to_vec());
        blobs
            .objects
            .lock()
            .unwrap()
            .insert("html-object".into(), b"raw html".to_vec());
        service
            .jobs
            .append_page(
                &header.id,
                &json!({
                    "card":{"success":true,"markdown":"truncated"}, "markdown":"",
                    "artifacts":[{"kind":"markdown","key":"markdown-object","bytes":13},
                                 {"kind":"html","key":"html-object","bytes":8}]
                }),
            )
            .await
            .unwrap();
        let pages = service.page_bodies(&header.id, 0, 1, false).await.unwrap();
        assert_eq!(pages[0].body["markdown"], "full markdown");
        assert!(pages[0].body.get("raw_html").is_none());
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 1);
        let pages = service.pages(&header.id, 0, 1).await.unwrap();
        assert_eq!(pages[0].body["raw_html"], "raw html");
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 3);
        blobs.objects.lock().unwrap().remove("markdown-object");
        assert!(service.page_bodies(&header.id, 0, 1, false).await.is_err());
    }

    #[tokio::test]
    async fn failed_parallel_upload_drains_writes_and_does_not_clear_bodies() {
        let blobs = Arc::new(DelayedBlobs {
            fail: true,
            ..Default::default()
        });
        let service = object_service(blobs.clone()).await;
        tokio::time::pause();
        let mut document = PageDocument::from_result(
            &CrawlResult::failure("https://example.com/", "fixture"),
            vec![],
        );
        document.markdown = "fail".into();
        document.html = "cleaned".into();
        document.raw_html = "raw".into();
        assert!(
            service
                .offload_page_bodies("tenant", &mut document)
                .await
                .is_err()
        );
        assert_eq!(blobs.completed.load(Ordering::Relaxed), 3);
        assert_eq!(document.markdown, "fail");
        assert_eq!(document.html, "cleaned");
        assert_eq!(document.raw_html, "raw");
        assert!(document.artifacts.is_empty());
    }

    #[tokio::test]
    async fn verified_complete_card_avoids_object_read_but_truncated_card_does_not() {
        let blobs = Arc::new(DelayedBlobs::default());
        let service = object_service(blobs.clone()).await;
        let text = "完整正文 · complete body";
        let refs = service
            .store_artifact_set("tenant", vec![("markdown", text.as_bytes())])
            .await
            .unwrap();
        let mut body = json!({"markdown": "", "card": {"markdown": text}, "artifacts": refs});
        service.hydrate_page_body(&mut body, false).await;
        assert_eq!(body["markdown"], text);
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 0);

        // Truncation adds a three-byte ellipsis: a preview can have exactly
        // the original byte length. Length alone must never authorize reuse.
        let full = "x".repeat(crawl4rs_core::CARD_MARKDOWN_CHARS + 3);
        let preview = format!("{}…", "x".repeat(crawl4rs_core::CARD_MARKDOWN_CHARS));
        assert_eq!(full.len(), preview.len());
        let refs = service
            .store_artifact_set("tenant", vec![("markdown", full.as_bytes())])
            .await
            .unwrap();
        let mut body = json!({"markdown": "", "card": {"markdown": preview}, "artifacts": refs});
        service.hydrate_page_body(&mut body, false).await;
        assert_eq!(body["markdown"], full);
        assert_eq!(blobs.reads.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn scrape_cannot_expand_even_with_traversal_options() {
        let mut cfg = CrawlerRunConfig {
            deep: Some(Default::default()),
            adaptive: Some(Default::default()),
            include_links: true,
            ..Default::default()
        };
        single_page_config(&mut cfg);
        assert!(cfg.deep.is_none());
        assert!(cfg.adaptive.is_none());
        assert!(cfg.include_links, "links are still valid scrape output");
        let (spec, limit) = spec_from(&mut cfg);
        assert_eq!(limit, 0);
        assert!(spec.batch);
        assert!(matches!(spec.sitemap, SitemapMode::Skip));
        assert!(!spec.follows_links(0));
        assert_eq!(crawl_page_cap(&["a".into(), "b".into()], &cfg).unwrap(), 2);
    }

    #[test]
    fn legacy_nonrecursive_jobs_do_not_seed_sitemaps() {
        let (spec, _) = spec_from(&mut CrawlerRunConfig::default());
        assert!(matches!(spec.sitemap, SitemapMode::Skip));
        let mut cfg = CrawlerRunConfig {
            deep: Some(Default::default()),
            ..Default::default()
        };
        let (spec, limit) = spec_from(&mut cfg);
        assert!(matches!(spec.sitemap, SitemapMode::Include));
        assert_eq!(limit, 50);
        assert_eq!(spec.max_depth, 1);
    }

    #[test]
    fn a_crawl_expires_only_past_its_max_age() {
        let day = Duration::from_secs(86_400);
        assert!(!crawl_expired(1_000, 1_000 + 86_400, day));
        assert!(crawl_expired(1_000, 1_000 + 86_401, day));
        assert!(
            !crawl_expired(1_000, i64::MAX, Duration::ZERO),
            "zero turns the limit off"
        );
        assert!(
            !crawl_expired(0, i64::MAX, day),
            "no creation time never expires"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fenced_write_retries_transient_failures_with_bounded_backoff() {
        let start = tokio::time::Instant::now();
        let mut replies = [
            Err(ControlError::TiKvRetryableConflict),
            Err(ControlError::TiKvCommitUnknown),
            Ok(7),
        ]
        .into_iter();
        let value = retry_fenced_write("publish page", || {
            std::future::ready(replies.next().unwrap())
        })
        .await;
        assert_eq!(value, Ok(7));
        assert_eq!(start.elapsed(), Duration::from_millis(150));

        let start = tokio::time::Instant::now();
        let mut calls = 0;
        let failed: Result<(), String> = retry_fenced_write("finish stopped delivery", || {
            calls += 1;
            let category = if calls == STORE_ATTEMPTS {
                "tikv_transport_error"
            } else {
                "tikv_txn_not_found"
            };
            std::future::ready(Err(ControlError::TiKvFailure(category)))
        })
        .await;
        assert_eq!(calls, STORE_ATTEMPTS);
        assert_eq!(start.elapsed(), Duration::from_millis(750));
        assert_eq!(
            failed.unwrap_err(),
            "finish stopped delivery: TiKV operation failed (tikv_transport_error)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fenced_write_stops_on_rejection_even_after_an_unknown_commit() {
        let start = tokio::time::Instant::now();
        let mut replies = [
            Err::<(), _>(ControlError::TiKvCommitUnknown),
            Err(ControlError::LeaseSuperseded),
        ]
        .into_iter();
        let result = retry_fenced_write("publish page", || {
            std::future::ready(replies.next().unwrap())
        })
        .await;
        assert_eq!(
            result.unwrap_err(),
            "publish page: execution lease expired or superseded"
        );
        assert_eq!(start.elapsed(), Duration::from_millis(50));

        let start = tokio::time::Instant::now();
        for error in [
            ControlError::LeaseMissing,
            ControlError::msg("crawl is terminal"),
            ControlError::TiKvFailure("tikv_assertion_failed"),
        ] {
            let mut reply = Some(Err::<(), _>(error));
            assert!(
                retry_fenced_write("publish page", || std::future::ready(reply.take().unwrap()))
                    .await
                    .is_err()
            );
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[test]
    fn children_stay_on_the_site_and_inside_the_depth() {
        let mut cfg = CrawlerRunConfig {
            deep: Some(crawl4rs_core::DeepCrawlConfig {
                max_depth: 1,
                max_pages: 10,
                allow_domains: vec![" .EXAMPLE.COM ".into()],
                block_domains: vec![" .ADS.EXAMPLE.COM ".into()],
                ..crawl4rs_core::DeepCrawlConfig::default()
            }),
            ..Default::default()
        };
        let (spec, limit) = spec_from(&mut cfg);
        assert_eq!(limit, 10);
        assert!(cfg.deep.is_none());
        let links = LinkSet {
            internal: vec![
                Link {
                    href: "https://www.example.com/next#x".into(),
                    ..Link::default()
                },
                Link {
                    href: "https://ads.example.com/ad".into(),
                    ..Link::default()
                },
                Link {
                    href: "file:///etc/passwd".into(),
                    ..Link::default()
                },
            ],
            external: vec![Link {
                href: "https://notexample.com/out".into(),
                ..Link::default()
            }],
        };
        assert!(spec.follows_links(0));
        assert!(!spec.follows_links(1));
        let mut extended = spec.clone();
        extended.allow_subdomains = true;
        let exact_host = DiscoveryFilter::new(Arc::new(spec));
        assert!(
            exact_host
                .child_urls("https://example.com/a", &links)
                .is_empty(),
            "subdomains require explicit opt-in"
        );
        let subdomains = DiscoveryFilter::new(Arc::new(extended.clone()));
        assert_eq!(
            subdomains.child_urls("https://example.com/a", &links),
            vec!["https://www.example.com/next".to_string()]
        );
        extended.include_external = true;
        let external = DiscoveryFilter::new(Arc::new(extended));
        assert_eq!(
            external.child_urls("https://example.com/a", &links),
            vec!["https://www.example.com/next".to_string()]
        );
    }

    #[test]
    fn regional_discovery_ignores_queries_without_rewriting_the_fetch_url() {
        let mut cfg = CrawlerRunConfig {
            deep: Some(crawl4rs_core::DeepCrawlConfig {
                ignore_query: true,
                include_paths: vec![r"\?from=[a-z]+$".into()],
                regex_on_full_url: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let (spec, _) = spec_from(&mut cfg);
        let links = [
            "https://example.com/item?from=first#intro",
            "https://example.com/item?from=second",
            "https://example.com/other?from=third",
            "https://example.com/ignored?ref=unknown",
        ];
        assert_eq!(
            DiscoveryFilter::new(Arc::new(spec)).urls("https://example.com/", links),
            [
                "https://example.com/item?from=first",
                "https://example.com/other?from=third"
            ]
        );
    }
}
