//! Worker HTTP. The public entry is the separate crawl4rs-gateway repository.

use crate::service::{
    AdmitOutcome, BoundedOutput, CrawlService, FetchOutcome, LEGACY_OUTPUT_BYTES, response_bytes,
};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRef, Path, Query, State};
use axum::http::{HeaderValue, Request, StatusCode, header::CACHE_CONTROL};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use crawl4rs_control::CrawlSummary;
use crawl4rs_core::{CrawlResult, LlmClient};
use crawl4rs_fetch_uring::{RingStreamConnection, RingStreamIngress, STREAM_INGRESS_CONNECTIONS};
use crawl4rs_wire::{
    AdmitOutcome as WireAdmit, AdmitRequest, CrawlView, EventPoll, LegacyJob, LegacyJobCreated,
    LegacyJobRequest, LlmRequest, LlmResponse, MAX_EVENT_POLL_RESPONSE_BYTES,
    MAX_LEGACY_JSON_RESPONSE_BYTES, MAX_PAGE_LIST_RESPONSE_BYTES, MapRequest, MapResponse,
    PageRequest, PageResponse, ParseRequest, ParseResponse, PreviewRequest, RunRequest,
};
use futures_util::stream::unfold;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;

async fn json_response<T: Serialize + Send + 'static>(value: T) -> Response {
    crawl4rs_core::run_cpu(move || Json(value).into_response()).await
}

async fn bounded_json_response<T: Serialize + Send + 'static>(value: T, limit: usize) -> Response {
    crawl4rs_core::run_cpu(move || {
        let mut output = BoundedOutput::new(limit);
        match serde_json::to_writer(&mut output, &value) {
            Ok(()) => (
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                output.into_bytes(),
            )
                .into_response(),
            Err(error) if error.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) => (
                StatusCode::BAD_GATEWAY,
                "regional operation exceeds the response size limit",
            )
                .into_response(),
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "worker response encoding failed",
            )
                .into_response(),
        }
    })
    .await
}

#[async_trait]
pub trait TenantUsage: Send + Sync {
    async fn forget(&self, tenant: &str) -> Result<(), String>;
}

#[derive(Clone)]
pub struct WorkerState {
    pub service: Arc<CrawlService>,
    pub llm: Arc<dyn LlmClient>,
    pub token: Option<String>,
    pub audit_read_token: Option<String>,
    pub usage: Option<Arc<dyn TenantUsage>>,
}

pub fn router(state: WorkerState) -> Router {
    router_with_state(Arc::new(state))
}

fn router_with_state(state: Arc<WorkerState>) -> Router {
    let api = Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/internal/io", get(io_report))
        .route("/internal/source-policy", get(source_policy_report))
        .route(
            "/internal/source-policy/admission",
            post(source_admission_preflight),
        )
        .route("/internal/signing", get(signing_key_document))
        .route("/internal/publishers", post(publisher_command))
        .route(
            "/internal/signing/audits/search",
            post(search_request_audits),
        )
        .route("/internal/signing/board", get(signing_board))
        .route("/public/signing/origins", get(public_signing_origins))
        .route("/public/signing/records", get(public_signing_records))
        .route("/public/signing/directory", get(public_signing_directory))
        .route("/public/signing/proof/{id}", get(public_signing_proof))
        .route(
            "/public/signing/lookup",
            post(public_signing_lookup).layer(DefaultBodyLimit::max(256)),
        )
        .route("/internal/pages", post(pages))
        .route("/internal/crawls", get(list_crawls).post(admit))
        .route("/internal/crawl", post(crawl))
        .route("/internal/batch/scrape", post(batch_scrape))
        .route(
            "/internal/trial-robots",
            post(forward_trial_robots).layer(DefaultBodyLimit::max(16 * 1024)),
        )
        .route("/internal/crawls/{id}", get(status))
        .route("/internal/crawls/{id}/pages", get(list_pages))
        .route("/internal/crawls/{id}/wait-page", get(wait_single_page))
        .route(
            "/internal/crawls/{id}/trial-result",
            post(relay_trial_result)
                .layer(DefaultBodyLimit::max(crate::service::TRIAL_RESULT_BYTES)),
        )
        .route(
            "/internal/crawls/{id}/trial-committed",
            post(notify_trial_committed),
        )
        .route("/internal/crawls/{id}/events", get(events))
        .route("/internal/crawls/{id}/cancel", post(cancel))
        .route("/internal/artifacts/{key}", get(artifact))
        .route("/internal/tenant", delete(purge_tenant))
        .route("/internal/legacy/run", post(legacy_run))
        .route("/internal/legacy/stream", post(legacy_stream))
        .route("/internal/legacy/jobs", post(legacy_submit))
        .route("/internal/legacy/jobs/{id}", get(legacy_job))
        .route("/internal/llm", post(llm))
        .route("/internal/map", post(map_links))
        .route("/internal/parse", post(parse_document))
        .route("/internal/preview", post(preview_crawl))
        .layer(from_fn_with_state(Arc::clone(&state), authorize));
    let api = if state.service.approved_source_mode() {
        api.layer(from_fn(no_store_internal))
    } else {
        api
    };
    api.with_state(state)
}

async fn no_store_internal(request: Request<Body>, next: Next) -> Response {
    let internal = request.uri().path().starts_with("/internal/");
    let mut response = next.run(request).await;
    if internal {
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

pub async fn serve(
    addr: &str,
    state: WorkerState,
    shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    let ingress = open_http_ingress(addr)?;
    if let Some(path) = std::env::var_os("OXCRAWL_ADMIT_RPC_SOCKET") {
        let state = Arc::new(state);
        let local =
            crate::local_rpc::serve(std::path::Path::new(&path), state.clone(), shutdown.clone());
        let http = serve_ingress(
            ingress,
            router_with_state(state),
            shutdown,
            Duration::from_secs(15),
        );
        tokio::try_join!(local, http)?;
        Ok(())
    } else {
        serve_ingress(ingress, router(state), shutdown, Duration::from_secs(15)).await
    }
}

#[derive(Clone)]
struct CrawlServiceState(Arc<CrawlService>);
impl FromRef<Arc<WorkerState>> for CrawlServiceState {
    fn from_ref(state: &Arc<WorkerState>) -> Self {
        Self(Arc::clone(&state.service))
    }
}
impl FromRef<Arc<CrawlService>> for CrawlServiceState {
    fn from_ref(service: &Arc<CrawlService>) -> Self {
        Self(Arc::clone(service))
    }
}

/// Fetch replicas expose health, public evidence and authenticated direct execution.
pub async fn serve_health(
    addr: &str,
    service: Arc<CrawlService>,
    shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    serve_ingress(
        open_http_ingress(addr)?,
        fetch_router(service),
        shutdown,
        Duration::from_secs(15),
    )
    .await
}

/// Exercise the worker frontend and the fetch ring together over loopback.
pub async fn probe_worker_ingress(
    engine: &crawl4rs_fetch_uring::UringEngine,
) -> std::io::Result<()> {
    use crawl4rs_core::{FetchRequest, Fetcher};

    let ingress = open_http_ingress("127.0.0.1:0")?;
    let address = ingress.local_addr();
    let (stop, shutdown) = crawl4rs_async::sync::watch::channel(false);
    let app = Router::new().route("/health", get(health));
    let run = serve_ingress(ingress, app, shutdown, Duration::from_secs(2));
    let request = async {
        let response = engine
            .fetch(FetchRequest {
                url: format!("http://{address}/health"),
                follow_redirects: false,
                timeout: Duration::from_secs(2),
                ..Default::default()
            })
            .await;
        let _ = stop.send(true);
        response
    };
    let (served, response) = tokio::join!(run, request);
    served?;
    let response = response.map_err(std::io::Error::other)?;
    if response.status != 200 || response.body.as_slice() != br#"{"status":"ok"}"# {
        return Err(std::io::Error::other(
            "worker ingress probe returned an unexpected response",
        ));
    }
    Ok(())
}

fn open_http_ingress(addr: &str) -> std::io::Result<RingStreamIngress> {
    let address = match addr.strip_prefix("localhost:") {
        Some(port) => port
            .parse()
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .map_err(|_| "invalid worker HTTP ingress localhost port"),
        None => addr
            .parse()
            .map_err(|_| "worker HTTP ingress requires an IP socket address or localhost:port"),
    }
    .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message))?;
    RingStreamIngress::start(address)
}

async fn serve_ingress(
    mut ingress: RingStreamIngress,
    app: Router,
    mut shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
    drain_time: Duration,
) -> std::io::Result<()> {
    use crawl4rs_async::hyper_exec::serve_on_island;
    use hyper_util::{
        rt::{TokioExecutor, TokioIo, TokioTimer},
        server::conn::auto::Builder,
        service::TowerToHyperService,
    };

    // Accept stays on the ring; Hyper's Tokio Io/timer/executor run on the island.
    crawl4rs_async::island::initialize();
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let mut connections = crawl4rs_async::JoinSet::new();
    while !*shutdown.borrow() {
        crawl4rs_async::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "Worker HTTP connection task failed");
                }
            }
            stream = ingress.accept(), if connections.len() < STREAM_INGRESS_CONNECTIONS => {
                let Some(RingStreamConnection { io, mut closed }) = stream else { break };
                let builder = builder.clone();
                let service = TowerToHyperService::new(app.clone());
                let mut signal = shutdown.clone();
                connections.spawn(async move {
                    serve_on_island(async move {
                        let connection =
                            builder.serve_connection_with_upgrades(TokioIo::new(io), service);
                        tokio::pin!(connection);
                        let result = tokio::select! {
                            biased;
                            _ = &mut closed => return,
                            _ = async {
                                if !*signal.borrow() {
                                    let _ = signal.changed().await;
                                }
                            } => {
                                connection.as_mut().graceful_shutdown();
                                tokio::select! {
                                    result = &mut connection => result,
                                    _ = &mut closed => return,
                                }
                            }
                            result = &mut connection => result,
                        };
                        if let Err(error) = result {
                            tracing::trace!(%error, "Worker HTTP connection closed with an error");
                        }
                    })
                    .await;
                });
            }
        }
    }
    ingress.stop_accepting();
    match crawl4rs_async::timeout(drain_time, async {
        while connections.join_next().await.is_some() {}
        ingress.join().await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => {
            ingress.cancel();
            connections.shutdown().await;
            ingress.join().await
        }
    }
}

fn fetch_router(service: Arc<CrawlService>) -> Router {
    use crate::service::direct_page::{DIRECT_OFFER_PATH, DIRECT_PAGE_PATH, MAX_DIRECT_REQUEST};

    Router::new()
        .route("/health", get(health))
        .route("/ready", get(fetch_ready))
        .route("/health/io", get(fetch_io_report))
        .route("/internal/metrics", get(fetch_metrics))
        .route("/internal/trial-wake", post(trial_wake))
        .route(
            DIRECT_OFFER_PATH,
            post(direct_offer).layer(DefaultBodyLimit::max(1024)),
        )
        .route(
            DIRECT_PAGE_PATH,
            post(direct_page).layer(DefaultBodyLimit::max(MAX_DIRECT_REQUEST)),
        )
        .route(
            "/internal/trial-robots",
            post(trial_robots).layer(DefaultBodyLimit::max(16 * 1024)),
        )
        .route("/internal/source-policy", get(source_policy_report))
        .route("/public/signing/origins", get(public_signing_origins))
        .route("/public/signing/records", get(public_signing_records))
        .route("/internal/signing/board", get(fetch_signing_board))
        .route("/public/signing/directory", get(public_signing_directory))
        .route("/public/signing/proof/{id}", get(public_signing_proof))
        .route(
            "/public/signing/lookup",
            post(public_signing_lookup).layer(DefaultBodyLimit::max(256)),
        )
        .with_state(service)
}

async fn direct_offer(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
    Json(offer): Json<crate::service::direct_page::DirectOffer>,
) -> Response {
    if !fetch_token_authorized(&service, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match service.accept_direct_offer(offer).await {
        Ok(true) => StatusCode::ACCEPTED.into_response(),
        Ok(false) => StatusCode::TOO_MANY_REQUESTS.into_response(),
        Err(error) => request_failure_response(error),
    }
}

fn fetch_token_authorized(service: &CrawlService, headers: &axum::http::HeaderMap) -> bool {
    let mut tokens = headers.get_all("x-internal-token").iter();
    tokens
        .next()
        .and_then(|token| token.to_str().ok())
        .is_some_and(|token| tokens.next().is_none() && service.trial_fetch_token_matches(token))
}

async fn direct_page(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !fetch_token_authorized(&service, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(request) = crawl4rs_core::run_cpu(move || {
        serde_json::from_slice::<crate::service::direct_page::DirectPageRequest>(&body)
    })
    .await
    else {
        return (StatusCode::BAD_REQUEST, "invalid direct fetch request").into_response();
    };
    match service.accept_direct_page(request).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => {
            let declined = error.code == crawl4rs_core::FailureCode::AdmissionCapacity;
            let mut response = request_failure_response(error);
            if declined {
                *response.status_mut() = StatusCode::TOO_MANY_REQUESTS;
            }
            response
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TrialRobotsRequest {
    url: String,
    probe_id: uuid::Uuid,
    #[serde(default)]
    browser: bool,
}

async fn forward_trial_robots(
    State(state): State<Arc<WorkerState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<TrialRobotsRequest>,
) -> StatusCode {
    if !trial_token_matches(&state, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    state
        .service
        .forward_trial_robots(&body.url, body.probe_id, body.browser)
        .await;
    StatusCode::NO_CONTENT
}

async fn trial_robots(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<TrialRobotsRequest>,
) -> StatusCode {
    let mut tokens = headers.get_all("x-internal-token").iter();
    if !tokens
        .next()
        .and_then(|token| token.to_str().ok())
        .is_some_and(|token| tokens.next().is_none() && service.trial_fetch_token_matches(token))
    {
        return StatusCode::UNAUTHORIZED;
    }
    if service
        .start_trial_robots(body.url, body.probe_id, body.browser)
        .await
    {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

#[derive(Deserialize)]
struct TrialWakeQuery {
    lane: Option<String>,
    partition: Option<u32>,
}

async fn trial_wake(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
    Query(query): Query<TrialWakeQuery>,
) -> StatusCode {
    let target = query.lane.as_deref().zip(query.partition);
    let mut tokens = headers.get_all("x-internal-token").iter();
    match tokens.next().and_then(|token| token.to_str().ok()) {
        Some(token) if tokens.next().is_none() && service.notify_page_fetcher(token, target) => {
            StatusCode::NO_CONTENT
        }
        _ => StatusCode::UNAUTHORIZED,
    }
}

async fn fetch_io_report(State(service): State<Arc<CrawlService>>) -> Json<serde_json::Value> {
    Json(service.crawler.io_report())
}

async fn fetch_metrics(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
) -> Response {
    if !fetch_token_authorized(&service, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (Some(http), Some(browser)) = (
        service.frontier.partition_pull_metrics("http"),
        service.frontier.partition_pull_metrics("browser"),
    ) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Concurrent scrapes share one bounded TiKV sampling slot per process.
    static QUEUE_AGE_SCRAPE: crawl4rs_async::sync::Semaphore =
        crawl4rs_async::sync::Semaphore::const_new(1);
    let pending_ages = if let Ok(_permit) = QUEUE_AGE_SCRAPE.try_acquire() {
        let frontier = &service.frontier;
        let sample = |lane| async move {
            crawl4rs_async::timeout(Duration::from_secs(1), frontier.oldest_pending_age_ms(lane))
                .await
                .ok()
                .and_then(Result::ok)
                .flatten()
        };
        let (http, browser) = futures_util::future::join(sample("http"), sample("browser")).await;
        [http, browser]
    } else {
        [None, None]
    };
    crawl4rs_core::run_cpu(move || fetch_metrics_response(http, browser, pending_ages, &service))
        .await
}

fn fetch_metrics_response(
    http: crawl4rs_control::PartitionPullMetrics,
    browser: crawl4rs_control::PartitionPullMetrics,
    pending_ages: [Option<u64>; 2],
    service: &CrawlService,
) -> Response {
    let mut body = format!(
        "# HELP oxcrawl_frontier_partition_pulls_total Completed frontier partition pulls.\n\
         # TYPE oxcrawl_frontier_partition_pulls_total counter\n\
         oxcrawl_frontier_partition_pulls_total{{lane=\"http\",outcome=\"success\"}} {}\n\
         oxcrawl_frontier_partition_pulls_total{{lane=\"http\",outcome=\"error\"}} {}\n\
         oxcrawl_frontier_partition_pulls_total{{lane=\"browser\",outcome=\"success\"}} {}\n\
         oxcrawl_frontier_partition_pulls_total{{lane=\"browser\",outcome=\"error\"}} {}\n",
        http.succeeded, http.failed, browser.succeeded, browser.failed,
    );
    body.push_str(
        "# HELP oxcrawl_fetch_active_deliveries Fetch deliveries currently executing.\n\
         # TYPE oxcrawl_fetch_active_deliveries gauge\n\
         # HELP oxcrawl_fetch_lease_renew_failures_total Failed lease renewals, including timeouts and rejections.\n\
         # TYPE oxcrawl_fetch_lease_renew_failures_total counter\n\
         # HELP oxcrawl_fetch_lease_rejections_total Operations rejected for a missing or superseded lease.\n\
         # TYPE oxcrawl_fetch_lease_rejections_total counter\n\
         # HELP oxcrawl_fetch_page_commit_seconds Time to commit a newly created durable page after preparation.\n\
         # TYPE oxcrawl_fetch_page_commit_seconds histogram\n",
    );
    crate::service::metrics::LaneMetrics::render(
        &mut body,
        ["http", "browser"].map(|lane| (lane, service.lane_metrics(lane))),
    );
    use std::fmt::Write;
    body.push_str(
        "# HELP oxcrawl_fetch_delivery_capacity Configured concurrent delivery slots.\n\
         # TYPE oxcrawl_fetch_delivery_capacity gauge\n",
    );
    for lane in ["http", "browser"] {
        let capacity = service.lane_capacity(lane);
        let _ = writeln!(
            body,
            "oxcrawl_fetch_delivery_capacity{{lane=\"{lane}\"}} {capacity}"
        );
    }
    body.push_str(
        "# HELP oxcrawl_frontier_oldest_pending_age_seconds Age of the oldest timestamped queued delivery.\n\
         # TYPE oxcrawl_frontier_oldest_pending_age_seconds gauge\n",
    );
    for (lane, age) in ["http", "browser"].into_iter().zip(pending_ages) {
        if let Some(age) = age {
            let _ = writeln!(
                body,
                "oxcrawl_frontier_oldest_pending_age_seconds{{lane=\"{lane}\"}} {}",
                age as f64 / 1_000.0,
            );
        }
    }
    if let Some(conflicts) = service.frontier.transaction_conflicts() {
        let _ = writeln!(
            body,
            "# HELP oxcrawl_tikv_transaction_conflicts_total Retryable TiKV state transaction conflicts observed by this process.\n\
             # TYPE oxcrawl_tikv_transaction_conflicts_total counter\n\
             oxcrawl_tikv_transaction_conflicts_total {conflicts}"
        );
    }
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

async fn source_policy_report(
    State(state): State<CrawlServiceState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let mut tokens = headers.get_all("x-internal-token").iter();
    let presented = tokens.next().and_then(|value| value.to_str().ok());
    if tokens.next().is_some() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match state.0.source_policy_report(presented) {
        Some(report) => (
            [(axum::http::header::CACHE_CONTROL, "no-store")],
            Json(report),
        )
            .into_response(),
        None => StatusCode::UNAUTHORIZED.into_response(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceAdmissionRequest {
    urls: Vec<String>,
    #[serde(default)]
    content_purpose: crawl4rs_core::ContentPurpose,
}

async fn source_admission_preflight(
    State(state): State<Arc<WorkerState>>,
    Json(request): Json<SourceAdmissionRequest>,
) -> Response {
    if request.urls.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            [("x-oxcrawl-source-preflight", "empty-urls")],
        )
            .into_response();
    }
    if request.urls.len() > crate::service::MAX_CRAWL_PAGES {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let pipeline = state.service.crawler.pipeline();
    if request.urls.iter().any(|url| {
        pipeline
            .validate_approved_source(url, request.content_purpose)
            .is_err()
    }) {
        return StatusCode::FORBIDDEN.into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn ready(State(state): State<Arc<WorkerState>>) -> StatusCode {
    control_ready(&state.service).await
}

async fn fetch_ready(State(service): State<Arc<CrawlService>>) -> StatusCode {
    control_ready(&service).await
}

#[derive(Deserialize)]
struct PublicOriginsQuery {
    #[serde(default)]
    after: String,
    limit: Option<u32>,
}

#[derive(Deserialize)]
struct BoardQuery {
    #[serde(default)]
    archive: String,
    #[serde(default)]
    q: String,
    #[serde(default)]
    after: String,
    limit: Option<u32>,
}
async fn public_signing_origins(
    State(state): State<CrawlServiceState>,
    Query(query): Query<PublicOriginsQuery>,
) -> Response {
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(16))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match state
        .0
        .jobs
        .public_crawl_origins(&query.after, query.limit.unwrap_or(100))
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn archive_query_rejected(raw: &str) -> bool {
    let raw = raw.trim();
    if raw.is_empty() {
        return false;
    }
    if raw.len() > 2048 || (raw.len() == 64 && raw.bytes().all(|byte| byte.is_ascii_hexdigit())) {
        return true;
    }
    if raw.contains('@')
        || raw.contains("://") && !raw.starts_with("http://") && !raw.starts_with("https://")
    {
        return true;
    }
    let host = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
        .unwrap_or(raw)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim_end_matches('/');
    host.is_empty() || (!host.contains('.') && host.parse::<std::net::IpAddr>().is_err())
}

async fn public_signing_records(
    State(state): State<CrawlServiceState>,
    Query(query): Query<BoardQuery>,
) -> Response {
    if matches!(query.archive.as_str(), "1" | "true") {
        static ARCHIVE_SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> =
            std::sync::OnceLock::new();
        let Ok(_archive) = ARCHIVE_SLOTS
            .get_or_init(|| crawl4rs_async::sync::Semaphore::new(8))
            .try_acquire()
        else {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        };
        if archive_query_rejected(&query.q) {
            return (
                StatusCode::BAD_REQUEST,
                "Enter a website, or leave the search empty to list recent crawls",
            )
                .into_response();
        }
        return match state
            .0
            .jobs
            .public_recent_archive(&query.q, &query.after, query.limit.unwrap_or(24))
            .await
        {
            Ok(page) => (
                [(axum::http::header::CACHE_CONTROL, "public, max-age=1")],
                Json(page),
            )
                .into_response(),
            Err(err) if err.to_string().contains("invalid public crawl query") => (
                StatusCode::BAD_REQUEST,
                "Enter a website, or leave the search empty to list recent crawls",
            )
                .into_response(),
            Err(err)
                if err
                    .to_string()
                    .contains("invalid public crawl record cursor") =>
            {
                StatusCode::BAD_REQUEST.into_response()
            }
            Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        };
    }
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(16))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    departure_board(&state.0, false).await
}

async fn departure_board(service: &CrawlService, signed: bool) -> Response {
    let cache = if signed {
        "private, no-store"
    } else {
        "public, max-age=1"
    };
    if service.frontier.is_distributed() {
        let shared = crawl4rs_async::timeout(
            Duration::from_secs(2),
            service.jobs.recent_departure_board(signed),
        )
        .await;
        match shared {
            Ok(Ok(board))
                if signed
                    || board["entries"]
                        .as_array()
                        .is_some_and(|entries| !entries.is_empty()) =>
            {
                return ([(CACHE_CONTROL, cache)], Json(board)).into_response();
            }
            _ if signed => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            _ => {}
        }
        let archive = crawl4rs_async::timeout(
            Duration::from_secs(2),
            service.jobs.public_recent_archive("", "", 32),
        )
        .await;
        if let Ok(Ok(archive)) = archive
            && let Some(board) = crate::departure_board::archived_board(archive)
        {
            return ([(CACHE_CONTROL, cache)], Json(board)).into_response();
        }
    }
    let board = if signed {
        service.board.signed_json()
    } else {
        service.board.public_json()
    };
    ([(axum::http::header::CACHE_CONTROL, cache)], Json(board)).into_response()
}

async fn fetch_signing_board(
    State(service): State<Arc<CrawlService>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let presented = headers
        .get("x-internal-token")
        .and_then(|value| value.to_str().ok());
    if !service.board_token_matches(presented) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    departure_board(&service, true).await
}

async fn signing_board(State(state): State<Arc<WorkerState>>) -> Response {
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(8))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    departure_board(&state.service, true).await
}

#[derive(Deserialize)]
struct AuditSearch {
    url: String,
    from: u64,
    to: u64,
    #[serde(default)]
    after: String,
}
async fn search_request_audits(
    State(state): State<Arc<WorkerState>>,
    Json(query): Json<AuditSearch>,
) -> Response {
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(4))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match crawl4rs_async::timeout(
        Duration::from_secs(10),
        state
            .service
            .search_request_audits(query.url, query.from, query.to, query.after),
    )
    .await
    {
        Ok(Ok(result)) => ([(CACHE_CONTROL, "no-store")], Json(result)).into_response(),
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicSigningLookup {
    digest: String,
}

async fn public_signing_lookup(
    State(state): State<CrawlServiceState>,
    Json(query): Json<PublicSigningLookup>,
) -> Response {
    if query.digest.len() != 64
        || !query
            .digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(8))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let result = match crawl4rs_async::timeout(
        Duration::from_secs(2),
        state.0.jobs.public_signing_record(&query.digest),
    )
    .await
    {
        Ok(Ok(Some(record))) => Json(record).into_response(),
        Ok(Ok(None)) => StatusCode::NOT_FOUND.into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    ([(axum::http::header::CACHE_CONTROL, "no-store")], result).into_response()
}

#[derive(Deserialize)]
struct PublicProofQuery {
    created: u64,
}
async fn public_signing_proof(
    State(state): State<CrawlServiceState>,
    Path(id): Path<String>,
    Query(query): Query<PublicProofQuery>,
) -> Response {
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(16))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match crawl4rs_async::timeout(
        Duration::from_secs(5),
        state.0.public_request_proof(&id, query.created),
    )
    .await
    {
        Ok(Ok(proof)) => Json(proof).into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn signing_key_document(State(state): State<Arc<WorkerState>>) -> Json<serde_json::Value> {
    Json(
        state
            .service
            .crawler
            .signing_key_document()
            .unwrap_or_else(|| serde_json::json!({"configured":false})),
    )
}

async fn io_report(State(state): State<Arc<WorkerState>>) -> Json<serde_json::Value> {
    Json(state.service.crawler.io_report())
}

async fn control_ready(service: &CrawlService) -> StatusCode {
    if !service.crawler.io_ready() {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    let check = async {
        service.jobs.get("__crawl4rs_readiness_probe__").await?;
        service.blobs.get("__crawl4rs_readiness_probe__").await?;
        if service.frontier.is_distributed() {
            service.frontier.validate_cluster().await?;
            service.frontier.wake_epoch("http").await?;
        }
        Ok::<(), crawl4rs_control::ControlError>(())
    };
    match crawl4rs_async::timeout(Duration::from_secs(2), check).await {
        Ok(Ok(())) => StatusCode::OK,
        Ok(Err(err)) => {
            tracing::warn!(%err, "control plane readiness check failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
        Err(_) => {
            tracing::warn!("control plane readiness check timed out");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::*;
    use crate::service::WorkerRole;
    use crawl4rs::Crawler;
    use crawl4rs_control::{DirBlob, MemoryFrontier, PostgresJobs};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    #[ignore = "requires mandatory io_uring and isolated loopback TiKV"]
    async fn fetch_metrics_requires_a_token_and_exports_partition_pulls() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
        assert!(pd.starts_with("127.0.0.1:"));
        let store = Arc::new(crawl4rs_control::TikvStore::connect(&pd).await.unwrap());
        let dir = tempfile::tempdir().unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::idle()),
            store.clone(),
            Arc::new(DirBlob::open(dir.path().join("objects")).unwrap()),
            store,
            WorkerRole::Http,
            None,
        ));
        service.set_board_token(Some("fixture-token".into()));
        let reporter = service.frontier.as_ref();
        assert!(reporter.pull(&[0], "http", 1).await.unwrap().is_empty());
        let (addr, stop, server) =
            start_http_fixture(fetch_router(service), Duration::from_secs(2));
        let path = "/internal/metrics";
        for headers in [
            "",
            "x-internal-token: wrong\r\n",
            "x-internal-token: fixture-token\r\nx-internal-token: fixture-token\r\n",
        ] {
            let response = request_with_headers(addr, path, headers).await;
            assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        }
        let response =
            request_with_headers(addr, path, "x-internal-token: fixture-token\r\n").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.contains("content-type: text/plain; version=0.0.4; charset=utf-8"));
        assert!(headers.contains("cache-control: no-store"));
        assert!(body.contains("oxcrawl_fetch_active_deliveries{lane=\"http\"} 0\n"));
        assert!(body.contains("oxcrawl_fetch_delivery_capacity{lane=\"browser\"} 0\n"));
        assert!(body.contains("oxcrawl_fetch_lease_renew_failures_total{lane=\"browser\"} 0\n"));
        assert!(body.contains(
            "oxcrawl_fetch_lease_rejections_total{lane=\"http\",operation=\"publish\"} 0\n"
        ));
        assert!(body.contains("oxcrawl_fetch_page_commit_seconds_count{lane=\"http\"} 0\n"));
        assert!(body.contains("oxcrawl_tikv_transaction_conflicts_total 0\n"));
        assert!(body.contains("oxcrawl_frontier_oldest_pending_age_seconds{lane=\"browser\"} 0\n"));
        assert!(body.contains("# TYPE oxcrawl_frontier_partition_pulls_total counter\n"));
        assert!(body.contains(
            "oxcrawl_frontier_partition_pulls_total{lane=\"http\",outcome=\"success\"} 1\n"
        ));
        assert!(body.contains(
            "oxcrawl_frontier_partition_pulls_total{lane=\"http\",outcome=\"error\"} 0\n"
        ));
        assert!(body.contains(
            "oxcrawl_frontier_partition_pulls_total{lane=\"browser\",outcome=\"success\"} 0\n"
        ));
        assert!(body.contains(
            "oxcrawl_frontier_partition_pulls_total{lane=\"browser\",outcome=\"error\"} 0\n"
        ));
        stop.send(true).unwrap();
        finish_http_fixture(server).await;
    }

    #[tokio::test]
    async fn page_list_rejects_excess_requests_until_a_response_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::idle()),
            Arc::new(PostgresJobs::test_fixture().await),
            Arc::new(DirBlob::open(dir.path().join("objects")).unwrap()),
            Arc::new(MemoryFrontier::new()),
            WorkerRole::Http,
            None,
        ));
        let state = Arc::new(WorkerState {
            service,
            llm: Arc::new(crawl4rs_core::DisabledLlm),
            token: None,
            audit_read_token: None,
            usage: None,
        });
        let id = uuid::Uuid::new_v4().to_string();
        let request = || {
            list_pages(
                State(Arc::clone(&state)),
                Path(id.clone()),
                Query(PageQuery {
                    after: 0,
                    limit: 1,
                    include_html: false,
                }),
            )
        };

        let mut responses = Vec::new();
        for _ in 0..4 {
            let response = request().await;
            assert_eq!(response.status(), StatusCode::OK);
            responses.push(response);
        }
        assert_eq!(request().await.status(), StatusCode::SERVICE_UNAVAILABLE);
        drop(responses.pop().unwrap());
        assert_eq!(request().await.status(), StatusCode::OK);
    }

    #[test]
    fn standalone_model_input_requires_success_and_an_ai_input_policy() {
        use crawl4rs_core::{ContentPurpose, ContentQuality, PolicyDecision, SavingMode};

        let mut result = CrawlResult::failure("https://example.test/", "");
        result.markdown.raw = "publisher text".into();
        result.status_code = Some(200);
        assert!(model_input_markdown(std::slice::from_ref(&result)).is_none());
        result.policy = Some(PolicyDecision {
            allowed: true,
            reason: "fixture".into(),
            sources: vec![],
            checked_at: 0,
            purpose: ContentPurpose::AiInput,
            approval_expires_at: None,
            extracted_expires_at: None,
            saving_mode: SavingMode::Full,
            signals: Default::default(),
        });
        assert!(model_input_markdown(std::slice::from_ref(&result)).is_none());
        result.success = true;
        assert!(model_input_markdown(std::slice::from_ref(&result)).is_none());
        result.content_quality = Some(ContentQuality::default());
        assert_eq!(
            model_input_markdown(std::slice::from_ref(&result)),
            Some("publisher text")
        );
        result.policy.as_mut().unwrap().purpose = ContentPurpose::Collection;
        assert!(model_input_markdown(std::slice::from_ref(&result)).is_none());
        result.policy.as_mut().unwrap().purpose = ContentPurpose::AiInput;
        result.policy.as_mut().unwrap().saving_mode = SavingMode::Reference;
        assert!(model_input_markdown(std::slice::from_ref(&result)).is_none());
        result.policy.as_mut().unwrap().saving_mode = SavingMode::Full;
        result.content_quality = Some(ContentQuality {
            truncated: true,
            ..Default::default()
        });
        assert!(model_input_markdown(&[result]).is_none());
    }

    async fn request(addr: std::net::SocketAddr, path: &str) -> String {
        request_with_headers(addr, path, "").await
    }

    async fn request_with_headers(addr: std::net::SocketAddr, path: &str, headers: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!(
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn approved_projection_survives_the_queue_and_expires_at_the_results_api() {
        use crate::service::AdmitOutcome;
        use crawl4rs::{CrawlerRunConfig, FetchMode, FetchRequest, FetchedPage, Fetcher};
        use crawl4rs_control::{
            ClusterContract, Frontier, JobStore, TikvStore, partition_of, unix_ms,
        };
        use serde_json::{Value, json};
        use std::sync::Mutex;

        const GOOD: &str = "https://93.184.215.14/approved";
        const REDIRECT: &str = "https://93.184.215.14/redirect";
        const CHANGED: &str = "https://93.184.215.14/changed";
        const UNAPPROVED: &str = "https://93.184.215.14/unapproved";
        const PRIVATE: &str = "discarded-fixture-value";

        #[derive(Default)]
        struct Publisher(Mutex<Vec<String>>);

        #[async_trait::async_trait]
        impl Fetcher for Publisher {
            async fn fetch(
                &self,
                request: FetchRequest,
            ) -> Result<FetchedPage, crawl4rs::CrawlError> {
                assert!(request.public_only && !request.follow_redirects);
                assert_eq!(request.identity_body_limit, Some(1024 * 1024));
                assert!(
                    request
                        .headers
                        .iter()
                        .any(|(name, value)| { name == "accept-encoding" && value == "identity" })
                );
                self.0.lock().unwrap().push(request.url.clone());
                let (status, headers, body) = if request.url == REDIRECT {
                    (
                        302,
                        vec![("location".into(), UNAPPROVED.into())],
                        String::new(),
                    )
                } else {
                    let count = match request.url.as_str() {
                        GOOD => json!(15),
                        CHANGED => json!("15"),
                        _ => panic!("unexpected content request"),
                    };
                    (
                        200,
                        vec![("content-type".into(), "application/json".into())],
                        json!({"count":count, "ignored":{"metadata":PRIVATE}}).to_string(),
                    )
                };
                Ok(FetchedPage {
                    final_url: request.url,
                    status,
                    headers,
                    body: body.into_bytes(),
                    ..Default::default()
                })
            }
        }

        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
        assert!(pd.starts_with("127.0.0.1:"));
        let contract = ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
        let store = Arc::new(TikvStore::connect_regional(&pd, contract).await.unwrap());
        let directory = tempfile::tempdir().unwrap();
        let publisher = Arc::new(Publisher::default());
        let mut pipeline = crate::tests::pipeline();
        pipeline.http = publisher.clone();
        let fields = json!({"review":"fixture", "retention_secs":8, "fields":{
            "count":{"integer_range":{"min":0,"max":100}}
        }});
        let manifest = json!({(GOOD):fields, (REDIRECT):"redirect-fixture", (CHANGED):fields});
        pipeline.approved_sources = Some(Arc::new(
            crawl4rs::ApprovedSources::from_json(&manifest.to_string()).unwrap(),
        ));
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline)),
            store.clone(),
            Arc::new(DirBlob::open(directory.path().join("objects")).unwrap()),
            store.clone(),
            WorkerRole::Http,
            None,
        ));
        let state = WorkerState {
            service: service.clone(),
            llm: Arc::new(crawl4rs::DisabledLlm),
            token: Some("fixture-token".into()),
            audit_read_token: None,
            usage: None,
        };
        let (address, stop, server) = start_http_fixture(router(state), Duration::from_secs(2));
        let tenant = "projection-lifecycle-fixture";
        let AdmitOutcome::Created { crawl_id } = service
            .batch_scrape(
                tenant,
                [GOOD, REDIRECT, CHANGED]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                CrawlerRunConfig {
                    fetch_mode: FetchMode::Http,
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap()
        else {
            panic!("new crawl expected")
        };
        let partitions = store.claim("projection-fixture", "http").await.unwrap();
        let partition = partition_of("93.184.215.14");
        assert!(partitions.contains(&partition));
        crawl4rs_async::timeout(Duration::from_secs(6), async {
            while service.header(&crawl_id).await.unwrap().unwrap().status == "running" {
                if !service.drain_once(&[partition], "http").await {
                    crawl4rs_async::sleep(Duration::from_millis(100)).await;
                }
            }
        })
        .await
        .expect("queued pages did not finish");
        assert_eq!(
            service.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
        let mut calls = publisher.0.lock().unwrap().clone();
        calls.sort_unstable();
        assert_eq!(calls, [GOOD, CHANGED, REDIRECT]);
        let path = format!("/internal/crawls/{crawl_id}/pages");
        let read = || async {
            let response =
                request_with_headers(address, &path, "x-internal-token: fixture-token\r\n").await;
            assert!(response.starts_with("HTTP/1.1 200"));
            assert!(response.contains("\r\ncache-control: no-store\r\n"));
            assert!(!response.contains(PRIVATE) && !response.contains(UNAPPROVED));
            let body: Value =
                serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
            body["pages"].as_array().unwrap().clone()
        };
        let pages = read().await;
        assert_eq!(pages.len(), 3);
        let approved = pages
            .iter()
            .find(|page| page["body"]["card"]["url"] == GOOD)
            .unwrap();
        assert_eq!(approved["body"]["extracted"], json!({"count":15}));
        assert_eq!(approved["body"]["card"]["success"], true);
        for page in &pages {
            assert_eq!(page["body"]["artifacts"], json!([]));
            if page["body"]["card"]["url"] != GOOD {
                assert_eq!(page["body"]["card"]["success"], false);
                assert!(page["body"]["extracted"].is_null());
            }
        }
        assert_eq!(
            std::fs::read_dir(directory.path().join("objects"))
                .unwrap()
                .count(),
            0
        );

        let expiry = approved["body"]["policy"]["extracted_expires_at"]
            .as_u64()
            .unwrap();
        let seq = approved["seq"].as_i64().unwrap();
        crawl4rs_async::sleep(Duration::from_millis(
            (expiry * 1000).saturating_sub(unix_ms()),
        ))
        .await;
        let expired = read().await;
        let hidden = expired.iter().find(|page| page["seq"] == seq).unwrap();
        assert!(hidden["body"].get("extracted").is_none());
        store.set_status(&crawl_id, "purging").await.unwrap();
        let stored = store.list_pages_for_purge(&crawl_id, 0, 3).await.unwrap();
        let approved = stored.iter().find(|page| page.seq == seq).unwrap();
        assert_eq!(approved.body["extracted"], json!({"count": 15}));

        let (stop_cleanup, shutdown) = crawl4rs_async::sync::watch::channel(false);
        let cleanup =
            crawl4rs_async::spawn(async move { service.expire_projections(shutdown).await });
        let sweep = crawl4rs_async::timeout(Duration::from_secs(5), async {
            loop {
                let stored = store.list_pages_for_purge(&crawl_id, 0, 3).await.unwrap();
                let approved = stored.iter().find(|page| page.seq == seq).unwrap();
                if approved.body.get("extracted").is_none() {
                    break;
                }
                crawl4rs_async::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        stop_cleanup.send(true).unwrap();
        cleanup.await.unwrap();
        sweep.expect("the automatic cleanup loop did not remove expired fields from TiKV");
        for page in store.list_pages_for_purge(&crawl_id, 0, 3).await.unwrap() {
            assert!(page.body["extracted"].is_null());
            assert!(!page.body.to_string().contains(PRIVATE));
        }
        assert_eq!(store.purge_expired_projections().await.unwrap(), 0);
        stop.send(true).unwrap();
        finish_http_fixture(server).await;
    }

    #[tokio::test]
    async fn source_policy_report_requires_a_token_on_admit_and_fetch() {
        use crawl4rs_control::JobStore;

        let dir = tempfile::tempdir().unwrap();
        let jobs = Arc::new(PostgresJobs::test_fixture().await);
        let manifest = r#"{
            "https://publisher.example/api":{"review":"review-private","fields":{"count":"number"}},
            "https://publisher.example/expired":{"review":"old-review","expires_at":1,"fields":{"count":"number"}},
            "https://publisher.example/private/metrics":"blocked-review",
            "https://publisher.example/private-metrics":"allowed-neighbor"
        }"#;
        let mut pipeline = crate::tests::pipeline();
        pipeline.approved_sources = Some(Arc::new(
            crawl4rs_core::ApprovedSources::from_json(manifest).unwrap(),
        ));
        pipeline.site_policies = Arc::new(vec![crawl4rs_core::SitePolicy {
            url_prefix: "https://publisher.example/private".into(),
            prohibited: true,
            ..Default::default()
        }]);
        let fingerprint = pipeline.approved_policy_fingerprint().unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline)),
            jobs.clone(),
            Arc::new(DirBlob::open(dir.path().join("objects")).unwrap()),
            Arc::new(MemoryFrontier::new()),
            WorkerRole::Http,
            None,
        ));
        let tenant = "operator-site-policy-preflight";
        let denied = service
            .crawl(
                tenant,
                "https://publisher.example/private/metrics".into(),
                crawl4rs::CrawlerRunConfig {
                    fetch_mode: crawl4rs::FetchMode::Http,
                    ..Default::default()
                },
                Some("blocked-seed".into()),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            denied,
            "policy denied: site policy prohibits automated collection"
        );
        assert!(jobs.list_for_tenant(tenant, 1).await.unwrap().is_empty());
        service.set_board_token(Some("test-token".into()));
        let admit = router(WorkerState {
            service: service.clone(),
            llm: Arc::new(crawl4rs_core::DisabledLlm),
            token: Some("test-token".into()),
            audit_read_token: None,
            usage: None,
        });
        let (admit, stop_admit, admit_server) = start_http_fixture(admit, Duration::from_secs(2));
        let (fetch, stop_fetch, fetch_server) =
            start_http_fixture(fetch_router(service.clone()), Duration::from_secs(2));
        let path = "/internal/source-policy";
        let authorized = "x-internal-token: test-token\r\n";
        for address in [admit, fetch] {
            for headers in [
                "",
                "x-internal-token: wrong\r\n",
                "x-internal-token: test-token\r\nx-internal-token: wrong\r\n",
            ] {
                let response = request_with_headers(address, path, headers).await;
                assert!(response.starts_with("HTTP/1.1 401"));
                assert!(!response.contains(&fingerprint));
            }
            let response = request_with_headers(address, path, authorized).await;
            assert!(response.starts_with("HTTP/1.1 200"));
            assert!(response.contains("cache-control: no-store"));
            let body: serde_json::Value =
                serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(
                body,
                serde_json::json!({"mode":"approved_sources","fingerprint":fingerprint})
            );
        }
        let expected_binding = format!("x-oxcrawl-source-policy: {fingerprint}\r\n");
        for path in [
            "/internal/crawl",
            "/internal/crawls",
            "/internal/batch/scrape",
            "/internal/pages",
        ] {
            for (headers, status) in [
                (authorized.to_owned(), 412),
                (
                    format!(
                        "{authorized}x-oxcrawl-source-policy: {}\r\n",
                        "0".repeat(64)
                    ),
                    412,
                ),
                (format!("{authorized}{expected_binding}"), 400),
                (
                    format!("{authorized}{expected_binding}{expected_binding}"),
                    412,
                ),
                (format!("{authorized}{authorized}{expected_binding}"), 401),
            ] {
                let mut stream = tokio::net::TcpStream::connect(admit).await.unwrap();
                stream.write_all(format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}Content-Type: application/json\r\nContent-Length: 1\r\n\r\n{{"
                ).as_bytes()).await.unwrap();
                let mut response = String::new();
                crawl4rs_async::timeout(
                    Duration::from_secs(2),
                    stream.read_to_string(&mut response),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(
                    response.starts_with(&format!("HTTP/1.1 {status}")),
                    "{path}: {response}"
                );
                assert!(response.contains("cache-control: no-store"));
            }
        }
        let wire =
            crawl4rs_wire::WorkerClient::new(format!("http://{admit}"), Some("test-token".into()))
                .with_source_policy(fingerprint.clone())
                .unwrap();
        let denied = wire
            .crawl(
                tenant,
                "https://publisher.example/private/metrics".into(),
                crawl4rs::CrawlerRunConfig {
                    fetch_mode: crawl4rs::FetchMode::Http,
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(denied.contains("site policy prohibits automated collection"));
        for (urls, purpose, token, binding, status) in [
            (
                vec!["https://publisher.example/api"],
                "collection",
                authorized,
                expected_binding.as_str(),
                204,
            ),
            (
                vec![
                    "https://publisher.example/api",
                    "https://publisher.example/unlisted",
                ],
                "collection",
                authorized,
                expected_binding.as_str(),
                403,
            ),
            (
                vec!["https://publisher.example/api"],
                "ai_train",
                authorized,
                expected_binding.as_str(),
                403,
            ),
            (
                vec!["https://publisher.example/expired"],
                "collection",
                authorized,
                expected_binding.as_str(),
                403,
            ),
            (
                vec![
                    "https://publisher.example/api",
                    "https://publisher.example/private/metrics",
                ],
                "collection",
                authorized,
                expected_binding.as_str(),
                403,
            ),
            (
                vec!["https://publisher.example/private-metrics"],
                "collection",
                authorized,
                expected_binding.as_str(),
                204,
            ),
            (
                vec![],
                "collection",
                authorized,
                expected_binding.as_str(),
                400,
            ),
            (
                vec!["https://publisher.example/api"; 101],
                "collection",
                authorized,
                expected_binding.as_str(),
                400,
            ),
            (
                vec!["https://publisher.example/api"],
                "collection",
                authorized,
                "",
                412,
            ),
            (
                vec!["https://publisher.example/api"],
                "collection",
                "",
                expected_binding.as_str(),
                401,
            ),
        ] {
            let empty_probe = urls.is_empty();
            let body = serde_json::json!({"urls":urls,"content_purpose":purpose}).to_string();
            let mut stream = tokio::net::TcpStream::connect(admit).await.unwrap();
            stream.write_all(format!(
                "POST /internal/source-policy/admission HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{token}{binding}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len(),
            ).as_bytes()).await.unwrap();
            let mut response = String::new();
            crawl4rs_async::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
                .await
                .unwrap()
                .unwrap();
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
            assert!(response.contains("cache-control: no-store"));
            assert_eq!(
                response.contains("x-oxcrawl-source-preflight: empty-urls"),
                empty_probe
            );
            assert_eq!(response.split_once("\r\n\r\n").unwrap().1, "");
        }
        service.set_board_token(None);
        for address in [admit, fetch] {
            assert!(
                request_with_headers(address, path, authorized)
                    .await
                    .starts_with("HTTP/1.1 401")
            );
        }
        stop_admit.send(true).unwrap();
        stop_fetch.send(true).unwrap();
        finish_http_fixture(admit_server).await;
        finish_http_fixture(fetch_server).await;
    }

    #[tokio::test]
    async fn approved_source_pool_rejects_standalone_processing_before_reading_json() {
        let jobs = Arc::new(PostgresJobs::test_fixture().await);
        let dir = tempfile::tempdir().unwrap();
        for approved in [true, false] {
            let mut pipeline = crate::tests::pipeline();
            if approved {
                pipeline.approved_sources = Some(Arc::new(
                    crawl4rs_core::ApprovedSources::from_json("{}").unwrap(),
                ));
            }
            let service = Arc::new(CrawlService::new(
                Arc::new(Crawler::from_pipeline(pipeline)),
                jobs.clone(),
                Arc::new(DirBlob::open(dir.path().join("objects")).unwrap()),
                Arc::new(MemoryFrontier::new()),
                WorkerRole::Http,
                None,
            ));
            let state = WorkerState {
                service: service.clone(),
                llm: Arc::new(crawl4rs_core::DisabledLlm),
                token: Some("test-token".into()),
                audit_read_token: approved.then(|| "test-audit-token".into()),
                usage: None,
            };
            let (addr, stop, server) = start_http_fixture(router(state), Duration::from_secs(2));
            let expected = if approved {
                "HTTP/1.1 403"
            } else {
                "HTTP/1.1 400"
            };
            for path in [
                "/internal/llm",
                "/internal/parse",
                "/internal/map",
                "/internal/preview",
                "/internal/legacy/run",
                "/internal/legacy/stream",
                "/internal/legacy/jobs",
            ] {
                let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
                stream.write_all(format!(
                    "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nx-internal-token: test-token\r\nContent-Type: application/json\r\nContent-Length: 1\r\n\r\n{{"
                ).as_bytes()).await.unwrap();
                let mut response = String::new();
                crawl4rs_async::timeout(
                    Duration::from_secs(2),
                    stream.read_to_string(&mut response),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(response.starts_with(expected), "{path}: {response}");
            }
            let token = "x-internal-token: test-token\r\n";
            for (path, headers, status) in [
                ("/internal/crawls?tenant=cache-fixture", token, "200"),
                ("/internal/crawls?tenant=cache-fixture", "", "401"),
                ("/internal/legacy/jobs/unknown", token, "404"),
            ] {
                let response = request_with_headers(addr, path, headers).await;
                assert!(
                    response.starts_with(&format!("HTTP/1.1 {status}")),
                    "{response}"
                );
                assert_eq!(
                    response.contains("\r\ncache-control: no-store\r\n"),
                    approved,
                    "{response}"
                );
            }
            let health = request(addr, "/health").await;
            assert!(!health.contains("\r\ncache-control: no-store\r\n"));
            let audit_key = "x-audit-read-token: test-audit-token\r\n";
            for (headers, status) in [
                (token.to_owned(), "403"),
                (audit_key.to_owned(), "401"),
                (format!("{token}x-audit-read-token: test-token\r\n"), "403"),
                (format!("{token}{audit_key}{audit_key}"), "403"),
                (format!("{token}{token}{audit_key}"), "403"),
                (
                    format!("{token}{audit_key}"),
                    if approved { "400" } else { "403" },
                ),
            ] {
                let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
                stream.write_all(format!(
                    "POST /internal/signing/audits/search HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}Content-Type: application/json\r\nContent-Length: 1\r\n\r\n{{"
                ).as_bytes()).await.unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).await.unwrap();
                assert!(
                    response.starts_with(&format!("HTTP/1.1 {status}")),
                    "{response}"
                );
            }
            let parsed = service
                .parse_document("text/plain", "fixture.txt", b"Hello")
                .await;
            if approved {
                assert!(parsed.unwrap_err().contains("approved-source mode"));
            } else {
                assert_eq!(parsed.unwrap(), "Hello");
            }
            stop.send(true).unwrap();
            finish_http_fixture(server).await;
        }
    }

    #[tokio::test]
    async fn readiness_reports_control_plane_failure_without_authentication() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = Arc::new(PostgresJobs::test_fixture().await);
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::idle()),
            jobs.clone(),
            Arc::new(DirBlob::open(dir.path().join("objects")).unwrap()),
            Arc::new(MemoryFrontier::new()),
            WorkerRole::Http,
            None,
        ));
        service.set_board_token(Some("test-token".into()));
        let state = WorkerState {
            service: Arc::clone(&service),
            llm: Arc::new(crawl4rs_core::DisabledLlm),
            token: Some("test-token".into()),
            audit_read_token: None,
            usage: None,
        };
        let (addr, stop_admit, server) = start_http_fixture(router(state), Duration::from_secs(2));
        let (fetch_addr, stop_fetch, fetch_server) =
            start_http_fixture(fetch_router(service), Duration::from_secs(2));

        assert!(request(addr, "/ready").await.starts_with("HTTP/1.1 200"));
        assert!(
            request(fetch_addr, "/ready")
                .await
                .starts_with("HTTP/1.1 200")
        );
        assert!(
            request(fetch_addr, "/internal/crawls")
                .await
                .starts_with("HTTP/1.1 404")
        );
        assert!(
            request(addr, "/internal/crawls")
                .await
                .starts_with("HTTP/1.1 401")
        );
        // The edge can reach this existing health listener, but cannot reach
        // the management listener. Expose only the safe evidence read surface.
        assert!(
            request(fetch_addr, "/public/signing/origins")
                .await
                .starts_with("HTTP/1.1 503")
        );
        let public_board = request(fetch_addr, "/public/signing/records").await;
        assert!(public_board.starts_with("HTTP/1.1 200"));
        assert!(public_board.contains("oxcrawl-crawl-board-v1"));
        assert!(!public_board.contains("signature"));
        let archive = request(fetch_addr, "/public/signing/records?archive=1").await;
        assert!(archive.starts_with("HTTP/1.1 503"));
        assert!(
            request(
                fetch_addr,
                "/public/signing/records?archive=1&q=example.com"
            )
            .await
            .starts_with("HTTP/1.1 503")
        );
        assert!(
            request(
                fetch_addr,
                "/public/signing/records?archive=1&q=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            )
            .await
            .starts_with("HTTP/1.1 400")
        );
        let management_board = request(addr, "/public/signing/records").await;
        assert!(management_board.starts_with("HTTP/1.1 200"));
        assert!(!management_board.contains("signature"));
        assert!(
            request(fetch_addr, "/internal/signing/board")
                .await
                .starts_with("HTTP/1.1 401")
        );
        assert!(
            request(addr, "/internal/signing/board")
                .await
                .starts_with("HTTP/1.1 401")
        );
        assert!(
            request(fetch_addr, "/internal/signing/audits/search")
                .await
                .starts_with("HTTP/1.1 404")
        );
        assert!(
            request(fetch_addr, "/internal/pages")
                .await
                .starts_with("HTTP/1.1 404")
        );
        jobs.test_hide_job_schema().await;
        assert!(request(addr, "/ready").await.starts_with("HTTP/1.1 503"));
        assert!(
            request(fetch_addr, "/ready")
                .await
                .starts_with("HTTP/1.1 503")
        );
        assert!(request(addr, "/health").await.starts_with("HTTP/1.1 200"));
        let health = request(fetch_addr, "/health").await;
        assert!(health.starts_with("HTTP/1.1 200"));
        assert!(health.contains("content-type: application/json"));
        assert!(health.ends_with(r#"{"status":"ok"}"#));
        stop_admit.send(true).unwrap();
        finish_http_fixture(server).await;
        stop_fetch.send(true).unwrap();
        finish_http_fixture(fetch_server).await;
    }

    #[tokio::test]
    async fn trial_wait_returns_body_before_a_durable_page_exists() {
        use crawl4rs_control::{CrawlHeader, JobStore};
        use crawl4rs_core::publisher_billing::{Funding, PageBilling};

        let jobs = Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await);
        let blobs = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        jobs.insert(&CrawlHeader {
            id: id.clone(),
            tenant: "trial-fixture".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "null".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(crawl4rs::Crawler::idle()),
            jobs,
            Arc::new(crawl4rs_control::DirBlob::open(blobs.path()).unwrap()),
            Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
            crate::service::WorkerRole::Http,
            None,
        ));
        let state = Arc::new(WorkerState {
            service: service.clone(),
            llm: Arc::new(crawl4rs_core::DisabledLlm),
            token: Some("fixture-token".into()),
            audit_read_token: None,
            usage: None,
        });
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "x-internal-token",
            HeaderValue::from_static("fixture-token"),
        );
        let waiting = wait_single_page(
            State(state.clone()),
            headers.clone(),
            Path(id.clone()),
            Query(WaitPageQuery {
                include_html: false,
                early_result: true,
                wait_ms: Some(5_000),
            }),
        );
        crawl4rs_async::pin!(waiting);
        assert!(futures_util::poll!(&mut waiting).is_pending());
        let grace = crawl4rs_async::sleep(Duration::from_millis(2100));
        crawl4rs_async::select! {
            _ = grace => {}
            _ = &mut waiting => panic!("the direct waiter expired before its deadline"),
        }

        let mut result = CrawlResult::failure("https://example.com/", "");
        result.success = true;
        result.markdown.raw = "Ready".into();
        let mut doc = crawl4rs_core::PageDocument::from_result(&result, Vec::new());
        doc.billing = Some(PageBilling {
            credit: None,
            page_id: "trial-page".into(),
            crawl_id: Some(id.clone()),
            reservation: "trial-reservation".into(),
            entrypoint: "fetch".into(),
            funding: Funding::Bonus,
        });
        assert_eq!(
            relay_trial_result(
                State(state.clone()),
                axum::http::HeaderMap::new(),
                Path(id.clone()),
                Json(doc.clone()),
            )
            .await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            relay_trial_result(State(state), headers, Path(id.clone()), Json(doc),).await,
            StatusCode::NO_CONTENT
        );
        let response = waiting.await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-oxcrawl-trial-result"], "early");
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let decoded: crawl4rs_core::PageDocument = serde_json::from_slice(&body).unwrap();
        assert_eq!(decoded.markdown, "Ready");
        assert!(service.pages(&id, 0, 1).await.unwrap().is_empty());
    }

    fn start_http_fixture(
        app: Router,
        drain: Duration,
    ) -> (
        std::net::SocketAddr,
        crawl4rs_async::sync::watch::Sender<bool>,
        crawl4rs_async::JoinHandle<std::io::Result<()>>,
    ) {
        let ingress = RingStreamIngress::start("127.0.0.1:0".parse().unwrap())
            .expect("mandatory Fetch ingress ring capabilities");
        let address = ingress.local_addr();
        let (stop, signal) = crawl4rs_async::sync::watch::channel(false);
        let server = crawl4rs_async::spawn(serve_ingress(ingress, app, signal, drain));
        (address, stop, server)
    }

    async fn finish_http_fixture(server: crawl4rs_async::JoinHandle<std::io::Result<()>>) {
        crawl4rs_async::timeout(Duration::from_secs(3), server)
            .await
            .expect("Fetch ingress and its ring thread must exit")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV and a real io_uring runtime"]
    async fn synchronous_page_executes_over_loopback_and_persists_once() {
        synchronous_direct_page_fixture(WorkerRole::Http, crawl4rs_core::FetchMode::Http).await;
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV and a real io_uring runtime"]
    async fn synchronous_browser_page_uses_direct_browser_lane() {
        synchronous_direct_page_fixture(WorkerRole::Browser, crawl4rs_core::FetchMode::Browser)
            .await;
    }

    async fn synchronous_direct_page_fixture(role: WorkerRole, mode: crawl4rs_core::FetchMode) {
        use crawl4rs_control::{ClusterContract, FrontierItem, JobStore, TikvStore, partition_of};
        use crawl4rs_core::{CrawlError, CrawlerRunConfig, FetchRequest, FetchedPage, Fetcher};
        use std::sync::atomic::{AtomicBool, Ordering};

        if let Ok(filter) = std::env::var("OXCRAWL_TEST_PAGE_TRACE") {
            tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_ansi(false)
                .try_init()
                .expect("page fixture tracing");
        }

        struct DirectTransport {
            engine: Arc<crawl4rs_fetch_uring::UringEngine>,
            completed: AtomicBool,
            drop_reply: AtomicBool,
        }
        #[async_trait]
        impl Fetcher for DirectTransport {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let response = self.engine.fetch(request).await?;
                self.completed
                    .store(response.status == 204, Ordering::Relaxed);
                if response.status == 204 && self.drop_reply.load(Ordering::Relaxed) {
                    return Err(CrawlError::Io(std::io::ErrorKind::ConnectionReset.into()));
                }
                Ok(response)
            }
        }

        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated fixture PD");
        assert!(pd.starts_with("127.0.0.1:"));
        let contract = ClusterContract::required_from_env().unwrap();
        let store = Arc::new(TikvStore::connect_regional(&pd, contract).await.unwrap());
        let directory = tempfile::tempdir().unwrap();
        let objects = Arc::new(DirBlob::open(directory.path().join("objects")).unwrap());
        let service = |crawler| {
            CrawlService::new(
                Arc::new(crawler),
                store.clone(),
                objects.clone(),
                store.clone(),
                role,
                None,
            )
        };
        let (stop_worker, shutdown) = crawl4rs_async::sync::watch::channel(false);
        struct FixturePolicy {
            origin: String,
            slot: Arc<crawl4rs_async::sync::Mutex<std::time::Instant>>,
        }
        #[async_trait]
        impl crawl4rs_core::NetworkPolicy for FixturePolicy {
            async fn before(&self, url: &str) -> Result<crawl4rs_core::NetworkLease, CrawlError> {
                if !url.starts_with(&self.origin) {
                    return Err(CrawlError::PolicyDenied(
                        "outside disposable Chromium fixture".into(),
                    ));
                }
                Ok(crawl4rs_core::NetworkLease::new(
                    self.slot.clone().lock_owned().await,
                ))
            }

            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
        }

        struct FixtureOrigin {
            inner: Arc<dyn Fetcher>,
            address: std::net::SocketAddr,
        }
        #[async_trait]
        impl Fetcher for FixtureOrigin {
            async fn fetch(&self, mut request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                // The production pipeline screens the public seed first. Only
                // the test transport redirects it to a disposable fixture.
                request.url = format!("http://{}/", self.address);
                request.public_only = false;
                request.network_policy = Some(crawl4rs_core::SharedNetworkPolicy(Arc::new(
                    FixturePolicy {
                        origin: request.url.clone(),
                        slot: Arc::new(crawl4rs_async::sync::Mutex::new(std::time::Instant::now())),
                    },
                )));
                request.origin_budget = None;
                self.inner.fetch(request).await.inspect_err(|error| {
                    eprintln!("disposable origin fixture: {error}");
                })
            }
        }

        let mut pipeline = crate::tests::pipeline();
        let browser_fixture = if role == WorkerRole::Browser {
            let chromium = Crawler::bootstrap_async(crawl4rs::Options {
                local_browser: true,
                shards: 1,
                sqpoll: false,
                ..Default::default()
            })
            .await
            .expect("real Chromium test runtime");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let fixture = Router::new().route("/", get(|| async {
                axum::response::Html("<!doctype html><html><body><main><h1>Chromium fixture</h1><p id='rendered'></p></main><script>document.querySelector('#rendered').textContent = 'Chromium rendered the direct page and committed the visible article.';</script></body></html>")
            }));
            let http =
                crawl4rs_async::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
            pipeline.browser = Arc::new(FixtureOrigin {
                inner: chromium.pipeline().browser.clone(),
                address,
            });
            Some((chromium, http))
        } else {
            None
        };
        let http_origin = if role == WorkerRole::Http {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let fixture = Router::new().route(
                "/",
                get(|| async {
                    axum::response::Html("<html><body><main><h1>Direct HTTP fixture</h1><p>The loopback origin was fetched by the Core io_uring transport.</p></main></body></html>")
                }),
            );
            let server =
                crawl4rs_async::spawn(async move { axum::serve(listener, fixture).await.unwrap() });
            pipeline.http = Arc::new(FixtureOrigin {
                inner: Arc::new(
                    crawl4rs_fetch_uring::UringEngine::start(1, false)
                        .await
                        .unwrap(),
                ),
                address,
            });
            Some(server)
        } else {
            None
        };
        let mut worker = service(Crawler::from_pipeline(pipeline));
        worker.set_board_token(Some("fixture-token".into()));
        let lanes = std::env::var("OXCRAWL_TEST_PAGE_LANES")
            .map(|value| value.parse::<usize>().expect("positive lane count"))
            .unwrap_or(1);
        assert!((1..=16).contains(&lanes));
        worker
            .set_direct_fetch_slots(lanes.min(4), shutdown.clone())
            .unwrap();
        worker.enable_direct_offers();
        let worker = Arc::new(worker);
        let (address, stop_ingress, ingress) =
            start_http_fixture(fetch_router(worker.clone()), Duration::from_secs(2));
        let engine = Arc::new(
            crawl4rs_fetch_uring::UringEngine::start(1, false)
                .await
                .unwrap(),
        );
        let transport = Arc::new(DirectTransport {
            engine: engine.clone(),
            completed: AtomicBool::new(false),
            drop_reply: AtomicBool::new(false),
        });
        let mut admit = service(Crawler::idle());
        admit.enable_direct_offers();
        let setup = match role {
            WorkerRole::Http => CrawlService::set_direct_fetch_peer,
            WorkerRole::Browser => CrawlService::set_direct_browser_peer,
            WorkerRole::All => unreachable!(),
        };
        setup(
            &mut admit,
            &address.to_string(),
            "fixture-token",
            transport.clone(),
        )
        .unwrap();

        // The direct worker becomes available when the fetch process activates.
        let drain = crawl4rs_async::spawn(worker.drain_frontier("direct-fixture".into(), shutdown));
        tokio::task::yield_now().await;
        let tenant = uuid::Uuid::new_v4().to_string();
        let url = "https://1.1.1.1/direct-fixture";
        let outcome = admit
            .fetch_page(
                &tenant,
                CrawlerRunConfig {
                    fetch_mode: mode,
                    ..Default::default()
                },
                url,
            )
            .await
            .unwrap();
        let FetchOutcome::Page(page) = outcome else {
            panic!("expected a document on the original request");
        };
        assert!(page.card.success, "{:?}", page.failure);
        assert!(
            transport.completed.load(Ordering::Relaxed),
            "expected the direct RPC to complete"
        );
        let crawls = store.list_for_tenant(&tenant, 2).await.unwrap();
        assert_eq!(crawls.len(), 1);
        let id = &crawls[0].id;
        assert_eq!(store.get(id).await.unwrap().unwrap().status, "done");
        assert_eq!(store.list_pages(id, 0, 2).await.unwrap().len(), 1);
        assert!(
            store
                .events_after(id, 0)
                .await
                .unwrap()
                .iter()
                .any(|event| event.kind == "started")
        );
        store.delete_crawl(id).await.unwrap();

        // A transport failure after commit must never fall back to a fresh crawl.
        transport.drop_reply.store(true, Ordering::Relaxed);
        let recovered = admit
            .fetch_page(
                &tenant,
                CrawlerRunConfig {
                    fetch_mode: mode,
                    ..Default::default()
                },
                "https://93.184.216.34/direct-fixture",
            )
            .await
            .unwrap();
        let FetchOutcome::Page(page) = recovered else {
            panic!("expected the result of the already committed crawl");
        };
        assert!(page.card.success, "{:?}", page.failure);
        let crawls = store.list_for_tenant(&tenant, 2).await.unwrap();
        assert_eq!(crawls.len(), 1);
        let id = &crawls[0].id;
        assert_eq!(store.list_pages(id, 0, 2).await.unwrap().len(), 1);
        let mut header = store.get(id).await.unwrap().unwrap();
        store.delete_crawl(id).await.unwrap();

        // The nominated page is durably registered before the reserved worker
        // accepts it. The RPC acknowledges ownership independently of execution.
        header.id = crawl4rs_control::regional_crawl_id();
        header.status = "running".into();
        let host = "8.8.8.8";
        let item = FrontierItem {
            id: uuid::Uuid::new_v4().to_string(),
            crawl_id: header.id.clone(),
            tenant: header.tenant.clone(),
            url: format!("https://{host}/offer-fixture"),
            host: host.into(),
            shard: partition_of(host),
            lane: if role == WorkerRole::Browser {
                "browser"
            } else {
                "http"
            }
            .into(),
            logical_page_id: String::new(),
            page_execution: None,
            attempt: 0,
            depth: 0,
            redelivered: 0,
            lease_token: String::new(),
        };
        store
            .admit_queued(&header, 1, std::slice::from_ref(&item))
            .await
            .unwrap();
        let reply = engine
            .fetch(FetchRequest {
                url: format!(
                    "http://{address}{}",
                    crate::service::direct_page::DIRECT_OFFER_PATH
                ),
                method: "POST".into(),
                headers: vec![
                    ("x-internal-token".into(), "fixture-token".into()),
                    ("content-type".into(), "application/json".into()),
                ],
                body: serde_json::to_vec(&crate::service::direct_page::DirectOffer {
                    crawl_id: header.id.clone(),
                    item_id: item.id.clone(),
                })
                .unwrap(),
                timeout: Duration::from_secs(2),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(reply.status, 202, "{:?}", reply.body);
        let page = admit
            .wait_page(&header.id, Duration::from_secs(3), false)
            .await
            .unwrap();
        assert!(page.card.success, "{:?}", page.failure);
        if browser_fixture.is_some() {
            assert!(page.markdown.contains("Chromium rendered the direct page"));
        } else {
            assert!(page.markdown.contains("The loopback origin was fetched"));
        }
        assert_eq!(store.list_pages(&header.id, 0, 2).await.unwrap().len(), 1);
        store.delete_crawl(&header.id).await.unwrap();

        if role == WorkerRole::Http
            && let Some(gateway) = std::env::var_os("OXCRAWL_TEST_RPC_GATEWAY_BIN")
        {
            let wake_mode = std::env::var("OXCRAWL_TEST_PAGE_QUEUE_WAKE");
            let unavailable_wake = if wake_mode.as_deref() == Ok("unavailable") {
                let socket = tokio::net::TcpSocket::new_v4().unwrap();
                socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                Some(socket)
            } else {
                None
            };
            if matches!(wake_mode.as_deref(), Ok("1" | "unavailable")) {
                let wake_address = unavailable_wake
                    .as_ref()
                    .map_or(address, |socket| socket.local_addr().unwrap());
                admit
                    .set_trial_peers(
                        &wake_address.to_string(),
                        "fixture-token",
                        engine.clone(),
                        false,
                    )
                    .unwrap();
            }
            let tenant = uuid::Uuid::new_v4().to_string();
            let dir = directory.path().to_path_buf();
            std::fs::write(dir.join("admit-slot"), "blue\n").unwrap();
            let socket = dir.join("admit-blue.sock");
            let state = Arc::new(WorkerState {
                service: Arc::new(admit),
                llm: Arc::new(crawl4rs_core::DisabledLlm),
                token: Some("fixture-token".into()),
                audit_read_token: None,
                usage: None,
            });
            let (stop, shutdown) = crawl4rs_async::sync::watch::channel(false);
            let rpc = tokio::spawn({
                let socket = socket.clone();
                async move { crate::local_rpc::serve(&socket, state, shutdown).await }
            });
            tokio::time::timeout(Duration::from_secs(3), async {
                while !socket.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            transport.drop_reply.store(false, Ordering::Relaxed);
            let status = tokio::task::spawn_blocking({
                let tenant = tenant.clone();
                move || std::process::Command::new(gateway)
                    .args(["--ignored", "--exact", "worker::local_rpc::admit_fixture::gateway_fetches_real_origin_through_local_admit"])
                    .env("OXCRAWL_TEST_RPC_DIRECTORY", dir)
                    .env("OXCRAWL_TEST_RPC_TENANT", tenant)
                    .status()
            }).await.unwrap().unwrap();
            stop.send(true).unwrap();
            rpc.await.unwrap().unwrap();
            let tenant_count = std::env::var("OXCRAWL_TEST_PAGE_TENANTS")
                .map(|value| value.parse::<usize>().expect("positive tenant count"))
                .unwrap_or(1);
            assert!((1..=lanes).contains(&tenant_count));
            let mut crawls = Vec::with_capacity(tenant_count);
            for index in 0..tenant_count {
                let tenant = format!("{tenant}-{index}");
                crawls.push(store.tenant_crawl_ids(&tenant).await.unwrap());
            }
            if !status.success() {
                let ids: Vec<_> = crawls.iter().flatten().collect();
                let mut states = std::collections::BTreeMap::new();
                let mut pages = 0;
                for &id in &ids {
                    if let Some(header) = store.get(id).await.unwrap() {
                        *states.entry(header.status).or_insert(0) += 1;
                    }
                    pages += store.list_pages(id, 0, 2).await.unwrap().len();
                }
                panic!(
                    "Gateway fixture failed: {} admitted crawls, {pages} pages, states={states:?}",
                    ids.len()
                );
            }
            let samples = std::env::var("OXCRAWL_TEST_PAGE_SAMPLES")
                .map(|value| value.parse::<usize>().expect("positive sample count"))
                .unwrap_or(1);
            assert!((1..=128).contains(&samples));
            let warmup = std::env::var("OXCRAWL_TEST_PAGE_WARMUP")
                .map(|value| value.parse::<usize>().expect("warmup sample count"))
                .unwrap_or(0);
            assert!(warmup <= 16);
            let total = warmup + samples;
            for (index, ids) in crawls.into_iter().enumerate() {
                assert_eq!(
                    ids.len(),
                    total / tenant_count + usize::from(index < total % tenant_count)
                );
                for id in ids {
                    assert_eq!(store.list_pages(&id, 0, 2).await.unwrap().len(), 1);
                    store.delete_crawl(&id).await.unwrap();
                }
            }
        } else {
            drop(admit);
        }
        stop_worker.send_replace(true);
        stop_ingress.send_replace(true);
        drain.await.unwrap();
        finish_http_fixture(ingress).await;
        if let Some((_chromium, http)) = browser_fixture {
            // Compio cancels on JoinHandle drop; there is no abort().
            drop(http);
        }
        drop(http_origin);
        drop(transport);
        Arc::try_unwrap(engine)
            .ok()
            .unwrap()
            .shutdown()
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn fetch_ingress_streams_fragmented_and_keep_alive_requests() {
        let large = "x".repeat(96 * 1024);
        let app = Router::new().route("/health", get(health)).route(
            "/large",
            get({
                let large = large.clone();
                move || async move { large }
            }),
        );
        let (address, stop, server) = start_http_fixture(app, Duration::from_secs(1));
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET /health HTTP/1.1\r\nHo")
            .await
            .unwrap();
        // Let the ring observe one fragment before writing the next.
        crawl4rs_async::sleep(Duration::from_millis(20)).await;
        client.write_all(b"st: fixture\r\n\r\n").await.unwrap();
        let mut first = Vec::new();
        let expected = br#"{"status":"ok"}"#;
        while !first.ends_with(expected) {
            let mut chunk = [0u8; 256];
            let n = crawl4rs_async::timeout(Duration::from_secs(2), client.read(&mut chunk))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0 && first.len() < 1024);
            first.extend_from_slice(&chunk[..n]);
        }
        assert!(first.starts_with(b"HTTP/1.1 200"));
        client
            .write_all(b"GET /large HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut second = String::new();
        crawl4rs_async::timeout(Duration::from_secs(2), client.read_to_string(&mut second))
            .await
            .unwrap()
            .unwrap();
        assert!(second.starts_with("HTTP/1.1 200"));
        assert_eq!(second.split_once("\r\n\r\n").unwrap().1, large);
        stop.send(true).unwrap();
        finish_http_fixture(server).await;
    }

    #[tokio::test]
    async fn fetch_ingress_reclaims_capacity_after_disconnects() {
        use tokio::net::TcpStream;
        let mut ingress = RingStreamIngress::start("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = ingress.local_addr();
        let mut admitted = Vec::new();
        for _ in 0..STREAM_INGRESS_CONNECTIONS {
            let socket = TcpStream::connect(address).await.unwrap();
            let stream = crawl4rs_async::timeout(Duration::from_secs(2), ingress.accept())
                .await
                .unwrap()
                .unwrap();
            admitted.push((socket, stream));
        }
        let extra = TcpStream::connect(address).await.unwrap();
        assert!(
            crawl4rs_async::timeout(Duration::from_millis(80), ingress.accept())
                .await
                .is_err()
        );
        let (socket, RingStreamConnection { mut io, closed }) = admitted.pop().unwrap();
        drop(socket);
        let mut byte = [0u8; 1];
        assert_eq!(
            crawl4rs_async::timeout(Duration::from_secs(2), io.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        drop(io);
        crawl4rs_async::timeout(Duration::from_secs(2), closed)
            .await
            .unwrap()
            .unwrap_err();
        let replacement = crawl4rs_async::timeout(Duration::from_secs(2), ingress.accept())
            .await
            .unwrap()
            .unwrap();
        ingress.stop_accepting();
        ingress.cancel();
        crawl4rs_async::timeout(Duration::from_secs(2), ingress.join())
            .await
            .unwrap()
            .unwrap();
        drop((extra, replacement, admitted));
    }

    #[tokio::test]
    async fn fetch_ingress_drains_and_cancels_at_deadline() {
        use crawl4rs_async::sync::Notify;

        for complete in [true, false] {
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let cancelled = Arc::new(Notify::new());
            struct OnDrop(Arc<Notify>);
            impl Drop for OnDrop {
                fn drop(&mut self) {
                    self.0.notify_one();
                }
            }
            let app = Router::new().route(
                "/delayed",
                get({
                    let (entered, release, cancelled) =
                        (entered.clone(), release.clone(), cancelled.clone());
                    move || async move {
                        let _guard = OnDrop(cancelled);
                        entered.notify_one();
                        release.notified().await;
                        "drained"
                    }
                }),
            );
            let drain = if complete {
                Duration::from_secs(2)
            } else {
                Duration::from_millis(150)
            };
            let (address, stop, server) = start_http_fixture(app, drain);
            let mut partial = tokio::net::TcpStream::connect(address).await.unwrap();
            partial.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
            let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
            client
                .write_all(b"GET /delayed HTTP/1.1\r\nHost: fixture\r\n\r\n")
                .await
                .unwrap();
            crawl4rs_async::timeout(Duration::from_secs(2), entered.notified())
                .await
                .unwrap();
            stop.send(true).unwrap();
            if complete {
                release.notify_one();
            }
            let mut response = String::new();
            crawl4rs_async::timeout(Duration::from_secs(3), client.read_to_string(&mut response))
                .await
                .unwrap()
                .unwrap();
            if complete {
                assert!(response.ends_with("drained"));
            } else {
                assert!(response.is_empty());
            }
            finish_http_fixture(server).await;
            crawl4rs_async::timeout(Duration::from_secs(1), cancelled.notified())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn fetch_ingress_cancels_pending_send_and_recovers() {
        let app = Router::new().route("/health", get(health)).route(
            "/large",
            get(|| async {
                Body::from_stream(futures_util::stream::repeat(Ok::<
                    _,
                    std::convert::Infallible,
                >(
                    axum::body::Bytes::from_static(&[b'x'; 16 * 1024]),
                )))
            }),
        );
        let (address, stop, server) = start_http_fixture(app, Duration::from_millis(150));
        let mut reader = tokio::net::TcpStream::connect(address).await.unwrap();
        reader
            .write_all(b"GET /large HTTP/1.1\r\nHost: fixture\r\n\r\n")
            .await
            .unwrap();
        let mut first = [0u8; 12];
        crawl4rs_async::timeout(Duration::from_secs(2), reader.read_exact(&mut first))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&first, b"HTTP/1.1 200");
        // The client abandons a streaming response with unread data.
        drop(reader);
        let health = crawl4rs_async::timeout(Duration::from_secs(2), request(address, "/health"))
            .await
            .unwrap();
        assert!(health.starts_with("HTTP/1.1 200"));

        let mut slow = tokio::net::TcpStream::connect(address).await.unwrap();
        slow.write_all(b"GET /large HTTP/1.1\r\nHost: fixture\r\n\r\n")
            .await
            .unwrap();
        crawl4rs_async::timeout(Duration::from_secs(2), slow.read_exact(&mut first))
            .await
            .unwrap()
            .unwrap();
        stop.send(true).unwrap();
        finish_http_fixture(server).await;
    }
}

async fn authorize(
    State(state): State<Arc<WorkerState>>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    if matches!(
        request.uri().path(),
        "/health"
            | "/ready"
            | "/public/signing/origins"
            | "/public/signing/records"
            | "/public/signing/directory"
            | "/public/signing/lookup"
    ) || request
        .uri()
        .path()
        .strip_prefix("/public/signing/proof/")
        .is_some_and(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Ok(next.run(request).await);
    }
    if let Some(token) = &state.token {
        let header = request
            .headers()
            .get("x-internal-token")
            .and_then(|value| value.to_str().ok());
        if header != Some(token) {
            return Err(StatusCode::UNAUTHORIZED);
        }
    }
    let path = request.uri().path();
    let source_preflight = path == "/internal/source-policy/admission";
    let approved = state.service.approved_source_mode();
    let admission = request.method() == axum::http::Method::POST
        && matches!(
            path,
            "/internal/crawls" | "/internal/crawl" | "/internal/batch/scrape" | "/internal/pages"
        );
    if (source_preflight || approved && admission)
        && (state.token.as_deref().is_none_or(str::is_empty)
            || request.headers().get_all("x-internal-token").iter().count() != 1)
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if admission || source_preflight && request.method() == axum::http::Method::POST {
        let mut bindings = request.headers().get_all("x-oxcrawl-source-policy").iter();
        match bindings.next() {
            Some(binding)
                if bindings.next().is_none()
                    && binding
                        .to_str()
                        .is_ok_and(|expected| state.service.matches_source_policy(expected)) => {}
            None if !source_preflight && !approved => {}
            _ => return Err(StatusCode::PRECONDITION_FAILED),
        }
    }
    if path == "/internal/signing/audits/search" {
        let mut values = request.headers().get_all("x-audit-read-token").iter();
        let presented = values.next().and_then(|value| value.to_str().ok());
        let valid = state.audit_read_token.as_deref().is_some_and(|expected| {
            !expected.is_empty()
                && state
                    .token
                    .as_deref()
                    .is_some_and(|token| !token.is_empty() && token != expected)
                && presented
                    .is_some_and(|token| bool::from(token.as_bytes().ct_eq(expected.as_bytes())))
        });
        if !valid
            || values.next().is_some()
            || request.headers().get_all("x-internal-token").iter().count() != 1
        {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    if approved
        && matches!(
            path,
            "/internal/llm"
                | "/internal/parse"
                | "/internal/map"
                | "/internal/preview"
                | "/internal/legacy/run"
                | "/internal/legacy/stream"
                | "/internal/legacy/jobs"
        )
    {
        return Ok((
            StatusCode::FORBIDDEN,
            "operation unavailable in approved-source mode",
        )
            .into_response());
    }
    // Existing tasks never migrate implicitly when a latency route changes.
    if let Some(id) = path
        .strip_prefix("/internal/crawls/")
        .or_else(|| path.strip_prefix("/internal/legacy/jobs/"))
        .and_then(|path| path.split('/').next())
        && let Some(owner) = crawl4rs_control::crawl_owner(id)
        && crawl4rs_control::configured_region().as_deref() != Some(owner)
    {
        let mut response = (
            StatusCode::CONFLICT,
            Json(serde_json::json!({"error": "wrong_region", "region": owner})),
        )
            .into_response();
        response
            .headers_mut()
            .insert("x-oxcrawl-region", owner.parse().expect("validated region"));
        return Ok(response);
    }
    Ok(next.run(request).await)
}

async fn pages(State(state): State<Arc<WorkerState>>, Json(body): Json<PageRequest>) -> Response {
    let started = std::time::Instant::now();
    let outcome = state
        .service
        .fetch_page_diagnosed(&body.tenant, body.config, &body.url)
        .await;
    let (outcome_code, page_success, has_markdown) = match &outcome {
        Ok(FetchOutcome::Page(document)) => (
            "returned",
            Some(document.card.success),
            Some(!document.markdown.is_empty()),
        ),
        Ok(FetchOutcome::Remote { .. }) => ("remote", None, None),
        Err(_) => ("failed", None, None),
    };
    tracing::info!(
        operation = "scrape",
        outcome = outcome_code,
        page_success,
        has_markdown,
        crawl_id = match &outcome {
            Ok(FetchOutcome::Page(document)) => document.request_id.as_deref(),
            Err(error) => error.crawl_id.as_deref(),
            _ => None,
        },
        stage = match &outcome {
            Ok(FetchOutcome::Page(document)) => document
                .failure
                .as_ref()
                .map(|failure| failure.stage.as_str()),
            Err(error) => Some(error.code.stage()),
            _ => None,
        },
        reason = match &outcome {
            Ok(FetchOutcome::Page(document)) => document
                .failure
                .as_ref()
                .map(|failure| failure.code.as_str()),
            Err(error) => Some(error.code.as_str()),
            _ => None,
        },
        elapsed_ms = started.elapsed().as_millis() as u64,
        "crawl request outcome"
    );
    match outcome {
        Ok(FetchOutcome::Page(document)) => json_response(PageResponse::Page { document }).await,
        Ok(FetchOutcome::Remote { peer }) => Json(PageResponse::Remote { peer }).into_response(),
        Err(error) => request_failure_response(error),
    }
}

fn request_failure_response(error: crate::service::RequestFailure) -> Response {
    let mut response = (StatusCode::BAD_REQUEST, error.message).into_response();
    let headers = response.headers_mut();
    if let Some(id) = error.crawl_id.and_then(|id| id.parse().ok()) {
        headers.insert("x-oxcrawl-request-id", id);
    }
    headers.insert(
        "x-oxcrawl-failure-stage",
        axum::http::HeaderValue::from_static(error.code.stage()),
    );
    headers.insert(
        "x-oxcrawl-failure-code",
        axum::http::HeaderValue::from_static(error.code.as_str()),
    );
    response
}

async fn crawl(State(state): State<Arc<WorkerState>>, Json(body): Json<AdmitRequest>) -> Response {
    let mut urls = body.urls.into_iter();
    let Some(url) = urls.next() else {
        tracing::info!(
            operation = "crawl",
            outcome = "rejected",
            reason = "invalid_seed_count",
            "crawl admission outcome"
        );
        return (
            StatusCode::BAD_REQUEST,
            "crawl requires exactly one seed URL",
        )
            .into_response();
    };
    if urls.next().is_some() {
        tracing::info!(
            operation = "crawl",
            outcome = "rejected",
            reason = "invalid_seed_count",
            "crawl admission outcome"
        );
        return (
            StatusCode::BAD_REQUEST,
            "crawl requires exactly one seed URL; use batch scrape for URL lists",
        )
            .into_response();
    }
    admission_response(
        "crawl",
        state
            .service
            .crawl(
                &body.tenant,
                url,
                body.config,
                body.idempotency_key,
                body.webhook_url,
            )
            .await,
    )
}

#[derive(Deserialize)]
struct BatchQuery {
    #[serde(default)]
    trial_latency: bool,
    #[serde(default)]
    early_result: bool,
    probe_id: Option<uuid::Uuid>,
}
async fn batch_scrape(
    State(state): State<Arc<WorkerState>>,
    Query(query): Query<BatchQuery>,
    Json(body): Json<AdmitRequest>,
) -> Response {
    // Tracked single-page calls share this endpoint and omit the batch flag.
    let AdmitRequest {
        tenant,
        urls,
        mut config,
        idempotency_key,
        webhook_url,
    } = body;
    config.batch_retry_503 = config.batch || urls.len() > 1;
    let outcome = if query.trial_latency
        && state
            .token
            .as_deref()
            .is_some_and(|token| !token.is_empty())
        && !state.service.approved_source_mode()
        && urls.len() == 1
        && webhook_url.is_none()
    {
        state
            .service
            .admit_trial_diagnosed(
                &tenant,
                urls,
                config,
                idempotency_key,
                query.early_result,
                query.probe_id,
            )
            .await
    } else {
        state
            .service
            .admit_scrape_diagnosed(&tenant, urls, config, idempotency_key, webhook_url)
            .await
    };
    match outcome {
        Ok(outcome) => admission_response("batch_scrape", Ok(outcome)),
        Err(error) => {
            tracing::info!(
                operation = "batch_scrape",
                outcome = "rejected",
                stage = error.code.stage(),
                reason = error.code.as_str(),
                "crawl admission outcome"
            );
            request_failure_response(error)
        }
    }
}

fn admission_response(operation: &'static str, outcome: Result<AdmitOutcome, String>) -> Response {
    let (outcome_code, crawl_id) = match &outcome {
        Ok(AdmitOutcome::Created { crawl_id }) => ("created", Some(crawl_id.as_str())),
        Ok(AdmitOutcome::Existing { crawl_id }) => ("existing", Some(crawl_id.as_str())),
        Err(_) => ("rejected", None),
    };
    tracing::info!(
        operation,
        outcome = outcome_code,
        crawl_id,
        "crawl admission outcome"
    );
    match outcome {
        Ok(AdmitOutcome::Created { crawl_id }) => {
            Json(WireAdmit::Created { crawl_id }).into_response()
        }
        Ok(AdmitOutcome::Existing { crawl_id }) => {
            Json(WireAdmit::Existing { crawl_id }).into_response()
        }
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn admit(State(state): State<Arc<WorkerState>>, Json(body): Json<AdmitRequest>) -> Response {
    admission_response(
        "legacy",
        state
            .service
            .admit(
                &body.tenant,
                body.urls,
                body.config,
                body.idempotency_key,
                body.webhook_url,
            )
            .await,
    )
}

#[derive(Deserialize)]
struct ListQuery {
    tenant: String,
    #[serde(default = "default_crawl_limit")]
    limit: i64,
}

fn default_crawl_limit() -> i64 {
    50
}

#[derive(Serialize)]
struct CrawlList {
    crawls: Vec<CrawlSummary>,
}

/// Tenant list for the gateway. The public site never calls this route.
async fn list_crawls(
    State(state): State<Arc<WorkerState>>,
    Query(query): Query<ListQuery>,
) -> Response {
    if query.tenant.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, "tenant is required").into_response();
    }
    match state.service.list(&query.tenant, query.limit).await {
        Ok(crawls) => Json(CrawlList { crawls }).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn status(State(state): State<Arc<WorkerState>>, Path(id): Path<String>) -> Response {
    match state.service.header(&id).await {
        Ok(Some(header)) => {
            let progress = state.service.progress(&id).await.ok().flatten();
            Json(CrawlView {
                header,
                remaining: progress.as_ref().map(|item| item.remaining).unwrap_or(0),
                enqueued: progress.as_ref().map(|item| item.enqueued).unwrap_or(0),
                page_limit: progress.as_ref().map(|item| item.page_limit).unwrap_or(0),
            })
            .into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[derive(Deserialize)]
struct PageQuery {
    #[serde(default)]
    after: i64,
    #[serde(default = "default_limit")]
    limit: i64,
    #[serde(default = "default_include_html")]
    include_html: bool,
}

fn default_include_html() -> bool {
    true
}

fn default_limit() -> i64 {
    50
}

async fn list_pages(
    State(state): State<Arc<WorkerState>>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Response {
    // Each admitted response can retain up to 64 MiB of encoded JSON.
    static SLOTS: crawl4rs_async::sync::Semaphore = crawl4rs_async::sync::Semaphore::const_new(4);

    // Accept the regional maximum plus the gateway's pagination lookahead.
    if query.limit > crate::service::MAX_CRAWL_PAGES as i64 + 1 {
        return (StatusCode::BAD_REQUEST, "page list limit exceeds 101").into_response();
    }
    let Ok(permit) = SLOTS.try_acquire() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "page list capacity exhausted",
        )
            .into_response();
    };
    match state
        .service
        .encode_page_list(
            &id,
            query.after,
            query.limit,
            query.include_html,
            MAX_PAGE_LIST_RESPONSE_BYTES,
            permit,
        )
        .await
    {
        Ok(bytes) => (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            bytes,
        )
            .into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[derive(Deserialize)]
struct WaitPageQuery {
    #[serde(default)]
    include_html: bool,
    #[serde(default)]
    early_result: bool,
    wait_ms: Option<u64>,
}

fn trial_token_matches(state: &WorkerState, headers: &axum::http::HeaderMap) -> bool {
    let mut tokens = headers.get_all("x-internal-token").iter();
    let presented = tokens.next().and_then(|token| token.to_str().ok());
    tokens.next().is_none()
        && matches!((state.token.as_deref(), presented), (Some(expected), Some(actual))
            if !expected.is_empty() && bool::from(expected.as_bytes().ct_eq(actual.as_bytes())))
}

async fn relay_trial_result(
    State(state): State<Arc<WorkerState>>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Json(document): Json<crawl4rs_core::PageDocument>,
) -> StatusCode {
    if !trial_token_matches(&state, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    if state.service.relay_trial_result(&id, document) {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn notify_trial_committed(
    State(state): State<Arc<WorkerState>>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
) -> StatusCode {
    if !trial_token_matches(&state, &headers) {
        return StatusCode::UNAUTHORIZED;
    }
    if state
        .service
        .notify_trial_result(&id, crate::service::TrialResult::Committed)
    {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

async fn wait_single_page(
    State(state): State<Arc<WorkerState>>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<WaitPageQuery>,
) -> Response {
    if !trial_token_matches(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    static SLOTS: crawl4rs_async::sync::Semaphore = crawl4rs_async::sync::Semaphore::const_new(32);
    let Ok(_permit) = SLOTS.try_acquire() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let timeout = Duration::from_millis(query.wait_ms.unwrap_or(2_000).clamp(1, 315_000));
    let watching =
        query.early_result && !query.include_html && !state.service.approved_source_mode();
    let (outcome, early_result) = state
        .service
        .wait_page_with_notification(&id, timeout, query.include_html, watching, watching)
        .await;
    match outcome {
        Ok(document) => {
            let mut response = json_response(document).await;
            let headers = response.headers_mut();
            headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            if early_result {
                headers.insert("x-oxcrawl-trial-result", HeaderValue::from_static("early"));
            }
            response
        }
        Err(error) => request_failure_response(error),
    }
}

#[derive(Deserialize)]
struct AfterQuery {
    #[serde(default)]
    after: i64,
}

async fn events(
    State(state): State<Arc<WorkerState>>,
    Path(id): Path<String>,
    Query(query): Query<AfterQuery>,
) -> Response {
    static SLOTS: crawl4rs_async::sync::Semaphore = crawl4rs_async::sync::Semaphore::const_new(4);
    let Ok(permit) = SLOTS.try_acquire() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            "event poll capacity exhausted",
        )
            .into_response();
    };
    let Ok(mut events) = state.service.events_after(&id, query.after).await else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "events").into_response();
    };
    let mut terminal = false;
    if events.is_empty() {
        let Ok(header) = state.service.header(&id).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "status").into_response();
        };
        let Some(header) = header else {
            return StatusCode::NOT_FOUND.into_response();
        };
        terminal = header.status != "running";
        if !terminal {
            crawl4rs_async::sleep(Duration::from_millis(100)).await;
        }
        // Observe terminal state before the final read so the completion event
        // cannot be missed if another replica committed it between reads.
        let Ok(available) = state.service.events_after(&id, query.after).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "events").into_response();
        };
        events = available;
        terminal &= events.is_empty();
    }
    crawl4rs_core::run_cpu(move || {
        match encode_event_poll(
            EventPoll { events, terminal },
            MAX_EVENT_POLL_RESPONSE_BYTES,
        ) {
            Ok(bytes) => (
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                response_bytes(bytes, permit),
            )
                .into_response(),
            Err(error) if error.kind() == std::io::ErrorKind::FileTooLarge => (
                StatusCode::BAD_GATEWAY,
                "crawl event exceeds the response size limit",
            )
                .into_response(),
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "event poll encoding failed",
            )
                .into_response(),
        }
    })
    .await
}

fn encode_event_poll(poll: EventPoll, limit: usize) -> std::io::Result<Vec<u8>> {
    use std::io::{Error, ErrorKind};
    const OPEN: &[u8] = b"{\"events\":[";
    const MORE: &[u8] = b"],\"terminal\":false}";
    const END: &[u8] = b"],\"terminal\":true}";

    let mut terminal = poll.terminal;
    let reserved = if poll.events.is_empty() && terminal {
        END.len()
    } else {
        MORE.len()
    };
    let body_limit = limit.checked_sub(reserved).ok_or(ErrorKind::FileTooLarge)?;
    let mut output = BoundedOutput::new(body_limit);
    std::io::Write::write_all(&mut output, OPEN)?;
    for (index, event) in poll.events.into_iter().enumerate() {
        let before = output.len();
        let separator = if index == 0 {
            Ok(())
        } else {
            std::io::Write::write_all(&mut output, b",")
        };
        let written = separator
            .and_then(|()| serde_json::to_writer(&mut output, &event).map_err(Error::from));
        match written {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::FileTooLarge && index > 0 => {
                // Resume from the last complete event on the next poll.
                output.truncate(before);
                terminal = false;
                break;
            }
            Err(error) => return Err(error),
        }
    }
    let suffix = if terminal { END } else { MORE };
    let mut bytes = output.into_bytes();
    bytes
        .try_reserve_exact(suffix.len())
        .map_err(Error::other)?;
    bytes.extend_from_slice(suffix);
    Ok(bytes)
}

async fn cancel(State(state): State<Arc<WorkerState>>, Path(id): Path<String>) -> Response {
    match state.service.cancel(&id).await {
        Ok(true) => {
            Json(serde_json::json!({"crawl_id": id, "status": "cancelled"})).into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn artifact(State(state): State<Arc<WorkerState>>, Path(key): Path<String>) -> Response {
    match state.service.artifact(&key).await {
        Ok(Some(bytes)) => (StatusCode::OK, bytes).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

#[derive(Deserialize)]
struct TenantBody {
    tenant: String,
}

async fn purge_tenant(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<TenantBody>,
) -> Response {
    if body.tenant.is_empty() {
        return (StatusCode::BAD_REQUEST, "tenant").into_response();
    }
    if let Err(err) = state.service.purge_tenant(&body.tenant).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, err).into_response();
    }
    if let Some(usage) = &state.usage
        && let Err(err) = usage.forget(&body.tenant).await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, err).into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn legacy_run(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<RunRequest>,
) -> Response {
    let id = match state.service.legacy_submit(body.urls, body.config).await {
        Ok(id) => id,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };
    match legacy_results(&state.service, &id).await {
        Ok(results) => bounded_json_response(results, MAX_LEGACY_JSON_RESPONSE_BYTES).await,
        Err(err) => (StatusCode::BAD_GATEWAY, err).into_response(),
    }
}

async fn legacy_stream(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<RunRequest>,
) -> Response {
    let id = match state.service.legacy_submit(body.urls, body.config).await {
        Ok(id) => id,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };
    let deadline = crawl4rs_async::Instant::now() + LEGACY_WAIT;
    let stream = unfold(
        Some((
            state.service.clone(),
            id,
            0,
            std::collections::VecDeque::new(),
        )),
        move |state| async move {
            let (service, id, mut after, mut pending) = state?;
            loop {
                if let Some(result) = pending.pop_front() {
                    let line = crawl4rs_core::run_cpu(move || format!("{result}\n")).await;
                    return Some((
                        Ok::<String, std::io::Error>(line),
                        Some((service, id, after, pending)),
                    ));
                }
                let page = crawl4rs_async::timeout_at(deadline, async {
                    loop {
                        if let Some(page) =
                            service.legacy_next(&id, after, LEGACY_OUTPUT_BYTES).await?
                        {
                            return Ok::<_, String>(Some(page));
                        }
                        if service
                            .header(&id)
                            .await?
                            .is_none_or(|header| header.status != "running")
                        {
                            return service.legacy_next(&id, after, LEGACY_OUTPUT_BYTES).await;
                        }
                        crawl4rs_async::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await;
                match page {
                    Ok(Ok(Some((seq, results, _)))) => {
                        after = seq;
                        pending = results.into();
                    }
                    Ok(Ok(None)) => return None,
                    _ => {
                        return Some((
                            Err(std::io::Error::other("regional result stream unavailable")),
                            None,
                        ));
                    }
                }
            }
        },
    );
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(stream),
    )
        .into_response()
}

async fn legacy_submit(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<LegacyJobRequest>,
) -> Response {
    match state.service.legacy_submit(body.urls, body.config).await {
        Ok(job_id) => Json(LegacyJobCreated { job_id }).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn legacy_job(State(state): State<Arc<WorkerState>>, Path(id): Path<String>) -> Response {
    match state.service.legacy_job(&id).await {
        Ok(Some((status, results))) => {
            bounded_json_response(
                LegacyJob { status, results },
                MAX_LEGACY_JSON_RESPONSE_BYTES,
            )
            .await
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn llm(State(state): State<Arc<WorkerState>>, Json(body): Json<LlmRequest>) -> Response {
    let mut config = body.config;
    match config.content_purpose {
        crawl4rs_core::ContentPurpose::Collection | crawl4rs_core::ContentPurpose::AiInput => {
            config.content_purpose = crawl4rs_core::ContentPurpose::AiInput;
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                "the model endpoint uses content_purpose=ai_input",
            )
                .into_response();
        }
    }
    let id = match state.service.legacy_submit(vec![body.url], config).await {
        Ok(id) => id,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };
    let page = match legacy_results(&state.service, &id).await {
        Ok(page) => page,
        Err(err) => return (StatusCode::BAD_GATEWAY, err).into_response(),
    };
    let Some(source) = model_input_markdown(&page) else {
        return (
            StatusCode::FORBIDDEN,
            "no page content authorized for model input",
        )
            .into_response();
    };
    let prompt = format!("{}\n{source}", body.path);
    match state.llm.complete(&prompt).await {
        Ok(result) => json_response(LlmResponse { result, page }).await,
        Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
    }
}

fn model_input_markdown(pages: &[CrawlResult]) -> Option<&str> {
    let result = pages.first()?;
    let policy = result.policy.as_ref()?;
    (result.success
        && result
            .status_code
            .is_some_and(|status| (200..300).contains(&status))
        && policy.allowed
        && policy.purpose == crawl4rs_core::ContentPurpose::AiInput
        && policy
            .signals
            .permits(crawl4rs_core::ContentPurpose::AiInput)
        && policy.saving_mode == crawl4rs_core::SavingMode::Full
        && result
            .content_quality
            .as_ref()
            .is_some_and(|quality| !quality.truncated)
        && !result.markdown.raw.trim().is_empty())
    .then_some(result.markdown.raw.as_str())
}

async fn map_links(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<MapRequest>,
) -> Response {
    let sitemap = match body.sitemap.as_str() {
        "skip" => crawl4rs_core::SitemapMode::Skip,
        "only" => crawl4rs_core::SitemapMode::Only,
        _ => crawl4rs_core::SitemapMode::Include,
    };
    match state
        .service
        .map_links(
            &body.tenant,
            &body.url,
            body.search.as_deref(),
            body.limit,
            sitemap,
            body.include_subdomains,
        )
        .await
    {
        Ok(links) => json_response(MapResponse { links }).await,
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn parse_document(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<ParseRequest>,
) -> Response {
    use base64::Engine;
    let ParseRequest {
        content_type,
        name,
        bytes,
    } = body;
    let Ok(bytes) =
        crawl4rs_core::run_cpu(move || base64::engine::general_purpose::STANDARD.decode(bytes))
            .await
    else {
        return (StatusCode::BAD_REQUEST, "invalid base64").into_response();
    };
    match state
        .service
        .parse_document(&content_type, &name, &bytes)
        .await
    {
        Ok(markdown) => json_response(ParseResponse { markdown }).await,
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn preview_crawl(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<PreviewRequest>,
) -> Response {
    let mut preview = state.service.preview(&body.prompt);
    preview["url"] = serde_json::json!(body.url);
    Json(preview).into_response()
}

const LEGACY_WAIT: Duration = Duration::from_secs(300);

async fn legacy_results(service: &CrawlService, id: &str) -> Result<Vec<CrawlResult>, String> {
    crawl4rs_async::timeout(LEGACY_WAIT, async {
        loop {
            let header = service.header(id).await?.ok_or("missing regional job")?;
            match header.status.as_str() {
                "running" => crawl4rs_async::sleep(Duration::from_millis(100)).await,
                "done" => {
                    let (_, results) = service
                        .legacy_job(id)
                        .await?
                        .ok_or("missing regional job")?;
                    return crawl4rs_core::run_cpu(move || serde_json::from_value(results))
                        .await
                        .map_err(|err| err.to_string());
                }
                _ => return Err(format!("regional job {}", header.status)),
            }
        }
    })
    .await
    .map_err(|_| format!("regional job {id} is still pending"))?
}

#[cfg(test)]
mod response_tests {
    use super::{EventPoll, Response, bounded_json_response, encode_event_poll, json_response};
    use axum::http::{StatusCode, header::CONTENT_TYPE};
    use crawl4rs_control::CrawlEvent;
    use serde::{Serialize, Serializer};

    #[test]
    fn event_poll_keeps_complete_events_and_the_resume_sequence() {
        let event = |seq, text| CrawlEvent {
            seq,
            kind: "page".into(),
            body: serde_json::json!({"text": text}),
        };
        let first = event(7, "\n\n");
        let second = event(9, "\n\n");
        let expected = serde_json::to_vec(&EventPoll {
            events: vec![first.clone()],
            terminal: false,
        })
        .unwrap();
        let limit = expected.len();
        let bytes = encode_event_poll(
            EventPoll {
                events: vec![first.clone(), second.clone()],
                terminal: true,
            },
            limit,
        )
        .unwrap();
        assert_eq!(bytes, expected);
        let decoded: EventPoll = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.events.last().unwrap().seq, 7);
        assert!(!decoded.terminal);
        assert_eq!(
            encode_event_poll(
                EventPoll {
                    events: vec![first],
                    terminal: false
                },
                limit - 1
            )
            .unwrap_err()
            .kind(),
            std::io::ErrorKind::FileTooLarge,
        );
        let terminal = EventPoll {
            events: vec![],
            terminal: true,
        };
        let expected = serde_json::to_vec(&terminal).unwrap();
        assert_eq!(
            encode_event_poll(terminal, expected.len()).unwrap(),
            expected
        );
        let resumed = EventPoll {
            events: vec![second],
            terminal: false,
        };
        let bytes = encode_event_poll(resumed, limit).unwrap();
        let decoded: EventPoll = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.events[0].seq, 9);
    }

    #[tokio::test]
    async fn bounded_json_response_counts_encoded_bytes() {
        let response = bounded_json_response("\n", 4).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let body = axum::body::to_bytes(response.into_body(), 4).await.unwrap();
        assert_eq!(body, br#""\n""#.as_slice());

        let response = bounded_json_response("\n", 3).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = axum::body::to_bytes(response.into_body(), 128)
            .await
            .unwrap();
        assert_eq!(body, "regional operation exceeds the response size limit");
    }

    #[tokio::test]
    async fn worker_json_is_encoded_on_the_cpu_pool_with_the_json_content_type() {
        struct WorkerThread;

        impl Serialize for WorkerThread {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                assert!(
                    std::thread::current()
                        .name()
                        .is_some_and(|name| name.starts_with("oxcrawl-cpu-"))
                );
                serializer.serialize_str("worker payload")
            }
        }

        let response: Response = json_response(WorkerThread).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        let body = axum::body::to_bytes(response.into_body(), 64)
            .await
            .unwrap();
        assert_eq!(body, br#""worker payload""#.as_slice());
    }
}

#[cfg(test)]
mod page_query_tests {
    use super::PageQuery;

    #[test]
    fn html_reads_are_opt_out_for_existing_internal_clients() {
        let default: PageQuery = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(default.include_html);
        let markdown: PageQuery =
            serde_json::from_value(serde_json::json!({"include_html":false})).unwrap();
        assert!(!markdown.include_html);
    }
}

async fn publisher_command(
    State(state): State<Arc<WorkerState>>,
    Json(command): Json<crawl4rs_control::PublisherCommand>,
) -> Response {
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(4))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match crawl4rs_async::timeout(
        Duration::from_secs(15),
        state.service.jobs.publisher_ledger(command),
    )
    .await
    {
        Ok(Ok(v)) => Json(v).into_response(),
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn public_signing_directory(
    State(state): State<CrawlServiceState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let Some(document) = state.0.crawler.signing_key_document() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(authority) = document["identity"]
        .as_str()
        .and_then(|s| s.strip_prefix("https://"))
        .and_then(|s| s.strip_suffix('/'))
    else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if headers.get("host").and_then(|s| s.to_str().ok()) != Some(authority) {
        return StatusCode::MISDIRECTED_REQUEST.into_response();
    }
    static SLOTS: std::sync::OnceLock<crawl4rs_async::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| crawl4rs_async::sync::Semaphore::new(2))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match state.0.crawler.signing_directory().await {
        Ok((body, headers)) => {
            let mut response = body.into_response();
            response.headers_mut().insert(
                "content-type",
                axum::http::HeaderValue::from_static(
                    "application/http-message-signatures-directory+json",
                ),
            );
            response.headers_mut().insert(
                "cache-control",
                axum::http::HeaderValue::from_static("public, max-age=30"),
            );
            for (name, value) in headers {
                if let (Ok(name), Ok(value)) = (
                    axum::http::HeaderName::try_from(name),
                    axum::http::HeaderValue::try_from(value),
                ) {
                    response.headers_mut().insert(name, value);
                } else {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
            }
            response
        }
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
