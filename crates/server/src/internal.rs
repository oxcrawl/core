//! Worker HTTP. The public entry is the separate crawl4rs-gateway repository.

use crate::service::{AdmitOutcome, CrawlService, FetchOutcome};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{FromRef, Path, Query, State};
use axum::http::{Request, StatusCode};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use crawl4rs_control::CrawlSummary;
use crawl4rs_core::{CrawlResult, CrawlerRunConfig, LlmClient};
use crawl4rs_wire::{
    AdmitOutcome as WireAdmit, AdmitRequest, CrawlView, EventPoll, LegacyJob, LegacyJobCreated,
    LegacyJobRequest, LlmRequest, LlmResponse, MapRequest, MapResponse, PageList, PageRequest,
    PageResponse, ParseRequest, ParseResponse, PreviewRequest, RunRequest,
};
use futures_util::stream::unfold;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
pub trait TenantUsage: Send + Sync {
    async fn forget(&self, tenant: &str) -> Result<(), String>;
}

#[derive(Clone)]
pub struct WorkerState {
    pub service: Arc<CrawlService>,
    pub llm: Arc<dyn LlmClient>,
    pub token: Option<String>,
    pub usage: Option<Arc<dyn TenantUsage>>,
}

pub fn router(state: WorkerState) -> Router {
    let state = Arc::new(state);
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/internal/io", get(io_report))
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
        .route("/internal/pages", post(pages))
        .route("/internal/crawls", get(list_crawls).post(admit))
        .route("/internal/crawl", post(crawl))
        .route("/internal/batch/scrape", post(batch_scrape))
        .route("/internal/crawls/{id}", get(status))
        .route("/internal/crawls/{id}/pages", get(list_pages))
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
        .layer(from_fn_with_state(Arc::clone(&state), authorize))
        .with_state(state)
}

pub async fn serve(
    addr: &str,
    state: WorkerState,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
        })
        .await
}

#[derive(Clone)]
struct PublicSigningService(Arc<CrawlService>);
impl FromRef<Arc<WorkerState>> for PublicSigningService {
    fn from_ref(state: &Arc<WorkerState>) -> Self {
        Self(Arc::clone(&state.service))
    }
}
impl FromRef<Arc<CrawlService>> for PublicSigningService {
    fn from_ref(service: &Arc<CrawlService>) -> Self {
        Self(Arc::clone(service))
    }
}

/// Fetch replicas expose health and bounded public evidence reads, never crawl routes.
pub async fn serve_health(
    addr: &str,
    service: Arc<CrawlService>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let app = fetch_router(service);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
        })
        .await
}

fn fetch_router(service: Arc<CrawlService>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(fetch_ready))
        .route("/health/io", get(fetch_io_report))
        .route("/public/signing/origins", get(public_signing_origins))
        .route("/public/signing/records", get(public_signing_records))
        .route("/internal/signing/board", get(fetch_signing_board))
        .route("/public/signing/directory", get(public_signing_directory))
        .route("/public/signing/proof/{id}", get(public_signing_proof))
        .with_state(service)
}

async fn fetch_io_report(State(service): State<Arc<CrawlService>>) -> Json<serde_json::Value> {
    Json(service.crawler.io_report())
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
    State(state): State<PublicSigningService>,
    Query(query): Query<PublicOriginsQuery>,
) -> Response {
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(16))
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
    if raw.contains('@') || raw.contains("://") && !raw.starts_with("https://") {
        return true;
    }
    let host = raw
        .strip_prefix("https://")
        .unwrap_or(raw)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim_end_matches('/');
    host.is_empty() || (!host.contains('.') && host.parse::<std::net::IpAddr>().is_err())
}

async fn public_signing_records(
    State(state): State<PublicSigningService>,
    Query(query): Query<BoardQuery>,
) -> Response {
    if matches!(query.archive.as_str(), "1" | "true") {
        static ARCHIVE_SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> =
            std::sync::OnceLock::new();
        let Ok(_archive) = ARCHIVE_SLOTS
            .get_or_init(|| tokio::sync::Semaphore::new(8))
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
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(16))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    (
        [(axum::http::header::CACHE_CONTROL, "public, max-age=1")],
        Json(state.0.board.public_json()),
    )
        .into_response()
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
    (
        [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        Json(service.board.signed_json()),
    )
        .into_response()
}

async fn signing_board(State(state): State<Arc<WorkerState>>) -> Response {
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(8))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    (
        [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        Json(state.service.board.signed_json()),
    )
        .into_response()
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
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(4))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match tokio::time::timeout(
        Duration::from_secs(10),
        state
            .service
            .search_request_audits(query.url, query.from, query.to, query.after),
    )
    .await
    {
        Ok(Ok(result)) => Json(result).into_response(),
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

#[derive(Deserialize)]
struct PublicProofQuery {
    created: u64,
}
async fn public_signing_proof(
    State(state): State<PublicSigningService>,
    Path(id): Path<String>,
    Query(query): Query<PublicProofQuery>,
) -> Response {
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(16))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match tokio::time::timeout(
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
    match tokio::time::timeout(Duration::from_secs(2), check).await {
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
    use crawl4rs_control::{DirBlob, MemoryFrontier, SqliteJobs};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn request(addr: std::net::SocketAddr, path: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn readiness_reports_control_plane_failure_without_authentication() {
        let dir = tempfile::tempdir().unwrap();
        let database = dir.path().join("jobs.sqlite");
        let jobs = SqliteJobs::open(&database).unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::idle()),
            Arc::new(jobs),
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
            usage: None,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router(state)).await });
        let fetch_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fetch_addr = fetch_listener.local_addr().unwrap();
        let fetch_server =
            tokio::spawn(async move { axum::serve(fetch_listener, fetch_router(service)).await });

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
        rusqlite::Connection::open(database)
            .unwrap()
            .execute("DROP TABLE crawls", [])
            .unwrap();
        assert!(request(addr, "/ready").await.starts_with("HTTP/1.1 503"));
        assert!(
            request(fetch_addr, "/ready")
                .await
                .starts_with("HTTP/1.1 503")
        );
        assert!(request(addr, "/health").await.starts_with("HTTP/1.1 200"));
        server.abort();
        fetch_server.abort();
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
    // Existing tasks never migrate implicitly when a latency route changes.
    if let Some(id) = request
        .uri()
        .path()
        .strip_prefix("/internal/crawls/")
        .and_then(|path| path.split('/').next())
    {
        if let Some(owner) = crawl4rs_control::crawl_owner(id) {
            if crawl4rs_control::configured_region().as_deref() != Some(owner) {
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
        }
    }
    Ok(next.run(request).await)
}

async fn pages(State(state): State<Arc<WorkerState>>, Json(body): Json<PageRequest>) -> Response {
    match state
        .service
        .fetch_page(&body.tenant, body.config, &body.url)
        .await
    {
        Ok(FetchOutcome::Page(document)) => Json(PageResponse::Page { document }).into_response(),
        Ok(FetchOutcome::Remote { peer }) => Json(PageResponse::Remote { peer }).into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn crawl(State(state): State<Arc<WorkerState>>, Json(body): Json<AdmitRequest>) -> Response {
    let mut urls = body.urls.into_iter();
    let Some(url) = urls.next() else {
        return (
            StatusCode::BAD_REQUEST,
            "crawl requires exactly one seed URL",
        )
            .into_response();
    };
    if urls.next().is_some() {
        return (
            StatusCode::BAD_REQUEST,
            "crawl requires exactly one seed URL; use batch scrape for URL lists",
        )
            .into_response();
    }
    admission_response(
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

async fn batch_scrape(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<AdmitRequest>,
) -> Response {
    admission_response(
        state
            .service
            .batch_scrape(
                &body.tenant,
                body.urls,
                body.config,
                body.idempotency_key,
                body.webhook_url,
            )
            .await,
    )
}

fn admission_response(outcome: Result<AdmitOutcome, String>) -> Response {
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
    match state
        .service
        .admit(
            &body.tenant,
            body.urls,
            body.config,
            body.idempotency_key,
            body.webhook_url,
        )
        .await
    {
        Ok(AdmitOutcome::Created { crawl_id }) => {
            Json(WireAdmit::Created { crawl_id }).into_response()
        }
        Ok(AdmitOutcome::Existing { crawl_id }) => {
            Json(WireAdmit::Existing { crawl_id }).into_response()
        }
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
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
    match state
        .service
        .page_bodies(&id, query.after, query.limit, query.include_html)
        .await
    {
        Ok(pages) => Json(PageList { pages }).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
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
    let Ok(mut events) = state.service.events_after(&id, query.after).await else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "events").into_response();
    };
    if events.is_empty() {
        let running = state
            .service
            .header(&id)
            .await
            .ok()
            .flatten()
            .is_some_and(|header| header.status == "running");
        if running {
            let _ = tokio::time::timeout(
                std::time::Duration::from_millis(100),
                state.service.wait(&id),
            )
            .await;
            events = state
                .service
                .events_after(&id, query.after)
                .await
                .unwrap_or_default();
        }
    }
    let terminal = events.is_empty()
        && state
            .service
            .header(&id)
            .await
            .ok()
            .flatten()
            .is_some_and(|header| header.status != "running");
    Json(EventPoll { events, terminal }).into_response()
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
    if let Some(usage) = &state.usage {
        if let Err(err) = usage.forget(&body.tenant).await {
            return (StatusCode::INTERNAL_SERVER_ERROR, err).into_response();
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn legacy_run(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<RunRequest>,
) -> Response {
    Json(run_results(&state.service, body.urls, body.config).await).into_response()
}

async fn legacy_stream(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<RunRequest>,
) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let crawler = Arc::clone(&state.service.crawler);
    tokio::spawn(async move {
        if body.config.deep.is_some() || body.config.adaptive.is_some() {
            let url = body.urls.first().cloned().unwrap_or_default();
            crawler.crawl_stream(&url, body.config, tx).await;
            return;
        }
        let mut pages = crawler.arun_many_stream(&body.urls, body.config);
        while let Some(result) = pages.recv().await {
            if tx.send(result).await.is_err() {
                return;
            }
        }
    });
    let stream = unfold(rx, |mut rx| async move {
        let result = rx.recv().await?;
        let line = serde_json::to_string(&result).unwrap_or_else(|_| "{}".into());
        Some((
            Ok::<String, std::convert::Infallible>(format!("{line}\n")),
            rx,
        ))
    });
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
        Ok(Some((status, results))) => Json(LegacyJob { status, results }).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn llm(State(state): State<Arc<WorkerState>>, Json(body): Json<LlmRequest>) -> Response {
    let page = state.service.crawler.arun(&body.url, body.config).await;
    let prompt = page
        .first()
        .map(|result| format!("{}\n{}", body.path, result.markdown.raw))
        .unwrap_or_default();
    match state.llm.complete(&prompt).await {
        Ok(result) => Json(LlmResponse { result, page }).into_response(),
        Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
    }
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
        Ok(links) => Json(MapResponse { links }).into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

async fn parse_document(
    State(state): State<Arc<WorkerState>>,
    Json(body): Json<ParseRequest>,
) -> Response {
    use base64::Engine;
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(body.bytes.as_bytes()) else {
        return (StatusCode::BAD_REQUEST, "invalid base64").into_response();
    };
    match state
        .service
        .parse_document(&body.content_type, &body.name, &bytes)
        .await
    {
        Ok(markdown) => Json(ParseResponse { markdown }).into_response(),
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

async fn run_results(
    service: &CrawlService,
    urls: Vec<String>,
    config: CrawlerRunConfig,
) -> Vec<CrawlResult> {
    if urls.len() == 1 {
        service.crawler.arun(&urls[0], config).await
    } else {
        service.crawler.arun_many(&urls, config).await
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
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(4))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    match tokio::time::timeout(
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
    State(state): State<PublicSigningService>,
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
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(2))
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
