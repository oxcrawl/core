//! Worker HTTP. The public entry is the separate crawl4rs-gateway repository.

use crate::service::{AdmitOutcome, CrawlService, FetchOutcome, LEGACY_OUTPUT_BYTES};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRef, Path, Query, State};
use axum::http::{Request, StatusCode};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use crawl4rs_control::CrawlSummary;
use crawl4rs_core::{CrawlResult, LlmClient};
use crawl4rs_fetch_uring::{RingStreamConnection, RingStreamIngress, STREAM_INGRESS_CONNECTIONS};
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
        .route(
            "/public/signing/lookup",
            post(public_signing_lookup).layer(DefaultBodyLimit::max(256)),
        )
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
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    serve_ingress(
        open_http_ingress(addr)?,
        router(state),
        shutdown,
        Duration::from_secs(15),
    )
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
    shutdown: tokio::sync::watch::Receiver<bool>,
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
    let (stop, shutdown) = tokio::sync::watch::channel(false);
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
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    drain_time: Duration,
) -> std::io::Result<()> {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo, TokioTimer},
        server::conn::auto::Builder,
        service::TowerToHyperService,
    };

    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let mut connections = tokio::task::JoinSet::new();
    while !*shutdown.borrow() {
        tokio::select! {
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
                    let connection = builder.serve_connection_with_upgrades(TokioIo::new(io), service);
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
                });
            }
        }
    }
    ingress.stop_accepting();
    match tokio::time::timeout(drain_time, async {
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
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(fetch_ready))
        .route("/health/io", get(fetch_io_report))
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
    departure_board(&state.0, false).await
}

async fn departure_board(service: &CrawlService, signed: bool) -> Response {
    let cache = if signed {
        "private, no-store"
    } else {
        "public, max-age=1"
    };
    if service.frontier.is_distributed() {
        return match tokio::time::timeout(
            Duration::from_secs(2),
            service.jobs.recent_departure_board(signed),
        )
        .await
        {
            Ok(Ok(board)) => {
                ([(axum::http::header::CACHE_CONTROL, cache)], Json(board)).into_response()
            }
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        };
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
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(8))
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
#[serde(deny_unknown_fields)]
struct PublicSigningLookup {
    digest: String,
}

async fn public_signing_lookup(
    State(state): State<PublicSigningService>,
    Json(query): Json<PublicSigningLookup>,
) -> Response {
    if query.digest.len() != 64
        || !query.digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    static SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let Ok(_permit) = SLOTS
        .get_or_init(|| tokio::sync::Semaphore::new(8))
        .try_acquire()
    else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let result = match tokio::time::timeout(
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
    use crawl4rs_control::{DirBlob, MemoryFrontier, PostgresJobs};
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

    fn start_http_fixture(
        app: Router,
        drain: Duration,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::watch::Sender<bool>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let ingress = RingStreamIngress::start("127.0.0.1:0".parse().unwrap())
            .expect("mandatory Fetch ingress ring capabilities");
        let address = ingress.local_addr();
        let (stop, signal) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(serve_ingress(ingress, app, signal, drain));
        (address, stop, server)
    }

    async fn finish_http_fixture(server: tokio::task::JoinHandle<std::io::Result<()>>) {
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("Fetch ingress and its ring thread must exit")
            .unwrap()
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
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.write_all(b"st: fixture\r\n\r\n").await.unwrap();
        let mut first = Vec::new();
        let expected = br#"{"status":"ok"}"#;
        while !first.ends_with(expected) {
            let mut chunk = [0u8; 256];
            let n = tokio::time::timeout(Duration::from_secs(2), client.read(&mut chunk))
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
        tokio::time::timeout(Duration::from_secs(2), client.read_to_string(&mut second))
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
            let stream = tokio::time::timeout(Duration::from_secs(2), ingress.accept())
                .await
                .unwrap()
                .unwrap();
            admitted.push((socket, stream));
        }
        let extra = TcpStream::connect(address).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(80), ingress.accept())
                .await
                .is_err()
        );
        let (socket, RingStreamConnection { mut io, closed }) = admitted.pop().unwrap();
        drop(socket);
        let mut byte = [0u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), io.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        drop(io);
        tokio::time::timeout(Duration::from_secs(2), closed)
            .await
            .unwrap()
            .unwrap_err();
        let replacement = tokio::time::timeout(Duration::from_secs(2), ingress.accept())
            .await
            .unwrap()
            .unwrap();
        ingress.stop_accepting();
        ingress.cancel();
        tokio::time::timeout(Duration::from_secs(2), ingress.join())
            .await
            .unwrap()
            .unwrap();
        drop((extra, replacement, admitted));
    }

    #[tokio::test]
    async fn fetch_ingress_drains_and_cancels_at_deadline() {
        use tokio::sync::Notify;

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
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .unwrap();
            stop.send(true).unwrap();
            if complete {
                release.notify_one();
            }
            let mut response = String::new();
            tokio::time::timeout(Duration::from_secs(3), client.read_to_string(&mut response))
                .await
                .unwrap()
                .unwrap();
            if complete {
                assert!(response.ends_with("drained"));
            } else {
                assert!(response.is_empty());
            }
            finish_http_fixture(server).await;
            tokio::time::timeout(Duration::from_secs(1), cancelled.notified())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn fetch_ingress_cancels_pending_send_and_recovers() {
        let app = Router::new().route("/health", get(health)).route(
            "/large",
            get(|| async {
                let body = Body::from_stream(futures_util::stream::repeat(Ok::<
                    _,
                    std::convert::Infallible,
                >(
                    axum::body::Bytes::from_static(&[b'x'; 16 * 1024]),
                )));
                body
            }),
        );
        let (address, stop, server) = start_http_fixture(app, Duration::from_millis(150));
        let mut reader = tokio::net::TcpStream::connect(address).await.unwrap();
        reader
            .write_all(b"GET /large HTTP/1.1\r\nHost: fixture\r\n\r\n")
            .await
            .unwrap();
        let mut first = [0u8; 12];
        tokio::time::timeout(Duration::from_secs(2), reader.read_exact(&mut first))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&first, b"HTTP/1.1 200");
        // The client abandons a streaming response with unread data.
        drop(reader);
        let health = tokio::time::timeout(Duration::from_secs(2), request(address, "/health"))
            .await
            .unwrap();
        assert!(health.starts_with("HTTP/1.1 200"));

        let mut slow = tokio::net::TcpStream::connect(address).await.unwrap();
        slow.write_all(b"GET /large HTTP/1.1\r\nHost: fixture\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), slow.read_exact(&mut first))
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
    // Existing tasks never migrate implicitly when a latency route changes.
    let path = request.uri().path();
    if let Some(id) = path
        .strip_prefix("/internal/crawls/")
        .or_else(|| path.strip_prefix("/internal/legacy/jobs/"))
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
        Ok(FetchOutcome::Page(document)) => Json(PageResponse::Page { document }).into_response(),
        Ok(FetchOutcome::Remote { peer }) => Json(PageResponse::Remote { peer }).into_response(),
        Err(error) => {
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
    }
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

async fn batch_scrape(
    State(state): State<Arc<WorkerState>>,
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
    admission_response(
        "batch_scrape",
        state
            .service
            .admit_scrape(&tenant, urls, config, idempotency_key, webhook_url)
            .await,
    )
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
    let mut terminal = false;
    if events.is_empty() {
        let Ok(header) = state.service.header(&id).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "status").into_response();
        };
        let status = header.as_ref().map(|row| row.status.as_str());
        terminal = status.is_some_and(|status| status != "running");
        if status == Some("running") {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Observe terminal state before the final read so the completion event
        // cannot be missed if another replica committed it between reads.
        let Ok(available) = state.service.events_after(&id, query.after).await else {
            return (StatusCode::INTERNAL_SERVER_ERROR, "events").into_response();
        };
        events = available;
        terminal &= events.is_empty();
    }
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
    let id = match state.service.legacy_submit(body.urls, body.config).await {
        Ok(id) => id,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };
    match legacy_results(&state.service, &id).await {
        Ok(results) => Json(results).into_response(),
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
    let deadline = tokio::time::Instant::now() + LEGACY_WAIT;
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
                    return Some((
                        Ok::<String, std::io::Error>(format!("{result}\n")),
                        Some((service, id, after, pending)),
                    ));
                }
                let page = tokio::time::timeout_at(deadline, async {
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
                        tokio::time::sleep(Duration::from_millis(100)).await;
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
        Ok(Some((status, results))) => Json(LegacyJob { status, results }).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn llm(State(state): State<Arc<WorkerState>>, Json(body): Json<LlmRequest>) -> Response {
    let id = match state
        .service
        .legacy_submit(vec![body.url], body.config)
        .await
    {
        Ok(id) => id,
        Err(err) => return (StatusCode::BAD_REQUEST, err).into_response(),
    };
    let page = match legacy_results(&state.service, &id).await {
        Ok(page) => page,
        Err(err) => return (StatusCode::BAD_GATEWAY, err).into_response(),
    };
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

const LEGACY_WAIT: Duration = Duration::from_secs(300);

async fn legacy_results(service: &CrawlService, id: &str) -> Result<Vec<CrawlResult>, String> {
    tokio::time::timeout(LEGACY_WAIT, async {
        loop {
            let header = service.header(id).await?.ok_or("missing regional job")?;
            match header.status.as_str() {
                "running" => tokio::time::sleep(Duration::from_millis(100)).await,
                "done" => {
                    let (_, results) = service
                        .legacy_job(id)
                        .await?
                        .ok_or("missing regional job")?;
                    return serde_json::from_value(results).map_err(|err| err.to_string());
                }
                _ => return Err(format!("regional job {}", header.status)),
            }
        }
    })
    .await
    .map_err(|_| format!("regional job {id} is still pending"))?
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
