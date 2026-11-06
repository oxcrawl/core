//! Public resource API. The Crawl4AI-compatible routes stay on the same router.

use crate::meter::{http_status, MAX_PAGE_LIST};
use crate::service::{AdmitOutcome, FetchOutcome};
use crate::{AppState, Caller};
use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use crawl4rs_core::{
    artifact_owned, ArtifactRef, CrawlerRunConfig, DeepCrawlConfig, ExtractionMode, FetchMode, PageCard,
    PageDocument,
};
use futures_util::stream::unfold;
use http_body_util::Full;
use hyper::Request;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use utoipa::{OpenApi, ToSchema};

#[derive(OpenApi)]
#[openapi(
    info(title = "crawl4rs", version = "0.1.0"),
    paths(
        create_page,
        create_crawl,
        read_crawl,
        list_pages,
        crawl_events,
        cancel_crawl,
        read_artifact,
        delete_tenant
    ),
    components(schemas(
        PageBody,
        CrawlBody,
        CrawlCreated,
        CrawlStatusBody,
        PageCard,
        PageDocument,
        ArtifactRef
    ))
)]
pub struct ApiDoc;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct PageBody {
    pub url: String,
    #[serde(default)]
    pub fetch_mode: Option<String>,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default)]
    pub css_selector: Option<String>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub js_code: Vec<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub screenshot: bool,
    #[serde(default)]
    pub pdf: bool,
    #[serde(default)]
    pub instruction: Option<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CrawlBody {
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub urls: Vec<String>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub fetch_mode: Option<String>,
    #[serde(default)]
    pub max_depth: Option<u32>,
    #[serde(default)]
    pub max_pages: Option<usize>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CrawlCreated {
    pub crawl_id: String,
    pub status: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CrawlStatusBody {
    pub crawl_id: String,
    pub status: String,
    pub tenant: String,
    pub remaining: i64,
    pub enqueued: i64,
    pub page_limit: i64,
}

#[derive(Debug, Deserialize)]
pub struct PageQuery {
    #[serde(default)]
    pub after: i64,
    #[serde(default = "default_limit")]
    pub limit: i64,
}

fn default_limit() -> i64 {
    50
}

pub fn routes() -> axum::Router<Arc<AppState>> {
    axum::Router::new()
        .route("/v1/openapi.json", axum::routing::get(openapi))
        .route("/v1/pages", axum::routing::post(create_page))
        .route("/v1/crawls", axum::routing::post(create_crawl))
        .route("/v1/crawls/{id}", axum::routing::get(read_crawl))
        .route("/v1/crawls/{id}/pages", axum::routing::get(list_pages))
        .route("/v1/crawls/{id}/events", axum::routing::get(crawl_events))
        .route("/v1/crawls/{id}/cancel", axum::routing::post(cancel_crawl))
        .route("/v1/artifacts/{key}", axum::routing::get(read_artifact))
        .route("/v1/tenant", axum::routing::delete(delete_tenant))
}

#[utoipa::path(get, path = "/v1/openapi.json", responses((status = 200, description = "OpenAPI document")))]
async fn openapi() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

#[utoipa::path(
    post,
    path = "/v1/pages",
    request_body = PageBody,
    responses((status = 200, description = "One page", body = PageDocument))
)]
pub async fn create_page(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Json(body): Json<PageBody>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    let cfg = page_config(&body);
    match state.service.fetch_page(&tenant, cfg, &body.url).await {
        Ok(FetchOutcome::Page(document)) => Json(document).into_response(),
        Ok(FetchOutcome::Remote { peer }) => proxy(&peer, "/v1/pages", &headers, &tenant, &body).await,
        Err(err) => fail(err),
    }
}

#[utoipa::path(
    post,
    path = "/v1/crawls",
    request_body = CrawlBody,
    responses((status = 202, description = "Admitted", body = CrawlCreated))
)]
pub async fn create_crawl(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Json(body): Json<CrawlBody>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    let idem = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let urls = crawl_urls(&body);
    let cfg = crawl_config(&body);
    match state
        .service
        .admit(&tenant, urls, cfg, idem, body.webhook_url.clone())
        .await
    {
        Ok(AdmitOutcome::Created { crawl_id }) => (
            StatusCode::ACCEPTED,
            Json(CrawlCreated {
                crawl_id,
                status: "running".into(),
            }),
        )
            .into_response(),
        Ok(AdmitOutcome::Existing { crawl_id }) => (
            StatusCode::OK,
            Json(CrawlCreated {
                crawl_id,
                status: "running".into(),
            }),
        )
            .into_response(),
        Err(err) => fail(err),
    }
}

#[utoipa::path(
    get,
    path = "/v1/crawls/{id}",
    params(("id" = String, Path, description = "Crawl id")),
    responses((status = 200, description = "Crawl status", body = CrawlStatusBody))
)]
pub async fn read_crawl(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Path(id): Path<String>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    match state.service.header(&id).await {
        Ok(Some(header)) if header.tenant == tenant => {
            let progress = state.service.progress(&id).await.ok().flatten();
            Json(CrawlStatusBody {
                crawl_id: header.id,
                status: header.status,
                tenant: header.tenant,
                remaining: progress.as_ref().map(|item| item.remaining).unwrap_or(0),
                enqueued: progress.as_ref().map(|item| item.enqueued).unwrap_or(0),
                page_limit: progress.as_ref().map(|item| item.page_limit).unwrap_or(0),
            })
            .into_response()
        }
        Ok(_) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[utoipa::path(
    get,
    path = "/v1/crawls/{id}/pages",
    params(("id" = String, Path, description = "Crawl id")),
    responses((status = 200, description = "Pages"))
)]
pub async fn list_pages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Path(id): Path<String>,
    Query(query): Query<PageQuery>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    if require_tenant(&state, &id, &tenant).await.is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let limit = query.limit.clamp(1, MAX_PAGE_LIST);
    match state.service.pages(&id, query.after, limit).await {
        Ok(pages) => Json(json!({"pages": pages})).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[utoipa::path(
    get,
    path = "/v1/crawls/{id}/events",
    params(("id" = String, Path, description = "Crawl id")),
    responses((status = 200, description = "Server-sent events"))
)]
pub async fn crawl_events(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Path(id): Path<String>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    if require_tenant(&state, &id, &tenant).await.is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let after = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let service = Arc::clone(&state.service);
    let stream = unfold((after, false), move |(after, done)| {
        let service = Arc::clone(&service);
        let id = id.clone();
        async move {
            if done {
                return None;
            }
            let Ok(events) = service.events_after(&id, after).await else {
                return None;
            };
            if !events.is_empty() {
                let last = events.last().map(|event| event.seq).unwrap_or(after);
                let mut text = String::new();
                for event in events {
                    text.push_str(&format!(
                        "id: {}\nevent: {}\ndata: {}\n\n",
                        event.seq, event.kind, event.body
                    ));
                }
                return Some((Ok::<String, std::convert::Infallible>(text), (last, false)));
            }
            let terminal = service
                .header(&id)
                .await
                .ok()
                .flatten()
                .is_some_and(|header| header.status != "running");
            if terminal {
                return Some((Ok("event: end\ndata: {}\n\n".into()), (after, true)));
            }
            service.wait(&id).await;
            Some((Ok(String::new()), (after, false)))
        }
    });
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}

#[utoipa::path(
    post,
    path = "/v1/crawls/{id}/cancel",
    params(("id" = String, Path, description = "Crawl id")),
    responses((status = 200, description = "Cancel requested"))
)]
pub async fn cancel_crawl(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Path(id): Path<String>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    if require_tenant(&state, &id, &tenant).await.is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    match state.service.cancel(&id).await {
        Ok(true) => Json(json!({"crawl_id": id, "status": "cancelled"})).into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

#[utoipa::path(
    get,
    path = "/v1/artifacts/{key}",
    params(("key" = String, Path, description = "Content hash")),
    responses((status = 200, description = "Artifact bytes"))
)]
pub async fn read_artifact(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
    Path(key): Path<String>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    if !artifact_owned(&tenant, &key) {
        return StatusCode::NOT_FOUND.into_response();
    }
    match state.service.artifact(&key).await {
        Ok(Some(bytes)) => (StatusCode::OK, bytes).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, err).into_response(),
    }
}

pub fn page_config(body: &PageBody) -> CrawlerRunConfig {
    let mut cfg = CrawlerRunConfig::default();
    cfg.fetch_mode = fetch_mode(body.fetch_mode.as_deref());
    cfg.user_agent = body.user_agent.clone();
    cfg.css_selector = body.css_selector.clone();
    cfg.headers = body.headers.clone();
    cfg.js_code = body.js_code.clone();
    cfg.session_id = body.session_id.clone();
    cfg.screenshot = body.screenshot;
    cfg.pdf = body.pdf;
    if let Some(instruction) = &body.instruction {
        cfg.extraction = ExtractionMode::Llm {
            instruction: instruction.clone(),
            chunk_words: 800,
            overlap_words: 0,
            schema: None,
            chunking: crawl4rs_core::ChunkKind::Words,
            chunk_pattern: String::new(),
        };
    }
    cfg
}

pub fn crawl_config(body: &CrawlBody) -> CrawlerRunConfig {
    let mut cfg = CrawlerRunConfig::default();
    cfg.fetch_mode = fetch_mode(body.fetch_mode.as_deref());
    if body.max_depth.is_some() || body.max_pages.is_some() {
        cfg.deep = Some(DeepCrawlConfig {
            max_depth: body.max_depth.unwrap_or(1),
            max_pages: body.max_pages.unwrap_or(50),
            ..DeepCrawlConfig::default()
        });
    }
    cfg
}

pub fn crawl_urls(body: &CrawlBody) -> Vec<String> {
    if !body.urls.is_empty() {
        return body.urls.clone();
    }
    body.url.clone().into_iter().collect()
}

fn fetch_mode(value: Option<&str>) -> FetchMode {
    match value.unwrap_or("http") {
        "browser" => FetchMode::Browser,
        "auto" => FetchMode::Auto,
        _ => FetchMode::Http,
    }
}

#[utoipa::path(
    delete,
    path = "/v1/tenant",
    responses((status = 204, description = "Tenant crawls, pages, and artifacts deleted"))
)]
pub async fn delete_tenant(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<Caller>>,
) -> Response {
    let tenant = bound_tenant(&headers, caller);
    match state.service.purge_tenant(&tenant).await {
        Ok(()) => match state.billing.forget(&tenant).await {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
        },
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

fn fail(err: String) -> Response {
    let code = StatusCode::from_u16(http_status(&err)).unwrap_or(StatusCode::BAD_REQUEST);
    (code, err).into_response()
}

fn bound_tenant(headers: &HeaderMap, caller: Option<Extension<Caller>>) -> String {
    if let Some(Extension(caller)) = caller {
        return caller.tenant;
    }
    tenant_of(headers)
}

async fn require_tenant(state: &AppState, id: &str, tenant: &str) -> Result<(), ()> {
    match state.service.header(id).await {
        Ok(Some(header)) if header.tenant == tenant => Ok(()),
        _ => Err(()),
    }
}

fn tenant_of(headers: &HeaderMap) -> String {
    headers
        .get("x-tenant")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .unwrap_or("default")
        .to_string()
}

async fn proxy(peer: &str, path: &str, headers: &HeaderMap, tenant: &str, body: &PageBody) -> Response {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let payload = serde_json::to_vec(body).unwrap_or_default();
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(connector);
    let uri = format!("{}{path}", peer.trim_end_matches('/'));
    let mut builder = Request::builder().method("POST").uri(uri).header("x-tenant", tenant);
    for name in ["authorization", "x-api-token"] {
        if let Some(value) = headers.get(name) {
            builder = builder.header(name, value);
        }
    }
    let request = match builder
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(payload)))
    {
        Ok(request) => request,
        Err(err) => return (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
    };
    match client.request(request).await {
        Ok(response) => {
            let status = response.status();
            let bytes = http_body_util::BodyExt::collect(response.into_body())
                .await
                .map(|collected| collected.to_bytes())
                .unwrap_or_default();
            (status, bytes).into_response()
        }
        Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
    }
}
