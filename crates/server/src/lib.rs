//! HTTP API aligned with Crawl4AI's docker server: `/crawl`, `/html`, `/md`,
//! `/screenshot`, `/pdf`, `/llm/{path}`, and `/crawl/job`.

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{Request, StatusCode};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::unfold;
use crawl4rs::Crawler;
use crawl4rs_core::{CrawlError, CrawlerRunConfig, ExtractionMode, LlmClient};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

mod billing;
mod mcp;
mod meter;
mod service;
mod v1;


pub use mcp::{serve_mcp_http, serve_stdio};

pub use billing::Billing;
pub use service::{director_from_env, worker_role_from_env, CrawlService, WorkerRole};
pub use v1::ApiDoc;

#[derive(Clone)]
pub struct ApiKey {
    pub secret: String,
    pub tenant: String,
}

#[derive(Clone)]
pub struct Caller {
    pub tenant: String,
}

#[derive(Clone)]
pub struct AppState {
    pub service: Arc<CrawlService>,
    pub llm: Arc<dyn LlmClient>,
    pub token: Option<String>,
    pub keys: Vec<ApiKey>,
    pub public: bool,
    pub billing: Arc<Billing>,
}

impl AppState {
    pub fn crawler(&self) -> &Crawler {
        &self.service.crawler
    }
}

#[derive(Deserialize)]
pub struct CrawlBody {
    pub url: Option<String>,
    pub urls: Option<Vec<String>>,
    #[serde(flatten)]
    pub config: CrawlerRunConfig,
}

pub fn router(state: AppState) -> Router {
    let state = Arc::new(state);
    let mut app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics));
    if !state.public {
        let mcp = mcp::http_service(Arc::clone(&state.service));
        app = app
            .route("/crawl", post(crawl))
            .route("/crawl_stream", post(crawl_stream))
            .route("/html", post(html))
            .route("/md", post(markdown))
            .route("/screenshot", post(screenshot))
            .route("/pdf", post(pdf))
            .route("/execute_js", post(execute_js))
            .route("/llm/{path}", post(llm))
            .route("/crawl/job", post(create_job))
            .route("/crawl/job/{id}", get(read_job))
            .nest_service("/mcp", mcp);
    }
    app.merge(v1::routes())
        .layer(from_fn_with_state(state.clone(), authorize))
        .with_state(state)
}

async fn authorize(State(state): State<Arc<AppState>>, mut request: Request<Body>, next: Next) -> Result<Response, StatusCode> {
    let path = request.uri().path();
    if path == "/health" || path == "/v1/openapi.json" {
        return Ok(next.run(request).await);
    }
    let presented = presented_secret(&request);
    if !state.keys.is_empty() {
        let Some(secret) = presented else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        let Some(key) = state.keys.iter().find(|key| key_eq(&key.secret, &secret)) else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        request.extensions_mut().insert(Caller {
            tenant: key.tenant.clone(),
        });
        state.service.metrics.requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(next.run(request).await);
    }
    let Some(token) = &state.token else {
        state.service.metrics.requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(next.run(request).await);
    };
    if presented.as_deref().is_some_and(|value| key_eq(value, token)) {
        state.service.metrics.requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

fn presented_secret(request: &Request<Body>) -> Option<String> {
    let header = request
        .headers()
        .get("x-api-token")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if header.is_some() {
        return header;
    }
    request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::to_string)
}

fn key_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

pub async fn serve(addr: &str, state: AppState) -> std::io::Result<()> {
    let service = Arc::clone(&state.service);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            service.begin_shutdown();
            service.drain_inflight(std::time::Duration::from_secs(30)).await;
        })
        .await
}

async fn shutdown_signal() {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("sigterm");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

async fn metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        format!("{}{}", state.service.metrics_text(), state.billing.metrics_text()),
    )
}

async fn health() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

async fn crawl(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> Response {
    if body.config.stream {
        return crawl_stream(State(state), Json(body)).await.into_response();
    }
    let urls = urls_of(&body);
    let results = if urls.len() == 1 {
        state.service.crawler.arun(&urls[0], body.config).await
    } else {
        state.service.crawler.arun_many(&urls, body.config).await
    };
    Json(json!({"success": true, "results": results})).into_response()
}

async fn html(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.extraction = ExtractionMode::None;
    let results = state.service.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let html = results.first().map(|r| r.html.clone()).unwrap_or_default();
    Json(json!({"html": html}))
}

async fn markdown(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let results = state.service.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let markdown = results.first().map(|r| r.markdown.clone());
    let Some(markdown) = markdown else {
        return Json(json!({"markdown": ""}));
    };
    Json(json!({
        "markdown": markdown.raw,
        "markdown_with_citations": markdown.markdown_with_citations,
        "references_markdown": markdown.references_markdown,
        "fit_markdown": markdown.fit_markdown_api(),
        "fit_html": markdown.fit_html_api(),
    }))
}

async fn execute_js(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.fetch_mode = crawl4rs_core::FetchMode::Browser;
    let results = state.service.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let page = results.first();
    Json(json!({
        "success": page.map(|r| r.success).unwrap_or(false),
        "html": page.map(|r| r.html.clone()).unwrap_or_default(),
        "js_result": page.and_then(|r| r.js_result.clone()),
    }))
}

async fn screenshot(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.screenshot = true;
    let results = state.service.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let bytes = results.first().and_then(|r| r.screenshot.clone()).unwrap_or_default();
    (StatusCode::OK, bytes)
}

async fn pdf(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.pdf = true;
    let results = state.service.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let bytes = results.first().and_then(|r| r.pdf.clone()).unwrap_or_default();
    (StatusCode::OK, bytes)
}

async fn llm(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    Json(mut body): Json<CrawlBody>,
) -> impl IntoResponse {
    let instruction = body
        .config
        .bm25_query
        .clone()
        .unwrap_or_else(|| format!("extract {path}"));
    body.config.extraction = ExtractionMode::Llm {
        instruction,
        chunk_words: 800,
        overlap_words: 0,
        schema: None,
        chunking: crawl4rs::ChunkKind::Words,
        chunk_pattern: String::new(),
    };
    // Swap the pipeline extractor by calling the llm directly when the crawler
    // still has the disabled client. The endpoint returns the model output.
    let url = urls_of(&body).first().cloned().unwrap_or_default();
    let page = state.service.crawler.arun(&url, body.config.clone()).await;
    let prompt = page
        .first()
        .map(|r| format!("{path}\n{}", r.markdown.raw))
        .unwrap_or_default();
    match state.llm.complete(&prompt).await {
        Ok(text) => Json(json!({"path": path, "result": text, "page": page})).into_response(),
        Err(err) => (StatusCode::BAD_GATEWAY, err.to_string()).into_response(),
    }
}

async fn create_job(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    match state.service.legacy_submit(urls_of(&body), body.config).await {
        Ok(id) => Json(json!({"job_id": id})).into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn read_job(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> impl IntoResponse {
    match state.service.legacy_job(&id).await {
        Ok(Some((status, results))) => Json(json!({"status": status, "results": results})).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, "missing job").into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, err).into_response(),
    }
}

async fn crawl_stream(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let crawler = Arc::clone(&state.service.crawler);
    let urls = urls_of(&body);
    tokio::spawn(async move {
        if body.config.deep.is_some() || body.config.adaptive.is_some() {
            let url = urls.first().cloned().unwrap_or_default();
            crawler.crawl_stream(&url, body.config, tx).await;
            return;
        }
        let mut pages = crawler.arun_many_stream(&urls, body.config);
        while let Some(result) = pages.recv().await {
            if tx.send(result).await.is_err() {
                return;
            }
        }
    });
    let stream = unfold(rx, |mut rx| async move {
        let result = rx.recv().await?;
        let line = serde_json::to_string(&result).unwrap_or_else(|_| "{}".into());
        Some((Ok::<String, std::convert::Infallible>(format!("{line}\n")), rx))
    });
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(stream),
    )
}

fn urls_of(body: &CrawlBody) -> Vec<String> {
    if let Some(urls) = &body.urls {
        if !urls.is_empty() {
            return urls.clone();
        }
    }
    body.url.clone().into_iter().collect()
}

pub struct FnLlm<F>(pub F);

#[async_trait]
impl<F> LlmClient for FnLlm<F>
where
    F: Fn(String) -> Result<String, CrawlError> + Send + Sync,
{
    async fn complete(&self, prompt: &str) -> Result<String, CrawlError> {
        (self.0)(prompt.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use crawl4rs_core::*;
    use tower::ServiceExt;

    struct EchoFetch;

    #[async_trait]
    impl Fetcher for EchoFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: vec![],
                body: b"<html><head><title>T</title></head><body><h1>Hi</h1><p>Body text here.</p></body></html>".to_vec(),
                early_links: vec![],
                screenshot: Some(b"png".to_vec()),
                pdf: Some(b"pdf".to_vec()),
                js_result: None,
                ..FetchedPage::default()
            })
        }
    }

    fn state() -> AppState {
        let pipeline = Pipeline {
            http: Arc::new(EchoFetch),
            browser: Arc::new(EchoFetch),
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(crawl4rs_html::HtmlProcessor),
            extract: Arc::new(crawl4rs_extract::StrategyExtractor::new(Arc::new(DisabledLlm))),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: default_user_agent(),
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        AppState {
            service: test_service(Crawler::from_pipeline(pipeline), super::WorkerRole::All),
            llm: Arc::new(FnLlm(|prompt: String| Ok(format!("{{\"echo\":{}}}", prompt.len())))),
            token: None,
            keys: Vec::new(),
            public: false,
            billing: super::Billing::disabled(),
        }
    }

    fn test_service(crawler: Crawler, role: super::WorkerRole) -> Arc<super::CrawlService> {
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = crawl4rs_control::SqliteJobs::open(dir.join("jobs.sqlite")).unwrap();
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        Arc::new(super::CrawlService::new(
            Arc::new(crawler),
            Arc::new(jobs),
            Arc::new(blobs),
            Arc::new(crawl4rs_control::MemoryFrontier::new()),
            role,
            crawl4rs_core::HostDirector::single(),
            None,
        ))
    }

    #[tokio::test]
    async fn health_and_crawl() {
        let app = router(state());
        let response = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = serde_json::json!({
            "url": "https://example.com",
            "fetch_mode": "http",
            "cache_mode": "bypass"
        });
        let response = app
            .oneshot(
                Request::post("/md")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(value["markdown"].as_str().unwrap().contains("Hi"));
    }

    #[tokio::test]
    async fn v1_page_is_a_card_and_rejects_file_urls() {
        let app = router(state());
        let denied = app
            .clone()
            .oneshot(
                Request::post("/v1/pages")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"url":"file:///etc/passwd"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::BAD_REQUEST);
        let response = app
            .oneshot(
                Request::post("/v1/pages")
                    .header("content-type", "application/json")
                    .header("x-tenant", "acme")
                    .body(Body::from(r#"{"url":"https://example.com/hello"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(value["card"]["markdown"].as_str().unwrap().contains("Hi"));
        assert!(value["card"]["title"].as_str().unwrap().contains("T"));
        assert!(value.get("html").is_none());
        assert!(!value["artifacts"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn v1_crawl_admits_and_streams_a_page() {
        let app = router(state());
        let response = app
            .clone()
            .oneshot(
                Request::post("/v1/crawls")
                    .header("content-type", "application/json")
                    .header("idempotency-key", "once")
                    .body(Body::from(r#"{"urls":["https://example.com/a","https://example.com/b"]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(response.into_body(), 100_000).await.unwrap();
        let created: Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["crawl_id"].as_str().unwrap();
        let again = app
            .clone()
            .oneshot(
                Request::post("/v1/crawls")
                    .header("content-type", "application/json")
                    .header("idempotency-key", "once")
                    .body(Body::from(r#"{"urls":["https://example.com/a"]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(again.status(), StatusCode::OK);
        let mut saw_page = false;
        for _ in 0..50 {
            let response = app
                .clone()
                .oneshot(
                    Request::get(format!("/v1/crawls/{id}/pages"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let bytes = axum::body::to_bytes(response.into_body(), 1_000_000).await.unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            if value["pages"].as_array().unwrap().len() == 2 {
                saw_page = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(saw_page);
        let spec = app
            .oneshot(Request::get("/v1/openapi.json").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(spec.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn http_worker_rejects_the_browser_lane() {
        let pipeline = Pipeline {
            http: Arc::new(EchoFetch),
            browser: Arc::new(EchoFetch),
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(crawl4rs_html::HtmlProcessor),
            extract: Arc::new(crawl4rs_extract::StrategyExtractor::new(Arc::new(DisabledLlm))),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: default_user_agent(),
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let state = AppState {
            service: test_service(Crawler::from_pipeline(pipeline), super::WorkerRole::Http),
            llm: Arc::new(FnLlm(|prompt: String| Ok(prompt))),
            token: None,
            keys: Vec::new(),
            public: false,
            billing: super::Billing::disabled(),
        };
        let response = router(state)
            .oneshot(
                Request::post("/v1/pages")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"url":"https://example.com","fetch_mode":"browser"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn sharded_frontier_finishes_when_every_seed_is_acked() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = crawl4rs_control::SqliteJobs::open(dir.join("jobs.sqlite")).unwrap();
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        let pipeline = Pipeline {
            http: Arc::new(EchoFetch),
            browser: Arc::new(EchoFetch),
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(crawl4rs_html::HtmlProcessor),
            extract: Arc::new(crawl4rs_extract::StrategyExtractor::new(Arc::new(DisabledLlm))),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: default_user_agent(),
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let service = Arc::new(super::CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline)),
            Arc::new(jobs),
            Arc::new(blobs),
            frontier,
            super::WorkerRole::All,
            HostDirector::single(),
            None,
        ));
        let created = service
            .admit(
                "acme",
                vec!["https://example.com/a".into(), "https://example.com/b".into()],
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
        let crawl_id = match created {
            super::service::AdmitOutcome::Created { crawl_id } => crawl_id,
            super::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        for _ in 0..5 {
            if !service.drain_once(0).await {
                break;
            }
        }
        let header = service.header(&crawl_id).await.unwrap().unwrap();
        assert_eq!(header.status, "done");
        let progress = service.progress(&crawl_id).await.unwrap().unwrap();
        assert_eq!(progress.remaining, 0);
        assert_eq!(progress.enqueued, 2);
        assert_eq!(service.pages(&crawl_id, 0, 10).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn public_router_hides_compat_routes_and_isolates_tenants() {
        let mut state = state();
        state.public = true;
        state.keys = vec![
            super::ApiKey { secret: "key-a".into(), tenant: "a".into() },
            super::ApiKey { secret: "key-b".into(), tenant: "b".into() },
        ];
        let app = router(state);
        let hidden = app
            .clone()
            .oneshot(
                Request::post("/crawl")
                    .header("authorization", "Bearer key-a")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
        let created = app
            .clone()
            .oneshot(
                Request::post("/v1/crawls")
                    .header("authorization", "Bearer key-a")
                    .header("content-type", "application/json")
                    .header("x-tenant", "b")
                    .body(Body::from(r#"{"url":"https://example.com/isolated"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(created.into_body(), 100_000).await.unwrap();
        let created: Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["crawl_id"].as_str().unwrap();
        let denied = app
            .clone()
            .oneshot(
                Request::get(format!("/v1/crawls/{id}"))
                    .header("authorization", "Bearer key-b")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::NOT_FOUND);
        let allowed = app
            .oneshot(
                Request::get(format!("/v1/crawls/{id}"))
                    .header("authorization", "Bearer key-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(allowed.into_body(), 100_000).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["tenant"], "a");
    }

    #[tokio::test]
    async fn quota_rejects_another_page_without_writing_a_crawl() {
        let mut state = state();
        let billing = super::Billing::limited(4, 4, 1);
        billing.attach(Arc::get_mut(&mut state.service).expect("service is not shared"));
        state.billing = billing;
        let app = router(state);
        let body = r#"{"url":"https://example.com","fetch_mode":"http","cache_mode":"bypass"}"#;
        let first = app
            .clone()
            .oneshot(
                Request::post("/v1/pages")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let second = app
            .oneshot(
                Request::post("/v1/pages")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    }
}
