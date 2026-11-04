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
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub crawler: Arc<Crawler>,
    pub llm: Arc<dyn LlmClient>,
    pub jobs: Arc<RwLock<HashMap<String, Job>>>,
    pub token: Option<String>,
}

#[derive(Clone)]
pub struct Job {
    pub status: String,
    pub results: Vec<Value>,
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
    Router::new()
        .route("/health", get(health))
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
        .layer(from_fn_with_state(state.clone(), authorize))
        .with_state(state)
}

async fn authorize(State(state): State<Arc<AppState>>, request: Request<Body>, next: Next) -> Result<Response, StatusCode> {
    if request.uri().path() == "/health" {
        return Ok(next.run(request).await);
    }
    let Some(token) = &state.token else {
        return Ok(next.run(request).await);
    };
    let header = request
        .headers()
        .get("x-api-token")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.to_string());
    let bearer = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(|value| value.to_string());
    if header.as_deref() == Some(token) || bearer.as_deref() == Some(token) {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

pub async fn serve(addr: &str, state: AppState) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(state)).await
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
        state.crawler.arun(&urls[0], body.config).await
    } else {
        state.crawler.arun_many(&urls, body.config).await
    };
    Json(json!({"success": true, "results": results})).into_response()
}

async fn html(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.extraction = ExtractionMode::None;
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let html = results.first().map(|r| r.html.clone()).unwrap_or_default();
    Json(json!({"html": html}))
}

async fn markdown(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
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
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let page = results.first();
    Json(json!({
        "success": page.map(|r| r.success).unwrap_or(false),
        "html": page.map(|r| r.html.clone()).unwrap_or_default(),
        "js_result": page.and_then(|r| r.js_result.clone()),
    }))
}

async fn screenshot(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.screenshot = true;
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let bytes = results.first().and_then(|r| r.screenshot.clone()).unwrap_or_default();
    (StatusCode::OK, bytes)
}

async fn pdf(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.pdf = true;
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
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
    let page = state.crawler.arun(&url, body.config.clone()).await;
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
    let id = Uuid::new_v4().to_string();
    {
        let mut jobs = state.jobs.write().await;
        jobs.insert(id.clone(), Job { status: "running".into(), results: Vec::new() });
    }
    let state2 = state.clone();
    let id2 = id.clone();
    tokio::spawn(async move {
        let urls = urls_of(&body);
        let results = if urls.len() <= 1 {
            state2.crawler.arun(urls.first().map(String::as_str).unwrap_or(""), body.config).await
        } else {
            state2.crawler.arun_many(&urls, body.config).await
        };
        let values = serde_json::to_value(&results).unwrap_or(Value::Null);
        let mut jobs = state2.jobs.write().await;
        if let Some(job) = jobs.get_mut(&id2) {
            job.status = "done".into();
            job.results = vec![values];
        }
    });
    Json(json!({"job_id": id}))
}

async fn read_job(State(state): State<Arc<AppState>>, Path(id): Path<String>) -> impl IntoResponse {
    let jobs = state.jobs.read().await;
    match jobs.get(&id) {
        Some(job) => Json(json!({"status": job.status, "results": job.results})).into_response(),
        None => (StatusCode::NOT_FOUND, "missing job").into_response(),
    }
}

async fn crawl_stream(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let crawler = state.crawler.clone();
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

/// Keep a mutex import used by callers that share job maps outside axum.
#[allow(dead_code)]
fn _mutex() -> Mutex<()> {
    Mutex::new(())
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
            crawler: Arc::new(Crawler::from_pipeline(pipeline)),
            llm: Arc::new(FnLlm(|prompt: String| Ok(format!("{{\"echo\":{}}}", prompt.len())))),
            jobs: Arc::new(RwLock::new(HashMap::new())),
            token: None,
        }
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
}
