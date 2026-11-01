//! HTTP API aligned with Crawl4AI's docker server: `/crawl`, `/html`, `/md`,
//! `/screenshot`, `/pdf`, `/llm/{path}`, and `/crawl/job`.

use async_trait::async_trait;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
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
    Router::new()
        .route("/health", get(health))
        .route("/crawl", post(crawl))
        .route("/crawl_stream", post(crawl_stream))
        .route("/html", post(html))
        .route("/md", post(markdown))
        .route("/screenshot", post(screenshot))
        .route("/pdf", post(pdf))
        .route("/llm/{path}", post(llm))
        .route("/crawl/job", post(create_job))
        .route("/crawl/job/{id}", get(read_job))
        .with_state(Arc::new(state))
}

pub async fn serve(addr: &str, state: AppState) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router(state)).await
}

async fn health() -> Json<Value> {
    Json(json!({"status": "ok"}))
}

async fn crawl(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let urls = urls_of(&body);
    let results = if urls.len() == 1 {
        state.crawler.arun(&urls[0], body.config).await
    } else {
        state.crawler.arun_many(&urls, body.config).await
    };
    Json(json!({"success": true, "results": results}))
}

async fn html(State(state): State<Arc<AppState>>, Json(mut body): Json<CrawlBody>) -> impl IntoResponse {
    body.config.extraction = ExtractionMode::None;
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let html = results.first().map(|r| r.html.clone()).unwrap_or_default();
    Json(json!({"html": html}))
}

async fn markdown(State(state): State<Arc<AppState>>, Json(body): Json<CrawlBody>) -> impl IntoResponse {
    let results = state.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
    let md = results.first().map(|r| r.markdown.raw.clone()).unwrap_or_default();
    let fit = results.first().map(|r| r.markdown.fit.clone()).unwrap_or_default();
    Json(json!({"markdown": md, "fit_markdown": fit}))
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
        let results = state2.crawler.arun(urls_of(&body).first().map(String::as_str).unwrap_or(""), body.config).await;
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
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let crawler = state.crawler.clone();
    let url = urls_of(&body).first().cloned().unwrap_or_default();
    tokio::spawn(async move {
        crawler.crawl_stream(&url, body.config, tx).await;
    });
    let mut lines = String::new();
    while let Some(result) = rx.recv().await {
        if let Ok(json) = serde_json::to_string(&result) {
            lines.push_str(&json);
            lines.push('\n');
        }
    }
    (StatusCode::OK, lines)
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
        };
        AppState {
            crawler: Arc::new(Crawler::from_pipeline(pipeline)),
            llm: Arc::new(FnLlm(|prompt: String| Ok(format!("{{\"echo\":{}}}", prompt.len())))),
            jobs: Arc::new(RwLock::new(HashMap::new())),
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
