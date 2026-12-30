//! Built-in browser Web Console and streaming Fetch/Crawl HTTP API.

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Redirect, Response};
use axum::routing::{get, post};
use futures_util::Stream;
use url::Url;

use crate::history::{PageTraceSummary, now_unix_ms};
use crate::timing::{CrawlTimingSummary, ProgressEvent, elapsed_ms};
use crate::{
    CrawlFinished, CrawlQuery, CrawlSiteResult, LocalEngine, PageQuery, batch_size, browser_status,
    crawl_collect_with_events, crawl_limits, fetch_page_with_options, fetch_pages_with_source,
    page_timeout_ms, parse_crawl_fetch_mode, parse_fetch_mode, parse_wait_for_selector,
    parse_wait_ms, require_http_url, trim_crawl_markdown,
};

const INDEX_HTML: &str = include_str!("web/index.html");

struct ReceiverStream<T>(tokio::sync::mpsc::Receiver<T>);

impl<T> Stream for ReceiverStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

pub(crate) fn web_public_routes(engine: LocalEngine, auth_required: bool) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/ui", get(|| async { Redirect::temporary("/") }))
        .route(
            "/api/info",
            get(move || {
                let engine = engine.clone();
                async move {
                    let browser = browser_status();
                    Json(serde_json::json!({
                        "version": env!("CARGO_PKG_VERSION"),
                        "io_driver": engine.driver(),
                        "browser_available": browser != "none",
                        "browser": browser,
                        "auth_required": auth_required,
                        "uptime_secs": engine.stats().uptime_secs(),
                    }))
                }
            }),
        )
}

pub(crate) fn web_protected_routes(engine: LocalEngine) -> Router {
    let read_routes = Router::new().route(
        "/api/history",
        get({
            let engine = engine.clone();
            move || {
                let engine = engine.clone();
                async move {
                    Json(serde_json::json!({
                        "records": engine.stats().history().snapshot(),
                    }))
                }
            }
        }),
    );

    let write_routes = Router::new()
        .route(
            "/api/history/clear",
            post({
                let engine = engine.clone();
                move || {
                    let engine = engine.clone();
                    async move {
                        engine.stats().history().clear();
                        Json(serde_json::json!({ "cleared": true }))
                    }
                }
            }),
        )
        .route(
            "/api/fetch",
            post({
                let engine = engine.clone();
                move |Json(payload): Json<WebFetchRequest>| {
                    let engine = engine.clone();
                    async move { handle_fetch(engine, payload).await }
                }
            }),
        )
        .route(
            "/api/crawl",
            post(move |Json(payload): Json<WebCrawlRequest>| {
                let engine = engine.clone();
                async move { handle_crawl(engine, payload).await }
            }),
        )
        .layer(axum::middleware::from_fn(verify_same_origin));

    read_routes.merge(write_routes)
}

async fn serve_index() -> Response {
    let mut response = (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        INDEX_HTML,
    )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    response
}

async fn verify_same_origin(request: Request, next: Next) -> Response {
    let Some(origin_header) = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return next.run(request).await;
    };
    let host_header = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if origin_matches_host(origin_header, host_header) {
        next.run(request).await
    } else {
        (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "cross-origin request blocked",
            })),
        )
            .into_response()
    }
}

fn origin_matches_host(origin: &str, host: &str) -> bool {
    let host = host.trim();
    if host.is_empty() {
        return false;
    }
    let Ok(parsed) = Url::parse(origin) else {
        return false;
    };
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return false;
    }
    let Some(origin_host) = parsed.host_str() else {
        return false;
    };
    let formatted_host = if origin_host.contains(':') {
        format!("[{origin_host}]")
    } else {
        origin_host.to_owned()
    };
    let origin_authority = match parsed.port() {
        Some(port) => format!("{formatted_host}:{port}"),
        None => formatted_host.clone(),
    };
    if origin_authority.eq_ignore_ascii_case(host) {
        return true;
    }
    let default_port = match parsed.scheme() {
        "http" => 80,
        "https" => 443,
        _ => return false,
    };
    let with_default = format!("{formatted_host}:{default_port}");
    with_default.eq_ignore_ascii_case(host) || formatted_host.eq_ignore_ascii_case(host)
}

fn default_http_mode() -> String {
    "http".to_owned()
}

fn default_auto_mode() -> String {
    "auto".to_owned()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, serde::Deserialize)]
struct WebFetchRequest {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    urls: Vec<String>,
    #[serde(default = "default_http_mode")]
    fetch_mode: String,
    #[serde(default)]
    page_timeout_ms: Option<u64>,
    #[serde(default)]
    user_agent: Option<String>,
    #[serde(default)]
    wait_ms: Option<u64>,
    #[serde(default)]
    wait_for_selector: Option<String>,
    #[serde(default = "default_true")]
    stream: bool,
}

#[derive(Debug, serde::Deserialize)]
struct WebCrawlRequest {
    url: String,
    #[serde(default = "default_auto_mode")]
    fetch_mode: String,
    #[serde(default)]
    page_timeout_ms: Option<u64>,
    #[serde(default)]
    user_agent: Option<String>,
    #[serde(default)]
    wait_ms: Option<u64>,
    #[serde(default)]
    wait_for_selector: Option<String>,
    #[serde(default)]
    max_depth: Option<u32>,
    #[serde(default)]
    max_pages: Option<u64>,
    #[serde(default)]
    deadline_ms: Option<u64>,
    #[serde(default)]
    include_paths: Vec<String>,
    #[serde(default)]
    exclude_paths: Vec<String>,
    #[serde(default = "default_true")]
    stream: bool,
}

fn bad_request(message: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "error": message.into() })),
    )
        .into_response()
}

fn sse_event(name: &str, payload: &impl serde::Serialize) -> Event {
    let data = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_owned());
    Event::default().event(name).data(data)
}

async fn handle_fetch(engine: LocalEngine, req: WebFetchRequest) -> Response {
    let fetch_mode = match parse_fetch_mode(&req.fetch_mode) {
        Ok(mode) => mode,
        Err(error) => return bad_request(error),
    };
    let timeout = match page_timeout_ms(req.page_timeout_ms) {
        Ok(timeout) => timeout,
        Err(error) => return bad_request(error),
    };
    let wait_ms = match parse_wait_ms(req.wait_ms) {
        Ok(wait_ms) => wait_ms,
        Err(error) => return bad_request(error),
    };
    let wait_for_selector = match parse_wait_for_selector(req.wait_for_selector) {
        Ok(selector) => selector,
        Err(error) => return bad_request(error),
    };
    let policy = match engine.policy().with_call(req.user_agent) {
        Ok(policy) => policy,
        Err(error) => return bad_request(error),
    };

    let mut urls = req.urls;
    if let Some(single) = req.url {
        let trimmed = single.trim();
        if !trimmed.is_empty() && urls.is_empty() {
            urls.push(trimmed.to_owned());
        }
    }
    if let Err(error) = batch_size(urls.len()) {
        return bad_request(error);
    }
    if urls.len() == 1
        && let Err(error) = require_http_url(&urls[0])
    {
        return bad_request(error);
    }

    let queries: Vec<PageQuery> = urls
        .into_iter()
        .map(|url| {
            PageQuery::from_policy(url, fetch_mode, timeout, &policy)
                .with_wait(wait_ms, wait_for_selector.clone())
        })
        .collect();

    if !req.stream {
        if queries.len() == 1 {
            let query = queries.into_iter().next().expect("one query");
            let page = fetch_page_with_options(&engine, query, "web", None).await;
            return Json(page).into_response();
        }
        let pages = fetch_pages_with_source(&engine, queries, "web").await;
        return Json(pages).into_response();
    }

    let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(128);
    tokio::spawn(async move {
        let started = Instant::now();
        if queries.len() == 1 {
            let query = queries.into_iter().next().expect("one query");
            let _ = sse_tx
                .send(Ok(sse_event(
                    "fetch_started",
                    &serde_json::json!({
                        "url": query.url,
                        "mode": match query.fetch_mode {
                            crate::LocalFetchMode::Http => "http",
                            crate::LocalFetchMode::Browser => "browser",
                        },
                    }),
                )))
                .await;
            let (progress_tx, mut progress_rx) = tokio::sync::mpsc::channel::<ProgressEvent>(64);
            let sse_forward = sse_tx.clone();
            let forward_task = tokio::spawn(async move {
                while let Some(event) = progress_rx.recv().await {
                    if sse_forward
                        .send(Ok(sse_event("stage", &event)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let page = fetch_page_with_options(&engine, query, "web", Some(progress_tx)).await;
            let _ = forward_task.await;
            let _ = sse_tx
                .send(Ok(sse_event(
                    "page",
                    &serde_json::json!({
                        "index": 0,
                        "page": page,
                    }),
                )))
                .await;
            let _ = sse_tx
                .send(Ok(sse_event(
                    "done",
                    &serde_json::json!({
                        "total_ms": elapsed_ms(started),
                        "pages_total": 1,
                    }),
                )))
                .await;
        } else {
            let total = queries.len();
            let _ = sse_tx
                .send(Ok(sse_event(
                    "fetch_started",
                    &serde_json::json!({
                        "count": total,
                    }),
                )))
                .await;
            let pages = fetch_pages_with_source(&engine, queries, "web").await;
            for (index, page) in pages.into_iter().enumerate() {
                if sse_tx
                    .send(Ok(sse_event(
                        "page",
                        &serde_json::json!({
                            "index": index,
                            "page": page,
                        }),
                    )))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let _ = sse_tx
                .send(Ok(sse_event(
                    "done",
                    &serde_json::json!({
                        "total_ms": elapsed_ms(started),
                        "pages_total": total,
                    }),
                )))
                .await;
        }
    });

    Sse::new(ReceiverStream(sse_rx))
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn handle_crawl(engine: LocalEngine, req: WebCrawlRequest) -> Response {
    let fetch_mode = match parse_crawl_fetch_mode(&req.fetch_mode) {
        Ok(mode) => mode,
        Err(error) => return bad_request(error),
    };
    let timeout = match page_timeout_ms(req.page_timeout_ms) {
        Ok(timeout) => timeout,
        Err(error) => return bad_request(error),
    };
    let wait_ms = match parse_wait_ms(req.wait_ms) {
        Ok(wait_ms) => wait_ms,
        Err(error) => return bad_request(error),
    };
    let wait_for_selector = match parse_wait_for_selector(req.wait_for_selector) {
        Ok(selector) => selector,
        Err(error) => return bad_request(error),
    };
    let (max_depth, max_pages, deadline_ms) =
        match crawl_limits(req.max_depth, req.max_pages, req.deadline_ms) {
            Ok(limits) => limits,
            Err(error) => return bad_request(error),
        };
    let policy = match engine.policy().with_call(req.user_agent) {
        Ok(policy) => policy,
        Err(error) => return bad_request(error),
    };
    let query = match CrawlQuery::new(
        req.url.trim().to_owned(),
        fetch_mode,
        timeout,
        policy.user_agent.clone(),
        max_depth,
        max_pages,
        deadline_ms,
        req.include_paths,
        req.exclude_paths,
    ) {
        Ok(query) => query
            .with_policy(&policy)
            .with_wait(wait_ms, wait_for_selector),
        Err(error) => return bad_request(error),
    };

    if !req.stream {
        let mut pages = Vec::new();
        let finished = crawl_collect_with_events(&engine, query, "web", None, |event| {
            pages.push(event.page);
        })
        .await;
        trim_crawl_markdown(&mut pages);
        return Json(CrawlSiteResult {
            pages,
            pending_urls: finished.pending_urls,
            stop_reason: finished.stop_reason,
            timing: finished.timing,
        })
        .into_response();
    }

    let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(128);
    tokio::spawn(async move {
        let url = query.url().to_owned();
        let mode = query.mode_name().to_owned();
        let started_at_unix_ms = now_unix_ms();
        let started = Instant::now();
        let _active = engine.stats().start_crawl();
        let _ = sse_tx
            .send(Ok(sse_event(
                "crawl_started",
                &serde_json::json!({
                    "url": url,
                    "mode": mode,
                    "max_depth": query.max_depth(),
                    "max_pages": query.max_pages(),
                    "deadline_ms": query.deadline_ms(),
                }),
            )))
            .await;

        let (progress_tx, mut progress_rx) = tokio::sync::mpsc::channel::<ProgressEvent>(128);
        let (mut pages_rx, done_rx) = engine.jobs.begin_crawl(query, Some(progress_tx)).await;

        let mut trace_pages = Vec::new();
        let mut index = 0usize;
        let mut pages_closed = false;
        let mut progress_closed = false;
        let mut cancelled = false;

        while !(pages_closed && progress_closed) {
            tokio::select! {
                maybe_page = pages_rx.recv(), if !pages_closed => {
                    match maybe_page {
                        Some(event) => {
                            engine.stats().record_crawl_page();
                            trace_pages.push(PageTraceSummary {
                                url: event.page.url.clone(),
                                final_url: event.page.final_url.clone(),
                                depth: event.depth,
                                started_offset_ms: event.started_offset_ms,
                                success: event.page.success,
                                status_code: event.page.status_code,
                                failure_code: event.page.failure_code.clone(),
                                message: event.page.message.clone(),
                                markdown_bytes: event.page.markdown.len(),
                                timing: event.page.timing.clone(),
                            });
                            let sent = sse_tx
                                .send(Ok(sse_event(
                                    "page",
                                    &serde_json::json!({
                                        "index": index,
                                        "depth": event.depth,
                                        "started_offset_ms": event.started_offset_ms,
                                        "page": event.page,
                                    }),
                                )))
                                .await;
                            index += 1;
                            if sent.is_err() {
                                cancelled = true;
                                break;
                            }
                        }
                        None => pages_closed = true,
                    }
                }
                maybe_stage = progress_rx.recv(), if !progress_closed => {
                    match maybe_stage {
                        Some(stage) => {
                            if sse_tx.send(Ok(sse_event("stage", &stage))).await.is_err() {
                                cancelled = true;
                                break;
                            }
                        }
                        None => progress_closed = true,
                    }
                }
            }
        }

        drop(pages_rx);
        drop(progress_rx);

        let finished = done_rx.await.unwrap_or(CrawlFinished {
            pending_urls: Vec::new(),
            stop_reason: if cancelled {
                "cancelled".to_owned()
            } else {
                "frontier_empty".to_owned()
            },
            seed_success: false,
            timing: None,
        });
        let stop_reason = if cancelled {
            "cancelled".to_owned()
        } else {
            finished.stop_reason.clone()
        };
        let summary = finished.timing.clone().unwrap_or_else(|| {
            let succeeded = trace_pages.iter().filter(|page| page.success).count();
            CrawlTimingSummary {
                total_ms: elapsed_ms(started),
                sitemap_ms: 0.0,
                sitemap_urls_found: 0,
                pages_total: trace_pages.len(),
                pages_succeeded: succeeded,
                pages_failed: trace_pages.len().saturating_sub(succeeded),
                upgraded_to_browser: 0,
            }
        });

        engine.stats().record_crawl_finish(&stop_reason);
        engine.stats().history().record_crawl(
            "web",
            &url,
            &mode,
            finished.seed_success,
            &stop_reason,
            summary.clone(),
            trace_pages,
            started_at_unix_ms,
        );

        if !cancelled {
            let _ = sse_tx
                .send(Ok(sse_event(
                    "done",
                    &serde_json::json!({
                        "stop_reason": stop_reason,
                        "seed_success": finished.seed_success,
                        "pending_urls": finished.pending_urls,
                        "timing": summary,
                    }),
                )))
                .await;
        }
    });

    Sse::new(ReceiverStream(sse_rx))
        .keep_alive(KeepAlive::default())
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::time::Duration;

    use super::*;
    use crate::{LocalMcp, serve_mcp_http};

    #[test]
    fn origin_matching_allows_same_host_and_rejects_cross_origin() {
        assert!(origin_matches_host(
            "http://127.0.0.1:8765",
            "127.0.0.1:8765"
        ));
        assert!(origin_matches_host(
            "http://localhost:8765",
            "localhost:8765"
        ));
        assert!(origin_matches_host("http://oxcrawl.lan", "oxcrawl.lan:80"));
        assert!(origin_matches_host(
            "https://oxcrawl.lan",
            "oxcrawl.lan:443"
        ));
        assert!(!origin_matches_host(
            "https://evil.example",
            "127.0.0.1:8765"
        ));
        assert!(!origin_matches_host("null", "127.0.0.1:8765"));
        assert!(!origin_matches_host(
            "http://127.0.0.1:9999",
            "127.0.0.1:8765"
        ));
    }

    fn start_fixture_site() -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().take(12) {
                let Ok(mut stream) = stream else { break };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                let response = match path {
                    "/redirect" => format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{addr}/target\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    ),
                    "/target" => {
                        let body = "<html><body><h1>Target</h1><p>Redirected content here</p><a href=\"/sub\">Sub</a></body></html>";
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    "/sub" => {
                        let body =
                            "<html><body><h1>Subpage</h1><p>Linked page content</p></body></html>";
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    "/sitemap.xml" => {
                        let body =
                            format!("<urlset><url><loc>http://{addr}/sub</loc></url></urlset>");
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    _ => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_owned(),
                };
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (addr, handle)
    }

    fn http_exchange(
        addr: SocketAddr,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&str>,
    ) -> (u16, String, String) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let body_bytes = body.unwrap_or("").as_bytes();
        let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
        for (k, v) in headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        if body.is_some() {
            req.push_str(&format!(
                "Content-Type: application/json\r\nContent-Length: {}\r\n",
                body_bytes.len()
            ));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        if !body_bytes.is_empty() {
            stream.write_all(body_bytes).unwrap();
        }
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        let (head, body_out) = raw
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("invalid http response: {raw:?}"));
        let status = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .unwrap_or(0);
        (status, head.to_owned(), body_out.to_owned())
    }

    #[test]
    fn web_console_api_streams_timings_records_history_and_enforces_auth_and_origin() {
        let (site_addr, _site_handle) = start_fixture_site();
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr: SocketAddr = probe.local_addr().unwrap();
        drop(probe);

        let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let server_thread = std::thread::spawn(move || {
            let runtime = compio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let engine = crate::bootstrap_with_options(
                    None,
                    crate::Overrides {
                        user_agent: None,
                        allow_private_ips: Some(true),
                    },
                )
                .await
                .unwrap();
                let server = LocalMcp::new(engine);
                let _ = ready_tx.send(());
                let _ = serve_mcp_http(
                    addr,
                    Some("lan-secret".into()),
                    Vec::new(),
                    server,
                    shutdown_rx,
                )
                .await;
            });
        });
        ready_rx.recv().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr).is_err() {
            assert!(std::time::Instant::now() < deadline, "server did not bind");
            std::thread::sleep(Duration::from_millis(20));
        }

        // 1. Public shell `/` and `/api/info` work without token.
        let (code, head, html) = http_exchange(addr, "GET", "/", &[], None);
        assert_eq!(code, 200);
        assert!(head.to_ascii_lowercase().contains("x-frame-options: deny"));
        assert!(html.contains("oxcrawl-local Console"));

        let (code, _, info_body) = http_exchange(addr, "GET", "/api/info", &[], None);
        assert_eq!(code, 200);
        let info: serde_json::Value = serde_json::from_str(&info_body).unwrap();
        assert_eq!(info["auth_required"], true);

        // 2. Protected APIs reject unauthenticated requests with 401.
        assert_eq!(http_exchange(addr, "GET", "/api/history", &[], None).0, 401);
        assert_eq!(
            http_exchange(
                addr,
                "POST",
                "/api/fetch",
                &[],
                Some(r#"{"url":"http://127.0.0.1/","stream":false}"#),
            )
            .0,
            401
        );

        // 3. Cross-origin POST is rejected with 403 even with valid token.
        let (code, _, _) = http_exchange(
            addr,
            "POST",
            "/api/fetch",
            &[
                ("X-Oxcrawl-Local-Token", "lan-secret"),
                ("Origin", "https://evil.example"),
            ],
            Some(r#"{"url":"http://127.0.0.1/","stream":false}"#),
        );
        assert_eq!(code, 403);

        // 4. Streaming SSE `/api/fetch` with redirect produces stage timings + 2 hops.
        let redirect_url = format!("http://{site_addr}/redirect");
        let fetch_payload =
            serde_json::json!({ "url": redirect_url, "fetch_mode": "http", "stream": true })
                .to_string();
        let (code, head, sse_body) = http_exchange(
            addr,
            "POST",
            "/api/fetch",
            &[
                ("X-Oxcrawl-Local-Token", "lan-secret"),
                ("Origin", &format!("http://{addr}")),
            ],
            Some(&fetch_payload),
        );
        assert_eq!(code, 200, "sse body: {sse_body}");
        assert!(head.to_ascii_lowercase().contains("text/event-stream"));
        assert!(sse_body.contains("event: stage"));
        assert!(sse_body.contains("\"stage\":\"tcp_connect\""));
        assert!(sse_body.contains("\"stage\":\"redirect\""));
        assert!(sse_body.contains("\"stage\":\"html_parse\""));
        assert!(sse_body.contains("event: page"));
        assert!(sse_body.contains("\"redirect_count\":1"));
        assert!(sse_body.contains("Redirected content here"));
        assert!(sse_body.contains("event: done"));

        // 5. Streaming SSE `/api/crawl` yields sitemap + pages with started_offset_ms.
        let crawl_url = format!("http://{site_addr}/target");
        let crawl_payload = serde_json::json!({
            "url": crawl_url,
            "fetch_mode": "http",
            "max_depth": 1,
            "max_pages": 5,
            "stream": true
        })
        .to_string();
        let (code, _, crawl_sse) = http_exchange(
            addr,
            "POST",
            "/api/crawl",
            &[("Authorization", "Bearer lan-secret")],
            Some(&crawl_payload),
        );
        assert_eq!(code, 200, "crawl sse: {crawl_sse}");
        assert!(crawl_sse.contains("event: crawl_started"));
        assert!(crawl_sse.contains("\"stage\":\"sitemap_done\""));
        assert!(crawl_sse.contains("event: page"));
        assert!(crawl_sse.contains("Linked page content"));
        assert!(crawl_sse.contains("event: done"));

        // 6. `/api/history` contains both the crawl and the fetch with complete timings.
        let (code, _, hist_body) = http_exchange(
            addr,
            "GET",
            "/api/history",
            &[("X-Oxcrawl-Local-Token", "lan-secret")],
            None,
        );
        assert_eq!(code, 200);
        let hist: serde_json::Value = serde_json::from_str(&hist_body).unwrap();
        let records = hist["records"].as_array().unwrap();
        assert_eq!(records.len(), 2, "{records:?}");
        assert_eq!(records[0]["kind"], "crawl");
        assert_eq!(records[0]["source"], "web");
        assert!(
            records[0]["crawl_detail"]["pages"]
                .as_array()
                .unwrap()
                .len()
                >= 2
        );
        assert_eq!(records[1]["kind"], "fetch");
        assert_eq!(records[1]["timing"]["redirect_count"], 1);
        assert_eq!(records[1]["timing"]["hops"].as_array().unwrap().len(), 2);

        let _ = shutdown_tx.send(true);
        server_thread.join().unwrap();
    }
}
