//! Crawl a local page through the composition root: scheduler, cache, HTML, and HTTP.

use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;

async fn serve_with_policy_status(policy_status: u16) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| async move {
                    let html = b"<html><head><title>Hello</title></head><body><h1>Integration</h1><p>Page body.</p></body></html>";
                    let (content_type, body) = match req.uri().path() {
                        "/robots.txt" => ("text/plain", b"User-agent: *\nDisallow: /private\n".to_vec()),
                        "/native.md" => ("text/markdown", "# 原生文档\n\n正文和 [链接](next)\n\n`[code](untouched)`\n".as_bytes().to_vec()),
                        "/plain" => ("text/plain", "a < b 与 C# *literal*".as_bytes().to_vec()),
                        "/delayed" => ("text/html", br#"<html><body><p id="content">Waiting for the document content.</p><script>setTimeout(()=>fetch('/api').then(r=>r.text()).then(t=>document.getElementById('content').textContent=t),20)</script></body></html>"#.to_vec()),
                        "/api" => ("text/plain", b"The asynchronously loaded article is now available.".to_vec()),
                        "/feed" => ("application/rss+xml", "<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>Feed</title><item><title>订阅正文</title><link>https://example.com/post</link><description>内容摘要</description></item></channel></rss>".as_bytes().to_vec()),
                        "/legacy" => ("text/html; charset=gb18030", b"<html><body><p>".iter().copied().chain([0xd6,0xd0,0xce,0xc4,0xb2,0xe2,0xca,0xd4]).chain(b"</p></body></html>".iter().copied()).collect()),
                        _ => ("text/html; charset=utf-8", html.to_vec()),
                    };
                    let response = Response::builder()
                        .status(if req.uri().path() == "/robots.txt" {
                            policy_status
                        } else {
                            200
                        })
                        .header("content-type", content_type)
                        .body(Full::new(Bytes::from(body)))
                        .unwrap();
                    Ok::<_, Infallible>(response)
                });
                let _ = http1::Builder::new().serve_connection(io, service).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn crawls_a_local_page_over_http() {
    let port = serve_with_policy_status(418).await;
    let dir = std::env::temp_dir().join(format!("crawl4rs-it-{}-{}", std::process::id(), port));
    let _ = std::fs::remove_dir_all(&dir);
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
    })
    .expect("bootstrap");
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        ..CrawlerRunConfig::default()
    };
    let denied = crawler
        .arun(&format!("http://127.0.0.1:{port}/private"), cfg.clone())
        .await;
    assert!(!denied[0].success);
    let report = denied[0].execution.as_ref().unwrap();
    assert_eq!(report.error_code.as_deref(), Some("robots_denied"));
    assert!(report.attempts.is_empty());
    let results = crawler
        .arun(&format!("http://127.0.0.1:{port}/"), cfg)
        .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(results.len(), 1);
    let page = &results[0];
    assert!(page.success, "{}", page.error_message);
    assert_eq!(page.status_code, Some(200));
    assert!(page.html.contains("Integration"));
    assert!(page.markdown.raw.contains("Integration"));
}

#[tokio::test]
async fn routes_content_formats_and_exposes_provenance() {
    let port = serve_with_policy_status(200).await;
    let dir = std::env::temp_dir().join(format!("crawl4rs-formats-{}-{port}", std::process::id()));
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
    })
    .unwrap();
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        ..Default::default()
    };
    for (path, format, expected) in [
        ("native.md", "markdown", "# 原生文档"),
        ("plain", "text", "a < b 与 C# *literal*"),
        ("feed", "feed", "订阅正文"),
        ("legacy", "html", "中文测试"),
    ] {
        let results = crawler
            .arun(&format!("http://127.0.0.1:{port}/{path}"), cfg.clone())
            .await;
        let result = &results[0];
        assert!(result.success, "{path}: {}", result.error_message);
        assert!(
            result.markdown.raw.contains(expected),
            "{path}: {}",
            result.markdown.raw
        );
        let quality = result.content_quality.as_ref().unwrap();
        assert_eq!(quality.input_format, format);
        if path == "native.md" {
            assert!(
                result
                    .markdown
                    .markdown_with_citations
                    .contains("`[code](untouched)`")
            );
            assert!(
                result
                    .links
                    .internal
                    .iter()
                    .any(|link| link.href.ends_with("/next"))
            );
        }
        if path == "legacy" {
            assert_eq!(quality.encoding_source, "http");
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

async fn assert_fresh_navigation(mode: FetchMode) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(AtomicUsize::new(0));
    let observed = requests.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let observed = observed.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                    let observed = observed.clone();
                    async move {
                        let body = if request.uri().path() == "/robots.txt" {
                            "User-agent: *\nAllow: /\n".to_owned()
                        } else {
                            assert!(request.headers().get("if-none-match").is_none());
                            assert!(request.headers().get("if-modified-since").is_none());
                            let sequence = observed.fetch_add(1, Ordering::SeqCst);
                            format!(
                                "<html><body><p>Live complete response number {sequence} with fresh content.</p></body></html>"
                            )
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(200)
                                .header("content-type", "text/html")
                                .header("etag", "fixed-validator")
                                .header("cache-control", "public, max-age=86400")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        max_in_flight: 4,
        local_browser: mode == FetchMode::Browser,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut config = CrawlerRunConfig {
        fetch_mode: mode,
        ..Default::default()
    };
    if mode == FetchMode::Browser {
        config.js_code = vec!["({width:innerWidth,height:innerHeight})".into()];
    }
    let url = format!("{base}/fresh");
    let first = crawler.arun(&url, config.clone()).await.remove(0);
    let second = crawler.arun(&url, config).await.remove(0);
    server.abort();
    assert!(first.success, "{}", first.error_message);
    assert!(second.success, "{}", second.error_message);
    assert_ne!(first.markdown.raw, second.markdown.raw);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    if mode == FetchMode::Browser {
        let measured: serde_json::Value =
            serde_json::from_str(first.js_result.as_deref().unwrap()).unwrap();
        assert_eq!(
            measured["result"]["result"]["value"],
            serde_json::json!({"width":1280,"height":720})
        );
    }
}

#[tokio::test]
async fn http_and_auto_fetch_again_despite_cacheable_response() {
    assert_fresh_navigation(FetchMode::Http).await;
    assert_fresh_navigation(FetchMode::Auto).await;
}

#[tokio::test]
#[ignore = "requires installed Chromium; execute in the browser image"]
async fn browser_revisits_cacheable_page() {
    assert_fresh_navigation(FetchMode::Browser).await;
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn browser_render_delay_keeps_request_policy_events_moving() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        per_host_rps: 100.0,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Browser,
        delay_before_return_html_ms: 2000,
        ..Default::default()
    };
    let result = crawler
        .arun(&format!("http://127.0.0.1:{port}/delayed"), cfg)
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("The asynchronously loaded article is now available."),
        "{}",
        result.markdown.raw
    );
    assert!(!result.markdown.raw.contains("Waiting for the document"));
}
