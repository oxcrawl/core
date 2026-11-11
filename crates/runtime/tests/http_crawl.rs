//! Crawl a local page through the composition root: scheduler, cache, HTML, and HTTP.

use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;

async fn serve() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let html = b"<html><head><title>Hello</title></head><body><h1>Integration</h1><p>Page body.</p></body></html>";
                    let (content_type, body) = match req.uri().path() {
                        "/robots.txt" => ("text/plain", b"User-agent: *\nAllow: /\n".to_vec()),
                        "/native.md" => ("text/markdown", "# 原生文档\n\n正文和 [链接](next)\n\n`[code](untouched)`\n".as_bytes().to_vec()),
                        "/plain" => ("text/plain", "a < b 与 C# *literal*".as_bytes().to_vec()),
                        "/feed" => ("application/rss+xml", "<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>Feed</title><item><title>订阅正文</title><link>https://example.com/post</link><description>内容摘要</description></item></channel></rss>".as_bytes().to_vec()),
                        "/legacy" => ("text/html; charset=gb18030", b"<html><body><p>".iter().copied().chain([0xd6,0xd0,0xce,0xc4,0xb2,0xe2,0xca,0xd4]).chain(b"</p></body></html>".iter().copied()).collect()),
                        _ => ("text/html; charset=utf-8", html.to_vec()),
                    };
                    let response = Response::builder()
                        .status(200)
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
    let port = serve().await;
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
    })
    .expect("bootstrap");
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: false,
        fetch_mode: FetchMode::Http,
        ..CrawlerRunConfig::default()
    };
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
    let port = serve().await;
    let dir = std::env::temp_dir().join(format!("crawl4rs-formats-{}-{port}", std::process::id()));
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
    })
    .unwrap();
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: false,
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
