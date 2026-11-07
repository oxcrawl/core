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
                let service = service_fn(|_req: Request<hyper::body::Incoming>| async {
                    let html = b"<html><head><title>Hello</title></head><body><h1>Integration</h1><p>Page body.</p></body></html>";
                    let response = Response::builder()
                        .status(200)
                        .header("content-type", "text/html; charset=utf-8")
                        .body(Full::new(Bytes::from_static(html)))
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
