//! Regression from wikiHow's robots-denied advertising iframe. Local fixture
//! proves that the frame never reaches the server while its parent survives.
use crawl4rs::{Crawler, CrawlerRunConfig, FetchMode, Options};
use http_body_util::Full;
use hyper::{Request, Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[tokio::test]
#[ignore = "requires installed Chromium; run in browser image"]
async fn denied_iframe_never_reaches_server_and_parent_remains_readable() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let blocked_hits = Arc::new(AtomicUsize::new(0));
    let hits = blocked_hits.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let hits = hits.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let hits = hits.clone();
                    async move {
                        let (mime, body) = match req.uri().path() {
                            "/robots.txt" => {
                                ("text/plain", "User-agent: *\nDisallow: /blocked-frame\n")
                            }
                            "/blocked-frame" => {
                                hits.fetch_add(1, Ordering::Relaxed);
                                (
                                    "text/html",
                                    "<html><body>Must never be fetched</body></html>",
                                )
                            }
                            _ => (
                                "text/html",
                                "<html><head><title>Allowed parent</title></head><body><main><h1>Allowed parent article</h1><p>The parent remains available with its optional frame blocked.</p></main><iframe src='/blocked-frame'></iframe></body></html>",
                            ),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .header("content-type", mime)
                                .body(Full::new(Bytes::from_static(body.as_bytes())))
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
        sqpoll: false,
        per_host_rps: 100.0,
        max_in_flight: 2,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Browser,
        check_robots_txt: true,
        page_timeout_ms: 15_000,
        delay_before_return_html_ms: 250,
        ..Default::default()
    };
    for run in 0..3 {
        let mut config = cfg.clone();
        config.process_iframes = run > 0;
        let result = crawler
            .arun(
                &format!("http://127.0.0.1:{port}/article?run={run}"),
                config,
            )
            .await
            .remove(0);
        assert!(result.success, "{}", result.error_message);
        assert!(result.markdown.raw.contains("Allowed parent article"));
        assert!(!result.markdown.raw.contains("Must never be fetched"));
        assert_eq!(
            result.final_url,
            format!("http://127.0.0.1:{port}/article?run={run}")
        );
        assert!(result.network_requests.iter().any(|e| {
            e["type"] == "policy_denied_subresource"
                && e["url"]
                    .as_str()
                    .is_some_and(|u| u.ends_with("/blocked-frame"))
        }));
    }
    let denied = crawler
        .arun(&format!("http://127.0.0.1:{port}/blocked-frame"), cfg)
        .await
        .remove(0);
    assert!(!denied.success);
    assert!(denied.error_message.to_lowercase().contains("robots"));
    assert_eq!(blocked_hits.load(Ordering::Relaxed), 0);
    server.abort();
}
