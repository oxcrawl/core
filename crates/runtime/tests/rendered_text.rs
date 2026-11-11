//! Full document text must include external-script additions without a fixed delay.
use crawl4rs::{Crawler, CrawlerRunConfig, FetchMode, Options};
use http_body_util::Full;
use hyper::{Request, Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, time::Duration};

#[tokio::test]
#[ignore = "requires installed Chromium and mandatory io_uring"]
async fn browser_and_auto_include_external_script_text_by_default() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let (mime, body) = match req.uri().path() {
                        "/robots.txt" => ("text/plain", "User-agent: *\nAllow: /\n"),
                        "/s.js" => {
                            tokio::time::sleep(Duration::from_millis(350)).await;
                            (
                                "application/javascript",
                                "document.body.insertAdjacentHTML('beforeend','<p lang=zh>动态加载的完整中文文本。</p><a href=/more>Learn more</a>')",
                            )
                        }
                        _ => (
                            "text/html; charset=utf-8",
                            "<!doctype html><html><body><p>Initial English description.</p><script async src=/s.js></script></body></html>",
                        ),
                    };
                    Ok::<_, Infallible>(
                        Response::builder()
                            .header("content-type", mime)
                            .body(Full::new(Bytes::from_static(body.as_bytes())))
                            .unwrap(),
                    )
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
        local_browser: true,
        sqpoll: false,
        ..Default::default()
    })
    .await
    .unwrap();
    for mode in [FetchMode::Http, FetchMode::Browser, FetchMode::Auto] {
        let cfg = CrawlerRunConfig {
            fetch_mode: mode,
            ..Default::default()
        };
        assert_eq!(cfg.effective_fetch_mode(), mode);
        let result = crawler.arun(&url, cfg).await.remove(0);
        assert!(result.success, "{mode:?}: {}", result.error_message);
        assert!(result.markdown.raw.contains("Initial English description."));
        if mode == FetchMode::Http {
            assert!(!result.markdown.raw.contains("动态加载"));
        } else {
            assert!(
                result.markdown.raw.contains("动态加载的完整中文文本。"),
                "{mode:?}: {}",
                result.markdown.raw
            );
            assert!(result.markdown.raw.contains("Learn more"));
        }
    }
    server.abort();
}
