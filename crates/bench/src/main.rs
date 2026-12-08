//! Compare scalar scans, SIMD scans, gzip, and localhost fetch engines.
//! `CRAWL4RS_SQPOLL=1` turns on the submission-queue poller for a second uring run.

mod tokio_baseline;

use crawl4rs_core::Fetcher;
use crawl4rs_fetch_uring::UringEngine;
use crawl4rs_simd::{find_header_end, find_header_end_scalar, isa, xxh3};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::Write;
use std::net::TcpListener;
use std::time::Instant;
use tokio_baseline::TokioFetcher;

#[compio::main]
async fn main() {
    println!("isa={:?}", isa());
    bench_headers();
    bench_hash();
    bench_gzip();
    // Localhost hyper/Tokio fixtures stay on the excluded-client island.
    crawl4rs_async::island::initialize();
    crawl4rs_async::island::spawn(async {
        bench_fetch().await;
        bench_window().await;
        bench_h2_mux().await;
    })
    .await;
}

fn bench_headers() {
    let mut buf = Vec::with_capacity(1024 * 1024);
    for i in 0..20_000 {
        buf.extend(format!("X-Header-{i}: value-padding-for-scan\r\n").into_bytes());
    }
    buf.extend(b"\r\n");
    let scalar = time_it(40, || {
        assert!(find_header_end_scalar(&buf).is_some());
    });
    let wide = time_it(40, || {
        assert!(find_header_end(&buf).is_some());
    });
    println!(
        "header_scan scalar={scalar:?} simd={wide:?} bytes={}",
        buf.len()
    );
}

fn bench_hash() {
    let buf = vec![b'a'; 2 * 1024 * 1024];
    let elapsed = time_it(20, || {
        std::hint::black_box(xxh3(&buf));
    });
    println!("xxh3 2MiB x20 {elapsed:?}");
}

fn bench_gzip() {
    let raw = vec![b'z'; 512 * 1024];
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&raw).unwrap();
    let compressed = enc.finish().unwrap();
    let elapsed = time_it(30, || {
        let mut out = Vec::new();
        let mut dec = flate2::read::GzDecoder::new(compressed.as_slice());
        std::io::copy(&mut dec, &mut out).unwrap();
        std::hint::black_box(out.len());
    });
    println!("gzip_inflate 512KiB x30 {elapsed:?}");
}

async fn bench_fetch() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for _ in 0..400 {
            let Ok((mut sock, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            use std::io::Read;
            let _ = sock.read(&mut buf);
            let body = b"<html><body>bench</body></html>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = std::io::Write::write_all(&mut sock, resp.as_bytes());
            let _ = std::io::Write::write_all(&mut sock, body);
        }
    });
    let uring = UringEngine::spawn(1, false).expect("uring");
    let tokio_fetcher = TokioFetcher::new();
    let url = format!("http://127.0.0.1:{port}/");
    let n = 40;
    let uring_elapsed = time_fetch(n, &url, &uring).await;
    let tokio_elapsed = time_fetch(n, &url, &tokio_fetcher).await;
    println!("localhost fetch x{n} uring={uring_elapsed:?} hyper={tokio_elapsed:?}");
    if std::env::var("CRAWL4RS_SQPOLL").ok().as_deref() == Some("1") {
        match UringEngine::spawn(1, true) {
            Ok(engine) => {
                let elapsed = time_fetch(n, &url, &engine).await;
                println!("localhost fetch x{n} uring_sqpoll={elapsed:?}");
            }
            Err(err) => println!("sqpoll unavailable: {err}"),
        }
    }
}

async fn time_fetch(
    n: usize,
    url: &str,
    fetcher: &impl crawl4rs_core::Fetcher,
) -> std::time::Duration {
    let started = Instant::now();
    for i in 0..n {
        let req = crawl4rs_core::FetchRequest {
            url: url.to_string(),
            timeout: std::time::Duration::from_secs(2),
            user_agent: "bench".into(),
            ..crawl4rs_core::FetchRequest::default()
        };
        fetcher
            .fetch(req)
            .await
            .unwrap_or_else(|err| panic!("fetch {i}: {err}"));
    }
    started.elapsed()
}

fn time_it(iters: usize, mut body: impl FnMut()) -> std::time::Duration {
    let started = Instant::now();
    for _ in 0..iters {
        body();
    }
    started.elapsed()
}

/// Serial deep crawl (window 1) versus an 8-wide in-flight window.
/// Each page sleeps on the server so overlap shows up in the elapsed time.
async fn bench_window() {
    const PAGES: usize = 8;
    const DELAY: std::time::Duration = std::time::Duration::from_millis(25);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || serve_graph(listener, port, PAGES, DELAY));
    let serial = time_deep(port, 1, PAGES).await;
    let wide = time_deep(port, 8, PAGES).await;
    println!(
        "deep crawl {} pages serial={serial:?} window8={wide:?} fetch_mode=http",
        PAGES + 1
    );
}

fn serve_graph(listener: TcpListener, port: u16, pages: usize, delay: std::time::Duration) {
    use std::io::{Read, Write};
    loop {
        let Ok((mut sock, _)) = listener.accept() else {
            break;
        };
        sock.set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .ok();
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = sock.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let head = String::from_utf8_lossy(&buf[..n]);
                let path = head.split_whitespace().nth(1).unwrap_or("/");
                let body = if path == "/" {
                    (1..=pages)
                        .map(|i| format!("<a href=\"http://127.0.0.1:{port}/{i}\">{i}</a>"))
                        .collect::<String>()
                } else {
                    "leaf".to_string()
                };
                std::thread::sleep(delay);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(resp.as_bytes()).is_err() {
                    break;
                }
            }
        });
    }
}

async fn time_deep(port: u16, window: usize, pages: usize) -> std::time::Duration {
    use async_trait::async_trait;
    use crawl4rs_core::{
        CacheMode, CrawlerRunConfig, DeepCrawlConfig, DeepStrategy, FetchMode, FetchedPage,
        HostPace, Link, LinkSet, MemoryGate, PageProcessor, Pipeline, ProcessedPage,
    };
    use crawl4rs_schedule::deep_crawl;
    use std::sync::Arc;

    struct Cap(usize);
    #[async_trait]
    impl MemoryGate for Cap {
        async fn enter(&self) {}
        fn exit(&self) {}
        fn limit(&self) -> usize {
            self.0
        }
    }
    struct HrefProc;
    impl PageProcessor for HrefProc {
        fn process(&self, page: &FetchedPage, _: &CrawlerRunConfig) -> ProcessedPage {
            let html = String::from_utf8_lossy(&page.body);
            let mut internal = Vec::new();
            let mut rest = html.as_ref();
            while let Some(start) = rest.find("href=\"") {
                rest = &rest[start + 6..];
                let Some(end) = rest.find('"') else { break };
                internal.push(Link {
                    href: rest[..end].to_string(),
                    text: String::new(),
                    ..Link::default()
                });
                rest = &rest[end..];
            }
            ProcessedPage {
                links: LinkSet {
                    internal,
                    external: Vec::new(),
                },
                ..ProcessedPage::default()
            }
        }
    }
    struct NoBrowser;
    #[async_trait]
    impl Fetcher for NoBrowser {
        async fn fetch(
            &self,
            req: crawl4rs_core::FetchRequest,
        ) -> Result<FetchedPage, crawl4rs_core::CrawlError> {
            Err(crawl4rs_core::CrawlError::fetch(format!(
                "browser unused for {}",
                req.url
            )))
        }
    }

    let http: Arc<dyn Fetcher> = Arc::new(UringEngine::spawn(1, false).expect("uring"));
    let pipeline = Pipeline {
        approved_sources: None,
        site_policies: Arc::new(Vec::new()),
        http: http.clone(),
        browser: Arc::new(NoBrowser),
        cache: Arc::new(crawl4rs_core::NullCache),
        robots: Arc::new(crawl4rs_schedule::RobotsCache::new(
            http.clone(),
            crawl4rs_core::default_user_agent(),
        )),
        process: Arc::new(HrefProc),
        extract: Arc::new(NoExtract),
        limiter: Arc::new(crawl4rs_core::NoLimit),
        memory: Arc::new(Cap(window)),
        browser_config: crawl4rs_core::BrowserConfig::default(),
        default_user_agent: "bench".into(),
        hooks: Arc::new(crawl4rs_core::NoHooks),
        proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        local_browser: true,
        host_pace: HostPace::new(),
    };
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Disabled,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        deep: Some(DeepCrawlConfig {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: pages + 1,
            ..DeepCrawlConfig::default()
        }),
        ..CrawlerRunConfig::default()
    };
    let started = Instant::now();
    let results = deep_crawl(&pipeline, &format!("http://127.0.0.1:{port}/"), cfg, None).await;
    let elapsed = started.elapsed();
    assert_eq!(
        results.len(),
        pages + 1,
        "window {window} fetched {}",
        results.len()
    );
    elapsed
}

struct NoExtract;

#[async_trait::async_trait]
impl crawl4rs_core::Extractor for NoExtract {
    async fn extract(
        &self,
        _: &crawl4rs_core::ProcessedPage,
        _: &str,
        _: &crawl4rs_core::CrawlerRunConfig,
    ) -> Result<Option<serde_json::Value>, crawl4rs_core::CrawlError> {
        Ok(None)
    }
}

/// Two HTTP/2 streams on one connection versus the same two requests on two connections.
async fn bench_h2_mux() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = accepts.clone();
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let io = hyper_util::rt::TokioIo::new(sock);
                let svc = hyper::service::service_fn(|_req| async move {
                    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                    let response = hyper::Response::builder()
                        .status(200)
                        .body(http_body_util::Full::new(hyper::body::Bytes::from_static(
                            b"h2",
                        )))
                        .unwrap();
                    Ok::<_, std::convert::Infallible>(response)
                });
                let _ =
                    hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
            });
        }
    });

    let shared = UringEngine::spawn(1, false).expect("uring");
    let mux_accepts_before = accepts.load(std::sync::atomic::Ordering::SeqCst);
    let mux_started = Instant::now();
    let (left, right) = tokio::join!(h2_fetch(&shared, port, "/a"), h2_fetch(&shared, port, "/b"),);
    let mux = mux_started.elapsed();
    assert_eq!(left, b"h2");
    assert_eq!(right, b"h2");
    let mux_accepts = accepts.load(std::sync::atomic::Ordering::SeqCst) - mux_accepts_before;
    drop(shared);

    let one = UringEngine::spawn(1, false).expect("uring");
    let two = UringEngine::spawn(1, false).expect("uring");
    let split_before = accepts.load(std::sync::atomic::Ordering::SeqCst);
    let split_started = Instant::now();
    let (left, right) = tokio::join!(h2_fetch(&one, port, "/a"), h2_fetch(&two, port, "/b"));
    let split = split_started.elapsed();
    assert_eq!(left, b"h2");
    assert_eq!(right, b"h2");
    let split_accepts = accepts.load(std::sync::atomic::Ordering::SeqCst) - split_before;
    println!(
        "h2 two requests mux={mux:?} accepts={mux_accepts} two_connections={split:?} accepts={split_accepts}"
    );
}

async fn h2_fetch(engine: &UringEngine, port: u16, path: &str) -> Vec<u8> {
    let req = crawl4rs_core::FetchRequest {
        url: format!("http://127.0.0.1:{port}{path}"),
        timeout: std::time::Duration::from_secs(4),
        user_agent: "bench".into(),
        http2_prior_knowledge: true,
        ..crawl4rs_core::FetchRequest::default()
    };
    engine
        .fetch(req)
        .await
        .unwrap_or_else(|err| panic!("h2 {path}: {err}"))
        .body
}
