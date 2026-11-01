//! Compare scalar scans, SIMD scans, gzip, and localhost fetch engines.
//! `CRAWL4RS_SQPOLL=1` turns on the submission-queue poller for a second uring run.

use crawl4rs_fetch_tokio::TokioFetcher;
use crawl4rs_fetch_uring::UringEngine;
use crawl4rs_simd::{find_header_end, find_header_end_scalar, isa, xxh3};
use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::Write;
use std::net::TcpListener;
use std::time::Instant;

fn main() {
    println!("isa={:?}", isa());
    bench_headers();
    bench_hash();
    bench_gzip();
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    runtime.block_on(bench_fetch());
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
    println!("header_scan scalar={scalar:?} simd={wide:?} bytes={}", buf.len());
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
            let Ok((mut sock, _)) = listener.accept() else { break };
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

async fn time_fetch(n: usize, url: &str, fetcher: &impl crawl4rs_core::Fetcher) -> std::time::Duration {
    let started = Instant::now();
    for i in 0..n {
        let req = crawl4rs_core::FetchRequest {
            url: url.to_string(),
            timeout: std::time::Duration::from_secs(2),
            user_agent: "bench".into(),
            headers: Vec::new(),
            proxy: None,
            prefetch: false,
            http2_prior_knowledge: false,
            screenshot: false,
            pdf: false,
            js_code: None,
            wait_for: None,
            session_id: None,
            cookies: Vec::new(),
            browser: crawl4rs_core::BrowserConfig::default(),
        };
        fetcher.fetch(req).await.unwrap_or_else(|err| panic!("fetch {i}: {err}"));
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
