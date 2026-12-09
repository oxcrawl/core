//! Local multi-page site and a timed HTTP comparison against crawl4ai.
//!
//! `measure` runs Core against its own loopback fixture. `serve` and `compare`
//! run the same corpus for an optional comparison with crawl4ai.

use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options, default_user_agent};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAGES: usize = 2000;
const SECTIONS: usize = 10;
const CONCURRENCY: usize = 16;
const FIRST_PORT: u16 = 8765;
const FIXTURE_ORIGINS: u16 = 16;
const MAX_CONNECTIONS: usize = CONCURRENCY * 4;
const MAX_REQUEST_HEADER_BYTES: usize = 16 * 1024;

#[compio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let command = args.next();
    let pages = args.next();
    match (command.as_deref(), pages.as_deref(), args.next()) {
        (Some("serve"), None, None) => serve_forever(),
        (Some("compare"), None, None) => {
            if !compare().await {
                std::process::exit(1);
            }
        }
        (Some("measure"), pages, None) => {
            let count = match pages {
                None => PAGES,
                Some(value) => match value.parse::<usize>() {
                    Ok(count) if (1..=PAGES).contains(&count) => count,
                    _ => usage(),
                },
            };
            if !measure(count).await {
                std::process::exit(1);
            }
        }
        _ => usage(),
    }
}

fn usage() -> ! {
    eprintln!("usage: crawl4rs-biglocal serve | compare | measure [1..={PAGES}]");
    eprintln!("set CRAWL4RS_SQPOLL=1 to request SQPOLL for the Core measurement");
    std::process::exit(2);
}

fn serve_forever() {
    let (origins, servers) = start_fixture(FIRST_PORT..FIRST_PORT + FIXTURE_ORIGINS);
    println!(
        "serving {PAGES} documents on {} loopback origins",
        origins.len()
    );
    for server in servers {
        server.join().expect("fixture listener");
    }
}

fn start_fixture(
    ports: impl IntoIterator<Item = u16>,
) -> (Vec<String>, Vec<std::thread::JoinHandle<()>>) {
    let listeners = ports
        .into_iter()
        .map(|port| TcpListener::bind(("127.0.0.1", port)).expect("bind loopback fixture"))
        .collect::<Vec<_>>();
    let pages = Arc::new(site());
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    listeners
        .into_iter()
        .map(|listener| {
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let pages = pages.clone();
            let slots = slots.clone();
            let server = std::thread::spawn(move || serve(listener, pages, slots));
            (origin, server)
        })
        .unzip()
}

fn site() -> HashMap<String, Vec<u8>> {
    let mut pages = HashMap::new();
    let mut hub = String::from(
        "<!DOCTYPE html><html lang=\"zh\"><head><meta charset=\"utf-8\"><title>本地文档站</title></head><body><h1>本地文档站</h1><nav>",
    );
    for section in 0..SECTIONS {
        let _ = write!(hub, "<a href=\"/section/{section}\">第 {section} 章</a> ");
        pages.insert(
            format!("/section/{section}"),
            section_page(section).into_bytes(),
        );
    }
    hub.push_str("</nav><ul>");
    for doc in 0..PAGES {
        let _ = write!(hub, "<li><a href=\"/doc/{doc}\">文档 {doc}</a></li>");
        pages.insert(format!("/doc/{doc}"), doc_page(doc).into_bytes());
    }
    hub.push_str("</ul></body></html>");
    pages.insert("/".into(), hub.into_bytes());
    pages.insert("/health".into(), b"ok".to_vec());
    pages.insert("/robots.txt".into(), b"User-agent: *\nAllow: /\n".to_vec());
    pages
}

fn section_page(section: usize) -> String {
    let mut html = format!(
        "<!DOCTYPE html><html lang=\"zh\"><head><meta charset=\"utf-8\"><title>第 {section} 章</title></head><body><h1>第 {section} 章</h1><ul>"
    );
    for doc in 0..PAGES {
        if doc % SECTIONS == section {
            let _ = write!(html, "<li><a href=\"/doc/{doc}\">文档 {doc}</a></li>");
        }
    }
    html.push_str("</ul></body></html>");
    html
}

fn doc_page(doc: usize) -> String {
    let chapter = doc % SECTIONS;
    let mut html = String::with_capacity(48 * 1024);
    let _ = write!(
        html,
        "<!DOCTYPE html><html lang=\"zh\"><head><meta charset=\"utf-8\"><title>文档 {doc}</title>\
<meta name=\"description\" content=\"第 {chapter} 章文档 {doc}\">\
<link rel=\"canonical\" href=\"/doc/{doc}\"></head><body>\
<header><nav><a href=\"/\">首页</a> <a href=\"/section/{chapter}\">第 {chapter} 章</a> "
    );
    for step in 1..=8 {
        let other = (doc + step) % PAGES;
        let _ = write!(html, "<a href=\"/doc/{other}\">文档 {other}</a> ");
    }
    let _ = write!(
        html,
        "</nav></header><main><article><h1>文档 {doc}</h1>\
<p>本页标记 page-token-{doc}。它属于第 {chapter} 章，正文包含标题、列表、表格和代码。</p>"
    );
    for section in 0..8 {
        let _ = write!(html, "<section><h2>第 {section} 节</h2>");
        for para in 0..4 {
            let _ = write!(
                html,
                "<p>文档 {doc} 的第 {section} 节、第 {para} 段。本页标记 page-token-{doc}。\
这一段把标题、列表、表格和代码放在同一篇文章里，用来拉开解析和 Markdown 转换的工作量。\
交叉链接指向同章其它文档和章节目录。句子故意写长，避免被最小字数过滤丢掉。\
编号 {doc}-{section}-{para} 在每段重复，让每一页的正文都不一样。\
调度按主机限额放行，解析要走过导航、侧栏、脚注和预格式化代码。</p>"
            );
        }
        html.push_str("<ul>");
        for item in 0..6 {
            let other = (doc + section + item) % PAGES;
            let _ = write!(
                html,
                "<li><a href=\"/doc/{other}\">相关文档 {other}</a>：第 {section} 节条目 {item}</li>"
            );
        }
        html.push_str("</ul><table><thead><tr><th>项</th><th>值</th><th>章节</th><th>备注</th></tr></thead><tbody>");
        for row in 0..6 {
            let _ = write!(
                html,
                "<tr><td>r{row}</td><td>{doc}</td><td>{chapter}</td><td>单元格 {doc}-{section}-{row}</td></tr>"
            );
        }
        let _ = write!(
            html,
            "</tbody></table><pre><code>fn sample_{doc}_{section}() {{
    let page = {doc};
    let section = {section};
    return page + section;
}}</code></pre></section>"
        );
    }
    let _ = write!(html, "</article></main><aside><h2>同章</h2><ul>");
    for doc_id in 0..PAGES {
        if doc_id % SECTIONS == chapter {
            let _ = write!(html, "<li><a href=\"/doc/{doc_id}\">文档 {doc_id}</a></li>");
        }
    }
    let _ = write!(
        html,
        "</ul></aside><footer><p>文档 {doc} 完。标记 page-token-{doc}。</p></footer></body></html>"
    );
    html
}

fn serve(
    listener: TcpListener,
    pages: Arc<HashMap<String, Vec<u8>>>,
    slots: Arc<tokio::sync::Semaphore>,
) {
    for stream in listener.incoming() {
        let Ok(sock) = stream else {
            break;
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let pages = Arc::clone(&pages);
        std::thread::spawn(move || {
            let _slot = slot;
            handle(sock, pages);
        });
    }
}

fn handle(mut sock: TcpStream, pages: Arc<HashMap<String, Vec<u8>>>) {
    let _ = sock.set_nodelay(true);
    let _ = sock.set_read_timeout(Some(Duration::from_secs(8)));
    let _ = sock.set_write_timeout(Some(Duration::from_secs(8)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        match sock.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
        while let Some(end) = header_end(&buf) {
            if end > MAX_REQUEST_HEADER_BYTES {
                return;
            }
            let head = String::from_utf8_lossy(&buf[..end]).to_string();
            buf.drain(..end);
            let path = request_path(&head);
            let close = head.to_ascii_lowercase().contains("connection: close");
            let (status, kind, body) = match pages.get(&path) {
                Some(body) if matches!(path.as_str(), "/health" | "/robots.txt") => {
                    ("200 OK", "text/plain", body.as_slice())
                }
                Some(body) => ("200 OK", "text/html; charset=utf-8", body.as_slice()),
                None => ("404 Not Found", "text/plain", &b""[..]),
            };
            let conn = if close { "close" } else { "keep-alive" };
            let header = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
                body.len()
            );
            if sock.write_all(header.as_bytes()).is_err() || sock.write_all(body).is_err() {
                return;
            }
            if close {
                return;
            }
        }
        if buf.len() >= MAX_REQUEST_HEADER_BYTES {
            return;
        }
    }
}

fn header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| index + 4)
}

fn request_path(head: &str) -> String {
    let line = head.lines().next().unwrap_or("");
    let raw = line.split_whitespace().nth(1).unwrap_or("/");
    let path = raw.split('?').next().unwrap_or("/");
    if path.is_empty() {
        "/".into()
    } else {
        path.to_string()
    }
}

async fn measure(count: usize) -> bool {
    let (origins, _servers) = start_fixture(std::iter::repeat_n(0, usize::from(FIXTURE_ORIGINS)));
    let urls = document_urls(&origins, count);
    let Some((elapsed, summary)) = measure_core(&urls, &default_user_agent()).await else {
        return false;
    };
    println!("{}", summary.report(count, elapsed));
    summary.is_complete(count)
}

async fn compare() -> bool {
    let origins = (FIRST_PORT..FIRST_PORT + FIXTURE_ORIGINS)
        .map(|port| format!("http://127.0.0.1:{port}"))
        .collect::<Vec<_>>();
    for origin in &origins {
        wait_ready(origin);
    }
    let urls = document_urls(&origins, PAGES);
    let ua = default_user_agent();
    let Some((elapsed, summary)) = measure_core(&urls, &ua).await else {
        return false;
    };
    eprintln!("time crawl4ai");
    let ai = crawl4ai(&ua, &urls).await.expect("crawl4ai");
    print_report(elapsed, &summary, &ai)
}

fn document_urls(origins: &[String], count: usize) -> Vec<String> {
    (0..count)
        .map(|doc| format!("{}/doc/{doc}", origins[doc % origins.len()]))
        .collect()
}

async fn measure_core(urls: &[String], ua: &str) -> Option<(Duration, Summary)> {
    let sqpoll = std::env::var("CRAWL4RS_SQPOLL").as_deref() == Ok("1");
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll,
        per_host_rps: 10_000.0,
        max_in_flight: CONCURRENCY,
        local_browser: false,
        ..Options::default()
    })
    .await
    .expect("probe io_uring and start the HTTP crawler");
    let ring_report = crawler.io_report();
    let active = ring_report["capabilities"][0]["sqpoll"].as_bool();
    if active != Some(sqpoll) {
        eprintln!("SQPOLL benchmark mode unavailable: requested={sqpoll}, actual={active:?}");
        return None;
    }
    eprintln!("Core benchmark SQPOLL active: {sqpoll}");
    let cfg = run_cfg(ua);
    let warmup_urls = &urls[..urls.len().min(CONCURRENCY)];
    let (elapsed, warmup) = measure_pages(&crawler, warmup_urls, cfg.clone()).await;
    if !warmup.is_complete(warmup_urls.len()) {
        eprintln!(
            "benchmark warmup did not verify every page: {}",
            warmup.report(warmup_urls.len(), elapsed),
        );
        return None;
    }

    Some(measure_pages(&crawler, urls, cfg).await)
}

async fn measure_pages(
    crawler: &Crawler,
    urls: &[String],
    cfg: CrawlerRunConfig,
) -> (Duration, Summary) {
    let mut summary = Summary::default();
    let mut pending = urls.iter().map(String::as_str).collect::<HashSet<_>>();
    let started = Instant::now();
    let mut results = crawler.arun_many_stream(urls, cfg);
    while let Some(page) = results.recv().await {
        summary.record(&mut pending, page);
    }
    let elapsed = started.elapsed();
    summary.missing = pending.len();
    summary.fetch_ms.sort_by(f64::total_cmp);
    summary.process_ms.sort_by(f64::total_cmp);
    (elapsed, summary)
}

fn run_cfg(ua: &str) -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        word_count_threshold: 0,
        semaphore_count: CONCURRENCY,
        page_timeout_ms: 20_000,
        user_agent: Some(ua.to_string()),
        ..CrawlerRunConfig::default()
    }
}

#[derive(Default)]
struct Summary {
    verified: usize,
    failed: usize,
    first_failed_status: Option<u16>,
    first_error: Option<String>,
    invalid_content: usize,
    missing: usize,
    unexpected: usize,
    markdown_bytes: usize,
    fetch_ms: Vec<f64>,
    process_ms: Vec<f64>,
}

impl Summary {
    fn is_complete(&self, requested: usize) -> bool {
        self.verified == requested && self.unexpected == 0
    }

    fn record(&mut self, pending: &mut HashSet<&str>, page: crawl4rs::CrawlResult) {
        if !pending.remove(page.url.as_str()) {
            self.unexpected += 1;
        } else if !page.success || page.status_code != Some(200) {
            if self.failed == 0 {
                self.first_failed_status = page.status_code;
                self.first_error = Some(page.error_message.chars().take(160).collect());
            }
            self.failed += 1;
        } else if !token_of(&page.url).is_some_and(|token| page.markdown.raw.contains(&token)) {
            self.invalid_content += 1;
        } else {
            self.verified += 1;
            self.markdown_bytes += page.markdown.raw.len();
            self.fetch_ms.push(page.fetch_us as f64 / 1000.0);
            self.process_ms.push(page.process_us as f64 / 1000.0);
        }
    }

    fn report(&self, requested: usize, elapsed: Duration) -> Value {
        json!({
            "requested": requested,
            "verified": self.verified,
            "failed": self.failed,
            "first_failed_status": self.first_failed_status,
            "first_error": self.first_error,
            "invalid_content": self.invalid_content,
            "missing": self.missing,
            "duplicate_or_unexpected": self.unexpected,
            "concurrency": CONCURRENCY,
            "fixture_origins": FIXTURE_ORIGINS,
            "elapsed_ms": elapsed.as_secs_f64() * 1000.0,
            "verified_pages_per_second": pages_per_sec(self.verified, elapsed.as_secs_f64() * 1000.0),
            "verified_markdown_bytes": self.markdown_bytes,
            "verified_fetch_ms": percentiles(&self.fetch_ms),
            "verified_process_ms": percentiles(&self.process_ms),
        })
    }
}

fn token_of(url: &str) -> Option<String> {
    let tail = url.rsplit('/').next()?;
    Some(format!("page-token-{tail}。"))
}

fn percentiles(sorted: &[f64]) -> Value {
    let at = |percent: usize| {
        let rank = (sorted.len() * percent).div_ceil(100);
        rank.checked_sub(1).map(|index| sorted[index])
    };
    json!({"p50": at(50), "p95": at(95), "p99": at(99)})
}

async fn crawl4ai(ua: &str, urls: &[String]) -> std::io::Result<Value> {
    let spec = json!({
        "ua": ua,
        "urls": urls,
        "concurrency": CONCURRENCY,
    });
    let python = std::env::var_os("CRAWL4AI_PYTHON").unwrap_or_else(|| "python3".into());
    crawl4rs_async::island::initialize();
    let output = crawl4rs_async::island::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let mut child = tokio::process::Command::new(python)
            .args(["-c", include_str!("../../../scripts/crawl4ai_biglocal.py")])
            .env("CRAWL4AI_NO_CLOUD_NOTICE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(spec.to_string().as_bytes()).await?;
        drop(stdin);
        crawl4rs_async::timeout(Duration::from_secs(600), child.wait_with_output())
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "crawl4ai timed out"))?
    })
    .await?;
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().find(|line| line.starts_with("CRAWL4AI_JSON "));
    let Some(line) = line else {
        let err = String::from_utf8_lossy(&output.stderr);
        let tail: String = err
            .chars()
            .rev()
            .take(500)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("no CRAWL4AI_JSON (status {}). {tail}", output.status),
        ));
    };
    serde_json::from_str(line.trim_start_matches("CRAWL4AI_JSON "))
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))
}

fn print_report(elapsed: Duration, rs: &Summary, ai: &Value) -> bool {
    let rs_ms = elapsed.as_secs_f64() * 1000.0;
    let ai_ms = ai["ms"].as_f64().unwrap_or(0.0);
    println!("site {FIXTURE_ORIGINS} loopback origins starting at port {FIRST_PORT}");
    println!("docs {PAGES}  concurrency {CONCURRENCY}  http  cache bypass  robots on");
    println!("crawl4rs {}", rs.report(PAGES, elapsed));
    println!("crawl4ai {ai}");
    let complete = rs.is_complete(PAGES)
        && ai["verified"].as_u64() == Some(PAGES as u64)
        && ai["duplicate_or_unexpected"].as_u64() == Some(0);
    if complete && rs_ms > 0.0 && ai_ms > 0.0 {
        println!("wall_ratio crawl4rs/crawl4ai {:.3}", rs_ms / ai_ms);
    }
    complete
}

fn pages_per_sec(pages: usize, ms: f64) -> f64 {
    if ms <= 0.0 {
        0.0
    } else {
        pages as f64 / (ms / 1000.0)
    }
}

fn wait_ready(origin: &str) {
    let addr = origin.trim_start_matches("http://");
    for _ in 0..50 {
        if let Ok(mut sock) = TcpStream::connect(addr) {
            let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = sock
                .write_all(b"GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
            let mut buf = Vec::new();
            let _ = sock.read_to_end(&mut buf);
            if buf.windows(2).any(|window| window == b"ok") {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    eprintln!("site is not up at {origin}");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_requires_one_successful_response_with_the_exact_marker_per_url() {
        let urls = document_urls(
            &[
                "http://127.0.0.1:8765".into(),
                "http://127.0.0.1:8766".into(),
            ],
            4,
        );
        assert_eq!(urls[2], "http://127.0.0.1:8765/doc/2");
        assert_eq!(urls[3], "http://127.0.0.1:8766/doc/3");
        let mut pending = urls.iter().map(String::as_str).collect::<HashSet<_>>();
        let page = |index: usize, status, marker: &str| {
            let mut result = crawl4rs::CrawlResult::failure(&urls[index], "");
            result.success = true;
            result.status_code = Some(status);
            result.markdown.raw = marker.into();
            result
        };
        let mut summary = Summary::default();
        summary.record(&mut pending, page(0, 200, "page-token-0。"));
        summary.record(&mut pending, page(0, 200, "page-token-0。"));
        summary.record(&mut pending, page(1, 200, "page-token-10。"));
        summary.record(&mut pending, page(2, 404, "page-token-2。"));
        summary.missing = pending.len();
        let report = summary.report(urls.len(), Duration::from_secs(2));
        assert_eq!(report["verified"], 1);
        assert_eq!(report["invalid_content"], 1);
        assert_eq!(report["failed"], 1);
        assert_eq!(report["first_failed_status"], 404);
        assert_eq!(report["missing"], 1);
        assert_eq!(report["duplicate_or_unexpected"], 1);
        assert_eq!(report["verified_pages_per_second"], 0.5);
        assert!(!summary.is_complete(urls.len()));
    }

    #[test]
    fn latency_percentiles_use_nearest_rank_and_distinguish_empty_samples() {
        let values = (1..=20).map(f64::from).collect::<Vec<_>>();
        assert_eq!(
            percentiles(&values),
            json!({"p50": 10.0, "p95": 19.0, "p99": 20.0})
        );
        assert_eq!(
            percentiles(&[]),
            json!({"p50": null, "p95": null, "p99": null})
        );
    }
}
