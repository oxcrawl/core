//! Comparison against crawl4ai's HTTP crawler.
//!
//! Serves one small localhost site, then crawls a few public HTTPS pages that
//! show up in real runs: a short document, a cross-host redirect, catalogue
//! pages, a www-to-apex redirect, a two-URL batch, and a shallow deep crawl.
//! `scripts/crawl4ai_compare.py` times crawl4ai on the same URLs. The table is
//! the CI log.

use oxcrawl::{
    CacheMode, Crawler, CrawlerRunConfig, DeepCrawlConfig, DeepStrategy, FetchMode, Options,
    PageProcessor,
};
use oxcrawl_html::HtmlProcessor;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

const LEAVES: usize = 8;
const MARKDOWN_ITERS: usize = 30;
const NAME_WIDTH: usize = 20;
const NEEDLE_SINGLE: &str = "Integration";
const NEEDLE_INDEX: &str = "Index of the comparison site";
const NEEDLE_LEAF: &str = "Leaf page";

struct LiveCase {
    name: &'static str,
    kind: &'static str,
    urls: &'static [&'static str],
    needle: &'static str,
    final_prefix: &'static str,
    expect_pages: usize,
}

const LIVE: &[LiveCase] = &[
    LiveCase {
        name: "https example",
        kind: "single",
        urls: &["https://example.com/"],
        needle: "documentation examples",
        final_prefix: "https://example.com",
        expect_pages: 1,
    },
    LiveCase {
        name: "https 302 redirect",
        kind: "single",
        urls: &["https://httpbin.org/redirect-to?url=https://example.com/&status_code=302"],
        needle: "documentation examples",
        final_prefix: "https://example.com",
        expect_pages: 1,
    },
    LiveCase {
        name: "https books",
        kind: "single",
        urls: &["https://books.toscrape.com/"],
        needle: "Books to Scrape",
        final_prefix: "https://books.toscrape.com",
        expect_pages: 1,
    },
    LiveCase {
        name: "https quotes",
        kind: "single",
        urls: &["https://quotes.toscrape.com/"],
        needle: "Albert Einstein",
        final_prefix: "https://quotes.toscrape.com",
        expect_pages: 1,
    },
    LiveCase {
        name: "https rust apex",
        kind: "single",
        urls: &["https://www.rust-lang.org/"],
        needle: "Install",
        final_prefix: "https://rust-lang.org/",
        expect_pages: 1,
    },
    LiveCase {
        name: "https books batch",
        kind: "batch",
        urls: &[
            "https://books.toscrape.com/",
            "https://books.toscrape.com/catalogue/page-2.html",
        ],
        needle: "Books to Scrape",
        final_prefix: "https://books.toscrape.com",
        expect_pages: 2,
    },
    LiveCase {
        name: "https books deep",
        kind: "deep",
        urls: &["https://books.toscrape.com/"],
        needle: "Books to Scrape",
        final_prefix: "https://books.toscrape.com",
        expect_pages: 3,
    },
];

struct Side {
    ms: f64,
    pages: usize,
    ok_pages: usize,
    ok: bool,
    error: String,
}

#[compio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let pages = Arc::new(site());
    std::thread::spawn(move || serve(listener, pages));

    let origin = format!("http://127.0.0.1:{port}");
    let single = format!("{origin}/article");
    let deep = format!("{origin}/");
    let batch: Vec<String> = (1..=LEAVES).map(|i| format!("{origin}/p/{i}")).collect();
    let article = article_html();

    let cache_dir = std::env::temp_dir().join(format!("oxcrawl-compare-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache_dir);
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: cache_dir.clone(),
        per_host_rps: 10_000.0,
        max_in_flight: 8,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
        sign_requests: true,
        unpaced: false,
    })
    .expect("bootstrap");

    eprintln!("warmup oxcrawl");
    let _ = crawler.arun(&single, run_cfg(None)).await;

    eprintln!("time oxcrawl single");
    let rs_single = time_single(&crawler, &single).await;
    eprintln!("time oxcrawl batch");
    let rs_batch = time_batch(&crawler, &batch).await;
    eprintln!("time oxcrawl deep");
    let rs_deep = time_deep(&crawler, &deep).await;
    eprintln!("time oxcrawl markdown");
    let rs_markdown = time_markdown(&article);
    eprintln!("time oxcrawl live https");
    let mut rs_live = Vec::with_capacity(LIVE.len());
    for item in LIVE {
        eprintln!("time oxcrawl {}", item.name);
        rs_live.push(time_live(&crawler, item).await);
    }

    eprintln!("time crawl4ai");
    let ai = match crawl4ai(&origin, &single, &batch, &deep, &article).await {
        Ok(value) => value,
        Err(err) => {
            eprintln!("crawl4ai failed: {err}");
            let _ = std::fs::remove_dir_all(&cache_dir);
            std::process::exit(1);
        }
    };
    let _ = std::fs::remove_dir_all(&cache_dir);

    let version = ai
        .get("version")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    if let Some(err) = ai.get("error").and_then(|v| v.as_str()) {
        eprintln!("crawl4ai error: {err}");
        std::process::exit(1);
    }
    let ai_single = side(&ai, "single");
    let ai_batch = side(&ai, "batch");
    let ai_deep = side(&ai, "deep");
    let ai_markdown = side(&ai, "markdown");

    println!(
        "oxcrawl {pkg} vs crawl4ai {version}",
        pkg = env!("CARGO_PKG_VERSION")
    );
    println!("localhost HTTP, cache bypass, robots off, concurrency 8, mean_delay 0");
    println!("speedup = crawl4ai time / oxcrawl time");
    println!();
    println!(
        "{:<width$} {:>12} {:>12} {:>10}  result",
        "scenario",
        "oxcrawl",
        "crawl4ai",
        "speedup",
        width = NAME_WIDTH
    );
    let mut failed = false;
    failed |= print_row(
        "single page",
        &rs_single,
        &ai_single,
        "pages",
        "both contain \"Integration\"",
    );
    failed |= print_row(
        &format!("batch {LEAVES} urls"),
        &rs_batch,
        &ai_batch,
        "pages",
        &format!("{LEAVES} leaf pages contain \"Leaf page\""),
    );
    failed |= print_row(
        "deep bfs",
        &rs_deep,
        &ai_deep,
        "pages",
        "index + 8 leaves, both contain the index and a leaf",
    );
    failed |= print_row(
        &format!("markdown x{MARKDOWN_ITERS}"),
        &rs_markdown,
        &ai_markdown,
        "iters",
        "same HTML, both contain \"Integration\"",
    );
    println!();
    println!("public HTTPS, cache bypass, robots on, page timeout 20s");
    for (item, rs) in LIVE.iter().zip(&rs_live) {
        failed |= print_row(
            item.name,
            rs,
            &live_side(&ai, item.name),
            "pages",
            &live_expect(item),
        );
    }
    if failed {
        println!();
        println!("result: fail");
        std::process::exit(1);
    }
    println!();
    println!("result: pass");
}

fn print_row(name: &str, rs: &Side, ai: &Side, count: &str, expect: &str) -> bool {
    let speedup = if rs.ms > 0.0 && ai.ms > 0.0 {
        format!("{:.2}x", ai.ms / rs.ms)
    } else {
        "n/a".to_string()
    };
    let mut notes = Vec::new();
    if rs.ok && ai.ok {
        notes.push(expect.to_string());
    }
    notes.push(format!(
        "{count} {}/{} vs {}/{}",
        rs.ok_pages, rs.pages, ai.ok_pages, ai.pages
    ));
    if !rs.error.is_empty() {
        notes.push(format!("oxcrawl: {}", rs.error));
    }
    if !ai.error.is_empty() {
        notes.push(format!("crawl4ai: {}", ai.error));
    }
    println!(
        "{:<width$} {:>12} {:>12} {:>10}  {}",
        name,
        format!("{:.2} ms", rs.ms),
        format!("{:.2} ms", ai.ms),
        speedup,
        notes.join("; "),
        width = NAME_WIDTH
    );
    !(rs.ok && ai.ok)
}

fn live_expect(item: &LiveCase) -> String {
    format!(
        "both contain \"{}\", final {}",
        item.needle, item.final_prefix
    )
}

fn live_side(value: &Value, name: &str) -> Side {
    let Some(items) = value.get("live").and_then(|item| item.as_array()) else {
        return Side {
            ms: 0.0,
            pages: 0,
            ok_pages: 0,
            ok: false,
            error: "missing live".into(),
        };
    };
    let Some(item) = items
        .iter()
        .find(|item| item.get("name").and_then(|name| name.as_str()) == Some(name))
    else {
        return Side {
            ms: 0.0,
            pages: 0,
            ok_pages: 0,
            ok: false,
            error: format!("missing {name}"),
        };
    };
    Side {
        ms: item["ms"].as_f64().unwrap_or(0.0),
        pages: item["pages"].as_u64().unwrap_or(0) as usize,
        ok_pages: item["ok_pages"].as_u64().unwrap_or(0) as usize,
        ok: item["ok"].as_bool().unwrap_or(false),
        error: item["error"].as_str().unwrap_or("").to_string(),
    }
}

fn side(value: &Value, name: &str) -> Side {
    let item = &value[name];
    Side {
        ms: item["ms"].as_f64().unwrap_or(0.0),
        pages: item["pages"].as_u64().unwrap_or(0) as usize,
        ok_pages: item["ok_pages"].as_u64().unwrap_or(0) as usize,
        ok: item["ok"].as_bool().unwrap_or(false),
        error: item["error"].as_str().unwrap_or("").to_string(),
    }
}

fn run_cfg(deep: Option<DeepCrawlConfig>) -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        deep,
        ..CrawlerRunConfig::default()
    }
}

fn live_cfg(deep: Option<DeepCrawlConfig>) -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 20_000,
        // Match scripts/crawl4ai_compare.py. The library default of 200 drops
        // short text such as "Albert Einstein" from raw markdown.
        word_count_threshold: 0,
        deep,
        ..CrawlerRunConfig::default()
    }
}

fn deep_cfg() -> DeepCrawlConfig {
    DeepCrawlConfig {
        strategy: DeepStrategy::Bfs,
        max_depth: 1,
        max_pages: LEAVES + 1,
        include_external: false,
        ..DeepCrawlConfig::default()
    }
}

async fn time_single(crawler: &Crawler, url: &str) -> Side {
    let started = Instant::now();
    let pages = crawler.arun(url, run_cfg(None)).await;
    let ms = millis(started.elapsed());
    note_pages(ms, &pages, |text| text.contains(NEEDLE_SINGLE))
}

async fn time_batch(crawler: &Crawler, urls: &[String]) -> Side {
    let started = Instant::now();
    let pages = crawler.arun_many(urls, run_cfg(None)).await;
    let ms = millis(started.elapsed());
    let mut side = note_pages(ms, &pages, |text| text.contains(NEEDLE_LEAF));
    if pages.len() != urls.len() {
        side.ok = false;
        side.error = format!("expected {} urls, got {}", urls.len(), pages.len());
    }
    side
}

async fn time_live(crawler: &Crawler, item: &LiveCase) -> Side {
    let mut side = time_live_once(crawler, item).await;
    if !side.ok {
        oxcrawl_async::sleep(Duration::from_millis(400)).await;
        side = time_live_once(crawler, item).await;
    }
    side
}

async fn time_live_once(crawler: &Crawler, item: &LiveCase) -> Side {
    let deep = (item.kind == "deep").then(|| DeepCrawlConfig {
        strategy: DeepStrategy::Bfs,
        max_depth: 1,
        max_pages: item.expect_pages,
        include_external: false,
        ..DeepCrawlConfig::default()
    });
    let cfg = live_cfg(deep);
    let started = Instant::now();
    let pages = if item.kind == "batch" {
        let urls: Vec<String> = item.urls.iter().map(|url| (*url).to_string()).collect();
        crawler.arun_many(&urls, cfg).await
    } else {
        crawler.arun(item.urls[0], cfg).await
    };
    let ms = millis(started.elapsed());
    let needle = item.needle;
    let mut side = note_pages(ms, &pages, |text| text.contains(needle));
    if pages.len() != item.expect_pages {
        side.ok = false;
        let msg = format!("expected {} pages, got {}", item.expect_pages, pages.len());
        side.error = join_note(side.error, msg);
    }
    if pages
        .iter()
        .any(|page| !page.final_url.starts_with(item.final_prefix))
    {
        side.ok = false;
        let finals = pages
            .iter()
            .map(|page| page.final_url.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        side.error = join_note(side.error, format!("final {finals}"));
    }
    side
}

fn join_note(error: String, msg: String) -> String {
    if error.is_empty() {
        msg
    } else {
        format!("{error}; {msg}")
    }
}

async fn time_deep(crawler: &Crawler, url: &str) -> Side {
    let started = Instant::now();
    let pages = crawler.arun(url, run_cfg(Some(deep_cfg()))).await;
    let ms = millis(started.elapsed());
    let mut side = note_pages(ms, &pages, |text| {
        text.contains(NEEDLE_INDEX) && text.contains(NEEDLE_LEAF)
    });
    if pages.len() != LEAVES + 1 {
        side.ok = false;
        if side.error.is_empty() {
            side.error = format!("expected {} pages, got {}", LEAVES + 1, pages.len());
        }
    }
    side
}

fn time_markdown(html: &str) -> Side {
    let page = oxcrawl::FetchedPage {
        url: "http://127.0.0.1/article".into(),
        final_url: "http://127.0.0.1/article".into(),
        status: 200,
        headers: Vec::new(),
        body: html.as_bytes().to_vec(),
        early_links: Vec::new(),
        screenshot: None,
        pdf: None,
        js_result: None,
        ..oxcrawl::FetchedPage::default()
    };
    let cfg = CrawlerRunConfig::default();
    let started = Instant::now();
    let mut rendered = String::new();
    for _ in 0..MARKDOWN_ITERS {
        rendered = HtmlProcessor.process(&page, &cfg).markdown.raw;
    }
    let text = rendered;
    Side {
        ms: millis(started.elapsed()),
        pages: MARKDOWN_ITERS,
        ok_pages: MARKDOWN_ITERS,
        ok: text.contains(NEEDLE_SINGLE),
        error: String::new(),
    }
}

fn note_pages(ms: f64, pages: &[oxcrawl::CrawlResult], contains: impl Fn(&str) -> bool) -> Side {
    let text = pages
        .iter()
        .map(|page| page.markdown.raw.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let ok_pages = pages.iter().filter(|page| page.success).count();
    let errors = pages
        .iter()
        .filter(|page| !page.success && !page.error_message.is_empty())
        .map(|page| page.error_message.as_str())
        .collect::<Vec<_>>()
        .join("; ");
    let has = contains(&text);
    Side {
        ms,
        pages: pages.len(),
        ok_pages,
        ok: ok_pages == pages.len() && !pages.is_empty() && has && errors.is_empty(),
        error: errors,
    }
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_secs_f64() * 1000.0
}

async fn crawl4ai(
    origin: &str,
    single: &str,
    batch: &[String],
    deep: &str,
    article: &str,
) -> std::io::Result<Value> {
    let python = std::env::var("CRAWL4AI_PYTHON").unwrap_or_else(|_| "python3".into());
    let script = std::env::var("CRAWL4AI_COMPARE_PY")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("scripts/crawl4ai_compare.py"));
    let spec = json!({
        "ua": oxcrawl::default_user_agent(),
        "origin": origin,
        "single_url": single,
        "batch_urls": batch,
        "deep_url": deep,
        "expect_pages": LEAVES + 1,
        "markdown_html": article,
        "markdown_iters": MARKDOWN_ITERS,
        "live": LIVE.iter().map(|item| json!({
            "name": item.name,
            "kind": item.kind,
            "url": item.urls.first().copied().unwrap_or(""),
            "urls": item.urls,
            "needle": item.needle,
            "final_prefix": item.final_prefix,
            "expect_pages": item.expect_pages,
            "robots": true,
        })).collect::<Vec<_>>(),
        "needles": {
            "single": NEEDLE_SINGLE,
            "batch": NEEDLE_LEAF,
            "index": NEEDLE_INDEX,
            "leaf": NEEDLE_LEAF,
            "markdown": NEEDLE_SINGLE,
        }
    });
    oxcrawl_async::island::initialize();
    oxcrawl_async::island::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let mut child = tokio::process::Command::new(python)
            .arg(&script)
            .env("CRAWL4AI_NO_CLOUD_NOTICE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(spec.to_string().as_bytes()).await?;
        drop(stdin);
        let output = oxcrawl_async::timeout(Duration::from_secs(360), child.wait_with_output())
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "crawl4ai timed out")
            })??;
        let text = String::from_utf8_lossy(&output.stdout);
        let line = text
            .lines()
            .find(|line| line.starts_with("CRAWL4AI_JSON "))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("no CRAWL4AI_JSON line (status {})", output.status),
                )
            })?;
        serde_json::from_str(line.trim_start_matches("CRAWL4AI_JSON "))
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))
    })
    .await
}

fn article_html() -> String {
    "<html><head><title>Hello</title></head><body><h1>Integration</h1><p>This comparison article is long enough for both crawlers to keep the page and render the heading.</p></body></html>".into()
}

fn site() -> HashMap<String, Vec<u8>> {
    let mut pages = HashMap::new();
    let mut index = String::from(
        "<html><head><title>Index</title></head><body><h1>Index</h1><p>Index of the comparison site. Follow the numbered pages below for the deep crawl.</p>",
    );
    for i in 1..=LEAVES {
        index.push_str(&format!("<a href=\"/p/{i}\">page {i}</a> "));
        pages.insert(
            format!("/p/{i}"),
            format!("<html><head><title>Leaf {i}</title></head><body><h1>Leaf</h1><p>Leaf page {i}. Shared sentence so both crawlers accept the document and keep the heading.</p></body></html>").into_bytes(),
        );
    }
    index.push_str("</body></html>");
    pages.insert("/".into(), index.into_bytes());
    pages.insert("/article".into(), article_html().into_bytes());
    pages
}

fn serve(listener: TcpListener, pages: Arc<HashMap<String, Vec<u8>>>) {
    for stream in listener.incoming() {
        let Ok(sock) = stream else {
            break;
        };
        let pages = Arc::clone(&pages);
        std::thread::spawn(move || handle(sock, pages));
    }
}

fn handle(mut sock: TcpStream, pages: Arc<HashMap<String, Vec<u8>>>) {
    let _ = sock.set_nodelay(true);
    let _ = sock.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match sock.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
        while let Some(end) = header_end(&buf) {
            let head = String::from_utf8_lossy(&buf[..end]).to_string();
            buf.drain(..end);
            let path = request_path(&head);
            let close = head.to_ascii_lowercase().contains("connection: close");
            let (status, body) = match pages.get(&path) {
                Some(body) => ("200 OK", body.as_slice()),
                None => ("404 Not Found", &b""[..]),
            };
            let conn = if close { "close" } else { "keep-alive" };
            let header = format!(
                "HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
                body.len()
            );
            if sock.write_all(header.as_bytes()).is_err() || sock.write_all(body).is_err() {
                return;
            }
            if close {
                return;
            }
        }
    }
}

fn header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

fn request_path(head: &str) -> String {
    let line = head.lines().next().unwrap_or("");
    let raw = line.split_whitespace().nth(1).unwrap_or("/");
    let path = raw.split('?').next().unwrap_or("/");
    if path.is_empty() {
        "/".to_string()
    } else {
        path.to_string()
    }
}
