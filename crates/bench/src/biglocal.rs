//! Local multi-page site and a timed HTTP comparison against crawl4ai.
//!
//! `serve` keeps the site up. `compare` fetches every article with crawl4rs,
//! then asks crawl4ai for the same list.

use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options, default_user_agent};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAGES: usize = 2000;
const SECTIONS: usize = 10;
const CONCURRENCY: usize = 16;
const PORT: u16 = 8765;
const PYTHON: &str = "/home/operator/.cache/crawl4ai-venv/bin/python";
const AI_PY: &str = "/tmp/bigsite_ai.py";

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("serve") => serve_forever(),
        Some("compare") => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(compare());
        }
        _ => {
            eprintln!("usage: crawl4rs-biglocal serve|compare");
            std::process::exit(2);
        }
    }
}

fn serve_forever() {
    let pages = Arc::new(site());
    let docs: Vec<_> = pages
        .iter()
        .filter(|(path, _)| path.starts_with("/doc/"))
        .map(|(_, body)| body.len())
        .collect();
    let avg = docs.iter().sum::<usize>() / docs.len().max(1);
    let listener = TcpListener::bind(("127.0.0.1", PORT)).expect("bind 127.0.0.1:8765");
    println!(
        "listening http://127.0.0.1:{PORT} pages {} docs {} avg_doc_bytes {avg}",
        pages.len(),
        docs.len()
    );
    serve(listener, pages);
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
    let _ = sock.set_read_timeout(Some(Duration::from_secs(8)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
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
            let (status, kind, body) = match pages.get(&path) {
                Some(body) if path == "/health" => ("200 OK", "text/plain", body.as_slice()),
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

async fn compare() {
    let origin = format!("http://127.0.0.1:{PORT}");
    wait_ready(&origin);
    let urls: Vec<String> = (0..PAGES)
        .map(|doc| format!("{origin}/doc/{doc}"))
        .collect();
    let ua = default_user_agent();
    let cache_dir = std::env::temp_dir().join(format!("crawl4rs-biglocal-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache_dir);
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir,
        per_host_rps: 10_000.0,
        max_in_flight: CONCURRENCY,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
    })
    .expect("bootstrap");
    let cfg = run_cfg(&ua);
    eprintln!("warmup crawl4rs");
    let _ = crawler.arun_many(&urls[..CONCURRENCY], cfg.clone()).await;
    eprintln!("time crawl4rs");
    let started = Instant::now();
    let pages = crawler.arun_many(&urls, cfg).await;
    let rs_ms = started.elapsed().as_secs_f64() * 1000.0;
    let rs = summarize(&pages);
    eprintln!("time crawl4ai");
    let ai = crawl4ai(&ua, &urls).await.expect("crawl4ai");
    print_report(rs_ms, &rs, &ai);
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

struct Summary {
    pages: usize,
    ok_pages: usize,
    marker_hits: usize,
    markdown_chars: usize,
    fetch_ms: Vec<f64>,
    process_ms: Vec<f64>,
    error: String,
}

fn summarize(pages: &[crawl4rs::CrawlResult]) -> Summary {
    let mut fetch_ms = Vec::with_capacity(pages.len());
    let mut process_ms = Vec::with_capacity(pages.len());
    let mut markdown_chars = 0;
    let mut marker_hits = 0;
    let mut errors = Vec::new();
    for page in pages {
        fetch_ms.push(page.fetch_us as f64 / 1000.0);
        process_ms.push(page.process_us as f64 / 1000.0);
        markdown_chars += page.markdown.raw.len();
        if let Some(token) = token_of(&page.url) {
            if page.markdown.raw.contains(&token) {
                marker_hits += 1;
            }
        }
        if !page.success && !page.error_message.is_empty() {
            errors.push(page.error_message.clone());
        }
    }
    fetch_ms.sort_by(f64::total_cmp);
    process_ms.sort_by(f64::total_cmp);
    Summary {
        pages: pages.len(),
        ok_pages: pages.iter().filter(|page| page.success).count(),
        marker_hits,
        markdown_chars,
        fetch_ms,
        process_ms,
        error: errors.join("; "),
    }
}

fn token_of(url: &str) -> Option<String> {
    let tail = url.trim_end_matches('/').rsplit('/').next()?;
    Some(format!("page-token-{tail}"))
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[index]
}

async fn crawl4ai(ua: &str, urls: &[String]) -> std::io::Result<Value> {
    let spec = json!({
        "ua": ua,
        "urls": urls,
        "concurrency": CONCURRENCY,
    });
    let mut child = tokio::process::Command::new(PYTHON)
        .arg(AI_PY)
        .env("CRAWL4AI_NO_CLOUD_NOTICE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut stdin = child.stdin.take().expect("stdin");
    use tokio::io::AsyncWriteExt;
    stdin.write_all(spec.to_string().as_bytes()).await?;
    drop(stdin);
    let output = tokio::time::timeout(Duration::from_secs(600), child.wait_with_output())
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "crawl4ai timed out"))??;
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

fn print_report(rs_ms: f64, rs: &Summary, ai: &Value) {
    let ai_ms = ai["ms"].as_f64().unwrap_or(0.0);
    let ai_ok = ai["ok_pages"].as_u64().unwrap_or(0);
    let ai_pages = ai["pages"].as_u64().unwrap_or(0);
    let ai_hits = ai["marker_hits"].as_u64().unwrap_or(0);
    let ai_chars = ai["markdown_chars"].as_u64().unwrap_or(0);
    let ai_version = ai["version"].as_str().unwrap_or("");
    let ai_error = ai["error"].as_str().unwrap_or("");
    println!("site http://127.0.0.1:{PORT}");
    println!(
        "docs {PAGES}  concurrency {CONCURRENCY}  http  cache bypass  robots off  per_host_rps 10000"
    );
    println!(
        "crawl4rs  {rs_ms:.1} ms  ok {}/{}  marker {}  markdown_chars {}  fetch_p50 {:.1} ms  fetch_p95 {:.1} ms  process_p50 {:.1} ms  process_p95 {:.1} ms  {:.1} pages/s",
        rs.ok_pages,
        rs.pages,
        rs.marker_hits,
        rs.markdown_chars,
        percentile(&rs.fetch_ms, 0.50),
        percentile(&rs.fetch_ms, 0.95),
        percentile(&rs.process_ms, 0.50),
        percentile(&rs.process_ms, 0.95),
        pages_per_sec(rs.ok_pages, rs_ms),
    );
    if !rs.error.is_empty() {
        println!("crawl4rs_error {}", trim(&rs.error));
    }
    println!(
        "crawl4ai {ai_version}  {ai_ms:.1} ms  ok {ai_ok}/{ai_pages}  marker {ai_hits}  markdown_chars {ai_chars}  {:.1} pages/s",
        pages_per_sec(ai_ok as usize, ai_ms),
    );
    if !ai_error.is_empty() {
        println!("crawl4ai_error {}", trim(ai_error));
    }
    if rs_ms > 0.0 && ai_ms > 0.0 {
        println!("wall_ratio crawl4rs/crawl4ai {:.3}", rs_ms / ai_ms);
    }
}

fn pages_per_sec(pages: usize, ms: f64) -> f64 {
    if ms <= 0.0 {
        0.0
    } else {
        pages as f64 / (ms / 1000.0)
    }
}

fn trim(text: &str) -> String {
    text.chars().take(300).collect()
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
