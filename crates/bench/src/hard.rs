//! Diagnostic success check for a few public URLs. Not part of CI.
//!
//! Same HTTP settings as the site comparison: one User-Agent, cache bypass,
//! robots on. Prints oxcrawl and crawl4ai side by side.

use oxcrawl::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options, default_user_agent};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

const CASES: &[(&str, &str)] = &[
    ("redirect stub", "https://blog.ffgan.com/blog/"),
    ("redirect page", "https://blog.ffgan.com/page/1/"),
    ("short page", "https://example.com/"),
    (
        "cookie redirect",
        "https://httpbin.org/cookies/set/session/abc",
    ),
    ("cloudflare home", "https://www.cloudflare.com/"),
];

#[compio::main]
async fn main() {
    let ua = default_user_agent();
    let cache_dir = std::env::temp_dir().join(format!("oxcrawl-hard-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache_dir);
    let browser = oxcrawl::BrowserConfig {
        user_agent: ua.clone(),
        ..Default::default()
    };
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir,
        per_host_rps: 10_000.0,
        max_in_flight: 4,
        browser,
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
        sign_requests: true,
        unpaced: false,
    })
    .expect("bootstrap");
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 20_000,
        user_agent: Some(ua.clone()),
        word_count_threshold: 0,
        ..CrawlerRunConfig::default()
    };

    let mut rs_ok = 0usize;
    println!("oxcrawl");
    for (name, url) in CASES {
        let page = crawler.arun(url, cfg.clone()).await.into_iter().next();
        let Some(page) = page else {
            println!("  {name}  missing result  {url}");
            continue;
        };
        if page.success {
            rs_ok += 1;
        }
        let head: String = page
            .markdown
            .raw
            .chars()
            .filter(|ch| !ch.is_control())
            .take(120)
            .collect();
        println!(
            "  {name}  ok={} status={:?} final={} chars={} err={} head={head}",
            page.success,
            page.status_code,
            page.final_url,
            page.markdown.raw.chars().count(),
            page.error_message,
        );
    }
    println!("oxcrawl success {rs_ok}/{}", CASES.len());

    let urls: Vec<String> = CASES.iter().map(|(_, url)| (*url).to_string()).collect();
    match crawl4ai(&ua, &urls).await {
        Ok(report) => {
            let pages = report["pages"].as_array().cloned().unwrap_or_default();
            let ai_ok = pages
                .iter()
                .filter(|page| page["ok"].as_bool().unwrap_or(false))
                .count();
            println!("crawl4ai");
            for (case, page) in CASES.iter().zip(pages.iter()) {
                println!(
                    "  {}  ok={} status={} final={} chars={} err={} head={}",
                    case.0,
                    page["ok"].as_bool().unwrap_or(false),
                    page["status"],
                    page["final_url"].as_str().unwrap_or(""),
                    page["markdown_chars"].as_u64().unwrap_or(0),
                    page["error"].as_str().unwrap_or(""),
                    page["markdown_head"]
                        .as_str()
                        .unwrap_or("")
                        .replace('\n', " "),
                );
            }
            println!("crawl4ai success {ai_ok}/{}", pages.len());
        }
        Err(err) => println!("crawl4ai unavailable: {err}"),
    }
}

async fn crawl4ai(ua: &str, urls: &[String]) -> std::io::Result<Value> {
    let python = std::env::var("CRAWL4AI_PYTHON").unwrap_or_else(|_| "python3".into());
    let script = std::env::var("CRAWL4AI_HARD_PY")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("scripts/crawl4ai_hard.py"));
    let spec = json!({ "ua": ua, "urls": urls });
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
        let output = oxcrawl_async::timeout(Duration::from_secs(180), child.wait_with_output())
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
        let json = line.trim_start_matches("CRAWL4AI_JSON ");
        serde_json::from_str(json)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
    })
    .await
}
