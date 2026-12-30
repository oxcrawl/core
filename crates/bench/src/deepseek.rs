//! Manual comparison of oxcrawl HTTP fetch+Markdown against DeepSeek Fetch.
//!
//! Not part of CI. Needs `DEEPSEEK_API_KEY`. DeepSeek Fetch is billed per
//! successful request (5 CNY / 1k). Same public HTTPS URLs on both sides,
//! serial timing, cache bypass. Pass only when oxcrawl is faster and keeps
//! at least 90% of DeepSeek's markdown volume. `--report` prints that table
//! and exits 0 either way.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use oxcrawl::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options, default_user_agent};
use oxcrawl_async::hyper_exec::IslandExecutor;
use serde_json::{Value, json};
use std::time::Instant;

const FETCH_URL: &str = "https://api.deepseek.com/v1/tools/fetch";
const TIMED_PASSES: usize = 2;
const NAME_WIDTH: usize = 28;

// Own product site — unlikely to be in DeepSeek's hot index.
const URLS: &[&str] = &[
    "https://oxcrawl.ffgan.com/",
    "https://oxcrawl.ffgan.com/docs.html",
    "https://oxcrawl.ffgan.com/login.html",
];

struct Side {
    ms: f64,
    ok: bool,
    title: String,
    markdown_chars: usize,
    cjk: usize,
    error: String,
}

struct DeepSeek {
    api_key: String,
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

fn report_only() -> bool {
    let mut report = false;
    for arg in std::env::args().skip(1) {
        if arg == "--report" {
            report = true;
        } else {
            eprintln!("usage: DEEPSEEK_API_KEY=... oxcrawl-deepseek [--report]");
            std::process::exit(1);
        }
    }
    report
}

#[compio::main]
async fn main() {
    let report = report_only();
    let api_key = match std::env::var("DEEPSEEK_API_KEY") {
        Ok(key) if !key.trim().is_empty() => key,
        _ => {
            eprintln!("usage: DEEPSEEK_API_KEY=... oxcrawl-deepseek [--report]");
            eprintln!("DeepSeek Fetch is billed per successful request; not part of CI.");
            std::process::exit(1);
        }
    };
    eprintln!("DeepSeek Fetch is billed per successful request (5 CNY / 1k)");

    let ua = default_user_agent();
    let cache_dir = std::env::temp_dir().join(format!("oxcrawl-deepseek-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache_dir);
    let browser = oxcrawl::BrowserConfig {
        user_agent: ua.clone(),
        ..Default::default()
    };
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: cache_dir.clone(),
        per_host_rps: 10_000.0,
        max_in_flight: 1,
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
        user_agent: Some(ua),
        word_count_threshold: 0,
        ..CrawlerRunConfig::default()
    };
    let deepseek = DeepSeek::new(api_key);

    let mut rs_sides = Vec::with_capacity(URLS.len());
    let mut ds_sides = Vec::with_capacity(URLS.len());
    for url in URLS {
        eprintln!("warmup oxcrawl {url}");
        let _ = time_oxcrawl(&crawler, &cfg, url).await;
        eprintln!("time oxcrawl {url}");
        rs_sides.push(median_side(|| time_oxcrawl(&crawler, &cfg, url)).await);

        eprintln!("warmup deepseek {url}");
        let _ = deepseek.fetch(url).await;
        eprintln!("time deepseek {url}");
        ds_sides.push(median_side(|| deepseek.fetch(url)).await);
    }
    let _ = std::fs::remove_dir_all(&cache_dir);

    println!("oxcrawl {} vs DeepSeek Fetch", env!("CARGO_PKG_VERSION"));
    println!("public HTTPS, cache bypass, robots on, serial, same URL list");
    println!("speedup = deepseek time / oxcrawl time");
    println!();
    println!(
        "{:<width$} {:>12} {:>12} {:>10}  content",
        "url",
        "oxcrawl",
        "deepseek",
        "speedup",
        width = NAME_WIDTH
    );

    let mut failed = false;
    let mut rs_total_ms = 0.0;
    let mut ds_total_ms = 0.0;
    let mut rs_chars = 0usize;
    let mut ds_chars = 0usize;
    for (url, (rs, ds)) in URLS.iter().zip(rs_sides.iter().zip(ds_sides.iter())) {
        rs_total_ms += rs.ms;
        ds_total_ms += ds.ms;
        rs_chars += rs.markdown_chars;
        ds_chars += ds.markdown_chars;
        let label = short_url(url);
        let speedup = if rs.ms > 0.0 && ds.ms > 0.0 {
            format!("{:.2}x", ds.ms / rs.ms)
        } else {
            "n/a".into()
        };
        let mut notes = Vec::new();
        if rs.ok && ds.ok {
            notes.push(format!(
                "md {}/{} cjk {}/{} title {}/{}",
                rs.markdown_chars,
                ds.markdown_chars,
                rs.cjk,
                ds.cjk,
                nonempty(&rs.title),
                nonempty(&ds.title)
            ));
        }
        if !rs.error.is_empty() {
            notes.push(format!("oxcrawl: {}", rs.error));
        }
        if !ds.error.is_empty() {
            notes.push(format!("deepseek: {}", ds.error));
        }
        println!(
            "{:<width$} {:>12} {:>12} {:>10}  {}",
            label,
            format!("{:.1} ms", rs.ms),
            format!("{:.1} ms", ds.ms),
            speedup,
            notes.join("; "),
            width = NAME_WIDTH
        );
        if !(rs.ok && ds.ok) {
            failed = true;
        }
    }

    println!();
    println!(
        "speed  total  oxcrawl {:.1} ms  deepseek {:.1} ms  {}",
        rs_total_ms,
        ds_total_ms,
        if rs_total_ms > 0.0 && ds_total_ms > 0.0 {
            format!("{:.2}x", ds_total_ms / rs_total_ms)
        } else {
            "n/a".into()
        }
    );
    println!("content  oxcrawl markdown {rs_chars}  deepseek markdown {ds_chars}");
    let rs_ok = rs_sides.iter().filter(|side| side.ok).count();
    let ds_ok = ds_sides.iter().filter(|side| side.ok).count();
    println!(
        "success  oxcrawl {rs_ok}/{}  deepseek {ds_ok}/{}",
        URLS.len(),
        URLS.len()
    );

    if rs_total_ms >= ds_total_ms {
        eprintln!("oxcrawl total wall time is not faster than DeepSeek");
        failed = true;
    }
    let min_chars = (ds_chars as f64 * 0.9).ceil() as usize;
    if rs_chars < min_chars {
        eprintln!("oxcrawl markdown {rs_chars} is below 90% of DeepSeek {ds_chars}");
        failed = true;
    }

    println!();
    if report {
        println!("result: report");
        return;
    }
    if failed {
        println!("result: fail");
        std::process::exit(1);
    }
    println!("result: pass");
}

impl DeepSeek {
    fn new(api_key: String) -> Self {
        oxcrawl_async::island::initialize();
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let https = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .expect("default TLS roots")
            .https_only()
            .enable_http1()
            .build();
        Self {
            api_key,
            client: Client::builder(IslandExecutor).build(https),
        }
    }

    async fn fetch(&self, url: &str) -> Side {
        let started = Instant::now();
        let payload = json!({ "url": url });
        let body = match serde_json::to_vec(&payload) {
            Ok(bytes) => bytes,
            Err(err) => {
                return Side {
                    ms: started.elapsed().as_secs_f64() * 1000.0,
                    ok: false,
                    title: String::new(),
                    markdown_chars: 0,
                    cjk: 0,
                    error: err.to_string(),
                };
            }
        };
        let request = match hyper::Request::builder()
            .method("POST")
            .uri(FETCH_URL)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {}", self.api_key))
            .body(Full::new(Bytes::from(body)))
        {
            Ok(request) => request,
            Err(err) => {
                return Side {
                    ms: started.elapsed().as_secs_f64() * 1000.0,
                    ok: false,
                    title: String::new(),
                    markdown_chars: 0,
                    cjk: 0,
                    error: err.to_string(),
                };
            }
        };
        let client = self.client.clone();
        let response = match oxcrawl_async::island::spawn(
            async move { client.request(request).await },
        )
        .await
        {
            Ok(response) => response,
            Err(err) => {
                return Side {
                    ms: started.elapsed().as_secs_f64() * 1000.0,
                    ok: false,
                    title: String::new(),
                    markdown_chars: 0,
                    cjk: 0,
                    error: err.to_string(),
                };
            }
        };
        let status = response.status();
        let bytes =
            match oxcrawl_async::island::spawn(async move { response.into_body().collect().await })
                .await
            {
                Ok(collected) => collected.to_bytes(),
                Err(err) => {
                    return Side {
                        ms: started.elapsed().as_secs_f64() * 1000.0,
                        ok: false,
                        title: String::new(),
                        markdown_chars: 0,
                        cjk: 0,
                        error: err.to_string(),
                    };
                }
            };
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        if !status.is_success() {
            return Side {
                ms,
                ok: false,
                title: String::new(),
                markdown_chars: 0,
                cjk: 0,
                error: format!(
                    "status {status}: {}",
                    String::from_utf8_lossy(&bytes)
                        .chars()
                        .filter(|ch| !ch.is_control())
                        .take(160)
                        .collect::<String>()
                ),
            };
        }
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(err) => {
                return Side {
                    ms,
                    ok: false,
                    title: String::new(),
                    markdown_chars: 0,
                    cjk: 0,
                    error: err.to_string(),
                };
            }
        };
        let title = value["title"].as_str().unwrap_or("").to_string();
        let content = value["content"].as_str().unwrap_or("");
        let markdown_chars = content.chars().count();
        Side {
            ms,
            ok: !content.is_empty(),
            title,
            markdown_chars,
            cjk: cjk_count(content),
            error: if content.is_empty() {
                "empty content".into()
            } else {
                String::new()
            },
        }
    }
}

async fn time_oxcrawl(crawler: &Crawler, cfg: &CrawlerRunConfig, url: &str) -> Side {
    let started = Instant::now();
    let page = crawler.arun(url, cfg.clone()).await.into_iter().next();
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let Some(page) = page else {
        return Side {
            ms,
            ok: false,
            title: String::new(),
            markdown_chars: 0,
            cjk: 0,
            error: "missing".into(),
        };
    };
    let md = page.markdown.raw.as_str();
    let markdown_chars = md.chars().count();
    let title = page.metadata.get("title").cloned().unwrap_or_default();
    let ok = page.success && !md.is_empty();
    let mut error = page.error_message;
    if page.success && md.is_empty() {
        error = "empty markdown".into();
    }
    Side {
        ms,
        ok,
        title,
        markdown_chars,
        cjk: cjk_count(md),
        error,
    }
}

async fn median_side<F, Fut>(mut run: F) -> Side
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Side>,
{
    let mut samples = Vec::with_capacity(TIMED_PASSES);
    for _ in 0..TIMED_PASSES {
        samples.push(run().await);
    }
    let mut times: Vec<f64> = samples.iter().map(|side| side.ms).collect();
    times.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = times[times.len() / 2];
    let mut best = samples
        .into_iter()
        .min_by(|a, b| match (a.ok, b.ok) {
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            _ => {
                let da = (a.ms - mid).abs();
                let db = (b.ms - mid).abs();
                da.partial_cmp(&db).unwrap_or(std::cmp::Ordering::Equal)
            }
        })
        .expect("samples");
    best.ms = mid;
    best
}

fn cjk_count(text: &str) -> usize {
    text.chars()
        .filter(|ch| ('\u{4e00}'..='\u{9fff}').contains(ch))
        .count()
}

fn short_url(url: &str) -> String {
    url.trim_start_matches("https://")
        .trim_end_matches('/')
        .chars()
        .take(NAME_WIDTH)
        .collect()
}

fn nonempty(text: &str) -> &'static str {
    if text.is_empty() { "no" } else { "yes" }
}
