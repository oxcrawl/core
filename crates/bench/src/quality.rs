//! Live quality investigation. All ordinary file I/O is confined to this bench.
use async_trait::async_trait;
use crawl4rs::*;
use crawl4rs_html::HtmlProcessor;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

struct Capture {
    inner: Arc<dyn Fetcher>,
    dir: PathBuf,
    lane: &'static str,
    count: AtomicUsize,
}
#[async_trait]
impl Fetcher for Capture {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let requested = req.url.clone();
        let page = self.inner.fetch(req).await?;
        let n = self.count.fetch_add(1, Ordering::Relaxed);
        if n >= 32 {
            return Err(CrawlError::fetch("snapshot attempt bound exceeded"));
        }
        let stem = format!("{}-{n}", self.lane);
        std::fs::write(self.dir.join(format!("{stem}.body")), &page.body)?;
        write_json(
            &self.dir.join(format!("{stem}.json")),
            &json!({
                "requested":requested,"url":page.url,"final_url":page.final_url,"status":page.status,
                "headers":page.headers,"truncated":page.truncated,"body_hash":crawl4rs_simd::xxh3(&page.body),
                "bytes":page.body.len(),"unix_seconds":now(),"lane":self.lane
            }),
        );
        Ok(page)
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).expect("write artifact");
}
fn reference(result: &CrawlResult) -> Value {
    let Some(raw) = &result.js_result else {
        return Value::Null;
    };
    let Ok(v) = serde_json::from_str::<Value>(raw) else {
        return Value::Null;
    };
    v.pointer("/result/result/value").cloned().unwrap_or(v)
}
fn save_result(dir: &Path, mut result: CrawlResult) {
    if let Some(bytes) = result.screenshot.take() {
        std::fs::write(dir.join("screenshot.png"), bytes).unwrap();
    }
    std::fs::write(dir.join("page.html"), &result.html).unwrap();
    std::fs::write(dir.join("page.md"), &result.markdown.raw).unwrap();
    write_json(&dir.join("reference.json"), &reference(&result));
    write_json(
        &dir.join("result.json"),
        &serde_json::to_value(result).unwrap(),
    );
}
#[compio::main]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("capture") => capture(&args).await,
        Some("replay") => replay(&args).await,
        _ => panic!("usage: crawl4rs-quality capture MANIFEST OUT [ID] | replay OUT LABEL"),
    }
}
async fn capture(args: &[String]) {
    let sites: Value = serde_json::from_slice(&std::fs::read(&args[2]).unwrap()).unwrap();
    let out = PathBuf::from(&args[3]);
    std::fs::create_dir_all(&out).unwrap();
    let ua = default_user_agent();
    let browser = BrowserConfig {
        viewport_width: 1280,
        viewport_height: 900,
        headers: vec![("Accept-Language".into(), "en-US,en;q=0.8".into())],
        ..Default::default()
    };
    let owner = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        per_host_rps: 1.0,
        max_in_flight: 2,
        browser,
        local_browser: true,
        ..Default::default()
    })
    .await
    .expect("mandatory io_uring");
    let environment = json!({"timestamp":now(),"ua":ua,"io":owner.io_report(),"viewport":[1280,900],"language":"en-US,en;q=0.8","max_in_flight":2,"rps":1,"timeout_ms":30000,"max_retries":1,
    "source_hashes":{
        "html":crawl4rs_simd::xxh3(include_bytes!("../../html/src/process.rs")),
        "pipeline":crawl4rs_simd::xxh3(include_bytes!("../../core/src/pipeline.rs")),
        "engine":crawl4rs_simd::xxh3(include_bytes!("../../fetch-uring/src/engine.rs")),
        "browser":crawl4rs_simd::xxh3(include_bytes!("../../fetch-browser/src/cdp.rs")),
        "reference":crawl4rs_simd::xxh3(include_bytes!("../quality/reference.js"))
    }});
    write_json(&out.join("environment.json"), &environment);
    for site in sites.as_array().unwrap().iter().take(32) {
        let id = site["id"].as_str().unwrap();
        assert!(id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        if args.get(4).is_some_and(|filter| filter != id) {
            continue;
        }
        for (mode, lane) in [
            (FetchMode::Http, "http"),
            (FetchMode::Browser, "browser"),
            (FetchMode::Auto, "auto"),
        ] {
            if mode == FetchMode::Auto && site["dynamic"] != true {
                continue;
            }
            let dir = out.join(id).join(lane);
            if dir.join("result.json").exists() {
                continue;
            }
            std::fs::create_dir_all(&dir).unwrap();
            write_json(&dir.join("site.json"), site);
            write_json(&dir.join("environment.json"), &environment);
            let mut pipeline = owner.pipeline().clone();
            pipeline.http = Arc::new(Capture {
                inner: pipeline.http.clone(),
                dir: dir.clone(),
                lane: "http",
                count: AtomicUsize::new(0),
            });
            pipeline.browser = Arc::new(Capture {
                inner: pipeline.browser.clone(),
                dir: dir.clone(),
                lane: "browser",
                count: AtomicUsize::new(0),
            });
            let crawler = Crawler::from_pipeline(pipeline);
            let mut cfg = CrawlerRunConfig {
                fetch_mode: mode,
                cache_mode: CacheMode::Bypass,
                check_robots_txt: true,
                page_timeout_ms: 30_000,
                max_retries: 1,
                user_agent: Some(ua.clone()),
                headers: vec![("Accept-Language".into(), "en-US,en;q=0.8".into())],
                include_raw_html: true,
                include_links: true,
                include_images: true,
                ..Default::default()
            };
            if mode == FetchMode::Browser {
                cfg.screenshot = true;
                cfg.delay_before_return_html_ms = 1000;
                cfg.js_code = vec![
                    include_str!("../quality/reference.js")
                        .replace("ROOT_SELECTOR", &site["root"].to_string()),
                ];
            }
            let start = Instant::now();
            eprintln!("capture {id}/{lane} {}", site["url"]);
            let result = crawler
                .arun(site["url"].as_str().unwrap(), cfg)
                .await
                .remove(0);
            eprintln!(
                "  ok={} status={:?} {:.1}s {}",
                result.success,
                result.status_code,
                start.elapsed().as_secs_f64(),
                result.error_message
            );
            save_result(&dir, result);
        }
    }
}
async fn replay(args: &[String]) {
    let out = Path::new(&args[2]);
    let label = &args[3];
    assert!(
        label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    for site in std::fs::read_dir(out)
        .unwrap()
        .flatten()
        .filter(|e| e.path().is_dir())
    {
        for lane in ["http", "browser", "auto"] {
            let dir = site.path().join(lane);
            let path = dir.join("result.json");
            if !path.exists() {
                continue;
            }
            let result: CrawlResult =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            if result.html.is_empty() {
                continue;
            }
            let page = FetchedPage {
                url: result.url,
                final_url: result.final_url,
                status: result.status_code.unwrap_or(0),
                headers: result.response_headers,
                body: result.html.into_bytes(),
                ..Default::default()
            };
            let processed =
                run_cpu(move || HtmlProcessor.process(&page, &Default::default())).await;
            write_json(
                &dir.join(format!("replay-{label}.json")),
                &json!({"plain_text":processed.plain_text,"markdown":processed.markdown,"links":processed.links,"media":processed.media,"metadata":processed.metadata,"tables":processed.tables}),
            );
        }
    }
}
