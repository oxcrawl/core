//! Bounded, resumable English-site investigation. Ordinary I/O stays in bench.
use async_trait::async_trait;
use crawl4rs::*;
use crawl4rs_schedule::RobotsCache;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const MAX_REQUESTS: usize = 96;
const MAX_EVENTS: usize = 40_000;

struct Audit {
    events: Mutex<Vec<Value>>,
    journal: PathBuf,
}
impl Audit {
    fn push(&self, mut event: Value) {
        use std::io::Write;
        let mut events = self.events.lock().unwrap();
        assert!(
            events.len() < MAX_EVENTS,
            "investigation audit capacity exhausted"
        );
        event["at_ms"] = json!(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis()
        );
        event["sequence"] = json!(events.len());
        let mut journal = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.journal)
            .unwrap();
        writeln!(journal, "{}", event).unwrap();
        events.push(event);
    }
    fn save(&self, out: &Path) {
        let events = self.events.lock().unwrap();
        write_json(&out.join("requests.json"), &json!(*events));
    }
}
fn write_json(path: &Path, v: &Value) {
    let temporary = path.with_extension("json.tmp");
    std::fs::write(&temporary, serde_json::to_vec_pretty(v).unwrap()).unwrap();
    std::fs::rename(temporary, path).unwrap();
}

struct Meter {
    inner: Arc<dyn Fetcher>,
    audit: Arc<Audit>,
}
#[async_trait]
impl Fetcher for Meter {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let url = req.url.clone();
        self.audit.push(json!({"type":"http_dispatch","url":url}));
        let result = self.inner.fetch(req).await;
        self.audit.push(match &result {
            Ok(p) => json!({"type":"http_response","url":url,"status":p.status,"bytes":p.body.len(),"truncated":p.truncated}),
            Err(e) => json!({"type":"http_error","url":url,"error":e.to_string()}),
        });
        result
    }
}
struct Budget {
    inner: SharedNetworkPolicy,
    count: AtomicUsize,
    audit: Arc<Audit>,
    id: String,
}
#[async_trait]
impl NetworkPolicy for Budget {
    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
        let lease = self.inner.0.before(url).await;
        if lease.is_err() {
            self.audit.push(json!({"type":"browser_authorization","id":self.id,"url":url,"allowed":false,"error":lease.as_ref().err().map(ToString::to_string)}));
            return lease;
        }
        // Bound granted requests, rather than proposals still waiting on publisher pacing.
        let n = self.count.fetch_add(1, Ordering::Relaxed);
        if n >= MAX_REQUESTS {
            self.audit
                .push(json!({"type":"browser_budget_denied","id":self.id,"url":url}));
            return Err(CrawlError::PolicyDenied(
                "benchmark browser request budget exhausted".into(),
            ));
        }
        self.audit.push(json!({"type":"browser_authorization","id":self.id,"url":url,"allowed":lease.is_ok(),"error":lease.as_ref().err().map(ToString::to_string)}));
        lease
    }
    fn after(&self, url: &str, status: u16, headers: &[(String, String)], body: &[u8]) {
        self.audit.push(json!({"type":"browser_response","id":self.id,"url":url,"status":status,"inspected_bytes":body.len()}));
        self.inner.0.after(url, status, headers, body);
    }
    fn response_allowed(&self, headers: &[(String, String)]) -> bool {
        self.inner.0.response_allowed(headers)
    }
}
struct Capture {
    inner: Arc<dyn Fetcher>,
    dir: PathBuf,
    lane: &'static str,
    count: AtomicUsize,
    audit: Arc<Audit>,
}
#[async_trait]
impl Fetcher for Capture {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        // Reserve before dispatch, including failed attempts.
        let n = self.count.fetch_add(1, Ordering::Relaxed);
        if n >= 16 {
            return Err(CrawlError::fetch(
                "benchmark transport attempt budget exhausted",
            ));
        }
        if self.lane == "browser" {
            let inner = req
                .network_policy
                .take()
                .ok_or_else(|| CrawlError::fetch("missing browser policy"))?;
            req.network_policy = Some(SharedNetworkPolicy(Arc::new(Budget {
                inner,
                count: AtomicUsize::new(0),
                audit: self.audit.clone(),
                id: self.dir.display().to_string(),
            })));
        }
        let requested = req.url.clone();
        let result = self.inner.fetch(req).await;
        let stem = format!("{}-{n}", self.lane);
        match &result {
            Ok(p) => {
                std::fs::write(self.dir.join(format!("{stem}.body")), &p.body)?;
                write_json(
                    &self.dir.join(format!("{stem}.json")),
                    &json!({"requested":requested,"final_url":p.final_url,"status":p.status,"headers":p.headers,"truncated":p.truncated,"bytes":p.body.len(),"body_hash":crawl4rs_simd::xxh3(&p.body)}),
                );
            }
            Err(e) => write_json(
                &self.dir.join(format!("{stem}.json")),
                &json!({"requested":requested,"error":e.to_string()}),
            ),
        }
        result
    }
}

fn capture_config(mode: FetchMode, ua: &str, root: &Value) -> CrawlerRunConfig {
    let mut cfg = CrawlerRunConfig {
        fetch_mode: mode,
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        public_only: true,
        page_timeout_ms: 30_000,
        max_retries: 1,
        user_agent: Some(ua.into()),
        headers: vec![("Accept-Language".into(), "en-US,en;q=0.8".into())],
        include_raw_html: true,
        include_links: true,
        include_images: true,
        // Instrumenting Auto via a config flag would itself force Browser.
        // CDP events are returned by the existing transport without this flag.
        capture_network_requests: mode == FetchMode::Browser,
        ..Default::default()
    };
    if mode == FetchMode::Browser {
        cfg.screenshot = true;
        cfg.delay_before_return_html_ms = 1000;
        cfg.js_code = vec![
            include_str!("../quality/reference.js").replace("ROOT_SELECTOR", &root.to_string()),
        ];
    }
    cfg
}

async fn page(
    pipeline: Pipeline,
    site: Value,
    out: PathBuf,
    audit: Arc<Audit>,
    environment: Value,
) {
    let id = site["id"].as_str().unwrap();
    let mut stop_reason: Option<String> = None;
    for (mode, lane) in [
        (FetchMode::Http, "http"),
        (FetchMode::Browser, "browser"),
        (FetchMode::Auto, "auto"),
    ] {
        let explicit_modes = environment["modes"].as_str();
        if explicit_modes.is_some_and(|modes| !modes.split(',').any(|m| m == lane)) {
            continue;
        }
        if explicit_modes.is_none() && mode == FetchMode::Auto && site["dynamic"] != true {
            continue;
        }
        let dir = out.join(id).join(lane);
        std::fs::create_dir_all(&dir).unwrap();
        write_json(&dir.join("site.json"), &site);
        write_json(&dir.join("environment.json"), &environment);
        if dir.join("result.json").exists() {
            let r: Value =
                serde_json::from_slice(&std::fs::read(dir.join("result.json")).unwrap()).unwrap();
            if lane == "http" {
                stop_reason = policy_stop(&r);
            }
            continue;
        }
        if let Some(reason) = &stop_reason {
            write_json(
                &dir.join("skipped.json"),
                &json!({"reason":reason,"basis":"http policy result; not a browser attempt"}),
            );
            continue;
        }
        let mut p = pipeline.clone();
        p.http = Arc::new(Capture {
            inner: p.http.clone(),
            dir: dir.clone(),
            lane: "http",
            count: AtomicUsize::new(0),
            audit: audit.clone(),
        });
        p.browser = Arc::new(Capture {
            inner: p.browser.clone(),
            dir: dir.clone(),
            lane: "browser",
            count: AtomicUsize::new(0),
            audit: audit.clone(),
        });
        let crawler = Crawler::from_pipeline(p);
        let mut cfg = capture_config(mode, environment["ua"].as_str().unwrap(), &site["root"]);
        cfg.page_timeout_ms = site["page_timeout_ms"].as_u64().unwrap_or(30_000);
        cfg.validate().expect("bounded manifest page configuration");
        write_json(
            &dir.join("run-config.json"),
            &json!({"mode":lane,
            "page_timeout_ms":cfg.page_timeout_ms,"max_retries":cfg.max_retries,
            "text_mode":FetchRequest::from_run(site["url"].as_str().unwrap(),&cfg,&crawler.pipeline().browser_config).text_mode}),
        );
        let start = Instant::now();
        eprintln!("capture {id}/{lane} {}", site["url"]);
        let mut result = crawler
            .arun(site["url"].as_str().unwrap(), cfg)
            .await
            .remove(0);
        eprintln!(
            "done {id}/{lane} ok={} status={:?} {:.1}s {}",
            result.success,
            result.status_code,
            start.elapsed().as_secs_f64(),
            result.error_message
        );
        if let Some(bytes) = result.screenshot.take() {
            std::fs::write(dir.join("screenshot.png"), bytes).unwrap();
        }
        std::fs::write(dir.join("page.html"), &result.html).unwrap();
        std::fs::write(dir.join("page.md"), &result.markdown.raw).unwrap();
        let reference = result
            .js_result
            .as_ref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .map(|v| v.pointer("/result/result/value").cloned().unwrap_or(v))
            .unwrap_or(Value::Null);
        write_json(&dir.join("reference.json"), &reference);
        let value = serde_json::to_value(&result).unwrap();
        write_json(&dir.join("result.json"), &value);
        if lane == "http" {
            stop_reason = policy_stop(&value);
        }
        audit.save(&out);
    }
}
fn policy_stop(r: &Value) -> Option<String> {
    let e = r["error_message"].as_str().unwrap_or("").to_lowercase();
    if e.contains("robots")
        || e.contains("access restricted")
        || e.contains("access denied")
        || e.contains("cooldown")
    {
        Some(r["error_message"].as_str().unwrap().to_owned())
    } else {
        None
    }
}

#[compio::main]
async fn main() {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|s| s == "replay") {
        assert_eq!(
            args.len(),
            5,
            "usage: crawl4rs-english replay ROOT LABEL ITERATIONS"
        );
        replay(Path::new(&args[2]), &args[3], args[4].parse().unwrap()).await;
        return;
    }
    assert!(
        args.len() >= 3,
        "usage: crawl4rs-english MANIFEST OUT [SITE|all] [http,auto|http|auto|browser]"
    );
    let modes = args.get(4).map(String::as_str);
    if let Some(modes) = modes {
        assert!(
            !modes.is_empty()
                && modes
                    .split(',')
                    .all(|m| matches!(m, "http" | "auto" | "browser")),
            "invalid modes"
        );
    }
    let sites: Vec<Value> = serde_json::from_slice(&std::fs::read(&args[1]).unwrap()).unwrap();
    assert!(sites.len() <= 150);
    let mut ids = std::collections::HashSet::new();
    for s in &sites {
        let id = s["id"].as_str().unwrap();
        assert!(id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') && ids.insert(id));
        assert_eq!(
            url::Url::parse(s["url"].as_str().unwrap())
                .unwrap()
                .scheme(),
            "https"
        );
    }
    let out = PathBuf::from(&args[2]);
    std::fs::create_dir_all(&out).unwrap();
    // Each invocation has its own ledger; resuming never overwrites request evidence.
    let run = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let audit = Arc::new(Audit {
        events: Mutex::new(Vec::new()),
        journal: out.join(format!("request-events-{run}.jsonl")),
    });
    let owner = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        per_host_rps: 1.0,
        max_in_flight: 2,
        local_browser: true,
        ..Default::default()
    })
    .await
    .expect("mandatory io_uring capabilities");
    let mut pipeline = owner.pipeline().clone();
    pipeline.http = Arc::new(Meter {
        inner: pipeline.http.clone(),
        audit: audit.clone(),
    });
    pipeline.robots = Arc::new(
        RobotsCache::new(pipeline.http.clone(), default_user_agent())
            .with_coordinator(pipeline.host_pace.clone()),
    );
    let environment = json!({"browser_protocol":"http1","modes":modes,"run":run,"ua":default_user_agent(),"io":owner.io_report(),"page_concurrency":2,"per_host_rps":1,"timeout_ms":30000,"max_retries":1,"browser_authorizations_per_attempt":MAX_REQUESTS,"max_body_bytes":MAX_BODY_BYTES,"browser_artifact_limit_bytes":16*1024*1024,"browser_wire_body_limit":"Chromium transport; artifact limit does not bound aggregate subresource bytes","viewport":[1280,720],"language":"en-US,en;q=0.8","source_hashes":{"markdown":crawl4rs_simd::xxh3(include_bytes!("../../html/src/markdown.rs")),"harness":crawl4rs_simd::xxh3(include_bytes!("english.rs")),"html":crawl4rs_simd::xxh3(include_bytes!("../../html/src/process.rs")),"pipeline":crawl4rs_simd::xxh3(include_bytes!("../../core/src/pipeline.rs")),"engine":crawl4rs_simd::xxh3(include_bytes!("../../fetch-uring/src/engine.rs")),"browser":crawl4rs_simd::xxh3(include_bytes!("../../fetch-browser/src/cdp.rs")),"reference":crawl4rs_simd::xxh3(include_bytes!("../quality/reference.js"))}});
    write_json(&out.join(format!("environment-{run}.json")), &environment);
    let selected = sites.into_iter().filter(|s| {
        args.get(3).is_none_or(|filter| {
            filter == "all"
                || s["site"].as_str() == Some(filter.as_str())
                || s["id"].as_str() == Some(filter.as_str())
        })
    });
    stream::iter(selected.map(|site| {
        page(
            pipeline.clone(),
            site,
            out.clone(),
            audit.clone(),
            environment.clone(),
        )
    }))
    .buffer_unordered(2)
    .collect::<Vec<_>>()
    .await;
    audit.save(&out);
    std::fs::rename(
        out.join("requests.json"),
        out.join(format!("requests-{run}.json")),
    )
    .unwrap();
}

async fn replay(root: &Path, label: &str, iterations: usize) {
    assert!(
        label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    assert!((1..=20).contains(&iterations));
    for site in std::fs::read_dir(root)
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
            let r: CrawlResult = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            if !r.success || r.html.is_empty() {
                continue;
            }
            let input_hash = crawl4rs_simd::xxh3(r.html.as_bytes());
            // result.html is the pipeline's decoded/format-routed processor input.
            // Do not decode it again using the original response charset.
            let page = FetchedPage {
                url: r.url,
                final_url: r.final_url,
                status: r.status_code.unwrap_or(0),
                headers: r.response_headers,
                body: r.html.into_bytes(),
                ..Default::default()
            };
            let (p, mut samples) = run_cpu(move || {
                use crawl4rs_html::HtmlProcessor;
                let p = HtmlProcessor.process(&page, &Default::default());
                let samples = (0..iterations)
                    .map(|_| {
                        let t = Instant::now();
                        std::hint::black_box(HtmlProcessor.process(&page, &Default::default()));
                        t.elapsed().as_micros() as u64
                    })
                    .collect::<Vec<_>>();
                (p, samples)
            })
            .await;
            samples.sort_unstable();
            write_json(
                &dir.join(format!("replay-{label}.json")),
                &json!({"input_hash":input_hash,"plain_text":p.plain_text,"markdown":p.markdown,"links":p.links,"media":p.media,"metadata":p.metadata,"tables":p.tables,"timing":{"iterations":iterations,"median_us":samples[samples.len()/2],"samples_us":samples,"build":"debug; warm processor-only; concurrent live capture may affect latency"}}),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct BudgetFixture;
    #[async_trait]
    impl NetworkPolicy for BudgetFixture {
        async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
            if url.ends_with("/denied") {
                return Err(CrawlError::PolicyDenied("fixture denial".into()));
            }
            Ok(NetworkLease::new(
                Arc::new(tokio::sync::Mutex::new(Instant::now()))
                    .lock_owned()
                    .await,
            ))
        }
        fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
    }

    #[tokio::test]
    async fn request_budget_counts_grants_and_still_caps_them() {
        let journal = std::env::temp_dir().join(format!(
            "core-budget-{}-{}.jsonl",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let budget = Budget {
            inner: SharedNetworkPolicy(Arc::new(BudgetFixture)),
            count: AtomicUsize::new(MAX_REQUESTS - 1),
            audit: Arc::new(Audit {
                events: Mutex::new(Vec::new()),
                journal: journal.clone(),
            }),
            id: "fixture".into(),
        };
        assert!(budget.before("https://fixture.test/denied").await.is_err());
        assert_eq!(budget.count.load(Ordering::Relaxed), MAX_REQUESTS - 1);
        assert!(budget.before("https://fixture.test/allowed").await.is_ok());
        assert!(budget.before("https://fixture.test/excess").await.is_err());
        std::fs::remove_file(journal).unwrap();
    }

    #[test]
    fn measurement_config_preserves_auto_dispatch_and_all_modes_validate() {
        for mode in [FetchMode::Http, FetchMode::Browser, FetchMode::Auto] {
            let cfg = capture_config(mode, "oxcrawl-quality-test/1", &json!("main"));
            cfg.validate().unwrap();
            assert_eq!(cfg.effective_fetch_mode(), mode);
            if mode == FetchMode::Auto {
                assert!(
                    !cfg.requires_browser(),
                    "measurement must not force browser dispatch"
                );
            }
        }
    }
}
