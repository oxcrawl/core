//! Local fixtures only: denied endpoints must receive zero content requests.
use oxcrawl::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options};
use oxcrawl_core::{ContentPurpose, SavingMode};
use http_body_util::Full;
use hyper::{Request, Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

type Visits = Arc<Mutex<Vec<(String, std::time::Instant)>>>;
async fn serve(robots: &str) -> (String, Visits, tokio::task::JoinHandle<()>) {
    serve_with_robots_status(200, robots).await
}

async fn serve_with_robots_status(
    robots_status: u16,
    robots: &str,
) -> (String, Visits, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let visits: Visits = Arc::new(Mutex::new(Vec::new()));
    let seen = visits.clone();
    let robots = robots.to_owned();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let visits = seen.clone();
            let robots = robots.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let visits = visits.clone();
                    let robots = robots.clone();
                    async move {
                        let path = req.uri().path().to_string();
                        visits
                            .lock()
                            .unwrap()
                            .push((path.clone(), std::time::Instant::now()));
                        let mut r = Response::builder().header("content-type", "text/html");
                        let body=match path.as_str() {
                    "/robots.txt"=>{r=r.status(robots_status).header("content-type","text/plain");robots},
                    "/.well-known/tdmrep.json"=>{r=r.header("content-type","application/json");r#"[{"location":"/tdm-site-exception$","tdm-reservation":0},{"location":"/tdm-site-*","tdm-reservation":1}]"#.into()},
                    "/redirect"=>{r=r.status(302).header("location","/blocked");String::new()},
                    "/challenge"=>{r=r.header("cf-mitigated","challenge");"<p>Challenge</p>".into()},
                    "/limited"=>{r=r.status(429).header("retry-after","172800");String::new()},
                    "/reference"=>{r=r.header("content-signal","use=reference");format!("<html><body><p>{}</p></body></html>","中文内容".repeat(150))},
                    "/immediate"=>{r=r.header("content-signal","use=immediate");format!("<html><body><p>{}</p></body></html>", "do not persist this secret body. ".repeat(20))},
                    "/browser"=>"<html><body><img src='/blocked'><script>fetch('/blocked')</script>Allowed page</body></html>".into(),
                    "/tdm-browser"=>"<html><head><meta name='tdm-reservation' content='1'><script>fetch('/executed')</script></head><body>Reserved document</body></html>".into(),
                    "/tdm-browser-error"=>{r=r.status(404);"<html><head><meta name='tdm-reservation' content='1'><script>fetch('/executed')</script></head><body>Reserved error page</body></html>".into()},
                    "/tdm-browser-script"=>"<html><body><script>fetch('/tdm-fragment').then(r=>r.text()).then(()=>fetch('/consumed'))</script>Script fetch</body></html>".into(),
                    "/tdm-browser-xhr"=>"<html><body><script>const request = new XMLHttpRequest(); request.open('GET', '/tdm-fragment'); request.onload=()=>fetch('/consumed'); request.send()</script>Script XHR</body></html>".into(),
                    "/tdm-fragment"=>"<html><head><meta name='tdm-reservation' content='1'></head><body>Reserved fragment</body></html>".into(),
                    "/tdm-browser-partial"=>"<html><body><script>fetch('/partial-fragment').then(r=>r.text()).then(()=>fetch('/consumed'))</script>Script fetch</body></html>".into(),
                    "/partial-fragment"=>{r=r.status(206).header("content-range","bytes 0-2/9");"abc".into()},
                    "/tdm-browser-allowed"=>"<html><body><script>fetch('/allowed-fragment').then(r=>r.text()).then(content=>{if(content.includes('Permitted fragment')) document.body.dataset.consumed = 'true'})</script><p>The complete permitted response can be read by the page without a restriction from the publisher.</p></body></html>".into(),
                    "/allowed-fragment"=>"<html><head><meta name='tdm-reservation' content='0'></head><body>Permitted fragment</body></html>".into(),
                    _=>"<html><body><p>This normal page has enough content for a successful crawl.</p></body></html>".into(),
                };
                        Ok::<_, Infallible>(r.body(Full::new(Bytes::from(body))).unwrap())
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (base, visits, task)
}
fn crawler(tag: &str, mode: FetchMode) -> (Crawler, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("oxcrawl-compliance-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let c = Crawler::bootstrap(Options {
        cache_dir: dir.clone(),
        shards: 1,
        sqpoll: false,
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: mode == FetchMode::Browser,
        request_signer: None,
        require_request_signing: false,
        sign_requests: true,
        unpaced: false,
    })
    .unwrap();
    (c, dir)
}
fn cfg() -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        fetch_mode: FetchMode::Http,
        ..Default::default()
    }
}
#[tokio::test]
async fn robots_file_403_falls_back_without_overriding_page_access_controls() {
    let (base, visits, task) = serve_with_robots_status(403, "").await;
    let (c, dir) = crawler("missing-robots", FetchMode::Http);
    let public = c.arun(&format!("{base}/public"), cfg()).await;
    assert!(public[0].success, "{}", public[0].error_message);
    let denied = c.arun(&format!("{base}/challenge"), cfg()).await;
    assert!(!denied[0].success);
    assert_eq!(
        denied[0].execution.as_ref().unwrap().error_code.as_deref(),
        Some("access_restricted")
    );
    let paths: Vec<String> = visits
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _)| path.clone())
        .collect();
    assert_eq!(paths, ["/robots.txt", "/public", "/challenge"]);
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn unavailable_robots_budget_still_requires_page_budget() {
    use oxcrawl_core::{CrawlError, OriginLimiter, request_signing::SigningLease};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    struct Budget {
        calls: AtomicUsize,
        allow_page: bool,
    }
    #[async_trait::async_trait]
    impl OriginLimiter for Budget {
        async fn defer(
            &self,
            _: &str,
            _: Duration,
            _: Option<SigningLease>,
        ) -> Result<(), CrawlError> {
            Ok(())
        }
        async fn acquire(
            &self,
            _: &str,
            _: Duration,
            _: Option<SigningLease>,
        ) -> Result<(), CrawlError> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 || !self.allow_page {
                return Err(CrawlError::OriginBudgetUnavailable);
            }
            Ok(())
        }
    }
    for allow_page in [true, false] {
        let (base, visits, task) = serve("").await;
        let (c, dir) = crawler("robots-budget", FetchMode::Http);
        let budget = Arc::new(Budget {
            calls: AtomicUsize::new(0),
            allow_page,
        });
        c.pipeline()
            .host_pace
            .set_regional_limiter(budget.clone())
            .unwrap();
        let page = c.arun(&format!("{base}/public"), cfg()).await;
        assert_eq!(page[0].success, allow_page, "{}", page[0].error_message);
        assert_eq!(budget.calls.load(Ordering::SeqCst), 2);
        {
            let requests = visits.lock().unwrap();
            assert_eq!(requests.len(), usize::from(allow_page));
            assert!(requests.iter().all(|(path, _)| path == "/public"));
        }
        task.abort();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn redirect_and_sitemap_denials_send_zero_content_requests() {
    let (base, visits, task) =
        serve("User-agent: *\nDisallow: /blocked\nDisallow: /sitemap.xml\n").await;
    let (c, dir) = crawler("deny", FetchMode::Http);
    let result = c.arun(&format!("{base}/redirect"), cfg()).await;
    assert!(!result[0].success, "{:?}", result[0]);
    assert!(
        oxcrawl::seed_sitemaps(c.pipeline(), &base, &cfg())
            .await
            .is_err()
    );
    assert!(
        !visits
            .lock()
            .unwrap()
            .iter()
            .any(|(p, _)| p == "/blocked" || p == "/sitemap.xml")
    );
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
#[tokio::test]
async fn signals_scrub_outputs_and_never_write_body_blobs() {
    let (base, _, task) = serve("User-agent: *\nAllow: /\n").await;
    let (c, dir) = crawler("signals", FetchMode::Http);
    for (path, mode) in [
        ("reference", SavingMode::Reference),
        ("immediate", SavingMode::Immediate),
    ] {
        let mut conf = cfg();
        conf.cache_mode = CacheMode::Bypass;
        let result = c.arun(&format!("{base}/{path}"), conf).await;
        let page = &result[0];
        assert!(page.success, "{}", page.error_message);
        assert_eq!(page.policy.as_ref().unwrap().saving_mode, mode);
        assert!(page.html.is_empty() && page.cleaned_html.is_empty() && page.fit_html.is_empty());
        assert!(page.pdf.is_none() && page.screenshot.is_none() && page.extracted.is_none());
        assert!(page.markdown.raw.chars().count() <= 200);
        if mode == SavingMode::Immediate {
            assert!(page.markdown.raw.is_empty());
        }
    }
    assert!(
        !dir.join("bodies").exists(),
        "runtime must not open a local body cache"
    );
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
#[tokio::test]
async fn challenge_stops_following_tasks_and_long_retry_after_is_not_shortened() {
    for path in ["challenge", "limited"] {
        let (base, visits, task) = serve("User-agent: *\nAllow: /\n").await;
        let (c, dir) = crawler(path, FetchMode::Http);
        let mut conf = cfg();
        conf.max_retries = 3;
        conf.page_timeout_ms = 4000;
        let result = c.arun(&format!("{base}/{path}"), conf.clone()).await;
        assert!(!result[0].success);
        let second = c.arun(&format!("{base}/other"), conf).await;
        assert!(!second[0].success);
        assert_eq!(
            visits
                .lock()
                .unwrap()
                .iter()
                .filter(|(p, _)| p == &format!("/{path}"))
                .count(),
            1
        );
        assert!(!visits.lock().unwrap().iter().any(|(p, _)| p == "/other"));
        task.abort();
        let _ = std::fs::remove_dir_all(dir);
    }
}
#[tokio::test]
async fn robots_use_limits_and_forbidden_purposes_prevent_requests() {
    let (base, visits, task) =
        serve("User-agent: *\nContent-signal: ai-input=no, use=reference\nAllow: /\n").await;
    let (c, dir) = crawler("purpose", FetchMode::Http);
    let mut conf = cfg();
    conf.content_purpose = ContentPurpose::AiInput;
    assert!(!c.arun(&format!("{base}/article"), conf).await[0].success);
    let mut conf = cfg();
    conf.check_robots_txt = false;
    let skipped = c.arun(&format!("{base}/article"), conf).await;
    assert!(skipped[0].success, "{}", skipped[0].error_message);
    assert!(visits.lock().unwrap().iter().any(|(p, _)| p == "/article"));
    let mut conf = cfg();
    conf.allow_policy_downgrade = false;
    assert!(!c.arun(&format!("{base}/article"), conf).await[0].success);
    assert_eq!(
        visits
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, _)| path == "/article")
            .count(),
        1
    );
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
#[tokio::test]
async fn concurrent_requests_are_serialized_and_paced_including_robots() {
    let (base, visits, task) = serve("User-agent: *\nAllow: /\n").await;
    let (c, dir) = crawler("pace", FetchMode::Http);
    let urls = vec![format!("{base}/a"), format!("{base}/b")];
    assert!(c.arun_many(&urls, cfg()).await.iter().all(|p| p.success));
    let times: Vec<_> = visits.lock().unwrap().iter().map(|(_, t)| *t).collect();
    for pair in times.windows(2) {
        assert!(pair[1].duration_since(pair[0]) >= std::time::Duration::from_millis(950));
    }
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
#[tokio::test]
#[ignore = "requires an installed Chromium browser; run explicitly in the browser image"]
async fn browser_subrequests_cannot_access_disallowed_paths() {
    let (base, visits, task) = serve("User-agent: *\nAllow: /\nDisallow: /blocked\n").await;
    let (c, dir) = crawler("browser", FetchMode::Browser);
    let mut conf = cfg();
    conf.fetch_mode = FetchMode::Browser;
    conf.page_timeout_ms = 8000;
    let page = c.arun(&format!("{base}/browser"), conf).await;
    assert!(!page[0].success);
    {
        let visits = visits.lock().unwrap();
        assert!(visits.iter().any(|(path, _)| path == "/browser"));
        assert!(!visits.iter().any(|(path, _)| path == "/blocked"));
    }
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
#[ignore = "requires an installed Chromium browser"]
async fn browser_tdm_metadata_prevents_publisher_script_execution() {
    let (base, visits, task) = serve("User-agent: *\nAllow: /\n").await;
    let (c, dir) = crawler("tdm-browser", FetchMode::Browser);
    let mut conf = cfg();
    conf.fetch_mode = FetchMode::Browser;
    conf.content_purpose = ContentPurpose::AiInput;
    conf.page_timeout_ms = 8000;
    conf.wait_for = Some("body[data-consumed]".into());
    for (entry, intercepted, forbidden, reason) in [
        (
            "/tdm-browser",
            "/tdm-browser",
            "/executed",
            "HTML TDM metadata",
        ),
        (
            "/tdm-browser-error",
            "/tdm-browser-error",
            "/executed",
            "HTML TDM metadata",
        ),
        (
            "/tdm-browser-script",
            "/tdm-fragment",
            "/consumed",
            "HTML TDM metadata",
        ),
        (
            "/tdm-browser-xhr",
            "/tdm-fragment",
            "/consumed",
            "HTML TDM metadata",
        ),
        (
            "/tdm-browser-partial",
            "/partial-fragment",
            "/consumed",
            "incomplete browser response",
        ),
    ] {
        visits.lock().unwrap().clear();
        let result = c.arun(&format!("{base}{entry}"), conf.clone()).await;
        assert!(!result[0].success, "{entry}");
        assert!(
            result[0].error_message.contains(reason),
            "{entry}: {}",
            result[0].error_message
        );
        let visits = visits.lock().unwrap();
        assert!(
            visits.iter().any(|(path, _)| path == intercepted),
            "{entry}"
        );
        assert!(!visits.iter().any(|(path, _)| path == forbidden), "{entry}");
    }
    let result = c.arun(&format!("{base}/tdm-browser-allowed"), conf).await;
    assert!(result[0].success, "{}", result[0].error_message);
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn origin_tdm_rules_block_requests_and_apply_the_first_matching_rule() {
    let (base, visits, task) = serve("User-agent: *\nAllow: /\n").await;
    let (c, dir) = crawler("tdm-origin", FetchMode::Http);
    let mut conf = cfg();
    conf.content_purpose = ContentPurpose::AiTrain;
    let mut restricted = conf.clone();
    restricted.site_policies.push(oxcrawl_core::SitePolicy {
        url_prefix: format!("{base}/.well-known/tdmrep.json"),
        prohibited: true,
        ..Default::default()
    });
    let preflight = c
        .arun(&format!("{base}/tdm-site-exception"), restricted)
        .await;
    assert!(preflight[0].error_message.contains("site policy disallows"));
    assert!(
        !visits
            .lock()
            .unwrap()
            .iter()
            .any(|(path, _)| path == "/.well-known/tdmrep.json")
    );
    let reserved = c
        .arun(&format!("{base}/tdm-site-denied"), conf.clone())
        .await;
    assert!(!reserved[0].success);
    assert!(reserved[0].error_message.contains("origin TDM reservation"));
    let allowed = c.arun(&format!("{base}/tdm-site-exception"), conf).await;
    assert!(allowed[0].success, "{}", allowed[0].error_message);
    {
        let visits = visits.lock().unwrap();
        assert!(!visits.iter().any(|(path, _)| path == "/tdm-site-denied"));
        assert_eq!(
            visits
                .iter()
                .filter(|(path, _)| path == "/.well-known/tdmrep.json")
                .count(),
            1
        );
        assert!(visits.iter().any(|(path, _)| path == "/tdm-site-exception"));
    }
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
