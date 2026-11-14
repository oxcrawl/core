//! Local fixtures only: denied endpoints must receive zero content requests.
use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options};
use crawl4rs_core::{ContentPurpose, SavingMode};
use http_body_util::Full;
use hyper::{Request, Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

type Visits = Arc<Mutex<Vec<(String, std::time::Instant)>>>;
async fn serve(robots: &str) -> (String, Visits, tokio::task::JoinHandle<()>) {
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
                    "/robots.txt"=>{r=r.header("content-type","text/plain");robots},
                    "/redirect"=>{r=r.status(302).header("location","/blocked");String::new()},
                    "/challenge"=>{r=r.header("cf-mitigated","challenge");"<p>Challenge</p>".into()},
                    "/limited"=>{r=r.status(429).header("retry-after","172800");String::new()},
                    "/reference"=>{r=r.header("content-signal","use=reference");format!("<html><body><p>{}</p></body></html>","中文内容".repeat(150))},
                    "/immediate"=>{r=r.header("content-signal","use=immediate");format!("<html><body><p>{}</p></body></html>", "do not persist this secret body. ".repeat(20))},
                    "/browser"=>"<html><body><img src='/blocked'><script>fetch('/blocked')</script>Allowed page</body></html>".into(),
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
fn crawler(tag: &str) -> (Crawler, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("oxcrawl-compliance-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let c = Crawler::bootstrap(Options {
        cache_dir: dir.clone(),
        shards: 1,
        sqpoll: false,
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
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
async fn redirect_and_sitemap_denials_send_zero_content_requests() {
    let (base, visits, task) =
        serve("User-agent: *\nDisallow: /blocked\nDisallow: /sitemap.xml\n").await;
    let (c, dir) = crawler("deny");
    let result = c.arun(&format!("{base}/redirect"), cfg()).await;
    assert!(!result[0].success, "{:?}", result[0]);
    assert!(
        crawl4rs::seed_sitemaps(c.pipeline(), &base, &cfg())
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
    let (c, dir) = crawler("signals");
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
        let (c, dir) = crawler(path);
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
    let (c, dir) = crawler("purpose");
    let mut conf = cfg();
    conf.content_purpose = ContentPurpose::AiInput;
    assert!(!c.arun(&format!("{base}/article"), conf).await[0].success);
    let mut conf = cfg();
    conf.check_robots_txt = false;
    assert!(!c.arun(&format!("{base}/article"), conf).await[0].success);
    let mut conf = cfg();
    conf.allow_policy_downgrade = false;
    assert!(!c.arun(&format!("{base}/article"), conf).await[0].success);
    assert!(!visits.lock().unwrap().iter().any(|(p, _)| p == "/article"));
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
#[tokio::test]
async fn concurrent_requests_are_serialized_and_paced_including_robots() {
    let (base, visits, task) = serve("User-agent: *\nAllow: /\n").await;
    let (c, dir) = crawler("pace");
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
    if crawl4rs_fetch_browser::find_browser().is_none() {
        return;
    }
    let (base, visits, task) = serve("User-agent: *\nAllow: /\nDisallow: /blocked\n").await;
    let (c, dir) = crawler("browser");
    let mut conf = cfg();
    conf.fetch_mode = FetchMode::Browser;
    conf.page_timeout_ms = 8000;
    let page = c.arun(&format!("{base}/browser"), conf).await;
    assert!(!page[0].success);
    assert!(!visits.lock().unwrap().iter().any(|(p, _)| p == "/blocked"));
    task.abort();
    let _ = std::fs::remove_dir_all(dir);
}
