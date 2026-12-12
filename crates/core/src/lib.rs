//! Types and the single-page pipeline shared by every Oxcrawl engine.
//!
//! `arun` validates fresh-fetch semantics, then applies robots, pacing, fetching and extraction.
//! The HTTP data plane and the browser pool implement [`Fetcher`] and stay outside this crate.

mod io_contract;
pub mod latency;
pub use io_contract::validate_io_policy;
mod compliance;
pub use compliance::*;
mod config;
mod content;
mod cpu;
mod error;
mod fault;
mod feed;
mod model;
mod pipeline;
mod public;
pub mod request_signing;
mod text;
pub mod timestamp;
mod traits;
mod video;
pub use text::*;

pub use config::*;
pub use content::{
    PathFilter, apply_schema, cache_is_fresh, change_key, change_wants, check_actions,
    discovery_url_key, document_markdown, json_diff, json_media_format, line_diff, origin_of,
    passages, path_allowed, pdf_text, preview_crawl, similar_key, sniff_document,
};
pub use cpu::{initialize as initialize_cpu, run as run_cpu, try_run as try_run_cpu};
pub use error::{CrawlError, FailureCode, RetryClass};
pub use model::*;
pub use pipeline::{decode_bytes, decode_page, header_fingerprint};
pub use public::*;
pub use traits::*;

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    struct FakeFetch {
        status: u16,
        body: Vec<u8>,
        headers: Vec<(String, String)>,
    }

    #[async_trait]
    impl Fetcher for FakeFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: self.status,
                headers: self.headers.clone(),
                body: self.body.clone(),
                early_links: Vec::new(),
                screenshot: None,
                pdf: None,
                js_result: None,
                ..FetchedPage::default()
            })
        }
    }

    struct TrackingFetch {
        calls: std::sync::Arc<AtomicUsize>,
        status: u16,
        body: Vec<u8>,
        headers: Vec<(String, String)>,
    }

    #[async_trait]
    impl Fetcher for TrackingFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: self.status,
                headers: self.headers.clone(),
                body: self.body.clone(),
                ..FetchedPage::default()
            })
        }
    }

    struct DenyRobots;

    #[async_trait]
    impl RobotsPolicy for DenyRobots {
        async fn allowed(&self, _url: &str, _user_agent: &str) -> Result<bool, CrawlError> {
            Ok(false)
        }
    }

    struct RecordingLimiter(std::sync::Arc<Mutex<Vec<Option<f64>>>>);

    #[async_trait]
    impl HostLimiter for RecordingLimiter {
        async fn acquire(&self, _host: &str) {}

        async fn acquire_at(&self, _host: &str, rps: Option<f64>) {
            self.0.lock().unwrap().push(rps);
        }
    }

    struct AuthorizedRobots;

    #[async_trait]
    impl RobotsPolicy for AuthorizedRobots {
        async fn allowed(&self, _url: &str, _user_agent: &str) -> Result<bool, CrawlError> {
            Ok(false)
        }

        fn publisher_authorized(&self, url: &str) -> bool {
            url.starts_with("https://9to5linux.com/")
        }
    }

    struct EchoProcess;

    impl PageProcessor for EchoProcess {
        fn process(&self, page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
            let text = String::from_utf8_lossy(&page.body).into_owned();
            ProcessedPage {
                cleaned_html: text.clone(),
                fit_html: text.clone(),
                markdown: MarkdownBody {
                    raw: text.clone(),
                    fit: text,
                    ..MarkdownBody::default()
                },
                ..ProcessedPage::default()
            }
        }
    }

    struct NoExtract;

    #[async_trait]
    impl Extractor for NoExtract {
        async fn extract(
            &self,
            _page: &ProcessedPage,
            _html: &str,
            _cfg: &CrawlerRunConfig,
        ) -> Result<Option<serde_json::Value>, CrawlError> {
            Ok(None)
        }
    }

    struct MemCache {
        inner: Mutex<Vec<CrawlResult>>,
    }

    #[async_trait]
    impl CacheStore for MemCache {
        async fn remove(&self, url: &str) {
            self.inner.lock().unwrap().retain(|r| r.url != url);
        }
        async fn lookup(&self, url: &str) -> Option<CachedPage> {
            let guard = self.inner.lock().unwrap();
            guard.iter().find(|r| r.url == url).map(|r| CachedPage {
                etag: r.etag.clone(),
                last_modified: r.last_modified.clone(),
                head_fingerprint: r.head_fingerprint,
                result: r.clone(),
                fetched_at: 0,
            })
        }
        async fn store(&self, page: &CrawlResult) {
            self.inner.lock().unwrap().push(page.clone());
        }
        async fn touch(
            &self,
            _url: &str,
            _etag: Option<String>,
            _last_modified: Option<String>,
            _fingerprint: u64,
        ) {
        }
    }

    pub(super) fn pipeline(status: u16, body: &str, headers: Vec<(String, String)>) -> Pipeline {
        Pipeline {
            approved_sources: None,
            site_policies: std::sync::Arc::new(Vec::new()),
            http: std::sync::Arc::new(FakeFetch {
                status,
                body: body.as_bytes().to_vec(),
                headers,
            }),
            browser: std::sync::Arc::new(FakeFetch {
                status,
                body: b"browser".to_vec(),
                headers: Vec::new(),
            }),
            cache: std::sync::Arc::new(MemCache {
                inner: Mutex::new(Vec::new()),
            }),
            robots: std::sync::Arc::new(AllowAllRobots),
            process: std::sync::Arc::new(EchoProcess),
            extract: std::sync::Arc::new(NoExtract),
            limiter: std::sync::Arc::new(NoLimit),
            memory: std::sync::Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: default_user_agent(),
            hooks: std::sync::Arc::new(NoHooks),
            proxy_cursor: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: true,
            host_pace: HostPace::new(),
            unpaced: false,
        }
    }

    #[tokio::test]
    async fn http_mode_does_not_launch_the_browser_for_a_short_page() {
        let pipeline = pipeline(200, "hi", vec![]);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Bypass,
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/short", &cfg).await;
        assert_eq!(result.markdown.raw, "hi");
    }

    #[tokio::test]
    async fn unpaced_fetches_overlap_on_one_origin_and_another() {
        struct Overlap {
            current: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl Fetcher for Overlap {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                let started = std::time::Instant::now();
                while self.peak.load(Ordering::SeqCst) < 3
                    && started.elapsed() < Duration::from_millis(400)
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                self.current.fetch_sub(1, Ordering::SeqCst);
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 200,
                    body: b"<html><body><p>Overlap</p></body></html>".to_vec(),
                    ..FetchedPage::default()
                })
            }
        }

        let peak = Arc::new(AtomicUsize::new(0));
        let fetch = Arc::new(Overlap {
            current: Arc::new(AtomicUsize::new(0)),
            peak: Arc::clone(&peak),
        });
        let mut pipeline = pipeline(200, "unused", vec![]);
        pipeline.unpaced = true;
        pipeline.http = fetch.clone();
        pipeline.browser = fetch;
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            semaphore_count: 3,
            ..CrawlerRunConfig::default()
        };
        let urls = vec![
            "https://example.com/a".to_owned(),
            "https://example.com/b".to_owned(),
            "https://example.org/c".to_owned(),
        ];
        let pages = pipeline.arun_many(&urls, &cfg).await;
        assert!(pages.iter().all(|page| page.success), "{pages:?}");
        assert!(
            peak.load(Ordering::SeqCst) >= 3,
            "peak {}",
            peak.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn detected_challenge_does_not_retry_or_launch_browser() {
        let body = b"<html><body><p>This is a normal-looking response body with enough text to resemble an ordinary document.</p></body></html>".to_vec();
        let http_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let browser_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut pipeline = pipeline(403, "", vec![]);
        pipeline.http = std::sync::Arc::new(TrackingFetch {
            calls: http_calls.clone(),
            status: 403,
            body: body.clone(),
            headers: vec![("cf-mitigated".into(), "challenge".into())],
        });
        pipeline.browser = std::sync::Arc::new(TrackingFetch {
            calls: browser_calls.clone(),
            status: 200,
            body: b"<html><body>browser page</body></html>".to_vec(),
            headers: vec![],
        });
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            max_retries: 3,
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/blocked", &cfg).await;

        assert!(!result.success);
        assert_eq!(result.status_code, Some(403));
        assert!(result.error_message.contains("Cloudflare"));
        assert!(!result.needs_browser);
        assert_eq!(http_calls.load(Ordering::Relaxed), 1);
        assert_eq!(browser_calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn parses_rss_response_into_a_normal_crawl_result() {
        let rss = r#"<?xml version="1.0"?><rss version="2.0"><channel><item><title>Feed article title</title><link>https://example.com/story</link><description><![CDATA[<p>Feed article body text with useful detail.</p>]]></description></item></channel></rss>"#;
        let pipeline = pipeline(
            200,
            rss,
            vec![("content-type".into(), "application/rss+xml".into())],
        );
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/feed", &cfg).await;

        assert!(result.success, "{}", result.error_message);
        assert!(result.markdown.raw.contains("Feed article title"));
        assert!(result.markdown.raw.contains("Feed article body text"));
        assert!(result.html.contains("https://example.com/story"));
    }

    #[tokio::test]
    async fn robots_denied_feed_is_not_fetched() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut pipeline = pipeline(
            200,
            "<rss><channel><item><title>Should not fetch</title></item></channel></rss>",
            vec![("content-type".into(), "application/rss+xml".into())],
        );
        pipeline.http = std::sync::Arc::new(TrackingFetch {
            calls: calls.clone(),
            status: 200,
            body: b"<rss><channel><item><title>Should not fetch</title></item></channel></rss>"
                .to_vec(),
            headers: vec![("content-type".into(), "application/rss+xml".into())],
        });
        pipeline.robots = std::sync::Arc::new(DenyRobots);
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/feed", &cfg).await;

        assert!(!result.success);
        assert_eq!(result.status_code, Some(403));
        assert!(result.error_message.contains("robots.txt"));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn regional_wire_budget_uses_the_slower_of_request_rate_and_robots_spacing() {
        use std::sync::Arc;
        use std::time::Duration;

        struct Budget(Mutex<Vec<Duration>>);
        #[async_trait]
        impl OriginLimiter for Budget {
            async fn acquire(
                &self,
                _: &str,
                spacing: Duration,
                _: Option<request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                self.0.lock().unwrap().push(spacing);
                Ok(())
            }
            async fn defer(
                &self,
                _: &str,
                _: Duration,
                _: Option<request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        #[derive(Default)]
        struct Robots(AtomicUsize);
        #[async_trait]
        impl RobotsPolicy for Robots {
            async fn allowed(&self, _: &str, _: &str) -> Result<bool, CrawlError> {
                Ok(true)
            }
            async fn pace(&self, _: &str, _: &str) -> Duration {
                panic!("regional wire admission owns publisher spacing")
            }
            async fn min_interval(&self, _: &str, _: &str) -> Duration {
                assert_eq!(
                    self.0.fetch_add(1, Ordering::Relaxed),
                    0,
                    "wire admission should reuse the snapshot interval"
                );
                Duration::from_secs(3)
            }
        }
        for (rate, approved, seconds) in [
            (None, false, 3),
            (Some(0.5), false, 3),
            (Some(0.25), false, 4),
            (Some(0.25), true, 6),
        ] {
            let mut p = pipeline(200, "", vec![]);
            p.robots = Arc::new(Robots::default());
            if approved {
                let manifest = r#"{
                    "https://93.184.215.14/feed":{"review":"public-feed","min_interval_ms":2000,"fields":{"count":"number"}},
                    "https://93.184.215.14/other":{"review":"public-other","min_interval_ms":6000,"fields":{"count":"number"}}
                }"#;
                p.approved_sources = Some(Arc::new(ApprovedSources::from_json(manifest).unwrap()));
            }
            let budget = Arc::new(Budget(Mutex::new(Vec::new())));
            p.host_pace.set_regional_limiter(budget.clone()).unwrap();
            let cfg = CrawlerRunConfig {
                host_rps: rate,
                fetch_mode: FetchMode::Http,
                public_only: approved,
                ..Default::default()
            };
            let policy = p.network_policy(&cfg);
            let url = "https://93.184.215.14/feed";
            let http = policy.0.before(url).await.unwrap();
            assert_eq!(http.min_spacing, Duration::from_secs(seconds));
            policy.0.acquire_origin_for_lease(url, &http).await.unwrap();
            let error = policy
                .0
                .acquire_origin_for_lease("https://example.org/", &http)
                .await
                .unwrap_err();
            assert_eq!(error.failure_code(), FailureCode::PolicyDenied);
            assert_eq!(budget.0.lock().unwrap().as_slice(), &[http.min_spacing]);
        }
    }

    #[tokio::test]
    async fn per_crawl_host_rate_is_applied_by_the_limiter() {
        let rates = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut pipeline = pipeline(
            200,
            "<html><body><p>This regular page has enough text to pass the content check.</p></body></html>",
            vec![],
        );
        pipeline.limiter = std::sync::Arc::new(RecordingLimiter(rates.clone()));
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            host_rps: Some(1.0),
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/", &cfg).await;

        assert!(result.success);
        assert_eq!(*rates.lock().unwrap(), vec![Some(1.0)]);
    }

    #[tokio::test]
    async fn publisher_authorization_cannot_override_robots() {
        let feed = r#"<rss><channel><item><title>Authorized feed entry</title><link>https://9to5linux.com/story</link><description>Authorized summary</description></item></channel></rss>"#;
        let mut pipeline = pipeline(
            200,
            feed,
            vec![("content-type".into(), "application/rss+xml".into())],
        );
        pipeline.robots = std::sync::Arc::new(AuthorizedRobots);
        let rates = std::sync::Arc::new(Mutex::new(Vec::new()));
        pipeline.limiter = std::sync::Arc::new(RecordingLimiter(rates.clone()));
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            ..Default::default()
        };
        let result = pipeline.arun("https://9to5linux.com/feed", &cfg).await;

        assert!(!result.success);
        assert!(result.html.is_empty());
        assert!(rates.lock().unwrap().is_empty());

        let denied = pipeline.arun("https://other.example/feed", &cfg).await;
        assert!(!denied.success);
        assert!(denied.error_message.contains("robots.txt"));
    }

    #[test]
    fn redirect_and_block_helpers() {
        let headers = vec![("Location".into(), "/next".into())];
        let loc = redirect_location(302, &headers, "https://example.com/a").unwrap();
        assert_eq!(loc, "https://example.com/next");
        assert!(block_reason(403, b"").is_some());
        assert!(block_reason(200, b"hello").is_some());
        assert!(looks_like_shell(
            b"<script></script><script></script><script></script>"
        ));
        // example.com-shaped: one external script, short English copy, large <style>
        // so naive alphanumeric counts stay high.
        let example = br#"<!doctype html><html lang=en><head><meta charset=utf-8><link rel=icon href=data:,><meta name=viewport content="width=device-width,initial-scale=1"><title>Example Domain</title><style>html{color-scheme:light dark;background:light-dark(#eee,#222)}body{font:16px/1.6 system-ui,sans-serif;max-width:26em;margin:auto;padding:25vh 2em 2em;text-align:center}</style></head><body><p>This domain is for use in documentation examples without needing permission. This is not a service; avoid relying on it for testing and monitoring purposes.</p><script src=/s.js></script></body></html>"#;
        assert!(looks_like_shell(example));
        let article_with_ga = format!(
            "<html><head><script src=\"https://www.googletagmanager.com/gtag/js\"></script></head><body><article><p>{}</p></article></body></html>",
            "word ".repeat(300)
        );
        assert!(!looks_like_shell(article_with_ga.as_bytes()));
        let json_ld_only = br#"<html><body><script type="application/ld+json">{"@type":"Article"}</script><p>This domain is for use in documentation examples without needing permission.</p></body></html>"#;
        assert!(!looks_like_shell(json_ld_only));
    }

    fn article(extra: &str) -> String {
        format!(
            "<html><body><p>{extra} {}</p></body></html>",
            "word ".repeat(2_500)
        )
    }

    #[test]
    fn real_pages_stay_successful() {
        let long = article("the page mentions captcha and Just a moment");
        assert!(long.len() > 10_000);
        assert!(block_reason(200, long.as_bytes()).is_none());
        let short = b"<html><body><p>Hello there, this note is ordinary.</p></body></html>";
        assert!(block_reason(200, short).is_none());
        let captcha =
            b"<html><body><p>Hello there.</p><div class=\"g-recaptcha\"></div></body></html>";
        assert_eq!(block_reason(200, captcha), Some("reCAPTCHA on block page"));
        let essay = article("the widget class is g-recaptcha and the title is Access Denied");
        assert!(block_reason(200, essay.as_bytes()).is_none());
        let denied =
            b"<html><body><h1>Access Denied</h1><p>You cannot view this.</p></body></html>";
        assert_eq!(
            block_reason(403, denied),
            Some("Access Denied on short page")
        );
        let kept = format!(
            "<html><body><p>{} Access Denied</p></body></html>",
            "word ".repeat(200)
        );
        assert!(kept.len() < 10_000);
        assert!(block_reason(200, kept.as_bytes()).is_none());
        let fragment = b"<p>This fragment has no body tag but enough visible text to look like a paragraph.</p>";
        assert_eq!(block_reason(200, fragment), Some("Structural: no body tag"));
        let forbidden = article("the article itself");
        assert!(block_reason(403, forbidden.as_bytes()).is_none());
        assert!(block_reason(403, b"{\"ok\":false}").is_none());
        let missing = b"<html><body><p>That page was not found here.</p></body></html>";
        assert!(block_reason(404, missing).is_none());
    }

    #[tokio::test]
    async fn long_turnstile_verification_page_is_a_refusal_before_browser_upgrade() {
        let css = "/* stylesheet */".repeat(900);
        let challenge = format!(
            r#"<html><head><style>{css}</style></head><body><h1>Verify to continue</h1>
            <p>To continue, please confirm that you're a human (and not a spambot).</p>
            <h2 id="challenge-running">Checking if the site connection is secure</h2>
            <script src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script>
            </body></html>"#
        );
        let mut p = pipeline(200, &challenge, vec![]);
        p.local_browser = false;
        let result = p
            .arun("https://example.com/video", &Default::default())
            .await;
        assert!(!result.success);
        assert!(!result.needs_browser);
        assert_eq!(result.status_code, Some(200));
        assert!(result.html.is_empty());
        assert_eq!(
            result.execution.as_ref().unwrap().error_code.as_deref(),
            Some("access_restricted")
        );
        assert_eq!(result.execution.unwrap().attempts.len(), 1);

        let contact = br#"<html><body><h1>Contact us</h1><p>Please supply your message and email address.</p>
            <script src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script></body></html>"#;
        assert!(access_restriction_reason(200, &[], contact).is_none());
        let quoted = article(&challenge);
        assert!(access_restriction_reason(200, &[], quoted.as_bytes()).is_none());
    }

    #[test]
    fn empty_and_challenge_pages_fail() {
        assert_eq!(
            block_reason(429, article("still limited").as_bytes()),
            Some("HTTP 429 Too Many Requests")
        );
        assert_eq!(block_reason(200, b""), Some("Near-empty content"));
        assert_eq!(block_reason(403, b""), Some("Near-empty content"));
        let challenge = b"<html><body><p>Pardon Our Interruption</p></body></html>";
        assert_eq!(
            block_reason(200, challenge),
            Some("Akamai challenge (Pardon Our Interruption)")
        );
        let form =
            b"<form id=\"challenge-form\"><input name=\"__cf_chl_f_tk=\" value=\"1\"></form>";
        assert!(block_reason(200, form).unwrap().contains("Cloudflare"));
        let blocked = b"<html><head><title>Attention Required! | Cloudflare</title></head><body><h1>Sorry, you have been blocked</h1><p>You are unable to access this website from a datacenter address.</p><span class=\"cf-error-code\">1010</span></body></html>";
        assert!(block_reason(403, blocked).unwrap().contains("Cloudflare"));
        let quoted = article(
            "the essay quotes Sorry, you have been blocked and cf-error-code 1010 in passing",
        );
        assert!(block_reason(200, quoted.as_bytes()).is_none());
        let thin = b"<html><body><h1>Just a moment...</h1><p>Enable JavaScript and cookies to continue.</p></body></html>";
        assert!(block_reason(200, thin).unwrap().contains("Just a moment"));
    }

    #[test]
    fn html_stub_redirects_once() {
        let stub = b"<!doctype html><meta charset=utf-8><title>Redirect</title><script>const target = \"https://blog.ffgan.com/\";</script><noscript><meta content=\"0; url=https://blog.ffgan.com/\" http-equiv=refresh></noscript><p><a href=https://blog.ffgan.com/>Click here</a> to be redirected.</p>";
        let next = html_redirect_location(200, stub, "https://blog.ffgan.com/blog/").unwrap();
        assert_eq!(next, "https://blog.ffgan.com/");
        let click = b"<p><a href=https://blog.ffgan.com/>Click here</a> to be redirected.</p>";
        assert_eq!(
            html_redirect_location(200, click, "https://blog.ffgan.com/page/1/").as_deref(),
            Some("https://blog.ffgan.com/")
        );
        let long = article("<a href=\"https://example.com/other\">Click here</a>");
        assert!(html_redirect_location(200, long.as_bytes(), "https://example.com/post").is_none());
        let offsite = b"<p><a href=\"https://evil.example/\">Click here</a></p>";
        assert!(html_redirect_location(200, offsite, "https://blog.ffgan.com/blog/").is_none());
    }

    #[test]
    fn same_host_cookies_follow_redirects() {
        let mut req = FetchRequest::default();
        req.headers.push(("Cookie".into(), "theme=light".into()));
        req.carry_same_host_cookies(
            "https://example.com/start",
            "https://other.example/land",
            &[("session".into(), "abc".into())],
        );
        assert!(req.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("cookie") && value == "theme=light"
        }));
        req.carry_same_host_cookies(
            "https://example.com/start",
            "https://example.com/land",
            &[("session".into(), "abc".into())],
        );
        let cookie = req
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("cookie"))
            .map(|(_, value)| value.as_str());
        assert_eq!(cookie, Some("theme=light; session=abc"));
    }

    #[tokio::test]
    async fn single_page_pipeline_never_reads_or_writes_cache() {
        let p = pipeline(
            200,
            "<html><head></head><body><p>Hi</p></body></html>",
            vec![],
        );
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(result.success);
        assert!(result.markdown.raw.contains("Hi"));
        let again = p.arun("https://example.com/", &cfg).await;
        assert_eq!(again.cache_status, CacheStatus::Miss);
        assert!(p.cache.lookup("https://example.com/").await.is_none());
    }

    #[tokio::test]
    async fn auto_ignores_cached_js_hydrate_shell() {
        let shell = r#"<!doctype html><html lang=en><head><title>Example Domain</title><style>body{font:16px system-ui}</style></head><body><p>This domain is for use in documentation examples without needing permission. This is not a service; avoid relying on it for testing and monitoring purposes.</p><script src=/s.js></script></body></html>"#;
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut p = pipeline(200, shell, vec![]);
        p.local_browser = true;
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: b"<html><body><p>This domain is for use in documentation examples without needing permission. This is not a service; avoid relying on it for testing and monitoring purposes.</p><p lang=zh>full hydrate zh copy</p><a href=https://iana.org/help/example-domains>Learn more</a></body></html>".to_vec(),
            hits: hits.clone(),
        });
        // Seed a stale HTTP shell into the cache (as older deploys did).
        let mut stale = CrawlResult::failure("https://example.com/", "seed");
        stale.url = "https://example.com/".into();
        stale.html = shell.into();
        stale.success = true;
        stale.error_message.clear();
        p.cache.store(&stale).await;

        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Auto,
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert_ne!(result.cache_status, CacheStatus::Hit);
        assert!(
            result.html.contains("Learn more") || result.markdown.raw.contains("Learn more"),
            "html={}",
            result.html
        );
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cache_scopes_do_not_share_pages() {
        let p = pipeline(200, "<html><body><p>Hi</p></body></html>", vec![]);
        let mut cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_scope: "priv:a".into(),
            ..Default::default()
        };
        let first = p.arun("https://example.com/scoped", &cfg).await;
        assert_eq!(first.cache_status, CacheStatus::Miss);
        let again = p.arun("https://example.com/scoped", &cfg).await;
        assert_eq!(again.cache_status, CacheStatus::Miss);
        assert_eq!(again.url, "https://example.com/scoped");
        cfg.cache_scope = "priv:b".into();
        let other = p.arun("https://example.com/scoped", &cfg).await;
        assert_eq!(other.cache_status, CacheStatus::Miss);
    }

    #[tokio::test]
    async fn robots_denial_short_circuits() {
        struct Deny;
        #[async_trait]
        impl RobotsPolicy for Deny {
            async fn allowed(&self, _url: &str, _ua: &str) -> Result<bool, CrawlError> {
                Ok(false)
            }
        }
        let mut p = pipeline(200, "x", vec![]);
        p.robots = std::sync::Arc::new(Deny);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            check_robots_txt: true,
            ..Default::default()
        };
        let result = p.arun("https://example.com/secret", &cfg).await;
        assert!(!result.success);
        assert_eq!(result.status_code, Some(403));
    }

    #[tokio::test]
    async fn unavailable_robots_short_circuits() {
        struct Unavailable;
        #[async_trait]
        impl RobotsPolicy for Unavailable {
            async fn allowed(&self, _url: &str, _ua: &str) -> Result<bool, CrawlError> {
                Err(CrawlError::RobotsUnavailable(
                    "Cloudflare challenge response".into(),
                ))
            }
        }
        let mut p = pipeline(200, "content must not be fetched", vec![]);
        p.robots = std::sync::Arc::new(Unavailable);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            check_robots_txt: true,
            ..Default::default()
        };
        let result = p.arun("https://example.com/feed", &cfg).await;
        assert!(!result.success);
        assert_eq!(result.status_code, Some(503));
        assert!(
            result
                .error_message
                .contains("robots.txt verification unavailable")
        );
    }

    struct CountingFetch {
        status: u16,
        body: Vec<u8>,
        hits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl Fetcher for CountingFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: self.status,
                headers: Vec::new(),
                body: self.body.clone(),
                early_links: Vec::new(),
                screenshot: None,
                pdf: None,
                js_result: None,
                ..FetchedPage::default()
            })
        }
    }

    #[tokio::test]
    async fn cloudflare_restriction_cools_down_the_host_without_refetching() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut p = pipeline(200, "unused", vec![]);
        p.http = std::sync::Arc::new(CountingFetch {
            status: 403,
            body: b"<html><body>Just a moment</body></html>".to_vec(),
            hits: hits.clone(),
        });
        let cfg = CrawlerRunConfig {
            cache_mode: CacheMode::Bypass,
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };

        let challenged = p.arun("https://example.com/first", &cfg).await;
        assert!(!challenged.success);
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);

        let cooled_down = p.arun("https://example.com/second", &cfg).await;
        assert!(!cooled_down.success);
        assert!(cooled_down.error_message.contains("cooldown"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn queued_crawls_distinguish_a_new_access_restriction_from_rate_limiting() {
        #[derive(Default)]
        struct PauseFirstAdmission {
            calls: AtomicUsize,
            entered: tokio::sync::Notify,
            resume: tokio::sync::Notify,
        }

        #[async_trait]
        impl MemoryGate for PauseFirstAdmission {
            async fn enter(&self) {
                if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    self.entered.notify_one();
                    self.resume.notified().await;
                }
            }

            fn exit(&self) {}
        }

        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            max_retries: 0,
            page_timeout_ms: 2000,
            ..Default::default()
        };
        for (status, header, value, expected) in [
            (403, "cf-mitigated", "challenge", "access_restricted"),
            (429, "retry-after", "120", "origin_wait_deadline"),
        ] {
            let mut p = pipeline(status, "Publisher response", vec![]);
            let hits = Arc::new(AtomicUsize::new(0));
            p.http = Arc::new(TrackingFetch {
                calls: hits.clone(),
                status,
                body: b"Publisher response".to_vec(),
                headers: vec![(header.into(), value.into())],
            });
            let admission = Arc::new(PauseFirstAdmission::default());
            p.memory = admission.clone();
            let publish_cooldown = async {
                admission.entered.notified().await;
                let first = p.arun("https://example.com/first", &cfg).await;
                admission.resume.notify_one();
                first
            };
            let (queued, first) =
                tokio::join!(p.arun("https://example.com/queued", &cfg), publish_cooldown);
            assert_eq!(first.status_code, Some(status));
            assert!(!queued.success);
            let report = queued.execution.unwrap();
            assert!(report.attempts.is_empty());
            assert_eq!(report.error_code.as_deref(), Some(expected));
            assert_eq!(hits.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn http_challenge_never_launches_browser_or_handoff() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut p = pipeline(
            200,
            "<html><body>Pardon Our Interruption</body></html>",
            vec![],
        );
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: article("rendered article").into_bytes(),
            hits: hits.clone(),
        });
        let mut cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            ..Default::default()
        };
        let result = p.arun("https://example.com/blocked", &cfg).await;
        assert!(!result.success);
        assert!(result.html.is_empty());
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);

        hits.store(0, std::sync::atomic::Ordering::SeqCst);
        p.host_pace = HostPace::new();
        cfg.fetch_mode = FetchMode::Auto;
        let result = p.arun("https://example.com/blocked", &cfg).await;
        assert!(!result.success);
        assert!(result.error_message.contains("Akamai challenge"));
        assert!(result.html.is_empty());
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);

        hits.store(0, std::sync::atomic::Ordering::SeqCst);
        p.host_pace = HostPace::new();
        p.local_browser = false;
        let result = p.arun("https://example.com/blocked", &cfg).await;
        assert!(!result.needs_browser);
        assert!(!result.success);
        assert!(result.html.is_empty());
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn aws_waf_responses_report_access_restriction() {
        for (status, action) in [(202, "challenge"), (405, "CAPTCHA")] {
            let mut p = pipeline(
                status,
                "<html><body><script src='/app.js'></script><main id='app'></main></body></html>",
                vec![("X-Amzn-Waf-Action".into(), action.into())],
            );
            let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            p.browser = std::sync::Arc::new(CountingFetch {
                status: 200,
                body: article("unexpected browser fetch").into_bytes(),
                hits: hits.clone(),
            });
            let mut cfg = CrawlerRunConfig {
                fetch_mode: FetchMode::Auto,
                cache_mode: CacheMode::Disabled,
                max_retries: 1,
                ..Default::default()
            };
            for (mode, local_browser) in [
                (FetchMode::Http, true),
                (FetchMode::Auto, true),
                (FetchMode::Auto, false),
            ] {
                cfg.fetch_mode = mode;
                p.local_browser = local_browser;
                p.host_pace = HostPace::new();
                let result = p.arun("https://example.com/page", &cfg).await;
                assert!(!result.success && !result.needs_browser);
                assert!(result.html.is_empty() && result.markdown.raw.is_empty());
                let report = result.execution.unwrap();
                assert_eq!(report.error_code.as_deref(), Some("access_restricted"));
                assert_eq!(report.attempts.len(), 1);
                assert_eq!(report.retries_used, 0);
            }
            assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
        let p = pipeline(202, &article("accepted document"), vec![]);
        let result = p
            .arun("https://example.com/page", &CrawlerRunConfig::default())
            .await;
        assert!(result.success, "{}", result.error_message);
    }

    #[tokio::test]
    async fn article_body_does_not_turn_http_errors_into_success() {
        for status in [200u16, 403, 404] {
            let p = pipeline(status, &article("captcha appears in the essay"), vec![]);
            let cfg = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                cache_mode: CacheMode::Disabled,
                ..Default::default()
            };
            let result = p.arun("https://example.com/page", &cfg).await;
            assert_eq!(
                result.success,
                status == 200,
                "status {status}: {}",
                result.error_message
            );
        }
        let empty = pipeline(200, "", vec![]);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            ..Default::default()
        };
        let result = empty.arun("https://example.com/empty", &cfg).await;
        assert!(!result.success);
    }

    #[test]
    fn config_aliases_match_crawl4ai_names() {
        let cfg: CrawlerRunConfig = serde_json::from_str(
            r#"{"page_timeout":1500,"wait_for":"css:.ready","word_count_threshold":200,"extraction_strategy":{"css":{"name":"rows","baseSelector":"div.crypto-row","fields":[{"name":"coin","selector":"h2","type":"text"}]}}}"#,
        )
        .unwrap();
        assert_eq!(cfg.page_timeout_ms, 1500);
        assert_eq!(cfg.wait_for.as_deref(), Some("css:.ready"));
        match cfg.extraction {
            ExtractionMode::Css(schema) => {
                assert_eq!(schema.base_selector, "div.crypto-row");
                assert_eq!(schema.fields[0].name, "coin");
            }
            other => panic!("expected css, {other:?}"),
        }
        assert_eq!(CrawlerRunConfig::default().word_count_threshold, 0);
        assert_eq!(CrawlerRunConfig::default().fetch_mode, FetchMode::Auto);
        let (cited, refs) = cite_markdown("[Ada](https://example.com/a)");
        assert!(cited.contains("Ada[1]"));
        assert!(refs.contains("https://example.com/a"));
    }

    #[tokio::test]
    async fn raw_url_skips_the_network() {
        let p = pipeline(200, "unused", vec![]);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            word_count_threshold: 0,
            ..Default::default()
        };
        let html = "<html><body><h1>Inline</h1><p>from raw</p></body></html>";
        let result = p.arun(&format!("raw://{html}"), &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.markdown.raw.contains("Inline"));
    }

    #[tokio::test]
    async fn page_deadline_preserves_last_acquisition_failure_in_public_reason() {
        let p = pipeline(200, "unused", vec![]);
        let context = std::sync::Arc::new(ExecutionContext::default());
        {
            let mut report = context.report.lock().unwrap();
            report.started_at_ms = 1;
            report.requested_mode = "browser".into();
            report.acquisition = "running".into();
            report.attempts.push(FetchAttempt {
                url: "https://example.com/page".into(),
                mode: "browser".into(),
                status: None,
                final_url: None,
                error: Some("tls: certificate verification failed".into()),
            });
        }
        let cfg = CrawlerRunConfig {
            page_timeout_ms: 1,
            execution: Some(context),
            ..Default::default()
        };
        let result = p.arun("https://example.com/page", &cfg).await;
        assert!(!result.success);
        let reason = PageCard::from_result(&result).block_reason.unwrap();
        assert!(reason.contains("deadline"), "{reason}");
        assert!(
            reason.contains("tls: certificate verification failed"),
            "{reason}"
        );
        assert!(reason.contains("browser"), "{reason}");
        assert!(reason.contains("https://example.com/page"), "{reason}");
    }

    #[tokio::test]
    async fn empty_http_response_reports_observed_response_context() {
        let p = pipeline(200, "", vec![]);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let result = p.arun("https://example.com/empty", &cfg).await;
        assert!(!result.success);
        let reason = PageCard::from_result(&result).block_reason.unwrap();
        for detail in [
            "Near-empty content",
            "HTTP 200",
            "https://example.com/empty",
            "bytes=0",
        ] {
            assert!(reason.contains(detail), "{reason}");
        }
        assert!(
            !reason.contains("anti-bot"),
            "empty bytes alone do not prove anti-bot protection"
        );
    }

    #[test]
    fn head_fingerprint_stops_at_head() {
        let html = b"<html><head><title>A</title></head><body>B</body>";
        let a = header_fingerprint(html);
        let b = header_fingerprint(b"<html><head><title>A</title></head><body>CHANGED");
        assert_eq!(a, b);
        let c = header_fingerprint(b"<html><head><title>Z</title></head>");
        assert_ne!(a, c);
    }

    type MockPage = (String, u16, Vec<(String, String)>, String);

    struct MapFetch {
        pages: Vec<MockPage>,
        seen: std::sync::Arc<Mutex<Vec<String>>>,
        hits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        fail_first: bool,
        first_status: Option<u16>,
    }

    #[async_trait]
    impl Fetcher for MapFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            let n = self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.seen.lock().unwrap().push(req.url.clone());
            if self.fail_first && n == 0 {
                return Err(CrawlError::Io(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                )));
            }
            if n == 0
                && let Some(status) = self.first_status
            {
                return Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status,
                    body: b"busy".to_vec(),
                    ..FetchedPage::default()
                });
            }
            let Some((_, status, headers, body)) =
                self.pages.iter().find(|(url, ..)| url == &req.url)
            else {
                return Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 404,
                    body: b"missing".to_vec(),
                    ..FetchedPage::default()
                });
            };
            let cookie = req
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("cookie"))
                .map(|(_, value)| value.clone())
                .unwrap_or_default();
            self.seen.lock().unwrap().push(cookie);
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: *status,
                headers: headers.clone(),
                body: body.as_bytes().to_vec(),
                ..FetchedPage::default()
            })
        }
    }

    fn map_pipeline(fetch: MapFetch) -> Pipeline {
        let mut pipeline = pipeline(200, "unused", vec![]);
        pipeline.http = std::sync::Arc::new(fetch);
        pipeline
    }

    #[tokio::test]
    async fn approved_source_mode_rejects_unlisted_seed_and_redirect_target() {
        // The fetcher is a fixture and never connects to these public IP literals.
        let seed = "https://93.184.215.14/feed";
        let target = "https://93.184.215.14/feed/private";
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = map_pipeline(MapFetch {
            pages: vec![(
                seed.into(),
                302,
                vec![("location".into(), target.into())],
                String::new(),
            )],
            seen: seen.clone(),
            hits: hits.clone(),
            fail_first: false,
            first_status: None,
        });
        p.approved_sources = Some(std::sync::Arc::new(
            ApprovedSources::new([(seed.into(), "source-review-1".into())].into()).unwrap(),
        ));
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            ..Default::default()
        };
        let denied = p.arun(target, &cfg).await;
        assert!(denied.error_message.contains("no operator approval"));
        assert!(seen.lock().unwrap().is_empty());
        let redirected = p.arun(seed, &cfg).await;
        assert!(redirected.error_message.contains("no operator approval"));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(!seen.lock().unwrap().iter().any(|value| value == target));
        assert!(
            p.validate_approved_source(&format!("{seed}?preview"), ContentPurpose::Collection)
                .is_err()
        );
    }

    #[tokio::test]
    async fn approved_source_transport_diagnostics_omit_raw_error_text() {
        use std::sync::Arc;

        let url = "https://93.184.215.14/feed";
        let calls = Arc::new(AtomicUsize::new(0));
        let mut p = pipeline(200, "unused", vec![]);
        p.approved_sources = Some(Arc::new(
            ApprovedSources::new([(url.into(), "source-review-1".into())].into()).unwrap(),
        ));
        p.http = Arc::new(ErrorFetch {
            calls: calls.clone(),
            error: || {
                CrawlError::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "private fixture text private@example.test",
                ))
            },
        });
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            max_retries: 1,
            ..Default::default()
        };
        let result = p.arun(url, &cfg).await;
        assert!(!result.success);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let execution = result.execution.as_ref().unwrap();
        assert_eq!(execution.error_code.as_deref(), Some("connection_failure"));
        assert_eq!(execution.attempts.len(), 2);
        assert!(execution.attempts.iter().all(|attempt| {
            attempt.error.as_deref() == Some("fetch: HTTP request failed (connection_failure)")
        }));
        let document = PageDocument::from_result(&result, vec![]);
        assert!(
            !serde_json::to_string(&document)
                .unwrap()
                .contains("private@example.test")
        );
    }

    #[tokio::test]
    async fn approved_source_projects_only_configured_fields_into_page_documents() {
        use serde_json::json;

        let url = "https://93.184.215.14/data";
        let headers = vec![("content-type".into(), "application/json".into())];
        let schema = json!({
            (url): {
                "review": "source-review-001",
                "retention_secs": 3600,
                "fields": {"count": "number", "open": "boolean", "state": {"one_of": ["ok"]}}
            }
        });
        let sources = std::sync::Arc::new(
            ApprovedSources::with_fields(serde_json::from_value(schema).unwrap()).unwrap(),
        );
        let mut cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            emit_preview: true,
            include_raw_html: true,
            include_links: true,
            ..Default::default()
        };
        let body = r#"{"count":4,"open":true,"state":"ok","profile":{"email":"private@example.test","values":[1,2,3]}}"#;
        let mut p = pipeline(200, body, headers.clone());
        p.approved_sources = Some(sources.clone());
        let result = p.arun(url, &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.html.is_empty() && result.markdown.raw.is_empty());
        let document = PageDocument::from_result(&result, vec![]);
        let policy = document.policy.as_ref().unwrap();
        assert_eq!(policy.extracted_expires_at, Some(policy.checked_at + 3600));
        assert_eq!(
            document.extracted,
            Some(json!({"count":4,"open":true,"state":"ok"}))
        );
        assert!(
            !serde_json::to_string(&document)
                .unwrap()
                .contains("private@example.test")
        );
        assert!(p.fetch_network(url, &cfg, None).await.is_err());
        assert!(
            !serde_json::to_string(&p.arun("raw://private@example.test", &cfg).await)
                .unwrap()
                .contains("private@example.test")
        );

        cfg.saving_mode = SavingMode::Reference;
        let restricted = p.arun(url, &cfg).await;
        assert!(restricted.success && restricted.extracted.is_none());
        assert_eq!(restricted.policy.unwrap().extracted_expires_at, None);
        assert!(restricted.markdown.raw.is_empty());

        cfg.saving_mode = SavingMode::Full;
        let embedded = r#"{"count":4,"open":true,"state":"ok","ignored":"<meta http-equiv='refresh' content='0; url=/elsewhere'>"}"#;
        assert!(html_redirect_location(200, embedded.as_bytes(), url).is_some());
        let mut p = pipeline(200, embedded, headers.clone());
        p.approved_sources = Some(sources.clone());
        let projected = p.arun(url, &cfg).await;
        assert!(projected.success, "{}", projected.error_message);
        assert_eq!(projected.extracted, document.extracted);

        for body in [
            r#"{"count":4,"open":true,"state":"private@example.test"}"#,
            r#"{"count":4,"open":true,"state":"ok","\u0063ount":5}"#,
            r#"{"count":[4],"open":true,"state":"ok"}"#,
            r#"{"count":4,"open":true,"state":"ok"}{}"#,
            r#"{"count":4,"open":true,"state":"ok","profile":[}"#,
        ] {
            let mut p = pipeline(200, body, headers.clone());
            p.approved_sources = Some(sources.clone());
            let rejected = p.arun(url, &cfg).await;
            assert!(!rejected.success && rejected.extracted.is_none(), "{body}");
            assert!(
                !serde_json::to_string(&rejected)
                    .unwrap()
                    .contains("private@example.test")
            );
        }
        for header in [
            ("Content-Type", "text/plain"),
            ("content-range", "bytes 0-31/64"),
            ("Content-Encoding", "gzip"),
        ] {
            let mut headers = headers.clone();
            headers.push((header.0.into(), header.1.into()));
            let mut p = pipeline(200, body, headers);
            p.approved_sources = Some(sources.clone());
            let rejected = p.arun(url, &cfg).await;
            assert!(
                !rejected.success && rejected.extracted.is_none(),
                "{header:?}"
            );
        }
    }

    #[tokio::test]
    async fn approved_integer_ranges_reject_new_response_shapes() {
        use serde_json::json;
        use std::sync::Arc;

        let url = "https://93.184.215.14/feed";
        let manifest = |bounds| {
            json!({(url): {"review": "fixture", "fields": {"count": {"integer_range": bounds}}}})
                .to_string()
        };
        let sources =
            Arc::new(ApprovedSources::from_json(&manifest(json!({"min": -2, "max": 12}))).unwrap());
        for bounds in [
            json!({"min": 5, "max": 4}),
            json!({"min": 0}),
            json!({"min": 0, "max": 2, "approximate": true}),
        ] {
            assert!(ApprovedSources::from_json(&manifest(bounds)).is_err());
        }
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            ..Default::default()
        };
        for (value, expected) in [
            ("-2", Some(-2)),
            ("12", Some(12)),
            ("-3", None),
            ("13", None),
            ("12.0", None),
            ("1e1", None),
            ("\"12\"", None),
            ("9223372036854775808", None),
        ] {
            let body = format!(r#"{{"count":{value},"other":"discarded"}}"#);
            let mut p = pipeline(
                200,
                &body,
                vec![("content-type".into(), "application/json".into())],
            );
            p.approved_sources = Some(sources.clone());
            let result = p.arun(url, &cfg).await;
            assert_eq!(
                result.success,
                expected.is_some(),
                "{value}: {}",
                result.error_message
            );
            assert_eq!(
                result.extracted,
                expected.map(|value| json!({"count": value}))
            );
        }
    }

    #[tokio::test]
    async fn approved_fields_obey_fixed_and_relative_retention_limits() {
        use serde_json::json;

        let url = "https://93.184.215.14/report";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            ..Default::default()
        };
        for (retention_secs, until, valid_body) in [
            (None, now + 600, true),
            (Some(60), now + 600, true),
            (Some(600), now + 60, true),
            (None, 1, false),
        ] {
            let manifest = json!({(url): {
                "review": "fixed-retention-review",
                "retention_secs": retention_secs,
                "retention_until": until,
                "fields": {"count": "number"}
            }});
            let (body, mime) = if valid_body {
                (r#"{"count":4}"#, "application/json")
            } else {
                ("fixture body skipped after the cutoff", "text/plain")
            };
            let mut p = pipeline(200, body, vec![("content-type".into(), mime.into())]);
            let sources = ApprovedSources::from_json(&manifest.to_string()).unwrap();
            assert!(sources.requires_inline_projections());
            p.approved_sources = Some(std::sync::Arc::new(sources));
            let result = p.arun(url, &cfg).await;
            assert!(result.success, "{}", result.error_message);
            assert_eq!(result.extracted, valid_body.then(|| json!({"count": 4})));
            let policy = result.policy.unwrap();
            let expected = retention_secs.map_or(until, |secs| until.min(policy.checked_at + secs));
            assert_eq!(policy.extracted_expires_at, Some(expected));
            assert_eq!(policy.approval_expires_at, None);
        }
    }

    #[tokio::test]
    async fn approved_projection_carries_first_expiry_in_redirect_chain() {
        use serde_json::json;

        let urls = [
            "https://93.184.215.14/start",
            "https://93.184.215.14/intermediate",
            "https://93.184.215.14/status",
        ];
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let manifest: std::collections::HashMap<_, _> = urls.into_iter()
            .zip([now + 900, now + 300, now + 600])
            .map(|(url, expiry)| {
                let entry = json!({"review": "review-1", "expires_at": expiry, "fields": {"count": "number"}});
                (url.to_owned(), serde_json::from_value(entry).unwrap())
            }).collect();
        let mut p = map_pipeline(MapFetch {
            pages: vec![
                (
                    urls[0].into(),
                    302,
                    vec![("location".into(), urls[1].into())],
                    String::new(),
                ),
                (
                    urls[1].into(),
                    302,
                    vec![("location".into(), urls[2].into())],
                    String::new(),
                ),
                (
                    urls[2].into(),
                    200,
                    vec![("content-type".into(), "application/json".into())],
                    r#"{"count":4}"#.into(),
                ),
            ],
            seen: Default::default(),
            hits: Default::default(),
            fail_first: false,
            first_status: None,
        });
        p.approved_sources = Some(std::sync::Arc::new(
            ApprovedSources::with_fields(manifest).unwrap(),
        ));
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            public_only: true,
            ..Default::default()
        };
        assert!(
            p.network_policy_until(&cfg, now)
                .0
                .before_submit(urls[2])
                .is_err()
        );
        let result = p.arun(urls[0], &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert_eq!(result.extracted, Some(json!({"count":4})));
        let policy = result.policy.unwrap();
        assert_eq!(policy.approval_expires_at, Some(now + 300));
        assert_eq!(policy.extracted_expires_at, None);
    }

    #[tokio::test]
    async fn approved_source_expiry_and_purpose_apply_to_dequeued_work_and_redirects() {
        use serde_json::json;

        let seed = "https://93.184.215.14/source";
        let destination = "https://93.184.215.14/search";
        let expired = "https://93.184.216.14/expired";
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = map_pipeline(MapFetch {
            pages: vec![(
                seed.into(),
                302,
                vec![("location".into(), destination.into())],
                String::new(),
            )],
            seen: Default::default(),
            hits: hits.clone(),
            fail_first: false,
            first_status: None,
        });
        let manifest = json!({
            (seed): {"review": "review-a", "fields": {"count": "number"}},
            (destination): {"review": "review-b", "purpose": "search", "fields": {"count": "number"}},
            (expired): {"review": "review-c", "expires_at": 1, "fields": {"count": "number"}}
        });
        p.approved_sources = Some(std::sync::Arc::new(
            ApprovedSources::with_fields(serde_json::from_value(manifest).unwrap()).unwrap(),
        ));
        let cfg = CrawlerRunConfig {
            public_only: true,
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };

        let denied = p.arun(expired, &cfg).await;
        assert!(denied.error_message.contains("has expired"));
        assert!(p.validate_approved_origin(expired).is_err());
        assert!(p.network_policy(&cfg).0.before_submit(expired).is_err());
        assert!(
            p.validate_approved_source(destination, ContentPurpose::Search)
                .is_ok()
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        let redirected = p.arun(seed, &cfg).await;
        assert!(
            redirected
                .error_message
                .contains("requested content purpose")
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        p.site_policies = std::sync::Arc::new(vec![SitePolicy {
            url_prefix: seed.into(),
            prohibited: true,
            ..Default::default()
        }]);
        let denied = p.arun(seed, &cfg).await;
        assert_eq!(
            denied.error_message,
            "policy denied: site policy prohibits automated collection"
        );
        assert!(p.network_policy(&cfg).0.before_submit(seed).is_err());
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn approved_policy_fingerprint_is_stable_and_covers_field_retention() {
        let make = |json: &str| {
            std::sync::Arc::new(
                ApprovedSources::with_fields(serde_json::from_str(json).unwrap()).unwrap(),
            )
        };
        let mut p = pipeline(200, "", vec![]);
        p.approved_sources = Some(make(
            r#"{
            "https://example.test/a": "review-a",
            "https://example.test/b": {
                "review":"review-b","retention_secs":60,"fields":{"b":"boolean","a":"number"}
            }
        }"#,
        ));
        let original = p.approved_policy_fingerprint().unwrap();
        p.approved_sources = Some(make(
            r#"{
            "https://example.test/b": {
                "review":"review-b","retention_secs":60,"fields":{"a":"number","b":"boolean"}
            },
            "https://example.test/a": "review-a"
        }"#,
        ));
        assert_eq!(p.approved_policy_fingerprint().unwrap(), original);
        p.approved_sources = Some(make(
            r#"{
            "https://example.test/b": {
                "review":"review-b","retention_secs":61,"fields":{"a":"number","b":"boolean"}
            },
            "https://example.test/a": "review-a"
        }"#,
        ));
        assert_ne!(p.approved_policy_fingerprint().unwrap(), original);
        p.approved_sources = Some(make(
            r#"{
            "https://example.test/b": {
                "review":"review-b","retention_secs":60,"retention_until":1798761600,
                "fields":{"a":"number","b":"boolean"}
            },
            "https://example.test/a": "review-a"
        }"#,
        ));
        assert_ne!(p.approved_policy_fingerprint().unwrap(), original);
    }

    #[tokio::test]
    async fn publisher_restricted_documents_use_only_the_builtin_parser() {
        #[derive(Default)]
        struct ParserFixture(AtomicUsize);
        #[async_trait]
        impl Extractor for ParserFixture {
            async fn parse_document(
                &self,
                _: Vec<u8>,
                _: String,
                _: String,
            ) -> Result<String, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok("Response from the configured document parser fixture with enough text to be treated as readable.".into())
            }

            async fn extract(
                &self,
                _: &ProcessedPage,
                _: &str,
                _: &CrawlerRunConfig,
            ) -> Result<Option<serde_json::Value>, CrawlError> {
                Ok(None)
            }
        }

        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        for (status, signal, mime, url, body, mode, calls) in [
            (
                200,
                "use=reference",
                "text/csv",
                "https://example.test/report.csv",
                "category,value\nLocal analysis of visitor metrics,123456789\n",
                SavingMode::Reference,
                0,
            ),
            (
                200,
                "use=immediate",
                "image/png",
                "https://example.test/image.png",
                "private image fixture",
                SavingMode::Immediate,
                0,
            ),
            (
                404,
                "use=full",
                "text/csv",
                "https://example.test/report.csv",
                "category,value\nLocal analysis of visitor metrics,123456789\n",
                SavingMode::Full,
                0,
            ),
            (
                200,
                "use=full",
                "image/png",
                "https://example.test/image.png",
                "private image fixture",
                SavingMode::Full,
                1,
            ),
        ] {
            let mut p = pipeline(
                status,
                body,
                vec![
                    ("content-type".into(), mime.into()),
                    ("content-signal".into(), signal.into()),
                ],
            );
            let parser = std::sync::Arc::new(ParserFixture::default());
            p.extract = parser.clone();
            let result = p.arun(url, &cfg).await;
            assert_eq!(parser.0.load(Ordering::SeqCst), calls, "{signal} {status}");
            assert_eq!(result.policy.as_ref().unwrap().saving_mode, mode);
            if mode == SavingMode::Reference {
                assert!(result.success, "{}", result.error_message);
                assert!(result.markdown.raw.contains("Local analysis"));
                assert!(result.html.is_empty());
            } else if mode == SavingMode::Immediate {
                assert!(!result.success);
                assert!(result.error_message.contains("processed locally"));
                assert!(result.markdown.raw.is_empty() && result.html.is_empty());
            } else if calls == 1 {
                assert!(result.success, "{}", result.error_message);
                assert!(
                    result
                        .markdown
                        .raw
                        .contains("configured document parser fixture")
                );
            }
        }

        let seed = "https://example.test/redirect";
        let target = "https://example.test/report.csv";
        let mut p = map_pipeline(MapFetch {
            pages: vec![
                (
                    seed.into(),
                    302,
                    vec![
                        ("location".into(), target.into()),
                        ("content-signal".into(), "use=reference".into()),
                    ],
                    String::new(),
                ),
                (
                    target.into(),
                    200,
                    vec![("content-type".into(), "text/csv".into())],
                    "category,value\nLocal analysis of visitor metrics,123456789\n".into(),
                ),
            ],
            seen: Default::default(),
            hits: Default::default(),
            fail_first: false,
            first_status: None,
        });
        let parser = std::sync::Arc::new(ParserFixture::default());
        p.extract = parser.clone();
        let result = p.arun(seed, &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert_eq!(result.final_url, target);
        assert_eq!(result.policy.unwrap().saving_mode, SavingMode::Reference);
        assert_eq!(parser.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn model_summaries_require_ai_input_and_obey_publisher_policies() {
        #[derive(Default)]
        struct CountInput(AtomicUsize);
        #[async_trait]
        impl Extractor for CountInput {
            async fn extract(
                &self,
                _: &ProcessedPage,
                _: &str,
                _: &CrawlerRunConfig,
            ) -> Result<Option<serde_json::Value>, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            }
        }

        let cfg = CrawlerRunConfig {
            summary: true,
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let url = "https://example.test/model-input";
        let body = "<html><body><p>A detailed article with enough text for a successful model input fixture under the publisher policy.</p></body></html>";
        let valid_type = ("content-type".into(), "text/html".into());
        for (purpose, status, header, allow) in [
            (ContentPurpose::Collection, 200, None, false),
            (ContentPurpose::AiTrain, 200, None, false),
            (
                ContentPurpose::AiInput,
                200,
                Some(("content-signal", "ai-input=no")),
                false,
            ),
            (
                ContentPurpose::AiInput,
                200,
                Some(("tdm-reservation", "1")),
                false,
            ),
            (ContentPurpose::AiInput, 404, None, false),
            (ContentPurpose::AiInput, 200, None, true),
        ] {
            let cfg = CrawlerRunConfig {
                content_purpose: purpose,
                ..cfg.clone()
            };
            let mut headers = vec![valid_type.clone()];
            headers.extend(header.map(|(name, value)| (name.into(), value.into())));
            let mut p = pipeline(status, body, headers);
            let extractor = std::sync::Arc::new(CountInput::default());
            p.extract = extractor.clone();
            let result = p.arun(url, &cfg).await;
            assert_eq!(
                result.success, allow,
                "{purpose:?} {status}: {}",
                result.error_message
            );
            assert_eq!(extractor.0.load(Ordering::SeqCst), usize::from(allow));
        }
        let mut p = pipeline(200, "", vec![]);
        let extractor = std::sync::Arc::new(CountInput::default());
        p.extract = extractor.clone();
        let result = p.arun(
            r#"raw://<html><head><meta name="tdm-reservation" content="1"></head><body>Reserved input</body></html>"#,
            &CrawlerRunConfig { content_purpose: ContentPurpose::AiInput, ..cfg },
        ).await;
        assert!(result.error_message.contains("HTML TDM metadata"));
        assert_eq!(extractor.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tdm_response_denial_is_shared_by_http_and_browser_admission() {
        let url = "https://example.test/reserved";
        let headers = vec![
            ("TdM-ReSeRvAtIoN".into(), "0".into()),
            ("tdm-reservation".into(), "1".into()),
            ("content-signal".into(), "ai-train=yes, ai-input=yes".into()),
        ];
        for purpose in [ContentPurpose::AiInput, ContentPurpose::AiTrain] {
            let p = pipeline(200, "reserved content", headers.clone());
            let cfg = CrawlerRunConfig {
                content_purpose: purpose,
                fetch_mode: FetchMode::Http,
                ..Default::default()
            };
            assert!(!p.network_policy(&cfg).0.response_allowed(&headers));
            assert!(p.network_policy(&cfg).0.response_allowed(&headers[..1]));
            let result = p.arun(url, &cfg).await;
            assert!(!result.success);
            assert!(result.html.is_empty());
            assert!(result.error_message.contains("TDM-Reservation"));
        }
    }

    #[tokio::test]
    async fn tdm_html_metadata_denies_http_processing_even_with_permissive_headers() {
        let url = "https://example.test/a";
        let headers = vec![
            ("content-type".into(), "text/html".into()),
            ("tdm-reservation".into(), "0".into()),
        ];
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            content_purpose: ContentPurpose::AiTrain,
            emit_preview: true,
            ..Default::default()
        };
        for metadata in [
            r#"<meta CONTENT="&#49;" NAME="TDM-RESERVATION">"#,
            r#"<meta name="tdm-reservation" content="0"><meta name="tdm-reservation">"#,
        ] {
            let body = format!("<html><head>{metadata}</head><body>reserved article</body></html>");
            let p = pipeline(200, &body, headers.clone());
            let result = p.arun(url, &cfg).await;
            assert!(!result.success);
            assert!(result.error_message.contains("HTML TDM metadata"));
            assert!(result.html.is_empty() && result.markdown.raw.is_empty());
        }
        let p = pipeline(
            200,
            r#"<html><head><!-- <meta name="tdm-reservation" content="1"> --><meta name="tdm-reservation" content="0"></head><body><p>This public article has a descriptive paragraph with enough text for the crawler to return an ordinary document.</p></body></html>"#,
            headers,
        );
        let allowed = p.arun(url, &cfg).await;
        assert!(allowed.success, "{}", allowed.error_message);
    }

    #[tokio::test]
    async fn html_redirect_stub_lands_on_the_page() {
        let stub = "<!doctype html><title>Redirect</title><noscript><meta content=\"0; url=https://blog.ffgan.com/\" http-equiv=refresh></noscript><p><a href=https://blog.ffgan.com/>Click here</a> to be redirected.</p>";
        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = MapFetch {
            pages: vec![
                (
                    "https://blog.ffgan.com/blog/".into(),
                    200,
                    vec![],
                    stub.into(),
                ),
                (
                    "https://blog.ffgan.com/".into(),
                    200,
                    vec![],
                    "<html><body><p>Homepage article body that is the real page.</p></body></html>"
                        .into(),
                ),
            ],
            seen: seen.clone(),
            hits: hits.clone(),
            fail_first: false,
            first_status: None,
        };
        let p = map_pipeline(fetch);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            ..Default::default()
        };
        let result = p.arun("https://blog.ffgan.com/blog/", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert_eq!(result.final_url, "https://blog.ffgan.com/");
        assert!(result.html.contains("Homepage article"));
        assert!(!result.html.contains("Click here"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn page_redirect_budget_allows_five_hops_and_stops_before_the_sixth() {
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            max_retries: 0,
            ..Default::default()
        };
        for redirects in [5, 6] {
            let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut pages: Vec<_> = (0..redirects)
                .map(|i| {
                    (
                        format!("https://example.test/step/{i}"),
                        301,
                        vec![("location".into(), format!("/step/{}", i + 1))],
                        String::new(),
                    )
                })
                .collect();
            let final_url = format!("https://example.test/step/{redirects}");
            pages.push((
                final_url.clone(),
                200,
                vec![],
                article(
                    "This is the requested article at the end of the publisher redirect chain.",
                ),
            ));
            let pipeline = map_pipeline(MapFetch {
                pages,
                seen: Default::default(),
                hits: hits.clone(),
                fail_first: false,
                first_status: None,
            });
            let result = pipeline.arun("https://example.test/step/0", &cfg).await;
            if redirects == 5 {
                assert!(result.success, "{}", result.error_message);
                assert_eq!(result.final_url, final_url);
            } else {
                assert!(!result.success);
                assert_eq!(
                    result.execution.as_ref().unwrap().error_code.as_deref(),
                    Some("redirect_failure")
                );
            }
            assert_eq!(result.execution.unwrap().attempts.len(), 6);
            assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 6);
        }
    }

    #[tokio::test]
    async fn redirect_retry_keeps_the_target_cookie_and_policy() {
        struct ResetAtTarget(MapFetch, std::sync::atomic::AtomicBool);
        #[async_trait]
        impl Fetcher for ResetAtTarget {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if request.url.ends_with("/land") && !self.1.swap(true, Ordering::SeqCst) {
                    return Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into());
                }
                self.0.fetch(request).await
            }
        }

        let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
        let fetch = MapFetch {
            pages: vec![
                (
                    "https://example.com/start".into(),
                    302,
                    vec![
                        ("Location".into(), "https://example.com/land".into()),
                        ("Set-Cookie".into(), "session=abc; Path=/".into()),
                        ("Content-Signal".into(), "ai-train=no".into()),
                    ],
                    String::new(),
                ),
                (
                    "https://example.com/land".into(),
                    200,
                    vec![],
                    "<html><body><p>landed with the session</p></body></html>".into(),
                ),
            ],
            seen: seen.clone(),
            hits: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            fail_first: false,
            first_status: None,
        };
        let mut p = pipeline(200, "unused", vec![]);
        p.http = Arc::new(ResetAtTarget(fetch, Default::default()));
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            max_retries: 1,
            ..Default::default()
        };
        let result = p.arun("https://example.com/start", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.html.contains("landed with the session"));
        let report = result.execution.unwrap();
        assert_eq!(report.retries_used, 1);
        assert_eq!(
            report
                .attempts
                .iter()
                .map(|attempt| attempt.url.as_str())
                .collect::<Vec<_>>(),
            [
                "https://example.com/start",
                "https://example.com/land",
                "https://example.com/land",
            ],
        );
        assert_eq!(result.policy.unwrap().signals.ai_train, Some(false));
        let seen = seen.lock().unwrap();
        assert!(seen.iter().any(|item| item == "session=abc"), "{seen:?}");
    }

    #[tokio::test]
    async fn transport_error_retries_once() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = MapFetch {
            pages: vec![(
                "https://example.com/flaky".into(),
                200,
                vec![],
                article(
                    "recovered after reset. This normal article contains enough substantive text to validate successful recovery without being classified as an empty response.",
                ),
            )],
            seen: std::sync::Arc::new(Mutex::new(Vec::new())),
            hits: hits.clone(),
            fail_first: true,
            first_status: None,
        };
        let p = map_pipeline(fetch);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            max_retries: 1,
            ..Default::default()
        };
        let result = p.arun("https://example.com/flaky", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.html.contains("recovered after reset"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    struct ErrorFetch {
        calls: std::sync::Arc<AtomicUsize>,
        error: fn() -> CrawlError,
    }
    #[async_trait]
    impl Fetcher for ErrorFetch {
        async fn fetch(&self, _req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err((self.error)())
        }
    }

    #[tokio::test]
    async fn failed_page_keeps_typed_transport_or_browser_diagnostics() {
        type FailureCase = (FetchMode, fn() -> CrawlError, FailureCode);
        let cases: [FailureCase; 5] = [
            (
                FetchMode::Http,
                || CrawlError::fetch("resolver detail").diagnosed(FailureCode::Dns),
                FailureCode::Dns,
            ),
            (
                FetchMode::Http,
                || CrawlError::Io(std::io::ErrorKind::ConnectionRefused.into()),
                FailureCode::Connect,
            ),
            (
                FetchMode::Http,
                || CrawlError::Tls("certificate detail".into()),
                FailureCode::Tls,
            ),
            (
                FetchMode::Http,
                || CrawlError::Http("protocol detail".into()),
                FailureCode::HttpProtocol,
            ),
            (
                FetchMode::Browser,
                || CrawlError::fetch("CDP detail"),
                FailureCode::Browser,
            ),
        ];
        for (mode, error, code) in cases {
            let calls = std::sync::Arc::new(AtomicUsize::new(0));
            let fetch = std::sync::Arc::new(ErrorFetch {
                calls: calls.clone(),
                error,
            });
            let mut pipeline = pipeline(200, "unused", vec![]);
            pipeline.http = fetch.clone();
            pipeline.browser = fetch;
            let config = CrawlerRunConfig {
                fetch_mode: mode,
                max_retries: 0,
                ..Default::default()
            };
            let result = pipeline
                .arun("https://example.com/?private=token", &config)
                .await;
            let failure = PageDocument::from_result(&result, vec![]).failure.unwrap();
            assert_eq!(failure.stage, code.stage());
            assert_eq!(failure.code, code.as_str());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(!serde_json::to_string(&failure).unwrap().contains("detail"));
        }
    }

    #[tokio::test]
    async fn http_failures_preserve_the_observed_status_and_reason() {
        for status in [429, 503] {
            let pipeline = pipeline(status, "Target unavailable", vec![]);
            let config = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                max_retries: 0,
                ..Default::default()
            };
            let result = pipeline.arun("https://example.com/", &config).await;
            let document = PageDocument::from_result(&result, vec![]);
            assert_eq!(document.card.status_code, Some(status));
            assert_eq!(document.failure.unwrap().code, "http_status");
        }
    }

    #[tokio::test]
    async fn permanent_acquisition_errors_do_not_spend_retry_budget() {
        for error in [
            (|| CrawlError::InvalidUrl("invalid target".into())) as fn() -> CrawlError,
            || CrawlError::Tls("invalid certificate".into()),
            || CrawlError::fetch("unsupported protocol"),
            || {
                CrawlError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "bad TLS certificate",
                ))
            },
        ] {
            let calls = std::sync::Arc::new(AtomicUsize::new(0));
            let mut p = pipeline(200, "unused", vec![]);
            p.http = std::sync::Arc::new(ErrorFetch {
                calls: calls.clone(),
                error,
            });
            let cfg = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                max_retries: 5,
                ..Default::default()
            };
            let result = p.arun("https://example.com/", &cfg).await;
            assert!(!result.success);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(result.execution.unwrap().attempts.len(), 1);
        }
    }

    #[tokio::test]
    async fn insufficient_retry_budget_preserves_last_error_without_another_attempt() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = pipeline(200, "unused", vec![]);
        p.http = std::sync::Arc::new(ErrorFetch {
            calls: calls.clone(),
            error: || CrawlError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        });
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            max_retries: 5,
            page_timeout_ms: 150,
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(!result.success);
        assert!(
            result.error_message.contains("connection reset"),
            "{}",
            result.error_message
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.execution.unwrap().attempts.len(), 1);
    }

    #[tokio::test]
    async fn origin_queue_time_consumes_the_publisher_wait_instead_of_restarting_it() {
        struct DelayedPolicy(std::sync::Arc<tokio::sync::Notify>);
        #[async_trait]
        impl RobotsPolicy for DelayedPolicy {
            async fn allowed(&self, _: &str, _: &str) -> Result<bool, CrawlError> {
                Ok(true)
            }
            async fn pace(&self, _: &str, _: &str) -> std::time::Duration {
                self.0.notify_one();
                std::time::Duration::from_secs(2)
            }
        }
        let ready = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut p = pipeline(200, &article("publisher content"), vec![]);
        p.robots = std::sync::Arc::new(DelayedPolicy(ready.clone()));
        let held = p
            .host_pace
            .origin_gate("https://example.com")
            .await
            .unwrap()
            .lock_owned()
            .await;
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            page_timeout_ms: 3000,
            ..Default::default()
        };
        let release = async move {
            ready.notified().await;
            tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            drop(held);
        };
        let started = std::time::Instant::now();
        let (result, _) = tokio::join!(p.arun("https://example.com/", &cfg), release);
        assert!(result.success, "{}", result.error_message);
        assert!(started.elapsed() >= std::time::Duration::from_secs(2));
        assert_eq!(result.execution.unwrap().attempts.len(), 1);
    }

    #[tokio::test]
    async fn newly_observed_retry_after_is_enforced_before_dispatch() {
        #[derive(Default)]
        struct PausedLimiter {
            entered: tokio::sync::Notify,
            resume: tokio::sync::Notify,
        }

        #[async_trait]
        impl HostLimiter for PausedLimiter {
            async fn acquire(&self, _: &str) {
                self.entered.notify_one();
                self.resume.notified().await;
            }
        }

        let mut p = pipeline(200, "unused", vec![]);
        let calls = Arc::new(AtomicUsize::new(0));
        p.http = Arc::new(CountingFetch {
            status: 200,
            body: article("Ordinary document").into_bytes(),
            hits: calls.clone(),
        });
        let limiter = Arc::new(PausedLimiter::default());
        p.limiter = limiter.clone();
        let cfg = CrawlerRunConfig {
            page_timeout_ms: 1500,
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let observe = async {
            limiter.entered.notified().await;
            p.host_pace.observe_retry_status(
                "https://example.com",
                429,
                &[("retry-after".into(), "20".into())],
            );
            limiter.resume.notify_one();
        };
        let (result, ()) = tokio::join!(p.arun("https://example.com/", &cfg), observe);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            result.execution.unwrap().error_code.as_deref(),
            Some("origin_wait_deadline")
        );
    }

    #[tokio::test]
    async fn retry_after_exceeding_page_budget_returns_observed_response() {
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            max_retries: 5,
            page_timeout_ms: 500,
            ..Default::default()
        };
        for status in [429, 502, 503, 504] {
            let p = pipeline(
                status,
                "Temporary response",
                vec![("retry-after".into(), "300".into())],
            );
            let result = p.arun("https://example.com/", &cfg).await;
            assert!(!result.success);
            assert_eq!(result.status_code, Some(status));
            assert_eq!(result.execution.unwrap().attempts.len(), 1, "HTTP {status}");
            assert!(p.host_pace.remaining("https://example.com") > Duration::from_secs(290));
        }
    }

    #[tokio::test]
    async fn retry_after_on_gateway_error_recovers_after_the_publisher_wait() {
        #[derive(Default)]
        struct Gateway(Mutex<Vec<std::time::Instant>>);
        #[async_trait]
        impl Fetcher for Gateway {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let initial = {
                    let mut requests = self.0.lock().unwrap();
                    requests.push(std::time::Instant::now());
                    requests.len() == 1
                };
                let (status, body, headers) = if initial {
                    (
                        502,
                        "Temporary gateway error".to_owned(),
                        vec![("Retry-After".into(), "2".into())],
                    )
                } else {
                    (200, article("Gateway recovered"), Vec::new())
                };
                FakeFetch {
                    status,
                    body: body.into_bytes(),
                    headers,
                }
                .fetch(req)
                .await
            }
        }
        let gateway = Arc::new(Gateway::default());
        let mut p = pipeline(200, "", vec![]);
        p.http = gateway.clone();
        let config = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            page_timeout_ms: 5000,
            max_retries: 1,
            ..Default::default()
        };
        let result = p.arun("https://publisher.test/", &config).await;
        assert!(result.success, "{}", result.error_message);
        let requests = gateway.0.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].duration_since(requests[0]) >= Duration::from_secs(2));
    }

    #[tokio::test]
    async fn redirect_retry_after_consumes_the_same_page_budget() {
        struct DelayedRedirect(&'static str);
        #[async_trait]
        impl Fetcher for DelayedRedirect {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if req.url == "https://entry.test/" {
                    FakeFetch {
                        status: 302,
                        body: Vec::new(),
                        headers: vec![
                            ("Location".into(), "https://publisher.test/".into()),
                            ("Retry-After".into(), self.0.into()),
                        ],
                    }
                    .fetch(req)
                    .await
                } else {
                    assert_eq!(req.url, "https://publisher.test/");
                    FakeFetch {
                        status: 200,
                        body: article("publisher article").into_bytes(),
                        headers: vec![],
                    }
                    .fetch(req)
                    .await
                }
            }
        }
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            page_timeout_ms: 3000,
            ..Default::default()
        };
        let mut p = pipeline(200, "", vec![]);
        p.http = Arc::new(DelayedRedirect("300"));
        let denied = p.arun("https://entry.test/", &cfg).await;
        assert!(!denied.success);
        assert_eq!(denied.status_code, Some(302));
        assert!(denied.error_message.contains("Retry-After"));
        assert_eq!(denied.execution.unwrap().attempts.len(), 1);
        assert!(p.host_pace.remaining("https://publisher.test").is_zero());

        p.http = Arc::new(DelayedRedirect("1"));
        let start = std::time::Instant::now();
        let result = p.arun("https://entry.test/", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(start.elapsed() >= Duration::from_secs(1));
        assert_eq!(result.execution.unwrap().attempts.len(), 2);
    }

    #[tokio::test]
    async fn redirect_target_cooldown_does_not_affect_the_entry_origin() {
        struct Redirect(u16);
        #[async_trait]
        impl Fetcher for Redirect {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let (status, headers) = if req.url == "https://entry.test/redirect" {
                    (
                        302,
                        vec![("location".into(), "https://publisher.test/".into())],
                    )
                } else {
                    assert_eq!(req.url, "https://publisher.test/");
                    (self.0, vec![("retry-after".into(), "300".into())])
                };
                Ok(FetchedPage {
                    final_url: req.url.clone(),
                    url: req.url,
                    status,
                    headers,
                    ..Default::default()
                })
            }
        }
        for status in [429, 403] {
            let mut p = pipeline(200, "", vec![]);
            p.http = Arc::new(Redirect(status));
            let cfg = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                max_retries: 2,
                page_timeout_ms: 500,
                ..Default::default()
            };
            let result = p.arun("https://entry.test/redirect", &cfg).await;
            assert_eq!(result.status_code, Some(status));
            assert_eq!(result.execution.unwrap().attempts.len(), 2);
            assert!(p.host_pace.remaining("https://entry.test").is_zero());
            assert!(p.host_pace.remaining("https://publisher.test") > Duration::from_secs(290));
        }
    }

    #[tokio::test]
    async fn skipped_status_retry_preserves_the_response_when_wire_admission_declines() {
        struct WireAdmission(AtomicUsize);
        #[async_trait]
        impl Fetcher for WireAdmission {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.0.fetch_add(1, Ordering::Relaxed) > 0 {
                    return Err(origin_budget_deadline());
                }
                Ok(FetchedPage {
                    final_url: req.url.clone(),
                    url: req.url,
                    status: 429,
                    headers: vec![("retry-after".into(), "0".into())],
                    ..Default::default()
                })
            }
        }
        let mut p = pipeline(200, "", vec![]);
        let wire = Arc::new(WireAdmission(AtomicUsize::new(0)));
        p.http = wire.clone();
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            max_retries: 1,
            page_timeout_ms: 3000,
            ..Default::default()
        };
        let result = p.arun("https://publisher.test/", &cfg).await;
        assert_eq!(wire.0.load(Ordering::Relaxed), 2);
        assert_eq!(result.status_code, Some(429));
        assert_eq!(
            result.execution.unwrap().error_code.as_deref(),
            Some("http_status")
        );
    }

    #[test]
    fn shell_detection_checks_body_after_large_hydration_data() {
        let head = format!(
            "<html><head><script>{}</script></head><body>",
            "const x=1;".repeat(10_000)
        );
        assert!(looks_like_shell(
            format!("{head}<div id='root'></div><SCRIPT SRC='/app.js'></SCRIPT></body></html>")
                .as_bytes()
        ));
        assert!(!looks_like_shell(
            format!(
                "{head}<script src='/analytics.js'></script><article>{}</article></body></html>",
                "Readable article paragraph. ".repeat(100)
            )
            .as_bytes()
        ));
        assert!(!looks_like_shell(
            b"<html><body><p>Empty page without scripts</p></body></html>"
        ));
        assert!(!looks_like_shell(b"<html><body><script type='application/ld+json' src='/data.json'></script></body></html>"));
    }

    #[test]
    fn embedded_document_recovery_requires_a_main_same_origin_frame() {
        use crate::model::{BrowserUpgrade, html_browser_upgrade};

        let classify = |html: &str| {
            html_browser_upgrade(
                html.as_bytes(),
                None,
                &[],
                Some("https://example.com/index"),
            )
        };
        let frame = r#"<iframe title="Report" src="/report"></iframe>"#;
        let html = format!("<main><h1>Report</h1>{frame}</main>");
        assert!(matches!(
            classify(&html),
            Some(BrowserUpgrade::EmbeddedDocument)
        ));
        for html in [
            format!("<main><p>Existing visible article.</p>{frame}</main>"),
            format!("<main><aside>{frame}</aside></main>"),
            format!("<main hidden>{frame}</main>"),
            format!(r#"<head><base href="https://other.example/"></head><main>{frame}</main>"#),
            r#"<main><iframe title="Report" src="/index#self"></iframe></main>"#.into(),
            r#"<main><iframe title="Report" sandbox src="/report"></iframe></main>"#.into(),
            r#"<main><iframe title="Advertisement" src="/report"></iframe></main>"#.into(),
        ] {
            assert!(classify(&html).is_none(), "{html}");
        }
    }

    #[test]
    fn short_semantic_articles_are_not_shells_and_script_markup_is_not_body_text() {
        let paragraph = "This chapter introduces installation and the first program. It covers the supported operating systems, basic setup and how to run the compiler successfully.";
        for tag in ["main", "article", "div role='main'"] {
            let close = tag.split_whitespace().next().unwrap();
            let html = format!(
                "<html><head><script src='/navigation.js'></script></head><body><{tag}><p>{paragraph}</p></{close}></body></html>"
            );
            assert!(!looks_like_shell(html.as_bytes()), "{tag}");
        }
        let html = format!(
            "<html><head><script>const sample = '{}';</script></head><body><main>Loading…</main><script src='/app.js'></script></body></html>",
            "<article>fake text</article>".repeat(4000)
        );
        assert!(looks_like_shell(html.as_bytes()));
    }

    #[test]
    fn short_server_rendered_pages_with_headings_and_prose_do_not_need_a_browser() {
        let content = concat!(
            "<h1>Annual reporting and investor resources</h1>",
            "<a href='/annual-report.pdf'><report-card><div>",
            "The annual report covers company performance, significant changes to its operations, and a detailed review of the financial year for existing shareholders.",
            "</div></report-card></a><a href='/filings'><report-card><div>",
            "The regulatory filings include historical statements and supporting documentation for readers who need to verify the figures in the annual report.",
            "</div></report-card></a>"
        );
        for (body, needs_browser) in [
            (content.to_owned(), false),
            (format!("<nav>{content}</nav>"), true),
            (format!("{content}<div id='app'></div>"), true),
            (format!("<div aria-hidden='true'>{content}</div>"), true),
            (
                format!(
                    "<h1>Investor resources</h1>{}",
                    "<a href='/menu'><div>Historical data and archived resources</div></a>"
                        .repeat(7),
                ),
                true,
            ),
        ] {
            let html = format!("<html><body>{body}<script src='/app.js'></script></body></html>");
            assert_eq!(looks_like_shell(html.as_bytes()), needs_browser, "{body}");
        }
    }

    #[test]
    fn text_acquisition_does_not_force_browser_and_visual_requests_keep_media() {
        let mut cfg = CrawlerRunConfig::default();
        let browser = BrowserConfig::default();
        assert_eq!(cfg.effective_fetch_mode(), FetchMode::Auto);
        assert!(FetchRequest::from_run("https://example.com/", &cfg, &browser).text_mode);
        cfg.text_mode = Some(false);
        assert!(!FetchRequest::from_run("https://example.com/", &cfg, &browser).text_mode);
        cfg.text_mode = Some(true);
        cfg.screenshot = true;
        assert!(!FetchRequest::from_run("https://example.com/", &cfg, &browser).text_mode);
        cfg.screenshot = false;
        cfg.js_code.push("document.title".into());
        assert!(!FetchRequest::from_run("https://example.com/", &cfg, &browser).text_mode);
    }

    #[tokio::test]
    async fn large_shell_upgrades_once_in_both_worker_topologies() {
        let body = format!(
            "<html><head><script>{}</script></head><body><div id='root'></div><script src='/app.js'></script></body></html>",
            "const x=1;".repeat(10_000)
        );
        for local in [true, false] {
            let calls = std::sync::Arc::new(AtomicUsize::new(0));
            let mut p = pipeline(200, &body, vec![]);
            p.local_browser = local;
            p.browser = std::sync::Arc::new(CountingFetch {
                hits: calls.clone(),
                status: 200,
                body: article("rendered").into_bytes(),
            });
            let result = p.arun("https://example.com/", &Default::default()).await;
            assert_eq!(result.needs_browser, !local);
            assert_eq!(result.success, local);
            assert_eq!(calls.load(Ordering::SeqCst), usize::from(local));
            let report = result.execution.unwrap();
            assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
            assert_eq!(report.attempts.len(), if local { 2 } else { 1 });
        }
    }

    #[tokio::test]
    async fn local_browser_upgrade_uses_only_the_remaining_retry_allowance() {
        struct FlakyBrowser(AtomicUsize);
        #[async_trait]
        impl Fetcher for FlakyBrowser {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(request.recovery_scroll && request.recovery_wait_for_text);
                if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err(CrawlError::Transient(
                        "fixture browser connection reset".into(),
                    ));
                }
                FakeFetch {
                    status: 200,
                    body: article("recovered after transient browser failure").into_bytes(),
                    headers: vec![],
                }
                .fetch(request)
                .await
            }
        }
        for max_retries in [0, 1] {
            let mut p = pipeline(
                200,
                "<html><body><div id='root'></div><script src='/app.js'></script></body></html>",
                vec![],
            );
            let browser = Arc::new(FlakyBrowser(AtomicUsize::new(0)));
            p.browser = browser.clone();
            let cfg = CrawlerRunConfig {
                max_retries,
                ..Default::default()
            };
            let result = p.arun("https://publisher.test/", &cfg).await;
            assert_eq!(result.success, max_retries == 1, "{}", result.error_message);
            assert_eq!(browser.0.load(Ordering::Relaxed), 1 + max_retries as usize);
            let execution = result.execution.unwrap();
            assert_eq!(execution.retries_used, max_retries);
            assert_eq!(execution.attempts.len(), 2 + max_retries as usize);
        }
    }

    #[test]
    fn navigation_only_directory_without_an_app_root_stays_on_http() {
        let nav = "Documentation and reference section ".repeat(20);
        let directory =
            format!("<body><nav>{nav}</nav><script src='/analytics.js'></script></body>");
        assert!(!looks_like_shell(directory.as_bytes()));
        let app =
            format!("<body><nav>{nav}</nav><main id='app'></main><script>start()</script></body>");
        assert!(looks_like_shell(app.as_bytes()));
    }

    #[test]
    fn loading_mount_is_required_to_upgrade_a_text_heavy_page() {
        use crate::model::{BrowserUpgrade, html_browser_upgrade};
        let surrounding = "Directory and additional resources. ".repeat(20);
        let loader = r#"<img src="/images/ajax-loader.gif">"#;
        let pending = format!("<div id='details'> <!-- pending --> </div>{loader}");
        let cases = [
            (pending.clone(), true),
            (
                format!("<div id='details'>A rendered profile</div>{loader}"),
                false,
            ),
            (format!("<aside>{pending}</aside>"), false),
            (
                format!("<article><p>A rendered report</p></article>{pending}"),
                false,
            ),
        ];
        for (region, expected) in cases {
            let html = format!(
                "<body><div>{surrounding}</div>{region}<script src='/app.js'></script></body>"
            );
            assert_eq!(
                matches!(
                    html_browser_upgrade(html.as_bytes(), None, &[], None),
                    Some(BrowserUpgrade::LoadingContent)
                ),
                expected,
                "{region}",
            );
        }
    }

    #[test]
    fn selector_recovery_keeps_static_pages_and_checks_the_full_document() {
        use crate::model::html_browser_upgrade;

        let article = article("Static and complete content outside the requested CSS selector");
        assert!(html_browser_upgrade(article.as_bytes(), Some("#requested"), &[], None).is_none());
        let html = format!(
            "{article}<script>{}</script><p id='requested'>Selected content</p>",
            "x();".repeat(20_000)
        );
        assert!(html_browser_upgrade(html.as_bytes(), Some("#requested"), &[], None).is_none());
    }

    #[test]
    fn selector_recovery_waits_for_content_inside_existing_placeholders() {
        use crate::model::{BrowserUpgrade, html_browser_upgrade};

        let outside = article(&"Readable but outside the selector. ".repeat(40));
        let html = format!(
            "{outside}<section class='requested'><p hidden>Placeholder text</p><script>hydrate()</script></section><section class='requested'></section>"
        );
        assert!(matches!(
            html_browser_upgrade(html.as_bytes(), Some(".requested"), &[], None),
            Some(BrowserUpgrade::MissingContentSelector)
        ));
        let targets = vec!["#optional".into(), ".requested".into()];
        assert!(matches!(
            html_browser_upgrade(html.as_bytes(), None, &targets, None),
            Some(BrowserUpgrade::MissingTargetElements)
        ));
        assert!(html_browser_upgrade(outside.as_bytes(), None, &targets, None).is_none());
        for ready in ["<p>Ready</p>", "<img src='/cover.webp' alt='Cover'>"] {
            let html = format!(
                "{outside}<script>hydrate()</script><section class='requested'></section><section class='requested'>{ready}</section>"
            );
            assert!(html_browser_upgrade(html.as_bytes(), Some(".requested"), &[], None).is_none());
            assert!(html_browser_upgrade(html.as_bytes(), None, &targets, None).is_none());
        }
    }

    #[tokio::test]
    async fn browser_handoff_keeps_the_requested_content_selector() {
        struct Render;
        #[async_trait]
        impl Fetcher for Render {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert_eq!(req.recovery_content_selector.as_deref(), Some("#requested"));
                assert!(req.recovery_wait_for_text && req.recovery_scroll);
                FakeFetch {
                    status: 200,
                    body: article("The requested region rendered within the shared budget")
                        .into_bytes(),
                    headers: vec![],
                }
                .fetch(req)
                .await
            }
        }
        let mut p = pipeline(
            200,
            &format!(
                "<body><article>{}</article><script>mount()</script></body>",
                "Unrelated article. ".repeat(40)
            ),
            vec![("content-type".into(), "text/html".into())],
        );
        p.local_browser = false;
        p.browser = Arc::new(Render);
        let mut cfg = CrawlerRunConfig {
            css_selector: Some("#requested".into()),
            ..Default::default()
        };
        let url = "https://example.com/";
        let first = p.arun(url, &cfg).await;
        assert!(first.needs_browser);
        let execution = first.execution.unwrap();
        assert_eq!(
            execution.upgrade_reason.as_deref(),
            Some("missing_content_selector")
        );
        cfg.fetch_mode = FetchMode::Browser;
        cfg.execution = Some(Arc::new(ExecutionContext {
            report: Mutex::new(execution),
        }));
        let result = p.arun(url, &cfg).await;
        assert!(result.success, "{}", result.error_message);
        let execution = result.execution.unwrap();
        assert_eq!(execution.attempts.len(), 2);
        assert_eq!(execution.attempts[1].mode, "browser");
    }

    #[tokio::test]
    async fn browser_handoff_preserves_embedded_document_recovery() {
        struct Render;
        #[async_trait]
        impl Fetcher for Render {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(req.process_iframes && req.recovery_wait_for_text);
                FakeFetch {
                    status: 200,
                    body: br#"<html><body><main><div title="Report" data-oxcrawl-iframe="/report"><p>The requested publisher report is readable inside its embedded document.</p></div></main></body></html>"#.to_vec(),
                    headers: vec![],
                }
                .fetch(req)
                .await
            }
        }
        let mut p = pipeline(
            200,
            r#"<html><body><main><iframe title="Report" src="/report"></iframe></main></body></html>"#,
            vec![("content-type".into(), "text/html".into())],
        );
        p.local_browser = false;
        p.browser = Arc::new(Render);
        let url = "https://example.com/";
        let first = p.arun(url, &CrawlerRunConfig::default()).await;
        assert!(first.needs_browser);
        let execution = first.execution.unwrap();
        assert_eq!(
            execution.upgrade_reason.as_deref(),
            Some("embedded_document")
        );

        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Browser,
            execution: Some(Arc::new(ExecutionContext {
                report: Mutex::new(execution),
            })),
            ..Default::default()
        };
        let result = p.arun(url, &cfg).await;
        assert!(result.success, "{}", result.error_message);
        let execution = result.execution.unwrap();
        assert_eq!(execution.attempts.len(), 2);
        assert_eq!(execution.attempts[1].mode, "browser");
    }

    #[tokio::test]
    async fn non_html_or_restricted_content_never_hands_off() {
        for (status, kind, body) in [
            (
                200,
                "application/json",
                "{\"html\":\"<html><script src='/app.js'></script></html>\"}",
            ),
            (
                200,
                "application/pdf",
                "%PDF-<html><script src='/app.js'></script>",
            ),
            (
                403,
                "text/html",
                "<html><body>Access denied<script src='/app.js'></script></body></html>",
            ),
        ] {
            let mut p = pipeline(status, body, vec![("content-type".into(), kind.into())]);
            p.local_browser = false;
            let result = p.arun("https://example.com/", &Default::default()).await;
            assert!(!result.needs_browser, "{kind}");
            assert_eq!(result.execution.unwrap().attempts.len(), 1);
        }
    }

    #[tokio::test]
    async fn near_empty_is_not_retried() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = MapFetch {
            pages: vec![(
                "https://example.com/thin".into(),
                200,
                vec![],
                "hello".into(),
            )],
            seen: std::sync::Arc::new(Mutex::new(Vec::new())),
            hits: hits.clone(),
            fail_first: false,
            first_status: None,
        };
        let mut p = map_pipeline(fetch);
        p.browser = std::sync::Arc::new(FakeFetch {
            status: 200,
            body: b"hello".to_vec(),
            headers: Vec::new(),
        });
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            ..Default::default()
        };
        let result = p.arun("https://example.com/thin", &cfg).await;
        assert!(!result.success);
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn status_503_retries_once() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = MapFetch {
            pages: vec![(
                "https://example.com/busy".into(),
                200,
                vec![],
                article(
                    "back after the brief outage. This normal article contains enough substantive text to validate successful recovery without being classified as an empty response.",
                ),
            )],
            seen: std::sync::Arc::new(Mutex::new(Vec::new())),
            hits: hits.clone(),
            fail_first: false,
            first_status: Some(503),
        };
        let p = map_pipeline(fetch);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Disabled,
            max_retries: 1,
            ..Default::default()
        };
        let result = p.arun("https://example.com/busy", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.html.contains("back after the brief outage"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn stylesheet_hidden_notice_does_not_make_an_http_shell_readable() {
        let prose = "This section contains a browser compatibility notice and enough readable text to be mistaken for the primary content. ".repeat(6);
        let fixture = |display| {
            format!(
                "<html><head><style>#notice {{ display: {display} }}</style></head><body><div id=app></div><main id=notice><p>{prose}</p></main><script src=/app.js></script></body></html>"
            )
        };
        assert!(looks_like_shell(fixture("none").as_bytes()));
        assert!(!looks_like_shell(fixture("block").as_bytes()));
    }

    #[tokio::test]
    async fn browser_shell_without_extracted_content_is_not_successful() {
        struct EmptyProcess;
        impl PageProcessor for EmptyProcess {
            fn process(&self, _: &FetchedPage, _: &CrawlerRunConfig) -> ProcessedPage {
                ProcessedPage::default()
            }
        }

        let mut p = pipeline(
            200,
            "<html><body><div id='app'></div><script src='/app.js'></script></body></html>",
            vec![("content-type".into(), "text/html".into())],
        );
        p.process = std::sync::Arc::new(EmptyProcess);
        p.browser = std::sync::Arc::new(FakeFetch {
            status: 200,
            body: article("This test document has enough normal HTML to pass the structural block checks. It exercises a renderer that returns HTML but whose extraction produces no usable output.").into_bytes(),
            headers: vec![],
        });
        let result = p
            .arun("https://example.com/shell", &CrawlerRunConfig::default())
            .await;
        assert!(!result.success);
        assert_eq!(result.status_code, Some(200));
        assert_eq!(
            result.error_message,
            "browser rendering produced no usable content; HTTP 200; final URL https://example.com/shell"
        );
        let execution = result.execution.unwrap();
        assert_eq!(
            execution.upgrade_reason.as_deref(),
            Some("javascript_shell")
        );
        assert_eq!(execution.error_code.as_deref(), Some("content_rejected"));
    }

    #[tokio::test]
    async fn browser_recovery_does_not_retry_challenge() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut p = pipeline(
            200,
            "<html><body>Pardon Our Interruption ORIGINAL</body></html>",
            vec![],
        );
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: b"<html><body>Pardon Our Interruption</body></html>".to_vec(),
            hits: hits.clone(),
        });
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Auto,
            cache_mode: CacheMode::Disabled,
            ..Default::default()
        };
        let result = p.arun("https://example.com/challenge", &cfg).await;
        assert!(!result.success);
        assert!(result.html.is_empty());
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }
    #[tokio::test]
    async fn conditional_content_requests_are_rejected_without_reusing_body() {
        let mut p = pipeline(200, &article("original article"), vec![]);
        let mut cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        assert!(p.arun("https://example.com/page", &cfg).await.success);
        p.http = std::sync::Arc::new(FakeFetch {
            status: 304,
            body: vec![],
            headers: vec![],
        });
        cfg.check_cache_freshness = true;
        let rejected = p.arun("https://example.com/page", &cfg).await;
        assert!(!rejected.success);
        assert!(rejected.error_message.contains("check_cache_freshness"));
        cfg.check_cache_freshness = false;
        let second = p.arun("https://example.com/page", &cfg).await;
        assert!(!second.success);
        assert!(second.error_message.contains("304"));
        assert!(second.html.is_empty());
    }
    #[tokio::test]
    async fn legacy_cache_is_not_served_and_denied_cache_is_deleted() {
        let mut p = pipeline(200, &article("fresh article"), vec![]);
        let mut old = CrawlResult::failure("https://example.com/page", "");
        old.success = true;
        old.html = "old forbidden body".into();
        p.cache.store(&old).await;
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            ..Default::default()
        };
        let fresh = p.arun("https://example.com/page", &cfg).await;
        assert!(!fresh.html.contains("old forbidden body"));
        p.robots = std::sync::Arc::new(DenyRobots);
        assert!(!p.arun("https://example.com/page", &cfg).await.success);
        assert!(p.cache.lookup("https://example.com/page").await.is_none());
    }

    #[tokio::test]
    async fn every_mode_fetches_again_and_records_its_lane() {
        struct Changing(std::sync::Arc<AtomicUsize>);
        #[async_trait]
        impl Fetcher for Changing {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(
                    req.headers
                        .iter()
                        .any(|(name, value)| name.eq_ignore_ascii_case("cache-control")
                            && value.contains("no-cache"))
                );
                let number = self.0.fetch_add(1, Ordering::SeqCst);
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 200,
                    body: format!("<html><body><p>fresh response {number}</p></body></html>")
                        .into_bytes(),
                    ..Default::default()
                })
            }
        }
        for mode in [FetchMode::Http, FetchMode::Auto, FetchMode::Browser] {
            let calls = std::sync::Arc::new(AtomicUsize::new(0));
            let mut p = pipeline(200, "unused", vec![]);
            p.http = std::sync::Arc::new(Changing(calls.clone()));
            p.browser = std::sync::Arc::new(Changing(calls.clone()));
            let cfg = CrawlerRunConfig {
                fetch_mode: mode,
                ..Default::default()
            };
            let first = p.arun("https://example.com/fresh", &cfg).await;
            let second = p.arun("https://example.com/fresh", &cfg).await;
            assert!(
                first.success && second.success,
                "{} / {}",
                first.error_message,
                second.error_message
            );
            assert_ne!(first.html, second.html);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            let report = second.execution.unwrap();
            assert_eq!(report.attempts.len(), 1);
            assert_eq!(
                report.actual_mode.as_deref(),
                Some(if mode == FetchMode::Browser {
                    "browser"
                } else {
                    "http"
                })
            );
        }
    }

    #[test]
    fn conflicting_freshness_and_mode_options_are_rejected() {
        for mode in [
            CacheMode::Enabled,
            CacheMode::ReadOnly,
            CacheMode::WriteOnly,
        ] {
            assert!(
                CrawlerRunConfig {
                    cache_mode: mode,
                    ..Default::default()
                }
                .validate()
                .is_err()
            );
        }
        for cfg in [
            CrawlerRunConfig {
                max_age_ms: Some(1),
                ..Default::default()
            },
            CrawlerRunConfig {
                lockdown: true,
                ..Default::default()
            },
            CrawlerRunConfig {
                js_only: true,
                ..Default::default()
            },
            CrawlerRunConfig {
                check_cache_freshness: true,
                ..Default::default()
            },
            CrawlerRunConfig {
                headers: vec![("If-None-Match".into(), "old".into())],
                ..Default::default()
            },
            CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                screenshot: true,
                ..Default::default()
            },
        ] {
            assert!(cfg.validate().is_err());
        }
        let cfg = CrawlerRunConfig {
            screenshot: true,
            ..Default::default()
        };
        assert_eq!(cfg.effective_fetch_mode(), FetchMode::Browser);
        assert!(cfg.validate().is_ok());
    }

    #[tokio::test]
    async fn explicit_browser_capability_never_fetches_http_first() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = pipeline(500, "must not fetch", vec![]);
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: article("browser content").into_bytes(),
            hits: calls.clone(),
        });
        let result = p
            .arun(
                "https://example.com/",
                &CrawlerRunConfig {
                    screenshot: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(result.success, "{}", result.error_message);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.execution.unwrap().attempts[0].mode, "browser");
    }

    #[tokio::test]
    async fn failed_browser_upgrade_does_not_succeed_with_shell() {
        struct Broken;
        #[async_trait]
        impl Fetcher for Broken {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                Err(CrawlError::fetch("browser crashed"))
            }
        }
        let mut p = pipeline(
            200,
            "<html><body><div id='root'></div><script src='/app.js'></script></body></html>",
            vec![],
        );
        p.local_browser = true;
        p.browser = std::sync::Arc::new(Broken);
        let result = p.arun("https://example.com/", &Default::default()).await;
        assert!(!result.success);
        assert!(result.error_message.contains("browser upgrade failed"));
        let report = result.execution.unwrap();
        assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
        assert_eq!(report.attempts.len(), 2);
        assert_eq!(report.attempts[0].status, Some(200));
        assert!(
            report.attempts[1]
                .error
                .as_deref()
                .unwrap()
                .contains("browser crashed")
        );
    }

    #[tokio::test]
    async fn unavailable_extractor_is_a_stage_failure_with_page_preserved() {
        struct Broken;
        #[async_trait]
        impl Extractor for Broken {
            async fn extract(
                &self,
                _: &ProcessedPage,
                _: &str,
                _: &CrawlerRunConfig,
            ) -> Result<Option<serde_json::Value>, CrawlError> {
                Err(CrawlError::Other("provider unavailable".into()))
            }
        }
        let mut p = pipeline(200, &article("acquired content"), vec![]);
        p.extract = std::sync::Arc::new(Broken);
        let result = p.arun("https://example.com/", &Default::default()).await;
        assert!(!result.success);
        assert!(result.html.contains("acquired content"));
        let report = result.execution.unwrap();
        assert_eq!(report.error_stage.as_deref(), Some("extraction"));
        assert_eq!(report.acquisition, "succeeded");
    }

    #[tokio::test]
    async fn page_deadline_during_extraction_reports_the_active_stage() {
        struct Stalled;
        #[async_trait]
        impl Extractor for Stalled {
            async fn extract(
                &self,
                _: &ProcessedPage,
                _: &str,
                _: &CrawlerRunConfig,
            ) -> Result<Option<serde_json::Value>, CrawlError> {
                std::future::pending().await
            }
        }
        let mut pipeline = pipeline(200, &article("acquired content"), vec![]);
        pipeline.extract = std::sync::Arc::new(Stalled);
        let config = CrawlerRunConfig {
            page_timeout_ms: 800,
            ..Default::default()
        };
        let result = pipeline.arun("https://example.com/", &config).await;
        let document = PageDocument::from_result(&result, vec![]);
        assert!(!document.card.success);
        let failure = document.failure.unwrap();
        assert_eq!(failure.stage, "extraction");
        assert_eq!(failure.code, "extraction_deadline");
    }

    #[tokio::test]
    async fn network_deadline_reports_the_active_fetch_lane() {
        struct Stalled;
        #[async_trait]
        impl Fetcher for Stalled {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                std::future::pending().await
            }
        }

        let mut pipeline = pipeline(200, "unused", vec![]);
        pipeline.http = std::sync::Arc::new(Stalled);
        pipeline.browser = std::sync::Arc::new(Stalled);
        for (fetch_mode, expected) in [
            (FetchMode::Http, FailureCode::Deadline),
            (FetchMode::Browser, FailureCode::BrowserDeadline),
        ] {
            let config = CrawlerRunConfig {
                fetch_mode,
                page_timeout_ms: 50,
                ..Default::default()
            };
            let error = pipeline
                .fetch_network("https://example.com/page", &config, None)
                .await
                .unwrap_err();
            assert_eq!(error.failure_code(), expected);
            assert_eq!(error.retry_class(), RetryClass::Terminal);
        }
    }

    #[tokio::test]
    async fn network_preflight_reports_config_errors_before_screening_targets() {
        let pipeline = pipeline(200, "unused", vec![]);
        let url = "http://127.0.0.1/";
        let config = CrawlerRunConfig {
            public_only: true,
            ..Default::default()
        };
        let cases = [
            (
                CrawlerRunConfig {
                    page_timeout_ms: 0,
                    ..config.clone()
                },
                FailureCode::InvalidOptions,
                "page_timeout_ms",
            ),
            (
                CrawlerRunConfig {
                    host_rps: Some(f64::NAN),
                    ..config.clone()
                },
                FailureCode::InvalidOptions,
                "host_rps",
            ),
            (
                CrawlerRunConfig {
                    host_rps: Some(f64::MIN_POSITIVE),
                    ..config.clone()
                },
                FailureCode::InvalidOptions,
                "request interval",
            ),
            (
                CrawlerRunConfig {
                    check_robots_txt: false,
                    ..config.clone()
                },
                FailureCode::PolicyDenied,
                "check_robots_txt",
            ),
            (
                CrawlerRunConfig {
                    user_agent: Some("DifferentCrawler".into()),
                    ..config
                },
                FailureCode::PolicyDenied,
                "stable crawler identity",
            ),
        ];
        for (config, expected, message) in cases {
            let page = pipeline.arun(url, &config).await;
            assert_eq!(page.failure_code(), Some(expected));
            assert!(
                page.error_message.contains(message),
                "{}",
                page.error_message
            );
            let error = pipeline
                .fetch_network(url, &config, None)
                .await
                .unwrap_err();
            assert_eq!(error.failure_code(), expected);
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[tokio::test]
    async fn browser_handoff_preserves_attempt_history_and_original_mode() {
        let mut p = pipeline(
            200,
            "<html><body><div id='root'></div><script src='/app.js'></script></body></html>",
            vec![],
        );
        p.local_browser = false;
        let first = p.arun("https://example.com/", &Default::default()).await;
        assert!(first.needs_browser);
        let original = first.execution.unwrap();
        struct RecoveryFetch;
        #[async_trait]
        impl Fetcher for RecoveryFetch {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(matches!(request.wait_until, WaitUntil::DomContentLoaded));
                assert!(request.timeout <= std::time::Duration::from_secs(58));
                FakeFetch {
                    status: 200,
                    body: article("rendered body").into_bytes(),
                    headers: vec![],
                }
                .fetch(request)
                .await
            }
        }
        p.browser = std::sync::Arc::new(RecoveryFetch);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Browser,
            page_timeout_ms: 60_000,
            execution: Some(std::sync::Arc::new(ExecutionContext {
                report: Mutex::new(original.clone()),
            })),
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        let report = result.execution.unwrap();
        assert_eq!(report.started_at_ms, original.started_at_ms);
        assert_eq!(report.requested_mode, "auto");
        assert_eq!(report.actual_mode.as_deref(), Some("browser"));
        assert_eq!(report.attempts.len(), 2);
    }

    #[tokio::test]
    async fn browser_handoff_shares_the_retry_allowance() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = pipeline(200, "unused", vec![]);
        p.browser = std::sync::Arc::new(ErrorFetch {
            calls: calls.clone(),
            error: || CrawlError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        });
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Browser,
            max_retries: 1,
            execution: Some(std::sync::Arc::new(ExecutionContext {
                report: Mutex::new(ExecutionReport {
                    requested_mode: "auto".into(),
                    retries_used: 1,
                    ..Default::default()
                }),
            })),
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(!result.success);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.execution.unwrap().retries_used, 1);
    }

    #[tokio::test]
    async fn expired_handoff_does_not_start_another_request() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let mut p = pipeline(200, "unused", vec![]);
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: article("unused").into_bytes(),
            hits: calls.clone(),
        });
        let report = ExecutionReport {
            requested_mode: "auto".into(),
            started_at_ms: 1,
            ..Default::default()
        };
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Browser,
            execution: Some(std::sync::Arc::new(ExecutionContext {
                report: Mutex::new(report),
            })),
            ..Default::default()
        };
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(!result.success);
        assert!(result.error_message.contains("deadline expired"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    #[test]
    fn deserialized_defaults_preserve_exact_hosts_and_query_identity() {
        let deep: DeepCrawlConfig = serde_json::from_str("{}").unwrap();
        assert!(!deep.allow_subdomains && !deep.deduplicate_similar && !deep.ignore_query);
        let cfg: CrawlerRunConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.cache_mode, CacheMode::Disabled);
        assert_eq!(cfg.fetch_mode, FetchMode::Auto);
    }
}

pub mod credit_billing;
pub mod publisher_billing;
pub mod web_bot_auth;

mod origin_budget;
pub use origin_budget::{
    OriginBudgetState, OriginLimiter, ProbeBudget, SharedOriginBudget, origin_budget_deadline,
    page_probe_for_origin, with_page_probe,
};
