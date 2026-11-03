//! Types and the single-page pipeline shared by every Crawl4rs engine.
//!
//! `arun` is cache, robots, politeness, fetch, HTML processing, extraction, cache write.
//! The HTTP data plane and the browser pool implement [`Fetcher`] and stay outside this crate.

mod config;
mod error;
mod model;
mod pipeline;
mod traits;

pub use config::*;
pub use error::CrawlError;
pub use model::*;
pub use pipeline::header_fingerprint;
pub use traits::*;

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Mutex;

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
        async fn lookup(&self, url: &str) -> Option<CachedPage> {
            let guard = self.inner.lock().unwrap();
            guard.iter().find(|r| r.url == url).map(|r| CachedPage {
                etag: r.etag.clone(),
                last_modified: r.last_modified.clone(),
                head_fingerprint: r.head_fingerprint,
                result: r.clone(),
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

    fn pipeline(status: u16, body: &str, headers: Vec<(String, String)>) -> Pipeline {
        Pipeline {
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
        }
    }

    #[test]
    fn redirect_and_block_helpers() {
        let headers = vec![("Location".into(), "/next".into())];
        let loc = redirect_location(302, &headers, "https://example.com/a").unwrap();
        assert_eq!(loc, "https://example.com/next");
        assert!(block_reason(403, b"").is_some());
        assert!(block_reason(200, b"hello").is_some());
        assert!(looks_like_shell(b"<script></script><script></script><script></script>"));
    }

    fn article(extra: &str) -> String {
        format!("<html><body><p>{extra} {}</p></body></html>", "word ".repeat(2_500))
    }

    #[test]
    fn real_pages_stay_successful() {
        let long = article("the page mentions captcha and Just a moment");
        assert!(long.len() > 10_000);
        assert!(block_reason(200, long.as_bytes()).is_none());
        let short = b"<html><body><p>Hello there.</p><div class=\"g-recaptcha\"></div></body></html>";
        assert!(block_reason(200, short).is_none());
        let forbidden = article("the article itself");
        assert!(block_reason(403, forbidden.as_bytes()).is_none());
        assert!(block_reason(403, b"{\"ok\":false}").is_none());
        let missing = b"<html><body><p>That page was not found here.</p></body></html>";
        assert!(block_reason(404, missing).is_none());
    }

    #[test]
    fn empty_and_challenge_pages_fail() {
        assert_eq!(block_reason(429, article("still limited").as_bytes()), Some("HTTP 429 Too Many Requests"));
        assert_eq!(block_reason(200, b""), Some("Near-empty content"));
        assert_eq!(block_reason(403, b""), Some("Near-empty content"));
        let challenge = b"<html><body><p>Pardon Our Interruption</p></body></html>";
        assert_eq!(
            block_reason(200, challenge),
            Some("Akamai challenge (Pardon Our Interruption)")
        );
        let form = b"<form id=\"challenge-form\"><input name=\"__cf_chl_f_tk=\" value=\"1\"></form>";
        assert!(block_reason(200, form).unwrap().contains("Cloudflare"));
        let blocked = b"<html><head><title>Attention Required! | Cloudflare</title></head><body><h1>Sorry, you have been blocked</h1><p>You are unable to access this website from a datacenter address.</p><span class=\"cf-error-code\">1010</span></body></html>";
        assert!(block_reason(403, blocked).unwrap().contains("Cloudflare"));
    }

    #[tokio::test]
    async fn single_page_pipeline_writes_cache() {
        let p = pipeline(200, "<html><head></head><body><p>Hi</p></body></html>", vec![]);
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        let result = p.arun("https://example.com/", &cfg).await;
        assert!(result.success);
        assert!(result.markdown.raw.contains("Hi"));
        let again = p.arun("https://example.com/", &cfg).await;
        assert_eq!(again.cache_status, CacheStatus::Hit);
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
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.check_robots_txt = true;
        let result = p.arun("https://example.com/secret", &cfg).await;
        assert!(!result.success);
        assert_eq!(result.status_code, Some(403));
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
    async fn http_challenge_is_rendered_once() {
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut p = pipeline(200, "<html><body>Pardon Our Interruption</body></html>", vec![]);
        p.browser = std::sync::Arc::new(CountingFetch {
            status: 200,
            body: article("rendered article").into_bytes(),
            hits: hits.clone(),
        });
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Disabled;
        let result = p.arun("https://example.com/blocked", &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.html.contains("rendered article"));
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn article_status_codes_succeed() {
        for status in [200u16, 403, 404] {
            let p = pipeline(status, &article("captcha appears in the essay"), vec![]);
            let mut cfg = CrawlerRunConfig::default();
            cfg.fetch_mode = FetchMode::Http;
            cfg.cache_mode = CacheMode::Disabled;
            let result = p.arun("https://example.com/page", &cfg).await;
            assert!(result.success, "status {status}: {}", result.error_message);
        }
        let empty = pipeline(200, "", vec![]);
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Disabled;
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
        assert_eq!(CrawlerRunConfig::default().word_count_threshold, 200);
        let (cited, refs) = cite_markdown("[Ada](https://example.com/a)");
        assert!(cited.contains("Ada[1]"));
        assert!(refs.contains("https://example.com/a"));
    }

    #[tokio::test]
    async fn raw_url_skips_the_network() {
        let p = pipeline(200, "unused", vec![]);
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Disabled;
        cfg.word_count_threshold = 0;
        let html = "<html><body><h1>Inline</h1><p>from raw</p></body></html>";
        let result = p.arun(&format!("raw://{html}"), &cfg).await;
        assert!(result.success, "{}", result.error_message);
        assert!(result.markdown.raw.contains("Inline"));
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
}
