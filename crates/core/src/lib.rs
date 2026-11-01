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
        }
    }

    #[test]
    fn redirect_and_block_helpers() {
        let headers = vec![("Location".into(), "/next".into())];
        let loc = redirect_location(302, &headers, "https://example.com/a").unwrap();
        assert_eq!(loc, "https://example.com/next");
        assert!(block_reason(403, b"").is_some());
        assert!(block_reason(200, b"hello").is_none());
        assert!(looks_like_shell(b"<script></script><script></script><script></script>"));
    }

    #[tokio::test]
    async fn single_page_pipeline_writes_cache() {
        let p = pipeline(200, "<html><head></head><body>Hi</body></html>", vec![]);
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
