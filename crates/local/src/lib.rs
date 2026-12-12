//! Local page fetch for `oxcrawl-local`.
//!
//! Linux `fetch` reuses one resident crawler. That crawler uses io_uring, and
//! falls back to compio's polling driver when the ring cannot start. macOS and
//! Windows fetch in the calling process. Neither path opens TiKV, S3, or the
//! public Gateway, and neither returns billing fields. Local fetches are unsigned and are not
//! rate limited. One call can fetch many pages at once.

mod app;
#[cfg(target_os = "linux")]
mod bridge;
#[cfg(target_os = "linux")]
mod http;
mod mcp;
#[cfg(target_os = "linux")]
mod polling;
#[cfg(any(test, not(target_os = "linux")))]
mod portable;
#[cfg(any(test, not(target_os = "linux")))]
mod portable_http;
mod render;
#[cfg(target_os = "linux")]
mod resident;

use std::net::SocketAddr;

#[cfg(target_os = "linux")]
use std::sync::Arc;

#[cfg(target_os = "linux")]
use oxcrawl::{CacheMode, Crawler, CrawlerRunConfig, FailureCode, FetchMode, Options};

#[cfg(target_os = "linux")]
pub use http::serve_mcp_http;
pub use mcp::{LocalMcp, serve_stdio};
#[cfg(not(target_os = "linux"))]
pub use portable_http::serve_mcp_http;
#[cfg(target_os = "linux")]
pub use resident::{
    ResidentStatus, fetch_resident, fetch_resident_many, resident_status, serve_resident,
    stop_resident,
};

/// Pages one local process may fetch at the same time.
pub const LOCAL_IN_FLIGHT: usize = 256;

/// URLs accepted in one local batch. Further URLs wait inside that batch.
pub const MAX_LOCAL_URLS: usize = 1024;

/// Markdown result for one local fetch. The shape has no tenant or billing fields.
#[derive(
    Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
pub struct LocalPage {
    pub url: String,
    pub final_url: String,
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    pub markdown: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_stage: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// How a local fetch reads the page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalFetchMode {
    Http,
    Browser,
}

/// Inputs for one local page fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageQuery {
    pub url: String,
    pub fetch_mode: LocalFetchMode,
    pub page_timeout_ms: u64,
}

impl LocalPage {
    fn failed(url: &str, code: &str, stage: &str, message: impl Into<String>) -> Self {
        Self {
            url: url.to_owned(),
            final_url: url.to_owned(),
            success: false,
            status_code: None,
            markdown: String::new(),
            failure_code: Some(code.to_owned()),
            failure_stage: Some(stage.to_owned()),
            message: message.into(),
        }
    }
}

/// Rejects an empty batch and a batch above [`MAX_LOCAL_URLS`].
pub fn batch_size(len: usize) -> Result<(), String> {
    if len == 0 {
        Err("urls must not be empty".into())
    } else if len > MAX_LOCAL_URLS {
        Err(format!("at most {MAX_LOCAL_URLS} urls"))
    } else {
        Ok(())
    }
}

/// `http` or `browser`. Other modes are rejected so a local call cannot select Auto.
pub fn parse_fetch_mode(value: &str) -> Result<LocalFetchMode, String> {
    match value {
        "http" => Ok(LocalFetchMode::Http),
        "browser" => Ok(LocalFetchMode::Browser),
        _ => Err("fetch_mode must be http or browser".into()),
    }
}

/// Default timeout is 30 seconds. Callers may set 1_000..=90_000.
pub fn page_timeout_ms(value: Option<u64>) -> Result<u64, String> {
    match value {
        None => Ok(30_000),
        Some(timeout) if (1_000..=90_000).contains(&timeout) => Ok(timeout),
        Some(_) => Err("page_timeout_ms must be between 1000 and 90000".into()),
    }
}

/// Accepts an http or https URL.
pub fn require_http_url(url: &str) -> Result<(), String> {
    let parsed = url::Url::parse(url).map_err(|_| "url must be an http or https URL".to_owned())?;
    if parsed.scheme() == "http" || parsed.scheme() == "https" {
        Ok(())
    } else {
        Err("url must be an http or https URL".into())
    }
}

/// A non-loopback listen address requires a nonempty local token.
///
/// A loopback address may omit the token. When a token is present it is
/// required on every HTTP request, including loopback.
pub fn listen_secret(addr: SocketAddr, token: Option<&str>) -> Result<Option<String>, String> {
    let token = token
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    if !addr.ip().is_loopback() && token.is_none() {
        return Err(
            "a non-loopback --listen address requires --token or OXCRAWL_LOCAL_TOKEN".into(),
        );
    }
    Ok(token)
}

/// Compare two tokens without returning early on the first differing byte.
pub fn tokens_match(expected: &str, provided: &str) -> bool {
    let expected = expected.as_bytes();
    let provided = provided.as_bytes();
    let mut mismatch = expected.len() ^ provided.len();
    for (index, byte) in expected.iter().enumerate() {
        let other = provided.get(index).copied().unwrap_or(0);
        mismatch |= usize::from(*byte ^ other);
    }
    if provided.len() > expected.len() {
        for byte in &provided[expected.len()..] {
            mismatch |= usize::from(*byte);
        }
    }
    mismatch == 0
}

/// Which local backend is serving pages.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalBackend {
    IoUring,
    Polling,
}

/// Fetch engine. Linux holds the in-process crawler, or the polling fetcher
/// when io_uring cannot start. Other operating systems use the portable fetcher.
#[derive(Clone)]
pub struct LocalEngine {
    #[cfg(target_os = "linux")]
    backend: LocalBackend,
    #[cfg(target_os = "linux")]
    crawler: Option<Arc<Crawler>>,
    #[cfg(target_os = "linux")]
    browser_ready: bool,
    #[cfg(target_os = "linux")]
    polling: Option<polling::PollingJobs>,
}

#[cfg(target_os = "linux")]
impl LocalEngine {
    pub(crate) fn is_polling(&self) -> bool {
        self.backend == LocalBackend::Polling
    }

    pub(crate) fn backend_name(&self) -> &'static str {
        match self.backend {
            LocalBackend::IoUring => "io_uring",
            LocalBackend::Polling => "polling",
        }
    }
}

/// Starts the local engine. On Linux, Redis is left unused unless the caller
/// already configured `OXCRAWL_ROBOTS_REDIS_URL` or `OXCRAWL_REDIS_URL`.
pub async fn bootstrap() -> std::io::Result<LocalEngine> {
    #[cfg(target_os = "linux")]
    {
        match io_choice()? {
            IoChoice::Polling => {
                eprintln!("oxcrawl-local io: polling");
                Ok(polling_engine())
            }
            IoChoice::RequireRing => start_uring_engine().await,
            IoChoice::PreferRing => match oxcrawl_fetch_uring::ring_available() {
                Ok(()) => match start_uring_engine().await {
                    Ok(engine) => Ok(engine),
                    Err(error) => {
                        eprintln!(
                            "oxcrawl-local io_uring unavailable ({error}); using the polling driver"
                        );
                        Ok(polling_engine())
                    }
                },
                Err(error) => {
                    eprintln!(
                        "oxcrawl-local io_uring unavailable ({error}); using the polling driver"
                    );
                    Ok(polling_engine())
                }
            },
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(LocalEngine {})
    }
}

#[cfg(target_os = "linux")]
enum IoChoice {
    PreferRing,
    RequireRing,
    Polling,
}

/// Backend a new local process would use. A running resident reports its own.
#[cfg(target_os = "linux")]
pub(crate) fn local_io_label() -> std::io::Result<&'static str> {
    match io_choice()? {
        IoChoice::Polling => Ok("polling"),
        IoChoice::RequireRing => Ok("io_uring"),
        IoChoice::PreferRing => {
            if oxcrawl_fetch_uring::ring_available().is_ok() {
                Ok("io_uring")
            } else {
                Ok("polling")
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn io_choice() -> std::io::Result<IoChoice> {
    match std::env::var("OXCRAWL_LOCAL_IO") {
        Ok(value) if value == "polling" => Ok(IoChoice::Polling),
        Ok(value) if value == "io_uring" => Ok(IoChoice::RequireRing),
        Err(std::env::VarError::NotPresent) => Ok(IoChoice::PreferRing),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "OXCRAWL_LOCAL_IO must be io_uring or polling",
        )),
    }
}

#[cfg(target_os = "linux")]
fn polling_engine() -> LocalEngine {
    LocalEngine {
        backend: LocalBackend::Polling,
        crawler: None,
        browser_ready: false,
        polling: Some(polling::start_jobs()),
    }
}

#[cfg(target_os = "linux")]
async fn start_uring_engine() -> std::io::Result<LocalEngine> {
    let chromium = oxcrawl_fetch_uring::find_chromium_on_path()
        .ok()
        .flatten()
        .is_some();
    match start_crawler(chromium).await {
        Ok(crawler) => finish_uring(crawler, chromium),
        Err(error) if chromium => {
            tracing::warn!(%error, "Chromium startup probe failed; HTTP fetch remains available");
            let crawler = start_crawler(false).await?;
            finish_uring(crawler, false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn finish_uring(crawler: Crawler, browser_ready: bool) -> std::io::Result<LocalEngine> {
    install_local_pace(&crawler)?;
    eprintln!("oxcrawl-local io: io_uring");
    Ok(LocalEngine {
        backend: LocalBackend::IoUring,
        crawler: Some(Arc::new(crawler)),
        browser_ready,
        polling: None,
    })
}

#[cfg(target_os = "linux")]
fn start_crawler(browser: bool) -> impl std::future::Future<Output = std::io::Result<Crawler>> {
    Crawler::bootstrap_async_without_robots(Options {
        local_browser: browser,
        require_request_signing: false,
        sign_requests: false,
        unpaced: true,
        max_in_flight: LOCAL_IN_FLIGHT,
        ..Options::default()
    })
}

/// The shared crawler reserves a one-second origin slot when no regional
/// budget is installed. A local fetch is one page for the person at this
/// machine, so later fetches of the same site should not wait out that slot.
#[cfg(target_os = "linux")]
fn install_local_pace(crawler: &Crawler) -> std::io::Result<()> {
    crawler
        .pipeline()
        .host_pace
        .set_regional_limiter(Arc::new(LocalOriginPace))
        .map_err(std::io::Error::other)
}

#[cfg(target_os = "linux")]
struct LocalOriginPace;

#[cfg(target_os = "linux")]
#[async_trait::async_trait]
impl oxcrawl::OriginLimiter for LocalOriginPace {
    async fn defer(
        &self,
        _origin: &str,
        _duration: std::time::Duration,
        _lease: Option<oxcrawl::request_signing::SigningLease>,
    ) -> Result<(), oxcrawl::CrawlError> {
        Ok(())
    }

    async fn acquire(
        &self,
        _origin: &str,
        _min_spacing: std::time::Duration,
        _lease: Option<oxcrawl::request_signing::SigningLease>,
    ) -> Result<(), oxcrawl::CrawlError> {
        Ok(())
    }
}

/// Fetches one page. Linux uses the io_uring crawler. Other systems use the
/// portable fetcher.
pub async fn fetch_page(engine: &LocalEngine, query: PageQuery) -> LocalPage {
    if let Err(error) = require_http_url(&query.url) {
        return LocalPage::failed(&query.url, "invalid_url", "validation", error);
    }
    #[cfg(target_os = "linux")]
    {
        linux_fetch(engine, query).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = engine;
        portable::fetch(&query)
    }
}

/// Fetches many pages at once. Linux schedules them on the shared crawler.
/// Other systems use a bounded set of portable fetch threads.
///
/// An invalid URL becomes that input's failure and does not cancel the rest.
/// The result order matches the input order.
pub async fn fetch_pages(engine: &LocalEngine, queries: Vec<PageQuery>) -> Vec<LocalPage> {
    if let Err(error) = batch_size(queries.len()) {
        let url = queries
            .first()
            .map(|query| query.url.as_str())
            .unwrap_or("");
        return vec![LocalPage::failed(
            url,
            "invalid_options",
            "validation",
            error,
        )];
    }
    #[cfg(target_os = "linux")]
    {
        linux_fetch_many(engine, queries).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = engine;
        portable::fetch_many(&queries)
    }
}

#[cfg(target_os = "linux")]
async fn linux_fetch(engine: &LocalEngine, query: PageQuery) -> LocalPage {
    if let Some(jobs) = &engine.polling {
        return jobs.one(query).await;
    }
    if query.fetch_mode == LocalFetchMode::Browser && !engine.browser_ready {
        return LocalPage::failed(
            &query.url,
            "browser_unavailable",
            "browser",
            "Chromium is not available for fetch_mode=browser",
        );
    }
    let mut config = CrawlerRunConfig {
        cache_mode: CacheMode::Disabled,
        check_robots_txt: true,
        fetch_mode: match query.fetch_mode {
            LocalFetchMode::Http => FetchMode::Http,
            LocalFetchMode::Browser => FetchMode::Browser,
        },
        page_timeout_ms: query.page_timeout_ms,
        ..CrawlerRunConfig::default()
    };
    config.billing = None;
    let url = query.url.clone();
    let result = engine
        .crawler
        .as_ref()
        .expect("io_uring crawler")
        .arun(&url, config)
        .await
        .into_iter()
        .next()
        .unwrap_or_else(|| {
            oxcrawl::CrawlResult::failure_with_code(&url, FailureCode::NoPage, "no page")
        });
    page_from_result(url, result)
}

#[cfg(target_os = "linux")]
async fn linux_fetch_many(engine: &LocalEngine, queries: Vec<PageQuery>) -> Vec<LocalPage> {
    if let Some(jobs) = &engine.polling {
        return jobs.many(queries).await;
    }
    let mut slots = Vec::with_capacity(queries.len());
    let mut runnable = Vec::new();
    for (index, query) in queries.into_iter().enumerate() {
        if let Some(page) = reject_query(engine, &query) {
            slots.push(Some(page));
            continue;
        }
        slots.push(None);
        runnable.push((index, query));
    }
    if runnable.is_empty() {
        return slots.into_iter().flatten().collect();
    }
    let mut config = CrawlerRunConfig {
        cache_mode: CacheMode::Disabled,
        check_robots_txt: true,
        fetch_mode: match runnable[0].1.fetch_mode {
            LocalFetchMode::Http => FetchMode::Http,
            LocalFetchMode::Browser => FetchMode::Browser,
        },
        page_timeout_ms: runnable[0].1.page_timeout_ms,
        semaphore_count: LOCAL_IN_FLIGHT,
        ..CrawlerRunConfig::default()
    };
    config.billing = None;
    let urls: Vec<String> = runnable
        .iter()
        .map(|(_, query)| query.url.clone())
        .collect();
    let results = engine
        .crawler
        .as_ref()
        .expect("io_uring crawler")
        .arun_many(&urls, config)
        .await;
    for ((index, query), result) in runnable.into_iter().zip(results) {
        slots[index] = Some(page_from_result(query.url, result));
    }
    slots
        .into_iter()
        .map(|slot| {
            slot.unwrap_or_else(|| LocalPage::failed("", "fetch_failed", "acquisition", "no page"))
        })
        .collect()
}

#[cfg(target_os = "linux")]
fn reject_query(engine: &LocalEngine, query: &PageQuery) -> Option<LocalPage> {
    if let Err(error) = require_http_url(&query.url) {
        return Some(LocalPage::failed(
            &query.url,
            "invalid_url",
            "validation",
            error,
        ));
    }
    if query.fetch_mode == LocalFetchMode::Browser && !engine.browser_ready {
        return Some(LocalPage::failed(
            &query.url,
            "browser_unavailable",
            "browser",
            "Chromium is not available for fetch_mode=browser",
        ));
    }
    None
}

#[cfg(target_os = "linux")]
fn page_from_result(url: String, result: oxcrawl::CrawlResult) -> LocalPage {
    let code = result.failure_code();
    LocalPage {
        url,
        final_url: result.final_url,
        success: result.success,
        status_code: result.status_code,
        markdown: result.markdown.raw,
        failure_code: code.map(|code| code.as_str().to_owned()).or_else(|| {
            (!result.success).then(|| {
                result
                    .execution
                    .as_ref()
                    .and_then(|report| report.error_code.clone())
                    .unwrap_or_else(|| "fetch_failed".into())
            })
        }),
        failure_stage: code.map(|code| code.stage().to_owned()).or_else(|| {
            (!result.success).then(|| {
                result
                    .execution
                    .as_ref()
                    .and_then(|report| report.error_stage.clone())
                    .unwrap_or_else(|| "acquisition".into())
            })
        }),
        message: if result.success {
            String::new()
        } else {
            result.error_message
        },
    }
}

/// Runs `fetch_page` for an MCP handler.
///
/// On Linux, MCP handlers run on the Tokio island and the crawl is scheduled
/// back onto the runtime bound by [`oxcrawl_async::orchestrator::bind`].
pub async fn fetch_page_bridged(engine: LocalEngine, query: PageQuery) -> LocalPage {
    #[cfg(target_os = "linux")]
    {
        let url = query.url.clone();
        let joined = oxcrawl_async::spawn(async move { fetch_page(&engine, query).await }).await;
        match joined {
            Ok(page) => page,
            Err(error) => LocalPage::failed(&url, "fetch_failed", "acquisition", error.to_string()),
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        fetch_page(&engine, query).await
    }
}

/// Runs [`fetch_pages`] for an MCP handler.
///
/// On Linux, MCP handlers run on the Tokio island and the crawl is scheduled
/// back onto the runtime bound by [`oxcrawl_async::orchestrator::bind`].
pub async fn fetch_pages_bridged(engine: LocalEngine, queries: Vec<PageQuery>) -> Vec<LocalPage> {
    #[cfg(target_os = "linux")]
    {
        let label = queries
            .first()
            .map(|query| query.url.clone())
            .unwrap_or_default();
        let joined = oxcrawl_async::spawn(async move { fetch_pages(&engine, queries).await }).await;
        match joined {
            Ok(pages) => pages,
            Err(error) => vec![LocalPage::failed(
                &label,
                "fetch_failed",
                "acquisition",
                error.to_string(),
            )],
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        fetch_pages(&engine, queries).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

    #[test]
    fn fetch_mode_and_timeout_stay_in_the_local_bounds() {
        assert_eq!(parse_fetch_mode("http").unwrap(), LocalFetchMode::Http);
        assert_eq!(
            parse_fetch_mode("browser").unwrap(),
            LocalFetchMode::Browser
        );
        assert!(parse_fetch_mode("auto").is_err());
        assert_eq!(page_timeout_ms(None).unwrap(), 30_000);
        assert_eq!(page_timeout_ms(Some(1_000)).unwrap(), 1_000);
        assert!(page_timeout_ms(Some(999)).is_err());
        assert!(page_timeout_ms(Some(90_001)).is_err());
    }

    #[test]
    fn urls_are_http_or_https() {
        assert!(require_http_url("https://example.com/a").is_ok());
        assert!(require_http_url("http://127.0.0.1/").is_ok());
        assert!(require_http_url("file:///tmp/a").is_err());
        assert!(require_http_url("not a url").is_err());
    }

    #[test]
    fn non_loopback_listen_requires_a_token() {
        let public = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8765));
        assert!(listen_secret(public, None).is_err());
        assert!(listen_secret(public, Some("  ")).is_err());
        assert_eq!(
            listen_secret(public, Some("local-secret"))
                .unwrap()
                .as_deref(),
            Some("local-secret")
        );
        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 8765));
        assert_eq!(listen_secret(loopback, None).unwrap(), None);
        let v6 = SocketAddr::from((Ipv6Addr::LOCALHOST, 8765));
        assert!(listen_secret(v6, None).is_ok());
    }

    #[test]
    fn batch_size_rejects_empty_and_oversized_lists() {
        assert!(batch_size(0).is_err());
        assert!(batch_size(1).is_ok());
        assert!(batch_size(MAX_LOCAL_URLS).is_ok());
        assert!(batch_size(MAX_LOCAL_URLS + 1).is_err());
    }

    #[test]
    fn token_compare_checks_the_whole_value() {
        assert!(tokens_match("secret", "secret"));
        assert!(!tokens_match("secret", "secreT"));
        assert!(!tokens_match("secret", "secret-extra"));
        assert!(!tokens_match("secret", "sec"));
        assert!(!tokens_match("", "secret"));
    }

    #[test]
    fn serialized_page_has_no_billing_fields() {
        let page = LocalPage {
            url: "https://example.com".into(),
            final_url: "https://example.com/".into(),
            success: true,
            status_code: Some(200),
            markdown: "# Hello".into(),
            failure_code: None,
            failure_stage: None,
            message: String::new(),
        };
        let encoded = serde_json::to_string(&page).unwrap();
        assert!(encoded.contains("\"markdown\":\"# Hello\""));
        assert!(!encoded.contains("billing"));
        assert!(!encoded.contains("tenant"));
        assert!(!encoded.contains("reservation"));
        assert!(!encoded.contains("message"));
        let decoded: LocalPage = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, page);
    }
}
