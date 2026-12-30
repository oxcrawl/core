//! Local page fetch for `oxcrawl-local`.
//!
//! Every platform fetches through compio. Linux uses compio's io_uring driver
//! when the kernel allows it, and compio's polling driver otherwise. macOS uses
//! kqueue and Windows uses IOCP. Unix `fetch` reuses one resident process.
//! This crate does not open TiKV, S3, or the Gateway. It does not sign
//! requests, apply a per-host rate, or fetch robots.txt.

mod app;
mod bridge;
mod browser;
mod crawl;
mod driver;
mod history;
mod http;
mod logging;
mod mcp;
mod policy;
mod polling;
mod render;
#[cfg(unix)]
mod resident;
mod stats;
mod timing;
mod web;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

pub use browser::{
    browser_available, requirement_message as browser_requirement, shutdown_shared_browser,
    status_line as browser_status,
};
pub use crawl::{
    CrawlFetchMode, CrawlFinished, CrawlPageEvent, CrawlQuery, CrawlSiteResult, crawl_collect,
    crawl_collect_with_events, crawl_limits, parse_crawl_fetch_mode, trim_crawl_markdown,
};
pub use driver::label as driver_label;
pub use history::{
    CrawlTraceDetail, MAX_RECENT_TRACES, PageTraceSummary, TraceHistory, TraceRecord,
};
pub use http::{serve_mcp_http, serve_metrics_http};
pub use logging::{LogFormat, init_logging, parse_log_format, resolve_log_format};
pub use mcp::{LocalMcp, serve_stdio};
pub use policy::{LocalPolicy, Overrides};
pub use polling::{clear_caches, visible_text};
#[cfg(unix)]
pub use resident::{
    ResidentStatus, crawl_resident, fetch_resident, fetch_resident_many, resident_stats,
    resident_status, serve_resident, stop_resident,
};
pub use stats::{
    FETCH_DURATION_BUCKETS_MS, HistogramSnapshot, HttpRoute, LocalStats, MAX_HTTP_CONNECTIONS,
    McpTool, PERSIST_FLUSH_INTERVAL, PersistedCounters, PersistedHistogram, STATS_FILE_NAME,
    StatsSnapshot, read_persisted_counters, resolve_data_dir,
};
pub use timing::{CrawlTimingSummary, HttpHopTiming, PageTiming, ProgressEvent, ProgressTx};

/// Pages one local process may fetch at the same time.
pub const LOCAL_IN_FLIGHT: usize = 256;

/// URLs accepted in one local batch. Further URLs wait inside that batch.
pub const MAX_LOCAL_URLS: usize = 1024;

/// Markdown result for one local fetch. The shape has no tenant or billing fields.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<PageTiming>,
}

/// How a local fetch reads the page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalFetchMode {
    Http,
    Browser,
}

/// Inputs for one local page fetch.
#[derive(Debug, Clone, PartialEq)]
pub struct PageQuery {
    pub url: String,
    pub fetch_mode: LocalFetchMode,
    pub page_timeout_ms: u64,
    pub user_agent: String,
    pub user_agent_explicit: bool,
    pub allow_private_ips: bool,
    pub wait_ms: Option<u64>,
    pub wait_for_selector: Option<String>,
}

impl PageQuery {
    pub fn from_policy(
        url: String,
        fetch_mode: LocalFetchMode,
        page_timeout_ms: u64,
        policy: &LocalPolicy,
    ) -> Self {
        Self {
            url,
            fetch_mode,
            page_timeout_ms,
            user_agent: policy.user_agent.clone(),
            user_agent_explicit: policy.user_agent_explicit,
            allow_private_ips: policy.allow_private_ips,
            wait_ms: None,
            wait_for_selector: None,
        }
    }

    pub fn with_wait(mut self, wait_ms: Option<u64>, wait_for_selector: Option<String>) -> Self {
        self.wait_ms = wait_ms;
        self.wait_for_selector = wait_for_selector;
        self
    }

    #[cfg(test)]
    pub(crate) fn plain() -> Self {
        let mut policy = LocalPolicy::defaults();
        policy.allow_private_ips = true;
        Self::from_policy(String::new(), LocalFetchMode::Http, 30_000, &policy)
    }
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
            timing: None,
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

/// Optional extra wait in browser mode, from 0 to 30_000 ms.
pub fn parse_wait_ms(value: Option<u64>) -> Result<Option<u64>, String> {
    match value {
        None => Ok(None),
        Some(ms) if ms <= 30_000 => Ok(Some(ms)),
        Some(_) => Err("wait_ms must be between 0 and 30000".into()),
    }
}

/// Optional CSS selector to wait for in browser mode.
pub fn parse_wait_for_selector(value: Option<String>) -> Result<Option<String>, String> {
    match value {
        None => Ok(None),
        Some(selector) => {
            let trimmed = selector.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if trimmed.len() > 512 || trimmed.chars().any(char::is_control) {
                return Err("wait_for_selector must be at most 512 printable characters".to_owned());
            }
            Ok(Some(trimmed.to_owned()))
        }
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

/// Validates additional `Host` header values allowed for Streamable HTTP MCP.
///
/// Entries may be comma-separated hostnames or `host:port` authorities (without
/// scheme, path, whitespace, or wildcards). Loopback hosts remain allowed by
/// default.
pub fn parse_allowed_hosts(entries: &[String]) -> Result<Vec<String>, String> {
    let mut hosts = Vec::new();
    for raw in entries {
        for part in raw.split(',') {
            let host = part.trim();
            if host.is_empty() {
                continue;
            }
            if host.contains("://")
                || host.contains('/')
                || host.contains('*')
                || host.chars().any(char::is_whitespace)
            {
                return Err(format!(
                    "invalid allowed host `{host}`: pass a hostname or host:port without a scheme, path, or wildcard"
                ));
            }
            if !hosts
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(host))
            {
                hosts.push(host.to_owned());
            }
        }
    }
    Ok(hosts)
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

/// Fetch engine. Sockets stay on the compio runtime named by [`driver_label`].
#[derive(Clone)]
pub struct LocalEngine {
    driver: &'static str,
    jobs: polling::PollingJobs,
    stats: Arc<LocalStats>,
    policy: LocalPolicy,
}

impl LocalEngine {
    pub fn driver(&self) -> &'static str {
        self.driver
    }

    pub fn stats(&self) -> &LocalStats {
        &self.stats
    }

    pub fn policy(&self) -> &LocalPolicy {
        &self.policy
    }

    pub fn stats_snapshot(&self) -> StatsSnapshot {
        self.stats.snapshot(self.driver, browser_status())
    }

    /// Flushes any dirty persisted runtime counters to disk.
    pub async fn flush_stats(&self) -> std::io::Result<()> {
        self.stats.flush().await
    }
}

/// Starts the local engine on the current compio runtime with in-memory stats.
pub async fn bootstrap() -> std::io::Result<LocalEngine> {
    bootstrap_with_options(None, Overrides::default()).await
}

/// Starts the local engine on the current compio runtime, optionally restoring
/// and persisting cumulative stats in `data_dir`.
pub async fn bootstrap_with_data_dir(
    data_dir: Option<std::path::PathBuf>,
) -> std::io::Result<LocalEngine> {
    bootstrap_with_options(data_dir, Overrides::default()).await
}

/// Starts the local engine on the current compio runtime with explicit policy overrides.
pub async fn bootstrap_with_options(
    data_dir: Option<std::path::PathBuf>,
    overrides: Overrides,
) -> std::io::Result<LocalEngine> {
    driver::check_choice()?;
    let driver = driver::label();
    eprintln!("oxcrawl-local io: {driver}");
    let stats = match data_dir {
        Some(dir) => LocalStats::load_or_new(&dir).await,
        None => Arc::new(LocalStats::new()),
    };
    let policy = LocalPolicy::load(overrides).await.unwrap_or_else(|error| {
        eprintln!("oxcrawl-local policy: {error}");
        LocalPolicy::defaults()
    });
    Ok(LocalEngine {
        driver,
        jobs: polling::start_jobs(),
        stats,
        policy,
    })
}

/// Fetches one page on the compio runtime.
pub async fn fetch_page(engine: &LocalEngine, query: PageQuery) -> LocalPage {
    fetch_page_with_options(engine, query, "cli", None).await
}

/// Fetches one page on the compio runtime with an explicit trace source and optional
/// live progress channel.
pub async fn fetch_page_with_options(
    engine: &LocalEngine,
    query: PageQuery,
    source: &str,
    progress: Option<ProgressTx>,
) -> LocalPage {
    let mode = query.fetch_mode;
    let started_at_unix_ms = history::now_unix_ms();
    let started = Instant::now();
    let guard = engine.stats.start_fetch();
    let page = if let Err(error) = require_http_url(&query.url) {
        LocalPage::failed(&query.url, "invalid_url", "validation", error)
    } else {
        engine.jobs.one_with_progress(query, progress).await
    };
    let duration_ms = guard.elapsed_ms();
    let elapsed = timing::elapsed_ms(started);
    engine.stats.record_fetch(mode, &page, duration_ms);
    engine
        .stats
        .history()
        .record_single_fetch(source, mode, &page, elapsed, started_at_unix_ms);
    log_fetch(mode, &page, duration_ms);
    page
}

/// Fetches many pages at once. The result order matches the input order.
///
/// An invalid URL becomes that input's failure and does not cancel the rest.
pub async fn fetch_pages(engine: &LocalEngine, queries: Vec<PageQuery>) -> Vec<LocalPage> {
    fetch_pages_with_source(engine, queries, "cli").await
}

/// Fetches many pages at once and records a trace under `source`.
pub async fn fetch_pages_with_source(
    engine: &LocalEngine,
    queries: Vec<PageQuery>,
    source: &str,
) -> Vec<LocalPage> {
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
    let started_at_unix_ms = history::now_unix_ms();
    let started = Instant::now();
    let batch_mode = queries
        .first()
        .map(|query| query.fetch_mode)
        .unwrap_or(LocalFetchMode::Http);
    let modes: Vec<LocalFetchMode> = queries.iter().map(|query| query.fetch_mode).collect();
    let results = engine
        .jobs
        .many(queries, Some(Arc::clone(&engine.stats)))
        .await;
    let mut pages = Vec::with_capacity(results.len());
    for (mode, (page, duration_ms)) in modes.into_iter().zip(results) {
        engine.stats.record_fetch(mode, &page, duration_ms);
        log_fetch(mode, &page, duration_ms);
        pages.push(page);
    }
    engine.stats.history().record_batch_fetch(
        source,
        batch_mode,
        &pages,
        timing::elapsed_ms(started),
        started_at_unix_ms,
    );
    pages
}

fn log_fetch(mode: LocalFetchMode, page: &LocalPage, duration_ms: u64) {
    let mode_label = match mode {
        LocalFetchMode::Http => "http",
        LocalFetchMode::Browser => "browser",
    };
    if page.success {
        tracing::info!(
            mode = mode_label,
            url = %page.url,
            status_code = page.status_code.unwrap_or(0),
            markdown_bytes = page.markdown.len(),
            duration_ms,
            "page fetched"
        );
    } else {
        tracing::warn!(
            mode = mode_label,
            url = %page.url,
            failure_code = page.failure_code.as_deref().unwrap_or("fetch_failed"),
            failure_stage = page.failure_stage.as_deref().unwrap_or("unknown"),
            message = %page.message,
            duration_ms,
            "page fetch failed"
        );
    }
}

/// Runs `fetch_page` for an MCP handler.
///
/// MCP handlers run on the Tokio island. The fetch is scheduled back onto the
/// compio runtime bound by [`oxcrawl_async::orchestrator::bind`].
pub async fn fetch_page_bridged(engine: LocalEngine, query: PageQuery) -> LocalPage {
    fetch_page(&engine, query).await
}

/// Runs [`fetch_pages`] for an MCP handler.
pub async fn fetch_pages_bridged(engine: LocalEngine, queries: Vec<PageQuery>) -> Vec<LocalPage> {
    fetch_pages(&engine, queries).await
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
            timing: None,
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
