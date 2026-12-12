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
mod http;
mod mcp;
mod policy;
mod polling;
mod render;
#[cfg(unix)]
mod resident;

use std::net::SocketAddr;

pub use browser::{
    browser_available, requirement_message as browser_requirement, status_line as browser_status,
};
pub use crawl::{
    CrawlFetchMode, CrawlFinished, CrawlQuery, CrawlSiteResult, crawl_collect, crawl_limits,
    parse_crawl_fetch_mode, trim_crawl_markdown,
};
pub use driver::label as driver_label;
pub use http::serve_mcp_http;
pub use mcp::{LocalMcp, serve_stdio};
pub use policy::{LocalPolicy, Overrides};
pub use polling::visible_text;
#[cfg(unix)]
pub use resident::{
    ResidentStatus, crawl_resident, fetch_resident, fetch_resident_many, resident_status,
    serve_resident, stop_resident,
};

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
        }
    }

    #[cfg(test)]
    pub(crate) fn plain() -> Self {
        let policy = LocalPolicy::defaults();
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

/// Fetch engine. Sockets stay on the compio runtime named by [`driver_label`].
#[derive(Clone)]
pub struct LocalEngine {
    driver: &'static str,
    jobs: polling::PollingJobs,
}

impl LocalEngine {
    pub fn driver(&self) -> &'static str {
        self.driver
    }
}

/// Starts the local engine on the current compio runtime.
pub async fn bootstrap() -> std::io::Result<LocalEngine> {
    driver::check_choice()?;
    let driver = driver::label();
    eprintln!("oxcrawl-local io: {driver}");
    Ok(LocalEngine {
        driver,
        jobs: polling::start_jobs(),
    })
}

/// Fetches one page on the compio runtime.
pub async fn fetch_page(engine: &LocalEngine, query: PageQuery) -> LocalPage {
    if let Err(error) = require_http_url(&query.url) {
        return LocalPage::failed(&query.url, "invalid_url", "validation", error);
    }
    engine.jobs.one(query).await
}

/// Fetches many pages at once. The result order matches the input order.
///
/// An invalid URL becomes that input's failure and does not cancel the rest.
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
    engine.jobs.many(queries).await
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
