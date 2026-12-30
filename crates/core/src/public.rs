//! Agent and public-API projections of a [`CrawlResult`](crate::CrawlResult).
//!
//! The compat HTTP API still returns the full result. Public callers get a
//! card, a document, and artifact handles. Cache keys split public pages from
//! pages that carry cookies, sessions, or scripts.

use crate::config::{CrawlerRunConfig, FetchMode};
use crate::model::{CacheStatus, CrawlResult, Link};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use url::Url;
use xxhash_rust::xxh3::xxh3_64;

pub const CARD_MARKDOWN_CHARS: usize = 8_000;
pub const CARD_LINKS: usize = 20;

const MULTI_SUFFIXES: &[&str] = &[
    "co.uk", "org.uk", "ac.uk", "gov.uk", "com.au", "net.au", "org.au", "co.jp", "com.cn",
    "com.br", "co.kr", "com.mx", "co.nz", "com.tr", "com.tw", "com.hk", "com.sg",
];

/// Short page the agent reads. HTML and binaries stay behind handles.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PageCard {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub policy: Option<crate::PolicyDecision>,
    pub url: String,
    pub final_url: String,
    pub title: String,
    pub markdown: String,
    pub links: Vec<Link>,
    pub success: bool,
    pub status_code: Option<u16>,
    pub block_reason: Option<String>,
    pub fetch_us: u128,
    pub process_us: u128,
    pub cache_status: CacheStatus,
}

/// Safe, bounded diagnostics for a failed page.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PageFailure {
    pub stage: String,
    pub code: String,
}

impl From<crate::FailureCode> for PageFailure {
    fn from(code: crate::FailureCode) -> Self {
        Self {
            stage: code.stage().into(),
            code: code.as_str().into(),
        }
    }
}

/// Full markdown plus handles for bodies stored outside the JSON response.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PageDocument {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<PageFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub billing: Option<crate::publisher_billing::PageBilling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::ExecutionReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub policy: Option<crate::PolicyDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_quality: Option<crate::ContentQuality>,
    pub card: PageCard,
    pub markdown: String,
    #[schema(value_type = Object)]
    pub extracted: Option<serde_json::Value>,
    pub artifacts: Vec<ArtifactRef>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub raw_html: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub html: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<Link>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attributes: Vec<crate::model::AttributeHit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub branding: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub product: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub highlights: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Vec<Object>)]
    pub javascript_returns: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Object)]
    pub change: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, utoipa::ToSchema)]
pub struct ArtifactRef {
    pub kind: String,
    pub key: String,
    pub bytes: u64,
}

impl PageCard {
    pub fn from_result(result: &CrawlResult) -> Self {
        let markdown = truncate_chars(&result.markdown.raw, CARD_MARKDOWN_CHARS);
        Self {
            policy: result.policy.clone(),
            url: result.url.clone(),
            final_url: if result.final_url.is_empty() {
                result.url.clone()
            } else {
                result.final_url.clone()
            },
            title: result
                .metadata
                .get("title")
                .cloned()
                .filter(|title| !title.is_empty())
                .unwrap_or_else(|| title_from_markdown(&result.markdown.raw)),
            markdown,
            links: top_links(result),
            success: result.success,
            status_code: result.status_code,
            block_reason: if result.success || result.error_message.is_empty() {
                None
            } else {
                Some(result.error_message.clone())
            },
            fetch_us: result.fetch_us,
            process_us: result.process_us,
            cache_status: result.cache_status,
        }
    }
}

impl PageDocument {
    pub fn from_result(result: &CrawlResult, artifacts: Vec<ArtifactRef>) -> Self {
        let links = if result.include_links {
            result
                .links
                .internal
                .iter()
                .chain(result.links.external.iter())
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let images = if result.include_images {
            crate::content::image_urls(&result.media)
        } else {
            Vec::new()
        };
        Self {
            policy: result.policy.clone(),
            billing: None,
            request_id: None,
            execution: result.execution.clone(),
            failure: result
                .execution
                .as_ref()
                .filter(|_| !result.success && !result.needs_browser)
                .and_then(|report| report.error_code.as_deref())
                .and_then(crate::FailureCode::from_code)
                .map(Into::into),
            card: PageCard::from_result(result),
            content_quality: result.content_quality.clone(),
            markdown: result.markdown.raw.clone(),
            extracted: result.extracted.clone(),
            artifacts,
            raw_html: if result.include_raw_html {
                result.html.clone()
            } else {
                String::new()
            },
            html: if result.include_raw_html {
                result.cleaned_html.clone()
            } else {
                String::new()
            },
            links,
            images,
            attributes: result.attributes.clone(),
            branding: result.branding.clone(),
            product: result.product.clone(),
            summary: result.summary.clone(),
            answer: result.answer.clone(),
            highlights: result.highlights.clone(),
            javascript_returns: result.javascript_returns.clone(),
            change: result.change.clone(),
        }
    }
}

pub fn object_key(bytes: &[u8]) -> String {
    format!("{:016x}", xxh3_64(bytes))
}

/// `{tenant hash}.{content hash}`. Readers match the tenant hash before the bytes are returned.
pub fn artifact_key(tenant: &str, bytes: &[u8]) -> String {
    format!(
        "{:016x}.{:016x}",
        xxh3_64(tenant.as_bytes()),
        xxh3_64(bytes)
    )
}

pub fn artifact_owned(tenant: &str, key: &str) -> bool {
    let prefix = format!("{:016x}.", xxh3_64(tenant.as_bytes()));
    let Some(rest) = key.strip_prefix(&prefix) else {
        return false;
    };
    rest.len() == 16 && rest.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// `public` for anonymous pages, `priv:{tenant}` when the request carries identity.
pub fn cache_scope_for(tenant: &str, cfg: &CrawlerRunConfig) -> String {
    if private_context(cfg) {
        format!("priv:{tenant}")
    } else {
        "public".to_string()
    }
}

pub fn cache_key(scope: &str, url: &str) -> String {
    if scope.is_empty() {
        url.to_string()
    } else {
        format!("{scope}\n{url}")
    }
}

pub fn private_context(cfg: &CrawlerRunConfig) -> bool {
    !cfg.headers.is_empty()
        || !cfg.cookies.is_empty()
        || cfg.session_id.is_some()
        || !cfg.js_code.is_empty()
        || !cfg.actions.is_empty()
}

pub fn wants_browser(cfg: &CrawlerRunConfig) -> bool {
    cfg.effective_fetch_mode() == FetchMode::Browser
}

/// Registrable host used to pin politeness and connection pools.
pub fn registrable_host(host: &str) -> String {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if host.parse::<IpAddr>().is_ok() {
        return host;
    }
    let labels: Vec<&str> = host.split('.').filter(|label| !label.is_empty()).collect();
    if labels.len() <= 2 {
        return host;
    }
    let tail = format!("{}.{}", labels[labels.len() - 2], labels[labels.len() - 1]);
    if MULTI_SUFFIXES.contains(&tail.as_str()) && labels.len() >= 3 {
        return format!(
            "{}.{}.{}",
            labels[labels.len() - 3],
            labels[labels.len() - 2],
            labels[labels.len() - 1]
        );
    }
    tail
}

pub fn host_shard(host: &str, shards: u32) -> u32 {
    if shards <= 1 {
        return 0;
    }
    (xxh3_64(registrable_host(host).as_bytes()) % u64::from(shards)) as u32
}

pub fn host_of_url(url: &str) -> Option<String> {
    Url::parse(url)
        .ok()
        .and_then(|url| url.host_str().map(registrable_host))
}

pub fn host_name(url: &str) -> Option<String> {
    Url::parse(url).ok().and_then(|url| {
        url.host_str()
            .map(|host| host.trim_end_matches('.').to_ascii_lowercase())
    })
}

/// HTTP(S) URL with the fragment removed, so the same page is one frontier key.
pub fn canonical_http_url(raw: &str) -> Option<String> {
    parse_canonical_http_url(raw).map(Into::into)
}

/// Parses an HTTP(S) frontier URL and removes its fragment.
/// Rejects blocked hostnames and IP literals without resolving DNS.
pub fn parse_canonical_http_url(raw: &str) -> Option<Url> {
    let mut url = Url::parse(raw.trim()).ok()?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return None;
    }
    let host = url.host_str()?;
    if blocked_name(host) {
        return None;
    }
    if let Ok(ip) = host.parse::<IpAddr>()
        && ip_is_blocked(ip)
    {
        return None;
    }
    url.set_fragment(None);
    Some(url)
}

/// The configured runtime owns resolver I/O and its bounded cache.
#[async_trait::async_trait]
pub trait NameResolver: Send + Sync {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String>;

    async fn resolve_diagnosed(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, crate::CrawlError> {
        self.resolve(host, port)
            .await
            .map_err(|message| crate::CrawlError::Other(message).diagnosed(crate::FailureCode::Dns))
    }
}

/// Time before the shared resolver may requery a transient negative result.
pub const DNS_FAILURE_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(1);
static NAME_RESOLVER: std::sync::OnceLock<std::sync::Arc<dyn NameResolver>> =
    std::sync::OnceLock::new();
pub fn install_name_resolver(resolver: std::sync::Arc<dyn NameResolver>) {
    let _ = NAME_RESOLVER.set(resolver);
}
async fn resolve_name(host: &str, port: u16) -> Result<Vec<SocketAddr>, crate::CrawlError> {
    if let Some(resolver) = NAME_RESOLVER.get() {
        return resolver.resolve_diagnosed(host, port).await;
    }
    #[cfg(test)]
    {
        return dns_test_fixture::resolve(host, port)
            .await
            .map_err(|error| crate::CrawlError::Other(error).diagnosed(crate::FailureCode::Dns));
    }
    #[cfg(not(test))]
    Err(
        crate::CrawlError::Other("mandatory io_uring name resolver is not initialized".into())
            .diagnosed(crate::FailureCode::Dns),
    )
}
#[cfg(test)]
mod dns_test_fixture {
    pub async fn resolve(host: &str, port: u16) -> Result<Vec<std::net::SocketAddr>, String> {
        tokio::net::lookup_host((host, port))
            .await
            .map(|a| a.collect())
            .map_err(|e| e.to_string())
    }
}

/// Scheme and literal-address checks, then DNS. Any private answer rejects the URL.
pub async fn screen_public_url(url: &str) -> Result<(), String> {
    screen_public_url_diagnosed(url)
        .await
        .map_err(|error| error.to_string())
}

pub async fn screen_public_url_diagnosed(url: &str) -> Result<(), crate::CrawlError> {
    use crate::{CrawlError, FailureCode};
    let parsed = parse_public_http(url)
        .map_err(|message| CrawlError::Other(message).diagnosed(FailureCode::InvalidUrl))?;
    let host = parsed.host_str().ok_or_else(|| {
        CrawlError::Other("missing host".into()).diagnosed(FailureCode::InvalidUrl)
    })?;
    if blocked_name(host) {
        return Err(
            CrawlError::Other(format!("blocked host {host}")).diagnosed(FailureCode::PolicyDenied)
        );
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if ip_is_blocked(ip) {
            return Err(CrawlError::Other(format!("blocked address {ip}"))
                .diagnosed(FailureCode::PolicyDenied));
        }
        return Ok(());
    }
    let port = parsed.port_or_known_default().unwrap_or(80);
    let addrs = resolve_name(host, port).await?;
    screen_resolved_addresses(&addrs)
}

fn screen_resolved_addresses(addrs: &[SocketAddr]) -> Result<(), crate::CrawlError> {
    use crate::{CrawlError, FailureCode};
    if addrs.is_empty() {
        return Err(CrawlError::DnsNoRecords);
    }
    if addrs.iter().all(|addr| ip_is_blocked(addr.ip())) {
        return Err(CrawlError::Other("DNS returned no public address".into())
            .diagnosed(FailureCode::DnsNoPublicAddress));
    }
    if let Some(addr) = addrs.iter().find(|addr| ip_is_blocked(addr.ip())) {
        return Err(CrawlError::Other(format!("blocked address {}", addr.ip()))
            .diagnosed(FailureCode::PolicyDenied));
    }
    Ok(())
}

fn parse_public_http(url: &str) -> Result<Url, String> {
    let lower = url.trim();
    if lower.starts_with("file:") || lower.starts_with("raw:") {
        return Err("file and raw urls are not allowed".to_string());
    }
    let parsed = Url::parse(lower).map_err(|err| format!("invalid url: {err}"))?;
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return Err(format!("scheme {} is not allowed", parsed.scheme()));
    }
    if parsed.host_str().is_none() {
        return Err("missing host".to_string());
    }
    Ok(parsed)
}

pub fn ip_is_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => ipv4_is_blocked(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return ipv4_is_blocked(v4);
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || is_unique_local(v6)
                || is_v6_link_local(v6)
        }
    }
}

fn ipv4_is_blocked(v4: Ipv4Addr) -> bool {
    let [a, b, _, _] = v4.octets();
    v4.is_private()
        || v4.is_loopback()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_unspecified()
        || v4.is_documentation()
        || v4.is_multicast()
        || a == 0
        || a >= 240
        || (a == 100 && (b & 0b1100_0000) == 64)
}

fn is_unique_local(v6: Ipv6Addr) -> bool {
    (v6.segments()[0] & 0xfe00) == 0xfc00
}

fn is_v6_link_local(v6: Ipv6Addr) -> bool {
    (v6.segments()[0] & 0xffc0) == 0xfe80
}

pub fn blocked_host_name(host: &str) -> bool {
    blocked_name(host)
}

fn blocked_name(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host == "localhost"
        || host == "metadata.google.internal"
        || host == "metadata.google.com"
        || host.ends_with(".localhost")
        || host.ends_with(".local")
        || host.ends_with(".internal")
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars).collect();
    out.push('…');
    out
}

fn title_from_markdown(markdown: &str) -> String {
    for line in markdown.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix('#') {
            let title = rest.trim_start_matches('#').trim();
            if !title.is_empty() {
                return title.to_string();
            }
        }
    }
    String::new()
}

fn top_links(result: &CrawlResult) -> Vec<Link> {
    let mut links = Vec::new();
    for link in result
        .links
        .internal
        .iter()
        .chain(result.links.external.iter())
    {
        if link.href.is_empty() {
            continue;
        }
        links.push(link.clone());
        if links.len() == CARD_LINKS {
            break;
        }
    }
    links
}

/// Peer that owns a registrable host. Empty peers means this process owns every host.
#[derive(Debug, Clone)]
pub struct HostDirector {
    pub shards: u32,
    pub self_shard: u32,
    pub peers: Vec<String>,
}

impl HostDirector {
    pub fn single() -> Self {
        Self {
            shards: 1,
            self_shard: 0,
            peers: Vec::new(),
        }
    }

    pub fn owner(&self, url: &str) -> u32 {
        let Some(host) = host_of_url(url) else {
            return 0;
        };
        host_shard(&host, self.shards.max(1))
    }

    pub fn is_local(&self, url: &str) -> bool {
        self.peers.is_empty() || self.owner(url) == self.self_shard
    }

    pub fn peer(&self, shard: u32) -> Option<&str> {
        self.peers
            .get(shard as usize)
            .map(String::as_str)
            .filter(|peer| !peer.is_empty())
    }
}

pub fn socket_is_public(addr: SocketAddr) -> bool {
    !ip_is_blocked(addr.ip())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::LinkSet;

    #[test]
    fn dns_address_absence_is_separate_from_mixed_address_rejection() {
        let private = "192.168.2.1:443".parse().unwrap();
        let public = "1.1.1.1:443".parse().unwrap();
        let empty = screen_resolved_addresses(&[]).unwrap_err();
        assert!(matches!(empty, crate::CrawlError::DnsNoRecords));
        assert_eq!(empty.failure_code(), crate::FailureCode::DnsNoPublicAddress);
        let prohibited = screen_resolved_addresses(&[private]).unwrap_err();
        assert!(matches!(prohibited, crate::CrawlError::Diagnosed { .. }));
        assert_eq!(
            prohibited.failure_code(),
            crate::FailureCode::DnsNoPublicAddress
        );
        assert_eq!(
            screen_resolved_addresses(&[public, private])
                .unwrap_err()
                .failure_code(),
            crate::FailureCode::PolicyDenied,
        );
        assert!(screen_resolved_addresses(&[public]).is_ok());
    }

    #[test]
    fn card_truncates_and_keeps_title() {
        let mut result = CrawlResult::failure(
            "https://example.com/a",
            "Blocked by anti-bot protection: Cloudflare",
        );
        result.success = false;
        result.metadata.insert("title".into(), "Hello".into());
        result.markdown.raw = "word ".repeat(10_000);
        result.links = LinkSet {
            internal: vec![Link {
                href: "https://example.com/b".into(),
                text: "next".into(),
                ..Link::default()
            }],
            ..LinkSet::default()
        };
        let card = PageCard::from_result(&result);
        assert_eq!(card.title, "Hello");
        assert!(card.markdown.chars().count() <= CARD_MARKDOWN_CHARS + 1);
        assert_eq!(card.links.len(), 1);
        assert!(card.block_reason.unwrap().contains("Cloudflare"));
    }

    #[test]
    fn scopes_do_not_share_a_key() {
        let mut cfg = CrawlerRunConfig::default();
        assert_eq!(cache_scope_for("acme", &cfg), "public");
        cfg.cookies.push(crate::config::Cookie {
            name: "sid".into(),
            value: "1".into(),
            ..crate::config::Cookie::default()
        });
        assert_eq!(cache_scope_for("acme", &cfg), "priv:acme");
        assert_ne!(
            cache_key("public", "https://e.com"),
            cache_key("priv:acme", "https://e.com")
        );
        assert_eq!(cache_key("", "https://e.com"), "https://e.com");
    }

    #[test]
    fn registrable_hosts_and_shards_are_stable() {
        assert_eq!(registrable_host("www.example.com"), "example.com");
        assert_eq!(registrable_host("a.b.example.co.uk"), "example.co.uk");
        assert_eq!(registrable_host("127.0.0.1"), "127.0.0.1");
        assert_eq!(
            host_shard("www.example.com", 8),
            host_shard("cdn.example.com", 8)
        );
        assert_ne!(host_shard("example.com", 8), host_shard("other.test", 8));
    }

    #[test]
    fn public_urls_reject_local_schemes_and_addresses() {
        assert!(parse_public_http("file:///etc/passwd").is_err());
        assert!(parse_public_http("raw://<html>").is_err());
        assert!(parse_public_http("ftp://example.com").is_err());
        assert!(ip_is_blocked("127.0.0.1".parse().unwrap()));
        assert!(ip_is_blocked("10.1.2.3".parse().unwrap()));
        assert!(ip_is_blocked("169.254.169.254".parse().unwrap()));
        assert!(ip_is_blocked("192.168.1.1".parse().unwrap()));
        assert!(ip_is_blocked("172.16.0.1".parse().unwrap()));
        assert!(ip_is_blocked("100.64.0.1".parse().unwrap()));
        assert!(ip_is_blocked("::1".parse().unwrap()));
        assert!(ip_is_blocked("fd00::1".parse().unwrap()));
        assert!(ip_is_blocked("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!ip_is_blocked("1.1.1.1".parse().unwrap()));
        assert!(!ip_is_blocked("8.8.8.8".parse().unwrap()));
        assert!(blocked_name("metadata.google.internal"));
        assert!(blocked_name("foo.local"));
        assert_eq!(
            canonical_http_url("https://example.com/a#frag").as_deref(),
            Some("https://example.com/a")
        );
        assert!(canonical_http_url("http://127.0.0.1/x").is_none());
        assert!(canonical_http_url("file:///tmp/x").is_none());
    }

    #[tokio::test]
    async fn shared_resolver_preserves_public_screening_and_retry_budget() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Fixture {
            seed_lookups: AtomicUsize,
            redirect_failed_at: std::sync::Mutex<Option<std::time::Instant>>,
        }
        #[async_trait::async_trait]
        impl NameResolver for Fixture {
            async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
                let mut addresses = vec![SocketAddr::new("93.184.216.34".parse().unwrap(), port)];
                if host == "mixed-dns.test" {
                    addresses.push(SocketAddr::new("127.0.0.1".parse().unwrap(), port));
                }
                Ok(addresses)
            }
            async fn resolve_diagnosed(
                &self,
                host: &str,
                port: u16,
            ) -> Result<Vec<SocketAddr>, crate::CrawlError> {
                let redirect_cache_hit = host == "transient-redirect-dns.test"
                    && self
                        .redirect_failed_at
                        .lock()
                        .unwrap()
                        .get_or_insert_with(std::time::Instant::now)
                        .elapsed()
                        < DNS_FAILURE_CACHE_TTL;
                if host == "no-retry-dns.test"
                    || (host == "transient-dns.test"
                        && self.seed_lookups.fetch_add(1, Ordering::SeqCst) == 0)
                    || redirect_cache_hit
                {
                    return Err(crate::CrawlError::Io(std::io::ErrorKind::TimedOut.into())
                        .diagnosed(crate::FailureCode::Dns));
                }
                Ok(self.resolve(host, port).await.unwrap())
            }
        }
        install_name_resolver(std::sync::Arc::new(Fixture {
            seed_lookups: AtomicUsize::new(0),
            redirect_failed_at: Default::default(),
        }));
        assert!(
            screen_public_url("https://mixed-dns.test/")
                .await
                .unwrap_err()
                .contains("blocked")
        );
        assert!(screen_public_url("https://public-dns.test/").await.is_ok());
        let pipeline = crate::tests::pipeline(
            200,
            "<html><body><p>This publisher document includes enough text to be accepted by the local crawl fixture.</p></body></html>",
            Vec::new(),
        );
        let config = crate::CrawlerRunConfig {
            public_only: true,
            max_retries: 1,
            ..Default::default()
        };
        let result = pipeline.arun("https://transient-dns.test/", &config).await;
        assert!(result.success, "{}", result.error_message);
        let report = result.execution.unwrap();
        assert_eq!(report.retries_used, 1);
        assert_eq!(report.attempts.len(), 1);
        let result = pipeline.arun("https://mixed-dns.test/", &config).await;
        let report = result.execution.unwrap();
        assert!(!result.success);
        assert_eq!(report.error_code.as_deref(), Some("policy_denied"));
        assert_eq!(report.retries_used, 0);
        assert!(report.attempts.is_empty());

        struct Redirect(std::sync::Arc<dyn crate::Fetcher>, &'static str);
        #[async_trait::async_trait]
        impl crate::Fetcher for Redirect {
            async fn fetch(
                &self,
                request: crate::FetchRequest,
            ) -> Result<crate::FetchedPage, crate::CrawlError> {
                if request.url == "https://public-dns.test/start" {
                    return Ok(crate::FetchedPage {
                        url: request.url.clone(),
                        final_url: request.url,
                        status: 302,
                        headers: vec![("Location".into(), self.1.into())],
                        ..Default::default()
                    });
                }
                assert_ne!(request.url, "https://mixed-dns.test/");
                self.0.fetch(request).await
            }
        }
        let mut redirected = pipeline.clone();
        redirected.http = std::sync::Arc::new(Redirect(
            pipeline.http.clone(),
            "https://transient-redirect-dns.test/",
        ));
        let result = redirected
            .arun("https://public-dns.test/start", &config)
            .await;
        assert!(result.success, "{}", result.error_message);
        let report = result.execution.unwrap();
        assert_eq!(report.retries_used, 1);
        assert_eq!(report.attempts.len(), 3);
        assert_eq!(report.attempts[1].url, report.attempts[2].url);
        assert_eq!(report.attempts[2].status, Some(200));

        redirected.http =
            std::sync::Arc::new(Redirect(pipeline.http.clone(), "https://mixed-dns.test/"));
        let result = redirected
            .arun("https://public-dns.test/start", &config)
            .await;
        let report = result.execution.unwrap();
        assert!(!result.success);
        assert_eq!(report.error_code.as_deref(), Some("policy_denied"));
        assert_eq!(report.retries_used, 0);

        let config = crate::CrawlerRunConfig {
            max_retries: 0,
            ..config
        };
        let result = pipeline.arun("https://no-retry-dns.test/", &config).await;
        let report = result.execution.unwrap();
        assert!(!result.success);
        assert_eq!(report.error_code.as_deref(), Some("dns_failure"));
        assert_eq!(report.retries_used, 0);
        assert!(report.attempts.is_empty());
    }
    #[tokio::test]
    async fn literal_metadata_address_never_fetches() {
        let err = screen_public_url("http://169.254.169.254/latest/meta-data")
            .await
            .unwrap_err();
        assert!(err.contains("blocked"));
        let err = screen_public_url("file:///tmp/x").await.unwrap_err();
        assert!(err.contains("file"));
    }
}
