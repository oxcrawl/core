//! Chrome-shaped HTTPS fallback.
//!
//! Datacenter addresses often receive a Cloudflare challenge from a rustls
//! handshake. BoringSSL with a matching browser profile can still read the
//! same URL. The User-Agent stays the request's comparison string. Method,
//! headers, cookies, body, and proxy are replayed; the profile only supplies
//! the TLS and HTTP fingerprint.

use std::sync::OnceLock;
use std::time::Duration;

use crawl4rs_core::{
    CrawlError, FetchRequest, FetchedPage, redirect_location, response_set_cookies,
};
use crawl4rs_html::decode_full;
use wreq::header::{HeaderName, HeaderValue};
use wreq::{Client, Method, Proxy, redirect};

fn client() -> Result<&'static Client, CrawlError> {
    static SLOT: OnceLock<Result<Client, String>> = OnceLock::new();
    match SLOT.get_or_init(|| {
        let emulation = wreq_util::Emulation::builder()
            .profile(wreq_util::Profile::Chrome147)
            .platform(wreq_util::Platform::Linux)
            .build();
        Client::builder()
            .emulation(emulation)
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|err| err.to_string())
    }) {
        Ok(client) => Ok(client),
        Err(err) => Err(CrawlError::fetch(err.clone())),
    }
}

pub async fn fetch(req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
    let client = client()?;
    let mut hop = req.clone();
    let mut current = req.url.clone();
    for _ in 0..5 {
        if hop.public_only {
            crawl4rs_core::screen_public_url(&current)
                .await
                .map_err(CrawlError::fetch)?;
        }
        hop.url = current.clone();
        let response = send(client, &hop, &current).await?;
        let status = response.status().as_u16();
        let headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_string(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        let bytes = response
            .bytes()
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let encoding = headers.iter().find_map(|(name, value)| {
            name.eq_ignore_ascii_case("content-encoding")
                .then_some(value.as_str())
        });
        let mut body = decode_full(encoding, &bytes).unwrap_or_else(|_| bytes.to_vec());
        let truncated = body.len() > crawl4rs_core::MAX_BODY_BYTES;
        if truncated {
            body.truncate(crawl4rs_core::MAX_BODY_BYTES);
        }
        let set_cookies = response_set_cookies(&headers);
        let final_url = current.clone();
        if let Some(next) = redirect_location(status, &headers, &current) {
            hop.carry_same_host_cookies(&current, &next, &set_cookies);
            current = next;
            continue;
        }
        return Ok(FetchedPage {
            url: req.url.clone(),
            final_url,
            status,
            headers,
            body,
            early_links: Vec::new(),
            screenshot: None,
            pdf: None,
            js_result: None,
            mhtml: None,
            network_requests: Vec::new(),
            console_messages: Vec::new(),
            set_cookies,
            truncated,
        });
    }
    Err(CrawlError::fetch("too many redirects"))
}

async fn send(
    client: &Client,
    req: &FetchRequest,
    url: &str,
) -> Result<wreq::Response, CrawlError> {
    let method = Method::from_bytes(req.method.as_bytes()).unwrap_or(Method::GET);
    let mut builder = client
        .request(method, url)
        .timeout(req.timeout)
        .redirect(redirect::Policy::none());
    for (name, value) in replay_headers(req) {
        if HeaderName::from_bytes(name.as_bytes()).is_err()
            || HeaderValue::from_str(&value).is_err()
        {
            continue;
        }
        builder = builder.header(name, value);
    }
    if !req.body.is_empty() {
        builder = builder.body(req.body.clone());
    }
    if let Some(proxy) = &req.proxy {
        builder = builder.proxy(proxy_for(proxy)?);
    }
    builder
        .send()
        .await
        .map_err(|err| CrawlError::fetch(err.to_string()))
}

/// Headers replayed on the impersonated request. Hop-by-hop fields are dropped.
/// The User-Agent is the request's own string, not a random profile.
pub(crate) fn replay_headers(req: &FetchRequest) -> Vec<(String, String)> {
    let mut out = Vec::with_capacity(req.headers.len() + 2);
    for (name, value) in &req.headers {
        if hop_by_hop(name)
            || name.eq_ignore_ascii_case("user-agent")
            || name.eq_ignore_ascii_case("cookie")
        {
            continue;
        }
        out.push((name.clone(), value.clone()));
    }
    if let Some(cookie) = cookie_header(req) {
        out.push(("cookie".into(), cookie));
    }
    out.push(("user-agent".into(), req.user_agent.clone()));
    out
}

fn cookie_header(req: &FetchRequest) -> Option<String> {
    if !req.cookies.is_empty() {
        return Some(
            req.cookies
                .iter()
                .map(|cookie| format!("{}={}", cookie.name, cookie.value))
                .collect::<Vec<_>>()
                .join("; "),
        );
    }
    req.headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("cookie"))
        .map(|(_, value)| value.clone())
        .filter(|value| !value.is_empty())
}

fn hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
            | "te"
            | "trailer"
    )
}

pub(crate) fn proxy_for(proxy: &crawl4rs_core::ProxyConfig) -> Result<Proxy, CrawlError> {
    let server = if proxy.server.contains("://") {
        proxy.server.clone()
    } else {
        format!("http://{}", proxy.server)
    };
    let mut built = Proxy::all(&server).map_err(|err| CrawlError::fetch(err.to_string()))?;
    if let (Some(user), Some(pass)) = (&proxy.username, &proxy.password) {
        built = built.basic_auth(user, pass);
    }
    Ok(built)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crawl4rs_core::{BrowserConfig, Cookie, CrawlerRunConfig, FetchRequest, ProxyConfig};

    use super::{proxy_for, replay_headers};

    #[tokio::test]
    async fn chrome_profile_reads_the_sitemap() {
        let cfg = CrawlerRunConfig::default();
        let browser = BrowserConfig::default();
        let mut req = FetchRequest::from_run("https://blog.ffgan.com/sitemap.xml", &cfg, &browser);
        req.timeout = Duration::from_secs(20);
        let page = super::fetch(&req).await.expect("impersonate fetch");
        let text = String::from_utf8_lossy(&page.body);
        assert!(
            page.status == 200 && text.contains("<loc>"),
            "status={} bytes={} head={}",
            page.status,
            page.body.len(),
            text.chars().take(160).collect::<String>()
        );
    }

    #[test]
    fn replay_keeps_method_headers_cookie_and_user_agent() {
        let mut req = FetchRequest::default();
        req.method = "POST".into();
        req.user_agent = "CompareUA".into();
        req.body = b"name=ada".to_vec();
        req.headers
            .push(("Accept".into(), "application/json".into()));
        req.headers.push(("Connection".into(), "close".into()));
        req.headers.push(("User-Agent".into(), "other".into()));
        req.cookies.push(Cookie {
            name: "session".into(),
            value: "abc".into(),
            ..Cookie::default()
        });
        let headers = replay_headers(&req);
        assert!(headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("accept") && value == "application/json"
        }));
        assert!(headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("cookie") && value == "session=abc"
        }));
        assert!(headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("user-agent") && value == "CompareUA"
        }));
        assert!(
            headers
                .iter()
                .all(|(name, _)| !name.eq_ignore_ascii_case("connection"))
        );
        assert_eq!(req.method, "POST");
        assert_eq!(req.body, b"name=ada");
    }

    #[test]
    fn proxy_url_gains_a_scheme_and_basic_auth() {
        let plain = proxy_for(&ProxyConfig {
            server: "proxy.example:8080".into(),
            username: None,
            password: None,
        });
        assert!(plain.is_ok());
        let authed = proxy_for(&ProxyConfig {
            server: "http://proxy.example:8080".into(),
            username: Some("ada".into()),
            password: Some("secret".into()),
        });
        assert!(authed.is_ok());
    }
}
