//! Chrome-shaped HTTPS fallback.
//!
//! Datacenter addresses often receive a Cloudflare challenge from a rustls
//! handshake. BoringSSL with a matching browser profile can still read the
//! same URL. The User-Agent stays the shared comparison string, and the
//! client hints stay the Linux Chrome 147 set that belongs with it.

use std::sync::OnceLock;
use std::time::Duration;

use crawl4rs_core::{redirect_location, CrawlError, FetchRequest, FetchedPage};
use crawl4rs_html::decode_full;
use wreq::Client;
use wreq_util::{Emulation, Platform, Profile};

fn client() -> Result<&'static Client, CrawlError> {
    static SLOT: OnceLock<Result<Client, String>> = OnceLock::new();
    match SLOT.get_or_init(|| {
        let emulation = Emulation::builder()
            .profile(Profile::Chrome147)
            .platform(Platform::Linux)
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
    let mut current = req.url.clone();
    for _ in 0..5 {
        if req.public_only {
            crawl4rs_core::screen_public_url(&current)
                .await
                .map_err(CrawlError::fetch)?;
        }
        let response = client
            .get(&current)
            .timeout(req.timeout)
            .send()
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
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
        let body = decode_full(encoding, &bytes).unwrap_or_else(|_| bytes.to_vec());
        let final_url = current.clone();
        if let Some(next) = redirect_location(status, &headers, &current) {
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
            set_cookies: Vec::new(),
            truncated: false,
        });
    }
    Err(CrawlError::fetch("too many redirects"))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crawl4rs_core::{BrowserConfig, CrawlerRunConfig, FetchRequest};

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
}
