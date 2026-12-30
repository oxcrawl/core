//! Tokio + Hyper baseline for comparison against the io_uring engine.

use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use oxcrawl_core::{
    CrawlError, FetchRequest, FetchedPage, Fetcher, header_value, redirect_location,
};
use oxcrawl_html::decode_full;
use std::sync::Arc;

pub struct TokioFetcher {
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

impl TokioFetcher {
    pub fn new() -> Self {
        rustls_provider();
        let https = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .expect("default TLS roots")
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .build();
        let client = Client::builder(TokioExecutor::new()).build(https);
        Self { client }
    }
}

impl Default for TokioFetcher {
    fn default() -> Self {
        Self::new()
    }
}

fn rustls_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[async_trait]
impl Fetcher for TokioFetcher {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        if req.signing.is_some() {
            return Err(CrawlError::fetch(
                "signed crawling requires the io_uring transport",
            ));
        }
        let mut current = req.url.clone();
        for _ in 0..5 {
            if req.public_only {
                oxcrawl_core::screen_public_url(&current)
                    .await
                    .map_err(CrawlError::fetch)?;
            }
            let page = tokio::time::timeout(req.timeout, self.once(&req, &current))
                .await
                .map_err(|_| CrawlError::fetch("timeout"))??;
            if !req.follow_redirects {
                return Ok(page);
            }
            if let Some(next) = redirect_location(page.status, &page.headers, &current) {
                if same_host(&current, &next) {
                    for (name, value) in &page.set_cookies {
                        req.cookies.push(oxcrawl_core::Cookie {
                            name: name.clone(),
                            value: value.clone(),
                            ..oxcrawl_core::Cookie::default()
                        });
                    }
                    req.headers
                        .retain(|(name, _)| !name.eq_ignore_ascii_case("cookie"));
                    if !req.cookies.is_empty() {
                        let cookie = req
                            .cookies
                            .iter()
                            .map(|cookie| format!("{}={}", cookie.name, cookie.value))
                            .collect::<Vec<_>>()
                            .join("; ");
                        req.headers.push(("Cookie".into(), cookie));
                    }
                }
                current = next;
                continue;
            }
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects"))
    }
}

fn same_host(left: &str, right: &str) -> bool {
    match (url::Url::parse(left), url::Url::parse(right)) {
        (Ok(a), Ok(b)) => a.host_str() == b.host_str(),
        _ => false,
    }
}

impl TokioFetcher {
    async fn once(&self, req: &FetchRequest, url: &str) -> Result<FetchedPage, CrawlError> {
        if req.proxy.is_some() {
            return proxy_once(req, url).await;
        }
        let method = http::Method::from_bytes(req.method.as_bytes()).unwrap_or(http::Method::GET);
        let mut builder = Request::builder().method(method).uri(url);
        builder = builder.header("user-agent", &req.user_agent);
        builder = builder.header("accept-encoding", "gzip, deflate, br, zstd");
        for (name, value) in oxcrawl_core::document_request_headers(&req.headers) {
            builder = builder.header(name, value);
        }
        for (k, v) in &req.headers {
            builder = builder.header(k, v);
        }
        let request = builder
            .body(Full::new(Bytes::from(req.body.clone())))
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let status = response.status().as_u16();
        let headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let encoding = header_value(&headers, "content-encoding").map(|s| s.to_string());
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?
            .to_bytes();
        let mut body = decode_full(encoding.as_deref(), &body).unwrap_or_else(|_| body.to_vec());
        let truncated = body.len() > oxcrawl_core::MAX_BODY_BYTES;
        if truncated {
            body.truncate(oxcrawl_core::MAX_BODY_BYTES);
        }
        Ok(page_from(url, status, headers, body, truncated))
    }
}

fn page_from(
    url: &str,
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    truncated: bool,
) -> FetchedPage {
    let set_cookies = headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("set-cookie"))
        .filter_map(|(_, value)| {
            let (name, rest) = value.split_once('=')?;
            let cookie = rest.split(';').next().unwrap_or("").trim().to_string();
            Some((name.trim().to_string(), cookie))
        })
        .collect();
    FetchedPage {
        url: url.to_string(),
        final_url: url.to_string(),
        status,
        headers,
        body,
        set_cookies,
        truncated,
        ..FetchedPage::default()
    }
}

async fn proxy_once(req: &FetchRequest, url: &str) -> Result<FetchedPage, CrawlError> {
    let target = url::Url::parse(url).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?;
    let proxy = req
        .proxy
        .as_ref()
        .ok_or_else(|| CrawlError::fetch("missing proxy"))?;
    let (host, port) = proxy_addr(&proxy.server)?;
    let mut stream = tokio::net::TcpStream::connect((host.as_str(), port))
        .await
        .map_err(|err| CrawlError::fetch(format!("proxy connect: {err}")))?;
    let auth = proxy_authorization(proxy);
    if target.scheme() == "https" {
        let host = target.host_str().unwrap_or("");
        let port = target.port_or_known_default().unwrap_or(443);
        let connect =
            format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n{auth}\r\n");
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        stream
            .write_all(connect.as_bytes())
            .await
            .map_err(CrawlError::Io)?;
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = stream.read(&mut tmp).await.map_err(CrawlError::Io)?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf);
        if !head.contains(" 200 ") {
            return Err(CrawlError::fetch(format!("proxy connect failed: {head}")));
        }
        let name = rustls::pki_types::ServerName::try_from(host.to_string())
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let connector = tokio_rustls::TlsConnector::from(Arc::new(proxy_tls()));
        let tls = connector
            .connect(name, stream)
            .await
            .map_err(|err| CrawlError::fetch(format!("proxy tls: {err}")))?;
        return exchange(tls, req, &target, false).await;
    }
    exchange(stream, req, &target, true).await
}

fn proxy_tls() -> rustls::ClientConfig {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth()
}

fn proxy_addr(server: &str) -> Result<(String, u16), CrawlError> {
    let trimmed = server
        .trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let trimmed = trimmed.split('/').next().unwrap_or(trimmed);
    let (host, port) = trimmed.rsplit_once(':').unwrap_or((trimmed, "80"));
    let port = port
        .parse()
        .map_err(|_| CrawlError::fetch("bad proxy port"))?;
    Ok((host.to_string(), port))
}

fn proxy_authorization(proxy: &oxcrawl_core::ProxyConfig) -> String {
    match (&proxy.username, &proxy.password) {
        (Some(user), Some(pass)) => {
            let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            format!("Proxy-Authorization: Basic {token}\r\n")
        }
        _ => String::new(),
    }
}

async fn exchange<S>(
    mut stream: S,
    req: &FetchRequest,
    target: &url::Url,
    absolute: bool,
) -> Result<FetchedPage, CrawlError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = if absolute {
        target.to_string()
    } else {
        let mut path = target.path().to_string();
        if path.is_empty() {
            path = "/".into();
        }
        if let Some(query) = target.query() {
            path.push('?');
            path.push_str(query);
        }
        path
    };
    let mut head = format!(
        "{} {path} HTTP/1.1\r\nHost: {}\r\nUser-Agent: {}\r\nConnection: close\r\n",
        req.method,
        target.host_str().unwrap_or(""),
        req.user_agent
    );
    for (name, value) in oxcrawl_core::document_request_headers(&req.headers) {
        let wire = match name {
            "accept" => "Accept",
            "accept-language" => "Accept-Language",
            "upgrade-insecure-requests" => "Upgrade-Insecure-Requests",
            other => other,
        };
        head.push_str(wire);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    if !req.body.is_empty() {
        head.push_str(&format!("Content-Length: {}\r\n", req.body.len()));
    }
    for (name, value) in &req.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    stream
        .write_all(head.as_bytes())
        .await
        .map_err(CrawlError::Io)?;
    if !req.body.is_empty() {
        stream.write_all(&req.body).await.map_err(CrawlError::Io)?;
    }
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let mut truncated = false;
    loop {
        let n = stream.read(&mut tmp).await.map_err(CrawlError::Io)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > oxcrawl_core::MAX_BODY_BYTES {
            buf.truncate(oxcrawl_core::MAX_BODY_BYTES);
            truncated = true;
            break;
        }
    }
    let split = buf.windows(4).position(|w| w == b"\r\n\r\n").unwrap_or(0);
    let header_bytes = if split == 0 { &buf[..] } else { &buf[..split] };
    let body = if split == 0 {
        Vec::new()
    } else {
        buf[split + 4..].to_vec()
    };
    let header_text = String::from_utf8_lossy(header_bytes);
    let mut lines = header_text.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(502);
    let headers = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_string(), value.trim().to_string()))
        })
        .collect();
    Ok(page_from(target.as_str(), status, headers, body, truncated))
}
