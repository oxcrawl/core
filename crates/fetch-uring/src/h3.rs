//! HTTP/3 for hosts that already advertised `alt-svc: h3`.
//! A failed handshake or request falls back to the pooled TCP session.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Buf;
use crawl4rs_core::{CrawlError, FetchRequest, FetchedPage};
use crawl4rs_html::decode_full;
use h3::client::SendRequest;
use h3_quinn::OpenStreams;

type H3Send = SendRequest<OpenStreams, bytes::Bytes>;

struct State {
    endpoint: Mutex<Option<quinn::Endpoint>>,
    blocked: Mutex<HashSet<String>>,
    probing: Mutex<HashSet<String>>,
    live: Mutex<HashMap<String, H3Send>>,
}

pub struct H3Pool {
    state: Arc<State>,
}

impl H3Pool {
    pub fn new() -> Self {
        Self {
            state: Arc::new(State {
                endpoint: Mutex::new(None),
                blocked: Mutex::new(HashSet::new()),
                probing: Mutex::new(HashSet::new()),
                live: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Remember `alt-svc: h3` and open the QUIC session off the request path.
    /// A blackholed UDP port must not add a round trip to the TCP fetch.
    pub fn note(&self, host: &str, headers: &[(String, String)], addrs: &[SocketAddr]) {
        let Some(port) = h3_port(headers) else {
            return;
        };
        if self.state.blocked.lock().unwrap().contains(host) {
            return;
        }
        let key = format!("{host}:{port}");
        if self.state.live.lock().unwrap().contains_key(&key) {
            return;
        }
        if !self.state.probing.lock().unwrap().insert(key.clone()) {
            return;
        }
        let Some(mut addr) = addrs
            .iter()
            .copied()
            .find(|addr| addr.is_ipv4())
            .or_else(|| addrs.first().copied())
        else {
            self.state.probing.lock().unwrap().remove(&key);
            return;
        };
        addr.set_port(port);
        let state = self.state.clone();
        let host = host.to_string();
        tokio::spawn(async move {
            if !open_session(&state, &host, port, addr).await {
                state.blocked.lock().unwrap().insert(host);
            }
            state.probing.lock().unwrap().remove(&key);
        });
    }

    pub async fn try_fetch(
        &self,
        req: &FetchRequest,
        url: &url::Url,
        _addrs: &[SocketAddr],
    ) -> Option<FetchedPage> {
        let host = url.host_str()?.to_string();
        let mut send = {
            let live = self.state.live.lock().unwrap();
            live.iter()
                .find(|(key, _)| key.starts_with(&format!("{host}:")))
                .map(|(_, send)| send.clone())?
        };
        match request_page(&mut send, req, url).await {
            Ok(page) => Some(page),
            Err(_) => {
                self.state
                    .live
                    .lock()
                    .unwrap()
                    .retain(|key, _| !key.starts_with(&format!("{host}:")));
                None
            }
        }
    }
}

async fn open_session(state: &State, host: &str, port: u16, addr: SocketAddr) -> bool {
    let Some(endpoint) = endpoint(state) else {
        return false;
    };
    let Ok(connecting) = endpoint.connect(addr, host) else {
        return false;
    };
    let Ok(Ok(conn)) = tokio::time::timeout(Duration::from_millis(400), connecting).await else {
        return false;
    };
    let Ok(Ok((mut driver, send))) = tokio::time::timeout(
        Duration::from_secs(2),
        h3::client::new(h3_quinn::Connection::new(conn)),
    )
    .await
    else {
        return false;
    };
    tokio::spawn(async move {
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    });
    state
        .live
        .lock()
        .unwrap()
        .insert(format!("{host}:{port}"), send);
    true
}

fn endpoint(state: &State) -> Option<quinn::Endpoint> {
    let mut slot = state.endpoint.lock().unwrap();
    if let Some(endpoint) = slot.as_ref() {
        return Some(endpoint.clone());
    }
    let endpoint = open_endpoint().ok()?;
    *slot = Some(endpoint.clone());
    Some(endpoint)
}

fn open_endpoint() -> Result<quinn::Endpoint, CrawlError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut crypto = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"h3".to_vec()];
    let quic = quinn::crypto::rustls::QuicClientConfig::try_from(crypto)
        .map_err(|_| CrawlError::fetch("quic crypto unavailable"))?;
    let mut client = quinn::ClientConfig::new(Arc::new(quic));
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_secs(5)));
    client.transport_config(Arc::new(transport));
    let mut endpoint = quinn::Endpoint::client(SocketAddr::from(([0, 0, 0, 0], 0)))
        .map_err(|err| CrawlError::fetch(err.to_string()))?;
    endpoint.set_default_client_config(client);
    Ok(endpoint)
}

async fn request_page(
    send: &mut H3Send,
    req: &FetchRequest,
    url: &url::Url,
) -> Result<FetchedPage, CrawlError> {
    let mut builder = http::Request::builder()
        .method("GET")
        .uri(url.as_str())
        .header("user-agent", &req.user_agent)
        .header("accept-encoding", "gzip, deflate, br, zstd");
    for (name, value) in crawl4rs_core::document_request_headers(&req.headers) {
        builder = builder.header(name, value);
    }
    for (name, value) in &req.headers {
        builder = builder.header(name, value);
    }
    let request = builder
        .body(())
        .map_err(|err| CrawlError::fetch(err.to_string()))?;
    let mut stream = tokio::time::timeout(Duration::from_secs(3), send.send_request(request))
        .await
        .map_err(|_| CrawlError::fetch("http3 timeout"))?
        .map_err(|err| CrawlError::fetch(err.to_string()))?;
    stream
        .finish()
        .await
        .map_err(|err| CrawlError::fetch(err.to_string()))?;
    let response = tokio::time::timeout(Duration::from_secs(3), stream.recv_response())
        .await
        .map_err(|_| CrawlError::fetch("http3 timeout"))?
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
    let mut body = Vec::new();
    let mut truncated = false;
    loop {
        let chunk = tokio::time::timeout(Duration::from_secs(3), stream.recv_data())
            .await
            .map_err(|_| CrawlError::fetch("http3 timeout"))?
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let Some(mut chunk) = chunk else { break };
        let mut tmp = vec![0u8; chunk.remaining()];
        chunk.copy_to_slice(&mut tmp);
        body.extend_from_slice(&tmp);
        if body.len() >= crawl4rs_core::MAX_BODY_BYTES {
            body.truncate(crawl4rs_core::MAX_BODY_BYTES);
            truncated = true;
            break;
        }
    }
    let encoding = headers.iter().find_map(|(name, value)| {
        name.eq_ignore_ascii_case("content-encoding")
            .then_some(value.as_str())
    });
    let body = decode_full(encoding, &body).unwrap_or(body);
    Ok(FetchedPage {
        url: req.url.clone(),
        final_url: url.to_string(),
        status,
        headers,
        body,
        early_links: Vec::new(),
        screenshot: None,
        pdf: None,
        js_result: None,
        truncated,
        ..FetchedPage::default()
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn parses_cloudflare_alt_svc() {
        let headers = vec![("alt-svc".into(), "h3=\":443\"; ma=86400".into())];
        assert_eq!(super::h3_port(&headers), Some(443));
    }
}

fn h3_port(headers: &[(String, String)]) -> Option<u16> {
    for (name, value) in headers {
        if !name.eq_ignore_ascii_case("alt-svc") {
            continue;
        }
        for part in value.split(',') {
            let part = part.trim();
            let Some(rest) = part.strip_prefix("h3=") else {
                continue;
            };
            let token = rest
                .trim()
                .trim_start_matches('"')
                .split(['"', ';', ' '])
                .next()
                .unwrap_or("")
                .trim();
            let port = token.rsplit(':').next().unwrap_or("").trim();
            if let Ok(port) = port.parse::<u16>() {
                if port != 0 {
                    return Some(port);
                }
            }
        }
    }
    None
}
