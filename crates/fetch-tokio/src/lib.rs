//! Tokio + hyper fallback. Same [`Fetcher`] contract as the io_uring engine,
//! used off Linux and when a ring submission fails.

use async_trait::async_trait;
use bytes::Bytes;
use crawl4rs_core::{header_value, redirect_location, CrawlError, FetchRequest, FetchedPage, Fetcher};
use crawl4rs_html::decode_full;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::sync::Arc;

pub struct TokioFetcher {
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

impl TokioFetcher {
    pub fn new() -> Self {
        let _ = rustls_provider();
        let https = HttpsConnectorBuilder::new()
            .with_webpki_roots()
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
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let mut current = req.url.clone();
        for _ in 0..5 {
            let page = self.once(&req, &current).await?;
            if let Some(next) = redirect_location(page.status, &page.headers, &current) {
                current = next;
                continue;
            }
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects"))
    }
}

impl TokioFetcher {
    async fn once(&self, req: &FetchRequest, url: &str) -> Result<FetchedPage, CrawlError> {
        let mut builder = Request::builder().method("GET").uri(url);
        builder = builder.header("user-agent", &req.user_agent);
        builder = builder.header("accept", "*/*");
        builder = builder.header("accept-encoding", "gzip, deflate, br, zstd");
        for (k, v) in &req.headers {
            builder = builder.header(k, v);
        }
        let request = builder
            .body(Full::new(Bytes::new()))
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
        let body = decode_full(encoding.as_deref(), &body).unwrap_or_else(|_| body.to_vec());
        Ok(FetchedPage {
            url: url.to_string(),
            final_url: url.to_string(),
            status,
            headers,
            body,
            early_links: Vec::new(),
            screenshot: None,
            pdf: None,
            js_result: None,
        })
    }
}

/// Share the client across tasks.
pub type SharedTokio = Arc<TokioFetcher>;
