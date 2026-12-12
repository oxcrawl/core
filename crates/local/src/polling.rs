//! Local HTTP fetch on `compio::net`.
//!
//! The socket and the TLS handshake run on compio. HTML still goes through
//! `oxcrawl-html`. This path does not fetch robots.txt and does not pace
//! hosts. The regional worker does not call this module.

use std::io::{ErrorKind, prelude::*};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use compio::io::{AsyncRead, AsyncWriteExt};
use oxcrawl_core::MAX_BODY_BYTES;
use rustls::ClientConnection;
use url::Url;

use crate::render::html_document;
use crate::{LOCAL_IN_FLIGHT, LocalFetchMode, LocalPage, PageQuery};

/// One local fetch plus the absolute links extracted from its HTML.
pub(crate) struct PageDocument {
    pub page: LocalPage,
    pub links: Vec<String>,
}

const MAX_REDIRECTS: u32 = 5;
const HEADER_LIMIT: usize = 64 * 1024;

struct Got {
    status: u16,
    final_url: String,
    content_type: String,
    body: Vec<u8>,
}

enum GetError {
    Transport(String),
    TooLarge,
}

enum Link {
    Plain(compio::net::TcpStream),
    Tls {
        stream: Box<compio::net::TcpStream>,
        conn: Box<ClientConnection>,
        // Ciphertext `complete_io` has not pulled yet. rustls reads one record
        // at a time; the rest of a socket read stays here.
        pending: Vec<u8>,
        pending_pos: usize,
        eof: bool,
    },
}

pub(crate) async fn fetch_one(query: &PageQuery) -> LocalPage {
    fetch_document(query).await.page
}

pub(crate) async fn fetch_document(query: &PageQuery) -> PageDocument {
    if query.fetch_mode == LocalFetchMode::Browser {
        return crate::browser::render_document(query).await;
    }
    let failed = |code: &str, stage: &str, message: String| PageDocument {
        page: LocalPage::failed(&query.url, code, stage, message),
        links: Vec::new(),
    };
    let page_url = match Url::parse(&query.url) {
        Ok(url) if url.scheme() == "http" || url.scheme() == "https" => url,
        _ => {
            return failed(
                "invalid_url",
                "validation",
                "url must be an http or https URL".into(),
            );
        }
    };
    let budget = Duration::from_millis(query.page_timeout_ms);
    let response = match oxcrawl_async::timeout(
        budget,
        get(&page_url, MAX_REDIRECTS, &query.user_agent),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(GetError::TooLarge)) => {
            return failed(
                "incomplete_body",
                "http",
                "response exceeds the body limit".into(),
            );
        }
        Ok(Err(GetError::Transport(error))) => {
            return failed("fetch_failed", "acquisition", error);
        }
        Err(_) => {
            return failed("fetch_failed", "acquisition", "page fetch timed out".into());
        }
    };
    let (markdown, links) = html_document(
        &query.url,
        &response.final_url,
        response.status,
        &response.content_type,
        &response.body,
    );
    let success = (200..300).contains(&response.status);
    PageDocument {
        page: LocalPage {
            url: query.url.clone(),
            final_url: response.final_url,
            success,
            status_code: Some(response.status),
            markdown,
            failure_code: (!success).then(|| "http_status".to_owned()),
            failure_stage: (!success).then(|| "http".to_owned()),
            message: if success {
                String::new()
            } else {
                format!("HTTP {}", response.status)
            },
        },
        links: if success { links } else { Vec::new() },
    }
}

/// Raw successful body for sitemap documents. Failures stay out of the page budget.
pub(crate) async fn fetch_text(
    url: &str,
    user_agent: &str,
    timeout_ms: u64,
) -> Result<String, String> {
    let url = Url::parse(url).map_err(|error| error.to_string())?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err("url must be an http or https URL".into());
    }
    let budget = Duration::from_millis(timeout_ms);
    let response = oxcrawl_async::timeout(budget, get(&url, MAX_REDIRECTS, user_agent))
        .await
        .map_err(|_| "sitemap fetch timed out".to_owned())?
        .map_err(|error| match error {
            GetError::Transport(error) => error,
            GetError::TooLarge => "response exceeds the body limit".into(),
        })?;
    if !(200..300).contains(&response.status) {
        return Err(format!("HTTP {}", response.status));
    }
    Ok(String::from_utf8_lossy(&response.body).into_owned())
}

pub(crate) async fn fetch_many(queries: &[PageQuery]) -> Vec<LocalPage> {
    if queries.is_empty() {
        return Vec::new();
    }
    let workers = queries.len().clamp(1, LOCAL_IN_FLIGHT);
    let owned: Vec<_> = queries.iter().cloned().enumerate().collect();
    let queue = Arc::new(std::sync::Mutex::new(owned.into_iter()));
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let queue = Arc::clone(&queue);
        handles.push(compio::runtime::spawn(async move {
            let mut done = Vec::new();
            loop {
                let next = queue.lock().expect("polling fetch queue").next();
                let Some((index, query)) = next else {
                    break;
                };
                done.push((index, fetch_one(&query).await));
            }
            done
        }));
    }
    let mut slots = vec![None; queries.len()];
    for handle in handles {
        if let Ok(done) = handle.await {
            for (index, page) in done {
                slots[index] = Some(page);
            }
        }
    }
    slots
        .into_iter()
        .map(|page| {
            page.unwrap_or_else(|| LocalPage::failed("", "fetch_failed", "acquisition", "no page"))
        })
        .collect()
}

enum Job {
    One {
        query: PageQuery,
        reply: tokio::sync::oneshot::Sender<LocalPage>,
    },
    Many {
        queries: Vec<PageQuery>,
        reply: tokio::sync::oneshot::Sender<Vec<LocalPage>>,
    },
    Crawl {
        query: crate::crawl::CrawlQuery,
        page_tx: tokio::sync::mpsc::Sender<LocalPage>,
        done_tx: tokio::sync::oneshot::Sender<crate::crawl::CrawlFinished>,
    },
}

/// Queue of polling fetches. The sockets stay on the compio thread.
/// Callers on the Tokio island only send this handle across threads.
#[derive(Clone)]
pub(crate) struct PollingJobs {
    tx: tokio::sync::mpsc::Sender<Job>,
}

pub(crate) fn start_jobs() -> PollingJobs {
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    compio::runtime::spawn(async move {
        while let Some(job) = rx.recv().await {
            match job {
                Job::One { query, reply } => {
                    compio::runtime::spawn(async move {
                        let _ = reply.send(fetch_one(&query).await);
                    })
                    .detach();
                }
                Job::Many { queries, reply } => {
                    compio::runtime::spawn(async move {
                        let _ = reply.send(fetch_many(&queries).await);
                    })
                    .detach();
                }
                Job::Crawl {
                    query,
                    page_tx,
                    done_tx,
                } => {
                    compio::runtime::spawn(async move {
                        let finished = crate::crawl::execute_crawl(query, page_tx).await;
                        let _ = done_tx.send(finished);
                    })
                    .detach();
                }
            }
        }
    })
    .detach();
    PollingJobs { tx }
}

impl PollingJobs {
    pub(crate) async fn one(&self, query: PageQuery) -> LocalPage {
        let url = query.url.clone();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Job::One {
                query,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return LocalPage::failed(&url, "fetch_failed", "acquisition", "polling fetch stopped");
        }
        reply_rx.await.unwrap_or_else(|_| {
            LocalPage::failed(&url, "fetch_failed", "acquisition", "polling fetch stopped")
        })
    }

    pub(crate) async fn many(&self, queries: Vec<PageQuery>) -> Vec<LocalPage> {
        let label = queries
            .first()
            .map(|query| query.url.clone())
            .unwrap_or_default();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Job::Many {
                queries,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return vec![LocalPage::failed(
                &label,
                "fetch_failed",
                "acquisition",
                "polling fetch stopped",
            )];
        }
        reply_rx.await.unwrap_or_else(|_| {
            vec![LocalPage::failed(
                &label,
                "fetch_failed",
                "acquisition",
                "polling fetch stopped",
            )]
        })
    }

    pub(crate) async fn begin_crawl(
        &self,
        query: crate::crawl::CrawlQuery,
    ) -> (
        tokio::sync::mpsc::Receiver<LocalPage>,
        tokio::sync::oneshot::Receiver<crate::crawl::CrawlFinished>,
    ) {
        let (page_tx, page_rx) = tokio::sync::mpsc::channel(32);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let _ = self
            .tx
            .send(Job::Crawl {
                query,
                page_tx,
                done_tx,
            })
            .await;
        (page_rx, done_rx)
    }
}

pub(crate) async fn http_get(url: &str) -> Result<String, String> {
    let url = Url::parse(url).map_err(|error| error.to_string())?;
    match get(&url, 0, "oxcrawl_local").await {
        Ok(got) if (200..300).contains(&got.status) => {
            Ok(String::from_utf8_lossy(&got.body).into_owned())
        }
        Ok(got) => Err(format!("HTTP {}", got.status)),
        Err(GetError::Transport(error)) => Err(error),
        Err(GetError::TooLarge) => Err("response exceeds the body limit".into()),
    }
}

/// Sequential visible-text fetch used by `oxcrawl-local bench`.
pub async fn visible_text(query: &PageQuery) -> Result<String, String> {
    let page_url = Url::parse(&query.url).map_err(|error| error.to_string())?;
    if page_url.scheme() != "http" && page_url.scheme() != "https" {
        return Err("url must be an http or https URL".into());
    }
    let budget = Duration::from_millis(query.page_timeout_ms);
    let response = oxcrawl_async::timeout(budget, get(&page_url, MAX_REDIRECTS, &query.user_agent))
        .await
        .map_err(|_| "page fetch timed out".to_owned())?
        .map_err(|error| match error {
            GetError::Transport(error) => error,
            GetError::TooLarge => "response exceeds the body limit".into(),
        })?;
    Ok(strip_tags(&response.body))
}

pub fn strip_tags(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut out = String::new();
    let mut tag = false;
    let mut skip = false;
    let mut index = 0;
    while index < text.len() {
        if !skip
            && (bytes[index..].starts_with(b"<script") || bytes[index..].starts_with(b"<style"))
        {
            skip = true;
        }
        if skip
            && (bytes[index..].starts_with(b"</script") || bytes[index..].starts_with(b"</style"))
        {
            skip = false;
            tag = true;
        }
        let ch = text[index..].chars().next().unwrap();
        if !skip {
            if ch == '<' {
                tag = true;
            } else if ch == '>' {
                tag = false;
                out.push(' ');
            } else if !tag {
                out.push(ch);
            }
        }
        index += ch.len_utf8();
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

async fn get(url: &Url, redirects_left: u32, user_agent: &str) -> Result<Got, GetError> {
    let tls = tls_config();
    get_with(url, redirects_left, user_agent, &tls).await
}

async fn get_with(
    url: &Url,
    redirects_left: u32,
    user_agent: &str,
    tls: &Arc<rustls::ClientConfig>,
) -> Result<Got, GetError> {
    let host = url
        .host_str()
        .ok_or_else(|| GetError::Transport("url has no host".into()))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| GetError::Transport("url has no port".into()))?;
    let mut stream = compio::net::TcpStream::connect((host.to_owned(), port))
        .await
        .map_err(|error| GetError::Transport(error.to_string()))?;
    let mut link = if url.scheme() == "https" {
        let server_name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|_| GetError::Transport(format!("invalid TLS server name {host}")))?;
        let mut conn = ClientConnection::new(Arc::clone(tls), server_name)
            .map_err(|error| GetError::Transport(error.to_string()))?;
        let mut pending = Vec::new();
        let mut pending_pos = 0;
        let mut eof = false;
        handshake(
            &mut stream,
            &mut conn,
            &mut pending,
            &mut pending_pos,
            &mut eof,
        )
        .await
        .map_err(|error| GetError::Transport(error.to_string()))?;
        Link::Tls {
            stream: Box::new(stream),
            conn: Box::new(conn),
            pending,
            pending_pos,
            eof,
        }
    } else {
        Link::Plain(stream)
    };
    let request = request_bytes(url, user_agent);
    link.write_all(&request)
        .await
        .map_err(|error| GetError::Transport(error.to_string()))?;
    let (status, headers, body) = read_response(&mut link).await?;
    if matches!(status, 301 | 302 | 303 | 307 | 308) {
        if redirects_left == 0 {
            return Err(GetError::Transport("too many redirects".into()));
        }
        let location = header_value(&headers, "location")
            .ok_or_else(|| GetError::Transport("redirect has no location".into()))?;
        let next = resolve_location(url, location)?;
        if next.scheme() != "http" && next.scheme() != "https" {
            return Err(GetError::Transport("redirect left http".into()));
        }
        return Box::pin(get_with(&next, redirects_left - 1, user_agent, tls)).await;
    }
    let content_type = header_value(&headers, "content-type")
        .unwrap_or("")
        .to_owned();
    Ok(Got {
        status,
        final_url: url.to_string(),
        content_type,
        body,
    })
}

fn tls_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let mut config = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        })
        .clone()
}

fn request_bytes(url: &Url, agent: &str) -> Vec<u8> {
    let target = match url.query() {
        Some(query) if !url.path().is_empty() => format!("{}?{query}", url.path()),
        Some(query) => format!("/?{query}"),
        None if url.path().is_empty() => "/".to_owned(),
        None => url.path().to_owned(),
    };
    format!(
        "GET {target} HTTP/1.1\r\nHost: {}\r\nUser-Agent: {agent}\r\nAccept: text/html,application/xhtml+xml,text/plain;q=0.8,*/*;q=0.5\r\nConnection: close\r\n\r\n",
        host_header(url)
    )
    .into_bytes()
}

fn host_header(url: &Url) -> String {
    let host = url.host_str().unwrap_or("");
    let port = url.port_or_known_default().unwrap_or(80);
    let default_port =
        (url.scheme() == "https" && port == 443) || (url.scheme() == "http" && port == 80);
    let bracketed = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    if default_port {
        bracketed
    } else {
        format!("{bracketed}:{port}")
    }
}

fn resolve_location(current: &Url, location: &str) -> Result<Url, GetError> {
    if let Ok(url) = Url::parse(location) {
        return Ok(url);
    }
    current
        .join(location)
        .map_err(|error| GetError::Transport(error.to_string()))
}

async fn read_response(link: &mut Link) -> Result<(u16, Vec<(String, String)>, Vec<u8>), GetError> {
    let mut raw = Vec::new();
    let header_end = loop {
        if let Some(end) = header_split(&raw) {
            break end;
        }
        if raw.len() >= HEADER_LIMIT {
            return Err(GetError::Transport("response headers are too large".into()));
        }
        let read = link
            .read_some(&mut raw, HEADER_LIMIT)
            .await
            .map_err(|error| GetError::Transport(error.to_string()))?;
        if read == 0 {
            return Err(GetError::Transport(
                "connection closed before the response headers".into(),
            ));
        }
    };
    let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(parse_status)
        .ok_or_else(|| GetError::Transport("response status line is invalid".into()))?;
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    raw.drain(..header_end + 4);
    let body = if header_is(&headers, "transfer-encoding", "chunked") {
        read_chunks(link, raw).await?
    } else if let Some(length) = content_length(&headers)? {
        read_length(link, raw, length).await?
    } else {
        read_until_close(link, raw).await?
    };
    Ok((status, headers, body))
}

fn header_split(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_status(line: &str) -> Option<u16> {
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse().ok()
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(header, _)| header == name)
        .map(|(_, value)| value.as_str())
}

fn header_is(headers: &[(String, String)], name: &str, needle: &str) -> bool {
    header_value(headers, name)
        .map(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(needle))
        })
        .unwrap_or(false)
}

fn content_length(headers: &[(String, String)]) -> Result<Option<usize>, GetError> {
    let Some(value) = header_value(headers, "content-length") else {
        return Ok(None);
    };
    let length = value
        .parse::<usize>()
        .map_err(|_| GetError::Transport("content-length is invalid".into()))?;
    if length > MAX_BODY_BYTES {
        return Err(GetError::TooLarge);
    }
    Ok(Some(length))
}

async fn read_length(
    link: &mut Link,
    mut body: Vec<u8>,
    length: usize,
) -> Result<Vec<u8>, GetError> {
    while body.len() < length {
        let read = link
            .read_some(&mut body, length)
            .await
            .map_err(|error| GetError::Transport(error.to_string()))?;
        if read == 0 {
            return Err(GetError::Transport(
                "connection closed before the response body".into(),
            ));
        }
    }
    body.truncate(length);
    Ok(body)
}

async fn read_until_close(link: &mut Link, mut body: Vec<u8>) -> Result<Vec<u8>, GetError> {
    loop {
        if body.len() > MAX_BODY_BYTES {
            return Err(GetError::TooLarge);
        }
        let read = link
            .read_some(&mut body, MAX_BODY_BYTES + 1)
            .await
            .map_err(|error| GetError::Transport(error.to_string()))?;
        if read == 0 {
            return Ok(body);
        }
    }
}

async fn read_chunks(link: &mut Link, mut raw: Vec<u8>) -> Result<Vec<u8>, GetError> {
    let mut decoded = Vec::new();
    loop {
        let Some(line_end) = raw.windows(2).position(|window| window == b"\r\n") else {
            if raw.len() > HEADER_LIMIT {
                return Err(GetError::Transport("chunk size is too large".into()));
            }
            let read = link
                .read_some(&mut raw, MAX_BODY_BYTES + 1)
                .await
                .map_err(|error| GetError::Transport(error.to_string()))?;
            if read == 0 {
                return Err(GetError::Transport("chunked body ended early".into()));
            }
            continue;
        };
        let size_text = std::str::from_utf8(&raw[..line_end]).unwrap_or("");
        let size_text = size_text.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| GetError::Transport("chunk size is invalid".into()))?;
        raw.drain(..line_end + 2);
        if size == 0 {
            return Ok(decoded);
        }
        if decoded.len().saturating_add(size) > MAX_BODY_BYTES {
            return Err(GetError::TooLarge);
        }
        while raw.len() < size + 2 {
            let read = link
                .read_some(&mut raw, MAX_BODY_BYTES + 1)
                .await
                .map_err(|error| GetError::Transport(error.to_string()))?;
            if read == 0 {
                return Err(GetError::Transport("chunked body ended early".into()));
            }
        }
        decoded.extend_from_slice(&raw[..size]);
        raw.drain(..size + 2);
    }
}

impl Link {
    async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => {
                let written = stream.write_all(data.to_vec()).await;
                written.0
            }
            Self::Tls {
                stream,
                conn,
                pending,
                pending_pos,
                eof,
            } => write_plain(stream, conn, pending, pending_pos, eof, data).await,
        }
    }

    async fn read_some(&mut self, out: &mut Vec<u8>, limit: usize) -> std::io::Result<usize> {
        if out.len() >= limit {
            return Ok(0);
        }
        match self {
            Self::Plain(stream) => {
                let room = (limit - out.len()).min(16 * 1024);
                let buf = vec![0u8; room];
                let read = stream.read(buf).await;
                let buf = read.1;
                let read = read.0?;
                out.extend_from_slice(&buf[..read]);
                Ok(read)
            }
            Self::Tls {
                stream,
                conn,
                pending,
                pending_pos,
                eof,
            } => read_plain(stream, conn, pending, pending_pos, eof, out, limit).await,
        }
    }
}

async fn handshake(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
    eof: &mut bool,
) -> std::io::Result<()> {
    while conn.is_handshaking() {
        drive(stream, conn, pending, pending_pos, eof).await?;
    }
    Ok(())
}

async fn write_plain(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
    eof: &mut bool,
    mut data: &[u8],
) -> std::io::Result<()> {
    while !data.is_empty() {
        match Write::write(&mut conn.writer(), data) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::WriteZero,
                    "tls writer closed",
                ));
            }
            Ok(written) => data = &data[written..],
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
        drive(stream, conn, pending, pending_pos, eof).await?;
    }
    while conn.wants_write() {
        drive(stream, conn, pending, pending_pos, eof).await?;
    }
    Ok(())
}

async fn read_plain(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
    eof: &mut bool,
    out: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<usize> {
    let before = out.len();
    loop {
        drain_plain_into(conn, out, limit)?;
        if out.len() > before || out.len() >= limit {
            return Ok(out.len() - before);
        }
        if *eof && !conn.wants_read() {
            return Ok(out.len() - before);
        }
        drive(stream, conn, pending, pending_pos, eof).await?;
    }
}

/// One step of [`ClientConnection::complete_io`]. Socket reads and writes stay
/// on compio; rustls decides how much ciphertext belongs in one record.
async fn drive(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
    eof: &mut bool,
) -> std::io::Result<()> {
    loop {
        let mut outbound = Vec::new();
        let stepped = {
            let mut io = TlsIo {
                inbound: pending,
                inbound_pos: pending_pos,
                eof: *eof,
                outbound: &mut outbound,
            };
            conn.complete_io(&mut io)
        };
        if !outbound.is_empty() {
            let written = stream.write_all(outbound).await;
            written.0?;
        }
        match stepped {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                if *eof && *pending_pos >= pending.len() {
                    return Err(std::io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "tls connection closed",
                    ));
                }
                pull(stream, pending, pending_pos, eof).await?;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn pull(
    stream: &mut compio::net::TcpStream,
    pending: &mut Vec<u8>,
    pending_pos: &mut usize,
    eof: &mut bool,
) -> std::io::Result<()> {
    if *pending_pos < pending.len() {
        return Ok(());
    }
    if *eof {
        return Err(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "tls connection closed",
        ));
    }
    let buf = vec![0u8; 16 * 1024];
    let read = stream.read(buf).await;
    let buf = read.1;
    let read = read.0?;
    pending.clear();
    *pending_pos = 0;
    if read == 0 {
        *eof = true;
        return Ok(());
    }
    pending.extend_from_slice(&buf[..read]);
    Ok(())
}

struct TlsIo<'a> {
    inbound: &'a [u8],
    inbound_pos: &'a mut usize,
    eof: bool,
    outbound: &'a mut Vec<u8>,
}

impl Read for TlsIo<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let rest = self.inbound.len().saturating_sub(*self.inbound_pos);
        if rest == 0 {
            if self.eof {
                return Ok(0);
            }
            return Err(ErrorKind::WouldBlock.into());
        }
        let read = buf.len().min(rest);
        let start = *self.inbound_pos;
        buf[..read].copy_from_slice(&self.inbound[start..start + read]);
        *self.inbound_pos += read;
        Ok(read)
    }
}

impl Write for TlsIo<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.outbound.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn drain_plain_into(
    conn: &mut ClientConnection,
    out: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<()> {
    let mut buf = [0u8; 8192];
    loop {
        if out.len() >= limit {
            return Ok(());
        }
        let room = (limit - out.len()).min(buf.len());
        match Read::read(&mut conn.reader(), &mut buf[..room]) {
            Ok(0) => return Ok(()),
            Ok(read) => out.extend_from_slice(&buf[..read]),
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn runtime() -> compio::runtime::Runtime {
        compio::runtime::Runtime::new().expect("compio runtime")
    }

    fn serve_html(port_slot: std::sync::mpsc::Sender<u16>, hold: bool) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        port_slot
            .send(listener.local_addr().unwrap().port())
            .unwrap();
        let state = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while request.len() < 8192 {
                    if std::io::Read::read(&mut stream, &mut byte).ok() != Some(1) {
                        break;
                    }
                    request.push(byte[0]);
                    if request.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                if hold {
                    let (lock, cvar) = &*state;
                    let mut arrived = lock.lock().expect("arrival lock");
                    *arrived += 1;
                    if *arrived >= 2 {
                        cvar.notify_all();
                    } else {
                        let (guard, _) = cvar
                            .wait_timeout(arrived, Duration::from_secs(3))
                            .expect("arrival wait");
                        drop(guard);
                    }
                }
                let body =
                    b"<html><body><h1>Local page</h1><p>Integration</p></body></html>".as_slice();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut stream, header.as_bytes());
                let _ = std::io::Write::write_all(&mut stream, body);
            });
        }
    }

    #[test]
    fn polling_fetch_returns_markdown() {
        let (port_tx, port_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || serve_html(port_tx, false));
        let port = port_rx.recv().unwrap();
        let page = runtime().block_on(fetch_one(&PageQuery {
            url: format!("http://127.0.0.1:{port}/"),
            page_timeout_ms: 5_000,
            ..PageQuery::plain()
        }));
        assert!(page.success, "{page:?}");
        assert!(page.markdown.contains("Integration"), "{}", page.markdown);
    }

    #[test]
    fn polling_batch_overlaps_one_host() {
        let (port_tx, port_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || serve_html(port_tx, true));
        let port = port_rx.recv().unwrap();
        let started = Instant::now();
        let pages = runtime().block_on(fetch_many(&[
            PageQuery {
                url: format!("http://127.0.0.1:{port}/one"),
                page_timeout_ms: 5_000,
                ..PageQuery::plain()
            },
            PageQuery {
                url: format!("http://127.0.0.1:{port}/two"),
                page_timeout_ms: 5_000,
                ..PageQuery::plain()
            },
        ]));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "elapsed {:?}",
            started.elapsed()
        );
        assert_eq!(pages.len(), 2);
        assert!(pages.iter().all(|page| page.success), "{pages:?}");
        assert!(
            pages
                .iter()
                .all(|page| page.markdown.contains("Integration"))
        );
    }

    #[test]
    fn tls_fetch_reads_a_record_split_across_socket_reads() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let key = rcgen::KeyPair::generate().expect("key");
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                std::net::Ipv4Addr::LOCALHOST,
            )));
        let cert = params.self_signed(&key).expect("cert");
        let cert_der = cert.der().clone();
        let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()),
        );
        let mut server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("server config");
        server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let server_config = Arc::new(server_config);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der).expect("root");
        let mut client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        client_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let client_config = Arc::new(client_config);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            stream.set_nodelay(true).expect("nodelay");
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .expect("read timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .expect("write timeout");
            let mut conn = rustls::ServerConnection::new(server_config).expect("server conn");
            let mut plain = Vec::new();
            while !plain.windows(4).any(|window| window == b"\r\n\r\n") {
                while conn.wants_write() {
                    let mut cipher = Vec::new();
                    conn.write_tls(&mut cipher).expect("server write_tls");
                    std::io::Write::write_all(&mut stream, &cipher).expect("server write");
                }
                let mut buf = [0u8; 4096];
                let read = std::io::Read::read(&mut stream, &mut buf).expect("server read");
                assert!(read > 0, "client closed during handshake");
                let mut incoming = &buf[..read];
                conn.read_tls(&mut incoming).expect("server read_tls");
                conn.process_new_packets().expect("server packets");
                let mut tmp = [0u8; 4096];
                loop {
                    match std::io::Read::read(&mut conn.reader(), &mut tmp) {
                        Ok(0) => break,
                        Ok(n) => plain.extend_from_slice(&tmp[..n]),
                        Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                        Err(error) => panic!("server plaintext: {error}"),
                    }
                }
            }
            let mut body = b"<html><body><p>Split record</p>".to_vec();
            body.extend(std::iter::repeat(b'x').take(48 * 1024));
            body.extend_from_slice(b"</body></html>");
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            std::io::Write::write_all(&mut conn.writer(), header.as_bytes()).expect("header");
            std::io::Write::write_all(&mut conn.writer(), &body).expect("body");
            let mut cipher = Vec::new();
            while conn.wants_write() {
                conn.write_tls(&mut cipher).expect("response tls");
            }
            assert!(cipher.len() > 8, "response record is too small");
            std::io::Write::write_all(&mut stream, &cipher[..8]).expect("partial record");
            std::io::Write::flush(&mut stream).expect("flush");
            std::thread::sleep(Duration::from_millis(200));
            std::io::Write::write_all(&mut stream, &cipher[8..]).expect("rest of record");
        });

        let url = Url::parse(&format!("https://127.0.0.1:{port}/")).expect("url");
        let got = runtime().block_on(get_with(
            &url,
            MAX_REDIRECTS,
            "oxcrawl_local",
            &client_config,
        ));
        let got = match got {
            Ok(got) => got,
            Err(GetError::Transport(error)) => panic!("{error}"),
            Err(GetError::TooLarge) => panic!("body too large"),
        };
        assert_eq!(got.status, 200);
        assert!(
            got.body
                .windows(b"Split record".len())
                .any(|window| window == b"Split record"),
            "body {:?}",
            String::from_utf8_lossy(&got.body)
        );
    }

    #[test]
    fn visible_text_drops_tags_and_scripts() {
        let text =
            strip_tags(b"<html><script>secret</script><body><h1>Hello</h1> world</body></html>");
        assert!(text.contains("Hello"));
        assert!(text.contains("world"));
        assert!(!text.contains("secret"));
        assert!(!text.contains('<'));
    }
}
