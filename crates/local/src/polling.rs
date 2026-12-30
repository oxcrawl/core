//! Local HTTP fetch on `compio::net`.
//!
//! The socket and the TLS handshake run on compio. HTML still goes through
//! `oxcrawl-html`. This path does not fetch robots.txt and does not pace
//! hosts. The regional worker does not call this module.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{ErrorKind, prelude::*};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::ToSocketAddrsAsync;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use oxcrawl_core::MAX_BODY_BYTES;
use rustls::ClientConnection;
use url::Url;

use crate::render::html_document;
use crate::timing::{HttpHopTiming, PageTiming, ProgressTx, elapsed_ms, emit_stage};
use crate::{LOCAL_IN_FLIGHT, LocalFetchMode, LocalPage, PageQuery};

/// One local fetch plus the absolute links extracted from its HTML.
pub(crate) struct PageDocument {
    pub page: LocalPage,
    pub links: Vec<String>,
}

const MAX_REDIRECTS: u32 = 5;
const HEADER_LIMIT: usize = 64 * 1024;
const POOL_IDLE_TTL: Duration = Duration::from_secs(30);
const POOL_MAX_PER_ORIGIN: usize = 16;
const POOL_MAX_TOTAL: usize = 64;
const DNS_CACHE_TTL: Duration = Duration::from_secs(60);
const DNS_CACHE_MAX: usize = 256;
const HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(150);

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
        pending_plain: Vec<u8>,
        tls_eof: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OriginKey {
    is_https: bool,
    host: String,
    port: u16,
}

struct PooledLink {
    link: Link,
    idle_since: Instant,
}

#[derive(Default)]
struct ConnPool {
    by_origin: HashMap<OriginKey, Vec<PooledLink>>,
    total: usize,
}

impl ConnPool {
    fn take(&mut self, key: &OriginKey) -> Option<Link> {
        let now = Instant::now();
        let entries = self.by_origin.get_mut(key)?;
        while let Some(entry) = entries.pop() {
            self.total = self.total.saturating_sub(1);
            if now.duration_since(entry.idle_since) < POOL_IDLE_TTL {
                if entries.is_empty() {
                    self.by_origin.remove(key);
                }
                return Some(entry.link);
            }
        }
        self.by_origin.remove(key);
        None
    }

    fn put(&mut self, key: OriginKey, link: Link) {
        if !link.is_reusable() {
            return;
        }
        let now = Instant::now();
        self.evict_expired(now);
        if self.total >= POOL_MAX_TOTAL {
            return;
        }
        let entries = self.by_origin.entry(key).or_default();
        if entries.len() >= POOL_MAX_PER_ORIGIN {
            return;
        }
        entries.push(PooledLink {
            link,
            idle_since: now,
        });
        self.total += 1;
    }

    fn evict_expired(&mut self, now: Instant) {
        self.by_origin.retain(|_, entries| {
            let before = entries.len();
            entries.retain(|entry| now.duration_since(entry.idle_since) < POOL_IDLE_TTL);
            self.total = self.total.saturating_sub(before - entries.len());
            !entries.is_empty()
        });
    }
}

struct DnsEntry {
    addrs: Vec<SocketAddr>,
    resolved_at: Instant,
}

thread_local! {
    static CONN_POOL: RefCell<ConnPool> = RefCell::new(ConnPool::default());
    static DNS_CACHE: RefCell<HashMap<(String, u16), DnsEntry>> = RefCell::new(HashMap::new());
}

pub(crate) async fn fetch_one(query: &PageQuery) -> LocalPage {
    fetch_document_with_progress(query, None).await.page
}

pub(crate) async fn fetch_one_with_progress(
    query: &PageQuery,
    progress: Option<ProgressTx>,
) -> LocalPage {
    fetch_document_with_progress(query, progress).await.page
}

pub(crate) async fn fetch_document_with_progress(
    query: &PageQuery,
    progress: Option<ProgressTx>,
) -> PageDocument {
    if query.fetch_mode == LocalFetchMode::Browser {
        return crate::browser::render_document_with_progress(query, progress.as_ref()).await;
    }
    let started = Instant::now();
    let failed = |code: &str, stage: &str, message: String, hops: Vec<HttpHopTiming>| {
        let mut page = LocalPage::failed(&query.url, code, stage, message);
        page.timing = Some(PageTiming::from_http_hops(
            hops,
            None,
            0,
            0,
            0,
            elapsed_ms(started),
        ));
        PageDocument {
            page,
            links: Vec::new(),
        }
    };
    let page_url = match Url::parse(&query.url) {
        Ok(url) if url.scheme() == "http" || url.scheme() == "https" => url,
        _ => {
            return failed(
                "invalid_url",
                "validation",
                "url must be an http or https URL".into(),
                Vec::new(),
            );
        }
    };
    let budget = Duration::from_millis(query.page_timeout_ms);
    let mut hops = Vec::new();
    let response = match oxcrawl_async::timeout(
        budget,
        request_timed(
            "GET",
            &page_url,
            MAX_REDIRECTS,
            &query.user_agent,
            &mut hops,
            started,
            progress.as_ref(),
        ),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(GetError::TooLarge)) => {
            return failed(
                "incomplete_body",
                "http",
                "response exceeds the body limit".into(),
                hops,
            );
        }
        Ok(Err(GetError::Transport(error))) => {
            return failed("fetch_failed", "acquisition", error, hops);
        }
        Err(_) => {
            return failed(
                "fetch_failed",
                "acquisition",
                "page fetch timed out".into(),
                hops,
            );
        }
    };
    let response_bytes = response.body.len();
    let parse_started = Instant::now();
    let (markdown, links) = html_document(
        &query.url,
        &response.final_url,
        response.status,
        &response.content_type,
        &response.body,
    );
    let html_parse_ms = elapsed_ms(parse_started);
    emit_stage(
        progress.as_ref(),
        &response.final_url,
        "html_parse",
        started,
        html_parse_ms,
        Some(format!(
            "{} bytes markdown, {} links",
            markdown.len(),
            links.len()
        )),
    );
    let success = (200..300).contains(&response.status);
    let timing = PageTiming::from_http_hops(
        hops,
        Some(html_parse_ms),
        response_bytes,
        markdown.len(),
        links.len(),
        elapsed_ms(started),
    );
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
            timing: Some(timing),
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

pub(crate) async fn fetch_many(
    queries: &[PageQuery],
    stats: Option<Arc<crate::LocalStats>>,
) -> Vec<(LocalPage, u64)> {
    if queries.is_empty() {
        return Vec::new();
    }
    let workers = queries.len().clamp(1, LOCAL_IN_FLIGHT);
    let owned: Vec<_> = queries.iter().cloned().enumerate().collect();
    let queue = Arc::new(std::sync::Mutex::new(owned.into_iter()));
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let queue = Arc::clone(&queue);
        let stats = stats.clone();
        handles.push(compio::runtime::spawn(async move {
            let mut done = Vec::new();
            loop {
                let next = queue.lock().expect("polling fetch queue").next();
                let Some((index, query)) = next else {
                    break;
                };
                let started = Instant::now();
                let _guard = stats.as_deref().map(crate::LocalStats::start_fetch);
                let page = fetch_one(&query).await;
                let duration_ms = started.elapsed().as_millis() as u64;
                done.push((index, (page, duration_ms)));
            }
            done
        }));
    }
    let mut slots = vec![None; queries.len()];
    for handle in handles {
        if let Ok(done) = handle.await {
            for (index, item) in done {
                slots[index] = Some(item);
            }
        }
    }
    slots
        .into_iter()
        .map(|item| {
            item.unwrap_or_else(|| {
                (
                    LocalPage::failed("", "fetch_failed", "acquisition", "no page"),
                    0,
                )
            })
        })
        .collect()
}

enum Job {
    One {
        query: PageQuery,
        enqueued_at: Instant,
        progress: Option<ProgressTx>,
        reply: tokio::sync::oneshot::Sender<LocalPage>,
    },
    Many {
        queries: Vec<PageQuery>,
        stats: Option<Arc<crate::LocalStats>>,
        reply: tokio::sync::oneshot::Sender<Vec<(LocalPage, u64)>>,
    },
    Crawl {
        query: crate::crawl::CrawlQuery,
        page_tx: tokio::sync::mpsc::Sender<crate::crawl::CrawlPageEvent>,
        progress: Option<ProgressTx>,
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
                Job::One {
                    query,
                    enqueued_at,
                    progress,
                    reply,
                } => {
                    compio::runtime::spawn(async move {
                        let queue_wait_ms = elapsed_ms(enqueued_at);
                        let mut page = fetch_one_with_progress(&query, progress).await;
                        if let Some(timing) = page.timing.as_mut() {
                            timing.queue_wait_ms = queue_wait_ms;
                            timing.total_ms =
                                crate::timing::round_tenths(timing.total_ms + queue_wait_ms);
                        }
                        let _ = reply.send(page);
                    })
                    .detach();
                }
                Job::Many {
                    queries,
                    stats,
                    reply,
                } => {
                    compio::runtime::spawn(async move {
                        let _ = reply.send(fetch_many(&queries, stats).await);
                    })
                    .detach();
                }
                Job::Crawl {
                    query,
                    page_tx,
                    progress,
                    done_tx,
                } => {
                    compio::runtime::spawn(async move {
                        let finished = crate::crawl::execute_crawl(query, page_tx, progress).await;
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
    pub(crate) async fn one_with_progress(
        &self,
        query: PageQuery,
        progress: Option<ProgressTx>,
    ) -> LocalPage {
        let url = query.url.clone();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Job::One {
                query,
                enqueued_at: Instant::now(),
                progress,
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

    pub(crate) async fn many(
        &self,
        queries: Vec<PageQuery>,
        stats: Option<Arc<crate::LocalStats>>,
    ) -> Vec<(LocalPage, u64)> {
        let label = queries
            .first()
            .map(|query| query.url.clone())
            .unwrap_or_default();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        if self
            .tx
            .send(Job::Many {
                queries,
                stats,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return vec![(
                LocalPage::failed(
                    &label,
                    "fetch_failed",
                    "acquisition",
                    "polling fetch stopped",
                ),
                0,
            )];
        }
        reply_rx.await.unwrap_or_else(|_| {
            vec![(
                LocalPage::failed(
                    &label,
                    "fetch_failed",
                    "acquisition",
                    "polling fetch stopped",
                ),
                0,
            )]
        })
    }

    pub(crate) async fn begin_crawl(
        &self,
        query: crate::crawl::CrawlQuery,
        progress: Option<ProgressTx>,
    ) -> (
        tokio::sync::mpsc::Receiver<crate::crawl::CrawlPageEvent>,
        tokio::sync::oneshot::Receiver<crate::crawl::CrawlFinished>,
    ) {
        let (page_tx, page_rx) = tokio::sync::mpsc::channel(32);
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let _ = self
            .tx
            .send(Job::Crawl {
                query,
                page_tx,
                progress,
                done_tx,
            })
            .await;
        (page_rx, done_rx)
    }
}

pub(crate) async fn http_get(url: &str) -> Result<String, String> {
    http_method("GET", url).await
}

pub(crate) async fn http_put(url: &str) -> Result<String, String> {
    http_method("PUT", url).await
}

async fn http_method(method: &str, url: &str) -> Result<String, String> {
    let url = Url::parse(url).map_err(|error| error.to_string())?;
    match request(method, &url, 0, "oxcrawl_local").await {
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
    request("GET", url, redirects_left, user_agent).await
}

async fn request(
    method: &str,
    url: &Url,
    redirects_left: u32,
    user_agent: &str,
) -> Result<Got, GetError> {
    let mut hops = Vec::new();
    request_timed(
        method,
        url,
        redirects_left,
        user_agent,
        &mut hops,
        Instant::now(),
        None,
    )
    .await
}

async fn resolve_addrs(host: &str, port: u16) -> Result<Vec<SocketAddr>, GetError> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let key = (host.to_ascii_lowercase(), port);
    let cached = DNS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(entry) = cache.get(&key) {
            if entry.resolved_at.elapsed() < DNS_CACHE_TTL {
                return Some(entry.addrs.clone());
            }
            cache.remove(&key);
        }
        None
    });
    if let Some(addrs) = cached {
        return Ok(addrs);
    }
    let resolved: Vec<SocketAddr> = (host, port)
        .to_socket_addrs_async()
        .await
        .map_err(|error| GetError::Transport(error.to_string()))?
        .collect();
    if resolved.is_empty() {
        return Err(GetError::Transport(format!(
            "no addresses resolved for {host}"
        )));
    }
    let addrs = interleave_addrs(resolved);
    DNS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= DNS_CACHE_MAX {
            let now = Instant::now();
            cache.retain(|_, entry| now.duration_since(entry.resolved_at) < DNS_CACHE_TTL);
            if cache.len() >= DNS_CACHE_MAX {
                cache.clear();
            }
        }
        cache.insert(
            key,
            DnsEntry {
                addrs: addrs.clone(),
                resolved_at: Instant::now(),
            },
        );
    });
    Ok(addrs)
}

fn invalidate_dns(host: &str, port: u16) {
    let key = (host.to_ascii_lowercase(), port);
    DNS_CACHE.with(|cache| {
        cache.borrow_mut().remove(&key);
    });
}

/// Interleaves IPv4 and IPv6 addresses so Happy Eyeballs tries both families quickly.
fn interleave_addrs(addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let mut v4 = Vec::new();
    let mut v6 = Vec::new();
    let first_is_v6 = addrs.first().is_some_and(SocketAddr::is_ipv6);
    for addr in addrs {
        if addr.is_ipv6() {
            v6.push(addr);
        } else {
            v4.push(addr);
        }
    }
    let (mut primary, mut secondary) = if first_is_v6 { (v6, v4) } else { (v4, v6) };
    let mut out = Vec::with_capacity(primary.len() + secondary.len());
    let mut i = 0;
    while i < primary.len() || i < secondary.len() {
        if i < primary.len() {
            out.push(primary[i]);
        }
        if i < secondary.len() {
            out.push(secondary[i]);
        }
        i += 1;
    }
    primary.clear();
    secondary.clear();
    out
}

async fn connect_tcp(host: &str, port: u16) -> Result<compio::net::TcpStream, GetError> {
    let addrs = resolve_addrs(host, port).await?;
    if addrs.len() == 1 {
        return compio::net::TcpStream::connect(addrs[0])
            .await
            .map_err(|error| {
                invalidate_dns(host, port);
                GetError::Transport(error.to_string())
            });
    }
    let candidates: Vec<SocketAddr> = addrs.into_iter().take(4).collect();
    let mut pending = FuturesUnordered::new();
    let mut next_idx = 0usize;
    let mut last_error: Option<String> = None;

    pending.push(compio::net::TcpStream::connect(candidates[next_idx]));
    next_idx += 1;

    while !pending.is_empty() || next_idx < candidates.len() {
        if next_idx < candidates.len() {
            let delay = oxcrawl_async::time::sleep(HAPPY_EYEBALLS_DELAY);
            oxcrawl_async::select! {
                result = pending.next() => {
                    match result {
                        Some(Ok(stream)) => return Ok(stream),
                        Some(Err(error)) => {
                            last_error = Some(error.to_string());
                            if pending.is_empty() && next_idx < candidates.len() {
                                pending.push(compio::net::TcpStream::connect(candidates[next_idx]));
                                next_idx += 1;
                            }
                        }
                        None => {}
                    }
                }
                _ = delay => {
                    pending.push(compio::net::TcpStream::connect(candidates[next_idx]));
                    next_idx += 1;
                }
            }
        } else {
            match pending.next().await {
                Some(Ok(stream)) => return Ok(stream),
                Some(Err(error)) => last_error = Some(error.to_string()),
                None => break,
            }
        }
    }
    invalidate_dns(host, port);
    Err(GetError::Transport(last_error.unwrap_or_else(|| {
        format!("failed to connect to {host}:{port}")
    })))
}

async fn open_link(
    url: &Url,
    host: &str,
    port: u16,
    overall_started: Instant,
    progress: Option<&ProgressTx>,
) -> Result<(Link, f64, Option<f64>), GetError> {
    let url_str = url.as_str();
    let connect_started = Instant::now();
    let mut stream = connect_tcp(host, port).await?;
    let tcp_connect_ms = elapsed_ms(connect_started);
    emit_stage(
        progress,
        url_str,
        "tcp_connect",
        overall_started,
        tcp_connect_ms,
        Some(format!("{host}:{port}")),
    );
    let mut tls_handshake_ms = None;
    let link = if url.scheme() == "https" {
        let tls_started = Instant::now();
        let server_name = rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|_| GetError::Transport(format!("invalid TLS server name {host}")))?;
        let mut conn = ClientConnection::new(tls_config(), server_name)
            .map_err(|error| GetError::Transport(error.to_string()))?;
        let mut pending_plain = Vec::new();
        let tls_eof = handshake(&mut stream, &mut conn, &mut pending_plain)
            .await
            .map_err(|error| GetError::Transport(error.to_string()))?;
        let tls_ms = elapsed_ms(tls_started);
        tls_handshake_ms = Some(tls_ms);
        emit_stage(
            progress,
            url_str,
            "tls_handshake",
            overall_started,
            tls_ms,
            None,
        );
        Link::Tls {
            stream: Box::new(stream),
            conn: Box::new(conn),
            pending_plain,
            tls_eof,
        }
    } else {
        Link::Plain(stream)
    };
    Ok((link, tcp_connect_ms, tls_handshake_ms))
}

async fn request_timed(
    method: &str,
    url: &Url,
    redirects_left: u32,
    user_agent: &str,
    hops: &mut Vec<HttpHopTiming>,
    overall_started: Instant,
    progress: Option<&ProgressTx>,
) -> Result<Got, GetError> {
    let hop_started = Instant::now();
    let url_str = url.as_str();
    let host = url
        .host_str()
        .ok_or_else(|| GetError::Transport("url has no host".into()))?;
    let port = url
        .port_or_known_default()
        .ok_or_else(|| GetError::Transport("url has no port".into()))?;
    let is_https = url.scheme() == "https";
    let allow_keep_alive = matches!(method, "GET" | "HEAD");
    let origin_key = OriginKey {
        is_https,
        host: host.to_ascii_lowercase(),
        port,
    };

    let mut attempt = 0u8;
    let (
        status,
        headers,
        body,
        tcp_connect_ms,
        tls_handshake_ms,
        request_write_ms,
        ttfb_ms,
        body_read_ms,
    ) = loop {
        let pooled = if allow_keep_alive && attempt == 0 {
            CONN_POOL.with(|pool| pool.borrow_mut().take(&origin_key))
        } else {
            None
        };
        let (mut link, reused, tcp_connect_ms, tls_handshake_ms) = if let Some(link) = pooled {
            emit_stage(
                progress,
                url_str,
                "tcp_connect",
                overall_started,
                0.0,
                Some(format!("{host}:{port} (reused)")),
            );
            (link, true, 0.0, if is_https { Some(0.0) } else { None })
        } else {
            let (link, tcp_ms, tls_ms) =
                open_link(url, host, port, overall_started, progress).await?;
            (link, false, tcp_ms, tls_ms)
        };

        let write_started = Instant::now();
        let request_buf = request_bytes(method, url, user_agent, allow_keep_alive);
        if let Err(error) = link.write_all(&request_buf).await {
            if reused && attempt == 0 {
                attempt += 1;
                continue;
            }
            return Err(GetError::Transport(error.to_string()));
        }
        let request_write_ms = elapsed_ms(write_started);
        emit_stage(
            progress,
            url_str,
            "request_write",
            overall_started,
            request_write_ms,
            None,
        );
        match read_response_timed(&mut link, method, url_str, overall_started, progress).await {
            Ok((status, headers, body, ttfb_ms, body_read_ms, can_reuse)) => {
                if allow_keep_alive && can_reuse {
                    CONN_POOL.with(|pool| pool.borrow_mut().put(origin_key.clone(), link));
                }
                break (
                    status,
                    headers,
                    body,
                    tcp_connect_ms,
                    tls_handshake_ms,
                    request_write_ms,
                    ttfb_ms,
                    body_read_ms,
                );
            }
            Err(GetError::Transport(_)) if reused && attempt == 0 => {
                // Idle keep-alive connection was closed by the server; retry once on a fresh link.
                attempt += 1;
                continue;
            }
            Err(error) => return Err(error),
        }
    };

    hops.push(HttpHopTiming {
        url: url_str.to_owned(),
        status,
        tcp_connect_ms,
        tls_handshake_ms,
        request_write_ms,
        ttfb_ms,
        body_read_ms,
        body_bytes: body.len(),
        total_ms: elapsed_ms(hop_started),
    });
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
        emit_stage(
            progress,
            url_str,
            "redirect",
            overall_started,
            elapsed_ms(hop_started),
            Some(format!("HTTP {status} -> {next}")),
        );
        return Box::pin(request_timed(
            method,
            &next,
            redirects_left - 1,
            user_agent,
            hops,
            overall_started,
            progress,
        ))
        .await;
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
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        })
        .clone()
}

fn request_bytes(method: &str, url: &Url, agent: &str, keep_alive: bool) -> Vec<u8> {
    let target = match url.query() {
        Some(query) if !url.path().is_empty() => format!("{}?{query}", url.path()),
        Some(query) => format!("/?{query}"),
        None if url.path().is_empty() => "/".to_owned(),
        None => url.path().to_owned(),
    };
    let content_length = if method == "PUT" {
        "Content-Length: 0\r\n"
    } else {
        ""
    };
    let connection = if keep_alive { "keep-alive" } else { "close" };
    format!(
        "{method} {target} HTTP/1.1\r\nHost: {}\r\nUser-Agent: {agent}\r\nAccept: text/html,application/xhtml+xml,text/plain;q=0.8,*/*;q=0.5\r\n{content_length}Connection: {connection}\r\n\r\n",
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

#[allow(clippy::type_complexity)]
async fn read_response_timed(
    link: &mut Link,
    method: &str,
    url_str: &str,
    overall_started: Instant,
    progress: Option<&ProgressTx>,
) -> Result<(u16, Vec<(String, String)>, Vec<u8>, f64, f64, bool), GetError> {
    let ttfb_started = Instant::now();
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
    let ttfb_ms = elapsed_ms(ttfb_started);
    let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let is_http11 = status_line.starts_with("HTTP/1.1 ");
    let status = parse_status(status_line)
        .ok_or_else(|| GetError::Transport("response status line is invalid".into()))?;
    emit_stage(
        progress,
        url_str,
        "ttfb",
        overall_started,
        ttfb_ms,
        Some(format!("HTTP {status}")),
    );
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
    let body_started = Instant::now();
    let bodiless =
        method == "HEAD" || status == 204 || status == 304 || (100..200).contains(&status);
    let (body, framing_clean) = if bodiless {
        let clean = raw.is_empty();
        (Vec::new(), clean)
    } else if header_is(&headers, "transfer-encoding", "chunked") {
        read_chunks(link, raw).await?
    } else if let Some(length) = content_length(&headers)? {
        read_length(link, raw, length).await?
    } else {
        (read_until_close(link, raw).await?, false)
    };
    let body_read_ms = elapsed_ms(body_started);
    emit_stage(
        progress,
        url_str,
        "body_read",
        overall_started,
        body_read_ms,
        Some(format!("{} bytes", body.len())),
    );
    let server_wants_close = header_is(&headers, "connection", "close");
    let server_keep_alive = is_http11 || header_is(&headers, "connection", "keep-alive");
    let can_reuse = framing_clean && server_keep_alive && !server_wants_close && link.is_reusable();
    Ok((status, headers, body, ttfb_ms, body_read_ms, can_reuse))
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
) -> Result<(Vec<u8>, bool), GetError> {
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
    let clean = body.len() == length;
    body.truncate(length);
    Ok((body, clean))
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

async fn read_chunks(link: &mut Link, mut raw: Vec<u8>) -> Result<(Vec<u8>, bool), GetError> {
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
            // Drain the terminating CRLF (and any optional trailer headers) so the
            // connection is cleanly framed for HTTP/1.1 keep-alive reuse.
            let clean = drain_chunk_trailers(link, &mut raw).await;
            return Ok((decoded, clean));
        }
        if decoded.len().saturating_add(size) > MAX_BODY_BYTES {
            return Err(GetError::TooLarge);
        }
        let needed = size + 2;
        while raw.len() < needed {
            let read = link
                .read_some(&mut raw, needed.max(MAX_BODY_BYTES + 2))
                .await
                .map_err(|error| GetError::Transport(error.to_string()))?;
            if read == 0 {
                return Err(GetError::Transport("chunked body ended early".into()));
            }
        }
        decoded.extend_from_slice(&raw[..size]);
        raw.drain(..needed);
    }
}

async fn drain_chunk_trailers(link: &mut Link, raw: &mut Vec<u8>) -> bool {
    loop {
        if raw.starts_with(b"\r\n") {
            raw.drain(..2);
            return raw.is_empty();
        }
        if let Some(end) = header_split(raw) {
            raw.drain(..end + 4);
            return raw.is_empty();
        }
        if raw.len() >= HEADER_LIMIT {
            return false;
        }
        match link.read_some(raw, HEADER_LIMIT).await {
            Ok(0) | Err(_) => return false,
            Ok(_) => {}
        }
    }
}

impl Link {
    fn is_reusable(&self) -> bool {
        match self {
            Self::Plain(_) => true,
            Self::Tls {
                pending_plain,
                tls_eof,
                ..
            } => !*tls_eof && pending_plain.is_empty(),
        }
    }

    async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => {
                let written = stream.write_all(data.to_vec()).await;
                written.0
            }
            Self::Tls { stream, conn, .. } => write_plain(stream, conn, data).await,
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
                pending_plain,
                tls_eof,
            } => read_plain(stream, conn, pending_plain, tls_eof, out, limit).await,
        }
    }
}

async fn handshake(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending_plain: &mut Vec<u8>,
) -> std::io::Result<bool> {
    let mut tls_eof = false;
    while conn.is_handshaking() {
        flush_tls(stream, conn).await?;
        if !conn.is_handshaking() {
            break;
        }
        let buf = vec![0u8; 16 * 1024];
        let read = stream.read(buf).await;
        let buf = read.1;
        let read = read.0?;
        if read == 0 {
            return Err(std::io::Error::new(
                ErrorKind::UnexpectedEof,
                "tls handshake closed",
            ));
        }
        if feed_tls(conn, &buf[..read], pending_plain)? {
            tls_eof = true;
        }
    }
    flush_tls(stream, conn).await?;
    Ok(tls_eof)
}

async fn write_plain(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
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
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                flush_tls(stream, conn).await?;
            }
            Err(error) => return Err(error),
        }
    }
    flush_tls(stream, conn).await
}

async fn read_plain(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
    pending_plain: &mut Vec<u8>,
    tls_eof: &mut bool,
    out: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<usize> {
    let moved = take_pending(pending_plain, out, limit);
    if moved > 0 || out.len() >= limit {
        return Ok(moved);
    }
    loop {
        if *tls_eof {
            return Ok(0);
        }
        flush_tls(stream, conn).await?;
        let buf = vec![0u8; 16 * 1024];
        let read = stream.read(buf).await;
        let buf = read.1;
        let read = read.0?;
        if read == 0 {
            conn.process_new_packets().map_err(std::io::Error::other)?;
            let _ = drain_all_plain(conn, pending_plain)?;
            *tls_eof = true;
            return Ok(take_pending(pending_plain, out, limit));
        }
        if feed_tls(conn, &buf[..read], pending_plain)? {
            *tls_eof = true;
        }
        let moved = take_pending(pending_plain, out, limit);
        if moved > 0 {
            return Ok(moved);
        }
    }
}

async fn flush_tls(
    stream: &mut compio::net::TcpStream,
    conn: &mut ClientConnection,
) -> std::io::Result<()> {
    while conn.wants_write() {
        let mut bytes = Vec::new();
        let written = conn.write_tls(&mut VecWrite(&mut bytes))?;
        if written == 0 {
            break;
        }
        let written = stream.write_all(bytes).await;
        written.0?;
    }
    Ok(())
}

fn feed_tls(
    conn: &mut ClientConnection,
    bytes: &[u8],
    pending_plain: &mut Vec<u8>,
) -> std::io::Result<bool> {
    let mut reader = SliceRead { bytes, at: 0 };
    let mut eof = false;
    while reader.at < reader.bytes.len() {
        let taken = conn.read_tls(&mut reader)?;
        conn.process_new_packets().map_err(std::io::Error::other)?;
        if drain_all_plain(conn, pending_plain)? {
            eof = true;
        }
        if taken == 0 {
            if reader.at < reader.bytes.len() {
                return Err(std::io::Error::other("tls deframer buffer full"));
            }
            break;
        }
    }
    Ok(eof)
}

fn take_pending(pending_plain: &mut Vec<u8>, out: &mut Vec<u8>, limit: usize) -> usize {
    if pending_plain.is_empty() || out.len() >= limit {
        return 0;
    }
    let count = (limit - out.len()).min(pending_plain.len());
    out.extend_from_slice(&pending_plain[..count]);
    pending_plain.drain(..count);
    count
}

fn drain_all_plain(
    conn: &mut ClientConnection,
    pending_plain: &mut Vec<u8>,
) -> std::io::Result<bool> {
    let mut buf = [0u8; 8192];
    loop {
        match Read::read(&mut conn.reader(), &mut buf) {
            Ok(0) => return Ok(true),
            Ok(read) => pending_plain.extend_from_slice(&buf[..read]),
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(error) => return Err(error),
        }
    }
}

struct VecWrite<'a>(&'a mut Vec<u8>);

impl Write for VecWrite<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct SliceRead<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Read for SliceRead<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = buf.len().min(self.bytes.len().saturating_sub(self.at));
        buf[..read].copy_from_slice(&self.bytes[self.at..self.at + read]);
        self.at += read;
        Ok(read)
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
        let pages = runtime().block_on(fetch_many(
            &[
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
            ],
            None,
        ));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "elapsed {:?}",
            started.elapsed()
        );
        assert_eq!(pages.len(), 2);
        assert!(pages.iter().all(|(page, _)| page.success), "{pages:?}");
        assert!(
            pages
                .iter()
                .all(|(page, _)| page.markdown.contains("Integration"))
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

    #[test]
    fn http_put_sends_put_and_http_get_sends_get() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 2048];
                let n = std::io::Read::read(&mut stream, &mut buf).unwrap();
                let head = String::from_utf8_lossy(&buf[..n]);
                let first_line = head.lines().next().unwrap_or("");
                let (status, body) = if first_line.starts_with("PUT /json/new?") {
                    (
                        "200 OK",
                        r#"{"webSocketDebuggerUrl":"ws://127.0.0.1/devtools/page/1"}"#,
                    )
                } else if first_line.starts_with("GET /json/version ") {
                    ("200 OK", r#"{"Browser":"Chromium"}"#)
                } else {
                    ("405 Method Not Allowed", "method not allowed")
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut stream, response.as_bytes());
            }
        });
        let version = runtime()
            .block_on(http_get(&format!("http://127.0.0.1:{port}/json/version")))
            .unwrap();
        assert!(version.contains("Chromium"), "{version}");
        let created = runtime()
            .block_on(http_put(&format!(
                "http://127.0.0.1:{port}/json/new?https%3A%2F%2Fexample.com"
            )))
            .unwrap();
        assert!(created.contains("webSocketDebuggerUrl"), "{created}");
        server.join().unwrap();
    }

    #[test]
    fn chunked_response_split_across_writes_decodes_completely() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 2048];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let parts: &[&[u8]] = &[
                b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                b"12;ext=1\r\n<html><body><h1>Ch",
                b"\r\n15\r\nunked</h1><p>Complete",
                b"\r\n12\r\n</p></body></html>\r\n0\r\n\r\n",
            ];
            for part in parts {
                std::io::Write::write_all(&mut stream, part).unwrap();
                std::io::Write::flush(&mut stream).unwrap();
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let page = runtime().block_on(fetch_one(&PageQuery {
            url: format!("http://127.0.0.1:{port}/chunked"),
            page_timeout_ms: 5_000,
            ..PageQuery::plain()
        }));
        assert!(page.success, "{page:?}");
        assert!(page.markdown.contains("Chunked"), "{}", page.markdown);
        assert!(page.markdown.contains("Complete"), "{}", page.markdown);
        server.join().unwrap();
    }

    #[test]
    fn take_pending_respects_limit_and_preserves_remainder() {
        let mut pending = b"hello world".to_vec();
        let mut out = Vec::new();
        assert_eq!(take_pending(&mut pending, &mut out, 5), 5);
        assert_eq!(out, b"hello");
        assert_eq!(pending, b" world");
        assert_eq!(take_pending(&mut pending, &mut out, 5), 0);
        assert_eq!(take_pending(&mut pending, &mut out, 20), 6);
        assert_eq!(out, b"hello world");
        assert!(pending.is_empty());
    }

    #[test]
    fn keep_alive_reuses_one_tcp_connection_and_retries_stale_socket() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_server = Arc::clone(&accepted);
        let server = std::thread::spawn(move || {
            // Connection 1: serve two keep-alive requests (one Content-Length, one chunked), then close abruptly.
            let (mut stream, _) = listener.accept().unwrap();
            accepted_server.fetch_add(1, Ordering::SeqCst);
            let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
            for idx in 0..2 {
                let mut req = Vec::new();
                let mut byte = [0u8; 1];
                while req.len() < 8192 {
                    if std::io::Read::read(&mut stream, &mut byte).ok() != Some(1) {
                        break;
                    }
                    req.push(byte[0]);
                    if req.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                if idx == 0 {
                    let body = b"<html><body><h1>First</h1></body></html>";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                        body.len()
                    );
                    std::io::Write::write_all(&mut stream, resp.as_bytes()).unwrap();
                    std::io::Write::write_all(&mut stream, body).unwrap();
                } else {
                    let resp = b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n29\r\n<html><body><h1>Second</h1></body></html>\r\n0\r\n\r\n";
                    std::io::Write::write_all(&mut stream, resp).unwrap();
                }
                std::io::Write::flush(&mut stream).unwrap();
            }
            drop(stream);

            // Connection 2: server closed idle keep-alive socket; client retries cleanly.
            let (mut stream, _) = listener.accept().unwrap();
            accepted_server.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 2048];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            let body = b"<html><body><h1>Third</h1></body></html>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            std::io::Write::write_all(&mut stream, resp.as_bytes()).unwrap();
            std::io::Write::write_all(&mut stream, body).unwrap();
        });

        runtime().block_on(async {
            let p1 = fetch_one(&PageQuery {
                url: format!("http://127.0.0.1:{port}/one"),
                page_timeout_ms: 5_000,
                ..PageQuery::plain()
            })
            .await;
            assert!(p1.success && p1.markdown.contains("First"), "{p1:?}");

            let p2 = fetch_one(&PageQuery {
                url: format!("http://127.0.0.1:{port}/two"),
                page_timeout_ms: 5_000,
                ..PageQuery::plain()
            })
            .await;
            assert!(p2.success && p2.markdown.contains("Second"), "{p2:?}");
            assert_eq!(p2.timing.as_ref().unwrap().tcp_connect_ms, Some(0.0));
            assert_eq!(accepted.load(Ordering::SeqCst), 1);

            // Give the server a moment to drop connection 1, then verify transparent retry.
            oxcrawl_async::time::sleep(Duration::from_millis(20)).await;
            let p3 = fetch_one(&PageQuery {
                url: format!("http://127.0.0.1:{port}/three"),
                page_timeout_ms: 5_000,
                ..PageQuery::plain()
            })
            .await;
            assert!(p3.success && p3.markdown.contains("Third"), "{p3:?}");
            assert_eq!(accepted.load(Ordering::SeqCst), 2);
        });
        server.join().unwrap();
    }

    #[test]
    fn interleave_addrs_alternates_ipv4_and_ipv6() {
        let addrs: Vec<SocketAddr> = vec![
            "2606:4700::1".parse::<IpAddr>().unwrap(),
            "2606:4700::2".parse::<IpAddr>().unwrap(),
            "104.21.21.236".parse::<IpAddr>().unwrap(),
            "172.67.201.105".parse::<IpAddr>().unwrap(),
        ]
        .into_iter()
        .map(|ip| SocketAddr::new(ip, 443))
        .collect();
        let interleaved = interleave_addrs(addrs);
        assert!(interleaved[0].is_ipv6());
        assert!(interleaved[1].is_ipv4());
        assert!(interleaved[2].is_ipv6());
        assert!(interleaved[3].is_ipv4());
    }
}
