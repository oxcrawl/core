//! Per-core io_uring state machine.
//!
//! Each connection is a slab entry. Completions advance it: connect, optional
//! proxy CONNECT, TLS, request bytes, response bytes, inflate, scan. The shard
//! thread never awaits a future.

use crate::capabilities::RingCapabilities;
use crate::h2::H2Machine;
use crate::http1::{HEAD_LIMIT, Http1, build_request};
use crate::ktls::probe as ktls_probe;
use async_trait::async_trait;
use base64::Engine;
use io_uring::{IoUring, cqueue, opcode, squeue, types};
use oxcrawl_async::sync::mpsc::{self, Receiver, Sender};
use oxcrawl_async::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use oxcrawl_core::{CrawlError, FailureCode, FetchRequest, FetchedPage, Fetcher};
use oxcrawl_simd::xxh3;
use rustls::ClientConfig;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use url::Url;

const OP_CONNECT: u8 = 1;
const OP_SEND: u8 = 2;
const OP_RECV: u8 = 3;
const OP_TIMEOUT: u8 = 4;
const OP_WAKE: u8 = 5;
const OP_CANCEL: u8 = 6;
const OP_PROVIDE: u8 = 7;
const OP_RECV_MULTI: u8 = 8;
const OP_SEND_ZC: u8 = 9;
const OP_CONNECT_ALT: u8 = 10;
const SEND_BUFS: usize = 32;
const SEND_LEN: usize = 16 * 1024;
const IDLE_TTL: std::time::Duration = std::time::Duration::from_secs(45);

fn host_cap() -> u32 {
    static CAP: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        std::env::var("OXCRAWL_HOST_CAP")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(32)
            .max(1)
    })
}

fn streams_per_conn() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("OXCRAWL_STREAMS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1)
            .clamp(1, 8)
    })
}

fn idle_keep() -> usize {
    host_cap() as usize
}

fn pack(slot: u32, generation: u16, op: u8) -> u64 {
    ((op as u64) << 48) | ((generation as u64) << 32) | (slot as u64)
}

fn unpack(ud: u64) -> (u32, u16, u8) {
    let op = (ud >> 48) as u8;
    let generation = (ud >> 32) as u16;
    let slot = ud as u32;
    (slot, generation, op)
}

/// Admission lives with the shard, including after the awaiting caller is cancelled.
struct Reply {
    sender: oneshot::Sender<WireReply>,
    _permit: OwnedSemaphorePermit,
    timing: Option<WireTiming>,
}

struct WireReply {
    result: Result<(RingPage, OwnedSemaphorePermit), CrawlError>,
    timing: Option<(WireTiming, Instant)>,
}

impl Reply {
    fn send(self, value: Result<RingPage, CrawlError>) -> bool {
        self.sender
            .send(WireReply {
                result: value.map(|page| (page, self._permit)),
                timing: self.timing.map(|timing| (timing, Instant::now())),
            })
            .is_ok()
    }
    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}

struct WireTiming {
    submitted: Instant,
    kind: &'static str,
    connection: &'static str,
    protocol: Option<&'static str>,
    tcp_us: Option<u64>,
    tls_started: Option<Instant>,
    tls_us: Option<u64>,
    request_started: Option<Instant>,
    request_started_at_ms: Option<u64>,
    first_response: Option<Instant>,
    response_complete: Option<Instant>,
}

impl WireTiming {
    fn new(url: &Url) -> Option<Self> {
        tracing::enabled!(tracing::Level::INFO).then(|| Self {
            submitted: Instant::now(),
            kind: match url.path() {
                "/robots.txt" => "robots",
                "/.well-known/tdmrep.json" => "tdm",
                _ => "http",
            },
            connection: "unassigned",
            protocol: None,
            tcp_us: None,
            tls_started: None,
            tls_us: None,
            request_started: None,
            request_started_at_ms: None,
            first_response: None,
            response_complete: None,
        })
    }

    fn request(&mut self, protocol: &'static str) {
        self.protocol = Some(protocol);
        self.request_started = Some(Instant::now());
        self.request_started_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .map(|elapsed| elapsed.as_millis() as u64);
    }

    fn record(self, reported_at: Instant, failure: Option<FailureCode>) {
        let micros =
            |start: Instant, end: Instant| end.saturating_duration_since(start).as_micros() as u64;
        tracing::info!(
            event = "http_wire_latency",
            request_kind = self.kind,
            connection = self.connection,
            protocol = self.protocol,
            tcp_us = self.tcp_us,
            tls_us = self.tls_us,
            request_started_at_ms = self.request_started_at_ms,
            before_request_us = self
                .request_started
                .map(|start| micros(self.submitted, start)),
            first_response_us = self
                .request_started
                .zip(self.first_response)
                .map(|(start, end)| micros(start, end)),
            transfer_us = self
                .first_response
                .zip(self.response_complete)
                .map(|(start, end)| micros(start, end)),
            wire_elapsed_us = micros(self.submitted, reported_at),
            success = failure.is_none(),
            reason = failure.map(FailureCode::as_str),
            "HTTP wire timing"
        );
    }
}

type SignedHeaders = Vec<(String, String)>;

struct Job {
    pending_signature: Option<oneshot::Receiver<SignedHeaders>>,
    body_prefix: Option<mpsc::Sender<oxcrawl_core::BodyPrefix>>,
    identity_body_limit: Option<usize>,
    allow_large_pdf: bool,
    url: Url,
    addrs: Vec<SocketAddr>,
    ua: String,
    headers: Vec<(String, String)>,
    method: String,
    body: Vec<u8>,
    proxy: Option<oxcrawl_core::ProxyConfig>,
    /// Resolved on the Tokio side so the shard thread never calls getaddrinfo.
    proxy_addr: Option<SocketAddr>,
    prefetch: bool,
    h2c: bool,
    deadline: Instant,
    reply: Reply,
    /// When false, do not piggyback on a handshake that is still in progress.
    /// HTTP/1.1 spills use this so each request dials instead of lining up.
    coalesce: bool,
}

struct H2Live {
    body_prefix: Option<mpsc::Sender<oxcrawl_core::BodyPrefix>>,
    id: u32,
    url: Url,
    deadline: Instant,
    reply: Reply,
}

struct HeldReply {
    reply: Reply,
    result: Result<RingPage, CrawlError>,
}

#[derive(Debug)]
struct RingPage {
    page: FetchedPage,
    decode: bool,
}

impl RingPage {
    async fn into_page(
        self,
        deadline: Instant,
        replayable: bool,
    ) -> Result<FetchedPage, CrawlError> {
        let Self { mut page, decode } = self;
        if decode
            && !page.body.is_empty()
            && page.headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("content-encoding")
                    && !value.trim().is_empty()
                    && !value.trim().eq_ignore_ascii_case("identity")
            })
        {
            page = oxcrawl_async::timeout_at(
                deadline,
                oxcrawl_core::run_cpu(move || {
                    let limit = oxcrawl_core::MAX_BODY_BYTES;
                    let encodings = page.headers.iter().filter_map(|(name, value)| {
                        name.eq_ignore_ascii_case("content-encoding")
                            .then_some(value.as_str())
                    });
                    match oxcrawl_html::decode_content_encodings(encodings, &page.body, limit + 1) {
                        Ok(mut body) => {
                            page.truncated |= body.len() > limit;
                            body.truncate(limit);
                            page.body = body;
                        }
                        Err(error) if !page.truncated && (200..300).contains(&page.status) => {
                            let corrupt = matches!(error, oxcrawl_html::DecodeError::Invalid(_));
                            let message = if corrupt {
                                "HTTP response content decoding failed".into()
                            } else {
                                error.to_string()
                            };
                            let error = if replayable && corrupt {
                                CrawlError::Transient(message)
                            } else {
                                CrawlError::Http(message)
                            };
                            return Err(error.diagnosed(FailureCode::HttpProtocol));
                        }
                        Err(_) => {
                            page.truncated = true;
                            page.body.clear();
                        }
                    }
                    Ok(page)
                }),
            )
            .await
            .map_err(|_| {
                CrawlError::Transient("HTTP response decoding deadline exceeded".into())
                    .diagnosed(FailureCode::Deadline)
            })??;
        }
        Ok(page)
    }
}

struct Pooled {
    fd: RawFd,
    tls: Option<rustls::ClientConnection>,
    h2: Option<H2Machine>,
    idle_since: Instant,
}

struct Conn {
    pending_signature: Option<oneshot::Receiver<SignedHeaders>>,
    // The peer may send HTTP/2 SETTINGS immediately after its TLS handshake.
    pre_signature_plain: Vec<u8>,
    body_prefix: Option<mpsc::Sender<oxcrawl_core::BodyPrefix>>,
    identity_body_limit: Option<usize>,
    generation: u16,
    fd: RawFd,
    alt_fd: RawFd,
    alt_ud: u64,
    host_key: String,
    url: Url,
    ua: String,
    method: String,
    body: Vec<u8>,
    proxy_auth: String,
    extra: Vec<(String, String)>,
    prefetch: bool,
    deadline: Instant,
    reply: Option<Reply>,
    tls: Option<rustls::ClientConnection>,
    ktls: bool,
    h2: Option<H2Machine>,
    http: Http1,
    phase: Phase,
    out_buf: Vec<u8>,
    out_off: usize,
    proxy_buf: Vec<u8>,
    recv_buf: Vec<u8>,
    private_recv: bool,
    send_on: bool,
    recv_on: bool,
    inflight: u32,
    send_ud: u64,
    recv_ud: u64,
    proxy_left: bool,
    sock_addr: Option<SockAddr>,
    alt_addr: Option<SockAddr>,
    /// Untried addresses from this resolution. At most two connects run at a time.
    remaining_addrs: VecDeque<SocketAddr>,
    started: Instant,
    /// Park only after all send, receive and cancel CQEs release ownership.
    pool_on_idle: bool,
    h2c: bool,
    /// Jobs this socket still owes `host_inflight`. Decremented per finished stream.
    credited: u32,
    h2_queue: Vec<Job>,
    h2_live: Vec<H2Live>,
    /// Replies held until the socket is back in the pool, so the next request cannot dial early.
    held: Vec<HeldReply>,
    /// Plaintext bytes queued while a send is still reading `out_buf`.
    pending_app: Vec<u8>,
    dial_key: String,
    peer: Option<SocketAddr>,
    tfo: bool,
    tfo_retried: bool,
    saw_eof: bool,
    finish_after_flush: bool,
    /// Next send skips the registered zerocopy buffer.
    plain_send: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Connect,
    Proxy,
    Tls,
    AwaitSignature,
    Body,
    Done,
}

struct Shard {
    id: usize,
    rx: Receiver<Job>,
    wake: RawFd,
    // Keep the ring ahead of every field holding memory visible to the kernel.
    ring: IoUring,
    conns: Vec<Option<Box<Conn>>>,
    free: Vec<u32>,
    pool: HashMap<String, Vec<Pooled>>,
    pending: VecDeque<Job>,
    host_inflight: HashMap<String, u32>,
    wake_buf: [u8; 8],
    timeout: types::Timespec,
    tls: Arc<ClientConfig>,
    provided: bool,
    buffers: Vec<u8>,
    buf_len: usize,
    shutting_down: bool,
    wake_armed: bool,
    timeout_armed: bool,
    generations: Vec<u16>,
    /// Destinations whose first TCP handshake succeeded. The next dial sets
    /// TCP_FASTOPEN_CONNECT.
    seen_tcp: HashSet<String>,
    zc_send: bool,
    send_slab: Vec<u8>,
    send_len: usize,
    send_free: Vec<u16>,
    zc_pending: HashMap<u64, u16>,
    shutdown_spins: u32,
}

#[derive(Debug, serde::Serialize)]
pub struct EngineLoad {
    pub capacity: usize,
    pub admitted: usize,
    pub queued: usize,
    pub running: bool,
}

pub struct UringEngine {
    shards: Vec<ShardHandle>,
    dns: DnsCache,
    admission: Arc<Semaphore>,
    signing_admission: Arc<Semaphore>,
    handshake_admission: Arc<Semaphore>,
    parallel_handshake: bool,
    capabilities: Vec<RingCapabilities>,
    capacity: usize,
}

struct ShardHandle {
    tx: Option<Sender<Job>>,
    wake: Arc<ShardWake>,
    join: Option<std::thread::JoinHandle<()>>,
}

struct ShardWake {
    fd: OwnedFd,
    pending: AtomicBool,
}

impl ShardWake {
    fn new() -> io::Result<Self> {
        // SAFETY: eventfd accepts scalar flags and an initial counter value.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            // SAFETY: A successful eventfd returned this new, unowned descriptor.
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
            pending: AtomicBool::new(false),
        })
    }

    fn notify(&self) -> io::Result<()> {
        if self.pending.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let one = 1u64.to_ne_bytes();
        loop {
            // SAFETY: the descriptor and the eight-byte eventfd counter live
            // through this synchronous control-plane notification.
            let written =
                unsafe { libc::write(self.fd.as_raw_fd(), one.as_ptr().cast(), one.len()) };
            if written == one.len() as isize {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            match error.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => return Ok(()), // Already readable.
                _ => {
                    self.consumed();
                    return Err(error);
                }
            }
        }
    }

    fn consumed(&self) {
        self.pending.store(false, Ordering::Release);
    }
}

pub struct DnsCache;

impl DnsCache {
    pub fn new() -> Self {
        Self
    }

    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, CrawlError> {
        let addrs = crate::dns::lookup(host, port)
            .await
            .map_err(|error| CrawlError::fetch(error).diagnosed(FailureCode::Dns))?;
        if addrs.is_empty() {
            return Err(
                CrawlError::fetch(format!("dns returned no addresses for {host}"))
                    .diagnosed(FailureCode::Dns),
            );
        }
        Ok(addrs)
    }

    /// System resolver only. Drops private, loopback, and link-local answers and
    /// does not reuse the cache filled by public resolvers.
    pub async fn resolve_public(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, CrawlError> {
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            let addr = SocketAddr::new(ip, port);
            if !oxcrawl_core::socket_is_public(addr) {
                return Err(CrawlError::fetch(format!("blocked address {ip}"))
                    .diagnosed(FailureCode::PolicyDenied));
            }
            return Ok(vec![addr]);
        }
        let addrs = crate::dns::lookup_with(host, port, false)
            .await
            .map_err(|error| CrawlError::fetch(error).diagnosed(FailureCode::Dns))?;
        if addrs.is_empty() {
            return Err(
                CrawlError::fetch(format!("dns returned no public addresses for {host}"))
                    .diagnosed(FailureCode::Dns),
            );
        }
        Ok(addrs)
    }
}

impl Default for DnsCache {
    fn default() -> Self {
        Self::new()
    }
}

pub fn default_tls_config() -> Arc<ClientConfig> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut config = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    // Offer h2 first. A server that only speaks HTTP/1.1 selects that protocol,
    // or omits ALPN, and the connection stays on the keep-alive path.
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    config.enable_early_data = false;
    config.resumption = rustls::client::Resumption::store(std::sync::Arc::new(
        rustls::client::ClientSessionMemoryCache::new(256),
    ));
    Arc::new(config)
}

impl UringEngine {
    /// Starts the HTTP fetch engine with the default TLS configuration.
    ///
    /// Waits for each shard to acknowledge ring initialization. Use
    /// [`Self::start`] when starting from an async runtime.
    ///
    /// # Errors
    ///
    /// Returns an error for a shard count outside `1..=64` or if DNS,
    /// thread creation, or the mandatory ring capabilities cannot initialize.
    pub fn spawn(shards: usize, sqpoll: bool) -> io::Result<Self> {
        Self::spawn_with_tls(shards, sqpoll, default_tls_config())
    }

    /// Starts the engine with a caller-provided rustls client configuration.
    ///
    /// # Errors
    ///
    /// Has the same startup error conditions as [`Self::spawn`].
    pub fn spawn_with_tls(shards: usize, sqpoll: bool, tls: Arc<ClientConfig>) -> io::Result<Self> {
        if shards == 0 || shards > 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "uring shards must be in 1..=64",
            ));
        }
        crate::dns::initialize()?;
        let mut handles = Vec::with_capacity(shards);
        let mut capabilities = Vec::with_capacity(shards);
        for id in 0..shards {
            let (tx, rx) = mpsc::channel(256);
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
            let wake = Arc::new(ShardWake::new()?);
            let shard_wake = wake.clone();
            let tls = tls.clone();
            let join = std::thread::Builder::new()
                .name(format!("oxcrawl-uring-{id}"))
                .spawn(move || shard_main(id, rx, shard_wake, sqpoll, tls, ready_tx))?;
            // The ring must be created by its SINGLE_ISSUER thread. Wait for an
            // explicit capability acknowledgement, never report a dead shard ready.
            let initialized = ready_rx.recv_timeout(Duration::from_secs(5));
            handles.push(ShardHandle {
                tx: Some(tx),
                wake,
                join: Some(join),
            });
            match initialized {
                Ok(Ok(report)) => capabilities.push(report),
                result => {
                    let error = match result {
                        Ok(Err(error)) => error,
                        Err(error) => {
                            io::Error::other(format!("uring startup acknowledgement: {error}"))
                        }
                        _ => unreachable!(),
                    };
                    return Err(error);
                }
            }
        }
        Ok(Self {
            shards: handles,
            dns: DnsCache::new(),
            admission: Arc::new(Semaphore::new(256)),
            signing_admission: Arc::new(Semaphore::new(256)),
            // Handshakes must leave ordinary admission free for signer RPCs.
            handshake_admission: Arc::new(Semaphore::new(8)),
            parallel_handshake: std::env::var("OXCRAWL_PARALLEL_SIGNED_HANDSHAKE").as_deref()
                == Ok("1"),
            capabilities,
            capacity: 256,
        })
    }

    /// Sets the admission limit for fetch and signing transport requests.
    ///
    /// # Errors
    ///
    /// Returns an error if `capacity` is outside `1..=4096` or a fetch
    /// currently holds an admission permit.
    pub fn set_capacity(&mut self, capacity: usize) -> io::Result<()> {
        if capacity == 0 || capacity > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "uring capacity must be in 1..=4096",
            ));
        }
        if self.admission.available_permits() != self.capacity {
            return Err(io::Error::other("cannot resize an active engine"));
        }
        self.capacity = capacity;
        self.admission = Arc::new(Semaphore::new(capacity));
        self.signing_admission = Arc::new(Semaphore::new(capacity));
        Ok(())
    }

    pub fn load(&self) -> EngineLoad {
        EngineLoad {
            capacity: self.capacity,
            admitted: self.capacity - self.admission.available_permits(),
            queued: self
                .shards
                .iter()
                .filter_map(|shard| shard.tx.as_ref())
                .map(|tx| tx.max_capacity() - tx.capacity())
                .sum(),
            running: self
                .shards
                .iter()
                .all(|shard| shard.tx.as_ref().is_some_and(|tx| !tx.is_closed())),
        }
    }

    pub fn capabilities(&self) -> &[RingCapabilities] {
        &self.capabilities
    }

    /// Starts the engine without waiting for shard initialization on the async executor.
    ///
    /// # Errors
    ///
    /// Returns the initialization errors from [`Self::spawn`] or an error if
    /// the startup task fails to join.
    ///
    /// # Panics
    ///
    /// Panics if polled outside the process orchestration runtime.
    pub async fn start(shards: usize, sqpoll: bool) -> io::Result<Self> {
        // Startup creates ring threads synchronously; do not route through a blocking pool.
        Self::spawn(shards, sqpoll)
    }

    /// Closes admission, signals the shards, and waits for their teardown.
    pub async fn shutdown(mut self) -> io::Result<()> {
        self.admission.close();
        self.signing_admission.close();
        self.handshake_admission.close();
        let mut shards = std::mem::take(&mut self.shards);
        for shard in &mut shards {
            shard.stop();
        }
        // Teardown joins ring threads on the orchestrator; lifecycle-only blocking.
        drop(shards);
        Ok(())
    }

    fn shard_for(host: &str, n: usize) -> usize {
        (xxh3(host.as_bytes()) as usize) % n
    }
}

impl ShardHandle {
    fn stop(&mut self) {
        if self.tx.take().is_some()
            && let Err(error) = self.wake.notify()
        {
            tracing::warn!(%error, "io_uring shard shutdown notification failed");
        }
    }
}

impl Drop for ShardHandle {
    fn drop(&mut self) {
        self.stop();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for UringEngine {
    fn drop(&mut self) {
        self.admission.close();
        self.signing_admission.close();
        self.handshake_admission.close();
        // Dropping the last Arc may run on an executor. Teardown joins belong
        // on a reaper, never on that executor. Explicit shutdown awaits them.
        let mut shards = std::mem::take(&mut self.shards);
        for shard in &mut shards {
            shard.stop();
        }
        if !shards.is_empty() {
            std::thread::spawn(move || drop(shards));
        }
    }
}

#[async_trait]
impl Fetcher for UringEngine {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        if req.body.len() > oxcrawl_core::MAX_BODY_BYTES
            || req.url.len() > 8192
            || req.user_agent.len() > 8192
            || req.method.len() > 32
            || req.headers.len() > 128
            || req
                .headers
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
                > 65536
        {
            return Err(CrawlError::fetch("request exceeds io_uring payload limits"));
        }
        if (!req.method.is_empty() && http::Method::from_bytes(req.method.as_bytes()).is_err())
            || http::HeaderValue::from_str(&req.user_agent).is_err()
            || req.headers.iter().any(|(key, value)| {
                http::HeaderName::from_bytes(key.as_bytes()).is_err()
                    || http::HeaderValue::from_str(value).is_err()
            })
        {
            return Err(CrawlError::fetch("invalid request method or headers"));
        }
        if req.http2_prior_knowledge && requires_http1(&req.method, &req.body) {
            return Err(CrawlError::fetch(
                "io_uring HTTP/2 request bodies and non-GET methods are not supported",
            ));
        }
        let deadline = Instant::now() + req.timeout;
        oxcrawl_async::timeout_at(deadline, self.fetch_inner(req, deadline))
            .await
            .map_err(|_| {
                CrawlError::Transient("uring fetch timed out (deadline exceeded)".into())
            })?
    }
}

impl UringEngine {
    async fn fetch_inner(
        &self,
        mut req: FetchRequest,
        deadline: Instant,
    ) -> Result<FetchedPage, CrawlError> {
        let mut current = req.url.clone();
        for _hop in 0..5 {
            req.url = current.clone();
            let url =
                Url::parse(&current).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?;
            if url.scheme() != "http" && url.scheme() != "https" {
                return Err(CrawlError::InvalidUrl(current));
            }
            let host = url
                .host_str()
                .ok_or_else(|| CrawlError::InvalidUrl(current.clone()))?;
            let port = url.port_or_known_default().unwrap_or(80);
            let dns = oxcrawl_core::latency::Phase::start("http_dns_lookup");
            let addrs = if req.public_only {
                self.dns.resolve_public(host, port).await
            } else {
                self.dns.resolve(host, port).await
            };
            dns.complete(addrs.is_ok());
            // QUIC's current runtime-tokio transport is not an io_uring path.
            // HTTP/1.1 and HTTP/2 both stay on the ring, including policy round trips.
            let page = self
                .roundtrip(&req, url, race_addrs(&addrs?), deadline)
                .await?;
            if !req.follow_redirects {
                return Ok(page);
            }
            if let Some(next) =
                oxcrawl_core::redirect_location(page.status, &page.headers, &current)
            {
                if req.public_only {
                    oxcrawl_core::screen_public_url(&next)
                        .await
                        .map_err(CrawlError::fetch)?;
                }
                let cookies = oxcrawl_core::response_set_cookies(&page.headers);
                req.carry_same_host_cookies(&current, &next, &cookies);
                current = next;
                continue;
            }
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects"))
    }
}

// A 503 from the regional signer arrives before any bytes can go to the target.
async fn prepare_http_signature(
    context: &oxcrawl_core::request_signing::SigningContext,
    request: &FetchRequest,
    url: &Url,
    deadline: Instant,
) -> Result<FetchRequest, CrawlError> {
    const RETRY_DELAY: Duration = Duration::from_millis(250);
    let mut retry = false;
    loop {
        request.approval_remaining()?;
        match oxcrawl_async::timeout_at(deadline, context.prepare(request.clone())).await {
            Ok(Err(CrawlError::SignerUnavailable)) if !retry => {
                let next = Instant::now() + RETRY_DELAY;
                if next >= deadline {
                    return Err(CrawlError::SignerUnavailable);
                }
                oxcrawl_async::sleep_until(next).await;
                // Recheck publisher pacing after waiting for the signer.
                request.approval_remaining()?;
                acquire_http_origin(request, url, deadline).await?;
                // prepare generates a fresh nonce and request identifier.
                tracing::info!(
                    event = "signing_retry_started",
                    stage = "signing",
                    reason = "signer_unavailable",
                    "retrying authorization before HTTP dispatch"
                );
                retry = true;
            }
            Ok(prepared) => return prepared,
            Err(_) => {
                return Err(
                    CrawlError::Signing("regional signer deadline exceeded".into())
                        .diagnosed(oxcrawl_core::FailureCode::SignerUnavailable),
                );
            }
        }
    }
}

async fn acquire_http_origin(
    req: &FetchRequest,
    url: &Url,
    deadline: Instant,
) -> Result<(), CrawlError> {
    if let Some(budget) = &req.origin_budget {
        budget
            .limiter
            .acquire_until(
                &url.origin().ascii_serialization(),
                budget.min_spacing,
                budget.lease.clone(),
                deadline,
            )
            .await?;
    }
    Ok(())
}

impl UringEngine {
    async fn roundtrip(
        &self,
        req: &FetchRequest,
        url: Url,
        addrs: Vec<SocketAddr>,
        request_deadline: Instant,
    ) -> Result<FetchedPage, CrawlError> {
        let approval_deadline = req
            .approval_remaining()?
            .map(|remaining| Instant::now() + remaining);
        let deadline =
            approval_deadline.map_or(request_deadline, |until| until.min(request_deadline));
        let budget = oxcrawl_core::latency::Phase::start("http_origin_budget_wait");
        let admission = acquire_http_origin(req, &url, deadline).await;
        budget.complete(admission.is_ok());
        admission.map_err(|error| {
            if error.failure_code() == FailureCode::OriginWaitDeadline
                && approval_deadline.is_some_and(|until| until <= request_deadline)
            {
                CrawlError::PolicyDenied(
                    "regional origin wait exceeds source approval deadline".into(),
                )
            } else {
                error
            }
        })?;
        // Signer RPCs use the same ring. Never hold a ring permit while awaiting a signer:
        // otherwise a full set of signed requests would deadlock its own signer RPCs.
        let _signing_permit = if req.signing.is_some() {
            Some(
                oxcrawl_async::timeout_at(deadline, self.signing_admission.clone().acquire_owned())
                    .await
                    .map_err(|_| CrawlError::fetch("signing admission timed out"))?
                    .map_err(|_| CrawlError::fetch("signing admission closed"))?,
            )
        } else {
            None
        };
        req.approval_remaining()?;
        let handshake_permit = if self.parallel_handshake
            && req.signing.is_some()
            && url.scheme() == "https"
            && req.proxy.is_none()
            && !req.prefetch
            && req.method.eq_ignore_ascii_case("GET")
            && req.body.is_empty()
        {
            self.handshake_admission.clone().try_acquire_owned().ok()
        } else {
            None
        };
        let parallel = handshake_permit.is_some();
        // Sign a fresh copy per round trip; redirect state never carries old signature headers.
        let prepared;
        let req = if !parallel && let Some(context) = &req.signing {
            let signing = oxcrawl_core::latency::Phase::start("http_signing");
            let result = prepare_http_signature(context, req, &url, deadline).await;
            signing.complete(result.is_ok());
            prepared = result?;
            &prepared
        } else {
            req
        };
        let permit = match handshake_permit {
            Some(permit) => permit,
            None => oxcrawl_async::timeout_at(deadline, self.admission.clone().acquire_owned())
                .await
                .map_err(|_| CrawlError::fetch("uring admission timed out"))?
                .map_err(|_| CrawlError::fetch("uring engine shutting down"))?,
        };
        req.approval_remaining()?;
        if let Some(policy) = &req.network_policy {
            policy.0.before_submit(url.as_str())?;
        }
        let (publish_signature, pending_signature) = if parallel {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let host = url.host_str().unwrap_or("").to_string();
        let idx = Self::shard_for(&host, self.shards.len());
        let (tx, rx) = oneshot::channel();
        let deadline = if req.signing.is_some() {
            deadline.min(Instant::now() + Duration::from_secs(30))
        } else {
            deadline
        };
        let timing = WireTiming::new(&url);
        let job = Job {
            pending_signature,
            body_prefix: req.body_prefix.clone(),
            identity_body_limit: req.identity_body_limit,
            allow_large_pdf: req.allow_large_pdf
                && req.identity_body_limit.is_none()
                && !req.prefetch
                && !requires_http1(&req.method, &req.body),
            url: url.clone(),
            addrs,
            ua: req.user_agent.clone(),
            headers: req.headers.clone(),
            method: req.method.clone(),
            body: req.body.clone(),
            proxy: req.proxy.clone(),
            prefetch: req.prefetch,
            h2c: req.http2_prior_knowledge,
            deadline,
            reply: Reply {
                sender: tx,
                _permit: permit,
                timing,
            },
            coalesce: !parallel,
            proxy_addr: match req.proxy.as_ref() {
                Some(proxy) => Some(self.resolve_proxy(proxy).await?),
                None => None,
            },
        };
        let sender = self.shards[idx]
            .tx
            .as_ref()
            .ok_or_else(|| CrawlError::fetch("uring shard stopped"))?;
        sender
            .send(job)
            .await
            .map_err(|_| CrawlError::fetch("uring shard disconnected"))?;
        if let Err(error) = self.shards[idx].wake.notify() {
            // The job already belongs to the shard. Its timer still drains the inbox.
            tracing::warn!(%error, shard = idx, "io_uring shard notification failed");
        }
        if let (Some(publish), Some(context)) = (publish_signature, &req.signing) {
            let signing = oxcrawl_core::latency::Phase::start("http_signing");
            let result = prepare_http_signature(context, req, &url, deadline).await;
            signing.complete(result.is_ok());
            let signed = result?;
            signed.approval_remaining()?;
            if let Some(policy) = &signed.network_policy {
                policy.0.before_submit(url.as_str())?;
            }
            // A transport failure may have already retired the socket. Read
            // its original error below instead of replacing it with a gate error.
            let _ = publish.send(signed.headers);
            let _ = self.shards[idx].wake.notify();
        }
        let WireReply { result, timing } = rx
            .await
            .map_err(|_| CrawlError::fetch("uring reply dropped"))?;
        if let Some((timing, at)) = timing {
            timing.record(at, result.as_ref().err().map(CrawlError::failure_code));
        }
        let (response, _permit) = result?;
        response
            .into_page(deadline, read_only_method(&req.method))
            .await
    }

    async fn resolve_proxy(
        &self,
        proxy: &oxcrawl_core::ProxyConfig,
    ) -> Result<SocketAddr, CrawlError> {
        let url = if proxy.server.contains("://") {
            Url::parse(&proxy.server).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?
        } else {
            Url::parse(&format!("http://{}", proxy.server))
                .map_err(|err| CrawlError::InvalidUrl(err.to_string()))?
        };
        let host = url
            .host_str()
            .ok_or_else(|| CrawlError::fetch("proxy has no host"))?;
        let port = url.port_or_known_default().unwrap_or(80);
        let addrs = self.dns.resolve(host, port).await?;
        addrs
            .into_iter()
            .next()
            .ok_or_else(|| CrawlError::fetch("proxy dns returned no address"))
    }
}

fn shard_main(
    id: usize,
    rx: Receiver<Job>,
    wake: Arc<ShardWake>,
    sqpoll: bool,
    tls: Arc<ClientConfig>,
    ready: std::sync::mpsc::SyncSender<io::Result<RingCapabilities>>,
) {
    // ECS tasks commonly share the same host cpuset. Pinning every task's
    // first shard to host CPU 0 concentrates the fleet on the same cores.
    if std::env::var("OXCRAWL_PIN_CORES").ok().as_deref() == Some("1")
        && let Some(ids) = core_affinity::get_core_ids()
        && !ids.is_empty()
    {
        let core = ids[id % ids.len()];
        let _ = core_affinity::set_for_current(core);
    }
    let ring = match open_ring(512, sqpoll) {
        Ok(ring) => {
            if std::env::var("OXCRAWL_NAPI").ok().as_deref() == Some("1") {
                enable_napi(&ring);
            }
            ring
        }
        Err(err) => {
            tracing::error!(%err, "io_uring setup failed");
            let _ = ready.send(Err(err));
            return;
        }
    };
    let report = match RingCapabilities::probe(&ring) {
        Ok(report) => report,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let mut shard = Shard {
        id,
        rx,
        wake: wake.fd.as_raw_fd(),
        ring,
        conns: Vec::new(),
        free: Vec::new(),
        pool: HashMap::new(),
        pending: VecDeque::new(),
        host_inflight: HashMap::new(),
        wake_buf: [0; 8],
        timeout: types::Timespec::new().sec(0).nsec(50_000_000),
        tls,
        provided: false,
        buffers: vec![0u8; 32 * 8192],
        buf_len: 8192,
        shutting_down: false,
        wake_armed: false,
        timeout_armed: false,
        generations: Vec::new(),
        seen_tcp: HashSet::new(),
        zc_send: false,
        send_slab: Vec::new(),
        send_len: SEND_LEN,
        send_free: Vec::new(),
        zc_pending: HashMap::new(),
        shutdown_spins: 0,
    };
    advise_large(&mut shard.buffers);
    shard.provided = setup_buffers(&mut shard);
    shard.zc_send = setup_send_buffers(&mut shard);
    tracing::info!(
        shard = id,
        sqpoll,
        provided = shard.provided,
        zc_send = shard.zc_send,
        host_cap = host_cap(),
        streams = streams_per_conn(),
        ktls = std::env::var("OXCRAWL_KTLS").ok().as_deref() == Some("1"),
        "uring shard ready"
    );
    arm_wake(&mut shard);
    if ready.send(Ok(report)).is_err() {
        return;
    }
    let mut cqes = Vec::with_capacity(shard.ring.params().cq_entries() as usize);
    let timed_wait = shard.ring.params().is_feature_ext_arg();
    loop {
        let mut pool_deadline = None;
        loop {
            match shard.rx.try_recv() {
                Ok(job) => shard.pending.push_back(job),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    shard.shutting_down = true;
                    break;
                }
            }
        }
        if shard.shutting_down {
            for job in shard.pending.drain(..) {
                let _ = job
                    .reply
                    .send(Err(CrawlError::fetch("uring engine shutting down")));
            }
            let slots: Vec<u32> = shard
                .conns
                .iter()
                .enumerate()
                .filter_map(|(index, conn)| {
                    conn.as_ref()
                        .filter(|conn| conn.phase != Phase::Done)
                        .map(|_| index as u32)
                })
                .collect();
            for slot in slots {
                fail(&mut shard, slot, io::Error::other("shutdown"));
            }
            // A disconnect on an idle shard may have consumed its only wake.
            // Check for completed shutdown before entering a wait again.
            if shard.conns.iter().all(Option::is_none) {
                if shard.zc_pending.is_empty() || shard.shutdown_spins > 20 {
                    break;
                }
                shard.shutdown_spins += 1;
            }
            arm_timeout(&mut shard);
        } else {
            pump_pending(&mut shard);
            resume_signed_connections(&mut shard);
            nudge_second_dial(&mut shard);
            reap_timeouts(&mut shard);
            // Active operations still need regular deadline checks. A pool
            // with no active work only needs a wake at its next expiry.
            if !shard.pending.is_empty()
                || !shard.zc_pending.is_empty()
                || shard.conns.iter().any(Option::is_some)
            {
                arm_timeout(&mut shard);
            } else if !shard.pool.is_empty() {
                if timed_wait {
                    evict_idle(&mut shard);
                    pool_deadline = shard
                        .pool
                        .values()
                        .flatten()
                        .map(|item| item.idle_since + IDLE_TTL)
                        .min();
                } else {
                    arm_timeout(&mut shard);
                }
            }
        }
        let wait = if let Some(deadline) = pool_deadline {
            let remaining =
                types::Timespec::from(deadline.saturating_duration_since(Instant::now()));
            let args = types::SubmitArgs::new().timespec(&remaining);
            shard.ring.submitter().submit_with_args(1, &args)
        } else {
            shard.ring.submit_and_wait(1)
        };
        if wait
            .as_ref()
            .is_err_and(|error| error.raw_os_error() == Some(libc::ETIME))
        {
            evict_idle(&mut shard);
        } else if wait.is_err() {
            let _ = shard.ring.submit();
        }
        cqes.extend(shard.ring.completion());
        for cqe in cqes.drain(..) {
            let (ud, result, flags) = (cqe.user_data(), cqe.result(), cqe.flags());
            if unpack(ud).2 == OP_WAKE {
                // Clear before the next inbox drain. A producer racing this
                // edge either has its job drained or posts a fresh wake.
                wake.consumed();
            }
            handle_cqe(&mut shard, ud, result, flags);
        }
        if !shard.shutting_down {
            arm_wake(&mut shard);
        }
    }
    if !shard.zc_pending.is_empty() {
        // A zerocopy send can still be reading the slab after its data CQE.
        // Leak the pages until process exit so ring teardown cannot use them
        // after they are freed.
        std::mem::forget(std::mem::take(&mut shard.send_slab));
    }
    for pooled in shard.pool.values() {
        for item in pooled {
            // SAFETY: The shard owns each idle descriptor exclusively.
            unsafe { libc::close(item.fd) };
        }
    }
    let _ = shard.id;
}

fn enable_napi(ring: &IoUring) {
    // Linux 6.9+: the shard thread busy-polls the NIC napi context instead of
    // waiting for an interrupt between completions. Failure leaves the ring
    // on the normal interrupt path.
    let mut napi = types::Napi::new()
        .set_busy_poll_timeout(50)
        .set_prefer_busy_poll(true)
        .set_tracking(types::NapiTracking::Dynamic);
    match ring.submitter().register_napi(&mut napi) {
        Ok(()) => tracing::info!("io_uring napi busy-poll enabled"),
        Err(err) => tracing::warn!(%err, "io_uring napi busy-poll unavailable"),
    }
}

fn advise_large(buffer: &mut [u8]) {
    if buffer.len() < 256 * 1024 {
        return;
    }
    // SAFETY: The slice bounds the live allocation. These advice operations
    // may change its backing pages without changing the virtual addresses or bytes.
    unsafe {
        libc::madvise(
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            libc::MADV_HUGEPAGE,
        );
        libc::madvise(
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            libc::MADV_COLLAPSE,
        );
    }
}

fn open_ring(entries: u32, sqpoll: bool) -> io::Result<IoUring> {
    if sqpoll {
        let mut builder = IoUring::builder();
        // DEFER_TASKRUN and COOP_TASKRUN cannot be combined with SQPOLL.
        builder
            .setup_no_sqarray()
            .setup_sqpoll(2_000)
            .setup_single_issuer();
        if let Ok(ring) = builder.build(entries) {
            return Ok(ring);
        }
    }
    let mut builder = IoUring::builder();
    builder
        .setup_no_sqarray()
        .setup_single_issuer()
        .setup_coop_taskrun()
        .setup_defer_taskrun();
    match builder.build(entries) {
        Ok(ring) => Ok(ring),
        Err(_) => IoUring::builder().setup_no_sqarray().build(entries),
    }
}

fn setup_buffers(shard: &mut Shard) -> bool {
    let op =
        opcode::ProvideBuffers::new(shard.buffers.as_mut_ptr(), shard.buf_len as i32, 32, 1, 0)
            .build()
            .user_data(pack(u32::MAX, 0, OP_PROVIDE));
    if push_sq(&mut shard.ring, &op).is_err() {
        return false;
    }
    if shard.ring.submit_and_wait(1).is_err() {
        return false;
    }
    match shard.ring.completion().next() {
        Some(cqe) => cqe.result() >= 0,
        None => false,
    }
}

/// Register a fixed send slab. Provided-buffer recv is a different mechanism
/// and stays in place. Send uses `SendZc` with `buf_index` because io_uring
/// 0.7's plain `Send` opcode cannot name a registered buffer. If registration
/// or a later send fails, sends fall back to an ordinary buffer.
fn setup_send_buffers(shard: &mut Shard) -> bool {
    shard.send_len = SEND_LEN;
    shard.send_slab = vec![0u8; SEND_BUFS * SEND_LEN];
    advise_large(&mut shard.send_slab);
    let mut iov = Vec::with_capacity(SEND_BUFS);
    for buffer in shard.send_slab.as_chunks_mut::<SEND_LEN>().0 {
        iov.push(libc::iovec {
            iov_base: buffer.as_mut_ptr().cast(),
            iov_len: buffer.len(),
        });
    }
    // SAFETY: `send_slab` is not resized. It outlives the ring, or it is
    // forgotten when a zerocopy notification is still outstanding at shutdown.
    let ok = unsafe { shard.ring.submitter().register_buffers(&iov) }.is_ok();
    if ok {
        shard.send_free.extend(0..SEND_BUFS as u16);
        true
    } else {
        shard.send_slab.clear();
        false
    }
}

fn arm_wake(shard: &mut Shard) {
    if shard.wake_armed {
        return;
    }
    let op = opcode::Read::new(
        types::Fd(shard.wake),
        shard.wake_buf.as_mut_ptr(),
        shard.wake_buf.len() as u32,
    )
    .build()
    .user_data(pack(u32::MAX, 0, OP_WAKE));
    if push_sq(&mut shard.ring, &op).is_ok() {
        shard.wake_armed = true;
    }
}

fn arm_timeout(shard: &mut Shard) {
    if shard.timeout_armed {
        return;
    }
    let op = opcode::Timeout::new(&shard.timeout)
        .build()
        .user_data(pack(u32::MAX, 0, OP_TIMEOUT));
    if push_sq(&mut shard.ring, &op).is_ok() {
        shard.timeout_armed = true;
    }
}

fn push_sq(ring: &mut IoUring, entry: &squeue::Entry) -> io::Result<()> {
    // SAFETY: Call sites build entries from stable shard or boxed connection
    // storage, or from pointer-free operations. Target CQEs drive release of
    // connection storage, and registered buffers remain owned by the shard.
    unsafe {
        if ring.submission().push(entry).is_err() {
            ring.submit()?;
            ring.submission()
                .push(entry)
                .map_err(|err| io::Error::other(err.to_string()))?;
        }
    }
    Ok(())
}

fn pump_pending(shard: &mut Shard) {
    let mut deferred = VecDeque::new();
    while let Some(job) = shard.pending.pop_front() {
        if job.reply.is_closed() {
            continue;
        }
        if job.deadline <= Instant::now() {
            let _ = job.reply.send(Err(CrawlError::fetch(
                "uring queue timed out (deadline exceeded)",
            )));
            continue;
        }
        let host_key = job_pool_key(&job);
        let inflight = shard.host_inflight.get(&host_key).copied().unwrap_or(0);
        if inflight >= host_cap() {
            deferred.push_back(job);
            continue;
        }
        if let Err(err) = start_job(shard, job) {
            // `start_job` consumes the job only on success. On error the caller still
            // has no reply handle here, so this path is unused. Kept for the type.
            let _ = err;
        }
    }
    shard.pending.append(&mut deferred);
}

/// Start with one address per family, then allow more already-vetted addresses
/// to recover from a bad endpoint without replaying an HTTP request.
fn race_addrs(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    const LIMIT: usize = 4;
    let mut selected = Vec::with_capacity(addrs.len().min(LIMIT));
    selected.extend(addrs.iter().copied().find(SocketAddr::is_ipv4));
    selected.extend(addrs.iter().copied().find(SocketAddr::is_ipv6));
    for &addr in addrs {
        if selected.len() == LIMIT {
            break;
        }
        if !selected.contains(&addr) {
            selected.push(addr);
        }
    }
    selected
}

fn pool_key(url: &Url, h2c: bool) -> String {
    let mut key = format!(
        "{}://{}:{}",
        url.scheme(),
        url.host_str().unwrap_or(""),
        url.port_or_known_default().unwrap_or(0)
    );
    if h2c {
        key.push_str("/h2c");
    }
    key
}

fn requires_http1(method: &str, body: &[u8]) -> bool {
    !body.is_empty() || (!method.is_empty() && !method.eq_ignore_ascii_case("GET"))
}

fn job_pool_key(job: &Job) -> String {
    let mut key = pool_key(&job.url, job.h2c);
    if requires_http1(&job.method, &job.body) {
        key.push_str("/http1");
    }
    if let Some(proxy) = &job.proxy {
        let identity = format!("{:?}|{:?}|{}", proxy.username, proxy.password, proxy.server);
        key.push_str(&format!("/proxy/{:016x}", xxh3(identity.as_bytes())));
    }
    key
}

fn dial_key(url: &Url) -> String {
    format!(
        "{}:{}",
        url.host_str().unwrap_or(""),
        url.port_or_known_default().unwrap_or(0)
    )
}

fn start_job(shard: &mut Shard, mut job: Job) -> io::Result<()> {
    let mut parser = Http1::for_method(job.prefetch, &job.method, job.identity_body_limit);
    parser.allow_large_pdf = job.allow_large_pdf;
    let host_key = job_pool_key(&job);
    if job.coalesce
        && !requires_http1(&job.method, &job.body)
        && let Some(slot) = h2_slot(shard, &host_key, &job)
    {
        attach_h2(shard, slot, job);
        return Ok(());
    }
    let dkey = dial_key(&job.url);
    if let Some(mut pooled) = shard.pool.get_mut(&host_key).and_then(|v| v.pop()) {
        if let Some(timing) = job.reply.timing.as_mut() {
            timing.connection = "pooled";
        }
        let slot = alloc_slot(shard);
        let conn = Conn {
            pending_signature: job.pending_signature,
            pre_signature_plain: Vec::new(),
            body_prefix: job.body_prefix.clone(),
            identity_body_limit: job.identity_body_limit,
            generation: bump_generation(shard, slot),
            fd: pooled.fd,
            alt_fd: -1,
            alt_ud: 0,
            host_key: host_key.clone(),
            url: job.url.clone(),
            ua: job.ua,
            method: job.method.clone(),
            body: job.body.clone(),
            proxy_auth: proxy_authorization(job.proxy.as_ref()),
            extra: job.headers,
            prefetch: job.prefetch,
            deadline: job.deadline,
            reply: Some(job.reply),
            tls: pooled.tls.take(),
            ktls: false,
            h2: pooled.h2.take(),
            http: parser,
            phase: Phase::Body,
            out_buf: Vec::new(),
            out_off: 0,
            proxy_buf: Vec::new(),
            recv_buf: vec![0; 16 * 1024],
            private_recv: false,
            send_on: false,
            recv_on: false,
            inflight: 0,
            send_ud: 0,
            recv_ud: 0,
            proxy_left: false,
            sock_addr: None,
            alt_addr: None,
            remaining_addrs: VecDeque::new(),
            started: Instant::now(),
            pool_on_idle: false,
            h2c: job.h2c,
            credited: 1,
            h2_queue: Vec::new(),
            h2_live: Vec::new(),
            held: Vec::new(),
            pending_app: Vec::new(),
            dial_key: dkey,
            peer: None,
            tfo: false,
            tfo_retried: false,
            saw_eof: false,
            finish_after_flush: false,
            plain_send: false,
        };
        shard.conns[slot as usize] = Some(Box::new(conn));
        *shard.host_inflight.entry(host_key).or_insert(0) += 1;
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        if let Err(err) = begin_request(conn) {
            fail(shard, slot, io::Error::other(err));
            return Ok(());
        }
        let _ = pooled.fd;
        flush_h2_queue(shard, slot);
        pump_conn(shard, slot);
        return Ok(());
    }
    if let Some(timing) = job.reply.timing.as_mut() {
        timing.connection = "new";
    }
    let Some(first) = job.addrs.first().copied() else {
        let _ = job.reply.send(Err(CrawlError::fetch("no address")));
        return Ok(());
    };
    let (fd, sock_addr) = match dial(first) {
        Ok(pair) => pair,
        Err(err) => {
            let _ = job
                .reply
                .send(Err(CrawlError::Io(err).diagnosed(FailureCode::Connect)));
            return Ok(());
        }
    };
    // Avoid sending signed request bytes in TCP Fast Open, which has replay caveats.
    let signed = job.pending_signature.is_some()
        || job
            .headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("signature-input"));
    let tfo =
        !signed && job.proxy.is_none() && shard.seen_tcp.contains(&dkey) && enable_fastopen(fd);
    // The second family waits 200ms. Dialing it immediately leaves its fd
    // attached for the whole response, and that blocks keep-alive reuse.
    let remaining_addrs = if job.proxy.is_none() {
        job.addrs.into_iter().skip(1).collect()
    } else {
        VecDeque::new()
    };
    let slot = alloc_slot(shard);
    let mut conn = Conn {
        pending_signature: job.pending_signature,
        pre_signature_plain: Vec::new(),
        body_prefix: job.body_prefix.clone(),
        identity_body_limit: job.identity_body_limit,
        generation: bump_generation(shard, slot),
        fd,
        alt_fd: -1,
        alt_ud: 0,
        host_key: host_key.clone(),
        url: job.url,
        ua: job.ua,
        method: job.method,
        body: job.body,
        proxy_auth: proxy_authorization(job.proxy.as_ref()),
        extra: job.headers,
        prefetch: job.prefetch,
        deadline: job.deadline,
        reply: Some(job.reply),
        tls: None,
        ktls: false,
        h2: None,
        http: parser,
        phase: Phase::Connect,
        out_buf: Vec::new(),
        out_off: 0,
        proxy_buf: Vec::new(),
        recv_buf: vec![0; 16 * 1024],
        private_recv: false,
        send_on: false,
        recv_on: false,
        inflight: 0,
        send_ud: 0,
        recv_ud: 0,
        proxy_left: job.proxy.is_some(),
        sock_addr: Some(sock_addr),
        alt_addr: None,
        remaining_addrs,
        started: Instant::now(),
        pool_on_idle: false,
        h2c: job.h2c,
        credited: 1,
        h2_queue: Vec::new(),
        h2_live: Vec::new(),
        held: Vec::new(),
        pending_app: Vec::new(),
        dial_key: dkey,
        peer: Some(first),
        tfo,
        tfo_retried: false,
        saw_eof: false,
        finish_after_flush: false,
        plain_send: false,
    };
    // Proxy dials the proxy address instead. Rebuild when a proxy is set.
    if job.proxy.is_some()
        && let Some(addr) = job.proxy_addr
    {
        // SAFETY: Both dials are owned by this connection and no SQE was armed.
        unsafe { libc::close(conn.fd) };
        if conn.alt_fd >= 0 {
            // SAFETY: This is the unused alternate descriptor from the same dial.
            unsafe { libc::close(conn.alt_fd) };
            conn.alt_fd = -1;
        }
        match dial(addr) {
            Ok((fd, sa)) => {
                conn.fd = fd;
                conn.sock_addr = Some(sa);
            }
            Err(err) => {
                if let Some(reply) = conn.reply.take() {
                    let _ = reply.send(Err(CrawlError::Io(err).diagnosed(FailureCode::Connect)));
                }
                return Ok(());
            }
        }
    }
    shard.conns[slot as usize] = Some(Box::new(conn));
    *shard.host_inflight.entry(host_key).or_insert(0) += 1;
    arm_connect(shard, slot, false);
    Ok(())
}

fn nudge_second_dial(shard: &mut Shard) {
    let due: Vec<u32> = shard
        .conns
        .iter()
        .enumerate()
        .filter_map(|(i, conn)| {
            let conn = conn.as_ref()?;
            if conn.phase == Phase::Connect
                && conn.alt_fd < 0
                && !conn.remaining_addrs.is_empty()
                && Instant::now() < conn.deadline
                && conn.started.elapsed() >= Duration::from_millis(200)
            {
                Some(i as u32)
            } else {
                None
            }
        })
        .collect();
    for slot in due {
        let Some(addr) = shard.conns[slot as usize]
            .as_mut()
            .and_then(|conn| conn.remaining_addrs.pop_front())
        else {
            continue;
        };
        if shard.conns[slot as usize]
            .as_ref()
            .is_some_and(|conn| conn.phase != Phase::Connect || conn.alt_fd >= 0)
        {
            continue;
        }
        let (fd, sa) = match dial(addr) {
            Ok(pair) => pair,
            Err(_) => continue,
        };
        let dial_key = shard.conns[slot as usize]
            .as_ref()
            .map(|conn| conn.dial_key.clone());
        if dial_key
            .as_ref()
            .is_some_and(|key| shard.seen_tcp.contains(key))
        {
            let _ = enable_fastopen(fd);
        }
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            conn.alt_fd = fd;
            conn.alt_addr = Some(sa);
        } else {
            // SAFETY: The newly opened alternate was never installed or submitted.
            unsafe { libc::close(fd) };
            continue;
        }
        arm_connect(shard, slot, true);
    }
}

fn enable_fastopen(fd: RawFd) -> bool {
    let on: libc::c_int = 1;
    // SAFETY: setsockopt copies exactly one initialized c_int during the call.
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_FASTOPEN_CONNECT,
            &on as *const libc::c_int as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        ) == 0
    }
}

fn tfo_rejected(err: i32) -> bool {
    matches!(
        err,
        libc::EOPNOTSUPP | libc::EINVAL | libc::EPROTONOSUPPORT | libc::ENOPROTOOPT
    )
}

fn retry_without_tfo(shard: &mut Shard, slot: u32) -> bool {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return false;
    };
    if !conn.tfo || conn.tfo_retried {
        return false;
    }
    let Some(peer) = conn.peer else {
        return false;
    };
    conn.tfo = false;
    conn.tfo_retried = true;
    if conn.fd >= 0 {
        // SAFETY: The primary connect has completed and the shard owns the fd.
        unsafe { libc::close(conn.fd) };
        conn.fd = -1;
    }
    match dial(peer) {
        Ok((fd, sa)) => {
            conn.fd = fd;
            conn.sock_addr = Some(sa);
        }
        Err(_) => return false,
    }
    arm_connect(shard, slot, false);
    true
}

fn dial(addr: SocketAddr) -> io::Result<(RawFd, SockAddr)> {
    let domain = if addr.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nonblocking(true)?;
    sock.set_tcp_nodelay(true)?;
    tune_tcp(sock.as_raw_fd());
    // A large receive window lets the server put a small page in the first
    // flight. The default autotune window starts too small and the next
    // flight waits out a full RTT.
    let _ = sock.set_recv_buffer_size(256 * 1024);
    let _ = sock.set_send_buffer_size(256 * 1024);
    let sa = SockAddr::from(addr);
    let fd = sock.as_raw_fd();
    quickack(fd);
    let fd = sock.into_raw_fd();
    Ok((fd, sa))
}

fn tune_tcp(fd: RawFd) {
    let one: libc::c_int = 1;
    let lowat: libc::c_int = 16 * 1024;
    let len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: Each option points to initialized bytes of the supplied length
    // and setsockopt consumes them before returning.
    unsafe {
        // Linux 4.2. connect() picks the ephemeral port, so a crawler opening
        // many sockets does not serialize on the bind hash.
        libc::setsockopt(
            fd,
            libc::IPPROTO_IP,
            libc::IP_BIND_ADDRESS_NO_PORT,
            &one as *const libc::c_int as *const libc::c_void,
            len,
        );
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NOTSENT_LOWAT,
            &lowat as *const libc::c_int as *const libc::c_void,
            len,
        );
        // BBR is available without extra privileges on current kernels. A
        // missing module leaves the socket on the default congestion control.
        let algo = b"bbr";
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_CONGESTION,
            algo.as_ptr() as *const libc::c_void,
            algo.len() as libc::socklen_t,
        );
    }
}

fn quickack(fd: RawFd) {
    let on: libc::c_int = 1;
    // SAFETY: setsockopt copies exactly one initialized c_int during the call.
    unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_QUICKACK,
            &on as *const libc::c_int as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

/// Feed every byte of one recv into rustls. One `read_tls` stops at 4KiB.
fn drain_tls(
    tls: &mut rustls::ClientConnection,
    bytes: &[u8],
) -> io::Result<(Vec<u8>, bool, bool)> {
    let mut cursor = io::Cursor::new(bytes);
    let mut plain = Vec::new();
    while (cursor.position() as usize) < bytes.len() {
        let before = cursor.position();
        match tls.read_tls(&mut cursor) {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::Other => {}
            Err(err) => return Err(err),
        }
        let state = tls
            .process_new_packets()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        let nplain = state.plaintext_bytes_to_read();
        if nplain > 0 {
            let mut chunk = vec![0u8; nplain];
            io::Read::read_exact(&mut tls.reader(), &mut chunk)
                .map_err(|_| io::Error::other("tls plaintext"))?;
            plain.extend_from_slice(&chunk);
        }
        if cursor.position() == before {
            break;
        }
    }
    Ok((
        plain,
        !tls.is_handshaking(),
        tls.alpn_protocol() == Some(b"h2"),
    ))
}

fn alloc_slot(shard: &mut Shard) -> u32 {
    if let Some(slot) = shard.free.pop() {
        return slot;
    }
    let slot = shard.conns.len() as u32;
    shard.conns.push(None);
    slot
}

fn bump_generation(shard: &mut Shard, slot: u32) -> u16 {
    let idx = slot as usize;
    if shard.generations.len() <= idx {
        shard.generations.resize(idx + 1, 0);
    }
    let next = shard.generations[idx].wrapping_add(1).max(1);
    shard.generations[idx] = next;
    next
}

fn arm_connect(shard: &mut Shard, slot: u32, alt: bool) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    let (fd, addr) = if alt {
        (conn.alt_fd, conn.alt_addr.as_ref())
    } else {
        (conn.fd, conn.sock_addr.as_ref())
    };
    let Some(addr) = addr else {
        return;
    };
    let ud = pack(
        slot,
        conn.generation,
        if alt { OP_CONNECT_ALT } else { OP_CONNECT },
    );
    if alt {
        conn.alt_ud = ud;
    }
    conn.inflight += 1;
    let op = opcode::Connect::new(types::Fd(fd), addr.as_ptr() as *const _, addr.len())
        .build()
        .user_data(ud);
    let _ = push_sq(&mut shard.ring, &op);
}

fn release_zc(shard: &mut Shard, ud: u64) {
    if let Some(id) = shard.zc_pending.remove(&ud) {
        shard.send_free.push(id);
    }
}

fn handle_cqe(shard: &mut Shard, ud: u64, result: i32, flags: u32) {
    let (slot, generation, op) = unpack(ud);
    // Zerocopy send posts a second CQE when the kernel drops the buffer.
    // That notification is not a byte count and must not touch inflight.
    if op == OP_SEND_ZC && cqueue::notif(flags) {
        release_zc(shard, ud);
        return;
    }
    if op == OP_WAKE {
        shard.wake_armed = false;
        return;
    }
    if op == OP_TIMEOUT {
        shard.timeout_armed = false;
        evict_idle(shard);
        return;
    }
    if op == OP_PROVIDE || slot == u32::MAX {
        return;
    }
    // Buffer selection transfers ownership on every CQE, even if cancellation
    // or an earlier CQE already completed this connection. Return buffers for
    // discarded completions before any stale/done/error early return.
    if matches!(op, OP_RECV | OP_RECV_MULTI)
        && (result < 0
            || !shard
                .conns
                .get(slot as usize)
                .and_then(|c| c.as_ref())
                .is_some_and(|conn| conn.generation == generation && conn.phase != Phase::Done))
        && let Some(id) = buffer_id(flags)
    {
        recycle_provided(shard, id);
    }
    let (phase, inflight) = {
        let Some(conn) = shard.conns.get_mut(slot as usize).and_then(|c| c.as_mut()) else {
            if op == OP_SEND_ZC && flags & (1 << 1) == 0 {
                release_zc(shard, ud);
            }
            return;
        };
        if conn.generation != generation {
            if op == OP_SEND_ZC && flags & (1 << 1) == 0 {
                release_zc(shard, ud);
            }
            return;
        }
        // Multishot recv stays inflight until the kernel clears IORING_CQE_F_MORE.
        // A zerocopy send's MORE flag only promises the buffer notification.
        let more = op == OP_RECV_MULTI && flags & (1 << 1) != 0;
        if !more {
            conn.inflight = conn.inflight.saturating_sub(1);
            if op == OP_RECV || op == OP_RECV_MULTI {
                conn.recv_on = false;
            }
        }
        (conn.phase, conn.inflight)
    };
    if phase == Phase::Done {
        // Bytes consumed after HTTP completion were not passed through rustls.
        // Reusing this socket would skip TLS sequence numbers (or unread HTTP
        // control data), so close it only after all CQEs release ownership.
        if matches!(op, OP_RECV | OP_RECV_MULTI)
            && result >= 0
            && let Some(conn) = shard.conns[slot as usize].as_mut()
        {
            conn.pool_on_idle = false;
        }
        if op == OP_SEND_ZC && flags & (1 << 1) == 0 {
            release_zc(shard, ud);
        }
        if inflight == 0 {
            park_if_pooled(shard, slot);
            release(shard, slot);
        }
        return;
    }
    if op == OP_CANCEL {
        // Cancellation can race a successful completion (ENOENT).
        return;
    }
    if matches!(op, OP_CONNECT | OP_CONNECT_ALT) {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        if phase != Phase::Connect {
            // The other socket already won. Release only the losing descriptor.
            if conn.alt_fd >= 0 {
                // SAFETY: The late connect CQE completed the owned losing dial.
                unsafe { libc::close(conn.alt_fd) };
                conn.alt_fd = -1;
            }
            return;
        }
        if result < 0 {
            if op == OP_CONNECT && tfo_rejected(-result) && retry_without_tfo(shard, slot) {
                return;
            }
            let conn = shard.conns[slot as usize].as_mut().unwrap();
            if op == OP_CONNECT_ALT {
                // SAFETY: The failure CQE belongs to this alternate descriptor.
                unsafe { libc::close(conn.alt_fd) };
                conn.alt_fd = -1;
                if conn.fd >= 0 {
                    return;
                }
            } else {
                if conn.fd >= 0 {
                    // SAFETY: The failure CQE belongs to this primary descriptor.
                    unsafe { libc::close(conn.fd) };
                    conn.fd = -1;
                }
                if conn.alt_fd >= 0 {
                    return;
                }
            }
            // Both connects have completed. The primary sockaddr is free to
            // reuse even if the alternate reported the final failure.
            while Instant::now() < conn.deadline
                && let Some(next) = conn.remaining_addrs.pop_front()
            {
                if let Ok((fd, addr)) = dial(next) {
                    conn.fd = fd;
                    conn.sock_addr = Some(addr);
                    conn.peer = Some(next);
                    conn.tfo = false;
                    conn.started = Instant::now();
                    arm_connect(shard, slot, false);
                    return;
                }
            }
        }
    }
    if op == OP_RECV_MULTI && result == -libc::ENOBUFS && flags & (1 << 1) == 0 {
        // The multishot receive has ended. Continue on the same socket using
        // this connection's existing buffer, without replaying the request.
        shard.conns[slot as usize].as_mut().unwrap().private_recv = true;
        arm_recv(shard, slot);
        return;
    }
    if result < 0 && op == OP_SEND_ZC {
        if flags & (1 << 1) == 0 {
            release_zc(shard, ud);
        }
        let err = -result;
        let unsupported = matches!(
            err,
            libc::EOPNOTSUPP | libc::EINVAL | libc::ENOSYS | libc::EPROTONOSUPPORT | libc::EPERM
        );
        let dead = matches!(
            err,
            libc::EPIPE | libc::ECONNRESET | libc::ECONNABORTED | libc::ENOTCONN | libc::ETIMEDOUT
        );
        if !dead {
            if unsupported {
                shard.zc_send = false;
            }
            if let Some(conn) = shard.conns[slot as usize].as_mut() {
                conn.send_on = false;
                conn.plain_send = true;
            }
            arm_send_buf(shard, slot);
            if let Some(conn) = shard.conns[slot as usize].as_mut() {
                conn.plain_send = false;
            }
            if shard.conns[slot as usize]
                .as_ref()
                .is_some_and(|c| c.send_on)
            {
                return;
            }
        }
        fail(shard, slot, io::Error::from_raw_os_error(err));
        return;
    }
    if result < 0 {
        fail(shard, slot, io::Error::from_raw_os_error(-result));
        return;
    }
    match op {
        OP_CONNECT | OP_CONNECT_ALT => on_connect(shard, slot, ud),
        OP_SEND | OP_SEND_ZC => {
            if op == OP_SEND_ZC && flags & (1 << 1) == 0 {
                release_zc(shard, ud);
            }
            on_send(shard, slot, result as usize);
        }
        OP_RECV | OP_RECV_MULTI => on_recv(shard, slot, result as usize, flags),
        _ => {}
    }
}

fn proxy_authorization(proxy: Option<&oxcrawl_core::ProxyConfig>) -> String {
    let Some(proxy) = proxy else {
        return String::new();
    };
    match (&proxy.username, &proxy.password) {
        (Some(user), Some(pass)) => {
            let token = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            format!("Proxy-Authorization: Basic {token}\r\n")
        }
        _ => String::new(),
    }
}

fn on_connect(shard: &mut Shard, slot: u32, ud: u64) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if let Some(timing) = conn.reply.as_mut().and_then(|reply| reply.timing.as_mut()) {
        timing.tcp_us = Some(conn.started.elapsed().as_micros() as u64);
    }
    let loser = if ud == conn.alt_ud {
        std::mem::swap(&mut conn.fd, &mut conn.alt_fd);
        pack(slot, conn.generation, OP_CONNECT)
    } else {
        conn.alt_ud
    };
    if conn.alt_fd >= 0 {
        // Keep the loser's fd and sockaddr alive until its own CQE arrives.
        let cancel = opcode::AsyncCancel::new(loser).build().user_data(pack(
            slot,
            conn.generation,
            OP_CANCEL,
        ));
        conn.inflight += 1;
        let _ = push_sq(&mut shard.ring, &cancel);
    }
    conn.remaining_addrs.clear();
    let remember = !conn.proxy_left;
    let dkey = conn.dial_key.clone();
    if conn.proxy_left {
        conn.phase = Phase::Proxy;
        let host = conn.url.host_str().unwrap_or("");
        let port = conn.url.port_or_known_default().unwrap_or(80);
        conn.out_buf = format!(
            "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n{}\r\n",
            conn.proxy_auth
        )
        .into_bytes();
        conn.out_off = 0;
        arm_send_buf(shard, slot);
        return;
    }
    if remember {
        if shard.seen_tcp.len() >= 4096 {
            shard.seen_tcp.clear();
        }
        shard.seen_tcp.insert(dkey);
    }
    after_tcp(shard, slot);
}

fn after_tcp(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.url.scheme() == "https" && conn.tls.is_none() && !conn.ktls {
        let host = conn.url.host_str().unwrap_or("").to_string();
        let config = if requires_http1(&conn.method, &conn.body) {
            // Never send HTTP/1 bytes after negotiating h2. Request bodies stay
            // on the ring's HTTP/1 transport until h2 upload flow control exists.
            let mut config = (*shard.tls).clone();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        } else {
            shard.tls.clone()
        };
        match rustls::pki_types::ServerName::try_from(host) {
            Ok(name) => match rustls::ClientConnection::new(config, name) {
                Ok(mut tls) => {
                    tls.set_buffer_limit(Some(oxcrawl_core::MAX_BODY_BYTES + 128 * 1024));
                    conn.tls = Some(tls);
                    conn.phase = Phase::Tls;
                    if let Some(timing) =
                        conn.reply.as_mut().and_then(|reply| reply.timing.as_mut())
                    {
                        timing.tls_started = Some(Instant::now());
                    }
                }
                Err(err) => {
                    fail(shard, slot, io::Error::other(err.to_string()));
                    return;
                }
            },
            Err(err) => {
                fail(shard, slot, io::Error::other(err.to_string()));
                return;
            }
        }
        pump_conn(shard, slot);
        return;
    }
    conn.phase = Phase::Body;
    if let Err(err) = begin_request(shard.conns[slot as usize].as_mut().unwrap()) {
        fail(shard, slot, io::Error::other(err));
        return;
    }
    dispatch_queued(shard, slot);
    pump_conn(shard, slot);
}

/// Each in-flight request keeps its own congestion window. A connection that
/// already carries `streams_per_conn` requests is left alone so the next
/// request dials, or reuses another warm socket. The default is one stream:
/// five concurrent page fetches open five sockets instead of queueing on
/// one window. Set `OXCRAWL_STREAMS` above 1 to multiplex.
fn conn_load(conn: &Conn) -> usize {
    usize::from(conn.reply.is_some()) + conn.h2_live.len() + conn.h2_queue.len()
}

fn h2_slot(shard: &Shard, host_key: &str, job: &Job) -> Option<u32> {
    shard.conns.iter().enumerate().find_map(|(index, conn)| {
        let conn = conn.as_ref()?;
        if conn.host_key != host_key
            || conn.pending_signature.is_some()
            || conn.saw_eof
            || conn.phase == Phase::Done
            || conn.finish_after_flush
            || conn_load(conn) >= streams_per_conn()
        {
            return None;
        }
        let join = if let Some(h2) = &conn.h2 {
            h2.accepting()
        } else {
            // An unfinished handshake is still owned by its original request.
            job.deadline <= conn.deadline
                && (job.h2c && conn.h2c
                    || (conn.url.scheme() == "https"
                        && matches!(conn.phase, Phase::Connect | Phase::Tls | Phase::Proxy)))
        };
        join.then_some(index as u32)
    })
}

fn attach_h2(shard: &mut Shard, slot: u32, mut job: Job) {
    if let Some(timing) = job.reply.timing.as_mut() {
        timing.connection = "shared_h2";
    }
    let host_key = shard.conns[slot as usize]
        .as_ref()
        .unwrap()
        .host_key
        .clone();
    let open_now = {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        conn.credited = conn.credited.saturating_add(1);
        conn.phase == Phase::Body && conn.h2.as_ref().is_some_and(|h2| h2.can_open())
    };
    *shard.host_inflight.entry(host_key).or_insert(0) += 1;
    let opened = if open_now {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        open_h2_stream(
            conn,
            job.url,
            job.ua,
            job.headers,
            Some((job.reply, job.deadline)),
            job.body_prefix,
            job.identity_body_limit,
            job.allow_large_pdf,
        )
    } else {
        shard.conns[slot as usize]
            .as_mut()
            .unwrap()
            .h2_queue
            .push(job);
        Ok(())
    };
    if let Err(err) = opened {
        fail(shard, slot, io::Error::other(err));
        return;
    }
    flush_h2_queue(shard, slot);
    if shard
        .conns
        .get(slot as usize)
        .and_then(|conn| conn.as_ref())
        .is_some()
    {
        pump_conn(shard, slot);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Both initial and queued requests supply stream-specific options"
)]
fn open_h2_stream(
    conn: &mut Conn,
    url: Url,
    ua: String,
    extra: Vec<(String, String)>,
    reply: Option<(Reply, Instant)>,
    body_prefix: Option<mpsc::Sender<oxcrawl_core::BodyPrefix>>,
    identity_body_limit: Option<usize>,
    allow_large_pdf: bool,
) -> Result<(), String> {
    oxcrawl_core::request_signing::check_send_window(&extra).map_err(|e| e.to_string())?;
    let h2 = conn.h2.get_or_insert_with(H2Machine::new);
    let bytes = h2.request_bytes(&url, &ua, &extra, identity_body_limit);
    if let Some(err) = h2.fatal() {
        let err = err.to_string();
        if let Some((reply, _)) = reply {
            let _ = reply.send(Err(CrawlError::fetch(err.clone())));
        }
        return Err(err);
    }
    let id = h2.opened_stream();
    if allow_large_pdf {
        h2.enable_large_pdf(id);
    }
    if let Some((mut reply, deadline)) = reply {
        if let Some(timing) = reply.timing.as_mut() {
            timing.request("h2");
        }
        conn.h2_live.push(H2Live {
            id,
            url,
            deadline,
            reply,
            body_prefix,
        });
    }
    queue_app(conn, &bytes)
}

fn dispatch_queued(shard: &mut Shard, slot: u32) {
    let h2 = shard
        .conns
        .get(slot as usize)
        .and_then(|conn| conn.as_ref())
        .is_some_and(|conn| conn.h2.is_some() || conn.h2c);
    if h2 {
        flush_h2_queue(shard, slot);
    } else {
        spill_queued(shard, slot);
    }
}

/// Move unsent jobs off a connection that cannot open streams for them.
fn spill_queued(shard: &mut Shard, slot: u32) {
    let jobs = match shard.conns[slot as usize].as_mut() {
        Some(conn) => std::mem::take(&mut conn.h2_queue),
        None => return,
    };
    if jobs.is_empty() {
        return;
    }
    let n = jobs.len() as u32;
    if let Some(conn) = shard.conns[slot as usize].as_mut() {
        conn.credited = conn.credited.saturating_sub(n);
        let host = conn.host_key.clone();
        if let Some(count) = shard.host_inflight.get_mut(&host) {
            *count = count.saturating_sub(n);
        }
    }
    for mut job in jobs {
        if job.reply.is_closed() {
            continue;
        }
        if job.deadline <= Instant::now() {
            let _ = job.reply.send(Err(CrawlError::fetch(
                "uring fetch timed out (deadline exceeded)",
            )));
            continue;
        }
        job.coalesce = false;
        if let Err(err) = start_job(shard, job) {
            let _ = err;
        }
    }
}

fn flush_h2_queue(shard: &mut Shard, slot: u32) {
    loop {
        let ready = shard
            .conns
            .get(slot as usize)
            .and_then(|conn| conn.as_ref())
            .is_some_and(|conn| {
                conn.phase == Phase::Body
                    && conn.h2.as_ref().is_some_and(|h2| h2.can_open())
                    && !conn.h2_queue.is_empty()
            });
        if !ready {
            return;
        }
        let opened = {
            let Some(conn) = shard.conns[slot as usize].as_mut() else {
                return;
            };
            let Some(job) = conn.h2_queue.pop() else {
                return;
            };
            if job.reply.is_closed() || job.deadline <= Instant::now() {
                conn.credited = conn.credited.saturating_sub(1);
                if let Some(count) = shard.host_inflight.get_mut(&conn.host_key) {
                    *count = count.saturating_sub(1);
                }
                let _ = job.reply.send(Err(h2_request_deadline()));
                continue;
            }
            open_h2_stream(
                conn,
                job.url,
                job.ua,
                job.headers,
                Some((job.reply, job.deadline)),
                job.body_prefix,
                job.identity_body_limit,
                job.allow_large_pdf,
            )
        };
        if let Err(err) = opened {
            fail(shard, slot, io::Error::other(err));
            return;
        }
    }
}

fn resume_signed_connections(shard: &mut Shard) {
    for i in 0..shard.conns.len() {
        match shard.conns[i].as_mut() {
            Some(conn) if conn.phase == Phase::AwaitSignature => {
                if let Err(error) = begin_request(conn) {
                    fail(shard, i as u32, io::Error::other(error));
                } else if conn.phase == Phase::Body {
                    let buffered = std::mem::take(&mut conn.pre_signature_plain);
                    if !buffered.is_empty() {
                        accept_plain(shard, i as u32, &buffered);
                    }
                    pump_conn(shard, i as u32);
                }
            }
            _ => {}
        }
    }
}

fn begin_request(conn: &mut Conn) -> Result<(), String> {
    if conn.deadline <= Instant::now() {
        return Err("uring fetch timed out (deadline exceeded)".into());
    }
    if let Some(signature) = conn.pending_signature.as_mut() {
        match signature.try_recv() {
            Ok(headers) => {
                if !headers
                    .iter()
                    .any(|(name, _)| name.eq_ignore_ascii_case("signature-input"))
                    || !headers
                        .iter()
                        .any(|(name, _)| name.eq_ignore_ascii_case("signature"))
                {
                    return Err("missing headers on a signed connection".into());
                }
                conn.pending_signature = None;
                conn.extra = headers;
                conn.phase = Phase::Body;
            }
            Err(oneshot::error::TryRecvError::Empty) => {
                conn.phase = Phase::AwaitSignature;
                return Ok(());
            }
            Err(oneshot::error::TryRecvError::Closed) => {
                return Err("signing cancelled before HTTP dispatch".into());
            }
        }
    }
    oxcrawl_core::request_signing::check_send_window(&conn.extra).map_err(|e| e.to_string())?;
    let alpn_h2 = conn.tls.as_ref().and_then(|t| t.alpn_protocol()) == Some(b"h2");
    let has_body = !conn.body.is_empty()
        || !(conn.method.eq_ignore_ascii_case("GET")
            || conn.method.eq_ignore_ascii_case("HEAD")
            || conn.method.is_empty());
    if !has_body && (conn.h2.is_some() || conn.h2c || alpn_h2) {
        let reply = conn.reply.take().map(|reply| (reply, conn.deadline));
        let url = conn.url.clone();
        let ua = conn.ua.clone();
        let extra = conn.extra.clone();
        let prefix = conn.body_prefix.take();
        return open_h2_stream(
            conn,
            url,
            ua,
            extra,
            reply,
            prefix,
            conn.identity_body_limit,
            conn.http.allow_large_pdf,
        );
    }
    let bytes = build_request(&conn.url, &conn.ua, &conn.extra, &conn.method, &conn.body);
    if let Some(timing) = conn.reply.as_mut().and_then(|reply| reply.timing.as_mut()) {
        timing.request("http1");
    }
    queue_app(conn, &bytes)
}

fn queue_app(conn: &mut Conn, bytes: &[u8]) -> Result<(), String> {
    if bytes.is_empty() {
        return Ok(());
    }
    if bytes.len() + conn.out_buf.len() + conn.pending_app.len()
        > oxcrawl_core::MAX_BODY_BYTES + 128 * 1024
    {
        return Err("connection output buffer limit exceeded".into());
    }
    if conn.ktls || conn.tls.is_none() {
        // A live send still points at `out_buf`. Appending can reallocate it.
        if conn.send_on {
            conn.pending_app.extend_from_slice(bytes);
        } else {
            conn.out_buf.extend_from_slice(bytes);
        }
    } else if let Some(tls) = conn.tls.as_mut() {
        io::Write::write_all(&mut tls.writer(), bytes)
            .map_err(|error| format!("TLS request buffering failed: {error}"))?;
    }
    Ok(())
}

fn pump_conn(shard: &mut Shard, slot: u32) {
    // TLS wants_write, then wants_read, and plaintext is parsed in place.
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.phase == Phase::Done {
        return;
    }
    if let Some(tls) = conn.tls.as_mut()
        && !conn.ktls
        && tls.wants_write()
        && !conn.send_on
        && conn.out_buf.is_empty()
    {
        let mut cipher = Vec::new();
        if tls.write_tls(&mut cipher).is_err() {
            fail(shard, slot, io::Error::other("tls write"));
            return;
        }
        if !cipher.is_empty() {
            conn.out_buf = cipher;
            conn.out_off = 0;
        }
    }
    let send_now = {
        let conn = shard.conns[slot as usize].as_ref().unwrap();
        !conn.out_buf.is_empty() && conn.out_off < conn.out_buf.len() && !conn.send_on
    };
    if send_now {
        // The response can already be sitting in the socket while this
        // ACK or request is queued. Post the recv in the same submit.
        arm_send_buf(shard, slot);
    }
    let flush = {
        let conn = shard.conns[slot as usize].as_ref().unwrap();
        conn.finish_after_flush
            && !conn.send_on
            && conn.out_off >= conn.out_buf.len()
            && !conn
                .tls
                .as_ref()
                .is_some_and(|t| !conn.ktls && t.wants_write())
    };
    if flush {
        complete(shard, slot);
        return;
    }
    let conn = shard.conns[slot as usize].as_mut().unwrap();
    if conn.finish_after_flush {
        return;
    }
    let need_read = match &conn.phase {
        Phase::Tls => conn
            .tls
            .as_ref()
            .is_some_and(|t| t.wants_read() || t.is_handshaking()),
        Phase::Proxy | Phase::Body => {
            if let Some(h2) = &conn.h2 {
                h2.fatal().is_none()
                    && (h2.busy() || !conn.h2_live.is_empty() || !conn.h2_queue.is_empty())
            } else {
                !conn.http.done
            }
        }
        _ => false,
    };
    if need_read && !conn.recv_on {
        arm_recv(shard, slot);
    }
}

fn arm_send_buf(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_ref() else {
        return;
    };
    if conn.send_on || conn.out_off >= conn.out_buf.len() {
        return;
    }
    let fd = conn.fd;
    let off = conn.out_off;
    let remaining = conn.out_buf.len() - off;
    let generation = conn.generation;
    let plain = conn.plain_send;
    let use_zc = shard.zc_send && !plain && remaining <= shard.send_len && !shard.send_free.is_empty()
        // A data CQE can precede its notification. Do not overwrite that
        // buffer's ownership entry with a second send using the same token.
        && !shard.zc_pending.contains_key(&pack(slot, generation, OP_SEND_ZC));
    if use_zc {
        let id = shard.send_free.pop().unwrap();
        let start = id as usize * shard.send_len;
        let copied =
            shard.conns[slot as usize].as_ref().unwrap().out_buf[off..off + remaining].to_vec();
        shard.send_slab[start..start + remaining].copy_from_slice(&copied);
        let ptr = shard.send_slab[start..].as_ptr();
        let ud = pack(slot, generation, OP_SEND_ZC);
        {
            let conn = shard.conns[slot as usize].as_mut().unwrap();
            conn.send_ud = ud;
            conn.send_on = true;
            conn.inflight += 1;
        }
        shard.zc_pending.insert(ud, id);
        let op = opcode::SendZc::new(types::Fd(fd), ptr, remaining as u32)
            .buf_index(Some(id))
            .flags(libc::MSG_NOSIGNAL)
            .build()
            .user_data(ud);
        if push_sq(&mut shard.ring, &op).is_ok() {
            return;
        }
        release_zc(shard, ud);
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            conn.send_on = false;
            conn.inflight = conn.inflight.saturating_sub(1);
        }
        shard.zc_send = false;
    }
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.send_on || conn.out_off >= conn.out_buf.len() {
        return;
    }
    let ud = pack(slot, conn.generation, OP_SEND);
    conn.send_ud = ud;
    conn.send_on = true;
    conn.inflight += 1;
    let ptr = conn.out_buf[conn.out_off..].as_ptr();
    let len = (conn.out_buf.len() - conn.out_off) as u32;
    let fd = conn.fd;
    let op = opcode::Send::new(types::Fd(fd), ptr, len)
        .build()
        .user_data(ud);
    let _ = push_sq(&mut shard.ring, &op);
}

fn arm_recv(shard: &mut Shard, slot: u32) {
    // Multishot stays armed across TLS records. Single-shot left a gap after
    // every record, and books.toscrape.com then withheld the rest of the body
    // until the next ACK round-trip.
    let use_multi = shard.provided
        && shard.conns[slot as usize]
            .as_ref()
            .is_some_and(|c| !c.ktls && !c.private_recv);
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.recv_on {
        return;
    }
    let ud = pack(
        slot,
        conn.generation,
        if use_multi { OP_RECV_MULTI } else { OP_RECV },
    );
    conn.recv_ud = ud;
    conn.recv_on = true;
    conn.inflight += 1;
    quickack(conn.fd);
    if use_multi {
        let op = opcode::RecvMulti::new(types::Fd(conn.fd), 1)
            .build()
            .user_data(ud);
        let _ = push_sq(&mut shard.ring, &op);
    } else {
        let ptr = conn.recv_buf.as_mut_ptr();
        let len = conn.recv_buf.len() as u32;
        let op = opcode::Recv::new(types::Fd(conn.fd), ptr, len)
            .build()
            .user_data(ud);
        let _ = push_sq(&mut shard.ring, &op);
    }
    let _ = shard.ring.submit();
}

fn on_send(shard: &mut Shard, slot: u32, n: usize) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    conn.send_on = false;
    conn.out_off += n;
    if conn.out_off >= conn.out_buf.len() {
        conn.out_buf.clear();
        conn.out_off = 0;
    }
    if !conn.pending_app.is_empty() {
        let pending = std::mem::take(&mut conn.pending_app);
        conn.out_buf.extend_from_slice(&pending);
    }
    if conn.phase == Phase::Proxy && conn.out_buf.is_empty() {
        arm_recv(shard, slot);
        return;
    }
    pump_conn(shard, slot);
}

fn on_recv(shard: &mut Shard, slot: u32, n: usize, flags: u32) {
    if n == 0 {
        if let Some(id) = buffer_id(flags) {
            recycle_provided(shard, id);
        }
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        conn.saw_eof = true;
        conn.recv_on = false;
        let h2_idle = conn
            .h2
            .as_ref()
            .is_some_and(|h| !h.busy() && h.fatal().is_none())
            && conn.h2_live.is_empty();
        if h2_idle {
            complete(shard, slot);
            return;
        }
        if conn.h2.is_none() {
            conn.http.eof();
            if let Some(error) = http1_gzip_error(conn) {
                fail(shard, slot, error);
            } else if conn.http.incomplete() {
                fail(
                    shard,
                    slot,
                    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated body"),
                );
            } else if conn.http.parsed {
                complete(shard, slot);
            } else {
                fail(
                    shard,
                    slot,
                    io::Error::new(io::ErrorKind::UnexpectedEof, "eof"),
                );
            }
            return;
        }
        let msg = conn
            .h2
            .as_ref()
            .and_then(|h| h.fatal())
            .unwrap_or("eof")
            .to_string();
        let kind = if conn.h2.as_ref().is_some_and(|h| h.fatal().is_some()) {
            io::ErrorKind::InvalidData
        } else {
            io::ErrorKind::UnexpectedEof
        };
        fail(shard, slot, io::Error::new(kind, msg));
        return;
    }
    // TCP_QUICKACK is one-shot. A multishot recv stays armed, so without this
    // the second window of a cleartext body waits out delayed ACK.
    if let Some(conn) = shard.conns[slot as usize].as_mut()
        && conn.fd >= 0
    {
        quickack(conn.fd);
    }
    let bytes = if let Some(id) = buffer_id(flags) {
        let start = id as usize * shard.buf_len;
        let end = start + n.min(shard.buf_len);
        let copied = shard.buffers.get(start..end).unwrap_or(&[]).to_vec();
        // The received bytes have been copied out. Give this segment back to the ring.
        recycle_provided(shard, id);
        copied
    } else {
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        conn.recv_on = false;
        conn.recv_buf[..n].to_vec()
    };
    // A multishot recv with IORING_CQE_F_MORE is still armed. Clearing recv_on
    // would post a second recv on the same socket.
    if buffer_id(flags).is_some()
        && flags & (1 << 1) == 0
        && let Some(conn) = shard.conns[slot as usize].as_mut()
    {
        conn.recv_on = false;
    }
    if shard.conns[slot as usize]
        .as_ref()
        .is_some_and(|c| c.phase == Phase::Proxy)
    {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        let take = bytes.len().min(HEAD_LIMIT - conn.proxy_buf.len());
        conn.proxy_buf.extend_from_slice(&bytes[..take]);
        let ready = oxcrawl_simd::parse_response_head(&conn.proxy_buf);
        if let Some(parsed) = ready {
            if parsed.status != 200 {
                fail(
                    shard,
                    slot,
                    io::Error::other(format!("proxy status {}", parsed.status)),
                );
                return;
            }
            let conn = shard.conns[slot as usize].as_mut().unwrap();
            conn.proxy_buf.clear();
            conn.proxy_left = false;
            after_tcp(shard, slot);
        } else if conn.proxy_buf.len() == HEAD_LIMIT {
            fail(
                shard,
                slot,
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid or oversized proxy response head",
                ),
            );
        } else {
            arm_recv(shard, slot);
        }
        return;
    }
    let plain = {
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        if let Some(tls) = conn.tls.as_mut() {
            if !conn.ktls {
                // rustls reads at most 4KiB per read_tls. A single recv is larger
                // than that, and dropping the tail stalls the rest of the body.
                match drain_tls(tls, &bytes) {
                    Ok(done) => Some(done),
                    Err(err) => {
                        fail(shard, slot, err);
                        return;
                    }
                }
            } else {
                Some((bytes, true, false))
            }
        } else {
            Some((bytes, true, conn.h2c))
        }
    };
    let Some((plain, handshake_done, _alpn_h2)) = plain else {
        return;
    };
    let phase = shard.conns[slot as usize].as_ref().unwrap().phase;
    if phase == Phase::Tls && handshake_done {
        if let Some(timing) = shard.conns[slot as usize]
            .as_mut()
            .and_then(|conn| conn.reply.as_mut())
            .and_then(|reply| reply.timing.as_mut())
        {
            timing.tls_us = timing
                .tls_started
                .map(|started| started.elapsed().as_micros() as u64);
        }
        if shard.conns[slot as usize]
            .as_ref()
            .is_some_and(|conn| conn.pending_signature.is_none())
            && maybe_ktls(shard, slot)
        {
            return;
        }
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        conn.phase = Phase::Body;
        if conn.h2.is_none()
            && !conn.http.parsed
            && let Err(err) = begin_request(conn)
        {
            fail(shard, slot, io::Error::other(err));
            return;
        }
        dispatch_queued(shard, slot);
    }
    if !plain.is_empty() {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        if conn.phase == Phase::AwaitSignature {
            if conn.tls.as_ref().and_then(|tls| tls.alpn_protocol()) != Some(b"h2")
                || conn.pre_signature_plain.len() + plain.len() > HEAD_LIMIT
            {
                fail(
                    shard,
                    slot,
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unexpected data before signed HTTP dispatch",
                    ),
                );
                return;
            }
            conn.pre_signature_plain.extend_from_slice(&plain);
        } else if conn.phase == Phase::Body {
            accept_plain(shard, slot, &plain);
        }
    }
    if shard
        .conns
        .get(slot as usize)
        .and_then(|c| c.as_ref())
        .is_some_and(|c| c.phase != Phase::Done)
    {
        pump_conn(shard, slot);
    }
}

/// Returns true when the connection was failed and the caller must stop.
fn maybe_ktls(shard: &mut Shard, slot: u32) -> bool {
    if std::env::var("OXCRAWL_KTLS").ok().as_deref() != Some("1") || !ktls_probe() {
        return false;
    }
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return true;
    };
    if conn.ktls || conn.tls.is_none() {
        return false;
    }
    if conn
        .tls
        .as_ref()
        .is_some_and(|tls| tls.wants_write() || tls.is_handshaking())
    {
        return false;
    }
    // `dangerous_extract_secrets` is one-way. Skip ciphers kTLS cannot take so
    // the rustls session stays usable on ChaCha / unknown suites.
    if !conn.tls.as_ref().is_some_and(crate::ktls::cipher_supported) {
        return false;
    }
    let alpn_h2 = conn.tls.as_ref().and_then(|tls| tls.alpn_protocol()) == Some(b"h2");
    let fd = conn.fd;
    let Some(tls) = conn.tls.take() else {
        return false;
    };
    match crate::ktls::take_offload(fd, tls) {
        Ok(()) => {
            let Some(conn) = shard.conns[slot as usize].as_mut() else {
                return true;
            };
            conn.ktls = true;
            if alpn_h2 && conn.h2.is_none() {
                conn.h2 = Some(H2Machine::new());
            }
            false
        }
        Err(err) => {
            tracing::debug!(%err, "ktls offload failed after secret extract");
            fail(shard, slot, err);
            true
        }
    }
}

fn evict_idle(shard: &mut Shard) {
    shard.host_inflight.retain(|_, count| *count > 0);
    let mut remaining = 256usize;
    let now = Instant::now();
    shard.pool.retain(|_, pooled| {
        let excess = pooled.len().saturating_sub(idle_keep());
        for item in pooled.drain(..excess) {
            // SAFETY: This idle descriptor was removed from the owning pool.
            unsafe { libc::close(item.fd) };
        }
        pooled.retain(|item| {
            if now.duration_since(item.idle_since) >= IDLE_TTL || remaining == 0 {
                // SAFETY: The pool owns this descriptor and retain removes it.
                unsafe { libc::close(item.fd) };
                false
            } else {
                remaining -= 1;
                true
            }
        });
        !pooled.is_empty()
    });
}

fn read_only_method(method: &str) -> bool {
    method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD")
}

fn http1_gzip_error(conn: &Conn) -> Option<io::Error> {
    (conn.http.invalid_gzip && (200..300).contains(&conn.http.status)).then(|| {
        let kind = if read_only_method(&conn.method) {
            io::ErrorKind::UnexpectedEof
        } else {
            io::ErrorKind::InvalidData
        };
        io::Error::new(kind, "HTTP/1 gzip response failed integrity verification")
    })
}

fn accept_plain(shard: &mut Shard, slot: u32, plain: &[u8]) {
    let is_h2 = shard.conns[slot as usize]
        .as_ref()
        .is_some_and(|conn| conn.h2.is_some());
    if is_h2 {
        settle_h2(shard, slot, plain);
        return;
    }
    let conn = shard.conns[slot as usize].as_mut().unwrap();
    if let Some(timing) = conn.reply.as_mut().and_then(|reply| reply.timing.as_mut()) {
        timing.first_response.get_or_insert_with(Instant::now);
    }
    conn.http.push(plain);
    if let Some(error) = http1_gzip_error(conn) {
        fail(shard, slot, error);
        return;
    }
    if conn.identity_body_limit.is_none() && conn.http.malformed_head() {
        fail(
            shard,
            slot,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid or oversized HTTP/1 response head",
            ),
        );
        return;
    }
    if conn.http.parsed
        && (conn.http.decoded.len() >= 4096 || conn.http.done)
        && let Some(sender) = conn.body_prefix.take()
        && (200..300).contains(&conn.http.status)
        && conn.http.headers.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("content-type") && v.to_ascii_lowercase().contains("text/html")
        })
    {
        let _ = sender.try_send(oxcrawl_core::BodyPrefix {
            encoded: conn.http.needs_body_decode(),
            page: FetchedPage {
                url: conn.url.to_string(),
                final_url: conn.url.to_string(),
                status: conn.http.status,
                headers: conn.http.headers.clone(),
                body: conn.http.decoded[..conn.http.decoded.len().min(65536)].to_vec(),
                ..FetchedPage::default()
            },
        });
    }

    let done = conn.http.done;
    if done {
        if let Some(timing) = conn.reply.as_mut().and_then(|reply| reply.timing.as_mut()) {
            timing.response_complete.get_or_insert_with(Instant::now);
        }
        let pending = shard.conns[slot as usize].as_ref().is_some_and(|conn| {
            conn.send_on
                || conn.out_off < conn.out_buf.len()
                || !conn.pending_app.is_empty()
                || conn
                    .tls
                    .as_ref()
                    .is_some_and(|tls| !conn.ktls && tls.wants_write())
        });
        if pending {
            if let Some(conn) = shard.conns[slot as usize].as_mut() {
                conn.finish_after_flush = true;
            }
            pump_conn(shard, slot);
        } else {
            complete(shard, slot);
        }
    }
}

fn settle_h2(shard: &mut Shard, slot: u32, plain: &[u8]) {
    let (control, fatal, finished) = {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        let h2 = conn.h2.as_mut().unwrap();
        let control = h2.push(plain);
        for live in &mut conn.h2_live {
            if let Some(timing) = live.reply.timing.as_mut()
                && timing.first_response.is_none()
                && h2.has_response_head(live.id)
            {
                timing.first_response = Some(Instant::now());
            }
            if live.body_prefix.is_some()
                && let Some(mut prefix) = h2.body_prefix(live.id)
            {
                prefix.page.url = live.url.to_string();
                prefix.page.final_url = live.url.to_string();
                let _ = live.body_prefix.take().unwrap().try_send(prefix);
            }
        }

        let finished = h2.drain_finished();
        let fatal = h2.fatal().map(str::to_owned).or_else(|| {
            (h2.goaway && !h2.busy()).then(|| "http2 connection drained after goaway".to_owned())
        });
        (control, fatal, finished)
    };
    if !control.is_empty()
        && let Some(conn) = shard.conns[slot as usize].as_mut()
        && let Err(error) = queue_app(conn, &control)
    {
        fail(shard, slot, io::Error::other(error));
        return;
    }
    let mut held = Vec::new();
    for stream in finished {
        if let Some(reply) = take_h2_reply(shard, slot, stream) {
            held.push(reply);
        }
    }
    if shard.conns[slot as usize].as_ref().is_some_and(|conn| {
        conn.h2
            .as_ref()
            .is_some_and(|h2| h2.goaway && h2.fatal().is_none())
            && !conn.h2_queue.is_empty()
    }) {
        spill_queued(shard, slot);
    }
    if let Some(err) = fatal {
        for reply in held {
            let _ = reply.reply.send(reply.result);
        }
        fail(shard, slot, io::Error::other(err));
        return;
    }
    flush_h2_queue(shard, slot);
    let idle = shard
        .conns
        .get(slot as usize)
        .and_then(|conn| conn.as_ref())
        .is_some_and(|conn| {
            conn.h2_live.is_empty()
                && conn.h2_queue.is_empty()
                && conn.h2.as_ref().is_some_and(|h2| !h2.busy())
        });
    if !idle {
        for reply in held {
            let _ = reply.reply.send(reply.result);
        }
        return;
    }
    if let Some(conn) = shard.conns[slot as usize].as_mut() {
        conn.held.extend(held);
    }
    let pending = shard.conns[slot as usize].as_ref().is_some_and(|conn| {
        conn.send_on
            || conn.out_off < conn.out_buf.len()
            || !conn.pending_app.is_empty()
            || conn
                .tls
                .as_ref()
                .is_some_and(|tls| !conn.ktls && tls.wants_write())
    });
    if pending {
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            if !conn.finish_after_flush {
                conn.deadline = Instant::now() + Duration::from_secs(1);
            }
            conn.finish_after_flush = true;
        }
        pump_conn(shard, slot);
    } else {
        complete(shard, slot);
    }
}

fn take_h2_reply(
    shard: &mut Shard,
    slot: u32,
    stream: crate::h2::FinishedStream,
) -> Option<HeldReply> {
    let (mut live, host) = {
        let conn = shard.conns[slot as usize].as_mut()?;
        let index = conn.h2_live.iter().position(|live| live.id == stream.id)?;
        let live = conn.h2_live.swap_remove(index);
        if conn.credited > 0 {
            conn.credited -= 1;
        }
        (live, conn.host_key.clone())
    };
    if let Some(count) = shard.host_inflight.get_mut(&host) {
        *count = count.saturating_sub(1);
    }
    if stream.error.is_none()
        && let Some(timing) = live.reply.timing.as_mut()
    {
        timing.response_complete = Some(Instant::now());
    }
    let result = if live.deadline <= Instant::now() {
        Err(h2_request_deadline())
    } else if let Some(err) = stream.error {
        let error = if stream.retryable {
            CrawlError::Transient(err)
        } else {
            CrawlError::fetch(err)
        };
        Err(error.diagnosed(FailureCode::HttpProtocol))
    } else {
        Ok(RingPage {
            decode: stream.decode,
            page: FetchedPage {
                url: live.url.to_string(),
                final_url: live.url.to_string(),
                status: stream.status,
                headers: stream.headers,
                body: stream.body,
                early_links: Vec::new(),
                screenshot: None,
                pdf: None,
                js_result: None,
                truncated: stream.truncated,
                ..FetchedPage::default()
            },
        })
    };
    Some(HeldReply {
        reply: live.reply,
        result,
    })
}

fn flush_held(conn: &mut Conn) {
    for held in conn.held.drain(..) {
        let _ = held.reply.send(held.result);
    }
}

fn complete(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    let protocol_reuse = conn.h2.as_ref().map_or_else(
        || conn.http.reusable(),
        |h2| h2.can_reuse() && !h2.truncated,
    );
    let completed = conn.reply.take().map(|mut reply| {
        debug_assert!(conn.h2.is_none(), "HTTP/2 replies complete per stream");
        if let Some(timing) = reply.timing.as_mut() {
            timing.response_complete.get_or_insert_with(Instant::now);
        }
        let headers = std::mem::take(&mut conn.http.headers);
        let set_cookies = oxcrawl_core::response_set_cookies(&headers);
        let page = RingPage {
            decode: conn.http.needs_body_decode(),
            page: FetchedPage {
                url: conn.url.to_string(),
                final_url: conn.url.to_string(),
                status: conn.http.status,
                headers,
                body: std::mem::take(&mut conn.http.decoded),
                early_links: std::mem::take(&mut conn.http.early_links),
                set_cookies,
                truncated: conn.http.truncated,
                ..FetchedPage::default()
            },
        };
        HeldReply {
            reply,
            result: Ok(page),
        }
    });
    // Do not answer until the socket is back in the pool. A multishot recv is
    // still posted; the caller would dial again before this fd can be reused.
    conn.phase = Phase::Done;
    // Cancel the live recv and keep the fd until that completion lands, so the
    // next connection cannot inherit the error. The cancel operation and the
    // terminal recv CQE each own one inflight reference, in either CQE order.
    let recv_live = conn.recv_on && conn.recv_ud != 0;
    if recv_live {
        let cancel = opcode::AsyncCancel::new(conn.recv_ud)
            .build()
            .user_data(pack(slot, conn.generation, OP_CANCEL));
        conn.inflight += 1;
        conn.recv_on = false;
        conn.send_on = false;
        let _ = push_sq(&mut shard.ring, &cancel);
    }
    let reusable = protocol_reuse && !conn.saw_eof && conn.alt_fd < 0 && !conn.prefetch;
    conn.pool_on_idle = reusable && conn.inflight > 0;
    if reusable && conn.inflight == 0 {
        let host_key = conn.host_key.clone();
        let fd = conn.fd;
        conn.fd = -1;
        let tls = conn.tls.take();
        let h2 = conn.h2.take();
        shard.pool.entry(host_key).or_default().push(Pooled {
            fd,
            tls,
            h2,
            idle_since: Instant::now(),
        });
    }
    if conn.pool_on_idle {
        conn.held.extend(completed);
    } else {
        if let Some(HeldReply { reply, result }) = completed {
            let _ = reply.send(result);
        }
        flush_held(conn);
    }
    release(shard, slot);
}

fn park_if_pooled(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if !conn.pool_on_idle || conn.fd < 0 {
        return;
    }
    conn.pool_on_idle = false;
    let host_key = conn.host_key.clone();
    let fd = conn.fd;
    conn.fd = -1;
    let tls = conn.tls.take();
    let h2 = conn.h2.take();
    shard.pool.entry(host_key).or_default().push(Pooled {
        fd,
        tls,
        h2,
        idle_since: Instant::now(),
    });
    flush_held(conn);
}

fn fail(shard: &mut Shard, slot: u32, err: io::Error) {
    if let Some(conn) = shard.conns[slot as usize].as_mut() {
        flush_held(conn);
        let message = err.to_string();
        let kind = err.kind();
        let raw = err.raw_os_error();
        let code = match conn.phase {
            Phase::Connect => Some(FailureCode::Connect),
            Phase::Tls => Some(FailureCode::Tls),
            _ if err
                .get_ref()
                .is_some_and(|source| source.is::<rustls::Error>()) =>
            {
                Some(FailureCode::Tls)
            }
            Phase::Body
                if conn.http.malformed_head()
                    || conn.http.invalid_gzip
                    || conn.h2.as_ref().is_some_and(|h2| h2.fatal().is_some()) =>
            {
                Some(FailureCode::HttpProtocol)
            }
            _ => None,
        };
        let transport_error = |err| {
            let error = CrawlError::Io(err);
            match code {
                Some(code) => error.diagnosed(code),
                None => error,
            }
        };
        if let Some(reply) = conn.reply.take() {
            conn.held.push(HeldReply {
                reply,
                result: Err(transport_error(err)),
            });
        }
        for live in conn.h2_live.drain(..) {
            conn.held.push(HeldReply {
                reply: live.reply,
                result: Err(transport_error(
                    raw.map(io::Error::from_raw_os_error)
                        .unwrap_or_else(|| io::Error::new(kind, message.clone())),
                )),
            });
        }
        for job in conn.h2_queue.drain(..) {
            conn.held.push(HeldReply {
                reply: job.reply,
                result: Err(transport_error(
                    raw.map(io::Error::from_raw_os_error)
                        .unwrap_or_else(|| io::Error::new(kind, message.clone())),
                )),
            });
        }
        let cancel_ids = match conn.phase {
            // Each dial has its own CQE. Leave both socket addresses and the
            // admission permit owned by the slot until both operations retire.
            Phase::Connect => [
                if conn.fd >= 0 {
                    pack(slot, conn.generation, OP_CONNECT)
                } else {
                    0
                },
                if conn.alt_fd >= 0 { conn.alt_ud } else { 0 },
            ],
            _ => [
                if conn.recv_on { conn.recv_ud } else { 0 },
                if conn.send_on { conn.send_ud } else { 0 },
            ],
        };
        conn.phase = Phase::Done;
        conn.pool_on_idle = false;
        if conn.inflight > 0 {
            conn.recv_on = false;
            conn.send_on = false;
            for id in cancel_ids.into_iter().filter(|&id| id != 0) {
                let cancel = opcode::AsyncCancel::new(id).build().user_data(pack(
                    slot,
                    conn.generation,
                    OP_CANCEL,
                ));
                if push_sq(&mut shard.ring, &cancel).is_ok() {
                    conn.inflight += 1;
                }
            }
        }
    }
    release(shard, slot);
}

fn release(shard: &mut Shard, slot: u32) {
    let Some(mut conn) = shard.conns[slot as usize].take() else {
        return;
    };
    if conn.inflight > 0 {
        // Put it back until the cancel/recv completion arrives. A pooled reply
        // stays in `held` until `park_if_pooled`.
        shard.conns[slot as usize] = Some(conn);
        return;
    }
    flush_held(&mut conn);
    let host = conn.host_key.clone();
    let leftover = conn.credited;
    if conn.fd >= 0 {
        // SAFETY: The slot is being released after its target CQEs are drained.
        unsafe { libc::close(conn.fd) };
    }
    if conn.alt_fd >= 0 {
        // SAFETY: The drained slot also owns the remaining alternate descriptor.
        unsafe { libc::close(conn.alt_fd) };
    }
    if let Some(count) = shard.host_inflight.get_mut(&host) {
        *count = count.saturating_sub(leftover);
    }
    shard.free.push(slot);
}

fn reap_timeouts(shard: &mut Shard) {
    let now = Instant::now();
    for index in 0..shard.conns.len() {
        let Some(conn) = shard.conns[index].as_ref() else {
            continue;
        };
        if conn.phase == Phase::Done {
            continue;
        }
        let body_h2 = conn.phase == Phase::Body && conn.h2.is_some();
        let slot = index as u32;
        if ((!body_h2 || conn.finish_after_flush) && conn.deadline <= now)
            || (!body_h2
                && conn.reply.as_ref().is_some_and(Reply::is_closed)
                && conn.h2_queue.is_empty())
        {
            fail(
                shard,
                slot,
                io::Error::new(io::ErrorKind::TimedOut, "page timed out"),
            );
        } else if conn
            .h2_live
            .iter()
            .any(|stream| stream.deadline <= now || stream.reply.is_closed())
            || conn
                .h2_queue
                .iter()
                .any(|job| job.deadline <= now || job.reply.is_closed())
        {
            reap_h2_requests(shard, slot, now, body_h2);
        }
    }
}

fn reap_h2_requests(shard: &mut Shard, slot: u32, now: Instant, body_h2: bool) {
    let conn = shard.conns[slot as usize].as_mut().unwrap();
    let mut retired = 0;
    for job in conn
        .h2_queue
        .extract_if(.., |job| job.deadline <= now || job.reply.is_closed())
    {
        retired += 1;
        let _ = job.reply.send(Err(h2_request_deadline()));
    }
    let mut control = Vec::new();
    for live in conn
        .h2_live
        .extract_if(.., |live| live.deadline <= now || live.reply.is_closed())
    {
        retired += 1;
        control.extend(
            conn.h2
                .as_mut()
                .expect("open HTTP/2 stream")
                .cancel_stream(live.id),
        );
        let _ = live.reply.send(Err(h2_request_deadline()));
    }
    conn.credited = conn.credited.saturating_sub(retired);
    if let Some(count) = shard.host_inflight.get_mut(&conn.host_key) {
        *count = count.saturating_sub(retired);
    }
    if let Err(error) = queue_app(conn, &control) {
        fail(shard, slot, io::Error::other(error));
    } else if body_h2 {
        settle_h2(shard, slot, &[]);
        pump_conn(shard, slot);
    }
}

fn h2_request_deadline() -> CrawlError {
    CrawlError::Transient("HTTP/2 request deadline exceeded".into())
        .diagnosed(FailureCode::Deadline)
}

fn recycle_provided(shard: &mut Shard, id: u16) {
    let start = id as usize * shard.buf_len;
    if let Some(buffer) = shard.buffers.get_mut(start..start + shard.buf_len) {
        let ptr = buffer.as_mut_ptr();
        let op = opcode::ProvideBuffers::new(ptr, shard.buf_len as i32, 1, 1, id)
            .build()
            .user_data(pack(u32::MAX, 0, OP_PROVIDE));
        let _ = push_sq(&mut shard.ring, &op);
        let _ = shard.ring.submit();
    }
}

#[cfg(test)]
mod fastopen_tests {
    use super::enable_fastopen;
    use socket2::{Domain, Socket, Type};
    use std::os::fd::AsRawFd;

    #[test]
    fn tcp_fastopen_connect_is_available() {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        assert!(enable_fastopen(socket.as_raw_fd()));
    }
}

fn buffer_id(flags: u32) -> Option<u16> {
    const IORING_CQE_F_BUFFER: u32 = 1;
    const SHIFT: u32 = 16;
    if flags & IORING_CQE_F_BUFFER != 0 {
        Some((flags >> SHIFT) as u16)
    } else {
        None
    }
}

#[cfg(test)]
mod selected_buffer_tests {
    use super::*;

    #[test]
    fn late_completions_return_all_selected_buffers_to_kernel() {
        let (_tx, rx) = mpsc::channel(1);
        let mut shard = Shard {
            id: 0,
            rx,
            wake: -1,
            ring: IoUring::new(64).unwrap(),
            conns: Vec::new(),
            free: Vec::new(),
            pool: HashMap::new(),
            pending: VecDeque::new(),
            host_inflight: HashMap::new(),
            wake_buf: [0; 8],
            timeout: types::Timespec::new(),
            tls: default_tls_config(),
            provided: true,
            buffers: vec![0; 32 * 8192],
            buf_len: 8192,
            shutting_down: false,
            wake_armed: false,
            timeout_armed: false,
            generations: Vec::new(),
            seen_tcp: HashSet::new(),
            zc_send: false,
            send_slab: Vec::new(),
            send_len: SEND_LEN,
            send_free: Vec::new(),
            zc_pending: HashMap::new(),
            shutdown_spins: 0,
        };
        // Model 32 CQEs whose receive buffers have already been selected by
        // the kernel but whose owning connection has since been retired.
        for id in 0..32u32 {
            handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), 1, 1 | (id << 16));
        }
        // Ask the actual kernel how many buffers were returned, not an
        // application-side counter that could disagree with ownership.
        let remove = opcode::RemoveBuffers::new(32, 1).build().user_data(999);
        push_sq(&mut shard.ring, &remove).unwrap();
        shard.ring.submit_and_wait(1).unwrap();
        let mut count = None;
        for _ in 0..100 {
            for cqe in shard.ring.completion() {
                if cqe.user_data() == 999 {
                    count = Some(cqe.result());
                }
            }
            if count.is_some() {
                break;
            }
            shard.ring.submit_and_wait(1).unwrap();
        }
        assert_eq!(
            count,
            Some(32),
            "late CQEs must not leak the selected buffer group"
        );
    }
}

#[cfg(test)]
#[path = "completion_tests.rs"]
mod completion_tests;

#[cfg(test)]
mod signer_retry_tests {
    use super::*;
    use oxcrawl_core::request_signing::{
        Ed25519Signer, RequestAudit, RequestAuthorization, RequestSigner, SigningContext,
        SigningLease,
    };
    use oxcrawl_core::web_bot_auth::SignatureBundle;
    use std::sync::{Arc, Mutex};

    struct Signer {
        key: Arc<Ed25519Signer>,
        failures: usize,
        bases: Mutex<Vec<Vec<u8>>>,
    }

    #[async_trait::async_trait]
    impl RequestSigner for Signer {
        fn key_id(&self) -> &str {
            self.key.key_id()
        }
        fn identity(&self) -> &str {
            self.key.identity()
        }
        fn public_key(&self) -> &[u8] {
            self.key.public_key()
        }

        async fn sign(&self, base: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
            self.key.sign(base).await
        }

        async fn sign_bundle(
            &self,
            base: Vec<u8>,
            lease: Option<SigningLease>,
        ) -> Result<SignatureBundle, CrawlError> {
            let attempt = {
                let mut bases = self.bases.lock().unwrap();
                bases.push(base.clone());
                bases.len()
            };
            if attempt <= self.failures {
                Err(CrawlError::SignerUnavailable)
            } else {
                self.key.sign_bundle(base, lease).await
            }
        }
    }

    #[derive(Default)]
    struct Audit(Mutex<Vec<RequestAuthorization>>);

    #[async_trait::async_trait]
    impl RequestAudit for Audit {
        async fn authorize(&self, record: RequestAuthorization) -> Result<(), CrawlError> {
            self.0.lock().unwrap().push(record);
            Ok(())
        }
    }

    #[tokio::test]
    async fn signer_503_retries_with_fresh_authorization_inside_the_deadline() {
        let url = Url::parse("https://example.com/fixture").unwrap();
        let request = FetchRequest {
            url: url.to_string(),
            ..Default::default()
        };
        for (failures, timeout, attempts, success) in [
            (1, Duration::from_millis(750), 2, true),
            (2, Duration::from_secs(5), 2, false),
            (1, Duration::from_millis(200), 1, false),
        ] {
            let signer = Arc::new(Signer {
                key: Arc::new(
                    Ed25519Signer::from_seed(
                        &[9; 32],
                        "fixture".into(),
                        "https://crawler.example/".into(),
                    )
                    .unwrap(),
                ),
                failures,
                bases: Mutex::new(Vec::new()),
            });
            let audit = Arc::new(Audit::default());
            let context = SigningContext {
                signer: signer.clone(),
                audit: audit.clone(),
            };
            let result =
                prepare_http_signature(&context, &request, &url, Instant::now() + timeout).await;
            assert_eq!(result.is_ok(), success);
            if let Err(error) = result {
                assert!(matches!(error, CrawlError::SignerUnavailable));
            }
            let bases = signer.bases.lock().unwrap();
            assert_eq!(bases.len(), attempts);
            if attempts == 2 {
                let identity = |base: &[u8]| {
                    std::str::from_utf8(base)
                        .unwrap()
                        .lines()
                        .find(|line| line.starts_with("\"oxcrawl-request-id\":"))
                        .unwrap()
                        .to_owned()
                };
                assert_ne!(identity(&bases[0]), identity(&bases[1]));
            }
            assert_eq!(audit.0.lock().unwrap().len(), usize::from(success));
        }
    }
}
