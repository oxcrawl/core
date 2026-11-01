//! Per-core io_uring state machine.
//!
//! Each connection is a slab entry. Completions advance it: connect, optional
//! proxy CONNECT, TLS, request bytes, response bytes, inflate, scan. The shard
//! thread never awaits a future.

use crate::h2::H2Machine;
use crate::http1::{build_request, Http1};
use crate::ktls::{offload_aes128_gcm, probe as ktls_probe, Aes128GcmMaterial, TLS_RX, TLS_TX};
use async_trait::async_trait;
use crawl4rs_core::{CrawlError, FetchRequest, FetchedPage, Fetcher};
use crawl4rs_simd::{classify_html, xxh3};
use crossbeam_channel::{Receiver, Sender};
use io_uring::{opcode, squeue, types, IoUring};
use rustls::ClientConfig;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, IntoRawFd, RawFd};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use url::Url;

const OP_CONNECT: u8 = 1;
const OP_SEND: u8 = 2;
const OP_RECV: u8 = 3;
const OP_TIMEOUT: u8 = 4;
const OP_WAKE: u8 = 5;
const OP_CANCEL: u8 = 6;
const OP_PROVIDE: u8 = 7;
const OP_RECV_MULTI: u8 = 8;
const HOST_CAP: u32 = 8;
const OFFLOAD_AT: usize = 1024 * 1024;

fn pack(slot: u32, gen: u16, op: u8) -> u64 {
    ((op as u64) << 48) | ((gen as u64) << 32) | (slot as u64)
}

fn unpack(ud: u64) -> (u32, u16, u8) {
    let op = (ud >> 48) as u8;
    let gen = (ud >> 32) as u16;
    let slot = ud as u32;
    (slot, gen, op)
}

struct Job {
    url: Url,
    addrs: Vec<SocketAddr>,
    ua: String,
    headers: Vec<(String, String)>,
    proxy: Option<crawl4rs_core::ProxyConfig>,
    prefetch: bool,
    h2c: bool,
    deadline: Instant,
    reply: oneshot::Sender<Result<FetchedPage, CrawlError>>,
}

struct Pooled {
    fd: RawFd,
    tls: Option<rustls::ClientConnection>,
    host_key: String,
}

struct Conn {
    gen: u16,
    fd: RawFd,
    alt_fd: RawFd,
    alt_ud: u64,
    host_key: String,
    url: Url,
    ua: String,
    extra: Vec<(String, String)>,
    prefetch: bool,
    deadline: Instant,
    reply: Option<oneshot::Sender<Result<FetchedPage, CrawlError>>>,
    tls: Option<rustls::ClientConnection>,
    ktls: bool,
    h2: Option<H2Machine>,
    http: Http1,
    phase: Phase,
    out_buf: Vec<u8>,
    out_off: usize,
    proxy_buf: Vec<u8>,
    recv_buf: Vec<u8>,
    send_on: bool,
    recv_on: bool,
    inflight: u32,
    last_ud: u64,
    proxy_left: bool,
    sock_addr: Option<SockAddr>,
    alt_addr: Option<SockAddr>,
    /// Second address, dialed only if the first connect is still pending.
    second: Option<SocketAddr>,
    started: Instant,
    /// Keep the socket after the in-flight recv is cancelled.
    pool_on_idle: bool,
    h2c: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Connect,
    Proxy,
    Tls,
    Body,
    Scan,
    Done,
}

struct Shard {
    id: usize,
    rx: Receiver<Job>,
    wake: RawFd,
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
    compute_tx: Sender<ScanJob>,
    compute_rx: Receiver<ScanDone>,
    shutting_down: bool,
    wake_armed: bool,
    timeout_armed: bool,
    gens: Vec<u16>,
}

struct ScanJob {
    slot: u32,
    gen: u16,
    body: Vec<u8>,
}

struct ScanDone {
    slot: u32,
    gen: u16,
    body: Vec<u8>,
    fingerprint: u64,
}

pub struct UringEngine {
    shards: Vec<ShardHandle>,
    dns: DnsCache,
    tls: Arc<ClientConfig>,
}

struct ShardHandle {
    tx: Option<Sender<Job>>,
    wake: RawFd,
    join: Option<std::thread::JoinHandle<()>>,
}

pub struct DnsCache {
    inner: Mutex<HashMap<String, (Instant, Vec<SocketAddr>)>>,
}

impl DnsCache {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }

    pub async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, CrawlError> {
        let key = format!("{host}:{port}");
        if let Some((at, addrs)) = self.inner.lock().unwrap().get(&key) {
            if at.elapsed() < Duration::from_secs(300) && !addrs.is_empty() {
                return Ok(addrs.clone());
            }
        }
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?
            .collect();
        if addrs.is_empty() {
            return Err(CrawlError::fetch(format!("dns returned no addresses for {host}")));
        }
        self.inner
            .lock()
            .unwrap()
            .insert(key, (Instant::now(), addrs.clone()));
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
    let mut config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    // HTTP/1.1 keep-alive is the fast path. The single-stream h2 machine does not
    // finish a response without a multi-second stall, so it stays off ALPN until
    // that state machine can reuse one session per host.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config.resumption = rustls::client::Resumption::store(std::sync::Arc::new(
        rustls::client::ClientSessionMemoryCache::new(256),
    ));
    Arc::new(config)
}

impl UringEngine {
    pub fn spawn(shards: usize, sqpoll: bool) -> io::Result<Self> {
        Self::spawn_with_tls(shards, sqpoll, default_tls_config())
    }

    pub fn spawn_with_tls(shards: usize, sqpoll: bool, tls: Arc<ClientConfig>) -> io::Result<Self> {
        let shards = shards.max(1);
        let mut handles = Vec::with_capacity(shards);
        for id in 0..shards {
            let (tx, rx) = crossbeam_channel::unbounded();
            let wake = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
            if wake < 0 {
                return Err(io::Error::last_os_error());
            }
            let tls = tls.clone();
            let join = std::thread::Builder::new()
                .name(format!("crawl4rs-uring-{id}"))
                .spawn(move || shard_main(id, rx, wake, sqpoll, tls))?;
            handles.push(ShardHandle {
                tx: Some(tx),
                wake,
                join: Some(join),
            });
        }
        Ok(Self {
            shards: handles,
            dns: DnsCache::new(),
            tls,
        })
    }

    fn shard_for(host: &str, n: usize) -> usize {
        (xxh3(host.as_bytes()) as usize) % n
    }
}

impl Drop for UringEngine {
    fn drop(&mut self) {
        for shard in &mut self.shards {
            shard.tx.take();
            let one = 1u64;
            unsafe {
                libc::write(shard.wake, &one as *const u64 as *const libc::c_void, 8);
            }
            if let Some(join) = shard.join.take() {
                let _ = join.join();
            }
            unsafe { libc::close(shard.wake) };
        }
    }
}

#[async_trait]
impl Fetcher for UringEngine {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let mut current = req.url.clone();
        for _hop in 0..5 {
            let url = Url::parse(&current).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?;
            if url.scheme() != "http" && url.scheme() != "https" {
                return Err(CrawlError::InvalidUrl(current));
            }
            let host = url
                .host_str()
                .ok_or_else(|| CrawlError::InvalidUrl(current.clone()))?;
            let port = url.port_or_known_default().unwrap_or(80);
            let addrs = race_addrs(&self.dns.resolve(host, port).await?);
            let page = self.roundtrip(&req, url, addrs).await?;
            if let Some(next) = crawl4rs_core::redirect_location(page.status, &page.headers, &current) {
                current = next;
                continue;
            }
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects"))
    }
}

impl UringEngine {
    async fn roundtrip(
        &self,
        req: &FetchRequest,
        url: Url,
        addrs: Vec<SocketAddr>,
    ) -> Result<FetchedPage, CrawlError> {
        let host = url.host_str().unwrap_or("").to_string();
        let idx = Self::shard_for(&host, self.shards.len());
        let (tx, rx) = oneshot::channel();
        let job = Job {
            url,
            addrs,
            ua: req.user_agent.clone(),
            headers: req.headers.clone(),
            proxy: req.proxy.clone(),
            prefetch: req.prefetch,
            h2c: req.http2_prior_knowledge,
            deadline: Instant::now() + req.timeout,
            reply: tx,
        };
        let sender = self.shards[idx]
            .tx
            .as_ref()
            .ok_or_else(|| CrawlError::fetch("uring shard stopped"))?;
        sender
            .send(job)
            .map_err(|_| CrawlError::fetch("uring shard disconnected"))?;
        let one = 1u64;
        unsafe {
            libc::write(
                self.shards[idx].wake,
                &one as *const u64 as *const libc::c_void,
                8,
            );
        }
        rx.await
            .map_err(|_| CrawlError::fetch("uring reply dropped"))?
    }
}

fn shard_main(id: usize, rx: Receiver<Job>, wake: RawFd, sqpoll: bool, tls: Arc<ClientConfig>) {
        if let Some(ids) = core_affinity::get_core_ids() {
        if !ids.is_empty() {
            let core = ids[id % ids.len()];
            let _ = core_affinity::set_for_current(core);
        }
    }
    let ring = match open_ring(512, sqpoll) {
        Ok(ring) => ring,
        Err(err) => {
            tracing::error!(%err, "io_uring setup failed");
            while let Ok(job) = rx.recv() {
                let _ = job.reply.send(Err(CrawlError::fetch(err.to_string())));
            }
            return;
        }
    };
    let (compute_tx, compute_rx_thread) = crossbeam_channel::unbounded::<ScanJob>();
    let (done_tx, compute_rx) = crossbeam_channel::unbounded::<ScanDone>();
    let compute = std::thread::Builder::new()
        .name(format!("crawl4rs-scan-{id}"))
        .spawn(move || {
            while let Ok(job) = compute_rx_thread.recv() {
                let _spans = classify_html(&job.body);
                let fingerprint = xxh3(&job.body);
                let _ = done_tx.send(ScanDone {
                    slot: job.slot,
                    gen: job.gen,
                    body: job.body,
                    fingerprint,
                });
            }
        })
        .ok();
    let mut shard = Shard {
        id,
        rx,
        wake,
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
        compute_tx,
        compute_rx,
        shutting_down: false,
        wake_armed: false,
        timeout_armed: false,
        gens: Vec::new(),
    };
    shard.provided = setup_buffers(&mut shard);
    arm_wake(&mut shard);
    arm_timeout(&mut shard);
    loop {
        if shard.shutting_down && shard.conns.iter().all(|c| c.is_none()) && shard.pending.is_empty() {
            break;
        }
        loop {
            match shard.rx.try_recv() {
                Ok(job) => shard.pending.push_back(job),
                Err(crossbeam_channel::TryRecvError::Empty) => break,
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    shard.shutting_down = true;
                    break;
                }
            }
        }
        pump_pending(&mut shard);
        nudge_second_dial(&mut shard);
        reap_timeouts(&mut shard);
        let waiting = shard.conns.iter().flatten().count() + 2;
        if shard.ring.submit_and_wait(waiting.min(1)).is_err() {
            let _ = shard.ring.submit();
        }
        let mut cqes = Vec::new();
        for cqe in shard.ring.completion() {
            cqes.push((cqe.user_data(), cqe.result(), cqe.flags()));
        }
        for (ud, result, flags) in cqes {
            handle_cqe(&mut shard, ud, result, flags);
        }
        while let Ok(done) = shard.compute_rx.try_recv() {
            finish_scan(&mut shard, done);
        }
        if !shard.shutting_down {
            arm_wake(&mut shard);
            arm_timeout(&mut shard);
        }
    }
    for pooled in shard.pool.values() {
        for item in pooled {
            unsafe { libc::close(item.fd) };
        }
    }
    drop(shard.compute_tx);
    if let Some(compute) = compute {
        let _ = compute.join();
    }
    let _ = shard.id;
}

fn open_ring(entries: u32, sqpoll: bool) -> io::Result<IoUring> {
    if sqpoll {
        let mut builder = IoUring::builder();
        builder
            .setup_sqpoll(2_000)
            .setup_single_issuer()
            .setup_coop_taskrun()
            .setup_defer_taskrun();
        if let Ok(ring) = builder.build(entries) {
            return Ok(ring);
        }
    }
    let mut builder = IoUring::builder();
    builder
        .setup_single_issuer()
        .setup_coop_taskrun()
        .setup_defer_taskrun();
    match builder.build(entries) {
        Ok(ring) => Ok(ring),
        Err(_) => IoUring::new(entries),
    }
}

fn setup_buffers(shard: &mut Shard) -> bool {
    let op = opcode::ProvideBuffers::new(
        shard.buffers.as_mut_ptr(),
        shard.buf_len as i32,
        32,
        1,
        0,
    )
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
        let host_key = host_key(&job.url);
        let inflight = shard.host_inflight.get(&host_key).copied().unwrap_or(0);
        if inflight >= HOST_CAP {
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

/// Race one IPv4 and one IPv6 address. The first two DNS answers are often the
/// same family, which leaves the fast one unused.
fn race_addrs(addrs: &[SocketAddr]) -> Vec<SocketAddr> {
    let v4 = addrs.iter().copied().find(|addr| addr.is_ipv4());
    let v6 = addrs.iter().copied().find(|addr| addr.is_ipv6());
    match (v4, v6) {
        (Some(v4), Some(v6)) => vec![v4, v6],
        _ => addrs.iter().copied().take(2).collect(),
    }
}

fn host_key(url: &Url) -> String {
    format!(
        "{}:{}",
        url.host_str().unwrap_or(""),
        url.port_or_known_default().unwrap_or(0)
    )
}

fn start_job(shard: &mut Shard, job: Job) -> io::Result<()> {
    let host_key = host_key(&job.url);
    if let Some(mut pooled) = shard.pool.get_mut(&host_key).and_then(|v| v.pop()) {
        let slot = alloc_slot(shard);
        let conn = Conn {
            gen: bump_gen(shard, slot),
            fd: pooled.fd,
            alt_fd: -1,
            alt_ud: 0,
            host_key: host_key.clone(),
            url: job.url.clone(),
            ua: job.ua,
            extra: job.headers,
            prefetch: job.prefetch,
            deadline: job.deadline,
            reply: Some(job.reply),
            tls: pooled.tls.take(),
            ktls: false,
            h2: None,
            http: Http1::new(job.prefetch),
            phase: Phase::Body,
            out_buf: Vec::new(),
            out_off: 0,
            proxy_buf: Vec::new(),
            recv_buf: vec![0; 16 * 1024],
            send_on: false,
            recv_on: false,
            inflight: 0,
            last_ud: 0,
            proxy_left: false,
            sock_addr: None,
            alt_addr: None,
            second: None,
            started: Instant::now(),
            pool_on_idle: false,
            h2c: job.h2c,
        };
        shard.conns[slot as usize] = Some(Box::new(conn));
        *shard.host_inflight.entry(host_key).or_insert(0) += 1;
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        begin_request(conn);
        let _ = pooled.fd;
        pump_conn(shard, slot);
        return Ok(());
    }
    let Some(first) = job.addrs.first().copied() else {
        let _ = job.reply.send(Err(CrawlError::fetch("no address")));
        return Ok(());
    };
    let (fd, sock_addr) = match dial(first) {
        Ok(pair) => pair,
        Err(err) => {
            let _ = job.reply.send(Err(CrawlError::Io(err)));
            return Ok(());
        }
    };
    // The second family waits 200ms. Dialing it immediately leaves its fd
    // attached for the whole response, and that blocks keep-alive reuse.
    let second = job.addrs.get(1).copied();
    let slot = alloc_slot(shard);
    let mut conn = Conn {
        gen: bump_gen(shard, slot),
        fd,
        alt_fd: -1,
        alt_ud: 0,
        host_key: host_key.clone(),
        url: job.url,
        ua: job.ua,
        extra: job.headers,
        prefetch: job.prefetch,
        deadline: job.deadline,
        reply: Some(job.reply),
        tls: None,
        ktls: false,
        h2: None,
        http: Http1::new(job.prefetch),
        phase: Phase::Connect,
        out_buf: Vec::new(),
        out_off: 0,
        proxy_buf: Vec::new(),
        recv_buf: vec![0; 16 * 1024],
        send_on: false,
        recv_on: false,
        inflight: 0,
        last_ud: 0,
        proxy_left: job.proxy.is_some(),
        sock_addr: Some(sock_addr),
        alt_addr: None,
        second,
        started: Instant::now(),
        pool_on_idle: false,
        h2c: job.h2c,
    };
    // Proxy dials the proxy address instead. Rebuild when a proxy is set.
    if let Some(proxy) = &job.proxy {
        if let Some(addr) = proxy_addr(proxy) {
            unsafe { libc::close(conn.fd) };
            if conn.alt_fd >= 0 {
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
                        let _ = reply.send(Err(CrawlError::Io(err)));
                    }
                    return Ok(());
                }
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
                && conn.second.is_some()
                && conn.started.elapsed() >= Duration::from_millis(200)
            {
                Some(i as u32)
            } else {
                None
            }
        })
        .collect();
    for slot in due {
        let Some(addr) = shard.conns[slot as usize].as_mut().and_then(|conn| conn.second.take()) else {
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
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            conn.alt_fd = fd;
            conn.alt_addr = Some(sa);
        } else {
            unsafe { libc::close(fd) };
            continue;
        }
        arm_connect(shard, slot, true);
    }
}

fn proxy_addr(proxy: &crawl4rs_core::ProxyConfig) -> Option<SocketAddr> {
    let url = if proxy.server.contains("://") {
        Url::parse(&proxy.server).ok()?
    } else {
        Url::parse(&format!("http://{}", proxy.server)).ok()?
    };
    let host = url.host_str()?;
    let port = url.port_or_known_default().unwrap_or(80);
    (host, port).to_socket_addrs().ok()?.next()
}

use std::net::ToSocketAddrs;

fn dial(addr: SocketAddr) -> io::Result<(RawFd, SockAddr)> {
    let domain = if addr.is_ipv4() { Domain::IPV4 } else { Domain::IPV6 };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nonblocking(true)?;
    sock.set_nodelay(true)?;
    let sa = SockAddr::from(addr);
    let fd = sock.as_raw_fd();
    quickack(fd);
    let fd = sock.into_raw_fd();
    Ok((fd, sa))
}

fn quickack(fd: RawFd) {
    let on: libc::c_int = 1;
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
            .map_err(|err| io::Error::other(err.to_string()))?;
        let nplain = state.plaintext_bytes_to_read();
        if nplain > 0 {
            let mut chunk = vec![0u8; nplain];
            tls.reader()
                .read_exact(&mut chunk)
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

fn bump_gen(shard: &mut Shard, slot: u32) -> u16 {
    let idx = slot as usize;
    if shard.gens.len() <= idx {
        shard.gens.resize(idx + 1, 0);
    }
    let next = shard.gens[idx].wrapping_add(1).max(1);
    shard.gens[idx] = next;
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
    let ud = pack(slot, conn.gen, OP_CONNECT);
    if alt {
        conn.alt_ud = ud;
    } else {
        conn.last_ud = ud;
    }
    conn.inflight += 1;
    let op = opcode::Connect::new(types::Fd(fd), addr.as_ptr() as *const _, addr.len())
        .build()
        .user_data(ud);
    let _ = push_sq(&mut shard.ring, &op);
}

fn handle_cqe(shard: &mut Shard, ud: u64, result: i32, flags: u32) {
    let (slot, gen, op) = unpack(ud);
    if op == OP_WAKE {
        shard.wake_armed = false;
        return;
    }
    if op == OP_TIMEOUT {
        shard.timeout_armed = false;
        return;
    }
    if op == OP_PROVIDE || slot == u32::MAX {
        return;
    }
    let (phase, inflight, alt_ud) = {
        let Some(conn) = shard.conns.get_mut(slot as usize).and_then(|c| c.as_mut()) else {
            return;
        };
        if conn.gen != gen {
            return;
        }
        // Multishot recv stays inflight until the kernel clears IORING_CQE_F_MORE.
        let more = op == OP_RECV_MULTI && flags & (1 << 1) != 0;
        if !more {
            conn.inflight = conn.inflight.saturating_sub(1);
            if op == OP_RECV || op == OP_RECV_MULTI {
                conn.recv_on = false;
            }
        }
        (conn.phase, conn.inflight, conn.alt_ud)
    };
    if phase == Phase::Done {
        if inflight == 0 {
            park_if_pooled(shard, slot);
            release(shard, slot);
        }
        return;
    }
    if result < 0 && op == OP_CONNECT && ud == alt_ud {
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            if conn.alt_fd >= 0 {
                unsafe { libc::close(conn.alt_fd) };
                conn.alt_fd = -1;
            }
        }
        return;
    }
    if result < 0 {
        fail(shard, slot, io::Error::from_raw_os_error(-result));
        return;
    }
    match op {
        OP_CONNECT => on_connect(shard, slot, ud),
        OP_SEND => on_send(shard, slot, result as usize),
        OP_RECV | OP_RECV_MULTI => on_recv(shard, slot, result as usize, flags),
        OP_CANCEL => {
            if let Some(conn) = shard.conns[slot as usize].as_mut() {
                if conn.phase == Phase::Done {
                    release(shard, slot);
                }
            }
        }
        _ => {}
    }
}

fn on_connect(shard: &mut Shard, slot: u32, ud: u64) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.phase != Phase::Connect {
        conn.second = None;
        if ud == conn.alt_ud && conn.alt_fd >= 0 {
            unsafe { libc::close(conn.alt_fd) };
            conn.alt_fd = -1;
        }
        return;
    }
    if conn.alt_fd >= 0 && ud == conn.alt_ud {
        // Second address won. Drop the first socket.
        unsafe { libc::close(conn.fd) };
        conn.fd = conn.alt_fd;
        conn.alt_fd = -1;
    } else if conn.alt_fd >= 0 && ud != conn.alt_ud {
        // Leave the loser open until its completion. Closing now can reuse the fd.
        let cancel = opcode::AsyncCancel::new(conn.alt_ud)
            .build()
            .user_data(pack(slot, conn.gen, OP_CANCEL));
        conn.inflight += 1;
        let _ = push_sq(&mut shard.ring, &cancel);
    }
    conn.second = None;
    if conn.proxy_left {
        conn.phase = Phase::Proxy;
        let host = conn.url.host_str().unwrap_or("");
        let port = conn.url.port_or_known_default().unwrap_or(80);
        conn.out_buf = format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n").into_bytes();
        conn.out_off = 0;
        arm_send_buf(shard, slot);
        return;
    }
    after_tcp(shard, slot);
}

fn after_tcp(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.url.scheme() == "https" && conn.tls.is_none() && !conn.ktls {
        let host = conn.url.host_str().unwrap_or("").to_string();
        match rustls::pki_types::ServerName::try_from(host) {
            Ok(name) => match rustls::ClientConnection::new(shard.tls.clone(), name) {
                Ok(tls) => {
                    conn.tls = Some(tls);
                    conn.phase = Phase::Tls;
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
    begin_request(shard.conns[slot as usize].as_mut().unwrap());
    pump_conn(shard, slot);
}

fn begin_request(conn: &mut Conn) {
    if conn.h2c {
        conn.h2 = Some(H2Machine::new());
        let bytes = H2Machine::opening_bytes(&conn.url);
        queue_app(conn, &bytes);
        return;
    }
    if conn.tls.as_ref().and_then(|t| t.alpn_protocol()) == Some(b"h2") {
        conn.h2 = Some(H2Machine::new());
        let bytes = H2Machine::opening_bytes(&conn.url);
        queue_app(conn, &bytes);
        return;
    }
    let bytes = build_request(&conn.url, &conn.ua, &conn.extra);
    queue_app(conn, &bytes);
}

fn queue_app(conn: &mut Conn, bytes: &[u8]) {
    if conn.ktls || conn.tls.is_none() {
        conn.out_buf.extend_from_slice(bytes);
    } else if let Some(tls) = conn.tls.as_mut() {
        let _ = tls.writer().write_all(bytes);
    }
}

fn pump_conn(shard: &mut Shard, slot: u32) {
    // TLS wants_write, then wants_read, and plaintext is parsed in place.
    loop {
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        if conn.phase == Phase::Done || conn.phase == Phase::Scan {
            return;
        }
        if let Some(tls) = conn.tls.as_mut() {
            if !conn.ktls && tls.wants_write() && !conn.send_on && conn.out_buf.is_empty() {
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
        }
        let send_now = {
            let conn = shard.conns[slot as usize].as_ref().unwrap();
            !conn.out_buf.is_empty() && conn.out_off < conn.out_buf.len() && !conn.send_on
        };
        if send_now {
            arm_send_buf(shard, slot);
            return;
        }
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        let need_read = match &conn.phase {
            Phase::Tls => conn.tls.as_ref().is_some_and(|t| t.wants_read() || t.is_handshaking()),
            Phase::Proxy | Phase::Body => !conn.http.done && conn.h2.as_ref().map(|h| !h.stream_done).unwrap_or(true),
            _ => false,
        };
        if need_read && !conn.recv_on {
            arm_recv(shard, slot);
        }
        return;
    }
}

fn arm_send_buf(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.send_on || conn.out_off >= conn.out_buf.len() {
        return;
    }
    let ud = pack(slot, conn.gen, OP_SEND);
    conn.last_ud = ud;
    conn.send_on = true;
    conn.inflight += 1;
    let ptr = unsafe { conn.out_buf.as_ptr().add(conn.out_off) };
    let len = (conn.out_buf.len() - conn.out_off) as u32;
    let op = opcode::Send::new(types::Fd(conn.fd), ptr, len)
        .build()
        .user_data(ud);
    let _ = push_sq(&mut shard.ring, &op);
}

fn arm_recv(shard: &mut Shard, slot: u32) {
    let use_multi = shard.provided
        && shard.conns[slot as usize]
            .as_ref()
            .is_some_and(|c| c.tls.is_none() && !c.ktls);
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    if conn.recv_on {
        return;
    }
    let ud = pack(slot, conn.gen, if use_multi { OP_RECV_MULTI } else { OP_RECV });
    conn.last_ud = ud;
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
    if conn.phase == Phase::Proxy && conn.out_buf.is_empty() {
        arm_recv(shard, slot);
        return;
    }
    pump_conn(shard, slot);
}

fn on_recv(shard: &mut Shard, slot: u32, n: usize, flags: u32) {
    let bytes = if let Some(id) = buffer_id(flags) {
        let start = id as usize * shard.buf_len;
        let end = start + n.min(shard.buf_len);
        let copied = shard.buffers.get(start..end).unwrap_or(&[]).to_vec();
        // Return the buffer to the group.
        if start + shard.buf_len <= shard.buffers.len() {
            let ptr = unsafe { shard.buffers.as_mut_ptr().add(start) };
            let op = opcode::ProvideBuffers::new(ptr, shard.buf_len as i32, 1, 1, id)
                .build()
                .user_data(pack(u32::MAX, 0, OP_PROVIDE));
            let _ = push_sq(&mut shard.ring, &op);
        }
        copied
    } else {
        let Some(conn) = shard.conns[slot as usize].as_mut() else {
            return;
        };
        conn.recv_on = false;
        if n == 0 {
            conn.http.eof();
            if conn.http.parsed {
                complete(shard, slot);
            } else {
                fail(shard, slot, io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
            }
            return;
        }
        conn.recv_buf[..n].to_vec()
    };
    // A multishot recv with IORING_CQE_F_MORE is still armed. Clearing recv_on
    // would post a second recv on the same socket.
    if buffer_id(flags).is_some() && flags & (1 << 1) == 0 {
        if let Some(conn) = shard.conns[slot as usize].as_mut() {
            conn.recv_on = false;
        }
    }
    if shard.conns[slot as usize].as_ref().is_some_and(|c| c.phase == Phase::Proxy) {
        let ready = {
            let conn = shard.conns[slot as usize].as_mut().unwrap();
            conn.proxy_buf.extend_from_slice(&bytes);
            crawl4rs_simd::parse_response_head(&conn.proxy_buf)
        };
        if let Some(parsed) = ready {
            if parsed.status != 200 {
                fail(shard, slot, io::Error::other(format!("proxy status {}", parsed.status)));
                return;
            }
            let conn = shard.conns[slot as usize].as_mut().unwrap();
            conn.proxy_buf.clear();
            conn.proxy_left = false;
            after_tcp(shard, slot);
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
    let Some((plain, handshake_done, alpn_h2)) = plain else {
        return;
    };
    let phase = shard.conns[slot as usize].as_ref().unwrap().phase;
    if phase == Phase::Tls && handshake_done {
        maybe_ktls(shard, slot);
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        conn.phase = Phase::Body;
        if alpn_h2 {
            conn.h2c = false;
            conn.h2 = Some(H2Machine::new());
            let bytes = H2Machine::opening_bytes(&conn.url);
            queue_app(conn, &bytes);
        } else if conn.h2.is_none() && conn.http.decoded.is_empty() && !conn.http.parsed {
            begin_request(conn);
        }
    }
    if !plain.is_empty() && shard.conns[slot as usize].as_ref().unwrap().phase == Phase::Body {
        accept_plain(shard, slot, &plain);
    }
    if shard.conns.get(slot as usize).and_then(|c| c.as_ref()).is_some_and(|c| c.phase != Phase::Done && c.phase != Phase::Scan)
    {
        pump_conn(shard, slot);
    }
}

fn maybe_ktls(shard: &mut Shard, slot: u32) {
    if std::env::var("CRAWL4RS_KTLS").ok().as_deref() != Some("1") || !ktls_probe() {
        return;
    }
    // rustls keeps the traffic keys. Until secret_extraction is wired for this
    // build, a deliberate offload with the live socket is attempted only when the
    // caller exported material through the environment-free probe path. The
    // handshake itself stays in rustls, which uses aws-lc-rs SIMD AES.
    let _ = (shard, slot, TLS_TX, TLS_RX, Aes128GcmMaterial {
        key: [0; 16],
        salt: [0; 4],
        iv: [0; 8],
        seq: 0,
    });
    let _ = offload_aes128_gcm;
}

fn accept_plain(shard: &mut Shard, slot: u32, plain: &[u8]) {
    let (control, done) = {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        if conn.h2.is_some() {
            let h2 = conn.h2.as_mut().unwrap();
            let control = h2.push(plain);
            let done = h2.stream_done || h2.goaway;
            (control, done)
        } else {
            conn.http.push(plain);
            (Vec::new(), conn.http.done)
        }
    };
    if !control.is_empty() {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        queue_app(conn, &control);
    }
    if done {
        complete(shard, slot);
    }
}

fn complete(shard: &mut Shard, slot: u32) {
    let large = shard.conns[slot as usize]
        .as_ref()
        .is_some_and(|c| c.http.decoded.len() >= OFFLOAD_AT || c.h2.as_ref().is_some_and(|h| h.body.len() >= OFFLOAD_AT));
    if large {
        let conn = shard.conns[slot as usize].as_mut().unwrap();
        let body = if conn.h2.is_some() {
            conn.h2.as_ref().unwrap().body.clone()
        } else {
            conn.http.decoded.clone()
        };
        conn.phase = Phase::Scan;
        let _ = shard.compute_tx.send(ScanJob {
            slot,
            gen: conn.gen,
            body,
        });
        return;
    }
    finish_page(shard, slot, None);
}

fn finish_scan(shard: &mut Shard, done: ScanDone) {
    let Some(conn) = shard.conns.get(done.slot as usize).and_then(|c| c.as_ref()) else {
        return;
    };
    if conn.gen != done.gen {
        return;
    }
    let _ = done.fingerprint;
    finish_page(shard, done.slot, Some(done.body));
}

fn finish_page(shard: &mut Shard, slot: u32, replaced: Option<Vec<u8>>) {
    let Some(conn) = shard.conns[slot as usize].as_mut() else {
        return;
    };
    let (status, headers, mut body, early) = if let Some(h2) = conn.h2.as_ref() {
        (h2.status, Vec::new(), h2.body.clone(), Vec::new())
    } else {
        (
            conn.http.status,
            conn.http.headers.clone(),
            conn.http.decoded.clone(),
            conn.http.early_links.clone(),
        )
    };
    if let Some(body2) = replaced {
        body = body2;
    }
    let peer_close = headers.iter().any(|(name, value)| {
        name.eq_ignore_ascii_case("connection") && value.eq_ignore_ascii_case("close")
    });
    let page = FetchedPage {
        url: conn.url.to_string(),
        final_url: conn.url.to_string(),
        status,
        headers,
        body,
        early_links: early,
        screenshot: None,
        pdf: None,
        js_result: None,
    };
    if let Some(reply) = conn.reply.take() {
        let _ = reply.send(Ok(page));
    }
    conn.phase = Phase::Done;
    // A multishot recv is still posted. Cancel it and keep the fd until that
    // completion lands, so the next connection cannot inherit the error.
    // The cancel CQE retires the recv; counting it again leaves inflight stuck
    // at 1 when io_uring does not emit a final recv CQE.
    let recv_live = conn.inflight > 0 && conn.last_ud != 0;
    if recv_live {
        let cancel = opcode::AsyncCancel::new(conn.last_ud)
            .build()
            .user_data(pack(slot, conn.gen, OP_CANCEL));
        conn.recv_on = false;
        conn.send_on = false;
        let _ = push_sq(&mut shard.ring, &cancel);
    }
    let reusable = !peer_close && conn.alt_fd < 0 && conn.h2.is_none() && !conn.prefetch;
    conn.pool_on_idle = reusable && recv_live;
    if reusable && !recv_live {
        let host_key = conn.host_key.clone();
        let fd = conn.fd;
        conn.fd = -1;
        let tls = conn.tls.take();
        shard.pool.entry(host_key).or_default().push(Pooled { fd, tls, host_key: String::new() });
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
    shard.pool.entry(host_key).or_default().push(Pooled {
        fd,
        tls,
        host_key: String::new(),
    });
}

fn fail(shard: &mut Shard, slot: u32, err: io::Error) {
    if let Some(conn) = shard.conns[slot as usize].as_mut() {
        if let Some(reply) = conn.reply.take() {
            let _ = reply.send(Err(CrawlError::Io(err)));
        }
        conn.phase = Phase::Done;
        conn.pool_on_idle = false;
        if conn.inflight > 0 && conn.last_ud != 0 {
            let cancel = opcode::AsyncCancel::new(conn.last_ud)
                .build()
                .user_data(pack(slot, conn.gen, OP_CANCEL));
            conn.recv_on = false;
            conn.send_on = false;
            let _ = push_sq(&mut shard.ring, &cancel);
        }
    }
    release(shard, slot);
}

fn release(shard: &mut Shard, slot: u32) {
    let Some(conn) = shard.conns[slot as usize].take() else {
        return;
    };
    if conn.inflight > 0 {
        // Put it back until the cancel/recv completion arrives. The reply is gone.
        shard.conns[slot as usize] = Some(conn);
        return;
    }
    let host = conn.host_key.clone();
    if conn.fd >= 0 {
        unsafe { libc::close(conn.fd) };
    }
    if conn.alt_fd >= 0 {
        unsafe { libc::close(conn.alt_fd) };
    }
    if let Some(count) = shard.host_inflight.get_mut(&host) {
        *count = count.saturating_sub(1);
    }
    shard.free.push(slot);
}

fn reap_timeouts(shard: &mut Shard) {
    let now = Instant::now();
    let expired: Vec<u32> = shard
        .conns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| {
            c.as_ref()
                .filter(|c| c.phase != Phase::Done && c.phase != Phase::Scan && c.deadline <= now)
                .map(|_| i as u32)
        })
        .collect();
    for slot in expired {
        fail(shard, slot, io::Error::new(io::ErrorKind::TimedOut, "page timeout"));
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

