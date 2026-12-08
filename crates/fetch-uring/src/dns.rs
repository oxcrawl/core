//! One bounded system-resolver authority shared by URL validation and dialling.
use crawl4rs_core::{CrawlError, DNS_FAILURE_CACHE_TTL, FailureCode};
use std::{
    collections::HashMap,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
/// End-to-end cold lookup budget, including coalescing and queue time.
pub(crate) const LOOKUP_BUDGET: Duration = Duration::from_secs(4);
const A: u16 = 1;
const AAAA: u16 = 28;
type LookupResult = Result<Vec<IpAddr>, (io::ErrorKind, String)>;
type Cached = Option<(Instant, LookupResult)>;
type Cell = Arc<crawl4rs_async::sync::Mutex<Cached>>;
struct Authority {
    transport: Arc<crate::dns_ring::Resolver>,
    cache: Mutex<HashMap<String, (Instant, Cell)>>,
    admission: crawl4rs_async::sync::Semaphore,
    waiters: crawl4rs_async::sync::Semaphore,
}
static AUTHORITY: OnceLock<Arc<Authority>> = OnceLock::new();
static START: Mutex<()> = Mutex::new(());
pub(crate) fn initialize() -> std::io::Result<()> {
    let _lock = START.lock().unwrap();
    if AUTHORITY.get().is_none() {
        rand_id()?; // Probe nonblocking kernel entropy before accepting DNS jobs.
        let authority = Arc::new(Authority {
            transport: crate::dns_ring::Resolver::start()?,
            cache: Mutex::new(HashMap::new()),
            admission: crawl4rs_async::sync::Semaphore::new(64),
            waiters: crawl4rs_async::sync::Semaphore::new(256),
        });
        let _ = AUTHORITY.set(authority.clone());
        crawl4rs_core::install_name_resolver(authority);
    }
    Ok(())
}
pub(crate) fn rand_id() -> std::io::Result<u16> {
    let mut bytes = [0u8; 2];
    // Avoid lazy TLS-provider CPU discovery/file reads on a DNS ring thread.
    // This is kernel entropy, not file/socket payload I/O; never block or fall back.
    for _ in 0..4 {
        // SAFETY: The syscall writes at most bytes.len() bytes into the live array.
        let count =
            unsafe { libc::getrandom(bytes.as_mut_ptr().cast(), bytes.len(), libc::GRND_NONBLOCK) };
        if count == bytes.len() as isize {
            return Ok(u16::from_ne_bytes(bytes));
        }
        let error = if count < 0 {
            std::io::Error::last_os_error()
        } else {
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "short kernel entropy response",
            )
        };
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::Interrupted,
        "kernel entropy repeatedly interrupted",
    ))
}
#[async_trait::async_trait]
impl crawl4rs_core::NameResolver for Authority {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
        self.resolve_diagnosed(host, port)
            .await
            .map_err(|error| error.to_string())
    }

    async fn resolve_diagnosed(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, CrawlError> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        if host.len() > 253 {
            return Err(dns_failure(io::Error::other("DNS name exceeds bound")));
        }
        let deadline = Instant::now() + LOOKUP_BUDGET;
        let key = host.trim_end_matches('.').to_ascii_lowercase();
        let cell = {
            let mut cache = self.cache.lock().unwrap();
            if !cache.contains_key(&key) && cache.len() >= 4096 {
                let oldest = cache
                    .iter()
                    .filter(|(_, (_, c))| Arc::strong_count(c) == 1)
                    .min_by_key(|(_, (at, _))| *at)
                    .map(|(k, _)| k.clone())
                    .ok_or_else(|| dns_failure(io::Error::other("DNS cache admission full")))?;
                cache.remove(&oldest);
            }
            let entry = cache.entry(key.clone()).or_insert_with(|| {
                (
                    Instant::now(),
                    Arc::new(crawl4rs_async::sync::Mutex::new(None)),
                )
            });
            entry.0 = Instant::now();
            entry.1.clone()
        };
        if let Ok(cached) = cell.try_lock()
            && let Some(result) = cached_result(&cached, port)
        {
            return result;
        }
        // Cache readers/coalesced callers must not consume ring-job admission.
        // Their separate, bounded queue still includes its wait in the deadline.
        let _waiter = self
            .waiters
            .try_acquire()
            .map_err(|_| dns_failure(io::Error::other("DNS cache wait admission full")))?;
        let mut cached = crawl4rs_async::timeout(
            deadline.saturating_duration_since(Instant::now()),
            cell.lock(),
        )
        .await
        .map_err(|_| dns_failure(io::Error::other("DNS cache coalescing deadline exceeded")))?;
        if let Some(result) = cached_result(&cached, port) {
            return result;
        }
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| dns_failure(io::Error::other("DNS ring-job admission full")))?;
        let (result, ttl) = match self.transport.lookup(&key, deadline).await {
            Ok((ips, ttl)) if !ips.is_empty() => {
                (Ok(ips), Duration::from_secs(u64::from(ttl.min(60))))
            }
            Ok(_) => (Ok(Vec::new()), DNS_FAILURE_CACHE_TTL),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                (Ok(Vec::new()), DNS_FAILURE_CACHE_TTL)
            }
            Err(error) => (
                Err((
                    error.kind(),
                    format!("system DNS resolution failed: {error}"),
                )),
                DNS_FAILURE_CACHE_TTL,
            ),
        };
        *cached = Some((Instant::now() + ttl, result.clone()));
        socket_addresses(result, port)
    }
}
fn dns_failure(error: io::Error) -> CrawlError {
    CrawlError::Io(error).diagnosed(FailureCode::Dns)
}
fn socket_addresses(result: LookupResult, port: u16) -> Result<Vec<SocketAddr>, CrawlError> {
    result
        .map(|ips| {
            ips.into_iter()
                .map(|ip| SocketAddr::new(ip, port))
                .collect()
        })
        .map_err(|(kind, message)| dns_failure(io::Error::new(kind, message)))
}
fn cached_result(cached: &Cached, port: u16) -> Option<Result<Vec<SocketAddr>, CrawlError>> {
    cached
        .as_ref()
        .filter(|(expires, _)| *expires > Instant::now())
        .map(|(_, result)| socket_addresses(result.clone(), port))
}
pub async fn lookup(host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
    lookup_with(host, port, true).await
}
pub async fn lookup_with(
    host: &str,
    port: u16,
    allow_private: bool,
) -> Result<Vec<SocketAddr>, String> {
    use crawl4rs_core::NameResolver;
    let addrs = AUTHORITY
        .get()
        .ok_or("mandatory DNS authority unavailable")?
        .resolve(host, port)
        .await?;
    if !allow_private && addrs.iter().any(|a| !crawl4rs_core::socket_is_public(*a)) {
        return Err("DNS answer contains nonpublic addresses".into());
    }
    Ok(addrs)
}

pub(crate) fn message(id: u16, host: &str, qtype: u16) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(host.len() + 18);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(&0x0100u16.to_be_bytes());
    out.extend_from_slice(&1u16.to_be_bytes());
    out.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
    for label in host.trim_end_matches('.').split('.') {
        if label.is_empty() || label.len() > 63 {
            return None;
        }
        out.push(label.len() as u8);
        out.extend_from_slice(label.as_bytes());
    }
    out.push(0);
    out.extend_from_slice(&qtype.to_be_bytes());
    out.extend_from_slice(&1u16.to_be_bytes());
    Some(out)
}

#[cfg(test)]
fn parse_answers(buf: &[u8], ids: &[u16]) -> Option<Vec<IpAddr>> {
    answers_with_ttl(buf, ids).map(|(ips, _)| ips)
}
pub(crate) fn answers_with_ttl(buf: &[u8], ids: &[u16]) -> Option<(Vec<IpAddr>, u32)> {
    if buf.len() < 12 {
        return None;
    }
    let id = u16::from_be_bytes([buf[0], buf[1]]);
    if !ids.contains(&id) {
        return None;
    }
    let flags = u16::from_be_bytes([buf[2], buf[3]]);
    if flags & 0x8000 == 0 || flags & 0x0200 != 0 || flags & 0x000f != 0 {
        return None;
    }
    let questions = u16::from_be_bytes([buf[4], buf[5]]) as usize;
    let answers = u16::from_be_bytes([buf[6], buf[7]]) as usize;
    let mut off = 12;
    for _ in 0..questions {
        off = skip_name(buf, off)?;
        off = off.checked_add(4)?;
    }
    let mut out = Vec::new();
    let mut ttl = 60u32;
    for _ in 0..answers {
        off = skip_name(buf, off)?;
        if off + 10 > buf.len() {
            return None;
        }
        let typ = u16::from_be_bytes([buf[off], buf[off + 1]]);
        ttl = ttl.min(u32::from_be_bytes(buf[off + 4..off + 8].try_into().ok()?));
        let rdlen = u16::from_be_bytes([buf[off + 8], buf[off + 9]]) as usize;
        off += 10;
        if off + rdlen > buf.len() {
            return None;
        }
        if typ == A && rdlen == 4 {
            out.push(IpAddr::V4(Ipv4Addr::new(
                buf[off],
                buf[off + 1],
                buf[off + 2],
                buf[off + 3],
            )));
        } else if typ == AAAA && rdlen == 16 {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&buf[off..off + 16]);
            out.push(IpAddr::V6(Ipv6Addr::from(octets)));
        }
        off += rdlen;
    }
    Some((out, ttl))
}

fn skip_name(buf: &[u8], mut off: usize) -> Option<usize> {
    for _ in 0..16 {
        if off >= buf.len() {
            return None;
        }
        let len = buf[off];
        if len == 0 {
            return Some(off + 1);
        }
        if len & 0xc0 == 0xc0 {
            return Some(off + 2);
        }
        if len & 0xc0 != 0 {
            return None;
        }
        off = off.checked_add(1 + len as usize)?;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::NameResolver;

    #[tokio::test]
    async fn cached_answers_do_not_require_ring_or_cache_wait_admission() {
        let cell = Arc::new(crawl4rs_async::sync::Mutex::new(Some((
            Instant::now() + Duration::from_secs(60),
            Ok(vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))]),
        ))));
        let authority = Authority {
            transport: crate::dns_ring::Resolver::start().unwrap(),
            cache: Mutex::new(HashMap::from([(
                "fixture.test".into(),
                (Instant::now(), cell.clone()),
            )])),
            admission: crawl4rs_async::sync::Semaphore::new(0),
            waiters: crawl4rs_async::sync::Semaphore::new(0),
        };
        assert_eq!(
            authority.resolve("fixture.test", 443).await.unwrap().len(),
            1
        );
        *cell.lock().await = Some((
            Instant::now() + Duration::from_secs(1),
            Err((io::ErrorKind::TimedOut, "recorded DNS failure".into())),
        ));
        let error = authority
            .resolve_diagnosed("fixture.test", 443)
            .await
            .unwrap_err();
        assert_eq!(error.failure_code(), FailureCode::Dns);
        assert_eq!(error.retry_class(), crawl4rs_core::RetryClass::Transient);
        assert!(error.to_string().contains("recorded DNS failure"));
        *cell.lock().await = Some((Instant::now() - Duration::from_secs(1), Ok(vec![])));
        assert!(
            authority
                .resolve("fixture.test", 443)
                .await
                .unwrap_err()
                .contains("cache wait admission full")
        );
    }

    #[tokio::test]
    async fn coalesced_waiters_are_bounded_and_reuse_one_completed_answer() {
        let cell = Arc::new(crawl4rs_async::sync::Mutex::new(None));
        let authority = Authority {
            transport: crate::dns_ring::Resolver::start().unwrap(),
            cache: Mutex::new(HashMap::from([(
                "fixture.test".into(),
                (Instant::now(), cell.clone()),
            )])),
            admission: crawl4rs_async::sync::Semaphore::new(0),
            waiters: crawl4rs_async::sync::Semaphore::new(2),
        };
        let mut held = cell.lock().await;
        let calls = async {
            tokio::join!(
                authority.resolve("fixture.test", 443),
                authority.resolve("fixture.test", 443)
            )
        };
        let finish = async {
            while authority.waiters.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
            assert!(
                authority
                    .resolve("fixture.test", 443)
                    .await
                    .unwrap_err()
                    .contains("cache wait admission full")
            );
            *held = Some((
                Instant::now() + Duration::from_secs(60),
                Ok(vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))]),
            ));
            drop(held);
        };
        let ((left, right), _) = tokio::join!(calls, finish);
        assert_eq!(left.unwrap(), right.unwrap());
        assert_eq!(authority.waiters.available_permits(), 2);
    }

    #[test]
    fn parses_a_and_aaaa_answers() {
        let mut pkt = message(0x1234, "example.com", A).unwrap();
        pkt[2] = 0x81;
        pkt[3] = 0x80;
        pkt[6] = 0;
        pkt[7] = 2;
        // answer 1: pointer to question name, A, IN, ttl, rdata
        pkt.extend_from_slice(&[0xc0, 0x0c]);
        pkt.extend_from_slice(&A.to_be_bytes());
        pkt.extend_from_slice(&1u16.to_be_bytes());
        pkt.extend_from_slice(&60u32.to_be_bytes());
        pkt.extend_from_slice(&4u16.to_be_bytes());
        pkt.extend_from_slice(&[93, 184, 216, 34]);
        pkt.extend_from_slice(&[0xc0, 0x0c]);
        pkt.extend_from_slice(&AAAA.to_be_bytes());
        pkt.extend_from_slice(&1u16.to_be_bytes());
        pkt.extend_from_slice(&60u32.to_be_bytes());
        pkt.extend_from_slice(&16u16.to_be_bytes());
        pkt.extend_from_slice(&[
            0x26, 0x06, 0x28, 0x00, 0x02, 0x20, 0x00, 0x01, 0x02, 0x48, 0x18, 0x93, 0x25, 0xc8,
            0x19, 0x46,
        ]);
        let ips = parse_answers(&pkt, &[0x1234]).unwrap();
        assert_eq!(ips[0], IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)));
        assert!(ips[1].is_ipv6());
    }

    #[test]
    fn truncated_response_is_rejected() {
        let mut pkt = message(7, "example.com", A).unwrap();
        pkt[2] = 0x83;
        pkt[3] = 0x80;
        assert!(parse_answers(&pkt, &[7]).is_none());
    }
}
