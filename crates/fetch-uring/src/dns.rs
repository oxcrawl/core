//! One bounded system-resolver authority shared by URL validation and dialling.
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
const A: u16 = 1;
const AAAA: u16 = 28;
type Cached = Option<(Instant, Result<Vec<IpAddr>, String>)>;
type Cell = Arc<tokio::sync::Mutex<Cached>>;
struct Authority {
    transport: Arc<crate::dns_ring::Resolver>,
    cache: Mutex<HashMap<String, (Instant, Cell)>>,
    admission: tokio::sync::Semaphore,
}
static AUTHORITY: OnceLock<Arc<Authority>> = OnceLock::new();
static START: Mutex<()> = Mutex::new(());
pub(crate) fn initialize() -> std::io::Result<()> {
    let _lock = START.lock().unwrap();
    if AUTHORITY.get().is_none() {
        let authority = Arc::new(Authority {
            transport: crate::dns_ring::Resolver::start()?,
            cache: Mutex::new(HashMap::new()),
            admission: tokio::sync::Semaphore::new(64),
        });
        let _ = AUTHORITY.set(authority.clone());
        crawl4rs_core::install_name_resolver(authority);
    }
    Ok(())
}
pub(crate) fn rand_id() -> u16 {
    let mut bytes = [0u8; 2];
    rustls::crypto::aws_lc_rs::default_provider()
        .secure_random
        .fill(&mut bytes)
        .expect("DNS random source");
    u16::from_ne_bytes(bytes)
}
#[async_trait::async_trait]
impl crawl4rs_core::NameResolver for Authority {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        if host.len() > 253 {
            return Err("DNS name exceeds bound".into());
        }
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| "DNS admission full")?;
        let key = host.trim_end_matches('.').to_ascii_lowercase();
        let cell = {
            let mut cache = self.cache.lock().unwrap();
            if !cache.contains_key(&key) && cache.len() >= 4096 {
                let oldest = cache
                    .iter()
                    .filter(|(_, (_, c))| Arc::strong_count(c) == 1)
                    .min_by_key(|(_, (at, _))| *at)
                    .map(|(k, _)| k.clone())
                    .ok_or("DNS cache admission full")?;
                cache.remove(&oldest);
            }
            let entry = cache
                .entry(key.clone())
                .or_insert_with(|| (Instant::now(), Arc::new(tokio::sync::Mutex::new(None))));
            entry.0 = Instant::now();
            entry.1.clone()
        };
        let mut cached = cell.lock().await;
        if let Some((expires, result)) = &*cached {
            if *expires > Instant::now() {
                return result.clone().map(|ips| {
                    ips.into_iter()
                        .map(|ip| SocketAddr::new(ip, port))
                        .collect()
                });
            }
        }
        let (result, ttl) = match self.transport.lookup(&key).await {
            Ok((ips, ttl)) if !ips.is_empty() => (Ok(ips), ttl.min(60)),
            _ => (Err("system DNS resolution failed".to_string()), 1),
        };
        *cached = Some((
            Instant::now() + Duration::from_secs(u64::from(ttl)),
            result.clone(),
        ));
        result.map(|ips| {
            ips.into_iter()
                .map(|ip| SocketAddr::new(ip, port))
                .collect()
        })
    }
}
pub async fn lookup(host: &str, port: u16) -> Option<Vec<SocketAddr>> {
    lookup_with(host, port, true).await
}
pub async fn lookup_with(host: &str, port: u16, allow_private: bool) -> Option<Vec<SocketAddr>> {
    use crawl4rs_core::NameResolver;
    let addrs = AUTHORITY.get()?.resolve(host, port).await.ok()?;
    if !allow_private && addrs.iter().any(|a| !crawl4rs_core::socket_is_public(*a)) {
        return None;
    }
    Some(addrs)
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
