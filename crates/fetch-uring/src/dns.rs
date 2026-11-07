//! Resolve names with a UDP query to the system resolver.
//!
//! `getaddrinfo` walks nsswitch (`mdns4_minimal`, `resolve`, then `dns`) and
//! can sit for hundreds of milliseconds, or several seconds, on a name that
//! a recursive resolver answers immediately. Queries go to the system
//! resolver and to public resolvers at once; the first answer is used.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const A: u16 = 1;
const AAAA: u16 = 28;

pub async fn lookup(host: &str, port: u16) -> Option<Vec<SocketAddr>> {
    lookup_with(host, port, true).await
}

/// `public_resolvers` races 8.8.8.8, 1.1.1.1, and 223.5.5.5. Public fetches leave it
/// off and drop any answer that is not a public address.
pub async fn lookup_with(host: &str, port: u16, public_resolvers: bool) -> Option<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        let addr = SocketAddr::new(ip, port);
        if !public_resolvers && !crawl4rs_core::socket_is_public(addr) {
            return None;
        }
        return Some(vec![addr]);
    }
    let servers = nameservers(public_resolvers);
    if servers.is_empty() {
        return None;
    }
    let sock = tokio::net::UdpSocket::bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)))
        .await
        .ok()?;
    let id_a = rand_id();
    let id_aaaa = id_a ^ 0x00ff;
    let query_a = message(id_a, host, A)?;
    let query_aaaa = message(id_aaaa, host, AAAA)?;
    for ns in &servers {
        if ns.is_ipv4() {
            let _ = sock.send_to(&query_a, *ns).await;
            let _ = sock.send_to(&query_aaaa, *ns).await;
        }
    }

    let mut addrs = Vec::new();
    let mut saw_v4 = false;
    let started = Instant::now();
    let mut buf = [0u8; 1500];
    while started.elapsed() < Duration::from_millis(400) {
        let left = Duration::from_millis(400).saturating_sub(started.elapsed());
        let wait = if saw_v4 {
            left.min(Duration::from_millis(10))
        } else {
            left
        };
        if wait.is_zero() {
            break;
        }
        let n = match tokio::time::timeout(wait, sock.recv_from(&mut buf)).await {
            Ok(Ok((n, _))) => n,
            _ => break,
        };
        let Some(ips) = parse_answers(&buf[..n], &[id_a, id_aaaa]) else {
            continue;
        };
        for ip in ips {
            if ip.is_ipv4() {
                saw_v4 = true;
            }
            let addr = SocketAddr::new(ip, port);
            if !addrs.contains(&addr) {
                addrs.push(addr);
            }
        }
        if saw_v4 && addrs.iter().any(|addr| addr.is_ipv6()) {
            break;
        }
    }
    // A v6-only answer blackholes on hosts where IPv6 is routed nowhere.
    // The system resolver usually still has the A record.
    if !addrs.iter().any(|addr| addr.is_ipv4()) {
        let host_name = host.to_string();
        let looked = tokio::time::timeout(
            Duration::from_millis(800),
            tokio::task::spawn_blocking(move || {
                use std::net::ToSocketAddrs;
                (host_name.as_str(), port).to_socket_addrs()
            }),
        )
        .await;
        if let Ok(Ok(Ok(found))) = looked {
            for addr in found {
                if !addrs.contains(&addr) {
                    addrs.push(addr);
                }
            }
        }
    }
    if !public_resolvers {
        addrs.retain(|addr| crawl4rs_core::socket_is_public(*addr));
    }
    if addrs.is_empty() { None } else { Some(addrs) }
}

/// System resolver, then public resolvers when `public_resolvers` is set.
/// The first answer wins. The local stub on this host often takes hundreds of
/// milliseconds for a name `dig` would cache; 8.8.8.8 and 1.1.1.1 answer in a
/// few milliseconds. Public crawls do not use those answers.
fn nameservers(public_resolvers: bool) -> Vec<SocketAddr> {
    let mut out = system_nameservers();
    if public_resolvers {
        for ip in ["8.8.8.8", "1.1.1.1", "223.5.5.5"] {
            if let Ok(ip) = ip.parse::<IpAddr>() {
                let addr = SocketAddr::new(ip, 53);
                if !out.contains(&addr) {
                    out.push(addr);
                }
            }
        }
    }
    out
}

fn system_nameservers() -> Vec<SocketAddr> {
    static NS: OnceLock<Vec<SocketAddr>> = OnceLock::new();
    NS.get_or_init(|| {
        let mut out = Vec::new();
        if let Ok(text) = std::fs::read_to_string("/etc/resolv.conf") {
            for line in text.lines() {
                let Some(rest) = line.trim().strip_prefix("nameserver") else {
                    continue;
                };
                if let Ok(ip) = rest.trim().parse::<IpAddr>() {
                    let addr = SocketAddr::new(ip, 53);
                    if !out.contains(&addr) {
                        out.push(addr);
                    }
                }
            }
        }
        out
    })
    .clone()
}

fn rand_id() -> u16 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u16)
        .unwrap_or(1)
        .max(1)
}

fn message(id: u16, host: &str, qtype: u16) -> Option<Vec<u8>> {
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

fn parse_answers(buf: &[u8], ids: &[u16]) -> Option<Vec<IpAddr>> {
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
    for _ in 0..answers {
        off = skip_name(buf, off)?;
        if off + 10 > buf.len() {
            return None;
        }
        let typ = u16::from_be_bytes([buf[off], buf[off + 1]]);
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
    Some(out)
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
