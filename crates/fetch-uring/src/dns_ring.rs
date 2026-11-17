//! Bounded process-lifetime DNS ring workers. Jobs own buffers through all CQEs.
use crate::ingress::{operation, timed};
use io_uring::{IoUring, Probe, opcode, types};
use socket2::SockAddr;
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, oneshot};

struct Job {
    host: String,
    reply: oneshot::Sender<io::Result<(Vec<IpAddr>, u32)>>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
pub(crate) struct Resolver {
    sender: mpsc::SyncSender<Job>,
    slots: Arc<Semaphore>,
}
fn ring() -> io::Result<IoUring> {
    let r = IoUring::new(16)?;
    let mut p = Probe::new();
    r.submitter().register_probe(&mut p)?;
    for op in [
        opcode::Socket::CODE,
        opcode::Connect::CODE,
        opcode::Send::CODE,
        opcode::Recv::CODE,
        opcode::LinkTimeout::CODE,
        opcode::Close::CODE,
        opcode::OpenAt::CODE,
        opcode::Read::CODE,
    ] {
        if !p.is_supported(op) {
            return Err(io::Error::other("mandatory DNS ring opcode unavailable"));
        }
    }
    Ok(r)
}
fn nameservers(r: &mut IoUring) -> io::Result<Vec<SocketAddr>> {
    let path = c"/etc/resolv.conf";
    let fd = operation(
        r,
        opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path.as_ptr())
            .flags(libc::O_RDONLY | libc::O_CLOEXEC)
            .build(),
    )?;
    let mut bytes = vec![0u8; 16384];
    let read = operation(
        r,
        opcode::Read::new(types::Fd(fd), bytes.as_mut_ptr(), bytes.len() as u32).build(),
    );
    let closed = operation(r, opcode::Close::new(types::Fd(fd)).build());
    let n = read? as usize;
    closed?;
    if n == bytes.len() {
        return Err(io::Error::other("resolver configuration exceeds bound"));
    }
    let text = std::str::from_utf8(&bytes[..n]).map_err(io::Error::other)?;
    let mut servers = Vec::new();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() == Some("nameserver") {
            if let Some(ip) = fields.next().and_then(|v| v.parse::<IpAddr>().ok()) {
                let address = SocketAddr::new(ip, 53);
                if !servers.contains(&address) && servers.len() < 3 {
                    servers.push(address);
                }
            }
        }
    }
    if servers.is_empty() {
        return Err(io::Error::other("no system DNS server configured"));
    }
    Ok(servers)
}
impl Resolver {
    pub(crate) fn start() -> io::Result<Arc<Self>> {
        let (sender, receiver) = mpsc::sync_channel::<Job>(64);
        let receiver = Arc::new(Mutex::new(receiver));
        // Initialize every mandatory ring before acknowledging startup. The threads
        // perform file/socket payload I/O only through their own rings.
        let mut ready = Vec::new();
        for index in 0..4 {
            let receiver = receiver.clone();
            let (tx, rx) = mpsc::sync_channel(1);
            ready.push(rx);
            std::thread::Builder::new()
                .name(format!("crawl4rs-dns-{index}"))
                .spawn(move || {
                    let initialized = ring().and_then(|mut r| nameservers(&mut r).map(|s| (r, s)));
                    let (mut ring, servers) = match initialized {
                        Ok(value) => {
                            let _ = tx.send(Ok(()));
                            value
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e));
                            return;
                        }
                    };
                    loop {
                        let job = receiver.lock().unwrap().recv();
                        let Ok(job) = job else {
                            break;
                        };
                        if job.reply.is_closed() {
                            continue;
                        }
                        let result = query(&mut ring, &servers, &job.host);
                        let _ = job.reply.send(result);
                    }
                })?;
        }
        for rx in ready {
            rx.recv_timeout(Duration::from_secs(5))
                .map_err(io::Error::other)??;
        }
        Ok(Arc::new(Self {
            sender,
            slots: Arc::new(Semaphore::new(64)),
        }))
    }
    pub(crate) async fn lookup(&self, host: &str) -> io::Result<(Vec<IpAddr>, u32)> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| io::Error::other("DNS admission full"))?;
        let (reply, rx) = oneshot::channel();
        self.sender
            .try_send(Job {
                host: host.into(),
                reply,
                _permit: permit,
            })
            .map_err(|_| io::Error::other("DNS queue unavailable"))?;
        rx.await.map_err(io::Error::other)?
    }
}
fn socket(r: &mut IoUring, address: SocketAddr, tcp: bool, deadline: Instant) -> io::Result<i32> {
    let family = if address.is_ipv4() {
        libc::AF_INET
    } else {
        libc::AF_INET6
    };
    let fd = operation(
        r,
        opcode::Socket::new(
            family,
            (if tcp {
                libc::SOCK_STREAM
            } else {
                libc::SOCK_DGRAM
            }) | libc::SOCK_CLOEXEC,
            0,
        )
        .build(),
    )?;
    let addr = SockAddr::from(address);
    if let Err(e) = remaining(deadline).and_then(|left| {
        timed(
            r,
            opcode::Connect::new(types::Fd(fd), addr.as_ptr().cast(), addr.len()).build(),
            left,
        )
    }) {
        operation(r, opcode::Close::new(types::Fd(fd)).build())?;
        return Err(e);
    }
    Ok(fd)
}
fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "DNS deadline"))
}
fn send(r: &mut IoUring, fd: i32, bytes: &[u8], deadline: Instant) -> io::Result<()> {
    let mut offset = 0;
    while offset < bytes.len() {
        let n = timed(
            r,
            opcode::Send::new(
                types::Fd(fd),
                bytes[offset..].as_ptr(),
                (bytes.len() - offset) as u32,
            )
            .flags(libc::MSG_NOSIGNAL)
            .build(),
            remaining(deadline)?,
        )?;
        if n == 0 {
            return Err(io::Error::other("short DNS send"));
        }
        offset += n;
    }
    Ok(())
}
fn exact(r: &mut IoUring, fd: i32, bytes: &mut [u8], deadline: Instant) -> io::Result<()> {
    let mut offset = 0;
    while offset < bytes.len() {
        let n = timed(
            r,
            opcode::Recv::new(
                types::Fd(fd),
                bytes[offset..].as_mut_ptr(),
                (bytes.len() - offset) as u32,
            )
            .build(),
            remaining(deadline)?,
        )?;
        if n == 0 {
            return Err(io::Error::other("short DNS receive"));
        }
        offset += n;
    }
    Ok(())
}
fn tcp(r: &mut IoUring, ns: SocketAddr, packet: &[u8], deadline: Instant) -> io::Result<Vec<u8>> {
    let fd = socket(r, ns, true, deadline)?;
    let result = (|| {
        let mut wire = (packet.len() as u16).to_be_bytes().to_vec();
        wire.extend_from_slice(packet);
        send(r, fd, &wire, deadline)?;
        let mut length = [0u8; 2];
        exact(r, fd, &mut length, deadline)?;
        let mut bytes = vec![0u8; u16::from_be_bytes(length) as usize];
        exact(r, fd, &mut bytes, deadline)?;
        Ok(bytes)
    })();
    operation(r, opcode::Close::new(types::Fd(fd)).build())?;
    result
}
fn query(r: &mut IoUring, servers: &[SocketAddr], host: &str) -> io::Result<(Vec<IpAddr>, u32)> {
    let deadline = Instant::now() + Duration::from_millis(1500);
    for (index, ns) in servers.iter().enumerate() {
        if remaining(deadline).is_err() {
            break;
        }
        // Share the fixed total budget across the remaining configured servers.
        // A single system stub must retain the whole cold-lookup budget.
        let attempt =
            (Instant::now() + remaining(deadline)? / (servers.len() - index) as u32).min(deadline);
        let fd = match socket(r, *ns, false, attempt) {
            Ok(fd) => fd,
            Err(_) => continue,
        };
        let result = (|| {
            let id = crate::dns::rand_id();
            let packets = [
                crate::dns::message(id, host, 1),
                crate::dns::message(id ^ 0xff, host, 28),
            ];
            let mut seen = [false; 2];
            let mut addresses = Vec::new();
            let mut ttl = 60;
            for packet in &packets {
                send(
                    r,
                    fd,
                    packet
                        .as_ref()
                        .ok_or_else(|| io::Error::other("invalid DNS name"))?,
                    attempt,
                )?;
            }
            for _ in 0..8 {
                let mut bytes = vec![0u8; 4096];
                let n = timed(
                    r,
                    opcode::Recv::new(types::Fd(fd), bytes.as_mut_ptr(), bytes.len() as u32)
                        .build(),
                    remaining(attempt)?,
                )?;
                bytes.truncate(n);
                if n < 12 {
                    continue;
                }
                let received = u16::from_be_bytes([bytes[0], bytes[1]]);
                let index = if received == id {
                    0
                } else if received == id ^ 0xff {
                    1
                } else {
                    continue;
                };
                if seen[index] {
                    continue;
                }
                let packet = packets[index].as_ref().unwrap();
                if bytes[2] & 2 != 0 {
                    bytes = tcp(r, *ns, packet, attempt)?;
                }
                if bytes.len() < packet.len() || bytes[12..packet.len()] != packet[12..] {
                    continue;
                }
                if let Some((ips, seconds)) = crate::dns::answers_with_ttl(&bytes, &[received]) {
                    for ip in ips {
                        if !addresses.contains(&ip) {
                            addresses.push(ip);
                        }
                    }
                    if addresses.len() > 16 {
                        return Err(io::Error::other("DNS address bound exceeded"));
                    }
                    ttl = ttl.min(seconds);
                    seen[index] = true;
                    if seen.iter().all(|v| *v) {
                        return Ok((addresses, ttl));
                    }
                }
            }
            Err(io::Error::other("incomplete DNS response"))
        })();
        operation(r, opcode::Close::new(types::Fd(fd)).build())?;
        if result.is_ok() {
            return result;
        }
    }
    Err(io::Error::other("system DNS resolution failed"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, UdpSocket};
    #[test]
    fn ring_dns_collects_both_families_and_respects_ttl() {
        fixture_lookup(Duration::ZERO);
    }
    #[test]
    fn single_resolver_receives_the_full_cold_lookup_budget() {
        fixture_lookup(Duration::from_millis(650));
    }
    fn fixture_lookup(delay: Duration) {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            std::thread::sleep(delay);
            for _ in 0..2 {
                let mut bytes = [0u8; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                let kind = u16::from_be_bytes([bytes[n - 4], bytes[n - 3]]);
                let mut reply = bytes[..n].to_vec();
                reply[2] = 0x81;
                reply[3] = 0x80;
                reply[7] = 1;
                reply.extend_from_slice(&[0xc0, 0x0c]);
                reply.extend_from_slice(&kind.to_be_bytes());
                reply.extend_from_slice(&1u16.to_be_bytes());
                reply.extend_from_slice(&5u32.to_be_bytes());
                let ip = if kind == 1 {
                    vec![93, 184, 216, 34]
                } else {
                    vec![0x20, 1, 0x48, 0x60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
                };
                reply.extend_from_slice(&(ip.len() as u16).to_be_bytes());
                reply.extend_from_slice(&ip);
                server.send_to(&reply, peer).unwrap();
            }
        });
        let (addresses, ttl) = std::thread::Builder::new()
            .name("crawl4rs-dns-t".into())
            .spawn(move || query(&mut ring().unwrap(), &[address], "fixture.test").unwrap())
            .unwrap()
            .join()
            .unwrap();
        fixture.join().unwrap();
        assert_eq!(addresses.len(), 2);
        assert_eq!(ttl, 5);
        assert!(addresses.contains(&IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))));
    }
    #[test]
    fn timeout_drains_the_ring_and_allows_a_later_operation() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut r = ring().unwrap();
        assert!(query(&mut r, &[server.local_addr().unwrap()], "timeout.test").is_err());
        assert!(!nameservers(&mut r).unwrap().is_empty());
    }
}
