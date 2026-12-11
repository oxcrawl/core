//! Bounded process-lifetime DNS ring workers. Jobs own buffers through all CQEs.
use crate::ingress::{operation, timed};
use crawl4rs_async::sync::{Semaphore, oneshot};
use io_uring::{IoUring, Probe, opcode, types};
use socket2::SockAddr;
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};

struct Job {
    host: String,
    deadline: Instant,
    reply: oneshot::Sender<io::Result<(Vec<IpAddr>, u32)>>,
    _permit: crawl4rs_async::sync::OwnedSemaphorePermit,
}
pub(crate) struct Resolver {
    sender: mpsc::SyncSender<Job>,
    slots: Arc<Semaphore>,
}
fn ring() -> io::Result<IoUring> {
    let r = IoUring::builder().setup_no_sqarray().build(16)?;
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
        if fields.next() == Some("nameserver")
            && let Some(ip) = fields.next().and_then(|v| v.parse::<IpAddr>().ok())
        {
            let address = SocketAddr::new(ip, 53);
            if !servers.contains(&address) && servers.len() < 3 {
                servers.push(address);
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
                        let result = query_until(&mut ring, &servers, &job.host, job.deadline);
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
    pub(crate) async fn lookup(
        &self,
        host: &str,
        deadline: Instant,
    ) -> io::Result<(Vec<IpAddr>, u32)> {
        remaining(deadline)?;
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| io::Error::other("DNS admission full"))?;
        let (reply, rx) = oneshot::channel();
        self.sender
            .try_send(Job {
                host: host.into(),
                deadline,
                reply,
                _permit: permit,
            })
            .map_err(|_| io::Error::other("DNS queue unavailable"))?;
        // The job retains its admission permit and any kernel-visible buffers
        // after the caller stops waiting. A queued job with no reader is skipped.
        crawl4rs_async::timeout_at(deadline, rx)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "DNS deadline"))?
            .map_err(io::Error::other)?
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
fn query_until(
    r: &mut IoUring,
    servers: &[SocketAddr],
    host: &str,
    deadline: Instant,
) -> io::Result<(Vec<IpAddr>, u32)> {
    let mut last_error = io::Error::new(
        io::ErrorKind::TimedOut,
        "DNS job expired before resolver admission",
    );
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
            Err(error) => {
                last_error = error;
                continue;
            }
        };
        let result = (|| {
            let id = crate::dns::rand_id()?;
            let packets = [
                crate::dns::message(id, host, 1),
                crate::dns::message(id ^ 0xff, host, 28),
            ];
            let mut seen = [false; 2];
            let mut retransmissions = 0;
            let mut retry_at =
                Some(Instant::now() + (remaining(attempt)? / 2).min(Duration::from_millis(750)));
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
            // timed drains both CQEs, so the next receive can reuse this buffer.
            let mut datagram = [0u8; 4096];
            for _ in 0..8 {
                let receive_deadline = retry_at.unwrap_or(attempt);
                let received_bytes = remaining(receive_deadline).and_then(|wait| {
                    timed(
                        r,
                        opcode::Recv::new(
                            types::Fd(fd),
                            datagram.as_mut_ptr(),
                            datagram.len() as u32,
                        )
                        .build(),
                        wait,
                    )
                });
                let n = match received_bytes {
                    Ok(n) => n,
                    Err(error)
                        if retry_at.is_some()
                            && (error.kind() == io::ErrorKind::TimedOut
                                || error.raw_os_error() == Some(libc::ECANCELED))
                            && remaining(attempt).is_ok() =>
                    {
                        // A completed family is evidence that this server is
                        // responding. Give just the missing family one more
                        // retry within the same resolver allocation.
                        retransmissions += 1;
                        retry_at = if retransmissions == 1 && seen.contains(&true) {
                            Some(
                                Instant::now()
                                    + (remaining(attempt)? / 2).min(Duration::from_secs(1)),
                            )
                        } else {
                            None
                        };
                        for (index, packet) in packets.iter().enumerate() {
                            if !seen[index] {
                                send(r, fd, packet.as_ref().unwrap(), attempt)?;
                            }
                        }
                        continue;
                    }
                    Err(error) => {
                        // The linked timeout cancels the receive SQE. Expose a
                        // resolver timeout while retaining the kernel cause.
                        let kind = if error.raw_os_error() == Some(libc::ECANCELED) {
                            io::ErrorKind::TimedOut
                        } else {
                            error.kind()
                        };
                        return Err(io::Error::new(
                            kind,
                            format!(
                                "DNS receive failed (A_received={}, AAAA_received={}, retransmissions={}): {error}",
                                seen[0], seen[1], retransmissions
                            ),
                        ));
                    }
                };
                if n < 12 {
                    continue;
                }
                let mut bytes = &datagram[..n];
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
                let tcp_bytes;
                if bytes[2] & 2 != 0 {
                    tcp_bytes = tcp(r, *ns, packet, attempt)?;
                    bytes = &tcp_bytes;
                }
                if bytes.len() < packet.len()
                    || bytes[..2] != packet[..2]
                    || bytes[2] & 0x80 == 0
                    || bytes[12..packet.len()] != packet[12..]
                {
                    continue;
                }
                let rcode = bytes[3] & 0x0f;
                // SERVFAIL is temporary. Leave this family incomplete so the
                // existing retry window backs off and retransmits it once.
                if rcode == 2 && retransmissions == 0 {
                    continue;
                }
                if rcode != 0 {
                    return Err(io::Error::new(
                        if rcode == 3 {
                            io::ErrorKind::NotFound
                        } else if rcode == 2 {
                            io::ErrorKind::WouldBlock
                        } else {
                            io::ErrorKind::Other
                        },
                        format!(
                            "DNS resolver returned rcode={rcode} for {}",
                            if index == 0 { "A" } else { "AAAA" }
                        ),
                    ));
                }
                if let Some((ips, seconds)) = crate::dns::answers_with_ttl(bytes, &[received]) {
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
        match result {
            Ok(answer) => return Ok(answer),
            Err(error) => {
                last_error = io::Error::new(
                    error.kind(),
                    format!("system resolver {}: {error}", index + 1),
                )
            }
        }
    }
    Err(last_error)
}

#[cfg(test)]
fn query(r: &mut IoUring, servers: &[SocketAddr], host: &str) -> io::Result<(Vec<IpAddr>, u32)> {
    query_until(r, servers, host, Instant::now() + crate::dns::LOOKUP_BUDGET)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, UdpSocket};

    #[tokio::test]
    async fn queued_lookup_expires_without_releasing_worker_admission() {
        let (sender, queued) = mpsc::sync_channel(1);
        let slots = Arc::new(Semaphore::new(1));
        let resolver = Resolver {
            sender,
            slots: slots.clone(),
        };

        let deadline = Instant::now() + Duration::from_millis(50);
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            resolver.lookup("queued.test", deadline),
        )
        .await
        .expect("caller stopped waiting before worker admission")
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(slots.available_permits(), 0);

        let job = queued.try_recv().unwrap();
        assert!(job.reply.is_closed());
        assert_eq!(job.deadline, deadline);
        drop(job);
        assert_eq!(slots.available_permits(), 1);

        let error = resolver.lookup("expired.test", deadline).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(matches!(queued.try_recv(), Err(mpsc::TryRecvError::Empty)));
    }

    #[test]
    fn ring_dns_collects_both_families_and_respects_ttl() {
        fixture_lookup(Duration::ZERO);
    }
    #[test]
    fn delayed_a_reply_can_complete_after_fast_aaaa_reply() {
        fixture_lookup(Duration::from_millis(1800));
    }
    fn fixture_lookup(delay: Duration) {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut pending_a = None;
            for _ in 0..2 {
                let mut bytes = [0u8; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                let reply = response(&bytes[..n]);
                if bytes[n - 3] == 1 {
                    pending_a = Some((reply, peer));
                } else {
                    server.send_to(&reply, peer).unwrap();
                }
            }
            let (reply, peer) = pending_a.unwrap();
            std::thread::sleep(delay);
            server.send_to(&reply, peer).unwrap();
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

    fn response(packet: &[u8]) -> Vec<u8> {
        let kind = u16::from_be_bytes([packet[packet.len() - 4], packet[packet.len() - 3]]);
        let mut reply = packet.to_vec();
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
        reply
    }

    #[test]
    fn dropped_family_is_retried_once_without_resending_the_completed_family() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut kinds = Vec::new();
            for _ in 0..3 {
                let mut bytes = [0; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                let kind = u16::from_be_bytes([bytes[n - 4], bytes[n - 3]]);
                kinds.push(kind);
                if kind == 28 && kinds.iter().filter(|&&k| k == 28).count() == 1 {
                    continue;
                }
                server.send_to(&response(&bytes[..n]), peer).unwrap();
            }
            kinds
        });
        let (addresses, ttl) = std::thread::Builder::new()
            .name("crawl4rs-dns-lo".into())
            .spawn(move || query(&mut ring().unwrap(), &[address], "loss.test").unwrap())
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(addresses.len(), 2);
        assert_eq!(ttl, 5);
        assert_eq!(fixture.join().unwrap(), [1, 28, 28]);
    }

    #[test]
    fn missing_family_can_recover_after_two_lost_replies() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut kinds = Vec::new();
            for _ in 0..4 {
                let mut bytes = [0; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                let kind = u16::from_be_bytes([bytes[n - 4], bytes[n - 3]]);
                kinds.push(kind);
                if kind == 1 || kinds.iter().filter(|&&kind| kind == 28).count() == 3 {
                    server.send_to(&response(&bytes[..n]), peer).unwrap();
                }
            }
            kinds
        });
        let (addresses, _) = query(&mut ring().unwrap(), &[address], "second-loss.test").unwrap();
        assert_eq!(addresses.len(), 2);
        assert_eq!(fixture.join().unwrap(), [1, 28, 28, 28]);
    }

    #[test]
    fn partial_answer_never_succeeds_when_other_family_is_missing() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            for _ in 0..4 {
                let mut bytes = [0; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                if bytes[n - 3] == 1 {
                    server.send_to(&response(&bytes[..n]), peer).unwrap();
                }
            }
        });
        let error = query(&mut ring().unwrap(), &[address], "partial.test").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(
            error
                .to_string()
                .contains("A_received=true, AAAA_received=false"),
            "{error}"
        );
        fixture.join().unwrap();
    }

    #[test]
    fn servfail_uses_the_same_bounded_missing_family_retry() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut kinds = Vec::new();
            for _ in 0..3 {
                let mut bytes = [0; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                let kind = u16::from_be_bytes([bytes[n - 4], bytes[n - 3]]);
                kinds.push(kind);
                let reply = if kind == 1 && kinds.iter().filter(|&&k| k == 1).count() == 1 {
                    bytes[2] = 0x81;
                    bytes[3] = 0x82;
                    bytes[..n].to_vec()
                } else {
                    response(&bytes[..n])
                };
                server.send_to(&reply, peer).unwrap();
            }
            kinds
        });
        let (answers, _) = std::thread::Builder::new()
            .name("crawl4rs-dns-sf".into())
            .spawn(move || query(&mut ring().unwrap(), &[address], "servfail.test").unwrap())
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(answers.len(), 2);
        assert_eq!(fixture.join().unwrap(), [1, 28, 1]);
    }

    #[test]
    fn persistent_servfail_stops_after_one_retry_per_family() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut kinds = Vec::new();
            for _ in 0..4 {
                let mut bytes = [0; 512];
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                kinds.push(u16::from_be_bytes([bytes[n - 4], bytes[n - 3]]));
                bytes[2] = 0x81;
                bytes[3] = 0x82;
                server.send_to(&bytes[..n], peer).unwrap();
            }
            kinds
        });
        let error = std::thread::Builder::new()
            .name("crawl4rs-dns-sf".into())
            .spawn(move || query(&mut ring().unwrap(), &[address], "persistent.test").unwrap_err())
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(error.to_string().contains("rcode=2"));
        assert_eq!(fixture.join().unwrap(), [1, 28, 1, 28]);
    }

    #[test]
    fn negative_response_is_reported_and_expired_jobs_send_nothing() {
        let server = UdpSocket::bind("127.0.0.1:0").unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let address = server.local_addr().unwrap();
        let fixture = std::thread::spawn(move || {
            let mut bytes = [0; 512];
            // The client submits both families before reading. Keep the port
            // open for the second send so ICMP cannot race the NXDOMAIN reply.
            for _ in 0..2 {
                let (n, peer) = server.recv_from(&mut bytes).unwrap();
                bytes[2] = 0x81;
                bytes[3] = 0x83;
                server.send_to(&bytes[..n], peer).unwrap();
            }
        });
        let mut ring = ring().unwrap();
        let error = query(&mut ring, &[address], "missing.test").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(error.to_string().contains("rcode=3"));
        fixture.join().unwrap();
        let idle = UdpSocket::bind("127.0.0.1:0").unwrap();
        idle.set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();
        let error = query_until(
            &mut ring,
            &[idle.local_addr().unwrap()],
            "expired.test",
            Instant::now() - Duration::from_secs(1),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(idle.recv_from(&mut [0; 512]).is_err());
    }
}
