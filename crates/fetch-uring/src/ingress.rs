//! Small bounded HTTP/1 ingress for the isolated signing broker, behind an internal TLS ALB.
//! A ring thread owns every SQE buffer until both the operation and timeout CQEs arrive.
use crawl4rs_async::sync::mpsc as async_mpsc;
use io_uring::{IoUring, Probe, opcode, squeue, types};
use socket2::SockAddr;
use std::{
    io,
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const MAX_WIRE: usize = 24576;
const MAX_HEADERS: usize = 8192;
const MAX_BODY: usize = 16384;
const CONNECTIONS: usize = 8;

pub struct RingHttpRequest {
    pub wire: Vec<u8>,
    pub reply: mpsc::SyncSender<Vec<u8>>,
}

pub struct RingHttpIngress {
    pub requests: async_mpsc::Receiver<RingHttpRequest>,
    stop: Arc<AtomicBool>,
    workers: Vec<thread::JoinHandle<()>>,
}

pub(crate) fn create_ring(entries: u32, extra: &[u8]) -> io::Result<IoUring> {
    let ring = IoUring::builder().setup_no_sqarray().build(entries)?;
    let mut probe = Probe::new();
    ring.submitter().register_probe(&mut probe)?;
    let required = [
        opcode::Socket::CODE,
        opcode::Bind::CODE,
        opcode::Listen::CODE,
        opcode::Accept::CODE,
        opcode::Recv::CODE,
        opcode::Send::CODE,
        opcode::LinkTimeout::CODE,
        opcode::Close::CODE,
    ];
    for &code in required.iter().chain(extra) {
        if !probe.is_supported(code) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("HTTP ingress requires io_uring opcode {code}"),
            ));
        }
    }
    Ok(ring)
}

// A submit/wait failure other than EINTR cannot safely unwind borrowed SQE buffers.
// Fail the process rather than release memory the kernel may still access.
fn complete(ring: &mut IoUring, entries: &[squeue::Entry]) -> i32 {
    for entry in entries {
        // SAFETY: Callers keep the SQE data alive until complete drains each
        // target and linked timeout CQE below.
        if unsafe { ring.submission().push(entry) }.is_err() {
            std::process::abort();
        }
    }
    let mut remaining = entries.len();
    let mut result = -libc::EIO;
    while remaining > 0 {
        // Both the operation and its linked timeout must complete before
        // returning, so wait for the full batch in one enter when possible.
        match ring.submit_and_wait(remaining) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => std::process::abort(),
        }
        for cqe in ring.completion() {
            if cqe.user_data() == 1 {
                result = cqe.result();
            }
            remaining -= 1;
        }
    }
    result
}

pub(crate) fn operation(ring: &mut IoUring, entry: squeue::Entry) -> io::Result<i32> {
    let result = complete(ring, &[entry.user_data(1)]);
    if result < 0 {
        Err(io::Error::from_raw_os_error(-result))
    } else {
        Ok(result)
    }
}

pub(crate) fn timed(
    ring: &mut IoUring,
    entry: squeue::Entry,
    duration: Duration,
) -> io::Result<usize> {
    let timeout = types::Timespec::from(duration.max(Duration::from_millis(1)));
    let result = complete(
        ring,
        &[
            entry.flags(squeue::Flags::IO_LINK).user_data(1),
            opcode::LinkTimeout::new(&timeout).build().user_data(2),
        ],
    );
    if result < 0 {
        Err(io::Error::from_raw_os_error(-result))
    } else {
        Ok(result as usize)
    }
}

/// Return the exact request length. Reject ambiguous framing before accepting payloads.
fn framed_length(wire: &[u8], credentials: bool) -> io::Result<Option<usize>> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid signer HTTP framing");
    let Some(end) = wire.windows(4).position(|w| w == b"\r\n\r\n") else {
        return if wire.len() >= MAX_HEADERS {
            Err(invalid())
        } else {
            Ok(None)
        };
    };
    if end + 4 > MAX_HEADERS {
        return Err(invalid());
    }
    let head = std::str::from_utf8(&wire[..end]).map_err(|_| invalid())?;
    let mut lines = head.split("\r\n");
    let first = lines.next().ok_or_else(invalid)?;
    let mut length = None;
    let mut host = false;
    let mut count = 0;
    for line in lines {
        count += 1;
        let (name, value) = line.split_once(':').ok_or_else(invalid)?;
        if count > 32
            || name.is_empty()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || value.bytes().any(|b| b < 32 && b != b'\t' || b == 127)
        {
            return Err(invalid());
        }
        if name.eq_ignore_ascii_case("transfer-encoding") || name.eq_ignore_ascii_case("expect") {
            return Err(invalid());
        }
        if name.eq_ignore_ascii_case("host") {
            if host || value.trim().is_empty() {
                return Err(invalid());
            }
            host = true;
        }
        if name.eq_ignore_ascii_case("content-length") {
            let value = value.trim();
            if length.is_some() || value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            length = Some(value.parse::<usize>().map_err(|_| invalid())?);
        }
    }
    if !host {
        return Err(invalid());
    }
    let length = match length {
        Some(length) => length,
        None if first == "GET /health HTTP/1.1" => 0,
        None if credentials && first == "GET /credentials HTTP/1.1" => 0,
        None => return Err(invalid()),
    };
    if length > MAX_BODY {
        return Err(invalid());
    }
    Ok(Some(end + 4 + length))
}

fn read_request(ring: &mut IoUring, fd: i32, credentials: bool) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut wire = Vec::with_capacity(MAX_WIRE);
    let mut buffer = [0u8; 4096];
    loop {
        let left = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "signer request timeout"))?;
        let n = timed(
            ring,
            opcode::Recv::new(types::Fd(fd), buffer.as_mut_ptr(), buffer.len() as u32).build(),
            left,
        )?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "signer request incomplete",
            ));
        }
        if wire.len() + n > MAX_WIRE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "signer request too large",
            ));
        }
        wire.extend_from_slice(&buffer[..n]);
        if let Some(length) = framed_length(&wire, credentials)? {
            if wire.len() > length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "signer pipelining forbidden",
                ));
            }
            if wire.len() == length {
                return Ok(wire);
            }
        }
    }
}

fn worker(
    mut ring: IoUring,
    listener: Arc<OwnedFd>,
    stop: Arc<AtomicBool>,
    tx: async_mpsc::Sender<RingHttpRequest>,
    credentials: bool,
) {
    while !stop.load(Ordering::Acquire) {
        let Ok(fd) = timed(
            &mut ring,
            opcode::Accept::new(
                types::Fd(listener.as_raw_fd()),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
            .flags(libc::SOCK_CLOEXEC)
            .build(),
            Duration::from_millis(250),
        ) else {
            continue;
        };
        let fd = fd as i32;
        if let Ok(wire) = read_request(&mut ring, fd, credentials) {
            let (reply, receive) = mpsc::sync_channel(1);
            if tx.try_send(RingHttpRequest { wire, reply }).is_ok()
                && let Ok(response) = receive.recv_timeout(Duration::from_secs(10))
            {
                let deadline = Instant::now() + Duration::from_secs(2);
                let mut offset = 0;
                while offset < response.len() {
                    let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    match timed(
                        &mut ring,
                        opcode::Send::new(
                            types::Fd(fd),
                            response[offset..].as_ptr(),
                            (response.len() - offset) as u32,
                        )
                        .flags(libc::MSG_NOSIGNAL)
                        .build(),
                        left,
                    ) {
                        Ok(0) | Err(_) => break,
                        Ok(sent) => offset += sent,
                    }
                }
            }
        }
        // No receive/send/timeout CQEs are outstanding here.
        if operation(&mut ring, opcode::Close::new(types::Fd(fd)).build()).is_err() {
            std::process::abort();
        }
    }
}

pub(crate) fn open_listener(
    ring: &mut IoUring,
    address: SocketAddr,
    backlog: i32,
) -> io::Result<OwnedFd> {
    let fd = operation(
        ring,
        opcode::Socket::new(
            if address.is_ipv4() {
                libc::AF_INET
            } else {
                libc::AF_INET6
            },
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
            0,
        )
        .build(),
    )?;
    // SAFETY: The successful Socket CQE transferred a new descriptor to us.
    let listener = unsafe { OwnedFd::from_raw_fd(fd) };
    // Socket configuration only: payloads, bind/listen and completions stay on
    // the ring. Both listener generations need this for bounded hot replacement.
    socket2::SockRef::from(&listener).set_reuse_address(true)?;
    let address = SockAddr::from(address);
    operation(
        ring,
        opcode::Bind::new(types::Fd(fd), address.as_ptr().cast(), address.len()).build(),
    )?;
    operation(ring, opcode::Listen::new(types::Fd(fd), backlog).build())?;
    Ok(listener)
}

/// Ask the kernel for an ephemeral loopback port, then release it for a child process.
pub fn ephemeral_loopback_port() -> io::Result<u16> {
    let mut ring = create_ring(16, &[])?;
    let address = SocketAddr::from(([127, 0, 0, 1], 0));
    let listener = open_listener(&mut ring, address, 1)?;
    socket2::SockRef::from(&listener)
        .local_addr()?
        .as_socket()
        .map(|address| address.port())
        .ok_or_else(|| io::Error::other("loopback listener is not an IP socket"))
}

impl RingHttpIngress {
    /// Creates all rings and probes capabilities before listening. No backend fallback.
    pub fn start(address: SocketAddr) -> io::Result<Self> {
        Self::start_at(address, false)
    }

    /// Container credential clients send GET without Content-Length.
    pub fn start_credentials(address: SocketAddr) -> io::Result<Self> {
        if !address.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "credential listener must be loopback",
            ));
        }
        Self::start_at(address, true)
    }

    fn start_at(address: SocketAddr, credentials: bool) -> io::Result<Self> {
        let mut rings = (0..CONNECTIONS)
            .map(|_| create_ring(16, &[]))
            .collect::<io::Result<Vec<_>>>()?;
        let listener = Arc::new(open_listener(&mut rings[0], address, CONNECTIONS as i32)?);
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, requests) = async_mpsc::channel(CONNECTIONS);
        let mut workers = Vec::new();
        for ring in rings {
            let (listener, worker_stop, tx) = (listener.clone(), stop.clone(), tx.clone());
            match thread::Builder::new()
                .name("signer-ring".into())
                .spawn(move || worker(ring, listener, worker_stop, tx, credentials))
            {
                Ok(handle) => workers.push(handle),
                Err(error) => {
                    // Drop closes the channel; already-started threads see stop.
                    // Preserve ownership in the started threads until their CQEs complete.
                    stop.store(true, Ordering::Release);
                    return Err(error);
                }
            }
        }
        Ok(Self {
            requests,
            stop,
            workers,
        })
    }
    pub async fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.requests.close();
        for handle in self.workers.drain(..) {
            while !handle.is_finished() {
                crawl4rs_async::sleep(Duration::from_millis(10)).await;
            }
            let _ = handle.join(); // Already finished; no runtime thread waits for I/O.
        }
    }
}

impl Drop for RingHttpIngress {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_ambiguous_or_unbounded_framing() {
        let good = b"POST /v1/sign HTTP/1.1\r\nHost: signer\r\nContent-Length: 2\r\n\r\n{}";
        assert_eq!(framed_length(good, false).unwrap(), Some(good.len()));
        for head in [
            "Host: s\r\nContent-Length: 0\r\ncontent-length: 0",
            "Host: s\r\nTransfer-Encoding: chunked\r\nContent-Length: 0",
            "Host: s\r\nContent-Length: 16385",
            "Host: s\r\nContent-Length: +1",
            "Host: s\r\nExpect: 100-continue\r\nContent-Length: 0",
            "Host: s\r\nHost: x\r\nContent-Length: 0",
            "Content-Length: 0",
        ] {
            assert!(
                framed_length(
                    format!("POST /v1/sign HTTP/1.1\r\n{head}\r\n\r\n").as_bytes(),
                    false
                )
                .is_err()
            );
        }
        assert!(framed_length(&vec![b'a'; MAX_HEADERS], false).is_err());
        assert!(framed_length(b"GET /health HTTP/1.1\r\nHost: s\r\n\r\n", false).is_ok());
    }
    #[tokio::test]
    async fn listener_restarts_immediately_after_server_active_close() {
        use std::io::{Read, Write};
        let reservation = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        drop(reservation);
        for _ in 0..2 {
            let mut ingress = RingHttpIngress::start(address)
                .expect("listener must bind without TIME_WAIT delay");
            let client = thread::spawn(move || {
                let mut socket = std::net::TcpStream::connect(address).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                socket
                    .write_all(b"GET /health HTTP/1.1\r\nHost: fixture\r\n\r\n")
                    .unwrap();
                let mut bytes = Vec::new();
                socket.read_to_end(&mut bytes).unwrap();
                assert!(bytes.ends_with(b"ok"));
            });
            let request = tokio::time::timeout(Duration::from_secs(3), ingress.requests.recv())
                .await
                .unwrap()
                .unwrap();
            request
                .reply
                .try_send(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".to_vec(),
                )
                .unwrap();
            while !client.is_finished() {
                crawl4rs_async::sleep(Duration::from_millis(5)).await;
            }
            client.join().unwrap();
            ingress.shutdown().await;
        }
    }
    #[tokio::test]
    async fn ring_ingress_drains_timeouts_disconnects_and_shutdown() {
        use std::io::{Read, Write};
        let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reserve.local_addr().unwrap();
        drop(reserve);
        let mut ingress =
            RingHttpIngress::start(address).expect("mandatory ingress ring capabilities");
        // Fixture sockets are deliberately ordinary sockets, outside production code.
        let client = thread::spawn(move || {
            let mut slow = std::net::TcpStream::connect(address).unwrap();
            slow.write_all(b"POST /v1/sign HTTP/1.1\r\nHost: fixture\r\n")
                .unwrap();
            let mut abandoned = std::net::TcpStream::connect(address).unwrap();
            abandoned
                .write_all(b"POST /v1/sign HTTP/1.1\r\nHost: fixture\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            drop(abandoned);
            let mut socket = std::net::TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .write_all(b"GET /health HTTP/1.1\r\nHost: fixture\r\n\r\n")
                .unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            assert!(response.ends_with("ok"));
            slow.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
            let mut response = [0; 1];
            assert_eq!(slow.read(&mut response).unwrap_or(0), 0);
        });
        for _ in 0..2 {
            let request = tokio::time::timeout(Duration::from_secs(5), ingress.requests.recv())
                .await
                .unwrap()
                .unwrap();
            let _ = request.reply.try_send(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".to_vec(),
            );
        }
        while !client.is_finished() {
            crawl4rs_async::sleep(Duration::from_millis(10)).await;
        }
        client.join().unwrap();
        tokio::time::timeout(Duration::from_secs(3), ingress.shutdown())
            .await
            .unwrap();
    }
}
