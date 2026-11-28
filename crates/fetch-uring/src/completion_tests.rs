use super::*;

#[test]
fn shard_wake_coalesces_notifications_until_the_ring_consumes_them() {
    let wake = ShardWake::new().unwrap();
    let mut ring = IoUring::new(8).unwrap();
    let mut count = 0u64;
    for burst in [64, 3] {
        for _ in 0..burst {
            wake.notify().unwrap();
        }
        let read =
            opcode::Read::new(types::Fd(wake.fd.as_raw_fd()), (&raw mut count).cast(), 8).build();
        push_sq(&mut ring, &read).unwrap();
        ring.submit_and_wait(1).unwrap();
        assert_eq!(ring.completion().next().unwrap().result(), 8);
        assert_eq!(count, 1);
        wake.consumed();
    }
}

#[tokio::test]
async fn compressed_h2_completion_is_bounded_after_leaving_the_shard() {
    let limit = crawl4rs_core::MAX_BODY_BYTES;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut encoder, &vec![b'x'; limit + 4096]).unwrap();
    let response = RingPage {
        decode: true,
        page: FetchedPage {
            headers: vec![("content-encoding".into(), "gzip".into())],
            body: encoder.finish().unwrap(),
            ..FetchedPage::default()
        },
    };
    let page = response
        .into_page(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert!(page.truncated);
    assert_eq!(page.body.len(), limit);
    assert!(page.body.iter().all(|&byte| byte == b'x'));
}

fn completed_fixture() -> (Shard, std::os::unix::net::UnixStream) {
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
        provided: false,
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
    let (socket, peer) = std::os::unix::net::UnixStream::pair().unwrap();
    use std::os::fd::IntoRawFd;
    let fd = socket.into_raw_fd();
    let mut http = Http1::new(false);
    http.push(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    shard.conns.push(Some(Box::new(Conn {
        body_prefix: None,
        identity_body_limit: None,
        generation: 1,
        fd,
        alt_fd: -1,
        alt_ud: 0,
        host_key: "test".into(),
        url: Url::parse("https://example.com/").unwrap(),
        ua: String::new(),
        method: "GET".into(),
        body: Vec::new(),
        proxy_auth: String::new(),
        extra: Vec::new(),
        prefetch: false,
        deadline: Instant::now() + Duration::from_secs(10),
        reply: None,
        tls: None,
        ktls: false,
        h2: None,
        http,
        phase: Phase::Body,
        out_buf: Vec::new(),
        out_off: 0,
        proxy_buf: Vec::new(),
        recv_buf: vec![0; 16],
        private_recv: false,
        send_on: false,
        recv_on: true,
        inflight: 1,
        last_ud: pack(0, 1, OP_SEND),
        recv_ud: pack(0, 1, OP_RECV_MULTI),
        proxy_left: false,
        sock_addr: None,
        alt_addr: None,
        second: None,
        started: Instant::now(),
        pool_on_idle: false,
        h2c: false,
        credited: 0,
        h2_queue: Vec::new(),
        h2_live: Vec::new(),
        held: Vec::new(),
        pending_app: Vec::new(),
        dial_key: String::new(),
        peer: None,
        tfo: false,
        tfo_retried: false,
        saw_eof: false,
        finish_after_flush: false,
        plain_send: false,
    })));
    (shard, peer)
}

#[test]
fn cancel_ack_does_not_retire_a_live_receive_or_pool_its_fd() {
    let (mut shard, _peer) = completed_fixture();
    complete(&mut shard, 0);
    handle_cqe(&mut shard, pack(0, 1, OP_CANCEL), 0, 0);
    assert!(shard.conns[0].is_some(), "receive still owns the socket");
    assert!(
        shard.pool.is_empty(),
        "cancel acknowledgment is not the terminal receive CQE"
    );
    handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ECANCELED, 0);
    assert!(shard.conns[0].is_none());
    for item in shard.pool.values().flatten() {
        unsafe {
            libc::close(item.fd);
        }
    }
}

#[test]
fn discarded_late_bytes_make_a_completed_socket_non_reusable() {
    let (mut shard, _peer) = completed_fixture();
    complete(&mut shard, 0);
    handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), 3, 1 << 1);
    handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ECANCELED, 0);
    handle_cqe(&mut shard, pack(0, 1, OP_CANCEL), 0, 0);
    assert!(shard.conns[0].is_none());
    assert!(
        shard.pool.is_empty(),
        "lost TLS records must not enter the reuse pool"
    );
}

#[test]
fn terminal_receive_before_cancel_ack_still_waits_for_both() {
    let (mut shard, _peer) = completed_fixture();
    complete(&mut shard, 0);
    handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ECANCELED, 0);
    assert!(shard.conns[0].is_some());
    assert!(shard.pool.is_empty());
    handle_cqe(&mut shard, pack(0, 1, OP_CANCEL), 0, 0);
    assert!(shard.conns[0].is_none());
    for item in shard.pool.values().flatten() {
        unsafe {
            libc::close(item.fd);
        }
    }
}

#[test]
fn multiplexed_failure_keeps_io_retry_class_and_drains_before_reply() {
    for kind in [io::ErrorKind::ConnectionReset, io::ErrorKind::InvalidData] {
        let (mut shard, _peer) = completed_fixture();
        let (sender, mut receive) = oneshot::channel();
        let admission = Arc::new(Semaphore::new(1));
        let reply = Reply {
            sender,
            _permit: admission.clone().try_acquire_owned().unwrap(),
        };
        shard.conns[0].as_mut().unwrap().h2_live.push(H2Live {
            id: 1,
            url: Url::parse("https://example.com/").unwrap(),
            reply,
            body_prefix: None,
        });
        fail(&mut shard, 0, io::Error::new(kind, "transport failure"));
        assert_eq!(admission.available_permits(), 0);
        assert!(
            receive.try_recv().is_err(),
            "live receive still owns buffers"
        );
        handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ECANCELED, 0);
        handle_cqe(&mut shard, pack(0, 1, OP_CANCEL), 0, 0);
        let error = receive.try_recv().unwrap().unwrap_err();
        assert_eq!(admission.available_permits(), 1);
        assert!(matches!(error, CrawlError::Io(ref err) if err.kind() == kind));
        assert_eq!(
            error.retry_class(),
            if kind == io::ErrorKind::ConnectionReset {
                crawl4rs_core::RetryClass::Transient
            } else {
                crawl4rs_core::RetryClass::Terminal
            }
        );
    }
}

#[test]
fn a_pending_send_without_a_live_receive_delays_pooling() {
    let (mut shard, _peer) = completed_fixture();
    let conn = shard.conns[0].as_mut().unwrap();
    conn.recv_on = false;
    conn.recv_ud = 0;
    conn.send_on = true;
    complete(&mut shard, 0);
    assert!(shard.conns[0].is_some());
    assert!(shard.pool.is_empty());
    handle_cqe(&mut shard, pack(0, 1, OP_SEND), 1, 0);
    assert!(shard.conns[0].is_none());
    for item in shard.pool.values().flatten() {
        unsafe {
            libc::close(item.fd);
        }
    }
}

#[cfg(test)]
mod address_fallback {
    use super::*;
    #[tokio::test]
    async fn immediate_connect_failure_uses_second_address() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let reachable = listener.local_addr().unwrap();
        // Only 127.0.0.1 is bound on this port. Force a primary connect CQE
        // with ECONNREFUSED before the staggered second dial can start.
        let refused = SocketAddr::new([127, 0, 0, 2].into(), reachable.port());
        let req = FetchRequest {
            url: format!("http://{reachable}/"),
            timeout: Duration::from_secs(3),
            ..Default::default()
        };
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut buf = [0; 1024];
            socket.read(&mut buf).unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .unwrap();
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine
            .roundtrip(
                &req,
                Url::parse(&req.url).unwrap(),
                vec![refused, reachable],
            )
            .await
            .unwrap();
        assert_eq!(page.body, b"ok");
        server.join().unwrap();
    }

    #[test]
    fn public_dial_pairs_use_distinct_families_and_completion_ids() {
        let addresses = ["[2001:db8::1]:443", "[2001:db8::2]:443", "192.0.2.1:443"]
            .map(|address| address.parse().unwrap());
        assert_eq!(race_addrs(&addresses), [addresses[2], addresses[0]]);
        assert_ne!(pack(9, 1, OP_CONNECT), pack(9, 1, OP_CONNECT_ALT));
    }
}

#[test]
fn exhausted_receive_group_continues_on_the_same_socket() {
    let (mut shard, mut peer) = completed_fixture();
    shard.provided = true;
    handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ENOBUFS, 0);
    std::io::Write::write_all(&mut peer, b"data").unwrap();
    shard.ring.submit_and_wait(1).unwrap();
    let entry = shard.ring.completion().next().unwrap();
    assert_eq!(entry.user_data(), pack(0, 1, OP_RECV));
    assert_eq!(entry.result(), 4);
    let conn = shard.conns[0].as_mut().unwrap();
    assert_eq!(&conn.recv_buf[..4], b"data");
    assert_eq!(conn.inflight, 1);
    unsafe { libc::close(conn.fd) };
    conn.fd = -1;
}

#[test]
fn goaway_releases_an_expired_unsent_job_while_accepted_stream_drains() {
    let (mut shard, _peer) = completed_fixture();
    let conn = shard.conns[0].as_mut().unwrap();
    let mut h2 = H2Machine::new();
    h2.request_bytes(&conn.url, "ua", &[], None);
    conn.h2 = Some(h2);
    let (reply, mut rx) = oneshot::channel();
    conn.h2_queue.push(Job {
        body_prefix: None,
        identity_body_limit: None,
        url: conn.url.clone(),
        addrs: vec![],
        ua: String::new(),
        headers: vec![],
        method: "GET".into(),
        body: vec![],
        proxy: None,
        proxy_addr: None,
        prefetch: false,
        h2c: false,
        deadline: Instant::now(),
        reply: Reply {
            sender: reply,
            _permit: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
        },
        coalesce: true,
    });
    conn.credited = 2;
    shard.host_inflight.insert(conn.host_key.clone(), 2);
    settle_h2(
        &mut shard,
        0,
        &[0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0],
    );
    assert!(
        rx.try_recv()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("deadline exceeded")
    );
    let conn = shard.conns[0].as_mut().unwrap();
    assert!(conn.h2_queue.is_empty());
    assert!(conn.h2.as_ref().unwrap().busy());
    assert_eq!(conn.credited, 1);
    assert_eq!(shard.host_inflight[&conn.host_key], 1);
    unsafe { libc::close(conn.fd) };
    conn.fd = -1;
}
