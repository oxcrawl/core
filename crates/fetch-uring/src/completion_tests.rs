use super::*;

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
