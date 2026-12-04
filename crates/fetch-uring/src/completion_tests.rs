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
        .into_page(tokio::time::Instant::now() + Duration::from_secs(5), true)
        .await
        .unwrap();
    assert!(page.truncated);
    assert_eq!(page.body.len(), limit);
    assert!(page.body.iter().all(|&byte| byte == b'x'));
}

#[tokio::test]
async fn invalid_gzip_h2_completion_keeps_http_failure_status_and_rejects_corrupt_success() {
    use crawl4rs_core::RetryClass;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut encoder, b"Complete article text before compression").unwrap();
    let mut compressed = encoder.finish().unwrap();
    compressed.truncate(compressed.len() - 4);
    let response = |status| RingPage {
        decode: true,
        page: FetchedPage {
            status,
            headers: vec![("content-encoding".into(), "gzip".into())],
            body: compressed.clone(),
            ..FetchedPage::default()
        },
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    for (replayable, retry_class) in [(true, RetryClass::Transient), (false, RetryClass::Terminal)]
    {
        let error = response(200)
            .into_page(deadline, replayable)
            .await
            .unwrap_err();
        assert_eq!(error.failure_code(), FailureCode::HttpProtocol);
        assert_eq!(error.retry_class(), retry_class);
    }
    let refused = response(403).into_page(deadline, true).await.unwrap();
    assert_eq!(refused.status, 403);
    assert!(refused.body.is_empty() && refused.truncated);
}

#[tokio::test]
async fn h2_stream_at_wire_cap_cannot_return_compressed_bytes_as_page_content() {
    let (mut shard, _peer) = completed_fixture();
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(&mut encoder, b"Visible document text").unwrap();
    let compressed = encoder.finish().unwrap();
    for (body, expected) in [
        (compressed.clone(), b"Visible document text".as_slice()),
        (compressed[..5].to_vec(), &[][..]),
    ] {
        let (sender, _receiver) = oneshot::channel();
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let conn = shard.conns[0].as_mut().unwrap();
        conn.h2_live.push(H2Live {
            body_prefix: None,
            id: 1,
            url: conn.url.clone(),
            deadline: Instant::now() + Duration::from_secs(5),
            reply: Reply {
                sender,
                _permit: permit,
                timing: None,
            },
        });
        let held = take_h2_reply(
            &mut shard,
            0,
            crate::h2::FinishedStream {
                id: 1,
                status: 200,
                headers: vec![("content-encoding".into(), "gzip".into())],
                body,
                error: None,
                retryable: false,
                truncated: true,
                decode: true,
            },
        )
        .unwrap();
        let page = held
            .result
            .unwrap()
            .into_page(tokio::time::Instant::now() + Duration::from_secs(5), true)
            .await
            .unwrap();
        assert!(page.truncated);
        assert_eq!(page.body, expected);
    }
    // The fixture has an outstanding mock recv reference.
    let fd = shard.conns[0].take().unwrap().fd;
    // SAFETY: The removed fixture slot owned this descriptor.
    unsafe { libc::close(fd) };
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
        pending_signature: None,
        pre_signature_plain: Vec::new(),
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
        send_ud: pack(0, 1, OP_SEND),
        recv_ud: pack(0, 1, OP_RECV_MULTI),
        proxy_left: false,
        sock_addr: None,
        alt_addr: None,
        remaining_addrs: VecDeque::new(),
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
fn parked_connection_cannot_emit_http_until_signature_is_delivered() {
    let (mut shard, _peer) = completed_fixture();
    let conn = shard.conns[0].as_mut().unwrap();
    let (release, wait) = oneshot::channel();
    conn.pending_signature = Some(wait);
    conn.deadline = Instant::now() + Duration::from_secs(1);
    begin_request(conn).unwrap();
    assert!(conn.phase == Phase::AwaitSignature);
    assert!(conn.out_buf.is_empty());
    assert!(conn.pending_app.is_empty());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let expires = now + 60;
    release
        .send(vec![
            (
                "signature-input".into(),
                format!("crawl=();created={now};expires={expires};keyid=fixture"),
            ),
            ("signature".into(), "crawl=:fixture:".into()),
        ])
        .unwrap();
    begin_request(conn).unwrap();
    assert!(conn.phase == Phase::Body);
    assert!(!conn.out_buf.is_empty());
}

#[test]
fn cancelled_gate_cannot_emit_http() {
    let (mut shard, _peer) = completed_fixture();
    let conn = shard.conns[0].as_mut().unwrap();
    let (release, wait) = oneshot::channel();
    conn.pending_signature = Some(wait);
    conn.deadline = Instant::now() + Duration::from_secs(1);
    drop(release);
    assert!(begin_request(conn).is_err());
    assert!(conn.out_buf.is_empty());
    assert!(conn.pending_app.is_empty());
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
        // SAFETY: The fixture pool owns each descriptor and will not use it again.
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
        // SAFETY: The fixture pool owns each descriptor and will not use it again.
        unsafe {
            libc::close(item.fd);
        }
    }
}

#[test]
fn failed_connection_cancels_both_pending_dials() {
    use std::os::fd::IntoRawFd;

    let (mut shard, primary_peer) = completed_fixture();
    let (alternate, alternate_peer) = std::os::unix::net::UnixStream::pair().unwrap();
    let alternate = alternate.into_raw_fd();
    let conn = shard.conns[0].as_mut().unwrap();
    conn.phase = Phase::Connect;
    conn.alt_fd = alternate;
    let primary = pack(0, 1, OP_CONNECT);
    conn.alt_ud = pack(0, 1, OP_CONNECT_ALT);
    conn.recv_on = false;
    let pending = [(conn.fd, primary), (conn.alt_fd, conn.alt_ud)];
    assert_pending_operations_cancel(
        shard,
        pending,
        [primary_peer, alternate_peer],
        FailureCode::Connect,
    );
}

#[test]
fn transport_failure_cancels_outstanding_send_and_receive() {
    let (mut shard, peer) = completed_fixture();
    let conn = shard.conns[0].as_mut().unwrap();
    conn.send_on = true;
    let pending = [(conn.fd, conn.send_ud), (conn.fd, conn.recv_ud)];
    assert_pending_operations_cancel(shard, pending, [peer], FailureCode::TransientFetch);
}

fn assert_pending_operations_cancel<const N: usize>(
    mut shard: Shard,
    pending: [(RawFd, u64); 2],
    peers: [std::os::unix::net::UnixStream; N],
    code: FailureCode,
) {
    let conn = shard.conns[0].as_mut().unwrap();
    conn.inflight = 2;
    let admission = Arc::new(Semaphore::new(1));
    let (sender, mut receiver) = oneshot::channel();
    conn.reply = Some(Reply {
        sender,
        _permit: admission.clone().try_acquire_owned().unwrap(),
        timing: None,
    });
    // Idle socket pairs give us two deterministic, cancellable ring operations.
    // Their user data exercises the production deadline and CQE ownership path.
    for (fd, user_data) in pending {
        let entry = opcode::PollAdd::new(types::Fd(fd), libc::POLLIN as u32)
            .build()
            .user_data(user_data);
        push_sq(&mut shard.ring, &entry).unwrap();
    }
    shard.ring.submit().unwrap();
    fail(
        &mut shard,
        0,
        io::Error::new(io::ErrorKind::TimedOut, "page timed out"),
    );
    assert_eq!(admission.available_permits(), 0);
    shard.ring.submit().unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    while shard.conns[0].is_some() && Instant::now() < until {
        let completions: Vec<_> = shard.ring.completion().collect();
        for cqe in completions {
            handle_cqe(&mut shard, cqe.user_data(), cqe.result(), cqe.flags());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let retired = shard.conns[0].is_none();
    if !retired {
        drop(peers);
        let mut conn = shard.conns[0].take().unwrap();
        // Close only after dropping the test ring and releasing its operations.
        drop(shard);
        // SAFETY: The detached fixture connection owns both descriptors.
        unsafe {
            libc::close(conn.fd);
            if conn.alt_fd >= 0 {
                libc::close(conn.alt_fd);
            }
        }
        conn.held.clear();
    }
    assert!(retired, "both pending operations must retire promptly");
    assert_eq!(admission.available_permits(), 1);
    assert_eq!(
        receiver
            .try_recv()
            .unwrap()
            .result
            .unwrap_err()
            .failure_code(),
        code
    );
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
            timing: None,
        };
        shard.conns[0].as_mut().unwrap().h2_live.push(H2Live {
            id: 1,
            url: Url::parse("https://example.com/").unwrap(),
            deadline: Instant::now() + Duration::from_secs(2),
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
        let error = receive.try_recv().unwrap().result.unwrap_err();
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
fn expired_or_canceled_h2_stream_does_not_close_its_connection() {
    for canceled in [false, true] {
        let (mut shard, _peer) = completed_fixture();
        let now = Instant::now();
        let later = now + Duration::from_secs(10);
        let limit = Arc::new(Semaphore::new(2));
        let conn = shard.conns[0].as_mut().unwrap();
        conn.deadline = now;
        conn.send_on = true;
        let mut receivers = Vec::new();
        for deadline in [if canceled { later } else { now }, later] {
            let (sender, receiver) = oneshot::channel();
            open_h2_stream(
                conn,
                conn.url.clone(),
                "test".into(),
                Vec::new(),
                Some((
                    Reply {
                        sender,
                        _permit: limit.clone().try_acquire_owned().unwrap(),
                        timing: None,
                    },
                    deadline,
                )),
                None,
                None,
                false,
            )
            .unwrap();
            receivers.push(receiver);
        }
        conn.pending_app.clear(); // The two request HEADERS have already been sent.
        conn.credited = 2;
        shard.host_inflight.insert(conn.host_key.clone(), 2);
        let mut healthy = receivers.pop().unwrap();
        let mut expired = receivers.pop();
        if canceled {
            drop(expired.take());
        }

        reap_timeouts(&mut shard);
        if let Some(mut expired) = expired {
            let error = expired.try_recv().unwrap().result.unwrap_err();
            assert_eq!(error.failure_code(), FailureCode::Deadline);
        }
        assert_eq!(limit.available_permits(), 1);
        let conn = shard.conns[0].as_mut().unwrap();
        assert!(conn.phase == Phase::Body);
        assert_eq!(
            conn.h2_live
                .iter()
                .map(|stream| stream.id)
                .collect::<Vec<_>>(),
            [3]
        );
        assert_eq!(
            conn.pending_app,
            crate::h2::frame(3, 0, 1, &8u32.to_be_bytes())
        );
        assert_eq!(shard.host_inflight[&conn.host_key], 1);
        conn.pending_app.clear(); // The reset has now been sent as well.
        conn.send_on = false;

        let mut frames = crate::h2::frame(1, 4, 1, &[0x88]);
        frames.extend(crate::h2::frame(0, 1, 1, b"late"));
        frames.extend(crate::h2::frame(1, 4, 3, &[0x88]));
        frames.extend(crate::h2::frame(0, 1, 3, b"sibling"));
        settle_h2(&mut shard, 0, &frames);
        assert!(
            healthy.try_recv().is_err(),
            "the kernel still owns receive memory"
        );
        handle_cqe(&mut shard, pack(0, 1, OP_RECV_MULTI), -libc::ECANCELED, 0);
        handle_cqe(&mut shard, pack(0, 1, OP_CANCEL), 0, 0);
        assert_eq!(
            healthy.try_recv().unwrap().result.unwrap().0.page.body,
            b"sibling"
        );
        assert_eq!(limit.available_permits(), 2);
        for item in shard.pool.values().flatten() {
            // SAFETY: The fixture pool owns each descriptor and will not use it again.
            unsafe { libc::close(item.fd) };
        }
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
        // SAFETY: The fixture pool owns each descriptor and will not use it again.
        unsafe {
            libc::close(item.fd);
        }
    }
}

#[cfg(test)]
mod address_fallback {
    use super::*;

    #[tokio::test]
    async fn redirect_hops_share_one_transport_deadline() {
        use crawl4rs_core::{OriginLimiter, SharedOriginBudget, request_signing::SigningLease};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Default)]
        struct Budget(std::sync::Mutex<Vec<tokio::time::Instant>>);
        #[async_trait]
        impl OriginLimiter for Budget {
            async fn acquire(
                &self,
                _: &str,
                _: Duration,
                _: Option<SigningLease>,
            ) -> Result<(), CrawlError> {
                unreachable!("transport uses deadline-aware admission")
            }
            async fn acquire_until(
                &self,
                _: &str,
                _: Duration,
                _: Option<SigningLease>,
                deadline: tokio::time::Instant,
            ) -> Result<(), CrawlError> {
                self.0.lock().unwrap().push(deadline);
                Ok(())
            }
            async fn defer(
                &self,
                _: &str,
                _: Duration,
                _: Option<SigningLease>,
            ) -> Result<(), CrawlError> {
                Ok(())
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fixture = tokio::spawn(async move {
            for response in [
                &b"HTTP/1.1 302 Found\r\nConnection: close\r\nContent-Length: 0\r\nLocation: /next\r\n\r\n"[..],
                &b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok"[..],
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") && head.len() < 4096 {
                    head.push(stream.read_u8().await.unwrap());
                }
                stream.write_all(response).await.unwrap();
            }
        });
        let budget = Arc::new(Budget::default());
        let request = FetchRequest {
            url: format!("http://{addr}/start"),
            timeout: Duration::from_secs(3),
            follow_redirects: true,
            origin_budget: Some(SharedOriginBudget {
                limiter: budget.clone(),
                min_spacing: Duration::ZERO,
                lease: None,
            }),
            ..Default::default()
        };
        let engine = UringEngine::start(1, false).await.unwrap();
        let page = engine.fetch(request).await.unwrap();
        assert!(page.final_url.ends_with("/next"));
        fixture.await.unwrap();
        let deadlines = budget.0.lock().unwrap();
        assert_eq!(deadlines.len(), 2);
        assert_eq!(deadlines[0], deadlines[1]);
    }

    #[tokio::test]
    async fn a_third_vetted_endpoint_can_recover_one_http_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.3:0").await.unwrap();
        let live = listener.local_addr().unwrap();
        let addrs = race_addrs(&[
            SocketAddr::from(([127, 0, 0, 1], live.port())),
            SocketAddr::from(([127, 0, 0, 2], live.port())),
            live,
        ]);
        let fixture = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") && head.len() < 4096 {
                head.push(stream.read_u8().await.unwrap());
            }
            assert!(head.starts_with(b"GET /article HTTP/1.1\r\n"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });
        let url = Url::parse(&format!("http://fixture.test:{}/article", live.port())).unwrap();
        let req = FetchRequest {
            url: url.to_string(),
            timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let engine = UringEngine::start(1, false).await.unwrap();
        let page = engine
            .roundtrip(&req, url, addrs, tokio::time::Instant::now() + req.timeout)
            .await
            .unwrap();
        assert_eq!(page.body, b"ok");
        fixture.await.unwrap();
    }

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
            assert!(socket.read(&mut buf).unwrap() > 0);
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
                tokio::time::Instant::now() + req.timeout,
            )
            .await
            .unwrap();
        assert_eq!(page.body, b"ok");
        server.join().unwrap();
    }

    #[test]
    fn dial_candidates_prioritize_distinct_families_and_cap_unique_addresses() {
        let addresses = [
            "[2001:db8::1]:443",
            "[2001:db8::2]:443",
            "192.0.2.1:443",
            "[2001:db8::1]:443",
            "192.0.2.2:443",
            "192.0.2.3:443",
        ]
        .map(|address| address.parse().unwrap());
        assert_eq!(
            race_addrs(&addresses),
            [addresses[2], addresses[0], addresses[1], addresses[4]]
        );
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
    // SAFETY: The fixture slot owns this descriptor and clears it immediately.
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
        pending_signature: None,
        allow_large_pdf: false,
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
            timing: None,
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
            .result
            .unwrap_err()
            .to_string()
            .contains("deadline exceeded")
    );
    let conn = shard.conns[0].as_mut().unwrap();
    assert!(conn.h2_queue.is_empty());
    assert!(conn.h2.as_ref().unwrap().busy());
    assert_eq!(conn.credited, 1);
    assert_eq!(shard.host_inflight[&conn.host_key], 1);
    // SAFETY: The fixture slot owns this descriptor and clears it immediately.
    unsafe { libc::close(conn.fd) };
    conn.fd = -1;
}
