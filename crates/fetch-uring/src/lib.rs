//! Linux io_uring fetch engine.
//!
//! Public entry point is [`UringEngine`], which implements the core [`Fetcher`](oxcrawl_core::Fetcher)
//! trait. Inside each shard, connections are completion-driven state machines.

mod capabilities;
pub use capabilities::{RingCapabilities, ring_available};
mod dns;
mod dns_ring;
mod engine;
mod h2;

mod browser_startup;
mod http1;
pub use browser_startup::{
    BrowserStderr, browser_devtools_advertisement, create_browser_profile, create_directory,
    find_chromium_on_path, probe_browser_startup,
};
mod ingress;
mod ingress_stream;
mod ktls;
mod local_objects;
mod ring_file;
pub use ingress::{RingHttpIngress, RingHttpRequest, ephemeral_loopback_port};
pub use ingress_stream::{RingStreamConnection, RingStreamIngress, STREAM_INGRESS_CONNECTIONS};
pub use local_objects::RingLocalObjects;
pub use ring_file::read_credential_token;

pub use engine::{DnsCache, EngineLoad, UringEngine, default_tls_config};
pub use ktls::probe as ktls_probe;

mod pdf_gate;
pub(crate) use pdf_gate::permits_large_pdf;

mod limits;
pub(crate) use limits::MAX_INFORMATIONAL_RESPONSES;

#[cfg(test)]
mod tests {
    use super::*;
    use oxcrawl_core::{FetchRequest, Fetcher};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    fn serve(body: &'static [u8], chunked: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for _ in 0..64 {
                let Ok((mut sock, _)) = listener.accept() else {
                    break;
                };
                sock.set_read_timeout(Some(Duration::from_secs(2))).ok();
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf);
                if chunked {
                    let msg = format!(
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(msg.as_bytes());
                    let _ = sock.write_all(body);
                    let _ = sock.write_all(b"\r\n0\r\n\r\n");
                } else {
                    let msg = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(msg.as_bytes());
                    let _ = sock.write_all(body);
                }
            }
        });
        port
    }

    fn req(url: String) -> FetchRequest {
        FetchRequest {
            url,
            timeout: Duration::from_secs(3),
            user_agent: "oxcrawl-test".into(),
            ..FetchRequest::default()
        }
    }

    #[tokio::test]
    async fn identity_budget_closes_http1_before_the_publisher_sends_its_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut request = req(format!("http://{}/", listener.local_addr().unwrap()));
        request.identity_body_limit = Some(4);
        request
            .headers
            .push(("accept-encoding".into(), "identity".into()));
        let server = std::thread::spawn(move || {
            use std::io::{BufRead, BufReader};

            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut socket = BufReader::new(socket);
            let mut headers = String::new();
            loop {
                let mut line = String::new();
                assert_ne!(socket.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                headers.push_str(&line.to_ascii_lowercase());
            }
            assert!(headers.contains("accept-encoding: identity\r\n"));
            assert_eq!(headers.matches("accept-encoding:").count(), 1);
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
                .unwrap();
            assert_eq!(socket.read_line(&mut String::new()).unwrap(), 0);
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine.fetch(request).await.unwrap();
        assert!(page.truncated && page.body.is_empty());
        server.join().unwrap();
    }

    #[tokio::test]
    async fn approved_chunked_json_is_rejected_on_eof_before_final_crlf() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut request = req(format!("http://{}/", listener.local_addr().unwrap()));
        request.identity_body_limit = Some(4);
        let server = thread::spawn(move || {
            use std::io::{BufRead, BufReader};

            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut socket = BufReader::new(socket);
            loop {
                let mut line = String::new();
                assert_ne!(socket.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
            }
            socket.get_mut()
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\n{}\r\n0\r\n",
                )
                .unwrap();
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let response = engine.fetch(request).await;
        server.join().unwrap();
        assert!(matches!(
            response,
            Err(oxcrawl_core::CrawlError::Io(err))
                if err.kind() == std::io::ErrorKind::UnexpectedEof
        ));
    }

    #[tokio::test]
    async fn transport_rechecks_policy_before_connecting() {
        use oxcrawl_core::{CrawlError, NetworkLease, NetworkPolicy, SharedNetworkPolicy};

        struct Expired;

        #[async_trait::async_trait]
        impl NetworkPolicy for Expired {
            async fn before(&self, _: &str) -> Result<NetworkLease, CrawlError> {
                unreachable!("initial policy is checked by the caller")
            }

            fn before_submit(&self, _: &str) -> Result<(), CrawlError> {
                Err(CrawlError::PolicyDenied(
                    "source approval has expired".into(),
                ))
            }

            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut request = req(format!("http://{}/", listener.local_addr().unwrap()));
        request.network_policy = Some(SharedNetworkPolicy(std::sync::Arc::new(Expired)));
        let engine = UringEngine::spawn(1, false).unwrap();
        assert!(matches!(
            engine.fetch(request).await,
            Err(CrawlError::PolicyDenied(_))
        ));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn approval_expiring_in_the_origin_budget_wait_never_connects() {
        use oxcrawl_core::{
            CrawlError, OriginLimiter, SharedOriginBudget, request_signing::SigningLease,
        };
        use std::sync::Arc;

        struct Budget;
        #[async_trait::async_trait]
        impl OriginLimiter for Budget {
            async fn acquire(
                &self,
                _: &str,
                _: Duration,
                _: Option<SigningLease>,
            ) -> Result<(), CrawlError> {
                tokio::time::sleep(Duration::from_secs(2)).await;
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
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut request = req(format!(
            "http://{}/robots.txt",
            listener.local_addr().unwrap()
        ));
        request.approval_expires_at = Some(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                + 1,
        );
        request.origin_budget = Some(SharedOriginBudget {
            limiter: Arc::new(Budget),
            lease: None,
            min_spacing: Duration::ZERO,
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        assert!(matches!(
            engine.fetch(request).await,
            Err(CrawlError::PolicyDenied(_))
        ));
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn http1_content_length() {
        let port = serve(b"<html><a href=\"/next\">n</a></html>", false);
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine
            .fetch(req(format!("http://127.0.0.1:{port}/")))
            .await
            .unwrap();
        assert_eq!(page.status, 200);
        assert!(page.body.windows(6).any(|w| w == b"<html>"));
    }

    #[tokio::test]
    async fn early_hints_preserve_the_final_document_over_both_protocols() {
        let engine = UringEngine::spawn(1, false).unwrap();
        for h2 in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut request = req(format!("http://{}/", listener.local_addr().unwrap()));
            request.http2_prior_knowledge = h2;
            let fixture = thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut request_bytes = [0u8; 2048];
                assert!(socket.read(&mut request_bytes).unwrap() > 0);
                if h2 {
                    use crate::h2::frame;

                    let mut encoder = hpack::Encoder::new();
                    let hint = encoder.encode([
                        (b":status".as_slice(), b"103".as_slice()),
                        (b"link".as_slice(), b"</style.css>; rel=preload".as_slice()),
                    ]);
                    let head = encoder.encode([
                        (b":status".as_slice(), b"200".as_slice()),
                        (b"content-type".as_slice(), b"text/html".as_slice()),
                    ]);
                    let mut response = frame(0x4, 0, 0, &[]);
                    response.extend(frame(0x1, 0x4, 1, &hint));
                    response.extend(frame(0x1, 0x4, 1, &head));
                    response.extend(frame(0x0, 0x1, 1, b"<p>Final article.</p>"));
                    socket.write_all(&response).unwrap();
                    // Allow the client to send its SETTINGS acknowledgment.
                    let _ = socket.read(&mut request_bytes);
                } else {
                    socket
                        .write_all(
                            b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n\
                              HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 21\r\n\
                              Connection: close\r\n\r\n<p>Final article.</p>",
                        )
                        .unwrap();
                }
            });
            let page = engine.fetch(request).await.unwrap();
            assert_eq!(page.status, 200);
            assert_eq!(page.body, b"<p>Final article.</p>");
            assert!(
                page.headers
                    .iter()
                    .any(|(name, value)| { name == "content-type" && value == "text/html" })
            );
            assert!(!page.headers.iter().any(|(name, _)| name == "link"));
            assert!(!page.truncated);
            fixture.join().unwrap();
        }
    }

    #[tokio::test]
    async fn gzip_integrity_failure_is_reported_and_only_get_can_retry() {
        fn compress(text: &[u8]) -> Vec<u8> {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(text).unwrap();
            encoder.finish().unwrap()
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = format!("http://{}/", listener.local_addr().unwrap());
        let fixture = std::thread::spawn(move || {
            let mut content = compress(b"complete first member ");
            content.extend(compress(b"and second member"));
            for (complete, content_length) in [(false, true), (false, false), (true, true)] {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut request = [0u8; 4096];
                assert!(socket.read(&mut request).unwrap() > 0);
                let body = if complete {
                    &content[..]
                } else {
                    &content[..content.len() - 4]
                };
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nConnection: close\r\n"
                )
                .unwrap();
                if content_length {
                    write!(socket, "Content-Length: {}\r\n", body.len()).unwrap();
                }
                socket.write_all(b"\r\n").unwrap();
                socket.write_all(body).unwrap();
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        for (method, retry_class) in [
            ("GET", oxcrawl_core::RetryClass::Transient),
            ("POST", oxcrawl_core::RetryClass::Terminal),
        ] {
            let mut request = req(target.clone());
            request.method = method.into();
            let error = engine.fetch(request).await.unwrap_err();
            assert_eq!(
                error.failure_code(),
                oxcrawl_core::FailureCode::HttpProtocol
            );
            assert_eq!(error.retry_class(), retry_class);
        }
        let page = engine.fetch(req(target)).await.unwrap();
        assert_eq!(page.body, b"complete first member and second member");
        fixture.join().unwrap();
    }

    #[tokio::test]
    async fn http1_many_keep_alive_or_close() {
        let port = serve(b"<html>many</html>", false);
        let engine = UringEngine::spawn(1, false).unwrap();
        for i in 0..32 {
            let page = engine
                .fetch(req(format!("http://127.0.0.1:{port}/m{i}")))
                .await
                .unwrap_or_else(|err| panic!("request {i}: {err}"));
            assert_eq!(page.status, 200, "request {i}");
            assert!(page.body.windows(4).any(|w| w == b"html"), "request {i}");
        }
    }

    #[tokio::test]
    async fn completed_responses_do_not_exhaust_selected_buffers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            for _ in 0..64 {
                let (mut sock, _) = listener.accept().unwrap();
                sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let _ = sock.read(&mut [0; 2048]);
                // Extra bytes may already have selected kernel buffers when
                // the first CQE completes this non-reusable response.
                let mut response =
                    b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx".to_vec();
                response.extend(vec![b'z'; 128 * 1024]);
                let _ = sock.write_all(&response);
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        for i in 0..64 {
            let page = engine
                .fetch(req(format!("http://127.0.0.1:{port}/{i}")))
                .await
                .unwrap_or_else(|error| panic!("request {i}: {error}"));
            assert_eq!(page.body, b"x");
        }
        server.join().unwrap();
    }

    #[tokio::test]
    async fn rejected_tls_bursts_do_not_poison_later_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            for _ in 0..64 {
                let (mut sock, _) = listener.accept().unwrap();
                sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let _ = sock.read(&mut [0; 2048]);
                let _ = sock.write_all(&vec![b'x'; 256 * 1024]);
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        for i in 0..64 {
            let error = engine
                .fetch(req(format!("https://127.0.0.1:{port}/{i}")))
                .await
                .unwrap_err();
            assert!(
                !error.to_string().contains("No buffer space"),
                "request {i}: {error}"
            );
        }
        server.join().unwrap();
        let healthy = serve(b"healthy", false);
        let page = engine
            .fetch(req(format!("http://127.0.0.1:{healthy}/")))
            .await
            .unwrap();
        assert_eq!(page.body, b"healthy");
    }

    #[tokio::test]
    async fn http1_chunked() {
        let port = serve(b"chunk-body", true);
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine
            .fetch(req(format!("http://127.0.0.1:{port}/c")))
            .await
            .unwrap();
        assert_eq!(page.status, 200);
        assert_eq!(page.body, b"chunk-body");
    }

    fn serve_version(
        status_line: &'static str,
        connection: Option<&'static str>,
    ) -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        let keep = connection != Some("close")
            && (status_line.contains("HTTP/1.1") || connection == Some("keep-alive"));
        thread::spawn(move || {
            for _ in 0..8 {
                let Ok((mut sock, _)) = listener.accept() else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                sock.set_read_timeout(Some(Duration::from_secs(2))).ok();
                loop {
                    let mut buf = [0u8; 2048];
                    let Ok(n) = sock.read(&mut buf) else { break };
                    if n == 0 {
                        break;
                    }
                    let mut msg = format!("{status_line}\r\nContent-Length: 2\r\n");
                    if let Some(connection) = connection {
                        msg.push_str(&format!("Connection: {connection}\r\n"));
                    }
                    msg.push_str("\r\nok");
                    let _ = sock.write_all(msg.as_bytes());
                    if !keep {
                        break;
                    }
                }
            }
        });
        (port, accepts)
    }

    async fn two(
        url_prefix: &str,
    ) -> (
        UringEngine,
        oxcrawl_core::FetchedPage,
        oxcrawl_core::FetchedPage,
    ) {
        let engine = UringEngine::spawn(1, false).unwrap();
        let first = engine.fetch(req(format!("{url_prefix}/a"))).await.unwrap();
        let second = engine.fetch(req(format!("{url_prefix}/b"))).await.unwrap();
        (engine, first, second)
    }

    #[tokio::test]
    async fn http10_without_keep_alive_opens_a_new_connection() {
        let (port, accepts) = serve_version("HTTP/1.0 200 OK", None);
        let (_engine, first, second) = two(&format!("http://127.0.0.1:{port}")).await;
        assert_eq!(first.body, b"ok");
        assert_eq!(second.status, 200);
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn http10_keep_alive_reuses_the_connection() {
        let (port, accepts) = serve_version("HTTP/1.0 200 OK", Some("keep-alive"));
        let (_engine, first, second) = two(&format!("http://127.0.0.1:{port}")).await;
        assert_eq!(first.body, b"ok");
        assert_eq!(second.body, b"ok");
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn http11_without_connection_reuses_the_connection() {
        let (port, accepts) = serve_version("HTTP/1.1 200 OK", None);
        let (_engine, first, second) = two(&format!("http://127.0.0.1:{port}")).await;
        assert_eq!(first.status, 200);
        assert_eq!(second.body, b"ok");
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn http11_close_opens_a_new_connection() {
        let (port, accepts) = serve_version("HTTP/1.1 200 OK", Some("close"));
        let (_engine, first, second) = two(&format!("http://127.0.0.1:{port}")).await;
        assert_eq!(first.body, b"ok");
        assert_eq!(second.body, b"ok");
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn https_post_and_head_preserve_method_body_and_alpn() {
        use http_body_util::BodyExt;
        let (client, server) = local_tls(vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let tls = acceptor.accept(socket).await.unwrap();
                    assert_eq!(
                        tls.get_ref().1.alpn_protocol(),
                        Some(b"http/1.1".as_slice())
                    );
                    let service = hyper::service::service_fn(
                        |request: hyper::Request<hyper::body::Incoming>| async move {
                            let head = request.method() == hyper::Method::HEAD;
                            let body = request.into_body().collect().await.unwrap().to_bytes();
                            if !head {
                                assert_eq!(body.as_ref(), vec![b'x'; 128 * 1024].as_slice());
                            }
                            Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                http_body_util::Full::new(hyper::body::Bytes::from_static(b"ok")),
                            ))
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(tls), service)
                        .await;
                });
            }
        });
        let engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
        let mut post = req(format!("https://127.0.0.1:{port}/post"));
        post.method = "POST".into();
        post.body = vec![b'x'; 128 * 1024];
        assert_eq!(engine.fetch(post).await.unwrap().body, b"ok");
        let mut head = req(format!("https://127.0.0.1:{port}/head"));
        head.method = "HEAD".into();
        let response = engine.fetch(head).await.unwrap();
        assert_eq!(response.status, 200);
        assert!(response.body.is_empty());
        engine.shutdown().await.unwrap();
        task.abort();
    }

    #[test]
    fn default_alpn_offers_h2_and_http11() {
        let config = default_tls_config();
        assert_eq!(
            config.alpn_protocols,
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        );
    }

    fn local_tls(
        server_alpn: Vec<Vec<u8>>,
    ) -> (
        std::sync::Arc<rustls::ClientConfig>,
        std::sync::Arc<rustls::ServerConfig>,
    ) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                std::net::Ipv4Addr::LOCALHOST,
            )));
        let cert = params.self_signed(&key).unwrap();
        let cert_der = cert.der().clone();
        let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()),
        );
        let provider = std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .unwrap();
        server.alpn_protocols = server_alpn;
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der).unwrap();
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        (std::sync::Arc::new(client), std::sync::Arc::new(server))
    }

    fn h2_body(path: &str) -> (Vec<u8>, Option<&'static str>) {
        if path == "/gzip" {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            enc.write_all(b"gzip-body").unwrap();
            (enc.finish().unwrap(), Some("gzip"))
        } else if path == "/big" {
            (vec![b'x'; 100_000], None)
        } else {
            (b"hello-h2".to_vec(), None)
        }
    }

    fn h2_call(
        req: hyper::Request<hyper::body::Incoming>,
    ) -> impl std::future::Future<
        Output = Result<
            hyper::Response<http_body_util::Full<hyper::body::Bytes>>,
            std::convert::Infallible,
        >,
    > {
        let path = req.uri().path().to_string();
        async move {
            let (body, encoding) = h2_body(&path);
            let mut builder = hyper::Response::builder()
                .status(200)
                .header("x-test", "yes");
            if let Some(encoding) = encoding {
                builder = builder.header("content-encoding", encoding);
            }
            let response = builder
                .body(http_body_util::Full::new(hyper::body::Bytes::from(body)))
                .unwrap();
            Ok(response)
        }
    }

    #[tokio::test]
    async fn http2_prior_knowledge_reuses_one_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(sock);
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, hyper::service::service_fn(h2_call))
                    .await;
                });
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let mut first_req = req(format!("http://127.0.0.1:{port}/big"));
        first_req.http2_prior_knowledge = true;
        first_req.timeout = Duration::from_secs(5);
        let first = engine
            .fetch(first_req)
            .await
            .unwrap_or_else(|err| panic!("h2c first: {err}"));
        assert_eq!(first.status, 200);
        assert_eq!(first.body.len(), 100_000);
        assert_eq!(first.header("x-test"), Some("yes"));
        let started = std::time::Instant::now();
        let mut second_req = req(format!("http://127.0.0.1:{port}/gzip"));
        second_req.http2_prior_knowledge = true;
        second_req.timeout = Duration::from_secs(5);
        let second = engine
            .fetch(second_req)
            .await
            .unwrap_or_else(|err| panic!("h2c second: {err}"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "second h2 request took {:?}",
            started.elapsed()
        );
        assert_eq!(second.status, 200);
        assert_eq!(second.body, b"gzip-body");
        assert_eq!(second.header("content-encoding"), Some("gzip"));
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(engine);
    }

    #[tokio::test]
    async fn http2_parallel_requests_open_two_connections() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(sock);
                    let svc = hyper::service::service_fn(
                        move |req: hyper::Request<hyper::body::Incoming>| {
                            let barrier = barrier.clone();
                            let path = req.uri().path().to_string();
                            async move {
                                barrier.wait().await;
                                let body = if path.ends_with("/b") { "two" } else { "one" };
                                let response = hyper::Response::builder()
                                    .status(200)
                                    .body(http_body_util::Full::new(hyper::body::Bytes::from(body)))
                                    .unwrap();
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        },
                    );
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, svc)
                    .await;
                });
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let mut left = req(format!("http://127.0.0.1:{port}/a"));
        let mut right = req(format!("http://127.0.0.1:{port}/b"));
        left.http2_prior_knowledge = true;
        right.http2_prior_knowledge = true;
        left.timeout = Duration::from_secs(4);
        right.timeout = Duration::from_secs(4);
        let (first, second) = tokio::join!(engine.fetch(left), engine.fetch(right));
        let first = first.unwrap_or_else(|err| panic!("h2c stream a: {err}"));
        let second = second.unwrap_or_else(|err| panic!("h2c stream b: {err}"));
        let mut bodies = vec![
            String::from_utf8(first.body).unwrap(),
            String::from_utf8(second.body).unwrap(),
        ];
        bodies.sort();
        assert_eq!(bodies, vec!["one".to_string(), "two".to_string()]);
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 2);
        drop(engine);
    }

    #[tokio::test]
    async fn https_alpn_h2_reuses_one_connection() {
        let (client, server) = local_tls(vec![b"h2".to_vec()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(sock).await else {
                        return;
                    };
                    let io = hyper_util::rt::TokioIo::new(tls);
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(io, hyper::service::service_fn(h2_call))
                    .await;
                });
            }
        });
        let engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
        let mut first_req = req(format!("https://127.0.0.1:{port}/"));
        first_req.timeout = Duration::from_secs(5);
        let first = engine
            .fetch(first_req)
            .await
            .unwrap_or_else(|err| panic!("h2 tls first: {err}"));
        assert_eq!(first.status, 200, "{:?}", first.headers);
        assert_eq!(first.body, b"hello-h2");
        assert_eq!(first.header("x-test"), Some("yes"));
        let started = std::time::Instant::now();
        let mut second_req = req(format!("https://127.0.0.1:{port}/b"));
        second_req.timeout = Duration::from_secs(5);
        let second = engine
            .fetch(second_req)
            .await
            .unwrap_or_else(|err| panic!("h2 tls second: {err}"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "second https h2 request took {:?}",
            started.elapsed()
        );
        assert_eq!(second.body, b"hello-h2");
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(engine);
    }

    #[tokio::test]
    async fn https_parallel_requests_open_two_handshakes() {
        let (client, server) = local_tls(vec![b"h2".to_vec()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let acceptor = acceptor.clone();
                let barrier = barrier.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(sock).await else {
                        return;
                    };
                    let io = hyper_util::rt::TokioIo::new(tls);
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(
                        io,
                        hyper::service::service_fn(
                            move |req: hyper::Request<hyper::body::Incoming>| {
                                let barrier = barrier.clone();
                                let path = req.uri().path().to_string();
                                async move {
                                    barrier.wait().await;
                                    let body = if path.ends_with("/b") { "two" } else { "one" };
                                    let response = hyper::Response::builder()
                                        .status(200)
                                        .body(http_body_util::Full::new(hyper::body::Bytes::from(
                                            body,
                                        )))
                                        .unwrap();
                                    Ok::<_, std::convert::Infallible>(response)
                                }
                            },
                        ),
                    )
                    .await;
                });
            }
        });
        let engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
        let mut left = req(format!("https://127.0.0.1:{port}/a"));
        let mut right = req(format!("https://127.0.0.1:{port}/b"));
        left.timeout = Duration::from_secs(5);
        right.timeout = Duration::from_secs(5);
        let (first, second) = tokio::join!(engine.fetch(left), engine.fetch(right));
        let first = first.unwrap_or_else(|err| panic!("parallel a: {err}"));
        let second = second.unwrap_or_else(|err| panic!("parallel b: {err}"));
        let mut bodies = vec![
            String::from_utf8(first.body).unwrap(),
            String::from_utf8(second.body).unwrap(),
        ];
        bodies.sort();
        assert_eq!(bodies, vec!["one".to_string(), "two".to_string()]);
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 2);
        drop(engine);
    }

    #[tokio::test]
    async fn certificate_rejection_is_a_terminal_typed_transport_error() {
        let (_trusted_client, server) = local_tls(vec![b"http/1.1".to_vec()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        let serving = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let _ = acceptor.accept(socket).await;
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let error = engine
            .fetch(req(format!("https://127.0.0.1:{port}/")))
            .await
            .unwrap_err();
        assert_eq!(error.failure_code(), oxcrawl_core::FailureCode::Tls);
        assert_eq!(error.retry_class(), oxcrawl_core::RetryClass::Terminal);
        serving.await.unwrap();
    }

    #[tokio::test]
    async fn https_http11_only_stays_on_keep_alive() {
        let (client, server) = local_tls(vec![b"http/1.1".to_vec()]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = accepts.clone();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(sock).await else {
                        return;
                    };
                    let io = hyper_util::rt::TokioIo::new(tls);
                    let svc = hyper::service::service_fn(
                        |_req: hyper::Request<hyper::body::Incoming>| async move {
                            let response = hyper::Response::builder()
                                .status(200)
                                .header("x-from", "http1")
                                .body(http_body_util::Full::new(hyper::body::Bytes::from_static(
                                    b"plain-tls",
                                )))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(response)
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        let engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
        let page = engine
            .fetch(req(format!("https://127.0.0.1:{port}/")))
            .await
            .unwrap_or_else(|err| panic!("http1 tls: {err}"));
        assert_eq!(page.status, 200);
        assert_eq!(page.body, b"plain-tls");
        assert_eq!(page.header("x-from"), Some("http1"));
        let again = engine
            .fetch(req(format!("https://127.0.0.1:{port}/b")))
            .await
            .unwrap_or_else(|err| panic!("http1 tls reuse: {err}"));
        assert_eq!(again.body, b"plain-tls");
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(engine);
    }

    #[tokio::test]
    #[ignore = "run with OXCRAWL_STREAMS=2"]
    async fn h2_timeout_preserves_a_live_sibling_on_the_same_socket() {
        use std::sync::Arc;
        use tokio::sync::Notify;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let healthy_seen = Arc::new(Notify::new());
        let slow_seen = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let fixture = tokio::spawn({
            let (healthy_seen, slow_seen, release) =
                (healthy_seen.clone(), slow_seen.clone(), release.clone());
            async move {
                let (socket, _) = listener.accept().await.unwrap();
                // Accept exactly one connection. Both requests must arrive here.
                let _listener = listener;
                hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(socket),
                        hyper::service::service_fn(
                            move |req: hyper::Request<hyper::body::Incoming>| {
                                let (healthy_seen, slow_seen, release) =
                                    (healthy_seen.clone(), slow_seen.clone(), release.clone());
                                async move {
                                    if req.uri().path() == "/slow" {
                                        slow_seen.notify_one();
                                        std::future::pending::<()>().await;
                                    }
                                    healthy_seen.notify_one();
                                    release.notified().await;
                                    Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                        http_body_util::Full::new(hyper::body::Bytes::from_static(
                                            b"healthy sibling",
                                        )),
                                    ))
                                }
                            },
                        ),
                    )
                    .await
            }
        });
        let engine = Arc::new(UringEngine::start(1, false).await.unwrap());
        let request = |path: &str, timeout| FetchRequest {
            url: format!("http://{addr}{path}"),
            timeout,
            http2_prior_knowledge: true,
            ..Default::default()
        };
        let healthy = {
            let engine = engine.clone();
            let req = request("/healthy", Duration::from_secs(3));
            tokio::spawn(async move { engine.fetch(req).await })
        };
        tokio::time::timeout(Duration::from_secs(1), healthy_seen.notified())
            .await
            .unwrap();
        let slow = {
            let engine = engine.clone();
            let req = request("/slow", Duration::from_millis(250));
            tokio::spawn(async move { engine.fetch(req).await })
        };
        tokio::time::timeout(Duration::from_secs(1), slow_seen.notified())
            .await
            .unwrap();
        assert!(slow.await.unwrap().is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        release.notify_one();
        assert_eq!(healthy.await.unwrap().unwrap().body, b"healthy sibling");
        fixture.abort();
    }

    #[tokio::test]
    async fn h2c_goaway_before_response_is_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let Ok((mut sock, _)) = listener.accept() else {
                return;
            };
            sock.set_read_timeout(Some(Duration::from_secs(2))).ok();
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf);
            let payload = [0u8; 8];
            let _ = sock.write_all(&crate::h2::frame(0x7, 0, 0, &payload));
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let mut request = req(format!("http://127.0.0.1:{port}/"));
        request.http2_prior_knowledge = true;
        let err = engine.fetch(request).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("goaway") || text.contains("http2"), "{text}");
        drop(engine);
    }

    #[tokio::test]
    async fn approved_h2c_with_valid_json_and_short_content_is_rejected() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut preface = [0; crate::h2::PREFACE.len()];
            socket.read_exact(&mut preface).unwrap();
            assert_eq!(&preface, crate::h2::PREFACE);
            loop {
                let mut head = [0; 9];
                socket.read_exact(&mut head).unwrap();
                let length = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
                socket.read_exact(&mut vec![0; length]).unwrap();
                if head[3] == 0x1 {
                    break;
                }
            }
            let headers = hpack::Encoder::new().encode([
                (&b":status"[..], &b"200"[..]),
                (&b"content-type"[..], &b"application/json"[..]),
                (&b"content-length"[..], &b"3"[..]),
            ]);
            let mut output = crate::h2::frame(0x4, 0, 0, &[]);
            output.extend(crate::h2::frame(0x1, 0x4, 1, &headers));
            output.extend(crate::h2::frame(0x0, 0x1, 1, b"{}"));
            socket.write_all(&output).unwrap();
            loop {
                let mut head = [0; 9];
                socket.read_exact(&mut head).unwrap();
                let length = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
                let mut payload = vec![0; length];
                socket.read_exact(&mut payload).unwrap();
                if head[3] == 0x3 {
                    assert_eq!(head[5..], 1u32.to_be_bytes());
                    assert_eq!(payload, 1u32.to_be_bytes());
                    break;
                }
            }
        });
        let engine = UringEngine::spawn(1, false).unwrap();
        let mut request = req(format!("http://127.0.0.1:{port}/"));
        request.http2_prior_knowledge = true;
        request.identity_body_limit = Some(4);
        let error = engine.fetch(request).await.unwrap_err();
        assert_eq!(
            error.failure_code(),
            oxcrawl_core::FailureCode::HttpProtocol
        );
        server.join().unwrap();
    }

    #[tokio::test]
    async fn http_307_reuses_the_https_connection() {
        let (client, server) = local_tls(vec![b"http/1.1".to_vec()]);
        let https = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let https_port = https.local_addr().unwrap().port();
        let https_accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let https_count = https_accepts.clone();
        let acceptor = tokio_rustls::TlsAcceptor::from(server);
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = https.accept().await else {
                    break;
                };
                https_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(sock).await else {
                        return;
                    };
                    let io = hyper_util::rt::TokioIo::new(tls);
                    let svc = hyper::service::service_fn(
                        |_req: hyper::Request<hyper::body::Incoming>| async move {
                            let response = hyper::Response::builder()
                                .status(200)
                                .header("x-from", "https")
                                .body(http_body_util::Full::new(hyper::body::Bytes::from_static(
                                    b"secure",
                                )))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(response)
                        },
                    );
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        let http = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let http_port = http.local_addr().unwrap().port();
        let http_accepts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let http_count = http_accepts.clone();
        thread::spawn(move || {
            for _ in 0..4 {
                let Ok((mut sock, _)) = http.accept() else {
                    break;
                };
                http_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                sock.set_read_timeout(Some(Duration::from_secs(2))).ok();
                let mut buf = [0u8; 2048];
                for _ in 0..2 {
                    let Ok(n) = sock.read(&mut buf) else { break };
                    if n == 0 {
                        break;
                    }
                    let body = format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: https://127.0.0.1:{https_port}/\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n"
                    );
                    if sock.write_all(body.as_bytes()).is_err() {
                        break;
                    }
                }
            }
        });
        let engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
        let mut request = req(format!("http://127.0.0.1:{http_port}/start"));
        request.timeout = Duration::from_secs(5);
        let page = engine
            .fetch(request)
            .await
            .unwrap_or_else(|err| panic!("redirect: {err}"));
        assert_eq!(page.status, 200);
        assert_eq!(page.body, b"secure");
        assert!(page.final_url.starts_with("https://"), "{}", page.final_url);
        assert_eq!(page.header("x-from"), Some("https"));
        let mut again_req = req(format!("http://127.0.0.1:{http_port}/start"));
        again_req.timeout = Duration::from_secs(5);
        let again = engine
            .fetch(again_req)
            .await
            .unwrap_or_else(|err| panic!("redirect reuse: {err}"));
        assert_eq!(again.body, b"secure");
        assert_eq!(http_accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(https_accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(engine);
    }

    #[tokio::test]
    #[ignore]
    async fn live_warm_h2_phase() {
        let urls = [
            "https://example.com/",
            "https://httpbin.org/html",
            "https://quotes.toscrape.com/",
            "https://books.toscrape.com/",
            "http://books.toscrape.com/",
        ];
        let engine = UringEngine::spawn(1, false).unwrap();
        for url in urls {
            for sample in 0..6 {
                let started = std::time::Instant::now();
                let page = engine.fetch(req(url.to_string())).await;
                let label = if sample == 0 { "cold" } else { "warm" };
                match page {
                    Ok(page) => {
                        let alt = page
                            .headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("alt-svc"))
                            .map(|(_, v)| v.as_str())
                            .unwrap_or("-");
                        eprintln!(
                            "live {label} url={url} status={} final={} bytes={} ms={} alt={alt}",
                            page.status,
                            page.final_url,
                            page.body.len(),
                            started.elapsed().as_millis()
                        );
                    }
                    Err(err) => eprintln!("live {label} url={url} err={err}"),
                }
            }
        }
        drop(engine);
    }
    #[tokio::test]
    async fn signed_fetch_reads_an_http_only_origin_without_tls() {
        use oxcrawl_core::request_signing::*;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        struct Audit;
        #[async_trait::async_trait]
        impl RequestAudit for Audit {
            async fn authorize(
                &self,
                _: RequestAuthorization,
            ) -> Result<(), oxcrawl_core::CrawlError> {
                Ok(())
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/plain", listener.local_addr().unwrap());
        let key = std::sync::Arc::new(
            Ed25519Signer::from_seed(
                &[9; 32],
                "wire-key".into(),
                "https://crawler.example/".into(),
            )
            .unwrap(),
        );
        let server_key = key.clone();
        let server_url = url.clone();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut wire = BufReader::new(socket);
            let mut line = String::new();
            wire.read_line(&mut line).await.unwrap();
            assert_eq!(line, "GET /plain HTTP/1.1\r\n");
            let mut headers = Vec::new();
            loop {
                line.clear();
                assert!(wire.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.trim_end().split_once(':').unwrap();
                headers.push((name.to_owned(), value.trim().to_owned()));
            }
            verify_request(
                "GET",
                &server_url,
                &headers,
                &[],
                server_key.identity(),
                server_key.key_id(),
                server_key.public_key(),
                None,
            )
            .unwrap();
            wire.get_mut()
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nplain",
                )
                .await
                .unwrap();
        });
        let engine = UringEngine::start(1, false).await.unwrap();
        let mut request = req(url.clone());
        request.signing = Some(SigningContext {
            signer: key,
            audit: std::sync::Arc::new(Audit),
        });
        let page = engine.fetch(request).await.unwrap();
        assert_eq!(page.status, 200);
        assert_eq!(page.body, b"plain");
        assert_eq!(page.final_url, url);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn signed_https_redirects_and_repeated_fetches_have_fresh_wire_identities() {
        use http_body_util::BodyExt;
        use oxcrawl_core::request_signing::*;
        use std::sync::{Arc, Mutex};
        #[derive(Default)]
        struct Audit(Mutex<Vec<RequestAuthorization>>);
        #[async_trait::async_trait]
        impl RequestAudit for Audit {
            async fn authorize(
                &self,
                record: RequestAuthorization,
            ) -> Result<(), oxcrawl_core::CrawlError> {
                self.0.lock().unwrap().push(record);
                Ok(())
            }
        }
        struct NestedSigner {
            engine: Arc<UringEngine>,
            key: Arc<Ed25519Signer>,
            probe: String,
        }
        #[async_trait::async_trait]
        impl RequestSigner for NestedSigner {
            fn key_id(&self) -> &str {
                self.key.key_id()
            }
            fn identity(&self) -> &str {
                self.key.identity()
            }
            fn public_key(&self) -> &[u8] {
                self.key.public_key()
            }
            async fn sign(&self, bytes: Vec<u8>) -> Result<Vec<u8>, oxcrawl_core::CrawlError> {
                self.engine.fetch(req(self.probe.clone())).await?;
                self.key.sign(bytes).await
            }
        }
        for h2 in [false, true] {
            let protocols = vec![if h2 {
                b"h2".to_vec()
            } else {
                b"http/1.1".to_vec()
            }];
            let (client, server) = local_tls(protocols);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let acceptor = tokio_rustls::TlsAcceptor::from(server);
            let key = Arc::new(
                Ed25519Signer::from_seed(
                    &[9; 32],
                    "wire-key".into(),
                    "https://crawler.example/".into(),
                )
                .unwrap(),
            );
            let server_key = key.clone();
            let received = Arc::new(Mutex::new(Vec::new()));
            let wire = received.clone();
            let server = tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let acceptor = acceptor.clone();
                    let key = server_key.clone();
                    let wire = wire.clone();
                    tokio::spawn(async move {
                        let tls = acceptor.accept(socket).await.unwrap();
                        let service = hyper::service::service_fn(
                            move |request: hyper::Request<hyper::body::Incoming>| {
                                let key = key.clone();
                                let wire = wire.clone();
                                async move {
                                    let (parts, body) = request.into_parts();
                                    let headers = parts
                                        .headers
                                        .iter()
                                        .map(|(k, v)| {
                                            (k.to_string(), v.to_str().unwrap().to_string())
                                        })
                                        .collect::<Vec<_>>();
                                    let body = body.collect().await.unwrap().to_bytes();
                                    let path = parts.uri.path_and_query().unwrap().as_str();
                                    let uri = format!("https://127.0.0.1:{port}{path}");
                                    if path != "/signer-probe" {
                                        let verified = verify_request(
                                            parts.method.as_str(),
                                            &uri,
                                            &headers,
                                            &body,
                                            key.identity(),
                                            key.key_id(),
                                            key.public_key(),
                                            None,
                                        )
                                        .unwrap();
                                        wire.lock().unwrap().push(verified);
                                    }
                                    let mut response = hyper::Response::builder();
                                    if path == "/start" {
                                        response =
                                            response.status(307).header("location", "/finish");
                                    }
                                    Ok::<_, std::convert::Infallible>(
                                        response
                                            .body(http_body_util::Full::new(
                                                hyper::body::Bytes::from_static(b"ok"),
                                            ))
                                            .unwrap(),
                                    )
                                }
                            },
                        );
                        let io = hyper_util::rt::TokioIo::new(tls);
                        if h2 {
                            let _ = hyper::server::conn::http2::Builder::new(
                                hyper_util::rt::TokioExecutor::new(),
                            )
                            .serve_connection(io, service)
                            .await;
                        } else {
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(io, service)
                                .await;
                        }
                    });
                }
            });
            let mut engine = UringEngine::spawn_with_tls(1, false, client).unwrap();
            engine.set_capacity(1).unwrap();
            let engine = Arc::new(engine);
            let signer = Arc::new(NestedSigner {
                engine: engine.clone(),
                key: key.clone(),
                probe: format!("https://127.0.0.1:{port}/signer-probe"),
            });
            let audit = Arc::new(Audit::default());
            for _ in 0..2 {
                let mut request = req(format!("https://127.0.0.1:{port}/start"));
                request.signing = Some(SigningContext {
                    signer: signer.clone(),
                    audit: audit.clone(),
                });
                assert_eq!(engine.fetch(request).await.unwrap().status, 200);
            }
            {
                let rows = received.lock().unwrap();
                assert_eq!(rows.len(), 4);
                let ids = rows
                    .iter()
                    .map(|r| r.request_id.clone())
                    .collect::<std::collections::HashSet<_>>();
                let nonces = rows
                    .iter()
                    .map(|r| r.nonce.clone())
                    .collect::<std::collections::HashSet<_>>();
                assert_eq!(ids.len(), 4);
                assert_eq!(nonces.len(), 4);
                assert_eq!(audit.0.lock().unwrap().len(), 4);
            }
            drop(signer);
            Arc::try_unwrap(engine)
                .ok()
                .unwrap()
                .shutdown()
                .await
                .unwrap();
            server.abort();
        }
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    use oxcrawl_core::{FetchRequest, Fetcher};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn shutdown_joins_idle_shards_after_the_last_wake() {
        let (done, result) = std::sync::mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let engine = UringEngine::spawn(4, false).unwrap();
            std::thread::sleep(Duration::from_millis(50));
            done.send(runtime.block_on(engine.shutdown())).unwrap();
        });
        result
            .recv_timeout(Duration::from_secs(3))
            .expect("idle shards must exit without another timer wake")
            .unwrap();
        worker.join().unwrap();
    }

    #[test]
    fn refuses_invalid_shard_count() {
        assert!(UringEngine::spawn(0, false).is_err());
        assert!(UringEngine::spawn(65, false).is_err());
    }

    #[test]
    fn kernel_denial_is_a_startup_error() {
        // A real kernel seccomp denial, isolated to this thread and its children.
        std::thread::spawn(|| {
            let mut filter = [
                libc::sock_filter {
                    code: (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16,
                    jt: 0,
                    jf: 0,
                    k: 0,
                },
                libc::sock_filter {
                    code: (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16,
                    jt: 0,
                    jf: 1,
                    k: libc::SYS_io_uring_setup as u32,
                },
                libc::sock_filter {
                    code: (libc::BPF_RET | libc::BPF_K) as u16,
                    jt: 0,
                    jf: 0,
                    k: libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
                },
                libc::sock_filter {
                    code: (libc::BPF_RET | libc::BPF_K) as u16,
                    jt: 0,
                    jf: 0,
                    k: libc::SECCOMP_RET_ALLOW,
                },
            ];
            let program = libc::sock_fprog {
                len: filter.len() as u16,
                filter: filter.as_mut_ptr(),
            };
            // SAFETY: The filter array and descriptor live through prctl, which
            // copies the program into the kernel before returning.
            unsafe {
                assert_eq!(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
                assert_eq!(
                    libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program),
                    0
                );
            }
            let error = match UringEngine::spawn(1, false) {
                Ok(_) => panic!("engine acknowledged readiness after a real kernel denial"),
                Err(error) => error,
            };
            assert_eq!(error.raw_os_error(), Some(libc::EPERM));
        })
        .join()
        .unwrap();
    }

    #[tokio::test]
    async fn bounded_admission_survives_timeout_and_cancellation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut engine = UringEngine::start(1, false).await.unwrap();
        engine.set_capacity(1).unwrap();
        let engine = Arc::new(engine);
        let first_engine = engine.clone();
        let first = tokio::spawn(async move {
            first_engine
                .fetch(FetchRequest {
                    url: format!("http://{address}/"),
                    timeout: Duration::from_secs(5),
                    follow_redirects: false,
                    ..Default::default()
                })
                .await
        });
        let (_blackhole, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(engine.load().admitted, 1);
        assert!(
            engine
                .fetch(FetchRequest {
                    url: format!("http://{address}/second"),
                    timeout: Duration::from_millis(25),
                    follow_redirects: false,
                    ..Default::default()
                })
                .await
                .is_err()
        );
        assert_eq!(
            engine.load().admitted,
            1,
            "queue timeout must not over-admit"
        );
        first.abort();
        let _ = first.await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while engine.load().admitted != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled receiver must retire kernel work and release admission");
        Arc::try_unwrap(engine)
            .ok()
            .unwrap()
            .shutdown()
            .await
            .unwrap();
    }
}
