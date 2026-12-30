//! Actual Chromium/TLS wire test, including a deliberately disconnected GET.
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::BodyExt;
use oxcrawl_core::{request_signing::*, *};
use oxcrawl_fetch_browser::{BrowserPool, CdpFactory, find_browser};
use sha2::{Digest, Sha256};
use std::{
    os::unix::fs::PermissionsExt,
    sync::{Arc, Mutex},
    time::Duration,
};

struct Audit;
#[async_trait]
impl RequestAudit for Audit {
    async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
        Ok(())
    }
}
struct Policy {
    origin: String,
    gate: Arc<tokio::sync::Mutex<std::time::Instant>>,
}
#[async_trait]
impl NetworkPolicy for Policy {
    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
        if !url.starts_with(&format!("{}/", self.origin)) {
            return Err(CrawlError::fetch("fixture origin required"));
        }
        Ok(NetworkLease::new(self.gate.clone().lock_owned().await))
    }
    fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
}

#[tokio::test]
#[ignore = "requires actual Chromium in PATH; creates an isolated pinned-TLS fixture wrapper"]
async fn chromium_wire_signs_redirect_resources_binary_post_and_reconnects_without_identity_reuse()
{
    let Some(tls_key) = fixture_tls_key() else {
        return;
    };
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .subject_alt_names
        .push(rcgen::SanType::IpAddress("127.0.0.1".parse().unwrap()));
    let cert = params.self_signed(&tls_key).unwrap();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(tls_key.serialize_der()),
    );
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.der().clone()], key_der)
    .unwrap();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let origin = format!("https://127.0.0.1:{port}");
    let signing = Arc::new(
        Ed25519Signer::from_seed(
            &[19; 32],
            "chromium-wire-key".into(),
            "https://crawler.example/".into(),
        )
        .unwrap(),
    );
    let requests = Arc::new(Mutex::new(Vec::<(String, VerifiedRequest)>::new()));
    let failures = Arc::new(Mutex::new(Vec::<String>::new()));
    let wire = requests.clone();
    let errors = failures.clone();
    let server_key = signing.clone();
    let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = accepts.clone();
    let server = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let key = server_key.clone();
            let wire = wire.clone();
            let errors = errors.clone();
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(socket).await else {
                    return;
                };
                let service = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| {
                        let key = key.clone();
                        let wire = wire.clone();
                        let errors = errors.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            let body = body.collect().await.unwrap().to_bytes();
                            let headers = parts
                                .headers
                                .iter()
                                .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_string()))
                                .collect::<Vec<_>>();
                            let path = parts.uri.path().to_string();
                            let uri = format!(
                                "https://127.0.0.1:{port}{}",
                                parts.uri.path_and_query().unwrap()
                            );
                            match verify_request(
                                parts.method.as_str(),
                                &uri,
                                &headers,
                                &body,
                                key.identity(),
                                key.key_id(),
                                key.public_key(),
                                None,
                            ) {
                                Ok(verified) => wire.lock().unwrap().push((path.clone(), verified)),
                                Err(error) => {
                                    errors.lock().unwrap().push(format!("{path}: {error}"))
                                }
                            }
                            if !headers.iter().any(|(k, v)| {
                                k.eq_ignore_ascii_case("connection")
                                    && v.eq_ignore_ascii_case("close")
                            }) {
                                errors
                                    .lock()
                                    .unwrap()
                                    .push(format!("{path}: missing Connection close"));
                            }
                            if path == "/api" && body.as_ref() != [0u8, 1, 128, 255] {
                                errors.lock().unwrap().push("binary POST changed".into());
                            }
                            if path == "/flaky" {
                                return Err(std::io::Error::other(
                                    "deliberate pre-response disconnect",
                                ));
                            }
                            let mut response = hyper::Response::builder();
                            let content = match path.as_str() {
                                "/start" => {
                                    response = response.status(302).header("location", "/page");
                                    "redirect"
                                }
                                "/page" => {
                                    response = response.header("content-type", "text/html");
                                    "<html><body>signed fixture<iframe src='/frame'></iframe><img src='/image'><script src='/script.js'></script></body></html>"
                                }
                                "/script.js" => {
                                    response =
                                        response.header("content-type", "application/javascript");
                                    "Promise.allSettled([fetch('/api',{method:'POST',body:new Uint8Array([0,1,128,255])}),fetch('/flaky'),new Promise(resolve=>{const worker=new Worker('/worker.js');worker.onmessage=event=>{window.__worker_blocked=event.data.blocked;resolve();};worker.onerror=resolve;})]).then(()=>{document.body.setAttribute('data-worker-blocked',String(window.__worker_blocked));window.__signed_done=true;});"
                                }
                                "/worker.js" => {
                                    response =
                                        response.header("content-type", "application/javascript");
                                    "let nestedBlocked=false;try{new Worker('/nested.js')}catch(e){nestedBlocked=true}let blocked=false;try{new WebSocket('wss://'+location.host+'/forbidden')}catch(e){blocked=true}fetch('/worker-api').then(()=>postMessage({blocked:blocked&&nestedBlocked}));"
                                }
                                "/frame" => {
                                    response = response.header("content-type", "text/html");
                                    "<html><body>frame</body></html>"
                                }
                                _ => "ok",
                            };
                            Ok::<_, std::io::Error>(
                                response
                                    .body(http_body_util::Full::new(
                                        hyper::body::Bytes::from_static(content.as_bytes()),
                                    ))
                                    .unwrap(),
                            )
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    let pool = BrowserPool::new(Arc::new(CdpFactory));
    let mut req = FetchRequest {
        url: format!("{origin}/start"),
        timeout: Duration::from_secs(40),
        network_policy: Some(SharedNetworkPolicy(Arc::new(Policy {
            origin,
            gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
        }))),
        capture_network_requests: true,
        capture_console_messages: true,
        signing: Some(SigningContext {
            signer: signing,
            audit: Arc::new(Audit),
        }),
        browser: BrowserConfig {
            signed_transport: true,
            ..Default::default()
        },
        wait_until: WaitUntil::Load,
        delay_before_return_html: Duration::from_secs(2),
        ..Default::default()
    };
    for _ in 0..2 {
        req.signing.as_mut().unwrap().audit = Arc::new(Audit);
        let result = pool.run(&req).await;
        assert!(
            result.is_ok(),
            "browser failed: {result:?}; wire errors: {:?}; paths: {:?}",
            failures.lock().unwrap(),
            requests
                .lock()
                .unwrap()
                .iter()
                .map(|(p, _)| p)
                .collect::<Vec<_>>()
        );
        let page = result.unwrap();
        let html = String::from_utf8_lossy(&page.body);
        assert!(
            html.contains("data-worker-blocked=\"true\""),
            "worker streaming API was not blocked before its script ran: {html}"
        );
        assert_eq!(pool.len().await, 1, "retain the cleaned Chromium process");
    }
    server.abort();
    let rows = requests.lock().unwrap();
    let errors = failures.lock().unwrap().clone();
    assert!(errors.is_empty(), "{errors:?}");
    for path in [
        "/start",
        "/page",
        "/frame",
        "/image",
        "/script.js",
        "/api",
        "/flaky",
        "/worker.js",
        "/worker-api",
    ] {
        assert!(
            rows.iter().filter(|(p, _)| p == path).count() >= 2,
            "missing {path}; saw {:?}",
            rows.iter().map(|(p, _)| p).collect::<Vec<_>>()
        );
    }
    let ids = rows
        .iter()
        .map(|(_, r)| r.request_id.clone())
        .collect::<std::collections::HashSet<_>>();
    let nonces = rows
        .iter()
        .map(|(_, r)| r.nonce.clone())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(
        ids.len(),
        rows.len(),
        "Chromium reused a signed request after disconnect"
    );
    assert_eq!(nonces.len(), rows.len());
    assert!(
        accepts.load(std::sync::atomic::Ordering::SeqCst) >= rows.len(),
        "signed requests reused transport connections"
    );
}

fn fixture_tls_key() -> Option<rcgen::KeyPair> {
    const KEY: &str = "OXCRAWL_TEST_CHROMIUM_TLS_KEY";
    if let Ok(pem) = std::env::var(KEY) {
        return Some(rcgen::KeyPair::from_pem(&pem).unwrap());
    }
    let browser_binary = find_browser().expect("Chromium on PATH");
    let tls_key = rcgen::KeyPair::generate().unwrap();
    let spki = STANDARD
        .decode(
            tls_key
                .public_key_pem()
                .lines()
                .filter(|line| !line.starts_with("---"))
                .collect::<String>(),
        )
        .unwrap();
    let pin = STANDARD.encode(Sha256::digest(spki));
    // Pin fixture TLS in a test-only executable, not a secret-like environment variable
    // inherited by Chromium. Production launches deliberately clear such variables.
    let wrapper_dir = tempfile::tempdir().unwrap();
    let wrapper = wrapper_dir.path().join("chromium");
    let executable = browser_binary.to_string_lossy().replace('\'', "'\\''");
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nexec '{executable}' --ignore-certificate-errors-spki-list='{pin}' \"$@\"\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let original_path = std::env::var_os("PATH").unwrap();
    let path = std::env::join_paths(
        std::iter::once(wrapper_dir.path().to_path_buf())
            .chain(std::env::split_paths(&original_path)),
    )
    .unwrap();

    // Configure only the child's environment. The test harness and Chromium
    // launch may have other threads reading the current process's environment.
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "chromium_wire_signs_redirect_resources_binary_post_and_reconnects_without_identity_reuse"])
        .env(KEY, tls_key.serialize_pem())
        .env("PATH", path)
        .status()
        .unwrap();
    assert!(result.success(), "Chromium wire fixture process failed");
    None
}
