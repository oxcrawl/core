//! A local TLS origin observes the same crawler runtime used by workers.
use super::*;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use publisher_billing::{BillingAuthorization, BillingBudget, PageBilling};
use request_signing::{Ed25519Signer, RequestAudit, RequestAuthorization, RequestSigner};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::{convert::Infallible, os::unix::fs::PermissionsExt, sync::Mutex};

struct FixtureAudit(Option<(BillingBudget, PageBilling)>);

#[async_trait]
impl RequestAudit for FixtureAudit {
    async fn billing_for(
        &self,
        url: &str,
        resource: bool,
    ) -> Result<Option<BillingAuthorization>, CrawlError> {
        self.0
            .as_ref()
            .map(|(budget, page)| budget.authorize(page, url, resource))
            .transpose()
    }

    async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires mandatory io_uring capabilities and Chromium in PATH"]
async fn worker_web_bot_auth_on_robots_documents_redirects_and_browser_resources() {
    let Some(tls_key) = fixture_tls_key() else {
        return;
    };
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut params = rcgen::CertificateParams::default();
    params.subject_alt_names.push(rcgen::SanType::IpAddress(
        std::net::Ipv4Addr::LOCALHOST.into(),
    ));
    let cert = params.self_signed(&tls_key).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = vec![b"http/1.1".to_vec()];
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(tls_key.serialize_der())),
        )
        .unwrap();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];

    let signer = Arc::new(
        Ed25519Signer::from_seed(
            &[29; 32],
            "wire-fixture".into(),
            "https://crawler.example/".into(),
        )
        .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    let rows = Arc::new(Mutex::new(Vec::new()));
    let server = {
        let rows = rows.clone();
        let origin = origin.clone();
        let signer = signer.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                let rows = rows.clone();
                let origin = origin.clone();
                let signer = signer.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(socket).await else {
                        return;
                    };
                    let handler = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let rows = rows.clone();
                        let origin = origin.clone();
                        let signer = signer.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            let body = body.collect().await.unwrap().to_bytes();
                            let headers = parts
                                .headers
                                .iter()
                                .map(|(name, value)| {
                                    (name.to_string(), value.to_str().unwrap().to_string())
                                })
                                .collect::<Vec<_>>();
                            let path = parts.uri.path();
                            let verified = request_signing::verify_request(
                                parts.method.as_str(),
                                &format!("{origin}{}", parts.uri),
                                &headers,
                                &body,
                                signer.identity(),
                                signer.key_id(),
                                signer.public_key(),
                                None,
                            );
                            rows.lock().unwrap().push((
                                path.to_owned(),
                                parts.headers.contains_key("signature-agent"),
                                parts.headers.get("signature-input").is_some_and(|v| {
                                    v.to_str().unwrap().contains(";tag=\"web-bot-auth\"")
                                }),
                                verified,
                            ));
                            let mut response = Response::builder();
                            let content = match path {
                                "/robots.txt" => {
                                    response = response.header("content-type", "text/plain");
                                    "User-agent: *\nAllow: /\n"
                                }
                                "/start" => {
                                    response = response.status(302).header("location", "/page");
                                    "redirect"
                                }
                                "/page" => {
                                    response = response.header("content-type", "text/html");
                                    "<html><body><p>This test page presents signed crawl content.</p><script src='/resource.js'></script></body></html>"
                                }
                                _ => {
                                    response =
                                        response.header("content-type", "application/javascript");
                                    "document.body.dataset.loaded = 'yes';"
                                }
                            };
                            Ok::<_, Infallible>(
                                response
                                    .body(Full::new(Bytes::from_static(content.as_bytes())))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(tls), handler)
                        .await;
                });
            }
        })
    };

    for billed in [false, true] {
        for mode in [FetchMode::Http, FetchMode::Browser] {
            let budget = billed.then(|| {
                let budget = BillingBudget {
                    credit_contract: None,
                    reservation: "wire-reservation".into(),
                    entrypoint: "fetch".into(),
                    monthly: 0,
                    purchased: 0,
                    bonus: 1,
                    prices: vec![],
                };
                let page = budget.allocate("wire-page".into(), 0).unwrap();
                (budget, page)
            });
            let mut engine =
                UringEngine::spawn_with_tls(1, false, Arc::new(client.clone())).unwrap();
            engine.set_capacity(4).unwrap();
            let crawler = Crawler::compose(
                Options {
                    request_signer: Some(signer.clone()),
                    require_request_signing: true,
                    local_browser: mode == FetchMode::Browser,
                    ..Default::default()
                },
                Arc::new(engine),
                None,
                false,
                false,
            )
            .unwrap();
            let cfg = CrawlerRunConfig {
                fetch_mode: mode,
                cache_mode: CacheMode::Bypass,
                page_timeout_ms: 30_000,
                ..Default::default()
            };
            let url = format!("{origin}/start");
            let result = request_signing::with_request_audit(
                Arc::new(FixtureAudit(budget)),
                crawler.arun(&url, cfg),
            )
            .await;
            let wire = std::mem::take(&mut *rows.lock().unwrap());
            assert!(
                result[0].success,
                "{mode:?}: {}; {wire:?}",
                result[0].error_message
            );
            for expected in ["/robots.txt", "/start", "/page"] {
                assert!(wire.iter().any(|(path, ..)| path == expected), "{wire:?}");
            }
            if mode == FetchMode::Browser {
                assert!(
                    wire.iter().any(|(path, ..)| path == "/resource.js"),
                    "{wire:?}"
                );
            }
            for (path, agent, bot, verified) in wire {
                eprintln!("{mode:?} billed={billed} {path} agent={agent} bot={bot}");
                let verified = verified.unwrap_or_else(|err| panic!("{mode:?} {path}: {err}"));
                assert_eq!(verified.billing.is_some(), billed);
                assert!(
                    agent && bot,
                    "{mode:?} {path}: Web Bot Auth headers missing"
                );
            }
        }
    }
    server.abort();
}

fn fixture_tls_key() -> Option<rcgen::KeyPair> {
    const KEY: &str = "OXCRAWL_TEST_CHROMIUM_TLS_KEY";
    if let Ok(pem) = std::env::var(KEY) {
        return Some(rcgen::KeyPair::from_pem(&pem).unwrap());
    }
    let browser_binary = oxcrawl_fetch_browser::find_browser().expect("Chromium on PATH");
    let tls_key = rcgen::KeyPair::generate().unwrap();
    let wrapper_dir = tempfile::tempdir().unwrap();
    let wrapper = wrapper_dir.path().join("chromium");
    let executable = browser_binary.to_string_lossy().replace('\'', "'\\''");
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
        .args(["--ignored", "--exact", "signed_wire_tests::worker_web_bot_auth_on_robots_documents_redirects_and_browser_resources"])
        .env(KEY, tls_key.serialize_pem())
        .env("PATH", path)
        .status()
        .unwrap();
    assert!(result.success(), "Chromium wire fixture process failed");
    None
}
