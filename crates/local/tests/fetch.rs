//! `oxcrawl-local fetch` against a loopback page, without TiKV or the Gateway.

use std::convert::Infallible;
use std::process::Command;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;

#[test]
fn fetch_prints_loopback_markdown() {
    let (port_tx, port_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            port_tx
                .send(listener.local_addr().unwrap().port())
                .unwrap();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(|request: Request<hyper::body::Incoming>| async move {
                                let (status, content_type, body) =
                                    if request.uri().path() == "/robots.txt" {
                                        (
                                            200,
                                            "text/plain",
                                            Bytes::from_static(
                                                b"User-agent: *\nDisallow: /private\n",
                                            ),
                                        )
                                    } else {
                                        (
                                            200,
                                            "text/html",
                                            Bytes::from_static(
                                                b"<html><body><h1>Local page</h1><p>Integration</p></body></html>",
                                            ),
                                        )
                                    };
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(status)
                                        .header("content-type", content_type)
                                        .body(Full::new(body))
                                        .unwrap(),
                                )
                            }),
                        )
                        .await;
                });
            }
        });
    });
    let port = port_rx.recv().unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .args(["fetch", &format!("http://127.0.0.1:{port}/")]);
    let output = command.output().expect("run oxcrawl-local fetch");
    assert!(
        output.status.success(),
        "status {:?}\nstderr {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    let markdown = String::from_utf8(output.stdout).unwrap();
    assert!(markdown.contains("Integration"), "markdown: {markdown}");

    let denied = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .args(["fetch", &format!("http://127.0.0.1:{port}/private")])
        .output()
        .expect("run denied fetch");
    assert!(!denied.status.success());
    let stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(stderr.contains("robots_denied"), "stderr: {stderr}");
}

#[test]
fn public_listen_without_a_token_is_rejected() {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .args(["--listen", "0.0.0.0:9"]);
    let output = command.output().expect("run oxcrawl-local");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("OXCRAWL_LOCAL_TOKEN"), "stderr: {stderr}");
}
