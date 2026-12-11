//! `oxcrawl-local fetch` against a loopback page, without TiKV or the Gateway.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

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
                                let _ = request;
                                let (status, content_type, body) = (
                                    200,
                                    "text/html",
                                    Bytes::from_static(
                                        b"<html><body><h1>Local page</h1><p>Integration</p></body></html>",
                                    ),
                                );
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
    let scratch = std::env::temp_dir().join(format!(
        "oxcrawl-fetch-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&scratch).unwrap();
    let socket = scratch.join("sock");
    let _stop = ResidentStop {
        dir: scratch.clone(),
    };

    let first = run_fetch(&socket, &format!("http://127.0.0.1:{port}/"));
    assert!(first.status.success(), "{}", failure_text(&first, &scratch));
    let markdown = String::from_utf8(first.stdout).unwrap();
    assert!(markdown.contains("Integration"), "markdown: {markdown}");

    #[cfg(target_os = "linux")]
    let pid = std::fs::read_to_string(scratch.join("resident.pid")).expect("resident pid");

    let second = run_fetch(&socket, &format!("http://127.0.0.1:{port}/private"));
    assert!(
        second.status.success(),
        "{}",
        failure_text(&second, &scratch)
    );
    let markdown = String::from_utf8(second.stdout).unwrap();
    assert!(markdown.contains("Integration"), "markdown: {markdown}");

    #[cfg(target_os = "linux")]
    {
        let again = std::fs::read_to_string(scratch.join("resident.pid")).unwrap();
        assert_eq!(
            pid.trim(),
            again.trim(),
            "second fetch started another crawler"
        );
    }
}

fn run_fetch(socket: &Path, url: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_SOCKET", socket)
        .args(["fetch", url])
        .output()
        .expect("run oxcrawl-local fetch")
}

fn failure_text(output: &std::process::Output, scratch: &Path) -> String {
    format!(
        "status {:?}\nstderr {}\nlog {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr),
        std::fs::read_to_string(scratch.join("resident.log")).unwrap_or_default()
    )
}

struct ResidentStop {
    dir: PathBuf,
}

impl Drop for ResidentStop {
    fn drop(&mut self) {
        let pid_path = self.dir.join("resident.pid");
        if let Ok(text) = std::fs::read_to_string(&pid_path)
            && let Ok(pid) = text.trim().parse::<u32>()
        {
            let _ = Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status();
            std::thread::sleep(Duration::from_millis(200));
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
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
