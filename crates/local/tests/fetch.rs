//! `oxcrawl-local fetch` against a loopback page, without TiKV or the Gateway.

use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

    let page_url = format!("http://127.0.0.1:{port}/");
    let first = run_fetch(&socket, &page_url);
    assert!(first.status.success(), "{}", failure_text(&first, &scratch));
    let markdown = String::from_utf8(first.stdout).unwrap();
    assert!(markdown.contains("Integration"), "markdown: {markdown}");

    let json_out = run_args(&socket, &["fetch", "--json", &page_url]);
    assert!(
        json_out.status.success(),
        "{}",
        failure_text(&json_out, &scratch)
    );
    let pages: Vec<serde_json::Value> =
        serde_json::from_str(std::str::from_utf8(&json_out.stdout).unwrap().trim())
            .expect("json page array");
    assert_eq!(pages.len(), 1, "{pages:?}");
    assert!(
        pages[0]["markdown"]
            .as_str()
            .unwrap_or("")
            .contains("Integration"),
        "{pages:?}"
    );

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
        let status = run_args(&socket, &["status"]);
        assert!(
            status.status.success(),
            "{}",
            failure_text(&status, &scratch)
        );
        let text = String::from_utf8(status.stdout).unwrap();
        assert!(text.contains("resident: running"), "{text}");
        assert!(text.contains(&format!("pid: {}", pid.trim())), "{text}");
        let backend = std::fs::read_to_string(scratch.join("resident.backend")).unwrap();
        assert!(
            text.contains(&format!("io: {}", backend.trim())),
            "{text} backend {backend}"
        );
        let stopped = run_args(&socket, &["stop"]);
        assert!(
            stopped.status.success(),
            "{}",
            failure_text(&stopped, &scratch)
        );
        let stopped_text = String::from_utf8(stopped.stdout).unwrap();
        assert!(stopped_text.contains("resident: stopped"), "{stopped_text}");
        assert!(
            !process_alive(pid.trim().parse().unwrap()),
            "resident still running"
        );
        let after = run_args(&socket, &["status"]);
        let after_text = String::from_utf8(after.stdout).unwrap();
        assert!(after_text.contains("resident: stopped"), "{after_text}");
        assert!(!after_text.contains("pid:"), "{after_text}");
    }
}

#[cfg(target_os = "linux")]
fn process_alive(pid: u32) -> bool {
    let status = Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(std::process::Stdio::null())
        .status();
    status.is_ok_and(|status| status.success())
}

#[cfg(target_os = "linux")]
#[test]
fn polling_fetch_overlaps_one_host() {
    use std::sync::{Condvar, Mutex};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new((Mutex::new(0usize), Condvar::new()));
    std::thread::spawn(move || {
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while request.len() < 8192 {
                    if std::io::Read::read(&mut stream, &mut byte).ok() != Some(1) {
                        break;
                    }
                    request.push(byte[0]);
                    if request.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                {
                    let (lock, cvar) = &*state;
                    let mut arrived = lock.lock().expect("arrival lock");
                    *arrived += 1;
                    if *arrived >= 2 {
                        cvar.notify_all();
                    } else {
                        let (guard, _) = cvar
                            .wait_timeout(arrived, Duration::from_secs(3))
                            .expect("arrival wait");
                        drop(guard);
                    }
                }
                let body =
                    b"<html><body><h1>Local page</h1><p>Integration</p></body></html>".as_slice();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut stream, header.as_bytes());
                let _ = std::io::Write::write_all(&mut stream, body);
            });
        }
    });
    let scratch = std::env::temp_dir().join(format!(
        "oxcrawl-polling-{}-{}",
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
    let one = format!("http://127.0.0.1:{port}/one");
    let two = format!("http://127.0.0.1:{port}/two");
    let started = Instant::now();
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS", "1")
        .env("OXCRAWL_LOCAL_SOCKET", &socket)
        .env("OXCRAWL_LOCAL_IO", "polling")
        .args(["fetch", &one, &two]);
    let burst = command.output().expect("run polling fetch");
    let elapsed = started.elapsed();
    assert!(
        burst.status.success(),
        "{} elapsed {elapsed:?}",
        failure_text(&burst, &scratch)
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "burst took {elapsed:?}; polling pages were not fetched together"
    );
    let stdout = String::from_utf8(burst.stdout).unwrap();
    let pages: Vec<serde_json::Value> = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(pages.len(), 2, "{pages:?}");
    assert!(
        pages.iter().all(|page| page["success"] == true),
        "{pages:?}"
    );
    assert!(pages.iter().all(|page| {
        page["markdown"]
            .as_str()
            .unwrap_or("")
            .contains("Integration")
    }));
    let log = std::fs::read_to_string(scratch.join("resident.log")).unwrap_or_default();
    assert!(log.contains("polling"), "resident log: {log}");
    let status = run_args(&socket, &["status"]);
    let text = String::from_utf8(status.stdout).unwrap();
    assert!(text.contains("io: polling"), "{text}");
    let _ = run_args(&socket, &["stop"]);
}

fn run_fetch(socket: &Path, url: &str) -> std::process::Output {
    run_args(socket, &["fetch", url])
}

fn run_args(socket: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS", "1")
        .env("OXCRAWL_LOCAL_SOCKET", socket)
        .args(args)
        .output()
        .expect("run oxcrawl-local")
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
fn fetch_many_overlaps_same_and_different_origins() {
    let hold = Arc::new(Hold {
        count: Mutex::new(0),
        watch: tokio::sync::watch::channel(0usize).0,
    });
    let (port_tx, port_rx) = std::sync::mpsc::channel();
    let server = Arc::clone(&hold);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            port_tx
                .send((
                    first.local_addr().unwrap().port(),
                    second.local_addr().unwrap().port(),
                ))
                .unwrap();
            let left = accept_hold(first, Arc::clone(&server), true);
            let right = accept_hold(second, server, false);
            tokio::join!(left, right);
        });
    });
    let (port_a, port_b) = port_rx.recv().unwrap();
    let scratch = std::env::temp_dir().join(format!(
        "oxcrawl-fetch-many-{}-{}",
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
    let ready = run_fetch_env(&socket, &[&format!("http://127.0.0.1:{port_a}/ready")]);
    assert!(ready.status.success(), "{}", failure_text(&ready, &scratch));

    let one = format!("http://127.0.0.1:{port_a}/one");
    let two = format!("http://127.0.0.1:{port_a}/two");
    let three = format!("http://127.0.0.1:{port_b}/three");
    let started = Instant::now();
    let burst = run_fetch_env(
        &socket,
        &[
            "--page-timeout-ms",
            "8000",
            one.as_str(),
            two.as_str(),
            three.as_str(),
        ],
    );
    let elapsed = started.elapsed();
    assert!(
        burst.status.success(),
        "{} elapsed {elapsed:?}",
        failure_text(&burst, &scratch)
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "burst took {elapsed:?}; pages were not fetched together"
    );
    let stdout = String::from_utf8(burst.stdout).expect("utf-8 json");
    let pages: Vec<serde_json::Value> =
        serde_json::from_str(stdout.trim()).expect("json page array");
    assert_eq!(pages.len(), 3, "{pages:?}");
    for (page, url) in pages.iter().zip([&one, &two, &three]) {
        assert_eq!(page["url"].as_str(), Some(url.as_str()));
        assert_eq!(page["success"], true, "{page}");
        assert!(
            page["markdown"]
                .as_str()
                .unwrap_or("")
                .contains("Integration"),
            "{page}"
        );
    }
}

struct Hold {
    count: Mutex<usize>,
    watch: tokio::sync::watch::Sender<usize>,
}

async fn accept_hold(listener: tokio::net::TcpListener, hold: Arc<Hold>, allow_ready: bool) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            break;
        };
        let hold = Arc::clone(&hold);
        tokio::spawn(async move {
            let _ = http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |request: Request<hyper::body::Incoming>| {
                        let hold = Arc::clone(&hold);
                        async move { hold_response(hold, allow_ready, request.uri().path()).await }
                    }),
                )
                .await;
        });
    }
}

async fn hold_response(
    hold: Arc<Hold>,
    allow_ready: bool,
    path: &str,
) -> Result<Response<Full<Bytes>>, Infallible> {
    if !(allow_ready && path == "/ready") {
        let mut rx = hold.watch.subscribe();
        {
            let mut count = hold.count.lock().expect("hold count");
            *count += 1;
            let _ = hold.watch.send(*count);
        }
        let _ = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if *rx.borrow() >= 3 {
                    break;
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }
    let body = format!("<html><body><h1>Local page</h1><p>Integration {path}</p></body></html>");
    Ok(Response::builder()
        .status(200)
        .header("content-type", "text/html")
        .body(Full::new(Bytes::from(body)))
        .unwrap())
}

fn run_fetch_env(socket: &Path, args: &[&str]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS", "1")
        .env("OXCRAWL_LOCAL_SOCKET", socket)
        .env("OXCRAWL_REQUEST_SIGNING_REQUIRED", "1")
        .env("OXCRAWL_RPS", "1")
        .arg("fetch")
        .args(args);
    command.output().expect("run oxcrawl-local fetch")
}

#[test]
fn public_listen_without_a_token_is_rejected() {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"));
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS", "1")
        .args(["--listen", "0.0.0.0:9"]);
    let output = command.output().expect("run oxcrawl-local");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("OXCRAWL_LOCAL_TOKEN"), "stderr: {stderr}");
}
