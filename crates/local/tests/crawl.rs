//! `oxcrawl-local crawl` against a loopback site, without TiKV or the Gateway.

use std::collections::HashSet;
use std::convert::Infallible;
use std::process::Command;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;

#[test]
fn crawl_prints_same_host_pages_and_stops_at_max_pages() {
    let (port_tx, port_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            port_tx.send(port).unwrap();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |request: Request<hyper::body::Incoming>| async move {
                                let path = request.uri().path().to_owned();
                                let (status, content_type, body) = document(port, &path);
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
    let seed = format!("http://127.0.0.1:{port}/");
    let full = run(&[
        "crawl",
        "--fetch-mode",
        "http",
        "--exclude-path",
        "/skip",
        "--max-pages",
        "20",
        "--deadline-ms",
        "30000",
        &seed,
    ]);
    assert!(
        full.status.success(),
        "status {:?}\nstderr {}",
        full.status.code(),
        String::from_utf8_lossy(&full.stderr)
    );
    let urls = urls_from_stdout(&full.stdout);
    assert_eq!(
        urls,
        HashSet::from([
            format!("http://127.0.0.1:{port}/"),
            format!("http://127.0.0.1:{port}/a"),
            format!("http://127.0.0.1:{port}/b"),
            format!("http://127.0.0.1:{port}/mapped"),
        ]),
        "stdout {}\nstderr {}",
        String::from_utf8_lossy(&full.stdout),
        String::from_utf8_lossy(&full.stderr)
    );
    let stderr = String::from_utf8_lossy(&full.stderr);
    assert!(stderr.contains("stop_reason: frontier_empty"), "{stderr}");

    let limited = run(&[
        "crawl",
        "--fetch-mode",
        "http",
        "--exclude-path",
        "/skip",
        "--max-pages",
        "1",
        "--deadline-ms",
        "30000",
        &seed,
    ]);
    assert!(
        limited.status.success(),
        "stderr {}",
        String::from_utf8_lossy(&limited.stderr)
    );
    let limited_urls = urls_from_stdout(&limited.stdout);
    assert_eq!(
        limited_urls,
        HashSet::from([seed.clone()]),
        "{limited_urls:?}"
    );
    let stderr = String::from_utf8_lossy(&limited.stderr);
    assert!(stderr.contains("stop_reason: max_pages"), "{stderr}");
    assert!(
        stderr.contains(&format!("http://127.0.0.1:{port}/a")),
        "{stderr}"
    );
    assert!(
        stderr.contains(&format!("http://127.0.0.1:{port}/mapped")),
        "{stderr}"
    );
    assert!(
        !stderr.contains(&format!("http://127.0.0.1:{port}/skip")),
        "{stderr}"
    );
}

fn document(port: u16, path: &str) -> (u16, &'static str, Bytes) {
    let origin = format!("http://127.0.0.1:{port}");
    let body = match path {
        "/" => "<html><body><h1>Home</h1><p>Integration</p>\
             <a href=\"/a\">A</a>\
             <a href=\"https://example.com/out\">Out</a>\
             <a href=\"/cdn-cgi/l/email\">Hide</a>\
             <a href=\"/skip/secret\">Secret</a></body></html>"
            .to_owned(),
        "/a" => "<html><body><h1>A</h1><p>Page A</p><a href=\"/b\">B</a></body></html>".into(),
        "/b" => "<html><body><h1>B</h1><p>Page B</p></body></html>".into(),
        "/mapped" => "<html><body><h1>Mapped</h1><p>From sitemap</p></body></html>".into(),
        "/skip/secret" => "<html><body><h1>Secret</h1></body></html>".into(),
        "/sitemap.xml" => {
            format!("<sitemapindex><sitemap><loc>{origin}/child.xml</loc></sitemap></sitemapindex>")
        }
        "/child.xml" => format!("<urlset><url><loc>{origin}/mapped</loc></url></urlset>"),
        _ => return (404, "text/plain", Bytes::from_static(b"missing")),
    };
    (200, "text/html", Bytes::from(body))
}

fn urls_from_stdout(stdout: &[u8]) -> HashSet<String> {
    String::from_utf8_lossy(stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let page: serde_json::Value = serde_json::from_str(line).expect(line);
            page["url"].as_str().unwrap_or("").to_owned()
        })
        .collect()
}

fn run(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oxcrawl-local"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("OXCRAWL_ROBOTS_REDIS_URL", "")
        .env("OXCRAWL_IO_POLICY", "strict")
        .env("OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS", "1")
        .args(args)
        .output()
        .expect("run oxcrawl-local")
}
