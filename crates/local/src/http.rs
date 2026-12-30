//! Loopback Streamable HTTP MCP.
//!
//! Accept uses a compio listener. Hyper still runs on the Tokio island.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;

use crate::app::{mcp_router, metrics_router};
use crate::{LocalEngine, LocalMcp, MAX_HTTP_CONNECTIONS};

const CONNECTIONS: usize = MAX_HTTP_CONNECTIONS;

/// Serves `/mcp`, `/stats`, `/metrics`, `/healthz`, and `/readyz` until `shutdown` is set.
pub async fn serve_mcp_http(
    addr: SocketAddr,
    token: Option<String>,
    allowed_hosts: Vec<String>,
    server: LocalMcp,
    shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let engine = server.engine().clone();
    let app = mcp_router(server, token, allowed_hosts, shutdown.clone());
    serve_router(addr, app, engine, shutdown, true, true, "/mcp").await
}

/// Serves read-only `/metrics`, `/healthz`, and `/readyz` without authentication
/// on a dedicated internal listener until `shutdown` is set.
pub async fn serve_metrics_http(
    addr: SocketAddr,
    engine: LocalEngine,
    shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let app = metrics_router(engine.clone(), shutdown.clone());
    serve_router(addr, app, engine, shutdown, false, false, "/metrics").await
}

struct ActiveConnGuard {
    engine: LocalEngine,
    tracked: bool,
}

impl ActiveConnGuard {
    fn new(engine: LocalEngine, tracked: bool) -> Self {
        if tracked {
            engine.stats().inc_http_connections();
        }
        Self { engine, tracked }
    }
}

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        if self.tracked {
            self.engine.stats().dec_http_connections();
        }
    }
}

async fn serve_router(
    addr: SocketAddr,
    app: Router,
    engine: LocalEngine,
    mut shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
    track_connections: bool,
    flush_on_shutdown: bool,
    banner_path: &str,
) -> std::io::Result<SocketAddr> {
    let listener = compio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    if banner_path == "/mcp" {
        eprintln!("oxcrawl-local web console: http://{bound}/");
    }
    eprintln!("oxcrawl-local listening on http://{bound}{banner_path}");
    tracing::info!(addr = %bound, endpoint = banner_path, "http listener ready");
    oxcrawl_async::island::initialize();
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let permits = Arc::new(tokio::sync::Semaphore::new(CONNECTIONS));
    while !*shutdown.borrow() {
        let permit = oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => break,
            permit = Arc::clone(&permits).acquire_owned() => {
                let Ok(permit) = permit else { break };
                permit
            }
        };
        let accepted = oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => break,
            accepted = listener.accept() => accepted,
        };
        let Ok((stream, _)) = accepted else { break };
        let (hyper_io, pump_io) = tokio::io::duplex(256 * 1024);
        let builder = Arc::clone(&builder);
        let service = TowerToHyperService::new(app.clone());
        let mut signal = shutdown.clone();
        let conn_guard = ActiveConnGuard::new(engine.clone(), track_connections);
        // The compio socket is not Send. This task stays on the runtime thread.
        compio::runtime::spawn(async move {
            let _permit = permit;
            let _conn_guard = conn_guard;
            let pump = crate::bridge::pump_tcp(stream, pump_io);
            let talk = oxcrawl_async::hyper_exec::serve_on_island(async move {
                let connection =
                    builder.serve_connection_with_upgrades(TokioIo::new(hyper_io), service);
                oxcrawl_async::pin!(connection);
                let result = oxcrawl_async::select! {
                    biased;
                    _ = async {
                        if !*signal.borrow() {
                            let _ = signal.changed().await;
                        }
                    } => {
                        connection.as_mut().graceful_shutdown();
                        connection.await
                    }
                    result = &mut connection => result,
                };
                if let Err(error) = result {
                    tracing::trace!(%error, "local MCP connection closed");
                }
            });
            oxcrawl_async::pin!(pump, talk);
            let _ = oxcrawl_async::select! {
                result = &mut pump => result,
                _ = &mut talk => {
                    // Hyper drops `hyper_io` as soon as a `Connection: close`
                    // response is written to the duplex buffer. Let `pump`
                    // finish flushing those bytes to the TCP socket.
                    match oxcrawl_async::timeout(Duration::from_secs(5), pump).await {
                        Ok(result) => result,
                        Err(_) => Ok(()),
                    }
                }
            };
        })
        .detach();
    }
    let _ = oxcrawl_async::timeout(
        Duration::from_secs(5),
        permits.acquire_many(CONNECTIONS as u32),
    )
    .await;
    if flush_on_shutdown && let Err(error) = engine.flush_stats().await {
        tracing::warn!(%error, "failed to flush runtime stats on shutdown");
    }
    Ok(bound)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};

    use super::*;
    use crate::bootstrap;

    #[test]
    fn healthz_with_connection_close_never_returns_empty_reply() {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr: SocketAddr = probe.local_addr().unwrap();
        drop(probe);

        let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let server_thread = std::thread::spawn(move || {
            let runtime = compio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let engine = bootstrap().await.unwrap();
                let server = LocalMcp::new(engine);
                let _ = ready_tx.send(());
                let _ = serve_mcp_http(addr, None, Vec::new(), server, shutdown_rx).await;
            });
        });
        ready_rx.recv().unwrap();

        // Wait until the compio listener is bound and accepting connections.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr).is_err() {
            assert!(std::time::Instant::now() < deadline, "server did not bind");
            std::thread::sleep(Duration::from_millis(20));
        }

        for trial in 0..100 {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request =
                format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            stream.write_all(request.as_bytes()).unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            assert!(
                response.starts_with("HTTP/1.1 200 OK\r\n"),
                "trial {trial} got unexpected response: {response:?}"
            );
            let (_, body) = response
                .split_once("\r\n\r\n")
                .unwrap_or_else(|| panic!("trial {trial} missing body separator: {response:?}"));
            let json: serde_json::Value = serde_json::from_str(body)
                .unwrap_or_else(|err| panic!("trial {trial} invalid json ({err}): {body:?}"));
            assert_eq!(json["status"], "ok", "trial {trial}: {json}");
        }

        let _ = shutdown_tx.send(true);
        server_thread.join().unwrap();
    }

    fn http_get(addr: SocketAddr, path: &str, token: Option<&str>) -> (u16, String) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
        if let Some(token) = token {
            request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (head, body) = response
            .split_once("\r\n\r\n")
            .unwrap_or_else(|| panic!("missing HTTP header separator: {response:?}"));
        let status = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .unwrap_or_else(|| panic!("invalid status line: {head:?}"));
        (status, body.to_owned())
    }

    fn start_fixture_origin() -> (SocketAddr, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                let Ok(mut stream) = stream else { break };
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                let body = "<html><body><h1>Fixture Page</h1><p>Hello world</p></body></html>";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        (addr, handle)
    }

    #[test]
    fn stats_and_metrics_persist_across_http_server_restarts() {
        let data_dir =
            std::env::temp_dir().join(format!("oxcrawl-local-http-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&data_dir);

        let (origin_addr, origin_handle) = start_fixture_origin();
        let ok_url = format!("http://{origin_addr}/ok");

        // --- First server lifecycle ---
        let probe1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr1: SocketAddr = probe1.local_addr().unwrap();
        drop(probe1);

        let (shutdown_tx1, shutdown_rx1) = oxcrawl_async::sync::watch::channel(false);
        let (ready_tx1, ready_rx1) = std::sync::mpsc::channel();
        let dir1 = data_dir.clone();
        let ok_url1 = ok_url.clone();
        let server1 = std::thread::spawn(move || {
            let runtime = compio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let engine = crate::bootstrap_with_data_dir(Some(dir1)).await.unwrap();
                let mut allow_local = crate::LocalPolicy::defaults();
                allow_local.allow_private_ips = true;
                let ok_query = crate::PageQuery::from_policy(
                    ok_url1,
                    crate::LocalFetchMode::Http,
                    10_000,
                    &allow_local,
                );
                let ok_page = crate::fetch_page(&engine, ok_query).await;
                assert!(ok_page.success, "fixture fetch failed: {ok_page:?}");

                let bad_query = crate::PageQuery::from_policy(
                    "file:///not-http".into(),
                    crate::LocalFetchMode::Http,
                    10_000,
                    &crate::LocalPolicy::defaults(),
                );
                let bad_page = crate::fetch_page(&engine, bad_query).await;
                assert!(!bad_page.success);

                engine.stats().record_crawl_start();
                engine.stats().record_crawl_page();

                let server = LocalMcp::new(engine);
                let _ = ready_tx1.send(());
                let _ = serve_mcp_http(
                    addr1,
                    Some("secret".into()),
                    Vec::new(),
                    server,
                    shutdown_rx1,
                )
                .await;
            });
        });
        ready_rx1.recv().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr1).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "server 1 did not bind"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        assert_eq!(http_get(addr1, "/stats", None).0, 401);
        let (code, stats_body1) = http_get(addr1, "/stats", Some("secret"));
        assert_eq!(code, 200);
        let stats1: serde_json::Value = serde_json::from_str(&stats_body1).unwrap();
        assert_eq!(stats1["fetch_total"], 2);
        assert_eq!(stats1["fetch_http_total"], 2);
        assert_eq!(stats1["fetch_success_total"], 1);
        assert_eq!(stats1["fetch_error_total"], 1);
        assert_eq!(stats1["crawl_total"], 1);
        assert_eq!(stats1["crawl_pages_total"], 1);
        assert_eq!(stats1["http_unauthorized_total"], 1);
        let bytes1 = stats1["fetch_markdown_bytes_total"].as_u64().unwrap();
        assert!(bytes1 > 0);
        let duration1 = stats1["fetch_duration_ms_total"].as_u64().unwrap();
        let reqs1 = stats1["http_requests_total"].as_u64().unwrap();
        assert!(reqs1 >= 2);

        let (code, metrics_body1) = http_get(addr1, "/metrics", Some("secret"));
        assert_eq!(code, 200);
        assert!(
            metrics_body1.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 1\n")
        );
        assert!(metrics_body1.contains("oxcrawl_local_fetch_results_total{outcome=\"error\"} 1\n"));

        let _ = shutdown_tx1.send(true);
        server1.join().unwrap();

        // --- Second server lifecycle (same data_dir) ---
        let probe2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2: SocketAddr = probe2.local_addr().unwrap();
        drop(probe2);

        let (shutdown_tx2, shutdown_rx2) = oxcrawl_async::sync::watch::channel(false);
        let (ready_tx2, ready_rx2) = std::sync::mpsc::channel();
        let (fetch_tx2, mut fetch_rx2) = oxcrawl_async::sync::watch::channel(false);
        let (fetched_tx2, fetched_rx2) = std::sync::mpsc::channel();
        let dir2 = data_dir.clone();
        let server2 = std::thread::spawn(move || {
            let runtime = compio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let engine = crate::bootstrap_with_data_dir(Some(dir2)).await.unwrap();
                let fetch_engine = engine.clone();
                compio::runtime::spawn(async move {
                    if fetch_rx2.changed().await.is_ok() && *fetch_rx2.borrow() {
                        let mut allow_local = crate::LocalPolicy::defaults();
                        allow_local.allow_private_ips = true;
                        let query = crate::PageQuery::from_policy(
                            ok_url,
                            crate::LocalFetchMode::Http,
                            10_000,
                            &allow_local,
                        );
                        let page = crate::fetch_page(&fetch_engine, query).await;
                        assert!(page.success);
                        let _ = fetched_tx2.send(());
                    }
                })
                .detach();
                let server = LocalMcp::new(engine);
                let _ = ready_tx2.send(());
                let _ = serve_mcp_http(
                    addr2,
                    Some("secret".into()),
                    Vec::new(),
                    server,
                    shutdown_rx2,
                )
                .await;
            });
        });
        ready_rx2.recv().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr2).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "server 2 did not bind"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        // Restored totals are visible immediately after restart.
        let (code, stats_body2) = http_get(addr2, "/stats", Some("secret"));
        assert_eq!(code, 200);
        let stats2: serde_json::Value = serde_json::from_str(&stats_body2).unwrap();
        assert_eq!(stats2["in_flight_fetches"], 0);
        assert_eq!(stats2["fetch_total"], 2);
        assert_eq!(stats2["fetch_http_total"], 2);
        assert_eq!(stats2["fetch_success_total"], 1);
        assert_eq!(stats2["fetch_error_total"], 1);
        assert_eq!(stats2["fetch_duration_ms_total"], duration1);
        assert_eq!(stats2["fetch_markdown_bytes_total"], bytes1);
        assert_eq!(stats2["crawl_total"], 1);
        assert_eq!(stats2["crawl_pages_total"], 1);
        assert_eq!(stats2["http_unauthorized_total"], 1);
        assert!(stats2["http_requests_total"].as_u64().unwrap() >= reqs1 + 2);

        let (code, metrics_body2) = http_get(addr2, "/metrics", Some("secret"));
        assert_eq!(code, 200);
        assert!(metrics_body2.contains("oxcrawl_local_fetches_in_flight 0\n"));
        assert!(metrics_body2.contains("oxcrawl_local_fetches_total{mode=\"http\"} 2\n"));
        assert!(
            metrics_body2.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 1\n")
        );
        assert!(metrics_body2.contains("oxcrawl_local_fetch_results_total{outcome=\"error\"} 1\n"));
        assert!(metrics_body2.contains(&format!(
            "oxcrawl_local_fetch_markdown_bytes_total {bytes1}\n"
        )));
        assert!(metrics_body2.contains("oxcrawl_local_crawls_total 1\n"));
        assert!(metrics_body2.contains("oxcrawl_local_crawl_pages_total 1\n"));
        assert!(metrics_body2.contains("oxcrawl_local_http_unauthorized_total 1\n"));

        // Perform new activity on the restarted server and verify increments.
        let _ = fetch_tx2.send(true);
        fetched_rx2.recv().unwrap();
        assert_eq!(http_get(addr2, "/stats", None).0, 401);

        let (code, stats_body3) = http_get(addr2, "/stats", Some("secret"));
        assert_eq!(code, 200);
        let stats3: serde_json::Value = serde_json::from_str(&stats_body3).unwrap();
        assert_eq!(stats3["fetch_total"], 3);
        assert_eq!(stats3["fetch_http_total"], 3);
        assert_eq!(stats3["fetch_success_total"], 2);
        assert_eq!(stats3["fetch_error_total"], 1);
        assert_eq!(stats3["fetch_markdown_bytes_total"], bytes1 * 2);
        assert_eq!(stats3["http_unauthorized_total"], 2);

        let (code, metrics_body3) = http_get(addr2, "/metrics", Some("secret"));
        assert_eq!(code, 200);
        assert!(metrics_body3.contains("oxcrawl_local_fetches_total{mode=\"http\"} 3\n"));
        assert!(
            metrics_body3.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 2\n")
        );
        assert!(metrics_body3.contains("oxcrawl_local_http_unauthorized_total 2\n"));

        let _ = shutdown_tx2.send(true);
        server2.join().unwrap();
        origin_handle.join().unwrap();
        let _ = std::fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn dedicated_metrics_listener_serves_unauthenticated_metrics_and_hides_mcp() {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr: SocketAddr = probe.local_addr().unwrap();
        drop(probe);

        let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = compio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let engine = bootstrap().await.unwrap();
                let _ = ready_tx.send(());
                let _ = serve_metrics_http(addr, engine, shutdown_rx).await;
            });
        });
        ready_rx.recv().unwrap();

        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(addr).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "metrics server did not bind"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        let (code, body) = http_get(addr, "/metrics", None);
        assert_eq!(code, 200);
        assert!(body.contains("oxcrawl_local_build_info{"));
        let (code, ready_body) = http_get(addr, "/readyz", None);
        assert_eq!(code, 200);
        assert!(ready_body.contains("\"status\":\"ready\""));
        assert_eq!(http_get(addr, "/stats", None).0, 404);
        assert_eq!(http_get(addr, "/mcp", None).0, 404);

        let _ = shutdown_tx.send(true);
        thread.join().unwrap();
    }
}
