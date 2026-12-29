//! Loopback Streamable HTTP MCP.
//!
//! Accept uses a compio listener. Hyper still runs on the Tokio island.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;

use crate::LocalMcp;
use crate::app::mcp_router;

const CONNECTIONS: usize = 64;

/// Serves `/mcp` until `shutdown` is set.
pub async fn serve_mcp_http(
    addr: SocketAddr,
    token: Option<String>,
    allowed_hosts: Vec<String>,
    server: LocalMcp,
    shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    serve_polling(addr, token, allowed_hosts, server, shutdown).await
}

async fn serve_polling(
    addr: SocketAddr,
    token: Option<String>,
    allowed_hosts: Vec<String>,
    server: LocalMcp,
    mut shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let listener = compio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    eprintln!("oxcrawl-local listening on http://{bound}/mcp");
    let app = mcp_router(server, token, allowed_hosts);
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
        // The compio socket is not Send. This task stays on the runtime thread.
        compio::runtime::spawn(async move {
            let _permit = permit;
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
}
