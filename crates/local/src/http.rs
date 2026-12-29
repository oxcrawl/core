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
    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<()>(CONNECTIONS);
    let mut active = 0usize;
    while !*shutdown.borrow() {
        oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(()) = done_rx.recv() => {
                active = active.saturating_sub(1);
            }
            accepted = listener.accept(), if active < CONNECTIONS => {
                let Ok((stream, _)) = accepted else { break };
                active += 1;
                let (hyper_io, pump_io) = tokio::io::duplex(256 * 1024);
                let builder = Arc::clone(&builder);
                let service = TowerToHyperService::new(app.clone());
                let mut signal = shutdown.clone();
                let done_tx = done_tx.clone();
                // The compio socket is not Send. This task stays on the runtime thread.
                compio::runtime::spawn(async move {
                    let pump = crate::bridge::pump_tcp(stream, pump_io);
                    let talk = oxcrawl_async::hyper_exec::serve_on_island(async move {
                        let connection = builder.serve_connection_with_upgrades(
                            TokioIo::new(hyper_io),
                            service,
                        );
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
                        _ = &mut talk => Ok(()),
                    };
                    let _ = done_tx.send(()).await;
                })
                .detach();
            }
        }
    }
    let drain = std::time::Instant::now() + Duration::from_secs(5);
    while active > 0 && std::time::Instant::now() < drain {
        oxcrawl_async::select! {
            Some(()) = done_rx.recv() => active = active.saturating_sub(1),
            _ = oxcrawl_async::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    Ok(bound)
}
