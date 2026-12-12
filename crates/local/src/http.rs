//! Loopback Streamable HTTP MCP.
//!
//! Accept uses the io_uring ingress, or a compio listener when the local
//! engine is on the polling driver. Hyper still runs on the Tokio island.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use oxcrawl_fetch_uring::{RingStreamConnection, RingStreamIngress, STREAM_INGRESS_CONNECTIONS};

use crate::LocalMcp;
use crate::app::mcp_router;

/// Serves `/mcp` until `shutdown` is set.
pub async fn serve_mcp_http(
    addr: SocketAddr,
    token: Option<String>,
    server: LocalMcp,
    shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    if server.polling_accept() {
        return serve_polling(addr, token, server, shutdown).await;
    }
    let app = mcp_router(server, token);
    let ingress = RingStreamIngress::start(addr)?;
    let bound = ingress.local_addr();
    eprintln!("oxcrawl-local listening on http://{bound}/mcp");
    serve_ingress(ingress, app, shutdown).await?;
    Ok(bound)
}

async fn serve_polling(
    addr: SocketAddr,
    token: Option<String>,
    server: LocalMcp,
    mut shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let listener = compio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    eprintln!("oxcrawl-local listening on http://{bound}/mcp");
    let app = mcp_router(server, token);
    oxcrawl_async::island::initialize();
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<()>(STREAM_INGRESS_CONNECTIONS);
    let mut active = 0usize;
    while !*shutdown.borrow() {
        oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(()) = done_rx.recv() => {
                active = active.saturating_sub(1);
            }
            accepted = listener.accept(), if active < STREAM_INGRESS_CONNECTIONS => {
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

async fn serve_ingress(
    mut ingress: RingStreamIngress,
    app: Router,
    mut shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    oxcrawl_async::island::initialize();
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let mut connections = oxcrawl_async::JoinSet::new();
    while !*shutdown.borrow() {
        oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "local MCP connection task failed");
                }
            }
            stream = ingress.accept(), if connections.len() < STREAM_INGRESS_CONNECTIONS => {
                let Some(RingStreamConnection { io, mut closed }) = stream else { break };
                let builder = Arc::clone(&builder);
                let service = TowerToHyperService::new(app.clone());
                let mut signal = shutdown.clone();
                connections.spawn(async move {
                    oxcrawl_async::hyper_exec::serve_on_island(async move {
                        let connection = builder.serve_connection_with_upgrades(TokioIo::new(io), service);
                        oxcrawl_async::pin!(connection);
                        let result = oxcrawl_async::select! {
                            biased;
                            _ = &mut closed => return,
                            _ = async {
                                if !*signal.borrow() {
                                    let _ = signal.changed().await;
                                }
                            } => {
                                connection.as_mut().graceful_shutdown();
                                oxcrawl_async::select! {
                                    result = &mut connection => result,
                                    _ = &mut closed => return,
                                }
                            }
                            result = &mut connection => result,
                        };
                        if let Err(error) = result {
                            tracing::trace!(%error, "local MCP connection closed");
                        }
                    })
                    .await;
                });
            }
        }
    }
    ingress.stop_accepting();
    let drain = Duration::from_secs(5);
    match oxcrawl_async::timeout(drain, async {
        while connections.join_next().await.is_some() {}
        ingress.join().await
    })
    .await
    {
        Ok(result) => result,
        Err(_) => {
            ingress.cancel();
            connections.shutdown().await;
            ingress.join().await
        }
    }
}
