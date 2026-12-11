//! Loopback Streamable HTTP MCP. Accept stays on the io_uring ingress.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::Router;
use crawl4rs_fetch_uring::{RingStreamConnection, RingStreamIngress, STREAM_INGRESS_CONNECTIONS};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;

use crate::LocalMcp;
use crate::app::mcp_router;

/// Serves `/mcp` until `shutdown` is set.
pub async fn serve_mcp_http(
    addr: SocketAddr,
    token: Option<String>,
    server: LocalMcp,
    shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let app = mcp_router(server, token);
    let ingress = RingStreamIngress::start(addr)?;
    let bound = ingress.local_addr();
    eprintln!("oxcrawl-local listening on http://{bound}/mcp");
    serve_ingress(ingress, app, shutdown).await?;
    Ok(bound)
}

async fn serve_ingress(
    mut ingress: RingStreamIngress,
    app: Router,
    mut shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    crawl4rs_async::island::initialize();
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(10));
    builder.http2().max_concurrent_streams(64);
    let builder = Arc::new(builder);
    let mut connections = crawl4rs_async::JoinSet::new();
    while !*shutdown.borrow() {
        crawl4rs_async::select! {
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
                    crawl4rs_async::hyper_exec::serve_on_island(async move {
                        let connection = builder.serve_connection_with_upgrades(TokioIo::new(io), service);
                        crawl4rs_async::pin!(connection);
                        let result = crawl4rs_async::select! {
                            biased;
                            _ = &mut closed => return,
                            _ = async {
                                if !*signal.borrow() {
                                    let _ = signal.changed().await;
                                }
                            } => {
                                connection.as_mut().graceful_shutdown();
                                crawl4rs_async::select! {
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
    match crawl4rs_async::timeout(drain, async {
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
