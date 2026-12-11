//! Loopback HTTP MCP for macOS and Windows.
//!
//! Accept uses the standard library listener. The connection is driven with
//! hyper on a dedicated thread so the call site does not open a Tokio socket.

use std::io::ErrorKind;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use hyper::rt::ReadBufCursor;
use hyper_util::service::TowerToHyperService;

#[cfg(not(target_os = "linux"))]
use std::net::SocketAddr;
#[cfg(not(target_os = "linux"))]
use std::sync::Arc;
#[cfg(not(target_os = "linux"))]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[cfg(not(target_os = "linux"))]
use crate::LocalMcp;
#[cfg(not(target_os = "linux"))]
use crate::app::mcp_router;

#[cfg(not(target_os = "linux"))]
const MAX_CONNECTIONS: usize = 64;

struct BlockingIo {
    stream: std::net::TcpStream,
}

impl hyper::rt::Read for BlockingIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        mut buf: ReadBufCursor<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        let max = buf.remaining().min(8192);
        if max == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut tmp = [0u8; 8192];
        match std::io::Read::read(&mut self.as_mut().get_mut().stream, &mut tmp[..max]) {
            Ok(0) => Poll::Ready(Ok(())),
            Ok(read) => {
                buf.put_slice(&tmp[..read]);
                Poll::Ready(Ok(()))
            }
            Err(error)
                if error.kind() == ErrorKind::Interrupted
                    || error.kind() == ErrorKind::WouldBlock =>
            {
                Poll::Pending
            }
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

impl hyper::rt::Write for BlockingIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        match std::io::Write::write(&mut self.as_mut().get_mut().stream, buf) {
            Ok(written) => Poll::Ready(Ok(written)),
            Err(error)
                if error.kind() == ErrorKind::Interrupted
                    || error.kind() == ErrorKind::WouldBlock =>
            {
                Poll::Pending
            }
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        match std::io::Write::flush(&mut self.as_mut().get_mut().stream) {
            Ok(()) => Poll::Ready(Ok(())),
            Err(error)
                if error.kind() == ErrorKind::Interrupted
                    || error.kind() == ErrorKind::WouldBlock =>
            {
                Poll::Pending
            }
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        let _ = self.get_mut().stream.shutdown(std::net::Shutdown::Write);
        Poll::Ready(Ok(()))
    }
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let waker = std::task::Waker::noop();
    let mut context = Context::from_waker(waker);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::sleep(Duration::from_millis(1)),
        }
    }
}

pub(crate) fn drive_connection(stream: std::net::TcpStream, app: Router) {
    let _ = stream.set_nonblocking(true);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    crawl4rs_async::island::initialize();
    let _entered = crawl4rs_async::island::handle().enter();
    let connection = hyper::server::conn::http1::Builder::new()
        .serve_connection(BlockingIo { stream }, TowerToHyperService::new(app));
    if let Err(error) = block_on(connection) {
        tracing::trace!(%error, "local MCP connection closed");
    }
}

#[cfg(not(target_os = "linux"))]
pub async fn serve_mcp_http(
    addr: SocketAddr,
    token: Option<String>,
    server: LocalMcp,
    mut shutdown: crawl4rs_async::sync::watch::Receiver<bool>,
) -> std::io::Result<SocketAddr> {
    let listener = std::net::TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let bound = listener.local_addr()?;
    eprintln!("oxcrawl-local listening on http://{bound}/mcp");
    let app = mcp_router(server, token);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let accept = std::thread::Builder::new()
        .name("oxcrawl-local-listen".into())
        .spawn(move || {
            accept_loop(listener, app, stop_flag);
            let _ = done_tx.send(());
        })
        .map_err(std::io::Error::other)?;
    loop {
        if *shutdown.borrow() || done_rx.try_recv().is_ok() {
            break;
        }
        crawl4rs_async::select! {
            biased;
            result = shutdown.changed() => {
                if result.is_ok() {
                    break;
                }
            }
            _ = crawl4rs_async::sleep(Duration::from_millis(200)) => {}
        }
    }
    stop.store(true, Ordering::Relaxed);
    let _ = accept.join();
    Ok(bound)
}

#[cfg(not(target_os = "linux"))]
fn accept_loop(listener: std::net::TcpListener, app: Router, stop: Arc<AtomicBool>) {
    let active = Arc::new(AtomicUsize::new(0));
    while !stop.load(Ordering::Relaxed) {
        match listener.accept() {
            Ok((stream, _)) => {
                if active.load(Ordering::Relaxed) >= MAX_CONNECTIONS {
                    drop(stream);
                    continue;
                }
                active.fetch_add(1, Ordering::Relaxed);
                let app = app.clone();
                let count = Arc::clone(&active);
                if std::thread::Builder::new()
                    .name("oxcrawl-local-conn".into())
                    .spawn(move || {
                        struct Release(Arc<AtomicUsize>);
                        impl Drop for Release {
                            fn drop(&mut self) {
                                self.0.fetch_sub(1, Ordering::Relaxed);
                            }
                        }
                        let _release = Release(count);
                        drive_connection(stream, app);
                    })
                    .is_err()
                {
                    active.fetch_sub(1, Ordering::Relaxed);
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => {
                tracing::warn!(%error, "local MCP accept failed");
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_http_writes_a_response() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = Router::new().route("/mcp", axum::routing::get(|| async { "pong" }));
        std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            drive_connection(stream, app);
        });
        let mut client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let _ = client.set_read_timeout(Some(Duration::from_secs(5)));
        std::io::Write::write_all(
            &mut client,
            b"GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
        let mut body = Vec::new();
        let _ = std::io::Read::read_to_end(&mut client, &mut body);
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("200"), "{text}");
        assert!(text.contains("pong"), "{text}");
    }
}
