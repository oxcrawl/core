//! Copy bytes between a compio socket and the in-memory duplex Hyper already uses.
//!
//! The socket stays on the compio runtime. Hyper runs on the existing Tokio island
//! and never receives a Tokio socket.

use std::future::poll_fn;
use std::io::{self, ErrorKind};
use std::pin::Pin;

use compio::io::{AsyncRead as CompioRead, AsyncWriteExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Pumps a compio TCP connection and one half of a memory duplex.
pub(crate) async fn pump_tcp(
    mut stream: compio::net::TcpStream,
    duplex: tokio::io::DuplexStream,
) -> io::Result<()> {
    pump(&mut stream, duplex).await
}

/// Moves bytes one socket operation at a time. The polling driver keeps the
/// socket in a thread-local cell, so a read and a write cannot be in flight
/// together.
async fn pump<S>(stream: &mut S, duplex: tokio::io::DuplexStream) -> io::Result<()>
where
    S: CompioRead + AsyncWriteExt + Unpin,
{
    let (mut duplex_read, mut duplex_write) = tokio::io::split(duplex);
    let mut peer_closed = false;
    loop {
        let mut from_duplex = vec![0u8; 16 * 1024];
        oxcrawl_async::select! {
            biased;
            read = read_duplex(&mut duplex_read, &mut from_duplex) => {
                let read = read?;
                if read == 0 {
                    let _ = stream.shutdown().await;
                    return Ok(());
                }
                let written = stream.write_all(from_duplex[..read].to_vec()).await;
                written.0?;
            }
            read = stream.read(vec![0u8; 16 * 1024]), if !peer_closed => {
                let buf = read.1;
                let read = read.0?;
                if read == 0 {
                    peer_closed = true;
                    let _ = poll_fn(|cx| Pin::new(&mut duplex_write).poll_shutdown(cx)).await;
                } else {
                    write_all(&mut duplex_write, &buf[..read]).await?;
                }
            }
        }
    }
}

async fn read_duplex(
    duplex: &mut tokio::io::ReadHalf<tokio::io::DuplexStream>,
    buf: &mut [u8],
) -> io::Result<usize> {
    poll_fn(|cx| {
        let mut read_buf = ReadBuf::new(buf);
        match Pin::new(&mut *duplex).poll_read(cx, &mut read_buf) {
            std::task::Poll::Pending => std::task::Poll::Pending,
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Ok(read_buf.filled().len())),
            std::task::Poll::Ready(Err(error)) => std::task::Poll::Ready(Err(error)),
        }
    })
    .await
}

async fn write_all(
    duplex: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>,
    mut data: &[u8],
) -> io::Result<()> {
    while !data.is_empty() {
        let written = poll_fn(|cx| Pin::new(&mut *duplex).poll_write(cx, data)).await?;
        if written == 0 {
            return Err(io::Error::new(ErrorKind::WriteZero, "duplex closed"));
        }
        data = &data[written..];
    }
    poll_fn(|cx| Pin::new(&mut *duplex).poll_flush(cx)).await
}
