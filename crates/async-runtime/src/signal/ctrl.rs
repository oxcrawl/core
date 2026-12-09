//! Interrupt wait for worker supervision.

use std::io;

#[cfg(feature = "compio-runtime")]
pub async fn ctrl_c() -> io::Result<()> {
    compio::signal::ctrl_c().await
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn ctrl_c() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}
