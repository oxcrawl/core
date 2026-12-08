//! Process signal helpers for worker supervision.

use std::io;

#[cfg(feature = "compio-runtime")]
pub async fn ctrl_c() -> io::Result<()> {
    compio::signal::ctrl_c().await
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub async fn ctrl_c() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(unix)]
pub mod unix {
    use std::io;

    #[derive(Debug, Clone, Copy)]
    pub struct SignalKind(i32);

    impl SignalKind {
        pub fn terminate() -> Self {
            Self(libc::SIGTERM)
        }

        pub fn user_defined2() -> Self {
            Self(libc::SIGUSR2)
        }

        pub fn as_raw(self) -> i32 {
            self.0
        }
    }

    /// One-shot wait for the given signal.
    #[cfg(feature = "compio-runtime")]
    pub async fn signal(kind: SignalKind) -> io::Result<()> {
        compio::signal::unix::signal(kind.as_raw()).await
    }

    #[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
    pub async fn signal(kind: SignalKind) -> io::Result<()> {
        let mut signals = tokio::signal::unix::signal(match kind.as_raw() {
            value if value == libc::SIGTERM => tokio::signal::unix::SignalKind::terminate(),
            value if value == libc::SIGUSR2 => tokio::signal::unix::SignalKind::user_defined2(),
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unsupported signal {other}"),
                ));
            }
        })?;
        signals.recv().await;
        Ok(())
    }
}
