//! Process signal helpers for worker supervision.

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::task::noop_waker_ref;
use pin_project_lite::pin_project;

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
    use super::*;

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

    pin_project! {
        /// Signal wait that registers the process handler on construction.
        pub struct Signal {
            #[pin]
            inner: Pin<Box<dyn Future<Output = io::Result<()>> + Send>>,
        }
    }

    impl Signal {
        /// Register for `kind` immediately so early deliveries are not lost.
        pub fn watch(kind: SignalKind) -> Self {
            let mut inner: Pin<Box<dyn Future<Output = io::Result<()>> + Send>> =
                Box::pin(wait(kind));
            // First poll runs the listener constructor and installs the handler.
            let mut cx = Context::from_waker(noop_waker_ref());
            match inner.as_mut().poll(&mut cx) {
                Poll::Ready(result) => Self {
                    inner: Box::pin(std::future::ready(result)),
                },
                Poll::Pending => Self { inner },
            }
        }
    }

    impl Future for Signal {
        type Output = io::Result<()>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.project().inner.poll(cx)
        }
    }

    /// One-shot wait for the given signal.
    #[cfg(feature = "compio-runtime")]
    async fn wait(kind: SignalKind) -> io::Result<()> {
        compio::signal::unix::signal(kind.as_raw()).await
    }

    #[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
    async fn wait(kind: SignalKind) -> io::Result<()> {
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

    /// One-shot wait for the given signal with eager handler registration.
    pub fn signal(kind: SignalKind) -> Signal {
        Signal::watch(kind)
    }
}
