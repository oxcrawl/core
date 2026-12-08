//! Task spawning for the process orchestration runtime.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use pin_project_lite::pin_project;

/// Error from a failed orchestration task.
#[derive(Debug)]
pub enum JoinError {
    Cancelled,
    Panicked(Box<dyn std::any::Any + Send + 'static>),
}

impl JoinError {
    pub fn is_panic(&self) -> bool {
        matches!(self, Self::Panicked(_))
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    pub fn into_panic(self) -> Box<dyn std::any::Any + Send + 'static> {
        match self {
            Self::Panicked(payload) => payload,
            Self::Cancelled => Box::new("task cancelled"),
        }
    }
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("task was cancelled"),
            Self::Panicked(_) => f.write_str("task panicked"),
        }
    }
}

impl std::error::Error for JoinError {}

pin_project! {
    /// Join handle that can come from the compio orchestrator or the Tokio island.
    pub struct JoinHandle<T> {
        #[pin]
        inner: JoinInner<T>,
    }
}

pin_project! {
    #[project = JoinInnerProj]
    enum JoinInner<T> {
        Compio {
            #[pin]
            handle: compio::runtime::JoinHandle<T>,
        },
        Tokio {
            #[pin]
            handle: tokio::task::JoinHandle<T>,
        },
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project().inner.project() {
            JoinInnerProj::Compio { handle } => match handle.poll(cx) {
                Poll::Ready(Ok(value)) => Poll::Ready(Ok(value)),
                Poll::Ready(Err(compio::runtime::JoinError::Cancelled)) => {
                    Poll::Ready(Err(JoinError::Cancelled))
                }
                Poll::Ready(Err(compio::runtime::JoinError::Panicked(payload))) => {
                    Poll::Ready(Err(JoinError::Panicked(payload)))
                }
                Poll::Pending => Poll::Pending,
            },
            JoinInnerProj::Tokio { handle } => match handle.poll(cx) {
                Poll::Ready(Ok(value)) => Poll::Ready(Ok(value)),
                Poll::Ready(Err(error)) if error.is_cancelled() => {
                    Poll::Ready(Err(JoinError::Cancelled))
                }
                Poll::Ready(Err(error)) if error.is_panic() => {
                    Poll::Ready(Err(JoinError::Panicked(error.into_panic())))
                }
                Poll::Ready(Err(_)) => Poll::Ready(Err(JoinError::Cancelled)),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

impl<T> JoinHandle<T> {
    pub fn is_finished(&self) -> bool {
        match &self.inner {
            JoinInner::Compio { handle } => handle.is_finished(),
            JoinInner::Tokio { handle } => handle.is_finished(),
        }
    }

    pub fn abort(self) {
        match self.inner {
            JoinInner::Compio { handle } => drop(handle),
            JoinInner::Tokio { handle } => handle.abort(),
        }
    }

    pub fn detach(self) {
        match self.inner {
            JoinInner::Compio { handle } => handle.detach(),
            JoinInner::Tokio { handle } => drop(handle),
        }
    }
}

/// Spawn an orchestration task on the process runtime.
///
/// Prefers the current compio runtime. When called from `#[tokio::test]` or other
/// Tokio contexts, falls back to the excluded-client island so unit tests keep working.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if compio::runtime::Runtime::try_current().is_some() {
        JoinHandle {
            inner: JoinInner::Compio {
                handle: compio::runtime::spawn(future),
            },
        }
    } else {
        crate::island::initialize();
        JoinHandle {
            inner: JoinInner::Tokio {
                handle: crate::island::handle().spawn(future),
            },
        }
    }
}

/// Spawn an orchestration task and detach it so dropping the handle cannot cancel it.
pub fn spawn_detached<F>(future: F)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    spawn(future).detach();
}
