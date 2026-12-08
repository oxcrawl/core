//! Task spawning for the process orchestration runtime.

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use pin_project_lite::pin_project;

use crate::orchestrator::RemoteState;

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

type BridgedRemote<T> = Arc<Mutex<RemoteState<T>>>;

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
        Bridged {
            remote: BridgedRemote<T>,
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
            JoinInnerProj::Bridged { remote } => poll_bridged(remote, cx),
        }
    }
}

fn poll_bridged<T>(remote: &BridgedRemote<T>, cx: &mut Context<'_>) -> Poll<Result<T, JoinError>> {
    let mut state = remote.lock().expect("orchestration mutex");
    match &*state {
        RemoteState::Pending { .. } => {
            if let RemoteState::Pending { waker } = &mut *state {
                *waker = Some(cx.waker().clone());
            }
            return Poll::Pending;
        }
        RemoteState::Aborted | RemoteState::Done | RemoteState::Detached => {
            return Poll::Ready(Err(JoinError::Cancelled));
        }
        RemoteState::Running(_) => {}
    }

    // Take the handle so a Ready result can move the panic payload without
    // overlapping borrows of `state`.
    let mut handle = match std::mem::replace(&mut *state, RemoteState::Done) {
        RemoteState::Running(handle) => handle,
        other => {
            *state = other;
            unreachable!("bridged poll only takes Running handles");
        }
    };
    match Pin::new(&mut handle).poll(cx) {
        Poll::Pending => {
            *state = RemoteState::Running(handle);
            Poll::Pending
        }
        Poll::Ready(Ok(value)) => {
            *state = RemoteState::Done;
            Poll::Ready(Ok(value))
        }
        Poll::Ready(Err(compio::runtime::JoinError::Cancelled)) => {
            *state = RemoteState::Aborted;
            Poll::Ready(Err(JoinError::Cancelled))
        }
        Poll::Ready(Err(compio::runtime::JoinError::Panicked(payload))) => {
            *state = RemoteState::Done;
            Poll::Ready(Err(JoinError::Panicked(payload)))
        }
    }
}

impl<T> JoinHandle<T> {
    pub(crate) fn from_bridge(remote: BridgedRemote<T>) -> Self {
        Self {
            inner: JoinInner::Bridged { remote },
        }
    }

    pub fn is_finished(&self) -> bool {
        match &self.inner {
            JoinInner::Compio { handle } => handle.is_finished(),
            JoinInner::Tokio { handle } => handle.is_finished(),
            JoinInner::Bridged { remote } => match &*remote.lock().expect("orchestration mutex") {
                RemoteState::Pending { .. } => false,
                RemoteState::Running(handle) => handle.is_finished(),
                RemoteState::Done | RemoteState::Detached | RemoteState::Aborted => true,
            },
        }
    }

    pub fn abort(self) {
        match self.inner {
            JoinInner::Compio { handle } => drop(handle),
            JoinInner::Tokio { handle } => handle.abort(),
            JoinInner::Bridged { remote } => {
                let mut state = remote.lock().expect("orchestration mutex");
                match std::mem::replace(&mut *state, RemoteState::Aborted) {
                    RemoteState::Running(handle) => drop(handle),
                    RemoteState::Pending { .. }
                    | RemoteState::Detached
                    | RemoteState::Aborted
                    | RemoteState::Done => {}
                }
            }
        }
    }

    pub fn detach(self) {
        match self.inner {
            JoinInner::Compio { handle } => handle.detach(),
            JoinInner::Tokio { handle } => drop(handle),
            JoinInner::Bridged { remote } => {
                let mut state = remote.lock().expect("orchestration mutex");
                match std::mem::replace(&mut *state, RemoteState::Detached) {
                    RemoteState::Running(handle) => {
                        handle.detach();
                    }
                    RemoteState::Pending { .. }
                    | RemoteState::Detached
                    | RemoteState::Aborted
                    | RemoteState::Done => {}
                }
            }
        }
    }
}

/// Spawn an orchestration task on the process runtime.
///
/// Prefers the current compio runtime. When the process orchestration bridge is
/// bound, call sites on the Tokio island enqueue onto that runtime. Otherwise
/// falls back to the excluded-client island so `#[tokio::test]` keeps working.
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
    } else if crate::orchestrator::is_bound() {
        crate::orchestrator::spawn_bridged(future).expect("orchestration bridge accepts jobs")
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
    if compio::runtime::Runtime::try_current().is_some() {
        spawn(future).detach();
    } else if crate::orchestrator::is_bound() {
        assert!(
            crate::orchestrator::spawn_detached_bridged(future),
            "orchestration bridge accepts detached jobs"
        );
    } else {
        spawn(future).detach();
    }
}
