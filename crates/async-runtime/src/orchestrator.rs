//! Process-wide bridge onto the compio orchestration runtime.
//!
//! Hyper handlers and other excluded-client work run on the Tokio island, where
//! `compio::runtime::Runtime::try_current()` is unset. Binding the bridge from
//! `#[compio::main]` lets those call sites schedule Admit/Fetch work back onto
//! the orchestration thread instead of the two-worker island.

use std::{
    future::Future,
    sync::{Arc, Mutex, OnceLock},
    task::Waker,
};

use tokio::sync::mpsc;

use crate::task::JoinHandle;

type Job = Box<dyn FnOnce() + Send>;

/// Remote abort/detach/join state for a bridged orchestration task.
pub(crate) enum RemoteState<T> {
    Pending {
        waker: Option<Waker>,
    },
    Running(compio::runtime::JoinHandle<T>),
    /// Join already observed a terminal result.
    Done,
    Detached,
    Aborted,
}

struct Bridge {
    tx: mpsc::UnboundedSender<Job>,
}

static BRIDGE: OnceLock<Bridge> = OnceLock::new();

/// Bind the current compio runtime as the process orchestration target.
///
/// Call once from the worker entry before serving traffic. Subsequent
/// [`crate::spawn`] calls from the Tokio island enqueue onto this runtime.
pub fn bind() {
    if BRIDGE.get().is_some() {
        return;
    }
    if compio::runtime::Runtime::try_current().is_none() {
        return;
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
    if BRIDGE.set(Bridge { tx }).is_err() {
        return;
    }
    // Drain on the orchestration thread; each job re-enters local spawn.
    compio::runtime::spawn(async move {
        while let Some(job) = rx.recv().await {
            job();
        }
    })
    .detach();
}

pub(crate) fn is_bound() -> bool {
    BRIDGE.get().is_some()
}

pub(crate) fn spawn_bridged<F>(future: F) -> Option<JoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let bridge = BRIDGE.get()?;
    let remote = Arc::new(Mutex::new(RemoteState::Pending { waker: None }));
    let remote_job = Arc::clone(&remote);
    if bridge
        .tx
        .send(Box::new(move || {
            let handle = compio::runtime::spawn(future);
            let mut state = remote_job.lock().expect("orchestration mutex");
            match std::mem::replace(&mut *state, RemoteState::Done) {
                RemoteState::Aborted => {
                    drop(handle);
                    *state = RemoteState::Aborted;
                }
                RemoteState::Detached => {
                    handle.detach();
                    *state = RemoteState::Detached;
                }
                RemoteState::Pending { waker } => {
                    *state = RemoteState::Running(handle);
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
                RemoteState::Running(previous) => {
                    // Only one installer should run per remote; keep the first task.
                    drop(handle);
                    *state = RemoteState::Running(previous);
                }
                RemoteState::Done => {
                    drop(handle);
                    *state = RemoteState::Done;
                }
            }
        }))
        .is_err()
    {
        return None;
    }
    Some(JoinHandle::from_bridge(remote))
}

pub(crate) fn spawn_detached_bridged<F>(future: F) -> bool
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let Some(bridge) = BRIDGE.get() else {
        return false;
    };
    bridge
        .tx
        .send(Box::new(move || {
            compio::runtime::spawn(async move {
                future.await;
            })
            .detach();
        }))
        .is_ok()
}
