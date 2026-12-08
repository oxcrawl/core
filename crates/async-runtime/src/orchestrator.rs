//! Process-wide bridge onto the compio orchestration runtime.
//!
//! Hyper handlers and other excluded-client work run on the Tokio island, where
//! `compio::runtime::Runtime::try_current()` is unset. Binding the bridge from
//! `#[compio::main]` lets those call sites schedule Admit/Fetch work back onto
//! the orchestration thread instead of the two-worker island.

use std::{
    future::Future,
    sync::{Arc, Mutex, OnceLock},
};

use tokio::sync::{mpsc, oneshot};

use crate::task::JoinHandle;

type Job = Box<dyn FnOnce() + Send>;

pub(crate) enum RemoteState {
    Pending,
    Running(compio::runtime::JoinHandle<()>),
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
    let (result_tx, result_rx) = oneshot::channel();
    let remote = Arc::new(Mutex::new(RemoteState::Pending));
    let remote_job = Arc::clone(&remote);
    if bridge
        .tx
        .send(Box::new(move || {
            let handle = compio::runtime::spawn(async move {
                let _ = result_tx.send(future.await);
            });
            let mut state = remote_job.lock().expect("orchestration mutex");
            match *state {
                RemoteState::Aborted => drop(handle),
                RemoteState::Detached => {
                    handle.detach();
                    *state = RemoteState::Detached;
                }
                RemoteState::Pending | RemoteState::Running(_) => {
                    *state = RemoteState::Running(handle);
                }
            }
        }))
        .is_err()
    {
        return None;
    }
    Some(JoinHandle::from_bridge(result_rx, remote))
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
