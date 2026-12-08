//! Bounded task set for orchestration drains.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::stream::{FuturesUnordered, Stream, StreamExt};

use crate::task::{JoinError, JoinHandle, spawn};

type TaskFuture<T> =
    Pin<Box<dyn Future<Output = Result<(Id, T), (Id, JoinError)>> + Send + 'static>>;

/// Opaque task id for adaptive crawl tracking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Id(u64);

impl std::fmt::Display for Id {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Abort/track handle returned from [`JoinSet::spawn`].
#[derive(Debug, Clone, Copy)]
pub struct AbortHandle {
    id: Id,
}

impl AbortHandle {
    pub fn id(&self) -> Id {
        self.id
    }
}

/// Collects spawned orchestration tasks, similar to `tokio::task::JoinSet`.
pub struct JoinSet<T> {
    next_id: u64,
    tasks: FuturesUnordered<TaskFuture<T>>,
}

impl<T: 'static> Default for JoinSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: 'static> JoinSet<T> {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            tasks: FuturesUnordered::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Spawn `task` on the process orchestration runtime and track it.
    ///
    /// Tasks are `Send` so [`JoinSet`] can move across thread boundaries used by
    /// Axum handlers and `try_join!` supervisors.
    pub fn spawn<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
        T: Send,
    {
        let id = Id(self.next_id);
        self.next_id = self.next_id.wrapping_add(1).max(1);
        // Abort on drop so clearing the set cancels Tokio-island tasks the same
        // way dropping a Compio join handle does.
        let tracked = CancelOnDrop(Some(spawn(task)));
        self.tasks.push(Box::pin(async move {
            match tracked.join().await {
                Ok(value) => Ok((id, value)),
                Err(error) => Err((id, error)),
            }
        }));
        AbortHandle { id }
    }

    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        match self.tasks.next().await? {
            Ok((_id, value)) => Some(Ok(value)),
            Err((_id, error)) => Some(Err(error)),
        }
    }

    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinedError>> {
        match self.tasks.next().await? {
            Ok(pair) => Some(Ok(pair)),
            Err((id, error)) => Some(Err(JoinedError { id, error })),
        }
    }

    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        match Pin::new(&mut self.tasks).poll_next(&mut cx) {
            Poll::Ready(Some(Ok((_id, value)))) => Some(Ok(value)),
            Poll::Ready(Some(Err((_id, error)))) => Some(Err(error)),
            Poll::Ready(None) | Poll::Pending => None,
        }
    }

    pub fn abort_all(&mut self) {
        self.tasks = FuturesUnordered::new();
    }

    /// Drop tracked join futures and drain until the set is empty.
    ///
    /// Pending tasks are aborted when their join futures are dropped so channel
    /// teardown cancels in-flight page work on Compio and the Tokio island.
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }
}

/// Join failure that preserves a task id.
pub struct JoinedError {
    id: Id,
    error: JoinError,
}

impl JoinedError {
    pub fn id(&self) -> Id {
        self.id
    }

    pub fn is_panic(&self) -> bool {
        join_error_is_panic(&self.error)
    }
}

fn join_error_is_panic(error: &JoinError) -> bool {
    error.is_panic()
}

/// Aborts the inner join handle unless the task already completed.
struct CancelOnDrop<T>(Option<JoinHandle<T>>);

impl<T> CancelOnDrop<T> {
    async fn join(mut self) -> Result<T, JoinError> {
        let result = self.0.as_mut().expect("join handle present").await;
        self.0.take();
        result
    }
}

impl<T> Drop for CancelOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}
