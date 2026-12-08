//! Bounded task set for orchestration drains.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::future::{AbortHandle as TaskAbortHandle, Abortable};
use futures_util::stream::{FuturesUnordered, Stream, StreamExt};

use crate::task::{JoinError, spawn};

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
    aborts: HashMap<Id, TaskAbortHandle>,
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
            aborts: HashMap::new(),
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
        let (abort, registration) = TaskAbortHandle::new_pair();
        let handle = spawn(Abortable::new(task, registration));
        self.aborts.insert(id, abort);
        // Keep the join handle until cancellation has dropped the task future.
        self.tasks.push(Box::pin(async move {
            match handle.await {
                Ok(Ok(value)) => Ok((id, value)),
                Ok(Err(_)) => Err((id, JoinError::Cancelled)),
                Err(error) => Err((id, error)),
            }
        }));
        AbortHandle { id }
    }

    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        self.join_next_with_id()
            .await
            .map(|result| result.map(|(_, value)| value).map_err(|error| error.error))
    }

    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinedError>> {
        let result = self.tasks.next().await?;
        Some(self.finish(result))
    }

    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        match Pin::new(&mut self.tasks).poll_next(&mut cx) {
            Poll::Ready(Some(result)) => Some(
                self.finish(result)
                    .map(|(_, value)| value)
                    .map_err(|error| error.error),
            ),
            Poll::Ready(None) | Poll::Pending => None,
        }
    }

    fn finish(&mut self, result: Result<(Id, T), (Id, JoinError)>) -> Result<(Id, T), JoinedError> {
        match result {
            Ok((id, value)) => {
                self.aborts.remove(&id);
                Ok((id, value))
            }
            Err((id, error)) => {
                self.aborts.remove(&id);
                Err(JoinedError { id, error })
            }
        }
    }

    pub fn abort_all(&mut self) {
        for abort in self.aborts.values() {
            abort.abort();
        }
    }

    /// Abort pending tasks, then drain joins until the set is empty.
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    #[cfg(test)]
    fn tracked_slots(&self) -> usize {
        self.aborts.len()
    }
}

impl<T> Drop for JoinSet<T> {
    fn drop(&mut self) {
        // Tokio join handles detach on drop, so signal the running futures as well.
        for abort in self.aborts.values() {
            abort.abort();
        }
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
        self.error.is_panic()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::sleep;
    use std::time::Duration;

    #[crate::test]
    async fn join_next_prunes_completed_slots() {
        let mut set = JoinSet::new();
        for value in 0..16u8 {
            set.spawn(async move { value });
        }
        assert_eq!(set.tracked_slots(), 16);
        let mut seen = 0;
        while set.join_next().await.is_some() {
            seen += 1;
        }
        assert_eq!(seen, 16);
        assert_eq!(set.tracked_slots(), 0);
        assert!(set.is_empty());
    }

    #[crate::test]
    async fn abort_all_clears_slots_after_drain() {
        let mut set = JoinSet::new();
        set.spawn(async {
            sleep(Duration::from_secs(60)).await;
            1u8
        });
        set.spawn(async {
            sleep(Duration::from_secs(60)).await;
            2u8
        });
        assert_eq!(set.tracked_slots(), 2);
        set.shutdown().await;
        assert_eq!(set.tracked_slots(), 0);
        assert!(set.is_empty());
    }
}
