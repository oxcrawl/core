//! Bounded task set for orchestration drains.

use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex},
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
    slots: Vec<Arc<Mutex<Option<JoinHandle<T>>>>>,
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
            slots: Vec::new(),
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
        let slot = Arc::new(Mutex::new(Some(spawn(task))));
        self.slots.push(Arc::clone(&slot));
        self.tasks.push(Box::pin(async move {
            // Poll through the slot so abort_all can still take the handle.
            poll_fn(|cx| {
                let mut guard = slot.lock().expect("orchestration mutex");
                match guard.as_mut() {
                    None => Poll::Ready(Err((id, JoinError::Cancelled))),
                    Some(handle) => match Pin::new(handle).poll(cx) {
                        Poll::Ready(Ok(value)) => {
                            *guard = None;
                            Poll::Ready(Ok((id, value)))
                        }
                        Poll::Ready(Err(error)) => {
                            *guard = None;
                            Poll::Ready(Err((id, error)))
                        }
                        Poll::Pending => Poll::Pending,
                    },
                }
            })
            .await
        }));
        AbortHandle { id }
    }

    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        let result = match self.tasks.next().await? {
            Ok((_id, value)) => Some(Ok(value)),
            Err((_id, error)) => Some(Err(error)),
        };
        self.prune_slots();
        result
    }

    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinedError>> {
        let result = match self.tasks.next().await? {
            Ok(pair) => Some(Ok(pair)),
            Err((id, error)) => Some(Err(JoinedError { id, error })),
        };
        self.prune_slots();
        result
    }

    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        let result = match Pin::new(&mut self.tasks).poll_next(&mut cx) {
            Poll::Ready(Some(Ok((_id, value)))) => Some(Ok(value)),
            Poll::Ready(Some(Err((_id, error)))) => Some(Err(error)),
            Poll::Ready(None) | Poll::Pending => None,
        };
        if result.is_some() {
            self.prune_slots();
        }
        result
    }

    pub fn abort_all(&mut self) {
        for slot in &self.slots {
            if let Some(handle) = slot.lock().expect("orchestration mutex").take() {
                handle.abort();
            }
        }
        self.prune_slots();
    }

    /// Abort pending tasks, then drain joins until the set is empty.
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
        self.slots.clear();
    }

    fn prune_slots(&mut self) {
        self.slots
            .retain(|slot| slot.lock().expect("orchestration mutex").is_some());
    }

    #[cfg(test)]
    fn tracked_slots(&self) -> usize {
        self.slots.len()
    }
}

impl<T> Drop for JoinSet<T> {
    fn drop(&mut self) {
        // Tokio join handles detach on drop; abort so cancelled adaptive/batch
        // pages still tear down their fetch futures.
        for slot in &self.slots {
            if let Some(handle) = slot.lock().expect("orchestration mutex").take() {
                handle.abort();
            }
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
