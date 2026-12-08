//! Hyper executor that schedules connection tasks on the Tokio island.
//!
//! Accept still happens on the custom ring. Each accepted duplex is served on
//! the island so `TokioIo` / `TokioTimer` keep working without a process-wide
//! Tokio orchestration runtime.

use std::future::Future;

use crate::island;

/// Hyper executor backed by the excluded-client Tokio island.
#[derive(Clone, Copy, Debug, Default)]
pub struct IslandExecutor;

impl<F> hyper::rt::Executor<F> for IslandExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        // Dropping a Tokio JoinHandle detaches the task; do not await it here.
        drop(island::handle().spawn(fut));
    }
}

/// Run a Hyper connection future on the Tokio island and await it from compio.
pub async fn serve_on_island<F, T>(future: F) -> T
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    island::spawn(future).await
}
