//! HTML decode, tokenize, and selector work run here, off the Tokio workers.
//!
//! The permit lives inside the blocking task. Aborting the crawl task detaches
//! the job but does not free the slot early, so the cap still bounds CPU.

use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;

fn slots() -> &'static Arc<Semaphore> {
    static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SLOTS.get_or_init(|| {
        let n = std::env::var("CRAWL4RS_PARSE")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(2)
            })
            .max(1);
        Arc::new(Semaphore::new(n))
    })
}

pub async fn run<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let permit = slots()
        .clone()
        .acquire_owned()
        .await
        .expect("parse semaphore is open");
    execute(permit, work).await
}

/// Optional preview work never queues ahead of required parsing.
pub async fn try_run<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let permit = slots().clone().try_acquire_owned().ok()?;
    Some(execute(permit, work).await)
}
async fn execute<T: Send + 'static>(
    permit: tokio::sync::OwnedSemaphorePermit,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let joined = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await;
    match joined {
        Ok(value) => value,
        Err(err) => {
            if err.is_panic() {
                std::panic::resume_unwind(err.into_panic());
            }
            // The runtime shut down while the parser was still running.
            panic!("parse task cancelled: {err}");
        }
    }
}
