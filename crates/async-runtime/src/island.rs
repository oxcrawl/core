//! Bounded Tokio island for excluded third-party transports.
//!
//! TiKV, S3 (`object_store`), Redis, CDP WebSocket, and hyper-rustls wire/webhook
//! clients keep their upstream Tokio transports. Call sites schedule that work
//! through this island so the process orchestration runtime can stay on compio
//! without claiming those transports as io_uring-certified.

use std::{
    future::Future,
    sync::{Arc, OnceLock},
    thread,
};

use tokio::runtime::{Builder, Handle, Runtime};

struct Island {
    handle: Handle,
    // Keep the runtime alive for the process lifetime.
    _runtime: Arc<Runtime>,
}

static ISLAND: OnceLock<Island> = OnceLock::new();

fn island() -> &'static Island {
    ISLAND.get_or_init(|| {
        let runtime = Builder::new_multi_thread()
            .thread_name("oxcrawl-island")
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("Tokio island runtime");
        let runtime = Arc::new(runtime);
        let handle = runtime.handle().clone();
        // Park a steward thread that owns nothing beyond keeping semantics clear
        // for operators inspecting thread lists; the Arc keeps the runtime alive.
        let steward = Arc::clone(&runtime);
        thread::Builder::new()
            .name("oxcrawl-island-steward".into())
            .spawn(move || {
                steward.block_on(std::future::pending::<()>());
            })
            .expect("Tokio island steward");
        Island {
            handle,
            _runtime: runtime,
        }
    })
}

/// Ensure the excluded-client island is running.
pub fn initialize() {
    let _ = island();
}

/// Handle for scheduling excluded-client futures.
pub fn handle() -> Handle {
    island().handle.clone()
}

/// Spawn work onto the Tokio island and await its result from any runtime.
///
/// Dropping the returned future aborts the island task so cancelled pages,
/// browser fetches, and Hyper connections do not keep running after the caller
/// gives up.
pub async fn spawn<F, T>(future: F) -> T
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);
    impl<T> Drop for AbortOnDrop<T> {
        fn drop(&mut self) {
            if let Some(handle) = self.0.take() {
                handle.abort();
            }
        }
    }
    impl<T> Future for AbortOnDrop<T> {
        type Output = Result<T, tokio::task::JoinError>;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            let handle = self.0.as_mut().expect("island join handle present");
            let ready = std::pin::Pin::new(handle).poll(cx);
            if ready.is_ready() {
                self.0.take();
            }
            ready
        }
    }

    let mut join = AbortOnDrop(Some(handle().spawn(future)));
    match (&mut join).await {
        Ok(value) => value,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => panic!("Tokio island task cancelled"),
    }
}

/// Run a future to completion on the island from synchronous code.
pub fn block_on<F: Future>(future: F) -> F::Output {
    handle().block_on(future)
}

/// Run `f` while the Tokio island runtime is entered.
pub fn with_entered<R>(f: impl FnOnce() -> R) -> R {
    let _guard = island().handle.enter();
    f()
}
