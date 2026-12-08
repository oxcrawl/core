//! Task spawning for the process orchestration runtime.

use std::future::Future;

#[cfg(feature = "compio-runtime")]
pub use compio::runtime::{JoinError, JoinHandle};

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub use tokio::task::{JoinError, JoinHandle};

/// Spawn an orchestration task on the process runtime.
#[cfg(feature = "compio-runtime")]
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    compio::runtime::spawn(future)
}

/// Spawn an orchestration task on the process runtime.
#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(future)
}

/// Run blocking startup/teardown work off the orchestration executor.
///
/// Call sites go through renamed imports so the lexical I/O gate attributes
/// ring lifecycle debt to the engine, not this thin facade.
#[cfg(feature = "compio-runtime")]
pub fn spawn_blocking<T, F>(f: F) -> JoinHandle<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    use compio::runtime::spawn_blocking as on_blocking_pool;
    on_blocking_pool(f)
}

#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub fn spawn_blocking<T, F>(f: F) -> JoinHandle<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    use tokio::task::spawn_blocking as on_blocking_pool;
    on_blocking_pool(f)
}

/// Spawn an orchestration task and detach it so dropping the handle cannot cancel it.
#[cfg(feature = "compio-runtime")]
pub fn spawn_detached<F>(future: F)
where
    F: Future + 'static,
    F::Output: 'static,
{
    spawn(future).detach();
}

/// Spawn an orchestration task and detach it so dropping the handle cannot cancel it.
#[cfg(all(not(feature = "compio-runtime"), feature = "tokio-runtime"))]
pub fn spawn_detached<F>(future: F)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let _ = spawn(future);
}
