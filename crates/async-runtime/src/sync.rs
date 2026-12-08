//! Runtime-agnostic sync primitives.
//!
//! Tokio's sync types wake arbitrary task wakers and do not require a Tokio
//! I/O driver, so they remain the shared channel/semaphore layer across the
//! compio orchestrator and Tokio islands.

pub use tokio::sync::{
    Mutex, Notify, OnceCell, OwnedMutexGuard, OwnedSemaphorePermit, RwLock, Semaphore,
    SemaphorePermit, TryLockError, broadcast, mpsc, oneshot, watch,
};
