//! Orchestration runtime facade for Core.
//!
//! Owned socket/file/DNS payload I/O stays on the custom io_uring reactors in
//! `crawl4rs-fetch-uring`. This crate drives Admit/Fetch task scheduling:
//! spawn, timers, join sets, and signals on **compio**, while re-exporting
//! Tokio's runtime-agnostic sync primitives and hosting a bounded Tokio
//! **island** for excluded third-party clients (TiKV, S3, Redis, CDP, wire).

#![forbid(unsafe_code)]

pub mod affinity;
pub mod hyper_exec;
pub mod island;
pub mod join_set;
pub mod orchestrator;
pub mod signal;
pub mod sync;
pub mod task;
pub mod time;

pub use join_set::{AbortHandle, Id, JoinSet, JoinedError};
pub use task::{JoinError, JoinHandle, spawn, spawn_detached};
pub use time::{
    Elapsed, Instant, Interval, MissedTickBehavior, interval, interval_at, sleep, sleep_until,
    timeout, timeout_at,
};

/// Process entry macro. Expands to `compio::main` when the compio runtime
/// feature is enabled.
#[cfg(feature = "compio-runtime")]
pub use compio::main;

/// Test entry macro on the process orchestration runtime.
#[cfg(feature = "compio-runtime")]
pub use compio::test;

/// Pin helper shared by select loops. Tokio's macro is runtime-agnostic.
pub use tokio::pin;

/// Select helper shared by orchestration loops. Runtime-agnostic polling.
pub use tokio::select;
