//! Transfer a panic from a CPU worker thread back to the caller.
//!
//! The [Google Rust style guide](https://google.github.io/styleguide/rustguide.html)
//! prohibits `panic::catch_unwind` so a panic is not turned into a normal error.
//! [`isolate`] exists only so [`crate::cpu`] can `resume_unwind` on the caller.
//! The worker thread stays alive, and the panic still unwinds the request.
//! Callers must not discard the payload.
//!
//! The io_uring ingress thread is the other exception: it catches only to abort
//! before destructors release memory the kernel still references.

use std::panic::AssertUnwindSafe;

/// Runs `work` and returns the panic payload instead of unwinding the caller.
#[expect(
    clippy::disallowed_methods,
    reason = "reviewed parser boundary: panic=unwind keeps one document failure inside the CPU worker"
)]
pub(crate) fn isolate<T>(work: impl FnOnce() -> T) -> std::thread::Result<T> {
    std::panic::catch_unwind(AssertUnwindSafe(work))
}
