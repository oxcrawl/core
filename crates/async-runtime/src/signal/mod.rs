//! Process signal helpers for worker supervision.
//!
//! Interrupt waits live in [`ctrl`]. Unix registration lives in [`unix`].
//! This module only declares those pieces and re-exports them.

mod ctrl;
#[cfg(unix)]
pub mod unix;

pub use ctrl::*;
