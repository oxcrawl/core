//! Byte scans that sit on the same core as an io_uring completion.
//!
//! HTML tokenization stays scalar. These routines only find special bytes and
//! run wide arithmetic. Each routine has a scalar twin so tests can prove they match.
//!
//! The scans live in [`scan`]. This module only declares the pieces and re-exports them.

mod arch;
mod scan;

pub use arch::{Isa, dot_f32, isa};
pub use scan::*;
