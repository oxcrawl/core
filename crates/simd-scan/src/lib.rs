//! Byte scans that sit on the same core as an io_uring completion.
//!
//! HTML tokenization stays scalar. These routines only find special bytes and
//! run wide arithmetic. Each routine has a scalar twin so tests can prove they match.
//!
//! This module re-exports the scan implementations.

mod arch;
mod scan;

pub use arch::{Isa, dot_f32, isa};
pub use scan::*;
