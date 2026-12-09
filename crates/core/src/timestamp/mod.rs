//! Constrained RFC 3161 SHA-256/RSA timestamp verification. Pure CPU, no file/network I/O.
//! Trust is pinned to the independently published DigiCert Trusted Root G4 certificate.
//!
//! Verification lives in [`evidence`]. This module only declares the pieces and
//! re-exports them.

mod evidence;
pub mod proof;

pub use evidence::*;
