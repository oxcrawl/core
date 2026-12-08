//! Robots.txt parsing and the shared policy cache.
//!
//! The implementation lives in [`body`]. This module only declares the pieces
//! and re-exports the public API.

mod body;
mod shared;
mod tdm;

pub(in crate::robots) use body::{Entry, VERIFIED_POLICY_TTL, normalize, pattern_matches};
pub use body::{RobotsCache, RobotsTxt, parse_robots};
