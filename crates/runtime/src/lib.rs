//! Composition root. Policy-controlled HTTP uses single-round-trip io_uring requests.
//! Browser fetches use the Chromium pool. `arun` on the pipeline stays single-page;
//! deep and adaptive crawls live in the scheduler.
//!
//! This module declares submodules and re-exports their public API. The crawler
//! implementation lives in the private `crawler` module. `pub use crawl4rs_core::*`
//! is the non-leaf re-export the Google Rust style guide allows for a composition root.

mod aws_http;
mod crawler;
mod document;
mod kms_signing;
mod llm;
mod native_credentials;
mod signing;

#[cfg(test)]
#[path = "../tests/support/signed_wire.rs"]
mod signed_wire_tests;

pub use crawl4rs_core::*;
pub use crawl4rs_fetch_uring::{UringEngine, probe_browser_startup};
pub use crawl4rs_observe::{initialize_memory_monitor, memory_pressure, try_load_probe};
pub use crawl4rs_schedule::seed_sitemaps;
pub use crawler::{Crawler, Options, configured_kms_signer, probe_configured_signer};
pub use llm::{LlmSettings, OpenAiLlm, llm_from_env};
pub use native_credentials::{NativeS3Credentials, refresh_native_s3_credentials};
