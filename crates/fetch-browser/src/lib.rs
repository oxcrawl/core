//! Chromium pool with permanent, hot, and cold tiers.
//! A slot is promoted to hot after three uses. The permanent slot is the default
//! browser configuration and is not evicted. CDP sessions are real Chromium
//! processes when a binary is on `PATH`; tests inject a fake factory.

mod cdp;
mod pool;

pub use cdp::{find_browser, CdpFactory};
pub use pool::{BrowserFetcher, BrowserPool, Tier};
