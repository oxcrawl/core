//! Process counters and the HTTP status for a rejected call.
//! Quotas and the usage ledger live in `billing`.

use std::sync::atomic::{AtomicU64, Ordering};

pub const MAX_CRAWL_PAGES: usize = 100;
pub const MAX_PAGE_LIST: i64 = 100;

#[derive(Debug, Default)]
pub struct Metrics {
    pub requests: AtomicU64,
    pub crawls: AtomicU64,
    pub webhook_fail: AtomicU64,
}

impl Metrics {
    pub fn render(&self, inflight: usize) -> String {
        format!(
            "# HELP crawl4rs_requests_total HTTP requests that passed authentication\n\
             # TYPE crawl4rs_requests_total counter\n\
             crawl4rs_requests_total {}\n\
             # HELP crawl4rs_crawls_total Crawls admitted\n\
             # TYPE crawl4rs_crawls_total counter\n\
             crawl4rs_crawls_total {}\n\
             # HELP crawl4rs_webhook_failures_total Webhook deliveries that exhausted retries\n\
             # TYPE crawl4rs_webhook_failures_total counter\n\
             crawl4rs_webhook_failures_total {}\n\
             # HELP crawl4rs_inflight Pages and crawls still running\n\
             # TYPE crawl4rs_inflight gauge\n\
             crawl4rs_inflight {inflight}\n",
            self.requests.load(Ordering::Relaxed),
            self.crawls.load(Ordering::Relaxed),
            self.webhook_fail.load(Ordering::Relaxed),
        )
    }
}

pub fn http_status(err: &str) -> u16 {
    if err.starts_with("quota:") {
        429
    } else if err.starts_with("unavailable:") {
        503
    } else {
        400
    }
}
