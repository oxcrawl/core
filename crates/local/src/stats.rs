//! Runtime statistics and observability snapshots for `oxcrawl-local`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::{LocalFetchMode, LocalPage};

/// Live counters for a running `oxcrawl-local` instance.
pub struct LocalStats {
    started_at: Instant,
    in_flight_fetches: AtomicU64,
    fetch_total: AtomicU64,
    fetch_http_total: AtomicU64,
    fetch_browser_total: AtomicU64,
    fetch_success_total: AtomicU64,
    fetch_error_total: AtomicU64,
    fetch_duration_ms_total: AtomicU64,
    fetch_markdown_bytes_total: AtomicU64,
    crawl_total: AtomicU64,
    crawl_pages_total: AtomicU64,
    http_requests_total: AtomicU64,
    http_unauthorized_total: AtomicU64,
}

impl Default for LocalStats {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalStats {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            in_flight_fetches: AtomicU64::new(0),
            fetch_total: AtomicU64::new(0),
            fetch_http_total: AtomicU64::new(0),
            fetch_browser_total: AtomicU64::new(0),
            fetch_success_total: AtomicU64::new(0),
            fetch_error_total: AtomicU64::new(0),
            fetch_duration_ms_total: AtomicU64::new(0),
            fetch_markdown_bytes_total: AtomicU64::new(0),
            crawl_total: AtomicU64::new(0),
            crawl_pages_total: AtomicU64::new(0),
            http_requests_total: AtomicU64::new(0),
            http_unauthorized_total: AtomicU64::new(0),
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn start_fetch(&self) -> FetchGuard<'_> {
        self.in_flight_fetches.fetch_add(1, Ordering::Relaxed);
        FetchGuard {
            stats: self,
            started: Instant::now(),
        }
    }

    pub fn record_fetch(&self, mode: LocalFetchMode, page: &LocalPage, duration_ms: u64) {
        self.fetch_total.fetch_add(1, Ordering::Relaxed);
        match mode {
            LocalFetchMode::Http => {
                self.fetch_http_total.fetch_add(1, Ordering::Relaxed);
            }
            LocalFetchMode::Browser => {
                self.fetch_browser_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        if page.success {
            self.fetch_success_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.fetch_error_total.fetch_add(1, Ordering::Relaxed);
        }
        self.fetch_duration_ms_total
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.fetch_markdown_bytes_total
            .fetch_add(page.markdown.len() as u64, Ordering::Relaxed);
    }

    pub fn record_crawl_start(&self) {
        self.crawl_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_crawl_page(&self) {
        self.crawl_pages_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_http_request(&self) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_http_unauthorized(&self) {
        self.http_unauthorized_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self, io_driver: &'static str, browser: String) -> StatsSnapshot {
        let fetch_total = self.fetch_total.load(Ordering::Relaxed);
        let fetch_duration_ms_total = self.fetch_duration_ms_total.load(Ordering::Relaxed);
        let fetch_avg_duration_ms = if fetch_total == 0 {
            0.0
        } else {
            ((fetch_duration_ms_total as f64 / fetch_total as f64) * 10.0).round() / 10.0
        };
        StatsSnapshot {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            io_driver: io_driver.to_owned(),
            browser,
            uptime_secs: self.uptime_secs(),
            in_flight_fetches: self.in_flight_fetches.load(Ordering::Relaxed),
            fetch_total,
            fetch_http_total: self.fetch_http_total.load(Ordering::Relaxed),
            fetch_browser_total: self.fetch_browser_total.load(Ordering::Relaxed),
            fetch_success_total: self.fetch_success_total.load(Ordering::Relaxed),
            fetch_error_total: self.fetch_error_total.load(Ordering::Relaxed),
            fetch_duration_ms_total,
            fetch_avg_duration_ms,
            fetch_markdown_bytes_total: self.fetch_markdown_bytes_total.load(Ordering::Relaxed),
            crawl_total: self.crawl_total.load(Ordering::Relaxed),
            crawl_pages_total: self.crawl_pages_total.load(Ordering::Relaxed),
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_unauthorized_total: self.http_unauthorized_total.load(Ordering::Relaxed),
        }
    }
}

pub struct FetchGuard<'a> {
    stats: &'a LocalStats,
    started: Instant,
}

impl FetchGuard<'_> {
    pub fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }
}

impl Drop for FetchGuard<'_> {
    fn drop(&mut self) {
        self.stats.in_flight_fetches.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Serializable point-in-time snapshot of [`LocalStats`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct StatsSnapshot {
    pub version: String,
    pub io_driver: String,
    pub browser: String,
    pub uptime_secs: u64,
    pub in_flight_fetches: u64,
    pub fetch_total: u64,
    pub fetch_http_total: u64,
    pub fetch_browser_total: u64,
    pub fetch_success_total: u64,
    pub fetch_error_total: u64,
    pub fetch_duration_ms_total: u64,
    pub fetch_avg_duration_ms: f64,
    pub fetch_markdown_bytes_total: u64,
    pub crawl_total: u64,
    pub crawl_pages_total: u64,
    pub http_requests_total: u64,
    pub http_unauthorized_total: u64,
}

impl StatsSnapshot {
    /// Formats the snapshot in Prometheus text exposition format (0.0.4).
    pub fn to_prometheus(&self) -> String {
        format!(
            concat!(
                "# HELP oxcrawl_local_uptime_seconds Process uptime in seconds.\n",
                "# TYPE oxcrawl_local_uptime_seconds gauge\n",
                "oxcrawl_local_uptime_seconds {}\n",
                "# HELP oxcrawl_local_fetches_in_flight Currently active page fetches.\n",
                "# TYPE oxcrawl_local_fetches_in_flight gauge\n",
                "oxcrawl_local_fetches_in_flight {}\n",
                "# HELP oxcrawl_local_fetches_total Completed page fetches by mode.\n",
                "# TYPE oxcrawl_local_fetches_total counter\n",
                "oxcrawl_local_fetches_total{{mode=\"http\"}} {}\n",
                "oxcrawl_local_fetches_total{{mode=\"browser\"}} {}\n",
                "# HELP oxcrawl_local_fetch_results_total Completed page fetches by outcome.\n",
                "# TYPE oxcrawl_local_fetch_results_total counter\n",
                "oxcrawl_local_fetch_results_total{{outcome=\"success\"}} {}\n",
                "oxcrawl_local_fetch_results_total{{outcome=\"error\"}} {}\n",
                "# HELP oxcrawl_local_fetch_duration_milliseconds_total Cumulative page fetch duration in milliseconds.\n",
                "# TYPE oxcrawl_local_fetch_duration_milliseconds_total counter\n",
                "oxcrawl_local_fetch_duration_milliseconds_total {}\n",
                "# HELP oxcrawl_local_fetch_markdown_bytes_total Total Markdown bytes produced.\n",
                "# TYPE oxcrawl_local_fetch_markdown_bytes_total counter\n",
                "oxcrawl_local_fetch_markdown_bytes_total {}\n",
                "# HELP oxcrawl_local_crawls_total Total site crawls started.\n",
                "# TYPE oxcrawl_local_crawls_total counter\n",
                "oxcrawl_local_crawls_total {}\n",
                "# HELP oxcrawl_local_crawl_pages_total Total pages yielded by site crawls.\n",
                "# TYPE oxcrawl_local_crawl_pages_total counter\n",
                "oxcrawl_local_crawl_pages_total {}\n",
                "# HELP oxcrawl_local_http_requests_total Total HTTP requests handled.\n",
                "# TYPE oxcrawl_local_http_requests_total counter\n",
                "oxcrawl_local_http_requests_total {}\n",
                "# HELP oxcrawl_local_http_unauthorized_total Total HTTP requests rejected with 401.\n",
                "# TYPE oxcrawl_local_http_unauthorized_total counter\n",
                "oxcrawl_local_http_unauthorized_total {}\n",
            ),
            self.uptime_secs,
            self.in_flight_fetches,
            self.fetch_http_total,
            self.fetch_browser_total,
            self.fetch_success_total,
            self.fetch_error_total,
            self.fetch_duration_ms_total,
            self.fetch_markdown_bytes_total,
            self.crawl_total,
            self.crawl_pages_total,
            self.http_requests_total,
            self.http_unauthorized_total,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stats_track_fetches_and_render_prometheus() {
        let stats = LocalStats::new();
        {
            let guard = stats.start_fetch();
            assert_eq!(
                stats.snapshot("polling", "none".into()).in_flight_fetches,
                1
            );
            let page = LocalPage {
                url: "https://example.com".into(),
                final_url: "https://example.com".into(),
                success: true,
                status_code: Some(200),
                markdown: "# Hello".into(),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
            };
            stats.record_fetch(LocalFetchMode::Http, &page, guard.elapsed_ms().max(12));
        }
        stats.record_crawl_start();
        stats.record_crawl_page();
        stats.record_http_request();
        let snap = stats.snapshot("polling", "chromium /usr/local/bin/chromium".into());
        assert_eq!(snap.in_flight_fetches, 0);
        assert_eq!(snap.fetch_total, 1);
        assert_eq!(snap.fetch_http_total, 1);
        assert_eq!(snap.fetch_success_total, 1);
        assert_eq!(snap.fetch_markdown_bytes_total, 7);
        assert_eq!(snap.crawl_total, 1);
        assert_eq!(snap.crawl_pages_total, 1);
        let prom = snap.to_prometheus();
        assert!(prom.contains("oxcrawl_local_fetches_total{mode=\"http\"} 1"));
        assert!(prom.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 1"));
        assert!(prom.contains("oxcrawl_local_http_requests_total 1"));
    }
}
