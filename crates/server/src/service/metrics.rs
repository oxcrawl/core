//! Process-local metrics for leased fetch work.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

const COMMIT_BUCKETS_MS: [u64; 9] = [5, 10, 25, 50, 100, 250, 500, 1_000, 5_000];

#[derive(Default)]
pub(crate) struct LaneMetrics {
    pub(super) active: AtomicU64,
    pub(super) renew_failed: AtomicU64,
    pub(super) renew_rejected: AtomicU64,
    pub(super) ack_rejected: AtomicU64,
    pub(super) publish_rejected: AtomicU64,
    commit_buckets: [AtomicU64; COMMIT_BUCKETS_MS.len() + 1],
    commit_sum_ms: AtomicU64,
}

impl LaneMetrics {
    pub(super) fn enter(&self) -> impl Drop + '_ {
        self.active.fetch_add(1, Relaxed);
        ActiveDelivery(&self.active)
    }

    pub(super) fn committed(&self, elapsed: Duration) {
        let ms = elapsed.as_millis() as u64;
        let bucket = COMMIT_BUCKETS_MS.partition_point(|&bound| bound < ms);
        self.commit_sum_ms.fetch_add(ms, Relaxed);
        self.commit_buckets[bucket].fetch_add(1, Relaxed);
    }

    pub(crate) fn render(body: &mut String, lanes: [(&str, &Self); 2]) {
        for (lane, metrics) in lanes {
            let active = metrics.active.load(Relaxed);
            let _ = writeln!(
                body,
                "oxcrawl_fetch_active_deliveries{{lane=\"{lane}\"}} {active}"
            );
        }
        for (lane, metrics) in lanes {
            let renew_failed = metrics.renew_failed.load(Relaxed);
            let _ = writeln!(
                body,
                "oxcrawl_fetch_lease_renew_failures_total{{lane=\"{lane}\"}} {renew_failed}"
            );
        }
        for (lane, metrics) in lanes {
            for (operation, count) in [
                ("renew", &metrics.renew_rejected),
                ("ack", &metrics.ack_rejected),
                ("publish", &metrics.publish_rejected),
            ] {
                let _ = writeln!(
                    body,
                    "oxcrawl_fetch_lease_rejections_total{{lane=\"{lane}\",operation=\"{operation}\"}} {}",
                    count.load(Relaxed)
                );
            }
        }
        for (lane, metrics) in lanes {
            metrics.render_commit(body, lane);
        }
    }

    fn render_commit(&self, body: &mut String, lane: &str) {
        let mut count = 0;
        for (bound, bucket) in COMMIT_BUCKETS_MS.iter().zip(&self.commit_buckets) {
            count += bucket.load(Relaxed);
            let _ = writeln!(
                body,
                "oxcrawl_fetch_page_commit_seconds_bucket{{lane=\"{lane}\",le=\"{}\"}} {count}",
                *bound as f64 / 1_000.0
            );
        }
        count += self.commit_buckets[COMMIT_BUCKETS_MS.len()].load(Relaxed);
        let sum = self.commit_sum_ms.load(Relaxed) as f64 / 1_000.0;
        let _ = writeln!(
            body,
            "oxcrawl_fetch_page_commit_seconds_bucket{{lane=\"{lane}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(
            body,
            "oxcrawl_fetch_page_commit_seconds_count{{lane=\"{lane}\"}} {count}"
        );
        let _ = writeln!(
            body,
            "oxcrawl_fetch_page_commit_seconds_sum{{lane=\"{lane}\"}} {sum}"
        );
    }
}

struct ActiveDelivery<'a>(&'a AtomicU64);

impl Drop for ActiveDelivery<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_histograms_and_active_counts_are_independent() {
        let http = LaneMetrics::default();
        let browser = LaneMetrics::default();
        let active = http.enter();
        http.committed(Duration::from_millis(10));
        http.committed(Duration::from_secs(6));

        let mut body = String::new();
        LaneMetrics::render(&mut body, [("http", &http), ("browser", &browser)]);
        assert!(body.contains("oxcrawl_fetch_active_deliveries{lane=\"http\"} 1\n"));
        assert!(body.contains("oxcrawl_fetch_active_deliveries{lane=\"browser\"} 0\n"));
        assert!(
            body.contains(
                "oxcrawl_fetch_page_commit_seconds_bucket{lane=\"http\",le=\"0.01\"} 1\n"
            )
        );
        assert!(
            body.contains(
                "oxcrawl_fetch_page_commit_seconds_bucket{lane=\"http\",le=\"+Inf\"} 2\n"
            )
        );
        assert!(body.contains("oxcrawl_fetch_page_commit_seconds_sum{lane=\"http\"} 6.01\n"));
        assert!(body.contains("oxcrawl_fetch_page_commit_seconds_count{lane=\"browser\"} 0\n"));

        drop(active);
        assert_eq!(http.active.load(Relaxed), 0);
    }
}
