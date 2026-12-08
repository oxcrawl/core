//! Wake remote fetch replicas without scanning empty queues on every probe.

use crawl4rs_control::Frontier;
use std::time::Duration;
use crawl4rs_async::sync::Notify;

pub(crate) const EPOCH_CHECK: Duration = Duration::from_millis(250);

pub(crate) async fn probe_lane_epoch(frontier: &dyn Frontier, lane: &str) -> Option<u64> {
    // A stalled advisory read should leave time for claims and queue scans.
    crawl4rs_async::timeout(EPOCH_CHECK, frontier.wake_epoch(lane))
        .await
        .ok()?
        .ok()
}

pub(crate) async fn wait_for_lane_work(
    frontier: &dyn Frontier,
    lane: &str,
    observed_epoch: u64,
    notification: &Notify,
    idle: Duration,
) -> Option<u64> {
    let mut probes =
        crawl4rs_async::interval_at(crawl4rs_async::Instant::now() + EPOCH_CHECK, EPOCH_CHECK);
    probes.set_missed_tick_behavior(crawl4rs_async::MissedTickBehavior::Skip);
    let changed_epoch = async {
        loop {
            probes.tick().await;
            if let Some(epoch) = probe_lane_epoch(frontier, lane).await
                && epoch > observed_epoch
            {
                break epoch;
            }
        }
    };
    // Bound the idle wait even if an epoch lookup stalls.
    crawl4rs_async::select! {
        _ = notification.notified() => None,
        _ = crawl4rs_async::sleep(idle) => None,
        epoch = changed_epoch => Some(epoch),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_control::MemoryFrontier;
    use futures_util::poll;
    use std::task::Poll;

    #[tokio::test(start_paused = true)]
    async fn remote_work_wakes_at_the_epoch_probe_without_local_notification() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        let wait = wait_for_lane_work(&frontier, "http", 0, &pending, Duration::from_secs(2));
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        frontier.signal_work("http").await.unwrap();
        tokio::time::advance(Duration::from_millis(249)).await;
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(poll!(&mut wait), Poll::Ready(Some(epoch)) if epoch > 0));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_keeps_the_two_second_scan_deadline() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        let wait = wait_for_lane_work(&frontier, "http", 0, &pending, Duration::from_secs(2));
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1999)).await;
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(wait.await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn local_notification_wakes_without_waiting_for_a_probe() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        let wait = wait_for_lane_work(&frontier, "http", 0, &pending, Duration::from_secs(2));
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        pending.notify_one();
        assert_eq!(poll!(&mut wait), Poll::Ready(None));
    }
}
