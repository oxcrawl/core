//! Wake remote fetch replicas without scanning empty queues on every probe.

use crawl4rs_async::sync::Notify;
use crawl4rs_control::Frontier;
use std::time::Duration;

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
    use crawl4rs_async::Instant;
    use crawl4rs_control::MemoryFrontier;
    use futures_util::poll;
    use std::task::Poll;

    #[tokio::test]
    async fn remote_work_wakes_at_the_epoch_probe_without_local_notification() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        frontier.signal_work("http").await.unwrap();
        let wait = wait_for_lane_work(&frontier, "http", 0, &pending, Duration::from_secs(2));
        let epoch = crawl4rs_async::timeout(Duration::from_millis(500), wait)
            .await
            .expect("epoch probe should fire within one check interval");
        assert!(matches!(epoch, Some(value) if value > 0));
    }

    #[tokio::test]
    async fn idle_keeps_the_two_second_scan_deadline() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        let started = Instant::now();
        let wait = wait_for_lane_work(&frontier, "http", 0, &pending, Duration::from_secs(2));
        assert_eq!(wait.await, None);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(1_900),
            "idle returned too early: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(2_500),
            "idle waited too long: {elapsed:?}"
        );
    }

    #[tokio::test]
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
