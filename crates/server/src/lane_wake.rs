//! Wake remote fetch replicas without scanning empty queues on every probe.

use crawl4rs_control::Frontier;
use std::time::Duration;
use tokio::sync::{Notify, watch};

const EPOCH_CHECK: Duration = Duration::from_millis(250);

pub(crate) async fn wait_for_lane_work(
    frontier: &dyn Frontier,
    lane: &str,
    observed_epoch: u64,
    notifications: [&Notify; 2],
    shutdown: &mut watch::Receiver<bool>,
    idle: Duration,
) -> Option<u64> {
    let deadline = tokio::time::Instant::now() + idle;
    let mut probes =
        tokio::time::interval_at(tokio::time::Instant::now() + EPOCH_CHECK, EPOCH_CHECK);
    probes.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = shutdown.changed() => return None,
            _ = notifications[0].notified() => return None,
            _ = notifications[1].notified() => return None,
            _ = tokio::time::sleep_until(deadline) => return None,
            _ = probes.tick() => {
                // The outer idle deadline also bounds a slow epoch lookup. An
                // unchanged epoch never triggers queue pulls or claim scans.
                tokio::select! {
                    _ = shutdown.changed() => return None,
                    _ = notifications[0].notified() => return None,
                    _ = notifications[1].notified() => return None,
                    _ = tokio::time::sleep_until(deadline) => return None,
                    epoch = frontier.wake_epoch(lane) => {
                        if let Ok(epoch) = epoch
                            && epoch > observed_epoch
                        {
                            return Some(epoch);
                        }
                    }
                }
            }
        }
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
        let freed = Notify::new();
        let (_stop, mut shutdown) = watch::channel(false);
        let wait = wait_for_lane_work(
            &frontier,
            "http",
            0,
            [&pending, &freed],
            &mut shutdown,
            Duration::from_secs(2),
        );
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
        let freed = Notify::new();
        let (_stop, mut shutdown) = watch::channel(false);
        let wait = wait_for_lane_work(
            &frontier,
            "http",
            0,
            [&pending, &freed],
            &mut shutdown,
            Duration::from_secs(2),
        );
        tokio::pin!(wait);
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1999)).await;
        assert!(poll!(&mut wait).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(wait.await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn local_completion_and_shutdown_wake_without_waiting_for_a_probe() {
        let frontier = MemoryFrontier::cluster();
        let pending = Notify::new();
        let freed = Notify::new();
        let (stop, mut shutdown) = watch::channel(false);
        {
            let wait = wait_for_lane_work(
                &frontier,
                "http",
                0,
                [&pending, &freed],
                &mut shutdown,
                Duration::from_secs(2),
            );
            tokio::pin!(wait);
            assert!(poll!(&mut wait).is_pending());
            freed.notify_one();
            assert_eq!(poll!(&mut wait), Poll::Ready(None));
        }
        stop.send(true).unwrap();
        assert_eq!(
            wait_for_lane_work(
                &frontier,
                "http",
                0,
                [&pending, &freed],
                &mut shutdown,
                Duration::from_secs(2)
            )
            .await,
            None
        );
    }
}
