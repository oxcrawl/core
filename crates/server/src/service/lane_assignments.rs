//! Refresh lane ownership without replacing an in-flight queue pull.

use crawl4rs_control::{CLAIM_REFRESH_MS, ControlError, Frontier, FrontierPull, LIVE_REFRESH_MS};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use crawl4rs_async::sync::watch;
use crawl4rs_async::{Instant, sleep_until, timeout, timeout_at};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(1);
const PULL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) enum LanePull {
    Completed(Result<FrontierPull, ControlError>),
    Stopping {
        batch: Option<Result<FrontierPull, ControlError>>,
        deadline: Instant,
    },
}

pub(super) struct LaneAssignments {
    partitions: Arc<[u32]>,
    next_live: Instant,
    next_claim: Instant,
    claim_failed: bool,
    drain_grace: Duration,
}

impl LaneAssignments {
    pub(super) fn new(now: Instant, drain_grace: Duration) -> Self {
        Self {
            partitions: Arc::default(),
            next_live: now,
            next_claim: now,
            claim_failed: false,
            drain_grace,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    pub(super) fn partitions(&self) -> &[u32] {
        &self.partitions
    }

    pub(super) fn len(&self) -> usize {
        self.partitions.len()
    }

    pub(super) fn deadline(&self) -> Instant {
        self.next_live.min(self.next_claim)
    }

    pub(super) fn request_rebalance(&mut self, now: Instant) {
        if !self.claim_failed {
            self.next_claim = now;
        }
    }

    pub(super) async fn refresh(&mut self, frontier: &dyn Frontier, replica: &str, lane: &str) {
        let now = Instant::now();
        if now >= self.next_live {
            self.next_live = now + Duration::from_millis(LIVE_REFRESH_MS);
            match timeout(CONTROL_TIMEOUT, frontier.heartbeat(replica, lane)).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => tracing::debug!(%err, "frontier heartbeat"),
                Err(_) => tracing::debug!(lane, "frontier heartbeat timed out"),
            }
        }
        if Instant::now() >= self.next_claim {
            let claim = timeout(CONTROL_TIMEOUT, frontier.claim_live(replica, lane)).await;
            self.claim_failed = !matches!(&claim, Ok(Ok(_)));
            self.partitions = match claim {
                Ok(Ok(partitions)) => partitions.into(),
                Ok(Err(err)) => {
                    tracing::debug!(%err, "frontier claim");
                    Arc::default()
                }
                Err(_) => {
                    tracing::debug!(lane, "frontier claim timed out");
                    Arc::default()
                }
            };
            self.next_claim = Instant::now() + Duration::from_millis(CLAIM_REFRESH_MS);
        }
    }

    pub(super) async fn pull(
        &mut self,
        frontier: &dyn Frontier,
        replica: &str,
        lane: &str,
        limit: usize,
        hints: &[u32],
        shutdown: &mut watch::Receiver<bool>,
    ) -> LanePull {
        if *shutdown.borrow() || shutdown.has_changed().is_err() {
            return LanePull::Stopping {
                batch: None,
                deadline: Instant::now() + self.drain_grace,
            };
        }
        // TiKV checks each partition's current owner before issuing leases. Keep this
        // pull alive to collect any leases it already committed under that check.
        let partitions = Arc::clone(&self.partitions);
        let hinted_shutdown = (!hints.is_empty()).then(|| shutdown.clone());
        let pull = async {
            if let Some(shutdown) = hinted_shutdown {
                let batch = frontier
                    .pull_enqueued(Some(replica), hints, lane, limit)
                    .await;
                // Settling a hinted pull can recover its leases after shutdown.
                // A fallback scan would start a fresh request.
                if batch.as_ref().is_ok_and(|batch| !batch.items.is_empty())
                    || *shutdown.borrow()
                    || shutdown.has_changed().is_err()
                {
                    return batch;
                }
            }
            frontier
                .pull_claimed(replica, &partitions, lane, limit)
                .await
        };
        crawl4rs_async::pin!(pull);
        // Poll once before allowing shutdown to wait on this pull.
        if let Poll::Ready(batch) = futures_util::poll!(&mut pull) {
            return LanePull::Completed(batch);
        }
        loop {
            crawl4rs_async::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => break,
                batch = &mut pull => return LanePull::Completed(batch),
                _ = sleep_until(self.deadline()) => {}
            }
            crawl4rs_async::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => break,
                () = self.refresh(frontier, replica, lane) => {}
            }
        }
        let stopped_at = Instant::now();
        let deadline = stopped_at + self.drain_grace;
        let settle_by = stopped_at + self.drain_grace.min(PULL_SHUTDOWN_TIMEOUT);
        let batch = timeout_at(settle_by, pull).await.ok();
        if batch.is_none() {
            tracing::debug!(
                lane,
                "frontier pull timed out during shutdown; leases expire normally"
            );
        }
        LanePull::Stopping { batch, deadline }
    }
}
