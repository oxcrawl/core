//! Best-effort trial wakeups, robots preflight, and result notifications.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crawl4rs_async::Instant as TokioInstant;
use crawl4rs_async::sync::{Semaphore, oneshot};
use crawl4rs_control::partition_of;
use crawl4rs_core::{
    Fetcher, PageDocument, host_of_url, parse_canonical_http_url, screen_public_url_diagnosed,
};
use serde_json::json;
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::{CrawlService, WorkerRole};

#[derive(Clone, Default)]
pub(super) struct Trial {
    pub(super) wake: Option<Arc<TrialPeers>>,
    pub(super) result_peers: Option<Arc<TrialPeers>>,
    pub(super) results: Arc<TrialResults>,
    pub(super) robots: Option<Arc<TrialRobots>>,
    wake_partitions: Arc<Mutex<std::collections::BTreeSet<(&'static str, u32)>>>,
}

pub(super) struct TrialPeers {
    addresses: Vec<std::net::SocketAddr>,
    token: String,
    transport: Arc<dyn Fetcher>,
    slots: Semaphore,
}

impl TrialPeers {
    pub(super) async fn post(&self, path: &str, body: &[u8]) -> usize {
        self.post_with_retry(path, body, false).await
    }

    pub(super) async fn post_with_retry(
        &self,
        path: &str,
        body: &[u8],
        retry_transport: bool,
    ) -> usize {
        let Ok(_permit) = self.slots.try_acquire() else {
            tracing::info!(outcome = "capacity", "trial peer notification");
            return 0;
        };
        let budget = Duration::from_millis(40);
        let deadline = crawl4rs_async::Instant::now() + budget;
        let requests = self.addresses.iter().map(|address| async move {
            let mut request = crawl4rs_core::FetchRequest {
                url: format!("http://{address}{path}"),
                body: body.to_vec(),
                method: "POST".into(),
                follow_redirects: false,
                timeout: budget,
                headers: vec![
                    ("x-internal-token".into(), self.token.clone()),
                    ("content-type".into(), "application/json".into()),
                ],
                ..Default::default()
            };
            if !retry_transport {
                return self.transport.fetch(request).await;
            }
            let first = self.transport.fetch(request.clone()).await;
            if first
                .as_ref()
                .is_err_and(|error| error.retry_class() == crawl4rs_core::RetryClass::Transient)
            {
                request.timeout =
                    deadline.saturating_duration_since(crawl4rs_async::Instant::now());
                if !request.timeout.is_zero() {
                    tracing::info!("retrying provisional relay after transient transport failure");
                    return self.transport.fetch(request).await;
                }
            }
            first
        });
        let Ok(responses) =
            crawl4rs_async::timeout_at(deadline, futures_util::future::join_all(requests)).await
        else {
            tracing::info!(outcome = "timeout", "trial peer notification");
            return 0;
        };
        let mut accepted = 0;
        for response in responses {
            match response {
                Ok(page) => {
                    accepted += usize::from(page.status == 204);
                    tracing::info!(status = page.status, "trial peer notification");
                }
                Err(error) => {
                    tracing::info!(
                        reason = error.failure_code().as_str(),
                        "trial peer notification"
                    );
                }
            }
        }
        accepted
    }

    #[cfg(not(test))]
    pub(super) async fn notify(&self, crawl_id: &str, item: &crawl4rs_control::FrontierItem) {
        let started = Instant::now();
        let path = format!(
            "/internal/trial-wake?lane={}&partition={}",
            item.lane, item.shard
        );
        let notified = self.post(&path, &[]).await;
        tracing::info!(%crawl_id, notified, elapsed_ms = started.elapsed().as_millis(),
            "trial fetch wake dispatched");
    }
}

pub(super) struct TrialRobots {
    replica: String,
    slots: Arc<Semaphore>,
}

pub(crate) const TRIAL_RESULT_BYTES: usize = 256 * 1024;
const WAIT_CAPACITY: usize = 32;
const RESERVATION_TTL: Duration = Duration::from_secs(5);

type TrialSender = oneshot::Sender<TrialResult>;

pub(crate) enum TrialResult {
    Early(Box<PageDocument>),
    Committed,
}

#[derive(Default)]
pub(super) struct TrialResults {
    waiting: Mutex<HashMap<String, TrialWaitState>>,
}

enum TrialWaitState {
    Pending {
        reservation: Arc<TrialReservation>,
        committed: bool,
    },
    Waiting(Option<TrialSender>),
}

struct TrialReservation {
    expires_at: TokioInstant,
}

pub(super) struct PendingTrialWait<'a> {
    results: &'a TrialResults,
    id: &'a str,
    reservation: Arc<TrialReservation>,
    retain: bool,
}

impl PendingTrialWait<'_> {
    /// Leaves the reservation available for the separate result request.
    pub(super) fn retain_until_wait(mut self) {
        self.retain = true;
    }
}

impl Drop for PendingTrialWait<'_> {
    fn drop(&mut self) {
        // A new reservation may exist after this one expired or was consumed.
        if !self.retain
            && let Ok(mut waiting) = self.results.waiting.lock()
            && matches!(waiting.get(self.id), Some(TrialWaitState::Pending { reservation, .. })
                if Arc::ptr_eq(reservation, &self.reservation))
        {
            waiting.remove(self.id);
        }
    }
}

pub(super) struct TrialResultWait {
    results: Arc<TrialResults>,
    id: String,
    pub(super) receiver: oneshot::Receiver<TrialResult>,
}

impl Drop for TrialResultWait {
    fn drop(&mut self) {
        if let Ok(mut waiting) = self.results.waiting.lock() {
            waiting.remove(&self.id);
        }
    }
}

impl TrialResults {
    pub(super) fn reserve<'a>(&'a self, id: &'a str) -> Option<PendingTrialWait<'a>> {
        let mut waiting = self.waiting.lock().ok()?;
        let now = TokioInstant::now();
        waiting.retain(
            |_, entry| !matches!(entry, TrialWaitState::Pending { reservation, .. } if reservation.expires_at <= now),
        );
        if waiting.len() >= WAIT_CAPACITY || waiting.contains_key(id) {
            return None;
        }
        // Bridge the submit response and the separate wait request. Orphaned
        // entries expire without a background task or a retained page body.
        let reservation = Arc::new(TrialReservation {
            expires_at: now + RESERVATION_TTL,
        });
        waiting.insert(
            id.to_owned(),
            TrialWaitState::Pending {
                reservation: reservation.clone(),
                committed: false,
            },
        );
        Some(PendingTrialWait {
            results: self,
            id,
            reservation,
            retain: false,
        })
    }

    fn wait(self: &Arc<Self>, id: &str) -> Option<TrialResultWait> {
        let mut waiting = self.waiting.lock().ok()?;
        let now = TokioInstant::now();
        waiting.retain(
            |_, entry| !matches!(entry, TrialWaitState::Pending { reservation, .. } if reservation.expires_at <= now),
        );
        let committed = match waiting.get(id) {
            Some(TrialWaitState::Waiting(_)) => return None,
            Some(TrialWaitState::Pending { committed, .. }) => *committed,
            None if waiting.len() >= WAIT_CAPACITY => return None,
            None => false,
        };
        let (sender, receiver) = oneshot::channel();
        let sender = if committed {
            let _ = sender.send(TrialResult::Committed);
            None
        } else {
            Some(sender)
        };
        waiting.insert(id.to_owned(), TrialWaitState::Waiting(sender));
        Some(TrialResultWait {
            results: self.clone(),
            id: id.to_owned(),
            receiver,
        })
    }

    fn notify(&self, id: &str, result: TrialResult) -> bool {
        let Ok(mut waiting) = self.waiting.lock() else {
            return false;
        };
        match waiting.get_mut(id) {
            Some(TrialWaitState::Waiting(sender)) => sender
                .take()
                .is_some_and(|sender| sender.send(result).is_ok()),
            Some(TrialWaitState::Pending {
                reservation,
                committed,
            }) if reservation.expires_at > TokioInstant::now()
                && !*committed
                && matches!(result, TrialResult::Committed) =>
            {
                *committed = true;
                true
            }
            _ => false,
        }
    }
}

impl CrawlService {
    /// Configures best-effort trial notifications to one to four loopback peers.
    ///
    /// Pass `result_peers` for fetch-to-admit result notifications. Otherwise,
    /// the peers receive admit-to-fetch wakeups and robots preflight requests.
    ///
    /// # Errors
    /// Returns an error for an invalid internal token or peer address list.
    pub fn set_trial_peers(
        &mut self,
        addresses: &str,
        token: &str,
        transport: Arc<dyn Fetcher>,
        result_peers: bool,
    ) -> Result<(), &'static str> {
        if token.is_empty() || axum::http::HeaderValue::from_str(token).is_err() {
            return Err("trial wake requires a valid internal token");
        }
        let addresses: Vec<std::net::SocketAddr> = addresses
            .split(',')
            .map(|address| address.trim().parse())
            .collect::<Result<_, _>>()
            .map_err(|_| "invalid trial wake addresses")?;
        if addresses.is_empty()
            || addresses.len() > 4
            || addresses
                .iter()
                .any(|address| !address.ip().is_loopback() || address.port() == 0)
        {
            return Err("trial wake requires one to four loopback worker addresses");
        }
        let peers = Arc::new(TrialPeers {
            addresses,
            token: token.into(),
            transport,
            slots: Semaphore::new(16),
        });
        if result_peers {
            self.trial.result_peers = Some(peers);
        } else {
            self.trial.wake = Some(peers);
        }
        Ok(())
    }

    /// Enables bounded robots preflight for this general-purpose fetch replica.
    pub fn enable_trial_robots(&mut self, replica: String) {
        if self.role != WorkerRole::All && !self.approved_source_mode() {
            self.trial.robots = Some(Arc::new(TrialRobots {
                replica,
                slots: Arc::new(Semaphore::new(8)),
            }));
        }
    }

    pub(crate) async fn forward_trial_robots(&self, url: &str, probe_id: Uuid, browser: bool) {
        if !self.approved_source_mode()
            && url.len() <= 8192
            && parse_canonical_http_url(url).is_some()
            && let Some(peers) = &self.trial.wake
            && let Ok(body) =
                serde_json::to_vec(&json!({"url": url, "probe_id": probe_id, "browser": browser}))
        {
            peers.post("/internal/trial-robots", &body).await;
        }
    }

    pub(crate) async fn start_trial_robots(
        &self,
        url: String,
        probe_id: Uuid,
        browser: bool,
    ) -> bool {
        let Some(robots) = &self.trial.robots else {
            return false;
        };
        let lane = match (self.role, browser) {
            (WorkerRole::Http, false) => "http",
            (WorkerRole::Browser, true) => "browser",
            _ => return false,
        };
        let Ok(permit) = robots.slots.clone().try_acquire_owned() else {
            return false;
        };
        if url.len() > 8192
            || !parse_canonical_http_url(&url)
                .is_some_and(|parsed| parsed.username().is_empty() && parsed.password().is_none())
        {
            return false;
        }
        let Some(host) = host_of_url(&url) else {
            return false;
        };
        if !self
            .frontier
            .owns_partition(&robots.replica, lane, partition_of(&host))
            .await
            .unwrap_or(false)
        {
            return false;
        }
        let Ok(origin) = crawl4rs_core::origin(&url) else {
            return false;
        };
        let crawler = self.crawler.clone();
        crawl4rs_async::spawn_detached(async move {
            let _permit = permit;
            let started = Instant::now();
            let probe = async {
                let pipeline = crawler.pipeline();
                screen_public_url_diagnosed(&url).await?;
                if pipeline.site_policies.iter().any(|site| {
                    site.prohibited && crawl4rs_core::prefix_matches(&site.url_prefix, &url)
                }) {
                    return Ok(false);
                }
                pipeline
                    .robots
                    .allowed_public(&url, &pipeline.default_user_agent, true)
                    .await
            };
            let completed = matches!(
                crawl4rs_async::timeout(
                    Duration::from_secs(12),
                    crawl4rs_core::with_page_probe(Some((origin, probe_id.to_string())), probe)
                )
                .await,
                Ok(Ok(_))
            );
            tracing::info!(
                completed,
                elapsed_ms = started.elapsed().as_millis(),
                "trial robots preflight"
            );
        });
        true
    }

    pub(super) fn wait_trial_result(&self, id: &str) -> Option<TrialResultWait> {
        self.trial.results.wait(id)
    }

    pub(crate) fn relay_trial_result(&self, id: &str, doc: PageDocument) -> bool {
        if !doc.card.success
            || doc.markdown.is_empty()
            || !doc
                .billing
                .as_ref()
                .is_some_and(|billing| billing.crawl_id.as_deref() == Some(id))
        {
            return false;
        }
        self.notify_trial_result(id, TrialResult::Early(Box::new(doc)))
    }

    pub(crate) fn notify_trial_result(&self, id: &str, result: TrialResult) -> bool {
        self.trial.results.notify(id, result)
    }

    pub(crate) fn trial_fetch_token_matches(&self, presented: &str) -> bool {
        let token = self.board_token.read().expect("board token lock poisoned");
        self.role != WorkerRole::All
            && token.as_deref().is_some_and(|token| {
                !token.is_empty() && bool::from(token.as_bytes().ct_eq(presented.as_bytes()))
            })
    }

    pub(crate) fn notify_page_fetcher(&self, presented: &str, target: Option<(&str, u32)>) -> bool {
        if !self.trial_fetch_token_matches(presented) {
            return false;
        }
        if let Some((lane, partition)) = target
            && partition < crawl4rs_control::partitions()
            && let Some(lane) = self
                .role
                .lanes()
                .iter()
                .copied()
                .find(|&candidate| candidate == lane)
            && let Ok(mut hints) = self.trial.wake_partitions.lock()
        {
            hints.insert((lane, partition));
        }
        // A stored permit covers a wake received between two frontier polls.
        self.frontier_notify.notify_one();
        true
    }
    pub(super) fn take_wake_partitions(&self, lane: &'static str, owned: &[u32]) -> Vec<u32> {
        let Ok(mut hints) = self.trial.wake_partitions.lock() else {
            return Vec::new();
        };
        let mut pending = Vec::new();
        hints.retain(|&(candidate, partition)| {
            if candidate != lane {
                return true;
            }
            if owned.contains(&partition) {
                pending.push(partition);
            }
            false
        });
        pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expired_guard_cannot_remove_a_replacement_reservation() {
        let results = Arc::new(TrialResults::default());
        let expired = results.reserve("crawl").unwrap();
        // Reservations use wall-clock Instant; wait out the TTL on the island timer.
        crawl4rs_async::sleep(RESERVATION_TTL + Duration::from_millis(20)).await;
        let replacement = results.reserve("crawl").unwrap();

        drop(expired);
        assert!(results.notify("crawl", TrialResult::Committed));
        replacement.retain_until_wait();
        let mut waiter = results.wait("crawl").unwrap();
        assert!(matches!(
            waiter.receiver.try_recv(),
            Ok(TrialResult::Committed)
        ));
    }

    #[tokio::test]
    async fn consumed_guard_cannot_remove_a_reservation_with_the_same_deadline() {
        let results = Arc::new(TrialResults::default());
        let consumed = results.reserve("crawl").unwrap();
        drop(results.wait("crawl").unwrap());
        let replacement = results.reserve("crawl").unwrap();
        // Drop uses Arc identity, not exact Instant equality, so a replacement
        // created moments later must stay registered.
        assert!(!std::sync::Arc::ptr_eq(
            &consumed.reservation,
            &replacement.reservation
        ));

        drop(consumed);
        assert!(results.notify("crawl", TrialResult::Committed));
    }

    #[tokio::test]
    async fn trial_commit_notification_wakes_only_the_registered_crawl() {
        let results = Arc::new(TrialResults::default());
        let mut waiter = results.wait("first").unwrap();
        let mut other = results.wait("second").unwrap();

        assert!(results.notify("first", TrialResult::Committed));
        assert!(matches!(
            (&mut waiter.receiver).await,
            Ok(TrialResult::Committed)
        ));
        assert!(other.receiver.try_recv().is_err());
        assert!(!results.notify("first", TrialResult::Committed));

        drop(other);
        assert!(!results.notify("second", TrialResult::Committed));
        assert!(results.wait("second").is_some());

        let pending = results.reserve("before-submit").unwrap();
        assert!(results.notify("before-submit", TrialResult::Committed));
        pending.retain_until_wait();
        let mut waiter = results.wait("before-submit").unwrap();
        assert!(matches!(
            (&mut waiter.receiver).await,
            Ok(TrialResult::Committed)
        ));

        drop(results.reserve("cancelled-submit").unwrap());
        assert!(!results.notify("cancelled-submit", TrialResult::Committed));
    }
}
