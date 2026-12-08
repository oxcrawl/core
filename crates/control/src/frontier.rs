//! Shared frontier. Production replicas claim logical partitions; a fixed
//! process id is not part of the queue.

use crate::error::ControlError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
#[cfg(any(test, feature = "local"))]
use std::collections::{HashMap, VecDeque};
#[cfg(any(test, feature = "local"))]
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(any(test, feature = "local"))]
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_64;

/// Default logical partitions. Override with `CRAWL4RS_PARTITIONS` (cluster-wide).
/// Keep this at least about `2 × fetch_replicas` so a new pod can take a share.
pub const PARTITIONS: u32 = 256;
/// How long a partition claim or replica heartbeat stays valid.
#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) const CLAIM_MS: u64 = 15_000;
/// Minimum time between refreshes of a partition claim that the worker keeps.
pub const CLAIM_REFRESH_MS: u64 = 5_000;
/// Shortest interval between live-key heartbeats.
pub const LIVE_REFRESH_MS: u64 = 3_000;
/// How long a pulled item stays leased before another replica may take it again.
pub const LEASE_MS: u64 = 180_000;
/// Renewal interval for a running item, set to one third of the lease duration.
pub const LEASE_RENEW_MS: u64 = LEASE_MS / 3;
/// An item whose lease expired more than this many times is failed instead of pulled again.
pub const MAX_REDELIVERIES: u32 = 5;
#[cfg(any(test, feature = "tikv"))]
pub(crate) const TOKEN_MILLI: i64 = 1_000;

/// Runtime partition count. All replicas must agree; changing it requires an empty frontier.
pub fn partitions() -> u32 {
    static N: OnceLock<u32> = OnceLock::new();
    *N.get_or_init(|| {
        std::env::var("OXCRAWL_PARTITIONS")
            .or_else(|_| std::env::var("CRAWL4RS_PARTITIONS"))
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|n| *n >= 1)
            .unwrap_or(PARTITIONS)
    })
}

/// True when a kept partition claim should be rewritten to refresh its lease.
pub fn claim_needs_refresh(now: u64, at_ms: u64) -> bool {
    now.saturating_sub(at_ms) >= CLAIM_REFRESH_MS
}

/// True when a live heartbeat should be rewritten.
pub fn live_needs_refresh(now: u64, at_ms: u64) -> bool {
    now.saturating_sub(at_ms) >= LIVE_REFRESH_MS
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrontierItem {
    /// Stable across retries and HTTP-to-browser handoff.
    #[serde(default)]
    pub logical_page_id: String,
    /// Carries the logical page deadline and attempt history across worker lanes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_execution: Option<crawl4rs_core::ExecutionReport>,
    pub id: String,
    pub crawl_id: String,
    pub tenant: String,
    pub url: String,
    pub host: String,
    /// Partition index in `0..partitions()`. Any replica that currently holds the claim may pull it.
    pub shard: u32,
    pub attempt: u32,
    #[serde(default)]
    pub depth: u32,
    /// `http` or `browser`. Empty means http.
    #[serde(default)]
    pub lane: String,
    /// Times the lease expired and another pull took the item. Not the same as `attempt`.
    #[serde(default)]
    pub redelivered: u32,
    /// New for every delivery, including retries that reset redelivered.
    #[serde(default)]
    pub lease_token: String,
}

/// Outcome of closing a stopped delivery in the regional queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoppedDelivery {
    Expired,
    Acknowledged,
    AlreadyAcknowledged,
}

pub fn item_lane(item: &FrontierItem) -> &str {
    if item.lane == "browser" {
        "browser"
    } else {
        "http"
    }
}

pub fn partition_of(host: &str) -> u32 {
    let name = if host.is_empty() {
        "_".to_string()
    } else {
        crawl4rs_core::registrable_host(host)
    };
    (xxh3_64(name.as_bytes()) % u64::from(partitions())) as u32
}

pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) fn next_wake_epoch(previous: u64) -> u64 {
    unix_ms().max(previous.saturating_add(1))
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldClaim {
    pub partition: u32,
    pub replica: String,
    pub at_ms: u64,
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClaimPlan {
    pub keep: Vec<u32>,
    pub take: Vec<u32>,
    pub release: Vec<u32>,
}

/// `others` is the number of live replicas in this lane besides the caller.
#[cfg(any(test, feature = "local", feature = "tikv"))]
fn plan_claims(owned: &[u32], free: &[u32], others: usize) -> ClaimPlan {
    let parts = partitions();
    let live = others.saturating_add(1).max(1);
    let target = (parts as usize).div_ceil(live);
    let mut owned: Vec<u32> = owned.iter().copied().filter(|part| *part < parts).collect();
    owned.sort_unstable();
    owned.dedup();
    let mut free: Vec<u32> = free.iter().copied().filter(|part| *part < parts).collect();
    free.sort_unstable();
    free.dedup();
    if owned.len() > target {
        let release = owned.split_off(target);
        ClaimPlan {
            keep: owned,
            take: Vec::new(),
            release,
        }
    } else {
        let take = free.into_iter().take(target - owned.len()).collect();
        ClaimPlan {
            keep: owned,
            take,
            release: Vec::new(),
        }
    }
}

/// Split live claims into what this replica should hold. Expired claims are free.
/// A live owner hides an older claim for the same partition.
/// Without a complete count of other replicas, retain only existing live claims.
#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) fn classify_claims(
    now: u64,
    replica: &str,
    claims: &[HeldClaim],
    others: Option<usize>,
) -> ClaimPlan {
    let parts = partitions();
    let mut live_self = HashSet::new();
    let mut live_other = HashSet::new();
    for claim in claims {
        if claim.partition >= parts || claim.replica.is_empty() {
            continue;
        }
        if now.saturating_sub(claim.at_ms) >= CLAIM_MS {
            continue;
        }
        if claim.replica == replica {
            live_self.insert(claim.partition);
        } else {
            live_other.insert(claim.partition);
        }
    }
    let mut owned = Vec::new();
    let mut free = Vec::new();
    for part in 0..parts {
        if live_self.contains(&part) {
            owned.push(part);
        } else if !live_other.contains(&part) {
            free.push(part);
        }
    }
    match others {
        Some(others) => plan_claims(&owned, &free, others),
        None => ClaimPlan {
            keep: owned,
            take: Vec::new(),
            release: Vec::new(),
        },
    }
}

/// One token from a shared host budget. `None` leaves the previous row unchanged.
#[cfg(any(test, feature = "tikv"))]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct RateRow {
    pub tokens_milli: i64,
    pub updated_ms: u64,
}

#[cfg(any(test, feature = "tikv"))]
pub(crate) fn take_token(row: Option<RateRow>, now_ms: u64, rps_milli: i64) -> Option<RateRow> {
    let rps_milli = rps_milli.max(1);
    let burst = rps_milli.max(TOKEN_MILLI);
    let mut row = row.unwrap_or(RateRow {
        tokens_milli: burst,
        updated_ms: now_ms,
    });
    let elapsed = now_ms.saturating_sub(row.updated_ms);
    let refill = (elapsed as i128) * i128::from(rps_milli) / 1_000;
    row.tokens_milli = (i128::from(row.tokens_milli) + refill).clamp(0, i128::from(burst)) as i64;
    row.updated_ms = now_ms;
    if row.tokens_milli >= TOKEN_MILLI {
        row.tokens_milli -= TOKEN_MILLI;
        Some(row)
    } else {
        None
    }
}

#[derive(Default)]
pub struct FrontierPull {
    pub items: Vec<FrontierItem>,
    /// When to try again if no new wake arrives.
    pub retry_at_ms: Option<u64>,
}

/// Process-local counts of completed partition pulls in a worker lane.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PartitionPullMetrics {
    pub succeeded: u64,
    pub failed: u64,
}

#[async_trait]
pub trait Frontier: Send + Sync {
    /// Age of the oldest timestamped pending delivery in the lane, in milliseconds.
    /// Zero represents an empty age index. Unsupported backends return no sample.
    async fn oldest_pending_age_ms(&self, _lane: &str) -> Result<Option<u64>, ControlError> {
        Ok(None)
    }

    /// Return the number of retryable state transaction conflicts observed by this process.
    fn transaction_conflicts(&self) -> Option<u64> {
        None
    }

    /// Return the current counters if this backend tracks partition pulls.
    fn partition_pull_metrics(&self, _lane: &str) -> Option<PartitionPullMetrics> {
        None
    }

    async fn enqueue(&self, item: FrontierItem) -> Result<(), ControlError>;
    /// Queue the next lane. Returns `true` when the replacement, source completion, and
    /// destination wake epoch were committed together. With `false`, the caller records
    /// the source completion and signals the destination separately.
    ///
    /// The caller still acknowledges the source lease and preserves the destination ID
    /// on retries. Atomic implementations deduplicate retries by source delivery.
    async fn handoff(
        &self,
        _source: &FrontierItem,
        next: FrontierItem,
    ) -> Result<bool, ControlError> {
        self.enqueue(next).await?;
        Ok(false)
    }
    /// Lease up to `limit` items from `partitions` in `lane`.
    /// Replica loops use [`Self::pull_claimed`] to enforce partition ownership.
    async fn pull(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<Vec<FrontierItem>, ControlError>;
    async fn pull_with_retry(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        Ok(FrontierPull {
            items: self.pull(partitions, lane, limit).await?,
            retry_at_ms: None,
        })
    }
    /// Lease work from the replica's assigned partitions. Distributed stores
    /// validate ownership in the transaction that issues the delivery lease.
    async fn pull_claimed(
        &self,
        _replica: &str,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        self.pull_with_retry(partitions, lane, limit).await
    }
    /// Pull freshly enqueued work without processing expired leases.
    async fn pull_enqueued(
        &self,
        _replica: Option<&str>,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        self.pull_with_retry(partitions, lane, limit).await
    }
    /// Lease an explicitly offered queued page for an already-reserved worker slot.
    /// The durable queue remains available if the offer cannot be accepted.
    async fn lease_offered_page(
        &self,
        _crawl_id: &str,
        _item_id: &str,
        _lane: &str,
    ) -> Result<Option<FrontierItem>, ControlError> {
        Ok(None)
    }
    async fn ack(&self, id: &str) -> Result<(), ControlError>;
    async fn ack_item(&self, item: &FrontierItem) -> Result<(), ControlError> {
        self.ack(&item.id).await
    }
    /// Finish and acknowledge a stopped item atomically. A running crawl can
    /// be expired only if its creation time is strictly before `expire_before`.
    /// Local fixtures return `None` and keep their separate job store path.
    async fn finish_stopped(
        &self,
        _item: &FrontierItem,
        _expire_before: Option<i64>,
    ) -> Result<Option<StoppedDelivery>, ControlError> {
        Ok(None)
    }
    /// Extends the lease of an item that is still running. Without this a page that runs past
    /// the lease duration is pulled again by another replica. Stores that never
    /// expire leases can use the default implementation.
    async fn renew(&self, _item: &FrontierItem) -> Result<(), ControlError> {
        Ok(())
    }
    /// Check that a provisional response has time to leave under the current lease.
    /// Stores without a snapshot implementation can continue to renew first.
    async fn verify_relay_lease(
        &self,
        item: &FrontierItem,
        _send_budget_ms: u64,
    ) -> Result<(), ControlError> {
        self.renew(item).await
    }
    /// Refresh this replica's live key without rescanning claims.
    async fn heartbeat(&self, replica: &str, lane: &str) -> Result<(), ControlError>;
    /// Take or release partitions in `lane`. Does not rewrite the live key.
    async fn claim(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError>;
    /// Refresh a running worker's assignments. Distributed implementations
    /// fence assignment writes against expiry or removal of the live record.
    async fn claim_live(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError> {
        self.claim(replica, lane).await
    }
    /// Leave the lane after the worker stops pulling and drains its deliveries.
    async fn leave_lane(&self, _replica: &str, _lane: &str) -> Result<(), ControlError> {
        Ok(())
    }
    /// Advisory partition lookup for robots probes. Queue delivery still claims a lease.
    async fn owns_partition(
        &self,
        _replica: &str,
        _lane: &str,
        _partition: u32,
    ) -> Result<bool, ControlError> {
        Ok(false)
    }
    /// Advance the lane wake epoch so idle fetchers can notice new work.
    async fn signal_work(&self, lane: &str) -> Result<(), ControlError>;
    /// Current wake epoch for `lane` (0 when unset).
    async fn wake_epoch(&self, lane: &str) -> Result<u64, ControlError>;
    async fn enqueue_many(&self, items: Vec<FrontierItem>) -> Result<(), ControlError> {
        let mut lanes = HashSet::new();
        for item in items {
            lanes.insert(item_lane(&item).to_string());
            self.enqueue(item).await?;
        }
        for lane in lanes {
            self.signal_work(&lane).await?;
        }
        Ok(())
    }
    async fn validate_cluster(&self) -> Result<(), ControlError> {
        Ok(())
    }
    fn is_distributed(&self) -> bool {
        false
    }
}

#[cfg(any(test, feature = "local"))]
struct MemoryClaim {
    lane: String,
    partition: u32,
    replica: String,
    at_ms: u64,
}

#[cfg(any(test, feature = "local"))]
struct MemoryMeta {
    presence: HashMap<(String, String), u64>,
    claims: Vec<MemoryClaim>,
    wake: HashMap<String, u64>,
}

/// Single-process frontier. Interactive calls never enqueue unless the caller opts into [`Self::cluster`].
#[cfg(any(test, feature = "local"))]
pub struct MemoryFrontier {
    queued: Mutex<HashMap<u32, VecDeque<FrontierItem>>>,
    inflight: Mutex<HashMap<String, FrontierItem>>,
    meta: Mutex<MemoryMeta>,
    distributed: bool,
}

#[cfg(any(test, feature = "local"))]
impl MemoryFrontier {
    pub fn new() -> Self {
        Self {
            queued: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            meta: Mutex::new(MemoryMeta {
                presence: HashMap::new(),
                claims: Vec::new(),
                wake: HashMap::new(),
            }),
            distributed: false,
        }
    }

    /// Same queue as [`Self::new`], but admit treats it as a cluster frontier.
    pub fn cluster() -> Self {
        Self {
            queued: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            meta: Mutex::new(MemoryMeta {
                presence: HashMap::new(),
                claims: Vec::new(),
                wake: HashMap::new(),
            }),
            distributed: true,
        }
    }
}

#[cfg(any(test, feature = "local"))]
impl Default for MemoryFrontier {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "local"))]
#[async_trait]
impl Frontier for MemoryFrontier {
    async fn enqueue(&self, mut item: FrontierItem) -> Result<(), ControlError> {
        if item.id.is_empty() {
            item.id = Uuid::new_v4().to_string();
        }
        if item.lane.is_empty() {
            item.lane = "http".to_string();
        }
        let mut queued = self
            .queued
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        queued.entry(item.shard).or_default().push_back(item);
        Ok(())
    }

    async fn pull(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<Vec<FrontierItem>, ControlError> {
        let wanted: HashSet<u32> = partitions.iter().copied().collect();
        let mut queued = self
            .queued
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let mut inflight = self
            .inflight
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let limit = limit.max(1);
        let mut batch = Vec::new();
        let shards: Vec<u32> = queued
            .keys()
            .copied()
            .filter(|shard| wanted.contains(shard))
            .collect();
        for shard in shards {
            if batch.len() >= limit {
                break;
            }
            let Some(queue) = queued.get_mut(&shard) else {
                continue;
            };
            let mut kept = VecDeque::new();
            while let Some(item) = queue.pop_front() {
                if batch.len() < limit && item_lane(&item) == lane {
                    inflight.insert(item.id.clone(), item.clone());
                    batch.push(item);
                } else {
                    kept.push_back(item);
                }
            }
            *queue = kept;
        }
        Ok(batch)
    }

    async fn ack(&self, id: &str) -> Result<(), ControlError> {
        let mut inflight = self
            .inflight
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        inflight.remove(id);
        Ok(())
    }

    async fn heartbeat(&self, replica: &str, lane: &str) -> Result<(), ControlError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let now = unix_ms();
        meta.presence
            .insert((lane.to_string(), replica.to_string()), now);
        meta.presence
            .retain(|_, at| now.saturating_sub(*at) < CLAIM_MS);
        Ok(())
    }

    async fn claim(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let now = unix_ms();
        meta.presence
            .retain(|_, at| now.saturating_sub(*at) < CLAIM_MS);
        let others = meta
            .presence
            .keys()
            .filter(|(present_lane, id)| present_lane == lane && id != replica)
            .count();
        let held: Vec<HeldClaim> = meta
            .claims
            .iter()
            .filter(|claim| claim.lane == lane)
            .map(|claim| HeldClaim {
                partition: claim.partition,
                replica: claim.replica.clone(),
                at_ms: claim.at_ms,
            })
            .collect();
        let plan = classify_claims(now, replica, &held, Some(others));
        let released: HashSet<u32> = plan.release.iter().copied().collect();
        let ages: HashMap<u32, u64> = held
            .iter()
            .filter(|claim| claim.replica == replica)
            .map(|claim| (claim.partition, claim.at_ms))
            .collect();
        meta.claims.retain(|claim| {
            if claim.lane != lane {
                return true;
            }
            if claim.replica == replica && released.contains(&claim.partition) {
                return false;
            }
            if claim.replica != replica && now.saturating_sub(claim.at_ms) >= CLAIM_MS {
                return false;
            }
            true
        });
        for partition in &plan.take {
            if let Some(claim) = meta.claims.iter_mut().find(|claim| {
                claim.lane == lane && claim.partition == *partition && claim.replica == replica
            }) {
                claim.at_ms = now;
            } else {
                meta.claims.push(MemoryClaim {
                    lane: lane.to_string(),
                    partition: *partition,
                    replica: replica.to_string(),
                    at_ms: now,
                });
            }
        }
        for partition in &plan.keep {
            let at_ms = ages.get(partition).copied().unwrap_or(0);
            if !claim_needs_refresh(now, at_ms) {
                continue;
            }
            if let Some(claim) = meta.claims.iter_mut().find(|claim| {
                claim.lane == lane && claim.partition == *partition && claim.replica == replica
            }) {
                claim.at_ms = now;
            } else {
                meta.claims.push(MemoryClaim {
                    lane: lane.to_string(),
                    partition: *partition,
                    replica: replica.to_string(),
                    at_ms: now,
                });
            }
        }
        let mut held = plan.keep;
        held.extend(plan.take);
        Ok(held)
    }

    async fn leave_lane(&self, replica: &str, lane: &str) -> Result<(), ControlError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        meta.presence.remove(&(lane.to_owned(), replica.to_owned()));
        meta.claims
            .retain(|claim| claim.lane != lane || claim.replica != replica);
        let epoch = meta.wake.entry(lane.to_owned()).or_default();
        *epoch = next_wake_epoch(*epoch);
        Ok(())
    }

    async fn signal_work(&self, lane: &str) -> Result<(), ControlError> {
        let mut meta = self
            .meta
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let epoch = meta.wake.entry(lane.to_owned()).or_default();
        *epoch = next_wake_epoch(*epoch);
        Ok(())
    }

    async fn wake_epoch(&self, lane: &str) -> Result<u64, ControlError> {
        let meta = self
            .meta
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        Ok(meta.wake.get(lane).copied().unwrap_or(0))
    }

    fn is_distributed(&self) -> bool {
        self.distributed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, shard: u32, lane: &str) -> FrontierItem {
        FrontierItem {
            logical_page_id: String::new(),
            page_execution: None,
            id: id.into(),
            crawl_id: "c".into(),
            tenant: "t".into(),
            url: "https://example.com".into(),
            host: "example.com".into(),
            shard,
            attempt: 0,
            depth: 0,
            lane: lane.into(),
            redelivered: 0,
            lease_token: String::new(),
        }
    }

    #[tokio::test]
    async fn pull_is_per_partition_and_ack_drops_the_lease() {
        let frontier = MemoryFrontier::new();
        frontier.enqueue(item("a", 1, "http")).await.unwrap();
        assert!(frontier.pull(&[0], "http", 10).await.unwrap().is_empty());
        let pulled = frontier.pull(&[1], "http", 10).await.unwrap();
        assert_eq!(pulled.len(), 1);
        assert!(frontier.pull(&[1], "http", 10).await.unwrap().is_empty());
        frontier.ack(&pulled[0].id).await.unwrap();
    }

    #[tokio::test]
    async fn http_pull_leaves_browser_items() {
        let frontier = MemoryFrontier::cluster();
        frontier
            .enqueue(item("b", partition_of("example.com"), "browser"))
            .await
            .unwrap();
        let parts = frontier.claim("http-1", "http").await.unwrap();
        assert!(frontier.pull(&parts, "http", 10).await.unwrap().is_empty());
        let parts = frontier.claim("browser-1", "browser").await.unwrap();
        assert_eq!(frontier.pull(&parts, "browser", 10).await.unwrap().len(), 1);
    }

    #[test]
    fn a_live_owner_hides_an_expired_claim() {
        let claims = vec![
            HeldClaim {
                partition: 1,
                replica: "old".into(),
                at_ms: 0,
            },
            HeldClaim {
                partition: 1,
                replica: "new".into(),
                at_ms: 50_000,
            },
        ];
        let plan = classify_claims(50_000, "old", &claims, Some(1));
        assert!(!plan.keep.contains(&1));
        assert!(!plan.take.contains(&1));
    }

    #[test]
    fn incomplete_presence_keeps_only_existing_live_claims() {
        let now = 50_000;
        let claims = [
            HeldClaim {
                partition: 0,
                replica: "self".into(),
                at_ms: now,
            },
            HeldClaim {
                partition: 1,
                replica: "self".into(),
                at_ms: now - CLAIM_MS,
            },
            HeldClaim {
                partition: 2,
                replica: "peer".into(),
                at_ms: now,
            },
        ];
        let plan = classify_claims(now, "self", &claims, None);
        assert_eq!(plan.keep, [0]);
        assert!(plan.take.is_empty());
        assert!(plan.release.is_empty());
    }

    #[test]
    fn a_second_replica_takes_half_once_the_first_releases() {
        let parts = partitions();
        let all: Vec<u32> = (0..parts).collect();
        let first = plan_claims(&[], &all, 0);
        assert_eq!(first.take.len(), parts as usize);
        assert!(first.release.is_empty());
        let shrink = plan_claims(&first.take, &[], 1);
        assert_eq!(shrink.keep.len(), (parts as usize) / 2);
        assert_eq!(shrink.release.len(), (parts as usize) / 2);
        let second = plan_claims(&[], &shrink.release, 1);
        assert_eq!(second.take.len(), (parts as usize) / 2);
    }

    #[tokio::test]
    async fn heartbeat_and_claim_are_separate_and_wake_bumps() {
        let frontier = MemoryFrontier::cluster();
        frontier.heartbeat("a", "http").await.unwrap();
        let owned = frontier.claim("a", "http").await.unwrap();
        assert_eq!(owned.len(), partitions() as usize);
        assert_eq!(frontier.wake_epoch("http").await.unwrap(), 0);
        frontier.signal_work("http").await.unwrap();
        assert!(frontier.wake_epoch("http").await.unwrap() > 0);
    }

    #[tokio::test]
    async fn waking_after_a_handoff_advances_the_epoch_even_if_the_clock_is_behind() {
        let frontier = MemoryFrontier::cluster();
        let future_epoch = unix_ms() + 60_000;
        frontier
            .meta
            .lock()
            .unwrap()
            .wake
            .insert("http".into(), future_epoch);
        frontier.leave_lane("departing", "http").await.unwrap();
        frontier.signal_work("http").await.unwrap();
        assert_eq!(frontier.wake_epoch("http").await.unwrap(), future_epoch + 2);
        assert_eq!(frontier.wake_epoch("browser").await.unwrap(), 0);
    }

    #[test]
    fn one_shared_budget_rejects_the_second_token() {
        let first = take_token(None, 1_000, 1_000).unwrap();
        assert_eq!(first.tokens_milli, 0);
        assert!(take_token(Some(first.clone()), 1_000, 1_000).is_none());
        let later = take_token(Some(first), 2_000, 1_000).unwrap();
        assert_eq!(later.tokens_milli, 0);
    }

    #[test]
    fn kept_claims_refresh_only_after_the_window() {
        assert!(!claim_needs_refresh(4_999, 0));
        assert!(claim_needs_refresh(5_000, 0));
        assert!(claim_needs_refresh(20_000, 14_000));
    }
}
