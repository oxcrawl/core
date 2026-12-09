//! TiKV transaction implementation for [`TikvStore`].

use super::frontier_keys::{
    LEASE_KEYS, LIVE_KEYS, QUEUE_KEYS, ack_key, claim_key, claim_prefix, frontier_index_key,
    frontier_index_prefix, lease_key, lease_prefix, live_key, live_prefix, queue_host_prefix,
    queue_key, queue_prefix, rate_key, wake_key,
};
use super::projections::{
    projection_expiry_key, purge_projection_batch, write_page_with_retention,
};
use super::public_archive::{
    PUBLIC_ARCHIVE, PUBLIC_ARCHIVE_ORIGIN, PUBLIC_BY_ID, PUBLIC_BY_ORIGIN, PUBLIC_ORIGINS,
    PUBLIC_RECORDS, PUBLIC_RETENTION_SECS, PublicRecordQuery, SIGNATURE_LOOKUP,
    SIGNATURE_LOOKUP_EXPIRY, SIGNATURE_LOOKUP_TTL, archive_cursor, archive_entry,
    crawl_signature_digest, departure_archive_keys, gc_public_origins, origin_digest,
    parse_archive_query, parse_public_record_query, project_archive_entry,
    public_departure_crawl_id, public_record_cursor, public_record_page, register_public_origin,
    valid_signature_digest,
};
pub(in crate::tikv) use crate::error::ControlError;
pub(in crate::tikv) use crate::frontier::unix_ms;
use crate::frontier::{
    CLAIM_MS, Frontier, FrontierItem, FrontierPull, HeldClaim, LEASE_MS, PartitionPullMetrics,
    RateRow, StoppedDelivery, TOKEN_MILLI, claim_needs_refresh, classify_claims, item_lane,
    next_wake_epoch, partitions, take_token,
};
use crate::job::{
    AuditAnchorClaim, AuditCursor, CrawlEvent, CrawlHeader, CrawlListingScope, CrawlProgress,
    CrawlSummary, EventWindow, ItemFinish, JobStore, MAX_EVENT_SCAN_ROWS, PageUsage, PageWrite,
    PublicDeparture, PublicSigningRecord, StoredPage, approved_policy_binding, extracted_expiry,
    redact_expired_projection,
};
use crate::ledger::{UsageLedger, today};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
pub(in crate::tikv) use tikv_client::Transaction;
use tikv_client::transaction::ResolveLocksOptions;
use tikv_client::{
    CheckLevel, Key, Timestamp, TimestampExt, TransactionClient, TransactionOptions,
};
use tokio::sync::Mutex;
use xxhash_rust::xxh3::xxh3_64;

/// Partitions scanned concurrently by one `pull`.
const PULL_FANOUT: usize = 16;
/// A recently queued partition is a hint. Continue sweeping the normal
/// queue regularly so old producers and expired leases still make progress.
const HTTP_QUEUE_HINT_PREFIX: &str = "c4/queue-hint/http/";
const HTTP_QUEUE_HINT_REFRESH_MS: u64 = 100;
const BROWSER_QUEUE_HINT_PREFIX: &str = "c4/queue-hint/browser/";
const BROWSER_QUEUE_HINT_AGE_MS: u64 = 10_000;
const BROWSER_RECOVERY_INTERVAL_MS: u64 = 2_000;
const BROWSER_HINT_RECHECK_MS: u64 = 250;
/// Items written by one `enqueue_many` transaction.
const ENQUEUE_BATCH: usize = 128;
const MAX_ADMITTED_PAGES: u32 = 100;
/// Keys removed by one transaction while deleting a crawl. Keeps each commit small.
const DELETE_BATCH: u32 = 512;
/// Maximum heartbeat scan window for a single claim transaction.
const LIVE_SCAN_LIMIT: u32 = 1024;
/// Windows `pull_partition` reads from one partition before it gives up.
const QUEUE_SCANS: usize = 16;
/// Only inspect locks at least this far past the usual TiKV transaction TTL.
const STOPPED_LOCK_MIN_AGE_MS: i64 = 5 * 60 * 1000;

/// Wait before retrying a conflicted transaction: exponential, capped, with jitter so
/// replicas that collided on one key do not collide again together.
fn conflict_backoff(attempt: u32) -> std::time::Duration {
    let base = (4u64 << attempt.min(6)).min(200);
    let jitter = u64::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0),
    ) % base.max(1);
    std::time::Duration::from_millis(base + jitter)
}

// The SDK spawns transport work and creates Tokio timers while it is polled.
// Enter the island only for that poll. The calling task retains its lease scope
// and owns cancellation even when it runs on compio.
async fn poll_tikv<F: Future>(operation: F) -> F::Output {
    let mut operation = std::pin::pin!(operation);
    std::future::poll_fn(|cx| crawl4rs_async::island::with_entered(|| operation.as_mut().poll(cx)))
        .await
}

macro_rules! state_txn {
    ($self:expr, $txn:ident, $body:block) => {{ state_txn!($self, $txn, true, $body) }};
    ($self:expr, $txn:ident, $fence:literal, $body:block) => {{
        poll_tikv(async {
            let mut attempt = 0;
            loop {
                // Browser cancellation can drop this future before commit. Optimistic
                // mutations are still buffered then, so dropping them must not panic.
                let mut $txn = $self
                    .client
                    .begin_with_options(
                        TransactionOptions::new_optimistic().drop_check(CheckLevel::Warn),
                    )
                    .await
                    .map_err(txn_error)?;
                let outcome = async {
                    if $fence && let Some(item) = crate::lease::active_item() {
                        check_item_lease(&mut $txn, &item).await?;
                    }
                    $body
                }
                .await;
                let error = match outcome {
                    Ok(value) => match $txn.commit().await {
                        Ok(_) => break Ok(value),
                        Err(error) => txn_commit_error(error),
                    },
                    Err(error) => error,
                };
                // A lost commit response may describe a successful transaction.
                // Leave any locks for TiKV to resolve before the fenced retry.
                if !matches!(error, ControlError::TiKvCommitUnknown) {
                    let _ = $txn.rollback().await;
                }
                // The lease read itself can conflict. Retry with a fresh timestamp
                // and check ownership again before writing.
                if !matches!(error, ControlError::TiKvRetryableConflict) {
                    break Err(error);
                }
                $self.transaction_conflicts.fetch_add(1, Ordering::Relaxed);
                if attempt == 7 {
                    break Err(error);
                }
                tokio::time::sleep(conflict_backoff(attempt)).await;
                attempt += 1;
            }
        })
        .await
    }};
}

#[derive(Default)]
struct PartitionPullCounters {
    succeeded: AtomicU64,
    failed: AtomicU64,
}

pub struct TikvStore {
    client: TransactionClient,
    contract: Option<crate::ClusterContract>,
    rps_milli: i64,
    shard_page_usage: bool,
    benchmark_rate_override: Option<BenchmarkRateOverride>,
    /// Rotates where `pull` starts so a busy low partition cannot starve the rest.
    pull_cursor: AtomicUsize,
    transaction_conflicts: AtomicU64,
    http_partition_pulls: PartitionPullCounters,
    browser_partition_pulls: PartitionPullCounters,
    http_hint_cursor: AtomicUsize,
    http_recovery_at_ms: AtomicU64,
    browser_hint_cursor: AtomicUsize,
    browser_recovery_at_ms: AtomicU64,
    /// Last lease examined by lane and partition. Recovery scans resume after this key.
    lease_scan_cursors: Box<[[Mutex<Option<Key>>; 2]]>,
}

/// Crawl header fields. Counters and sequences live on separate keys so
/// `append_page` does not contend with `finish_item`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CrawlRow {
    id: String,
    tenant: String,
    status: String,
    idempotency_key: Option<String>,
    webhook_url: Option<String>,
    payload_json: String,
    /// Legacy counters kept for rows written before the split.
    #[serde(default)]
    remaining: i64,
    #[serde(default)]
    enqueued: i64,
    #[serde(default)]
    page_limit: i64,
    #[serde(default)]
    page_seq: i64,
    #[serde(default)]
    event_seq: i64,
    #[serde(default)]
    created_at: i64,
    #[serde(default)]
    webhook_result: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct CrawlCounters {
    remaining: i64,
    enqueued: i64,
    page_limit: i64,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct DiscoveryDeduplication {
    batch: bool,
    deduplicate_similar: bool,
    ignore_query: bool,
}

impl DiscoveryDeduplication {
    fn key(&self, url: &str) -> String {
        crawl4rs_core::discovery_url_key(url, self.deduplicate_similar, self.ignore_query)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Lease {
    item: FrontierItem,
    at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AckRef {
    shard: u32,
    crawl_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FrontierRef {
    key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ack: Option<String>,
}

fn check_signing_billing(
    row: &CrawlRow,
    item: &FrontierItem,
    record: &crawl4rs_core::request_signing::RequestAuthorization,
    allocation: Option<Vec<u8>>,
) -> Result<(), ControlError> {
    match (billing_budget(&row.payload_json)?, &record.billing) {
        (None, None) => Ok(()), // v1 is identity evidence only; never payable.
        (Some(budget), Some(auth)) => {
            if budget.credit_contract.is_some() && row.status != "running" {
                return Err(ControlError::msg("credit execution is terminal"));
            }
            let id = logical_page_id(item);
            if auth.page.page_id != id {
                return Err(ControlError::msg("untrusted billing authorization"));
            }
            let raw = allocation.ok_or_else(|| ControlError::msg("page billing not allocated"))?;
            let page: crawl4rs_core::publisher_billing::PageBilling = serde_json::from_slice(&raw)
                .map_err(|_| ControlError::msg("invalid page billing"))?;
            let expected = budget
                .authorize(&page, &record.origin, auth.resource)
                .map_err(|e| ControlError::msg(e.to_string()))?;
            if crawl4rs_core::request_signing::encode_billing(&expected)
                .map_err(|e| ControlError::msg(e.to_string()))?
                != crawl4rs_core::request_signing::encode_billing(auth)
                    .map_err(|e| ControlError::msg(e.to_string()))?
            {
                return Err(ControlError::msg("untrusted billing authorization"));
            }
            Ok(())
        }
        _ => Err(ControlError::msg("missing or unexpected billing context")),
    }
}

impl TikvStore {
    pub async fn connect(pd: &str) -> Result<Self, ControlError> {
        Self::connect_configured(pd, crate::ClusterContract::from_env()?).await
    }

    pub async fn connect_regional(
        pd: &str,
        contract: crate::ClusterContract,
    ) -> Result<Self, ControlError> {
        let expected = crate::ClusterContract::new(contract.region.clone(), contract.partitions)?;
        if contract != expected {
            return Err(ControlError::msg("unsupported cluster protocol"));
        }
        Self::connect_configured(pd, Some(contract)).await
    }

    async fn connect_configured(
        pd: &str,
        contract: Option<crate::ClusterContract>,
    ) -> Result<Self, ControlError> {
        crawl4rs_async::island::initialize();
        let pd = pd.to_string();
        crawl4rs_async::island::spawn(async move {
            let endpoints: Vec<String> = pd
                .split(',')
                .map(str::trim)
                .filter(|endpoint| !endpoint.is_empty())
                .map(str::to_string)
                .collect();
            if endpoints.is_empty() {
                return Err(ControlError::msg("OXCRAWL_TIKV_PD is empty"));
            }
            if endpoints.iter().any(|endpoint| {
                endpoint
                    .split_once("://")
                    .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
            }) {
                // The default upstream client rewrites endpoint schemes to HTTP.
                return Err(ControlError::msg(
                    "HTTPS PD endpoints require a configured TiKV TLS client",
                ));
            }
            let client = TransactionClient::new(endpoints)
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let store = Self {
                client,
                contract,
                rps_milli: rps_milli_from_env(),
                shard_page_usage: std::env::var("OXCRAWL_TIKV_SHARD_PAGE_USAGE").as_deref()
                    == Ok("1"),
                benchmark_rate_override: BenchmarkRateOverride::from_env(),
                pull_cursor: AtomicUsize::new(0),
                transaction_conflicts: AtomicU64::new(0),
                http_partition_pulls: PartitionPullCounters::default(),
                browser_partition_pulls: PartitionPullCounters::default(),
                http_hint_cursor: AtomicUsize::new(0),
                http_recovery_at_ms: AtomicU64::new(unix_ms()),
                browser_hint_cursor: AtomicUsize::new(0),
                browser_recovery_at_ms: AtomicU64::new(unix_ms()),
                lease_scan_cursors: (0..partitions())
                    .map(|_| [Mutex::new(None), Mutex::new(None)])
                    .collect(),
            };
            store.register_contract().await?;
            Ok(store)
        })
        .await
    }
    async fn defer_budget(&self, origin: &str, duration_ms: u64) -> Result<(), ControlError> {
        if origin.len() > 512
            || crawl4rs_core::origin(origin).map_err(|e| ControlError::msg(e.to_string()))?
                != origin
        {
            return Err(ControlError::msg("invalid origin"));
        }
        let key = format!("c4/origin-budget-v1/{origin}");
        state_txn!(self, txn, {
            let bytes = txn
                .get_for_update(key.clone())
                .await
                .map_err(|e| ControlError::msg(e.to_string()))?
                .ok_or_else(|| ControlError::msg("missing regional origin budget"))?;
            let mut row: crawl4rs_core::OriginBudgetState =
                serde_json::from_slice(&bytes).map_err(|e| ControlError::msg(e.to_string()))?;
            row.defer_until(
                unix_ms()
                    .checked_add(duration_ms)
                    .ok_or_else(|| ControlError::msg("origin cooldown overflow"))?,
            );
            txn_put(
                &mut txn,
                &key,
                &serde_json::to_vec(&row).map_err(|e| ControlError::msg(e.to_string()))?,
            )
            .await
        })
    }

    async fn reserve_budget(
        &self,
        origin: &str,
        rps_milli: u32,
        min_spacing_ms: u64,
        item: Option<&FrontierItem>,
        probe: Option<crawl4rs_core::ProbeBudget<'_>>,
    ) -> Result<u64, ControlError> {
        if let Some(crawl4rs_core::ProbeBudget::Robots(id) | crawl4rs_core::ProbeBudget::Page(id)) =
            probe
            && (id.len() != 36 || uuid::Uuid::parse_str(id).is_err())
        {
            return Err(ControlError::msg("invalid origin probe identifier"));
        }
        if origin.len() > 512
            || crawl4rs_core::origin(origin).map_err(|e| ControlError::msg(e.to_string()))?
                != origin
        {
            return Err(ControlError::msg("invalid budget origin"));
        }
        let override_host = self
            .benchmark_rate_override
            .as_ref()
            .and_then(|rate_override| {
                let parsed = url::Url::parse(origin).ok()?;
                (parsed.host_str() == Some(rate_override.host.as_str())).then_some(rate_override)
            });
        let key = format!("c4/origin-budget-v1/{origin}");
        let prior_key = Key::from(key.clone());
        let configuration_key = Key::from("c4/origin-budget-config-v1".to_owned());
        let crawl_key = item.map(|item| Key::from(format!("c4/c/{}", item.crawl_id)));
        state_txn!(self, txn, false, {
            let keys = [configuration_key.clone(), prior_key.clone()]
                .into_iter()
                .chain(crawl_key.iter().cloned());
            let mut snapshot: HashMap<_, _> = txn
                .batch_get(keys)
                .await
                .map_err(txn_read_error)?
                .map(|tikv_client::KvPair(key, value)| (key, value))
                .collect();
            if let Some(crawl_key) = &crawl_key {
                let row: CrawlRow = serde_json::from_slice(
                    &snapshot
                        .remove(crawl_key)
                        .ok_or_else(|| ControlError::msg("missing budget crawl"))?,
                )
                .map_err(|error| ControlError::msg(error.to_string()))?;
                if row.status != "running" {
                    return Err(ControlError::msg("crawl no longer running"));
                }
            }
            let configured = snapshot
                .remove(&configuration_key)
                .ok_or_else(|| ControlError::msg("regional origin budget not configured"))?;
            if serde_json::from_slice::<u32>(&configured)
                .map_err(|e| ControlError::msg(e.to_string()))?
                != rps_milli
            {
                return Err(ControlError::msg("regional origin allocation mismatch"));
            }
            let prior = snapshot
                .remove(&prior_key)
                .map(|bytes| serde_json::from_slice::<crawl4rs_core::OriginBudgetState>(&bytes))
                .transpose()
                .map_err(|e| ControlError::msg(e.to_string()))?;
            let now = unix_ms();
            let reserve = if override_host.is_some_and(|rate_override| now < rate_override.until_ms)
            {
                crawl4rs_core::OriginBudgetState::reserve_without_token_limit
            } else {
                crawl4rs_core::OriginBudgetState::reserve_with_probe
            };
            let (next, wait) =
                reserve(prior, now, rps_milli, min_spacing_ms, probe).map_err(ControlError::msg)?;
            if wait == 0 {
                // A grant changes the shared bucket and must join the lease's
                // write conflict set. Merely reading the wait time need not.
                if let Some(item) = item {
                    check_item_lease(&mut txn, item).await?;
                }
                txn_put(
                    &mut txn,
                    &key,
                    &serde_json::to_vec(&next).map_err(|e| ControlError::msg(e.to_string()))?,
                )
                .await?;
            } else if let Some(item) = item {
                let lease = txn_get(&mut txn, &lease_key(item.shard, &item.id)).await?;
                decode_current_lease(lease, item)?;
            }
            Ok(wait)
        })
    }

    async fn append_event_with_audit(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
        record: Option<&crawl4rs_core::request_signing::RequestAuthorization>,
    ) -> Result<(CrawlEvent, bool), ControlError> {
        let crawl_id = crawl_id.to_string();
        let kind = kind.to_string();
        let mut stored = body.clone();
        if let Some(map) = stored.as_object_mut() {
            map.insert("kind".into(), serde_json::Value::String(kind.clone()));
        }
        if matches!(kind.as_str(), "request_authorizing" | "request_authorized") {
            let created = stored["created"]
                .as_u64()
                .ok_or_else(|| ControlError::msg("audit event missing creation time"))?;
            stored["expires_at"] = serde_json::json!(created.saturating_add(90 * 86400));
        }
        let json = stored.to_string();
        let public_origin = if kind == "request_authorized" {
            let origin = stored["origin"]
                .as_str()
                .ok_or_else(|| ControlError::msg("request authorization missing origin"))?
                .to_string();
            if origin.len() > 512
                || url::Url::parse(&origin)
                    .ok()
                    .filter(|u| {
                        matches!(u.scheme(), "http" | "https")
                            && u.origin().ascii_serialization() == origin
                    })
                    .is_none()
            {
                return Err(ControlError::msg("invalid request authorization origin"));
            }
            let created = stored["created"]
                .as_u64()
                .ok_or_else(|| ControlError::msg("request authorization missing time"))?;
            let signature = stored["signature"].as_str().unwrap_or_default().to_owned();
            let (key, signature_lookup) = crawl4rs_core::run_cpu(move || {
                let key = format!("{PUBLIC_ORIGINS}{}", origin_digest(&origin));
                let lookup = crawl_signature_digest(&signature)
                    .map(|digest| (digest, PublicSigningRecord { origin, created }));
                (key, lookup)
            })
            .await;
            let value = serde_json::json!({
                "origin": stored["origin"],
                "last_authorized_at": created,
            });
            Some((key, value, signature_lookup))
        } else {
            None
        };
        let audit_event = matches!(kind.as_str(), "request_authorizing" | "request_authorized");
        let active_item = crate::lease::active_item();
        if record.is_some()
            && !active_item
                .as_ref()
                .is_some_and(|item| item.crawl_id == crawl_id)
        {
            return Err(ControlError::msg(
                "request audit requires a matching delivery lease",
            ));
        }
        let allocation_key = record
            .and_then(|record| record.billing.as_ref())
            .map(|auth| {
                if auth.page.page_id.len() > 128 {
                    return Err(ControlError::msg("invalid billing page identifier"));
                }
                Ok(Key::from(billing_page_key(&crawl_id, &auth.page.page_id)))
            })
            .transpose()?;
        let header_key = Key::from(format!("c4/c/{crawl_id}"));
        let anchor_key = Key::from(AUDIT_ANCHOR_STATE.to_owned());
        let counter_key = event_seq_key(&crawl_id);
        let event_counter_key = Key::from(counter_key.clone());
        let execution_key = active_item
            .as_ref()
            .map(|item| Key::from(lease_key(item.shard, &item.id)));
        state_txn!(self, txn, false, {
            let (row, audit_counter, anchor, private) = if audit_event {
                let keys = [
                    header_key.clone(),
                    anchor_key.clone(),
                    event_counter_key.clone(),
                ]
                .into_iter()
                .chain(execution_key.iter().cloned())
                .chain(allocation_key.iter().cloned());
                // Optimistic locks preserve the crawl and lease fences. The
                // global anchor stays a snapshot read to avoid cross-crawl contention.
                txn.lock_keys(
                    std::iter::once(header_key.clone()).chain(execution_key.iter().cloned()),
                )
                .await
                .map_err(txn_read_error)?;
                let mut values: HashMap<_, _> = txn
                    .batch_get(keys)
                    .await
                    .map_err(txn_read_error)?
                    .map(|tikv_client::KvPair(key, value)| (key, value))
                    .collect();
                let lease = if let (Some(key), Some(item)) = (&execution_key, &active_item) {
                    Some(decode_current_lease(values.remove(key), item)?)
                } else {
                    None
                };
                let row = decode_crawl_row_for_result(values.remove(&header_key))?;
                let private = if let Some(record) = record {
                    if record.billing.is_some() {
                        let lease = lease.ok_or(ControlError::LeaseMissing)?;
                        let allocation = allocation_key.as_ref().and_then(|key| values.remove(key));
                        check_signing_billing(&row, &lease.item, record, allocation)?;
                    }
                    approved_policy_binding(&row.payload_json)?.is_some()
                } else {
                    false
                };
                let counter = values
                    .remove(&event_counter_key)
                    .map_or(row.event_seq, |bytes| {
                        serde_json::from_slice::<i64>(&bytes).unwrap_or(0)
                    });
                (row, Some(counter), values.remove(&anchor_key), private)
            } else {
                if let Some(item) = &active_item {
                    check_item_lease(&mut txn, item).await?;
                }
                (
                    lock_crawl_for_result_write(&mut txn, &crawl_id).await?,
                    None,
                    None,
                    false,
                )
            };
            if audit_event {
                // The crawl row is already in the optimistic conflict set.
                if billing_budget(&row.payload_json)?
                    .is_some_and(|budget| budget.credit_contract.is_some())
                    && row.status != "running"
                {
                    return Err(ControlError::msg("credit execution is terminal"));
                }
                if let Some(bytes) = anchor {
                    let state: AuditAnchorState = serde_json::from_slice(&bytes)
                        .map_err(|_| ControlError::msg("invalid audit checkpoint"))?;
                    if stored["created"].as_u64().unwrap_or(0) / 60 < state.claim.cursor.minute {
                        return Err(ControlError::msg(
                            "signing clock predates the closed audit checkpoint",
                        ));
                    }
                }
            }
            if kind == "request_authorized" && stored.get("billing").is_some_and(|v| !v.is_null()) {
                let record: crawl4rs_core::request_signing::RequestAuthorization =
                    serde_json::from_value(stored.clone())
                        .map_err(|_| ControlError::msg("invalid billing audit"))?;
                let auth = record
                    .billing
                    .as_ref()
                    .ok_or_else(|| ControlError::msg("missing billing audit"))?;
                if !auth.resource
                    && (auth.price.is_some()
                        || auth.revenue.as_ref().is_some_and(|r| r.value.is_some()))
                {
                    let key = billing_authorized_key(&crawl_id, &auth.page.page_id, &record.origin);
                    txn_put(&mut txn, &key, json.as_bytes()).await?;
                }
            }
            if let Some((key, value, signature_lookup)) = &public_origin
                && approved_policy_binding(&row.payload_json)?.is_none()
            {
                register_public_origin(&mut txn, key, value).await?;
                if let Some((digest, record)) = signature_lookup {
                    let bytes = serde_json::to_vec(record)
                        .map_err(|_| ControlError::msg("invalid signing lookup record"))?;
                    let expiry_minute = record.created.saturating_add(SIGNATURE_LOOKUP_TTL) / 60;
                    txn_put(&mut txn, &format!("{SIGNATURE_LOOKUP}{digest}"), &bytes).await?;
                    txn_put(
                        &mut txn,
                        &format!("{SIGNATURE_LOOKUP_EXPIRY}{expiry_minute:012}/{digest}"),
                        b"",
                    )
                    .await?;
                }
            }
            let seq = if let Some(counter) = audit_counter {
                let seq = counter + 1;
                put_seq(&mut txn, &counter_key, seq).await?;
                seq
            } else {
                bump_seq(&mut txn, &counter_key, |row| row.event_seq).await?
            };
            txn_put(&mut txn, &event_key(&crawl_id, seq), json.as_bytes()).await?;
            if let Some(expires) = stored["expires_at"].as_u64() {
                let marker = audit_event_expiry_key(expires, &crawl_id, seq);
                txn_put(&mut txn, &marker, event_key(&crawl_id, seq).as_bytes()).await?;
            }
            let body = serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
            Ok((
                CrawlEvent {
                    seq,
                    kind: kind.clone(),
                    body,
                },
                private,
            ))
        })
    }

    async fn reserve_signing(
        &self,
        request_id: &str,
        created: u64,
        workspace_rps: u32,
        record: Option<&crawl4rs_core::request_signing::RequestAuthorization>,
    ) -> Result<(), ControlError> {
        let item = crate::lease::active_item()
            .ok_or_else(|| ControlError::msg("signing requires a delivery lease"))?;
        if request_id.len() != 64
            || !request_id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !(1..=128).contains(&workspace_rps)
        {
            return Err(ControlError::msg("invalid signing admission"));
        }
        let unique = format!("c4/audit/signing-id/{request_id}");
        let expiry = format!("c4/audit/signing-expiry/{created:020}/{request_id}");
        let lease_key = Key::from(lease_key(item.shard, &item.id));
        let crawl_key = Key::from(format!("c4/c/{}", item.crawl_id));
        let unique_key = Key::from(unique.clone());
        let allocation_key = record
            .and_then(|record| record.billing.as_ref())
            .map(|auth| {
                if auth.page.page_id.len() > 128 {
                    return Err(ControlError::SigningBillingRejected);
                }
                Ok(Key::from(billing_page_key(
                    &item.crawl_id,
                    &auth.page.page_id,
                )))
            })
            .transpose()?;
        // Read the lease and uniqueness keys together, keeping the optimistic
        // conflict fences in the transaction that consumes the signing budget.
        state_txn!(self, txn, false, {
            let now = unix_ms() / 1000;
            if created > now.saturating_add(5) || now.saturating_sub(created) > 30 {
                return Err(ControlError::msg("signing authorization expired in queue"));
            }
            let fenced_keys = [lease_key.clone(), crawl_key.clone(), unique_key.clone()];
            txn.lock_keys(fenced_keys.clone())
                .await
                .map_err(txn_read_error)?;
            let mut snapshot: HashMap<_, _> = txn
                .batch_get(
                    fenced_keys
                        .into_iter()
                        .chain(allocation_key.iter().cloned()),
                )
                .await
                .map_err(txn_read_error)?
                .map(|tikv_client::KvPair(key, value)| (key, value))
                .collect();
            let lease = decode_current_lease(snapshot.remove(&lease_key), &item)?;
            let bytes = snapshot
                .remove(&crawl_key)
                .ok_or_else(|| ControlError::msg("missing signing crawl"))?;
            let row: CrawlRow = serde_json::from_slice(&bytes)
                .map_err(|error| ControlError::msg(error.to_string()))?;
            if let Some(record) = record {
                let allocation = allocation_key.as_ref().and_then(|key| snapshot.remove(key));
                check_signing_billing(&row, &lease.item, record, allocation)
                    .map_err(|_| ControlError::SigningBillingRejected)?;
            }
            if row.status != "running" {
                return Err(ControlError::msg("crawl no longer running"));
            }
            if snapshot.contains_key(&unique_key) {
                return Err(ControlError::msg("signing identity already consumed"));
            }
            use sha2::{Digest, Sha256};
            let workspace: String = Sha256::digest(row.tenant.as_bytes())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let budget = format!("c4/audit/signing-workspace-budget-v1/{workspace}");
            let prior = txn
                .get_for_update(budget.clone())
                .await
                .map_err(|_| ControlError::msg("signing budget read failed"))?;
            let (second, count): (u64, u32) = match prior {
                Some(raw) => serde_json::from_slice(&raw)
                    .map_err(|_| ControlError::msg("invalid signing budget"))?,
                None => (now, 0),
            };
            // A clock moving backwards cannot refill admission.
            if now < second {
                return Err(ControlError::msg("signing clock moved backwards"));
            }
            let count = if now == second { count } else { 0 };
            if count >= workspace_rps {
                return Err(ControlError::msg("workspace signing budget exhausted"));
            }
            txn_put(
                &mut txn,
                &budget,
                &serde_json::to_vec(&(now, count + 1))
                    .map_err(|_| ControlError::msg("signing budget encoding failed"))?,
            )
            .await?;
            txn_put(&mut txn, &unique, &created.to_be_bytes()).await?;
            txn_put(&mut txn, &expiry, unique.as_bytes()).await?;
            Ok(())
        })
    }
    async fn validated_billing_context(
        &self,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
        read_policy: bool,
    ) -> Result<bool, ControlError> {
        let item = crate::lease::active_item()
            .ok_or_else(|| ControlError::msg("billing requires lease"))?;
        if record
            .billing
            .as_ref()
            .is_some_and(|auth| auth.page.page_id.len() > 128)
        {
            return Err(ControlError::msg("invalid billing page identifier"));
        }
        let record = record.clone();
        state_txn!(self, txn, false, {
            let lease_key = Key::from(lease_key(item.shard, &item.id));
            let row_key = Key::from(format!("c4/c/{}", item.crawl_id));
            // The signed page identifier tells us which allocation to read in the
            // same snapshot. It must still match the server-held delivery lease.
            let allocation_key = record
                .billing
                .as_ref()
                .map(|auth| Key::from(billing_page_key(&item.crawl_id, &auth.page.page_id)));
            let keys = [lease_key.clone(), row_key.clone()]
                .into_iter()
                .chain(allocation_key.iter().cloned());
            txn.lock_keys([lease_key.clone(), row_key.clone()])
                .await
                .map_err(txn_read_error)?;
            let mut values: HashMap<Key, Vec<u8>> = txn
                .batch_get(keys)
                .await
                .map_err(txn_read_error)?
                .map(|pair| (pair.key().clone(), pair.value().clone()))
                .collect();
            let lease = decode_current_lease(values.remove(&lease_key), &item)?;
            let row: CrawlRow = serde_json::from_slice(
                &values
                    .remove(&row_key)
                    .ok_or_else(|| ControlError::msg("missing billing crawl"))?,
            )
            .map_err(|_| ControlError::msg("invalid billing crawl"))?;
            let allocation = allocation_key.as_ref().and_then(|key| values.remove(key));
            check_signing_billing(&row, &lease.item, &record, allocation)?;
            Ok(read_policy && approved_policy_binding(&row.payload_json)?.is_some())
        })
    }
    async fn register_contract(&self) -> Result<(), ControlError> {
        let Some(contract) = &self.contract else {
            return state_txn!(self, txn, {
                if txn_get(&mut txn, crate::cluster::CLUSTER_KEY)
                    .await?
                    .is_some()
                {
                    return Err(ControlError::msg(
                        "regional database requires an explicit cluster contract",
                    ));
                }
                Ok(())
            });
        };
        state_txn!(self, txn, {
            if let Some(bytes) = txn_get(&mut txn, crate::cluster::CLUSTER_KEY).await? {
                let existing: crate::ClusterContract = serde_json::from_slice(&bytes)
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                if &existing != contract {
                    return Err(ControlError::msg("regional cluster contract mismatch"));
                }
            } else {
                for prefix in [LIVE_KEYS, LEASE_KEYS, QUEUE_KEYS] {
                    if !scan_prefix(&mut txn, prefix, 1).await?.is_empty() {
                        return Err(ControlError::msg(
                            "drain legacy workers and frontier before registering protocol 2",
                        ));
                    }
                }
                let bytes = serde_json::to_vec(contract)
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, crate::cluster::CLUSTER_KEY, &bytes).await?;
            }
            Ok(())
        })
    }
}

fn lease_matches(lease: &Lease, item: &FrontierItem, now: u64) -> bool {
    !item.lease_token.is_empty()
        && lease.item.lease_token == item.lease_token
        && lease.item.id == item.id
        && lease.item.crawl_id == item.crawl_id
        && lease.item.shard == item.shard
        && now.saturating_sub(lease.at_ms) < LEASE_MS
}

async fn check_item_lease(
    txn: &mut Transaction,
    item: &FrontierItem,
) -> Result<Lease, ControlError> {
    // A snapshot read alone does not join TiKV's optimistic write conflict set.
    let bytes = txn
        .get_for_update(lease_key(item.shard, &item.id))
        .await
        .map_err(txn_read_error)?;
    decode_current_lease(bytes, item)
}

fn decode_current_lease(
    bytes: Option<Vec<u8>>,
    item: &FrontierItem,
) -> Result<Lease, ControlError> {
    let bytes = bytes.ok_or(ControlError::LeaseMissing)?;
    let lease: Lease =
        serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))?;
    if !lease_matches(&lease, item, unix_ms()) {
        return Err(ControlError::LeaseSuperseded);
    }
    Ok(lease)
}

async fn retire_lease(txn: &mut Transaction, item: &FrontierItem) -> Result<(), ControlError> {
    let key = lease_key(item.shard, &item.id);
    txn.delete(key.clone()).await.map_err(txn_error)?;
    txn.delete(ack_key(&item.id)).await.map_err(txn_error)?;
    // A retry may already have created a new queued index under the same id.
    let index = frontier_index_key(&item.crawl_id, &item.id);
    if let Some(bytes) = txn_get(txn, &index).await? {
        let entry: FrontierRef =
            serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))?;
        if entry.key == key {
            txn.delete(index).await.map_err(txn_error)?;
        }
    }
    Ok(())
}

struct BenchmarkRateOverride {
    host: String,
    until_ms: u64,
}

impl BenchmarkRateOverride {
    fn from_env() -> Option<Self> {
        let configured = std::env::var("OXCRAWL_BENCHMARK_RATE_OVERRIDE").ok()?;
        let (host, until) = configured.split_once(',')?;
        let until_ms: u64 = until.parse().ok()?;
        let now = unix_ms();
        if host.is_empty()
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
            || !(now..=now.saturating_add(15 * 60 * 1_000)).contains(&until_ms)
        {
            return None;
        }
        Some(Self {
            host: host.to_owned(),
            until_ms,
        })
    }

    fn matches(&self, host: &str, now_ms: u64) -> bool {
        now_ms < self.until_ms && self.host == host
    }
}

fn rps_milli_from_env() -> i64 {
    let rps = std::env::var("OXCRAWL_RPS")
        .or_else(|_| std::env::var("CRAWL4RS_RPS"))
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or(1.0)
        .max(0.1);
    (rps * 1_000.0) as i64
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditAnchorState {
    claim: AuditAnchorClaim,
    next_allowed_ms: u64,
}
const AUDIT_ANCHOR_STATE: &str = "c4/audit/anchor-state-v1";

#[async_trait]
impl JobStore for TikvStore {
    async fn publisher_ledger(
        &self,
        command: crate::PublisherCommand,
    ) -> Result<serde_json::Value, ControlError> {
        command.validate()?;
        state_txn!(self, txn, {
            super::publisher::apply(&mut txn, &command).await
        })
    }

    async fn page_billing(
        &self,
        page_id: &str,
    ) -> Result<Option<crawl4rs_core::publisher_billing::PageBilling>, ControlError> {
        let item = crate::lease::active_item()
            .ok_or_else(|| ControlError::msg("billing requires lease"))?;
        let page_id = page_id.to_string();
        state_txn!(self, txn, {
            let lease = check_item_lease(&mut txn, &item).await?;
            if page_id != logical_page_id(&lease.item) {
                return Err(ControlError::msg("billing page identity mismatch"));
            }
            let row = get_row(&mut txn, &item.crawl_id)
                .await?
                .ok_or_else(|| ControlError::msg("missing billing crawl"))?;
            let Some(budget) = billing_budget(&row.payload_json)? else {
                return Ok(None);
            };
            if crate::crawl_owner(&item.crawl_id).is_none() {
                return Err(ControlError::msg(
                    "billing requires a region-owned crawl identifier",
                ));
            }
            ensure_credit_running(&mut txn, &item.crawl_id).await?;
            let key = billing_page_key(&item.crawl_id, &page_id);
            if let Some(raw) = txn_get(&mut txn, &key).await? {
                return serde_json::from_slice(&raw)
                    .map(Some)
                    .map_err(|_| ControlError::msg("invalid page billing"));
            }
            let counter = format!("c4/billing/slots/{}", item.crawl_id);
            let slot: u64 = match txn_get(&mut txn, &counter).await? {
                Some(raw) => serde_json::from_slice(&raw)
                    .map_err(|_| ControlError::msg("invalid billing slot"))?,
                None => 0,
            };
            let mut page = budget
                .allocate(page_id.clone(), slot)
                .map_err(|e| ControlError::msg(e.to_string()))?;
            page.crawl_id = Some(item.crawl_id.clone());
            txn_put(
                &mut txn,
                &key,
                &serde_json::to_vec(&page)
                    .map_err(|_| ControlError::msg("invalid billing page"))?,
            )
            .await?;
            txn_put(&mut txn, &counter, &(slot + 1).to_string().into_bytes()).await?;
            Ok(Some(page))
        })
    }
    async fn validate_billing(
        &self,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<(), ControlError> {
        self.validated_billing_context(record, false)
            .await
            .map(drop)
    }

    async fn request_audit_is_private(
        &self,
        crawl_id: &str,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<bool, ControlError> {
        if record.billing.is_some() {
            if !crate::lease::active_item().is_some_and(|item| item.crawl_id == crawl_id) {
                return Err(ControlError::msg(
                    "request audit crawl differs from execution lease",
                ));
            }
            return self.validated_billing_context(record, true).await;
        }
        let header = self
            .get(crawl_id)
            .await?
            .ok_or_else(|| ControlError::msg("request audit crawl missing"))?;
        Ok(approved_policy_binding(&header.payload_json)?.is_some())
    }

    async fn defer_origin_budget(
        &self,
        origin: &str,
        duration_ms: u64,
    ) -> Result<(), ControlError> {
        if crate::lease::active_item().is_none() {
            return Err(ControlError::msg(
                "origin cooldown requires execution lease",
            ));
        }
        self.defer_budget(origin, duration_ms).await
    }
    async fn defer_robots_budget(
        &self,
        origin: &str,
        duration_ms: u64,
    ) -> Result<(), ControlError> {
        self.defer_budget(origin, duration_ms).await
    }
    async fn validate_origin_budget(&self, rps_milli: u32) -> Result<(), ControlError> {
        if !(1..=1000).contains(&rps_milli) {
            return Err(ControlError::msg("invalid regional origin allocation"));
        }
        state_txn!(self, txn, {
            let key = "c4/origin-budget-config-v1";
            if let Some(bytes) = txn
                .get_for_update(key.to_string())
                .await
                .map_err(|e| ControlError::msg(e.to_string()))?
            {
                let actual: u32 =
                    serde_json::from_slice(&bytes).map_err(|e| ControlError::msg(e.to_string()))?;
                if actual != rps_milli {
                    return Err(ControlError::msg(
                        "immutable regional origin allocation mismatch",
                    ));
                }
            } else {
                txn_put(
                    &mut txn,
                    key,
                    &serde_json::to_vec(&rps_milli)
                        .map_err(|e| ControlError::msg(e.to_string()))?,
                )
                .await?;
            }
            Ok(())
        })
    }
    async fn reserve_origin_budget(
        &self,
        origin: &str,
        rps_milli: u32,
        min_spacing_ms: u64,
    ) -> Result<u64, ControlError> {
        let item = crate::lease::active_item()
            .ok_or_else(|| ControlError::msg("origin budget requires an execution lease"))?;
        self.reserve_budget(origin, rps_milli, min_spacing_ms, Some(&item), None)
            .await
    }
    async fn reserve_robots_budget(
        &self,
        origin: &str,
        rps_milli: u32,
        min_spacing_ms: u64,
        probe_id: Option<&str>,
    ) -> Result<u64, ControlError> {
        let probe = probe_id.map(crawl4rs_core::ProbeBudget::Robots);
        self.reserve_budget(origin, rps_milli, min_spacing_ms, None, probe)
            .await
    }
    async fn reserve_probed_page_budget(
        &self,
        origin: &str,
        rps_milli: u32,
        min_spacing_ms: u64,
        probe_id: &str,
    ) -> Result<u64, ControlError> {
        let item = crate::lease::active_item()
            .ok_or_else(|| ControlError::msg("origin budget requires an execution lease"))?;
        self.reserve_budget(
            origin,
            rps_milli,
            min_spacing_ms,
            Some(&item),
            Some(crawl4rs_core::ProbeBudget::Page(probe_id)),
        )
        .await
    }
    async fn reserve_request_signature(
        &self,
        request_id: &str,
        created: u64,
        workspace_rps: u32,
    ) -> Result<(), ControlError> {
        self.reserve_signing(request_id, created, workspace_rps, None)
            .await
    }

    async fn reserve_billed_request_signature(
        &self,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
        workspace_rps: u32,
    ) -> Result<(), ControlError> {
        self.reserve_signing(
            &record.request_id,
            record.created,
            workspace_rps,
            Some(record),
        )
        .await
    }

    async fn prune_expired_request_signatures(&self) -> Result<(), ControlError> {
        state_txn!(self, txn, false, {
            let now = unix_ms() / 1000;
            // Signatures older than this range cannot be admitted.
            let expired = txn
                .scan(
                    "c4/audit/signing-expiry/".to_string()
                        ..format!("c4/audit/signing-expiry/{:020}/", now.saturating_sub(120)),
                    512,
                )
                .await
                .map_err(txn_error)?
                .collect::<Vec<_>>();
            for pair in expired {
                let identity = String::from_utf8(pair.value().clone())
                    .map_err(|_| ControlError::msg("invalid signing expiry pointer"))?;
                if !identity.starts_with("c4/audit/signing-id/")
                    || identity.len() != "c4/audit/signing-id/".len() + 64
                {
                    return Err(ControlError::msg("invalid signing expiry pointer"));
                }
                txn.delete(identity).await.map_err(txn_error)?;
                txn.delete(pair.key().clone()).await.map_err(txn_error)?;
            }
            Ok(())
        })
    }
    async fn public_crawl_origins(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        if limit == 0
            || limit > 100
            || (!after.is_empty()
                && (after.len() != 64 || !after.bytes().all(|b| b.is_ascii_hexdigit())))
        {
            return Err(ControlError::msg("invalid public registry cursor"));
        }
        let start = if after.is_empty() {
            PUBLIC_ORIGINS.into()
        } else {
            format!("{PUBLIC_ORIGINS}{after}\0")
        };
        state_txn!(self, txn, {
            let pairs = txn
                .scan(start.clone()..prefix_end(PUBLIC_ORIGINS), limit + 1)
                .await
                .map_err(|_| ControlError::msg("public origin registry unavailable"))?;
            let pairs = pairs.collect::<Vec<_>>();
            let more = pairs.len() > limit as usize;
            let mut origins = Vec::new();
            let mut cursor = None;
            for pair in pairs.into_iter().take(limit as usize) {
                let value: serde_json::Value = serde_json::from_slice(pair.value())
                    .map_err(|_| ControlError::msg("invalid public origin record"))?;
                cursor = Some(
                    key_text(pair.key())
                        .trim_start_matches(PUBLIC_ORIGINS)
                        .to_string(),
                );
                if value["last_authorized_at"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(PUBLIC_RETENTION_SECS)
                    >= unix_ms() / 1000
                {
                    origins.push(value["origin"].clone());
                }
            }
            Ok(
                serde_json::json!({"profile":"oxcrawl-public-origins-v1","evidence":"request_authorized_not_delivery","origins":origins,"next_after":if more {cursor} else {None}}),
            )
        })
    }
    async fn record_public_departures(&self, rows: &[PublicDeparture]) -> Result<(), ControlError> {
        if rows.is_empty() {
            return Ok(());
        }
        if rows.len() > 32 {
            return Err(ControlError::msg("public departure batch is too large"));
        }
        state_txn!(self, txn, {
            for row in rows {
                let crawled_at = row.at_ms / 1000;
                let Some(mut value) =
                    archive_entry(&row.origin, &row.url, crawled_at, row.at_ms, &row.id)
                else {
                    continue;
                };
                if let Some(id) = public_departure_crawl_id(&row.crawl_id) {
                    value["crawl_id"] = serde_json::json!(id);
                }
                if let Some(evidence) = row.evidence.as_ref().filter(|evidence| {
                    evidence.request_id.len() == 64
                        && evidence
                            .request_id
                            .bytes()
                            .all(|byte| byte.is_ascii_hexdigit())
                        && !evidence.signature.is_empty()
                        && evidence.signature.len() <= 4096
                        && evidence.signature_input.len() <= 8192
                }) {
                    value["evidence"] = serde_json::to_value(evidence)
                        .map_err(|_| ControlError::msg("invalid departure evidence"))?;
                }
                let bytes = serde_json::to_vec(&value)
                    .map_err(|_| ControlError::msg("public departure encoding failed"))?;
                let (recent, by_origin) = departure_archive_keys(&row.origin, crawled_at, &row.id);
                txn_put(&mut txn, &recent, &bytes).await?;
                txn_put(&mut txn, &by_origin, &bytes).await?;
            }
            Ok(())
        })
    }

    async fn recent_departure_board(
        &self,
        signed: bool,
    ) -> Result<serde_json::Value, ControlError> {
        state_txn!(self, txn, {
            let rows = scan_prefix(&mut txn, PUBLIC_ARCHIVE, 32).await?;
            let now = unix_ms() / 1000;
            let mut entries = Vec::with_capacity(rows.len());
            for row in rows {
                let value: serde_json::Value = serde_json::from_slice(row.value())
                    .map_err(|_| ControlError::msg("invalid departure row"))?;
                let Some(mut projected) = project_archive_entry(&value, now) else {
                    continue;
                };
                if signed {
                    for field in ["request_id", "signature", "signature_input"] {
                        if let Some(value) = value["evidence"][field].as_str() {
                            projected[field] = serde_json::json!(value);
                        }
                    }
                }
                entries.push(projected);
            }
            entries.sort_by_key(|entry| std::cmp::Reverse(entry["crawled_at_ms"].as_u64()));
            let revision = xxh3_64(
                serde_json::to_string(&entries)
                    .map_err(|_| ControlError::msg("invalid departure board"))?
                    .as_bytes(),
            ) >> 11;
            Ok(serde_json::json!({
                "profile": "oxcrawl-crawl-board-v1",
                "evidence": "successful_crawl_display",
                "revision": revision,
                "entries": entries,
            }))
        })
    }

    async fn public_recent_archive(
        &self,
        query: &str,
        after: &str,
        limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        if limit == 0 || limit > 100 {
            return Err(ControlError::msg("invalid public crawl record cursor"));
        }
        let query = parse_archive_query(query)?;
        if !after.is_empty() && archive_cursor(after).is_err() {
            return Err(ControlError::msg("invalid public crawl record cursor"));
        }
        let (prefix, matched) = match &query {
            PublicRecordQuery::Recent => (PUBLIC_ARCHIVE.to_string(), String::new()),
            PublicRecordQuery::Origin(origin) => (
                format!("{PUBLIC_ARCHIVE_ORIGIN}{}/", origin_digest(origin)),
                origin.clone(),
            ),
            PublicRecordQuery::Id(_) => {
                return Err(ControlError::msg("invalid public crawl query"));
            }
        };
        let start = if after.is_empty() {
            prefix.clone()
        } else {
            format!("{prefix}{after}\0")
        };
        state_txn!(self, txn, {
            let pairs = txn
                .scan(start.clone()..prefix_end(&prefix), limit + 1)
                .await
                .map_err(|_| ControlError::msg("public crawl records unavailable"))?;
            let pairs = pairs.collect::<Vec<_>>();
            let more = pairs.len() > limit as usize;
            let now = unix_ms() / 1000;
            let mut entries = Vec::new();
            let mut cursor = None;
            for pair in pairs.into_iter().take(limit as usize) {
                cursor = Some(key_text(pair.key()).trim_start_matches(&prefix).to_string());
                let value: serde_json::Value = serde_json::from_slice(pair.value())
                    .map_err(|_| ControlError::msg("invalid public crawl record"))?;
                let Some(entry) = project_archive_entry(&value, now) else {
                    continue;
                };
                entries.push(entry);
            }
            Ok(serde_json::json!({
                "profile": "oxcrawl-crawl-archive-v1",
                "evidence": "successful_crawl_display",
                "query": matched.clone(),
                "entries": entries,
                "next_after": if more { cursor } else { None },
            }))
        })
    }

    async fn public_crawl_records(
        &self,
        query: &str,
        after: &str,
        limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        if limit == 0 || limit > 100 {
            return Err(ControlError::msg("invalid public crawl record cursor"));
        }
        let query = parse_public_record_query(query)?;
        if !after.is_empty() && public_record_cursor(after).is_err() {
            return Err(ControlError::msg("invalid public crawl record cursor"));
        }
        let (prefix, matched) = match &query {
            PublicRecordQuery::Recent => (PUBLIC_RECORDS.to_string(), String::new()),
            PublicRecordQuery::Origin(origin) => (
                format!("{PUBLIC_BY_ORIGIN}{}/", origin_digest(origin)),
                origin.clone(),
            ),
            PublicRecordQuery::Id(id) => {
                if !after.is_empty() {
                    return Ok(public_record_page(Vec::new(), None, id.clone()));
                }
                return state_txn!(self, txn, {
                    let key = format!("{PUBLIC_BY_ID}{id}");
                    let Some(bytes) = txn_get(&mut txn, &key).await? else {
                        return Ok(public_record_page(Vec::new(), None, id.clone()));
                    };
                    let value: serde_json::Value = serde_json::from_slice(&bytes)
                        .map_err(|_| ControlError::msg("invalid public crawl record"))?;
                    let value = crawl4rs_core::request_signing::parse_public_crawl_record(&value)
                        .map_err(|_| ControlError::msg("invalid public crawl record"))?;
                    let records = if value["created"]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_add(PUBLIC_RETENTION_SECS)
                        >= unix_ms() / 1000
                    {
                        vec![value]
                    } else {
                        Vec::new()
                    };
                    Ok(public_record_page(records, None, id.clone()))
                });
            }
        };
        let start = if after.is_empty() {
            prefix.clone()
        } else {
            format!("{prefix}{after}\0")
        };
        state_txn!(self, txn, {
            let pairs = txn
                .scan(start.clone()..prefix_end(&prefix), limit + 1)
                .await
                .map_err(|_| ControlError::msg("public crawl records unavailable"))?;
            let pairs = pairs.collect::<Vec<_>>();
            let more = pairs.len() > limit as usize;
            let mut records = Vec::new();
            let mut cursor = None;
            for pair in pairs.into_iter().take(limit as usize) {
                let value: serde_json::Value = serde_json::from_slice(pair.value())
                    .map_err(|_| ControlError::msg("invalid public crawl record"))?;
                let value = crawl4rs_core::request_signing::parse_public_crawl_record(&value)
                    .map_err(|_| ControlError::msg("invalid public crawl record"))?;
                cursor = Some(key_text(pair.key()).trim_start_matches(&prefix).to_string());
                if value["created"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(PUBLIC_RETENTION_SECS)
                    >= unix_ms() / 1000
                {
                    records.push(value);
                }
            }
            Ok(public_record_page(
                records,
                if more { cursor } else { None },
                matched.clone(),
            ))
        })
    }
    async fn claim_audit_anchor(
        &self,
        seed_minute: u64,
    ) -> Result<Option<AuditAnchorClaim>, ControlError> {
        state_txn!(self, txn, {
            let now = unix_ms();
            gc_public_origins(&mut txn, now / 1000).await?;
            let prior = txn
                .get_for_update(AUDIT_ANCHOR_STATE.to_string())
                .await
                .map_err(|_| ControlError::msg("audit anchor state read failed"))?;
            let mut state = if let Some(prior) = prior {
                serde_json::from_slice::<AuditAnchorState>(&prior)
                    .map_err(|_| ControlError::msg("invalid audit anchor state"))?
            } else {
                AuditAnchorState {
                    claim: AuditAnchorClaim {
                        cursor: AuditCursor {
                            minute: seed_minute,
                            after: String::new(),
                        },
                        token: String::new(),
                        until_ms: 0,
                    },
                    next_allowed_ms: 0,
                }
            };
            if now < state.claim.until_ms || now < state.next_allowed_ms {
                return Ok(None);
            }
            state.claim.token = uuid::Uuid::new_v4().to_string();
            state.claim.until_ms = now.saturating_add(75_000);
            state.next_allowed_ms = now.saturating_add(60_000);
            let bytes = serde_json::to_vec(&state)
                .map_err(|_| ControlError::msg("invalid audit anchor state"))?;
            txn_put(&mut txn, AUDIT_ANCHOR_STATE, &bytes).await?;
            Ok(Some(state.claim.clone()))
        })
    }
    async fn public_signing_record(
        &self,
        digest: &str,
    ) -> Result<Option<PublicSigningRecord>, ControlError> {
        if !valid_signature_digest(digest) {
            return Err(ControlError::msg("invalid signature digest"));
        }
        let key = format!("{SIGNATURE_LOOKUP}{digest}");
        let now = unix_ms() / 1000;
        state_txn!(self, txn, {
            let Some(bytes) = txn_get(&mut txn, &key).await? else {
                return Ok(None);
            };
            let record: PublicSigningRecord = serde_json::from_slice(&bytes)
                .map_err(|_| ControlError::msg("invalid signing lookup record"))?;
            Ok((record.created <= now.saturating_add(30)
                && now <= record.created.saturating_add(SIGNATURE_LOOKUP_TTL))
            .then_some(record))
        })
    }

    async fn audit_proof_link(
        &self,
        id: &str,
        minute: u64,
    ) -> Result<Option<String>, ControlError> {
        if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ControlError::msg("invalid audit request ID"));
        }
        let key = format!("c4/audit/receipts/{minute:012}/{id}");
        state_txn!(self, txn, {
            Ok(txn_get(&mut txn, &key)
                .await?
                .map(|v| String::from_utf8_lossy(&v).into_owned()))
        })
    }
    async fn finish_audit_anchor(
        &self,
        claim: &AuditAnchorClaim,
        next: &AuditCursor,
        links: &[(String, String)],
    ) -> Result<(), ControlError> {
        let claim = claim.clone();
        let next = next.clone();
        let links = links.to_vec();
        if links.len() > 1024
            || links.iter().any(|(id, key)| {
                id.len() != 64
                    || !id.bytes().all(|b| b.is_ascii_hexdigit())
                    || key != &format!("request-audit-v1/links/{id}.json")
            })
        {
            return Err(ControlError::msg("invalid audit receipt publication"));
        }
        state_txn!(self, txn, {
            let prior = txn
                .get_for_update(AUDIT_ANCHOR_STATE.to_string())
                .await
                .map_err(|_| ControlError::msg("audit anchor state read failed"))?
                .ok_or_else(|| ControlError::msg("audit anchor lease missing"))?;
            let mut state: AuditAnchorState = serde_json::from_slice(&prior)
                .map_err(|_| ControlError::msg("invalid audit anchor state"))?;
            if claim.token.is_empty()
                || state.claim.token != claim.token
                || state.claim.until_ms <= unix_ms()
                || state.claim.cursor != claim.cursor
                || next.minute < claim.cursor.minute
                || (next.minute == claim.cursor.minute && next.after < claim.cursor.after)
                || next.after.len() > 512
            {
                return Err(ControlError::msg(
                    "audit anchor lease expired, superseded or invalid cursor",
                ));
            }
            for (id, key) in &links {
                txn_put(
                    &mut txn,
                    &format!("c4/audit/receipts/{:012}/{id}", claim.cursor.minute),
                    key.as_bytes(),
                )
                .await?;
            }
            state.claim.cursor = next.clone();
            state.claim.until_ms = 0;
            let bytes = serde_json::to_vec(&state)
                .map_err(|_| ControlError::msg("invalid audit anchor state"))?;
            txn_put(&mut txn, AUDIT_ANCHOR_STATE, &bytes).await?;
            Ok(())
        })
    }

    async fn admit_queued(
        &self,
        header: &CrawlHeader,
        page_limit: i64,
        items: &[FrontierItem],
    ) -> Result<Option<String>, ControlError> {
        if header.status != "running"
            || !(1..=i64::from(MAX_ADMITTED_PAGES)).contains(&page_limit)
            || items.is_empty()
        {
            return Err(ControlError::msg("invalid crawl admission"));
        }
        if let Some(contract) = &self.contract
            && crate::crawl_owner(&header.id) != Some(contract.region.as_str())
        {
            return Err(ControlError::msg("crawl belongs to a different region"));
        }
        validate_candidates(&header.id, items)?;
        let approved_policy = approved_policy_binding(&header.payload_json)?;
        state_txn!(self, txn, {
            if let Some(key) = &header.idempotency_key {
                let key = idem_key(&header.tenant, key);
                if let Some(bytes) = txn_get(&mut txn, &key).await? {
                    let id = String::from_utf8(bytes)
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                    let existing = get_row(&mut txn, &id)
                        .await?
                        .ok_or_else(|| ControlError::msg("missing idempotent crawl"))?;
                    if approved_policy_binding(&existing.payload_json)? != approved_policy {
                        return Err(ControlError::msg(
                            "idempotent crawl has a different approved source policy",
                        ));
                    }
                    return Ok(Some(id));
                }
                txn_put(&mut txn, &key, header.id.as_bytes()).await?;
            }
            if get_row(&mut txn, &header.id).await?.is_some() {
                return Err(ControlError::msg("crawl already exists"));
            }
            let row = insert_crawl(&mut txn, header, page_limit).await?;
            let count = enqueue_candidates(&mut txn, &row, items).await?;
            put_started_event(&mut txn, &header.id, count, page_limit).await?;
            Ok(None)
        })
    }

    async fn admit_direct(
        &self,
        header: &CrawlHeader,
        item: &FrontierItem,
    ) -> Result<Option<FrontierItem>, ControlError> {
        if self
            .contract
            .as_ref()
            .is_none_or(|contract| crate::crawl_owner(&header.id) != Some(contract.region.as_str()))
            || header.status != "running"
            || header.idempotency_key.is_some()
            || header.webhook_url.is_some()
            || item.shard != crate::partition_of(&item.host)
            || item.tenant != header.tenant
            || item.depth != 0
            || item.redelivered != 0
            || !item.lease_token.is_empty()
            || approved_policy_binding(&header.payload_json)?.is_some()
        {
            return Err(ControlError::msg("invalid direct admission"));
        }
        validate_candidates(&header.id, std::slice::from_ref(item))?;
        state_txn!(self, txn, {
            if get_row(&mut txn, &header.id).await?.is_some() {
                return Err(ControlError::msg("crawl already exists"));
            }
            let now = unix_ms();
            let mut dirty = HashMap::new();
            if !host_allowed(
                &mut txn,
                &mut HashMap::new(),
                &mut dirty,
                &item.host,
                now,
                self.rps_milli,
                &mut None,
            )
            .await?
            {
                return Ok(None);
            }
            for (key, row) in dirty {
                let bytes =
                    serde_json::to_vec(&row).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key, &bytes).await?;
            }
            insert_crawl(&mut txn, header, 1).await?;
            txn_put(
                &mut txn,
                &seen_key(&header.id, &item.url),
                item.url.as_bytes(),
            )
            .await?;
            put_counters(
                &mut txn,
                &header.id,
                &CrawlCounters {
                    page_limit: 1,
                    enqueued: 1,
                    remaining: 1,
                },
            )
            .await?;
            let mut delivery = item.clone();
            delivery.lease_token = uuid::Uuid::new_v4().to_string();
            put_new_lease(&mut txn, &delivery, now).await?;
            put_started_event(&mut txn, &header.id, 1, 1).await?;
            Ok(Some(delivery))
        })
    }

    async fn enqueue_discovered(
        &self,
        crawl_id: &str,
        items: &[FrontierItem],
    ) -> Result<usize, ControlError> {
        if items.is_empty() {
            return Ok(0);
        }
        if self.contract.is_some()
            && crate::lease::active_item().is_none_or(|item| item.crawl_id != crawl_id)
        {
            return Err(ControlError::LeaseMissing);
        }
        validate_candidates(crawl_id, items)?;
        state_txn!(self, txn, {
            let bytes = txn
                .get_for_update(format!("c4/c/{crawl_id}"))
                .await
                .map_err(txn_error)?
                .ok_or_else(|| ControlError::msg("missing crawl"))?;
            let row: CrawlRow =
                serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))?;
            if row.status != "running" {
                return Ok(0);
            }
            enqueue_candidates(&mut txn, &row, items).await
        })
    }

    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError> {
        let header = header.clone();
        state_txn!(self, txn, {
            if let Some(key) = &header.idempotency_key {
                if txn_get(&mut txn, &idem_key(&header.tenant, key))
                    .await?
                    .is_some()
                {
                    return Err(ControlError::msg("idempotency key exists"));
                }
                txn_put(
                    &mut txn,
                    &idem_key(&header.tenant, key),
                    header.id.as_bytes(),
                )
                .await?;
            }
            insert_crawl(&mut txn, &header, 0).await?;
            Ok(())
        })
    }

    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError> {
        let id = id.to_string();
        // Looking up metadata cannot publish anything. Joining the lease's
        // write set here makes browser reads conflict with authorization writes.
        state_txn!(self, txn, false, {
            Ok(get_row(&mut txn, &id).await?.map(header_of))
        })
    }

    async fn find_idempotency(
        &self,
        tenant: &str,
        key: &str,
    ) -> Result<Option<String>, ControlError> {
        let tenant = tenant.to_string();
        let key = key.to_string();
        state_txn!(self, txn, {
            let Some(bytes) = txn_get(&mut txn, &idem_key(&tenant, &key)).await? else {
                return Ok(None);
            };
            let id = String::from_utf8(bytes).map_err(|err| ControlError::msg(err.to_string()))?;
            let matches = get_row(&mut txn, &id).await?.is_some_and(|row| {
                row.tenant == tenant && row.idempotency_key.as_deref() == Some(key.as_str())
            });
            Ok(matches.then_some(id))
        })
    }

    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError> {
        let id = id.to_string();
        let status = status.to_string();
        state_txn!(self, txn, {
            if let Some(mut row) = get_row(&mut txn, &id).await?
                && row.status != "purging"
            {
                row.status = status.clone();
                put_row(&mut txn, &row).await?;
            }
            Ok(())
        })
    }

    async fn set_payload(&self, id: &str, payload_json: &str) -> Result<(), ControlError> {
        let id = id.to_string();
        let payload_json = payload_json.to_string();
        state_txn!(self, txn, {
            if let Some(mut row) = get_row(&mut txn, &id).await? {
                if billing_budget(&row.payload_json)? != billing_budget(&payload_json)? {
                    return Err(ControlError::msg("billing budget is immutable"));
                }
                if approved_policy_binding(&row.payload_json)?
                    != approved_policy_binding(&payload_json)?
                {
                    return Err(ControlError::msg(
                        "approved source policy fingerprint is immutable",
                    ));
                }
                row.payload_json = payload_json.clone();
                put_row(&mut txn, &row).await?;
            }
            Ok(())
        })
    }

    async fn append_page(
        &self,
        crawl_id: &str,
        body: &serde_json::Value,
    ) -> Result<i64, ControlError> {
        if self.contract.is_some() {
            return Err(ControlError::LeaseMissing);
        }
        let crawl_id = crawl_id.to_string();
        state_txn!(self, txn, {
            lock_crawl_for_result_write(&mut txn, &crawl_id).await?;
            let seq = bump_seq(&mut txn, &page_seq_key(&crawl_id), |row| row.page_seq).await?;
            write_page_with_retention(&mut txn, page_key(&crawl_id, seq), &mut body.clone())
                .await?;
            Ok(seq)
        })
    }

    async fn append_page_once(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
    ) -> Result<PageWrite, ControlError> {
        self.commit_page(crawl_id, item_id, body, None).await
    }

    async fn publish_page(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
        usage: PageUsage,
    ) -> Result<PageWrite, ControlError> {
        self.commit_page(crawl_id, item_id, body, Some(usage)).await
    }

    async fn list_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError> {
        self.read_pages(crawl_id, after, limit, false).await
    }

    async fn list_pages_for_purge(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError> {
        self.read_pages(crawl_id, after, limit, true).await
    }

    async fn purge_expired_projections(&self) -> Result<usize, ControlError> {
        let now = unix_ms() / 1000;
        state_txn!(self, txn, { purge_projection_batch(&mut txn, now).await })
    }

    async fn begin_request_audit(
        &self,
        crawl_id: &str,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<bool, ControlError> {
        self.append_event_with_audit(
            crawl_id,
            "request_authorizing",
            &serde_json::json!({"request_id":record.request_id,"created":record.created}),
            Some(record),
        )
        .await
        .map(|(_, private)| private)
    }

    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
    ) -> Result<CrawlEvent, ControlError> {
        self.append_event_with_audit(crawl_id, kind, body, None)
            .await
            .map(|(event, _)| event)
    }

    async fn events_after(
        &self,
        crawl_id: &str,
        after: i64,
    ) -> Result<Vec<CrawlEvent>, ControlError> {
        Ok(self
            .event_window(crawl_id, after, MAX_EVENT_SCAN_ROWS)
            .await?
            .events)
    }

    async fn event_window(
        &self,
        crawl_id: &str,
        after: i64,
        limit: u32,
    ) -> Result<EventWindow, ControlError> {
        let Some(start) = next_sequence(after) else {
            return Ok(EventWindow::default());
        };
        let crawl_id = crawl_id.to_string();
        let limit = limit.clamp(1, MAX_EVENT_SCAN_ROWS);
        state_txn!(self, txn, {
            if get_row(&mut txn, &crawl_id)
                .await?
                .is_none_or(|row| row.status == "purging")
            {
                return Ok(EventWindow::default());
            }
            let pairs = txn
                .scan(
                    event_key(&crawl_id, start)..prefix_end(&format!("c4/e/{crawl_id}/")),
                    limit,
                )
                .await
                .map_err(txn_read_error)?;
            let mut events = Vec::new();
            let now = unix_ms() / 1000;
            let mut inspected = 0;
            let mut last = None;
            for pair in pairs {
                inspected += 1;
                let seq = seq_of(pair.key());
                if seq < start {
                    continue;
                }
                last = Some(seq);
                let json = String::from_utf8_lossy(pair.value());
                let body: serde_json::Value =
                    serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                let kind = body
                    .get("kind")
                    .and_then(|value| value.as_str())
                    .unwrap_or("event")
                    .to_string();
                if matches!(kind.as_str(), "request_authorizing" | "request_authorized")
                    && body["expires_at"]
                        .as_u64()
                        .is_some_and(|expires| expires < now)
                {
                    continue;
                }
                events.push(CrawlEvent { seq, kind, body });
            }
            let next_after = if inspected == limit {
                let seq = last.ok_or_else(|| ControlError::msg("invalid crawl event cursor"))?;
                (seq != i64::MAX).then_some(seq)
            } else {
                None
            };
            Ok(EventWindow { events, next_after })
        })
    }

    async fn set_page_limit(&self, id: &str, page_limit: i64) -> Result<(), ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            let Some(row) = get_row(&mut txn, &id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            let mut counters = load_counters(&mut txn, &id, &row).await?;
            counters.page_limit = page_limit.max(0);
            put_counters(&mut txn, &id, &counters).await?;
            Ok(())
        })
    }

    async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            let Some(row) = get_row(&mut txn, &id).await? else {
                return Ok(None);
            };
            let counters = load_counters(&mut txn, &id, &row).await?;
            Ok(Some(CrawlProgress {
                remaining: counters.remaining,
                enqueued: counters.enqueued,
                page_limit: counters.page_limit,
            }))
        })
    }

    async fn reserve(&self, crawl_id: &str, urls: &[String]) -> Result<Vec<String>, ControlError> {
        let crawl_id = crawl_id.to_string();
        let urls = urls.to_vec();
        state_txn!(self, txn, {
            let Some(row) = get_row(&mut txn, &crawl_id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            if row.status != "running" {
                return Ok(Vec::new());
            }
            let mut counters = load_counters(&mut txn, &crawl_id, &row).await?;
            let room = counters.page_limit.saturating_sub(counters.enqueued).max(0) as usize;
            let mut accepted = Vec::new();
            for url in &urls {
                if accepted.len() >= room {
                    break;
                }
                let key = seen_key(&crawl_id, url);
                if txn_get(&mut txn, &key).await?.is_some() {
                    continue;
                }
                txn_put(&mut txn, &key, url.as_bytes()).await?;
                accepted.push(url.clone());
            }
            let added = accepted.len() as i64;
            counters.enqueued += added;
            counters.remaining += added;
            put_counters(&mut txn, &crawl_id, &counters).await?;
            Ok(accepted)
        })
    }

    async fn item_finished(&self, crawl_id: &str, item_id: &str) -> Result<bool, ControlError> {
        let key = done_key(crawl_id, item_id);
        state_txn!(self, txn, { Ok(txn_get(&mut txn, &key).await?.is_some()) })
    }

    async fn finish_item(&self, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError> {
        if self.contract.is_some()
            && crate::lease::active_item()
                .is_none_or(|item| item.crawl_id != crawl_id || item.id != item_id)
        {
            return Err(ControlError::LeaseMissing);
        }
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        state_txn!(self, txn, {
            let mut row = lock_crawl_for_result_write(&mut txn, &crawl_id).await?;
            let key = done_key(&crawl_id, &item_id);
            let mut counters = load_counters(&mut txn, &crawl_id, &row).await?;
            if txn_get(&mut txn, &key).await?.is_some() {
                return Ok(ItemFinish {
                    applied: false,
                    remaining: counters.remaining,
                    done: false,
                });
            }
            txn_put(&mut txn, &key, b"1").await?;
            if counters.remaining > 0 {
                counters.remaining -= 1;
            }
            let done = counters.remaining == 0 && row.status == "running";
            if done {
                row.status = "done".into();
                put_row(&mut txn, &row).await?;
                write_event(
                    &mut txn,
                    &crawl_id,
                    &serde_json::json!({"kind": "done", "remaining": 0}),
                )
                .await?;
            }
            let remaining = counters.remaining;
            put_counters(&mut txn, &crawl_id, &counters).await?;
            Ok(ItemFinish {
                applied: true,
                remaining,
                done,
            })
        })
    }

    async fn release_item(&self, crawl_id: &str, item_id: &str) -> Result<(), ControlError> {
        let key = done_key(crawl_id, item_id);
        state_txn!(self, txn, {
            if txn_get(&mut txn, &key).await?.is_none() {
                txn_put(&mut txn, &key, b"1").await?;
            }
            Ok(())
        })
    }

    async fn tenant_crawl_ids(&self, tenant: &str) -> Result<Vec<String>, ControlError> {
        let prefix = format!("c4/t/{:016x}/", xxh3_64(tenant.as_bytes()));
        state_txn!(self, txn, {
            let pairs = scan_all(&mut txn, &prefix).await?;
            let mut ids = Vec::new();
            for pair in pairs {
                if let Ok(id) = String::from_utf8(pair.value().to_vec())
                    && get_row(&mut txn, &id)
                        .await?
                        .is_some_and(|row| row.tenant == tenant)
                {
                    ids.push(id);
                }
            }
            Ok(ids)
        })
    }

    async fn delete_crawl(&self, id: &str) -> Result<(), ControlError> {
        self.set_status(id, "purging").await?;
        let id = id.to_string();
        let Some(row) = state_txn!(self, txn, { get_row(&mut txn, &id).await })? else {
            return Ok(());
        };
        // A crawl can hold far more keys than one transaction should write, so the bulk
        // prefixes go in batches. The header goes last: a failed delete can be retried.
        for prefix in [
            format!("c4/p/{id}/"),
            format!("c4/billing/page/{id}/"),
            format!("c4/pi/{id}/"),
            format!("c4/e/{id}/"),
            format!("c4/s/{id}/"),
            format!("c4/d/{id}/"),
        ] {
            self.delete_prefix_batched(&prefix).await?;
        }
        self.delete_frontier_batched(&id).await?;
        state_txn!(self, txn, {
            if let Some(key) = &row.idempotency_key {
                let index = idem_key(&row.tenant, key);
                if txn_get(&mut txn, &index).await?.as_deref() == Some(id.as_bytes()) {
                    txn.delete(index).await.map_err(txn_error)?;
                }
            }
            txn.delete(tenant_index_key(&row.tenant, &id))
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            txn.delete(counter_key(&id))
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            txn.delete(page_seq_key(&id))
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            txn.delete(event_seq_key(&id))
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            txn.delete(format!("c4/c/{id}"))
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
    }

    async fn list_for_tenant_scoped(
        &self,
        tenant: &str,
        limit: i64,
        scope: CrawlListingScope,
    ) -> Result<Vec<CrawlSummary>, ControlError> {
        let tenant = tenant.to_string();
        let limit = usize::try_from(limit.clamp(1, 50)).unwrap_or(50);
        state_txn!(self, txn, {
            let prefix = format!("c4/t/{:016x}/", xxh3_64(tenant.as_bytes()));
            let pairs = scan_prefix(&mut txn, &prefix, 256).await?;
            let mut rows = Vec::new();
            for pair in pairs {
                let Ok(id) = String::from_utf8(pair.value().to_vec()) else {
                    continue;
                };
                let Some(row) = get_row(&mut txn, &id).await? else {
                    continue;
                };
                if row.tenant != tenant || !scope.includes(&row.payload_json) {
                    continue;
                }
                let counters = load_counters(&mut txn, &id, &row).await?;
                rows.push(summary_of(&row, &counters));
            }
            rows.sort_by(|left, right| {
                right
                    .created_at
                    .cmp(&left.created_at)
                    .then(right.id.cmp(&left.id))
            });
            rows.truncate(limit);
            Ok(rows)
        })
    }

    async fn set_webhook_result(&self, id: &str, result: &str) -> Result<(), ControlError> {
        let id = id.to_string();
        let result = result.to_string();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &id).await? else {
                return Err(ControlError::msg("crawl not found"));
            };
            row.webhook_result = Some(result.clone());
            put_row(&mut txn, &row).await?;
            Ok(())
        })
    }
}

#[async_trait]
impl Frontier for TikvStore {
    async fn oldest_pending_age_ms(&self, lane: &str) -> Result<Option<u64>, ControlError> {
        if !matches!(lane, "http" | "browser") {
            return Ok(None);
        }
        let prefix = pending_age_prefix(lane);
        const SCAN_LIMIT: u32 = 32;
        state_txn!(self, txn, false, {
            let rows = scan_prefix(&mut txn, &prefix, SCAN_LIMIT).await?;
            if rows.is_empty() {
                return Ok(Some(0));
            }
            // An older worker can remove a queue row without removing its age
            // index. Validate the index against the same TiKV snapshot.
            let queue_keys: Vec<_> = rows
                .iter()
                .map(|row| Key::from(row.value().clone()))
                .collect();
            let queued: HashMap<_, _> = txn
                .batch_get(queue_keys)
                .await
                .map_err(txn_read_error)?
                .map(|tikv_client::KvPair(key, value)| (key, value))
                .collect();
            for row in &rows {
                let Some(bytes) = queued.get(&Key::from(row.value().clone())) else {
                    txn.delete(row.key().clone()).await.map_err(txn_error)?;
                    continue;
                };
                let (item, Some(enqueued)) = decode_queued(bytes)? else {
                    txn.delete(row.key().clone()).await.map_err(txn_error)?;
                    continue;
                };
                if key_text(row.key()) == pending_age_key(&item, enqueued) {
                    return Ok(Some(unix_ms().saturating_sub(enqueued)));
                }
                txn.delete(row.key().clone()).await.map_err(txn_error)?;
            }
            // A full window may hide valid entries behind old index rows.
            // Commit the cleanup and expose no sample until a later scrape.
            Ok((rows.len() < SCAN_LIMIT as usize).then_some(0))
        })
    }

    fn transaction_conflicts(&self) -> Option<u64> {
        Some(self.transaction_conflicts.load(Ordering::Relaxed))
    }

    fn partition_pull_metrics(&self, lane: &str) -> Option<PartitionPullMetrics> {
        let counters = self.partition_pull_counters(lane)?;
        Some(PartitionPullMetrics {
            succeeded: counters.succeeded.load(Ordering::Relaxed),
            failed: counters.failed.load(Ordering::Relaxed),
        })
    }

    async fn enqueue(&self, item: FrontierItem) -> Result<(), ControlError> {
        let item = ready_item(item);
        state_txn!(self, txn, { put_queued_item(&mut txn, &item).await })
    }

    async fn handoff(
        &self,
        source: &FrontierItem,
        next: FrontierItem,
    ) -> Result<bool, ControlError> {
        let next = ready_item(next);
        state_txn!(self, txn, {
            let lease = check_item_lease(&mut txn, source).await?;
            if next.crawl_id != lease.item.crawl_id
                || next.id == lease.item.id
                || logical_page_id(&next) != logical_page_id(&lease.item)
            {
                return Err(ControlError::msg("invalid page handoff"));
            }
            let done = done_key(&lease.item.crawl_id, &lease.item.id);
            if txn_get(&mut txn, &done).await?.is_some() {
                return Ok(true);
            }
            // Order a new handoff against cancellation and purge. A committed handoff
            // remains replayable via the completion marker above.
            if self.contract.is_some()
                && lock_crawl(&mut txn, &lease.item.crawl_id)
                    .await?
                    .is_none_or(|row| row.status != "running")
            {
                return Err(ControlError::CrawlTerminal);
            }
            put_queued_item(&mut txn, &next).await?;
            // The replacement owns the same outstanding logical page.
            txn_put(&mut txn, &done, b"1").await?;
            advance_lane_wake(&mut txn, item_lane(&next)).await?;
            Ok(true)
        })
    }

    /// Writes bounded batches in separate transactions. A failure part
    /// way leaves earlier chunks queued; callers close every child on error, and a child that
    /// runs anyway is skipped because its item is already finished.
    async fn enqueue_many(&self, items: Vec<FrontierItem>) -> Result<(), ControlError> {
        let items: Vec<FrontierItem> = items.into_iter().map(ready_item).collect();
        let lanes: HashSet<String> = items
            .iter()
            .map(|item| item_lane(item).to_string())
            .collect();
        for chunk in items.chunks(ENQUEUE_BATCH) {
            state_txn!(self, txn, {
                for item in chunk {
                    put_queued_item(&mut txn, item).await?;
                }
                Ok(())
            })?;
        }
        for lane in lanes {
            self.signal_work(&lane).await?;
        }
        Ok(())
    }

    async fn renew(&self, item: &FrontierItem) -> Result<(), ControlError> {
        let key = lease_key(item.shard, &item.id);
        state_txn!(self, txn, {
            let mut lease = check_item_lease(&mut txn, item).await?;
            lease.at_ms = unix_ms();
            let bytes =
                serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
            txn_put(&mut txn, &key, &bytes).await
        })
    }

    async fn verify_relay_lease(
        &self,
        item: &FrontierItem,
        send_budget_ms: u64,
    ) -> Result<(), ControlError> {
        let key = lease_key(item.shard, &item.id);
        state_txn!(self, txn, false, {
            let lease = decode_current_lease(txn_get(&mut txn, &key).await?, item)?;
            if !lease_matches(&lease, item, unix_ms().saturating_add(send_budget_ms)) {
                return Err(ControlError::LeaseSuperseded);
            }
            Ok(())
        })
    }

    async fn pull(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<Vec<FrontierItem>, ControlError> {
        Ok(self
            .scan_frontier(None, partitions, lane, limit.max(1))
            .await?
            .items)
    }

    async fn pull_with_retry(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        self.pull_with_hints(None, partitions, lane, limit).await
    }

    async fn lease_offered_page(
        &self,
        crawl_id: &str,
        item_id: &str,
        lane: &str,
    ) -> Result<Option<FrontierItem>, ControlError> {
        let Some(contract) = &self.contract else {
            return Ok(None);
        };
        if crate::crawl_owner(crawl_id) != Some(contract.region.as_str())
            || uuid::Uuid::parse_str(item_id).is_err()
            || !matches!(lane, "http" | "browser")
        {
            return Ok(None);
        }

        state_txn!(self, txn, {
            let Some(reference) = txn_get(&mut txn, &frontier_index_key(crawl_id, item_id)).await?
            else {
                return Ok(None);
            };
            let reference: FrontierRef = serde_json::from_slice(&reference)
                .map_err(|error| ControlError::msg(error.to_string()))?;
            if reference.ack.is_some() || !reference.key.starts_with(QUEUE_KEYS) {
                return Ok(None);
            }
            let Some(stored) = txn_get(&mut txn, &reference.key).await? else {
                return Ok(None);
            };
            let (mut item, enqueued) = decode_queued(&stored)?;
            if item.id != item_id
                || item.crawl_id != crawl_id
                || item.lane != lane
                || queue_key(&item) != reference.key
                || !item.lease_token.is_empty()
            {
                return Ok(None);
            }
            let Some(header) = lock_crawl(&mut txn, crawl_id).await? else {
                return Ok(None);
            };
            if header.status != "running"
                || approved_policy_binding(&header.payload_json)?.is_some()
            {
                return Ok(None);
            }
            let now = unix_ms();
            let mut dirty = HashMap::new();
            if !host_allowed(
                &mut txn,
                &mut HashMap::new(),
                &mut dirty,
                &item.host,
                now,
                self.rps_milli,
                &mut None,
            )
            .await?
            {
                return Ok(None);
            }
            for (key, row) in dirty {
                let bytes = serde_json::to_vec(&row)
                    .map_err(|error| ControlError::msg(error.to_string()))?;
                txn_put(&mut txn, &key, &bytes).await?;
            }
            remove_pending_age(&mut txn, &item, enqueued).await?;
            txn.delete(reference.key).await.map_err(txn_error)?;
            item.lease_token = uuid::Uuid::new_v4().to_string();
            put_new_lease(&mut txn, &item, now).await?;
            Ok(Some(item))
        })
    }

    async fn pull_claimed(
        &self,
        replica: &str,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        self.pull_with_hints(Some(replica), partitions, lane, limit)
            .await
    }

    async fn pull_enqueued(
        &self,
        replica: Option<&str>,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        let count = partitions.len().min(PULL_FANOUT).min(limit);
        if count == 0 {
            return Ok(FrontierPull::default());
        }
        self.pull_wave(replica, &partitions[..count], lane, limit, false)
            .await
    }

    async fn heartbeat(&self, replica: &str, lane: &str) -> Result<(), ControlError> {
        let replica = replica.to_string();
        let lane = lane.to_string();
        state_txn!(self, txn, {
            let now = unix_ms();
            txn_put(
                &mut txn,
                &live_key(&lane, &replica),
                &serde_json::to_vec(&now).unwrap_or_default(),
            )
            .await?;
            Ok(())
        })
    }

    async fn claim(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError> {
        self.claim_partitions(replica, lane, false).await
    }

    async fn claim_live(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError> {
        self.claim_partitions(replica, lane, true).await
    }

    async fn leave_lane(&self, replica: &str, lane: &str) -> Result<(), ControlError> {
        state_txn!(self, txn, false, {
            for pair in scan_prefix(&mut txn, &claim_prefix(lane), partitions()).await? {
                if serde_json::from_slice::<PartitionClaim>(pair.value())
                    .is_ok_and(|claim| claim.replica == replica)
                {
                    txn.delete(pair.key().clone()).await.map_err(txn_error)?;
                }
            }
            txn.delete(live_key(lane, replica))
                .await
                .map_err(txn_error)?;
            advance_lane_wake(&mut txn, lane).await
        })
    }

    async fn owns_partition(
        &self,
        replica: &str,
        lane: &str,
        partition: u32,
    ) -> Result<bool, ControlError> {
        state_txn!(self, txn, false, {
            let claim = txn_get(&mut txn, &claim_key(lane, partition)).await?;
            current_partition_owner(claim.as_deref(), replica, unix_ms())
        })
    }

    async fn signal_work(&self, lane: &str) -> Result<(), ControlError> {
        state_txn!(self, txn, { advance_lane_wake(&mut txn, lane).await })
    }

    async fn wake_epoch(&self, lane: &str) -> Result<u64, ControlError> {
        // A scheduler probe can be dropped on timeout or shutdown without retaining
        // an active transaction. A fresh timestamp observes the latest committed wake.
        poll_tikv(async {
            let now = self.client.current_timestamp().await.map_err(txn_error)?;
            let mut snapshot = self
                .client
                .snapshot(now, TransactionOptions::new_optimistic());
            let bytes = snapshot.get(wake_key(lane)).await.map_err(txn_read_error)?;
            Ok(bytes
                .and_then(|bytes| serde_json::from_slice::<u64>(&bytes).ok())
                .unwrap_or(0))
        })
        .await
    }

    async fn ack(&self, id: &str) -> Result<(), ControlError> {
        if self.contract.is_some() {
            return Err(ControlError::LeaseMissing);
        }
        let id = id.to_string();
        state_txn!(self, txn, {
            if let Some(bytes) = txn_get(&mut txn, &ack_key(&id)).await? {
                let (shard, crawl_id) = parse_ack(&bytes);
                txn.delete(lease_key(shard, &id))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                txn.delete(ack_key(&id))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                if !crawl_id.is_empty() {
                    txn.delete(frontier_index_key(&crawl_id, &id))
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                }
            }
            Ok(())
        })
    }

    async fn ack_item(&self, item: &FrontierItem) -> Result<(), ControlError> {
        state_txn!(self, txn, {
            check_item_lease(&mut txn, item).await?;
            retire_lease(&mut txn, item).await
        })
    }

    async fn finish_stopped(
        &self,
        item: &FrontierItem,
        expire_before: Option<i64>,
    ) -> Result<Option<StoppedDelivery>, ControlError> {
        if item.lease_token.is_empty() {
            return Err(ControlError::LeaseMissing);
        }
        let key = done_key(&item.crawl_id, &item.id);
        let receipt = format!("stopped:{}", item.lease_token);
        let mut phase = "lease";
        let result = state_txn!(self, txn, false, {
            phase = "lease";
            match check_item_lease(&mut txn, item).await {
                Ok(_) => {}
                Err(ControlError::LeaseMissing)
                    if txn_get(&mut txn, &key).await?.as_deref() == Some(receipt.as_bytes()) =>
                {
                    return Ok(Some(StoppedDelivery::AlreadyAcknowledged));
                }
                Err(error) => return Err(error),
            }
            let mut outcome = StoppedDelivery::Acknowledged;
            phase = "crawl_header";
            if let Some(mut row) = lock_crawl(&mut txn, &item.crawl_id).await?
                && row.status != "purging"
            {
                if row.status == "running" {
                    if row.created_at <= 0
                        || expire_before.is_none_or(|before| row.created_at >= before)
                    {
                        return Err(ControlError::msg("crawl is still running"));
                    }
                    row.status = "failed".into();
                    phase = "expiration_event";
                    write_event(
                        &mut txn,
                        &item.crawl_id,
                        &serde_json::json!({
                            "kind": "failed",
                            "error": "crawl exceeded its maximum age",
                        }),
                    )
                    .await?;
                    phase = "crawl_status";
                    put_row(&mut txn, &row).await?;
                    outcome = StoppedDelivery::Expired;
                }
                phase = "completion_receipt";
                if txn_get(&mut txn, &key).await?.is_none() {
                    phase = "crawl_counters";
                    let mut counters = load_counters(&mut txn, &item.crawl_id, &row).await?;
                    if counters.remaining > 0 {
                        counters.remaining -= 1;
                    }
                    put_counters(&mut txn, &item.crawl_id, &counters).await?;
                }
                phase = "completion_receipt";
                // Older workers only check for presence of this completion key.
                txn_put(&mut txn, &key, receipt.as_bytes()).await?;
            }
            phase = "retire_lease";
            retire_lease(&mut txn, item).await?;
            phase = "commit";
            Ok(Some(outcome))
        });
        if let Err(error) = &result {
            if !matches!(
                error,
                ControlError::LeaseMissing | ControlError::LeaseSuperseded
            ) {
                tracing::warn!(
                    phase,
                    error_class = error.diagnostic_code(),
                    "TiKV stopped delivery failed"
                );
            }
            if phase == "commit" && matches!(error, ControlError::TiKvFailure("tikv_txn_not_found"))
            {
                match crawl4rs_async::timeout(
                    std::time::Duration::from_secs(4),
                    poll_tikv(recover_stopped_header_lock(&self.client, item)),
                )
                .await
                {
                    Ok(Ok(true)) => tracing::info!("resolved stale TiKV crawl header lock"),
                    Ok(Ok(false)) => {}
                    Ok(Err(error)) => tracing::warn!(
                        error_class = error.diagnostic_code(),
                        "TiKV crawl header lock recovery failed"
                    ),
                    Err(_) => tracing::warn!("TiKV crawl header lock recovery timed out"),
                }
            }
        }
        result
    }

    async fn validate_cluster(&self) -> Result<(), ControlError> {
        let Some(contract) = &self.contract else {
            return Ok(());
        };
        state_txn!(self, txn, {
            let bytes = txn_get(&mut txn, crate::cluster::CLUSTER_KEY)
                .await?
                .ok_or_else(|| ControlError::msg("regional cluster contract missing"))?;
            let existing: crate::ClusterContract =
                serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))?;
            if &existing != contract {
                return Err(ControlError::msg("regional cluster contract mismatch"));
            }
            Ok(())
        })
    }

    fn is_distributed(&self) -> bool {
        true
    }
}

impl TikvStore {
    async fn claim_partitions(
        &self,
        replica: &str,
        lane: &str,
        require_live: bool,
    ) -> Result<Vec<u32>, ControlError> {
        let replica = replica.to_string();
        let lane = lane.to_string();
        let presence = require_live.then(|| live_key(&lane, &replica));
        state_txn!(self, txn, {
            let now = unix_ms();
            if let Some(key) = &presence {
                let live = txn_get(&mut txn, key)
                    .await?
                    .and_then(|bytes| serde_json::from_slice::<u64>(&bytes).ok())
                    .is_some_and(|at_ms| now.saturating_sub(at_ms) < CLAIM_MS);
                if !live {
                    return Ok(Vec::new());
                }
            }
            let others = scan_lane_presence(&mut txn, &lane, &replica, now).await?;
            let claim_pairs = scan_prefix(&mut txn, &claim_prefix(&lane), partitions()).await?;
            let mut held = Vec::new();
            for pair in claim_pairs {
                let key = key_text(pair.key());
                let Some(partition) = key.rsplit('/').next().and_then(|part| part.parse().ok())
                else {
                    continue;
                };
                let Ok(claim) = serde_json::from_slice::<PartitionClaim>(pair.value()) else {
                    continue;
                };
                held.push(HeldClaim {
                    partition,
                    replica: claim.replica,
                    at_ms: claim.at_ms,
                });
            }
            let plan = classify_claims(now, &replica, &held, others);
            let ages: HashMap<u32, u64> = held
                .iter()
                .filter(|claim| claim.replica == replica)
                .map(|claim| (claim.partition, claim.at_ms))
                .collect();
            let mut changed = !plan.release.is_empty() || !plan.take.is_empty();
            for partition in &plan.release {
                txn.delete(claim_key(&lane, *partition))
                    .await
                    .map_err(txn_error)?;
            }
            let claim = PartitionClaim {
                replica: replica.clone(),
                at_ms: now,
            };
            let bytes =
                serde_json::to_vec(&claim).map_err(|err| ControlError::msg(err.to_string()))?;
            for partition in &plan.take {
                txn_put(&mut txn, &claim_key(&lane, *partition), &bytes).await?;
            }
            for partition in &plan.keep {
                let at_ms = ages.get(partition).copied().unwrap_or(0);
                if claim_needs_refresh(now, at_ms) {
                    changed = true;
                    txn_put(&mut txn, &claim_key(&lane, *partition), &bytes).await?;
                }
            }
            if let Some(key) = &presence
                && changed
            {
                // A lane exit deletes this key even when its scan did not
                // see the new assignments. Optimistic commit must conflict.
                txn.lock_keys([key.clone()]).await.map_err(txn_error)?;
            }
            let mut owned = plan.keep;
            owned.extend(plan.take);
            Ok(owned)
        })
    }

    async fn pull_with_hints(
        &self,
        replica: Option<&str>,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        let limit = limit.max(1);
        if partitions.is_empty() {
            return Ok(FrontierPull::default());
        }
        let hints = match lane {
            "http" => Some((
                HTTP_QUEUE_HINT_PREFIX,
                &self.http_hint_cursor,
                &self.http_recovery_at_ms,
            )),
            "browser" => Some((
                BROWSER_QUEUE_HINT_PREFIX,
                &self.browser_hint_cursor,
                &self.browser_recovery_at_ms,
            )),
            _ => None,
        }
        .filter(|_| partitions.len() > PULL_FANOUT);
        if let Some((prefix, cursor, recovery)) = hints {
            let now = unix_ms();
            let last_recovery = recovery.load(Ordering::Relaxed);
            let recovery_due_at = last_recovery.saturating_add(BROWSER_RECOVERY_INTERVAL_MS);
            if now < recovery_due_at {
                match self.hinted_partitions(partitions, prefix, cursor).await {
                    Ok(hinted) => {
                        let wave_len = hinted.len().min(PULL_FANOUT).min(limit);
                        let batch = if wave_len == 0 {
                            Ok(FrontierPull::default())
                        } else {
                            self.pull_wave(replica, &hinted[..wave_len], lane, limit, true)
                                .await
                        };
                        // Failed hinted pulls fall back to the full scan. An empty
                        // HTTP pull also sweeps the queue for older writers without hints.
                        if let Ok(mut batch) = batch
                            && (lane != "http" || !batch.items.is_empty())
                        {
                            let mut retry = recovery_due_at;
                            if wave_len < hinted.len() {
                                retry = retry.min(now.saturating_add(BROWSER_HINT_RECHECK_MS));
                            }
                            batch.retry_at_ms =
                                Some(retry.min(batch.retry_at_ms.unwrap_or(u64::MAX)));
                            return Ok(batch);
                        }
                    }
                    Err(error) => tracing::debug!(%error, lane, "queue hint lookup failed"),
                }
            }
        }
        let batch = self.scan_frontier(replica, partitions, lane, limit).await?;
        if let Some((_, _, recovery)) = hints {
            recovery.store(unix_ms(), Ordering::Relaxed);
        }
        Ok(batch)
    }

    async fn scan_frontier(
        &self,
        replica: Option<&str>,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<FrontierPull, ControlError> {
        if partitions.is_empty() {
            return Ok(FrontierPull::default());
        }
        let start = self.pull_cursor.fetch_add(1, Ordering::Relaxed) % partitions.len();
        let order: Vec<u32> = partitions[start..]
            .iter()
            .chain(&partitions[..start])
            .copied()
            .collect();
        let mut batch = FrontierPull::default();
        let mut first_error = None;
        let mut next = 0;
        while batch.items.len() < limit && next < order.len() {
            let remaining = limit - batch.items.len();
            let wave = &order[next..order.len().min(next + PULL_FANOUT.min(remaining))];
            next += wave.len();
            match self.pull_wave(replica, wave, lane, remaining, true).await {
                Ok(pulled) => merge_pull(&mut batch, pulled),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        // A failed wave cannot hide work in later partitions or discard leases
        // that another wave already committed.
        match first_error {
            Some(error) if batch.items.is_empty() => Err(error),
            _ => Ok(batch),
        }
    }

    async fn read_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
        for_purge: bool,
    ) -> Result<Vec<StoredPage>, ControlError> {
        let crawl_id = crawl_id.to_string();
        state_txn!(self, txn, {
            let Some(row) = get_row(&mut txn, &crawl_id).await? else {
                return Ok(Vec::new());
            };
            let Some(start) = next_sequence(after) else {
                return Ok(Vec::new());
            };
            if (row.status == "purging") != for_purge {
                return Ok(Vec::new());
            }
            let start = page_key(&crawl_id, start);
            let end = prefix_end(&format!("c4/p/{crawl_id}/"));
            let limit = u32::try_from(limit.max(1)).unwrap_or(u32::MAX);
            let pairs = txn.scan(start..end, limit).await.map_err(txn_read_error)?;
            let now = unix_ms() / 1000;
            Ok(pairs
                .map(|pair| {
                    let mut body =
                        serde_json::from_slice(pair.value()).unwrap_or(serde_json::Value::Null);
                    if !for_purge {
                        redact_expired_projection(&mut body, now);
                    }
                    StoredPage {
                        seq: seq_of(pair.key()),
                        body,
                    }
                })
                .collect())
        })
    }

    async fn commit_page(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
        usage: Option<PageUsage>,
    ) -> Result<PageWrite, ControlError> {
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        if self.contract.is_some()
            && crate::lease::active_item()
                .is_none_or(|item| item.crawl_id != crawl_id || item.id != item_id)
        {
            return Err(ControlError::LeaseMissing);
        }
        let body = body.to_string();
        state_txn!(self, txn, {
            let row = lock_crawl_for_result_write(&mut txn, &crawl_id).await?;
            let marker = page_item_key(&crawl_id, &item_id);
            if let Some(bytes) = txn_get(&mut txn, &marker).await? {
                let seq = serde_json::from_slice::<i64>(&bytes).unwrap_or(0);
                return Ok(PageWrite {
                    seq,
                    created: false,
                });
            }
            if txn_get(&mut txn, &done_key(&crawl_id, &item_id))
                .await?
                .is_some()
            {
                return Err(ControlError::msg("execution item already retired"));
            }
            if self.contract.is_some() && row.status != "running" {
                return Err(ControlError::msg("crawl is terminal"));
            }
            let requires_billing = billing_budget(&row.payload_json)?.is_some();
            let mut value: serde_json::Value =
                serde_json::from_str(&body).map_err(|_| ControlError::msg("invalid result"))?;
            redact_expired_projection(&mut value, unix_ms() / 1000);
            if requires_billing && value.get("billing").is_none_or(|v| v.is_null()) {
                return Err(ControlError::msg("missing page billing evidence"));
            }
            if let Some(billing) = value.get("billing").filter(|v| !v.is_null()) {
                let page: crawl4rs_core::publisher_billing::PageBilling =
                    serde_json::from_value(billing.clone())
                        .map_err(|_| ControlError::msg("invalid result billing"))?;
                let item = crate::lease::active_item()
                    .ok_or_else(|| ControlError::msg("billing publication requires lease"))?;
                if page.page_id != logical_page_id(&check_item_lease(&mut txn, &item).await?.item) {
                    return Err(ControlError::msg("result billing identity mismatch"));
                }
                let raw = txn_get(&mut txn, &billing_page_key(&crawl_id, &page.page_id))
                    .await?
                    .ok_or_else(|| ControlError::msg("missing result billing"))?;
                let stored: crawl4rs_core::publisher_billing::PageBilling =
                    serde_json::from_slice(&raw)
                        .map_err(|_| ControlError::msg("invalid stored billing"))?;
                if stored != page {
                    return Err(ControlError::msg("result billing mismatch"));
                }
                let row = get_row(&mut txn, &crawl_id)
                    .await?
                    .ok_or_else(|| ControlError::msg("missing crawl"))?;
                let budget = billing_budget(&row.payload_json)?
                    .ok_or_else(|| ControlError::msg("missing billing budget"))?;
                ensure_credit_running(&mut txn, &crawl_id).await?;
                let status = value
                    .pointer("/card/status_code")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0);
                let url = value
                    .pointer("/card/final_url")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                // A transport failure has no HTTP response and creates no publisher payable.
                let chargeable = if budget.credit_contract.is_some() {
                    crawl4rs_core::credit_billing::effective_page(&value)
                } else {
                    status > 0
                };
                let authorization = if chargeable && page.funding.paid() {
                    Some(
                        budget
                            .authorize(&page, url, false)
                            .map_err(|e| ControlError::msg(e.to_string()))?,
                    )
                } else {
                    None
                };
                let evidence = if let Some(auth) = &authorization {
                    let authorized_origin = auth
                        .revenue
                        .as_ref()
                        .map(|r| r.origin.as_str())
                        .or_else(|| auth.price.as_ref().map(|p| p.origin.as_str()))
                        .ok_or_else(|| ControlError::msg("missing publisher authorization"))?;
                    let key = billing_authorized_key(&crawl_id, &page.page_id, authorized_origin);
                    Some(
                        serde_json::from_slice::<serde_json::Value>(
                            &txn_get(&mut txn, &key).await?.ok_or_else(|| {
                                ControlError::msg("no signed main request for payable")
                            })?,
                        )
                        .map_err(|_| ControlError::msg("invalid authorization evidence"))?,
                    )
                } else {
                    None
                };
                let receipt = serde_json::json!({"region":crate::crawl_owner(&crawl_id),"page":page,"authorization":authorization,"request_evidence":evidence,"state":"completed","chargeable":chargeable});
                let key = format!("c4/billing/completed/{crawl_id}/{}", page.page_id);
                if txn_get(&mut txn, &key).await?.is_some() {
                    return Err(ControlError::msg("logical page already completed"));
                }
                txn_put(
                    &mut txn,
                    &key,
                    &serde_json::to_vec(&receipt)
                        .map_err(|_| ControlError::msg("invalid billing receipt"))?,
                )
                .await?;
                if let Some(revenue) = authorization.as_ref().and_then(|a| a.revenue.as_ref()) {
                    let amount = revenue
                        .value
                        .as_ref()
                        .ok_or_else(|| ControlError::msg("missing credit value"))?;
                    let (numerator, denominator) = amount
                        .share(1, revenue.share_bps)
                        .map_err(|e| ControlError::msg(e.to_string()))?;
                    let host_key = revenue
                        .origin
                        .as_bytes()
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>();
                    let key = format!(
                        "c4/publisher/v3/accrual/{host_key}/{crawl_id}/{}",
                        page.page_id
                    );
                    let accrual = serde_json::json!({"version":3,"region":crate::crawl_owner(&crawl_id),"origin":revenue.origin,
                        "page_id":page.page_id,"crawl_id":crawl_id,"operation":revenue.operation,"asset":amount.asset,"decimals":amount.decimals,
                        "numerator":numerator.to_string(),"denominator":denominator.to_string(),"share_bps":revenue.share_bps,
                        "lot":page.credit.as_ref().map(|c| &c.lot),"state":"unclaimed","request_evidence":evidence});
                    txn_put(
                        &mut txn,
                        &key,
                        &serde_json::to_vec(&accrual)
                            .map_err(|_| ControlError::msg("invalid accrual"))?,
                    )
                    .await?;
                }
                let event_seq =
                    bump_seq(&mut txn, &event_seq_key(&crawl_id), |row| row.event_seq).await?;
                let mut event = receipt;
                event["kind"] = serde_json::json!("page_billing_completed");
                txn_put(
                    &mut txn,
                    &event_key(&crawl_id, event_seq),
                    &serde_json::to_vec(&event)
                        .map_err(|_| ControlError::msg("invalid completion event"))?,
                )
                .await?;
            }
            let seq = bump_seq(&mut txn, &page_seq_key(&crawl_id), |row| row.page_seq).await?;
            put_seq(&mut txn, &marker, seq).await?;
            if let Some(usage) = usage {
                let event = serde_json::json!({
                    "kind": "page",
                    "page_seq": seq,
                    "url": value["card"]["url"],
                    "final_url": value["card"]["final_url"],
                    "title": value["card"]["title"],
                    "success": value["card"]["success"],
                    "status_code": value["card"]["status_code"],
                    "artifacts": value["artifacts"],
                });
                write_event(&mut txn, &crawl_id, &event).await?;
                add_usage(
                    &mut txn,
                    &row.tenant,
                    self.shard_page_usage.then_some(crawl_id.as_str()),
                    DailyUsage {
                        pages: 1,
                        browser_pages: i64::from(usage.browser),
                        llm_calls: i64::from(usage.llm),
                        artifact_bytes: i64::try_from(usage.artifact_bytes).map_err(|_| {
                            ControlError::msg("artifact usage exceeds supported range")
                        })?,
                    },
                )
                .await?;
            }
            write_page_with_retention(&mut txn, page_key(&crawl_id, seq), &mut value).await?;
            Ok(PageWrite { seq, created: true })
        })
    }
}

impl TikvStore {
    fn partition_pull_counters(&self, lane: &str) -> Option<&PartitionPullCounters> {
        match lane {
            "http" => Some(&self.http_partition_pulls),
            "browser" => Some(&self.browser_partition_pulls),
            _ => None,
        }
    }

    async fn hinted_partitions(
        &self,
        owned: &[u32],
        prefix: &str,
        cursor: &AtomicUsize,
    ) -> Result<Vec<u32>, ControlError> {
        let after = unix_ms().saturating_sub(BROWSER_QUEUE_HINT_AGE_MS);
        let recent = state_txn!(self, txn, false, {
            let pairs = scan_prefix(&mut txn, prefix, partitions()).await?;
            Ok(pairs
                .into_iter()
                .filter_map(|pair| {
                    let at_ms = u64::from_be_bytes(pair.value().as_slice().try_into().ok()?);
                    if at_ms < after {
                        return None;
                    }
                    key_text(pair.key())
                        .strip_prefix(prefix)?
                        .parse::<u32>()
                        .ok()
                })
                .collect::<HashSet<_>>())
        })?;
        let mut hinted: Vec<_> = owned
            .iter()
            .copied()
            .filter(|partition| recent.contains(partition))
            .collect();
        if !hinted.is_empty() {
            let start = cursor.fetch_add(1, Ordering::Relaxed) % hinted.len();
            hinted.rotate_left(start);
        }
        Ok(hinted)
    }

    async fn pull_wave(
        &self,
        replica: Option<&str>,
        wave: &[u32],
        lane: &str,
        limit: usize,
        recover_expired: bool,
    ) -> Result<FrontierPull, ControlError> {
        // Quotas sum to `limit`, including when only one worker slot is free.
        let (each, extra) = (limit / wave.len(), limit % wave.len());
        let counters = self.partition_pull_counters(lane);
        let pulls = wave
            .iter()
            .enumerate()
            .map(|(index, partition)| async move {
                let result = self
                    .pull_partition(
                        replica,
                        *partition,
                        lane,
                        each + usize::from(index < extra),
                        recover_expired,
                    )
                    .await;
                if let Some(counters) = counters {
                    let counter = if result.is_ok() {
                        &counters.succeeded
                    } else {
                        &counters.failed
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                result
            });
        let mut batch = FrontierPull::default();
        let mut first_error = None;
        for (partition, result) in wave.iter().zip(futures_util::future::join_all(pulls).await) {
            match result {
                Ok(pulled) => merge_pull(&mut batch, pulled),
                Err(error) => {
                    tracing::debug!(
                        lane,
                        partition,
                        reason = error.diagnostic_code(),
                        "partition pull failed"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        match first_error {
            Some(error) if batch.items.is_empty() => Err(error),
            _ => Ok(batch),
        }
    }

    async fn pull_partition(
        &self,
        replica: Option<&str>,
        partition: u32,
        lane: &str,
        limit: usize,
        recover_expired: bool,
    ) -> Result<FrontierPull, ControlError> {
        let rps = self.rps_milli;
        let cursors = self
            .lease_scan_cursors
            .get(partition as usize)
            .ok_or_else(|| ControlError::msg("invalid frontier partition"))?;
        let mut cursor = if recover_expired {
            Some(cursors[usize::from(lane == "browser")].lock().await)
        } else {
            None
        };
        let lease_prefix = lease_prefix(partition);
        let lease_start = match cursor.as_deref().and_then(Option::as_ref) {
            Some(key) => Excluded(key.clone()),
            None => Included(Key::from(lease_prefix.clone())),
        };
        let lease_end = Excluded(Key::from(prefix_end(&lease_prefix)));
        let lease_window = (limit.clamp(8, 64) * 4) as u32;
        let result = state_txn!(self, txn, {
            let now = unix_ms();
            let mut batch = FrontierPull::default();
            let mut budgets: HashMap<String, Option<RateRow>> = HashMap::new();
            let mut dirty: HashMap<String, RateRow> = HashMap::new();
            let leases: Vec<_> = if recover_expired {
                txn.scan((lease_start.clone(), lease_end.clone()), lease_window)
                    .await
                    .map_err(txn_read_error)?
                    .collect()
            } else {
                Vec::new()
            };
            let mut examined = 0;
            for (index, pair) in leases.iter().enumerate() {
                examined = index + 1;
                let Ok(mut lease) = serde_json::from_slice::<Lease>(pair.value()) else {
                    continue;
                };
                if now.saturating_sub(lease.at_ms) < LEASE_MS {
                    continue;
                }
                if item_lane(&lease.item) != lane {
                    continue;
                }
                if !self
                    .benchmark_rate_override
                    .as_ref()
                    .is_some_and(|override_| override_.matches(&lease.item.host, now))
                    && !host_allowed(
                        &mut txn,
                        &mut budgets,
                        &mut dirty,
                        &lease.item.host,
                        now,
                        rps,
                        &mut batch.retry_at_ms,
                    )
                    .await?
                {
                    continue;
                }
                lease.at_ms = now;
                lease.item.lease_token = uuid::Uuid::new_v4().to_string();
                lease.item.redelivered = lease.item.redelivered.saturating_add(1);
                let bytes =
                    serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key_text(pair.key()), &bytes).await?;
                put_frontier_ref(
                    &mut txn,
                    &lease.item.crawl_id,
                    &lease.item.id,
                    &FrontierRef {
                        key: key_text(pair.key()),
                        ack: Some(ack_key(&lease.item.id)),
                    },
                )
                .await?;
                batch.items.push(lease.item);
                if batch.items.len() == limit {
                    break;
                }
            }
            // Wrap only after examining the whole suffix. A full batch can leave
            // unexamined leases even when TiKV returned a partial window.
            let next_cursor = if examined < leases.len() || leases.len() == lease_window as usize {
                leases[..examined].last().map(|pair| pair.key().clone())
            } else {
                None
            };
            if batch.items.len() < limit {
                let lane_prefix = queue_prefix(partition, lane);
                let end = prefix_end(&lane_prefix);
                let window = limit.saturating_mul(4).max(8) as u32;
                let mut start = lane_prefix.clone();
                'scan: for _ in 0..QUEUE_SCANS {
                    let pairs = txn
                        .scan(Key::from(start.clone())..Key::from(end.clone()), window)
                        .await
                        .map_err(txn_read_error)?
                        .collect::<Vec<_>>();
                    if pairs.is_empty() {
                        break;
                    }
                    let full = pairs.len() as u32 >= window;
                    let mut last = String::new();
                    for pair in pairs {
                        if batch.items.len() >= limit {
                            break 'scan;
                        }
                        last = key_text(pair.key());
                        let Ok((mut item, enqueued)) = decode_queued(pair.value()) else {
                            continue;
                        };
                        if item_lane(&item) != lane {
                            continue;
                        }
                        if !self
                            .benchmark_rate_override
                            .as_ref()
                            .is_some_and(|override_| override_.matches(&item.host, now))
                            && !host_allowed(
                                &mut txn,
                                &mut budgets,
                                &mut dirty,
                                &item.host,
                                now,
                                rps,
                                &mut batch.retry_at_ms,
                            )
                            .await?
                        {
                            // Keys sort by host, so one throttled site would fill the window
                            // and hide every other host behind it. Step over its whole run.
                            start = prefix_end(&queue_host_prefix(&lane_prefix, &item.host));
                            continue 'scan;
                        }
                        remove_pending_age(&mut txn, &item, enqueued).await?;
                        txn.delete(last.clone())
                            .await
                            .map_err(|err| ControlError::msg(err.to_string()))?;
                        item.lease_token = uuid::Uuid::new_v4().to_string();
                        put_new_lease(&mut txn, &item, now).await?;
                        batch.items.push(item);
                    }
                    if !full {
                        break;
                    }
                    let mut next = last.into_bytes();
                    next.push(0);
                    start = String::from_utf8(next).unwrap_or_else(|_| format!("{lane_prefix}~"));
                }
            }
            if let Some(replica) = replica
                && !batch.items.is_empty()
            {
                // Fence the lease writes against transfers without adding a
                // lock mutation to the transactions that only scan empty queues.
                let claim = txn
                    .get_for_update(claim_key(lane, partition))
                    .await
                    .map_err(txn_read_error)?;
                if !current_partition_owner(claim.as_deref(), replica, unix_ms())? {
                    return Err(ControlError::PartitionClaimLost);
                }
            }
            for (key, row) in dirty {
                let bytes =
                    serde_json::to_vec(&row).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key, &bytes).await?;
            }
            Ok((batch, next_cursor))
        });
        let (batch, next_cursor) = match result {
            Err(ControlError::PartitionClaimLost) => return Ok(FrontierPull::default()),
            other => other?,
        };
        if let Some(cursor) = &mut cursor {
            **cursor = next_cursor;
        }
        Ok(batch)
    }
}

fn merge_pull(batch: &mut FrontierPull, pulled: FrontierPull) {
    batch.items.extend(pulled.items);
    batch.retry_at_ms = batch
        .retry_at_ms
        .into_iter()
        .chain(pulled.retry_at_ms)
        .min();
}

async fn host_allowed(
    txn: &mut Transaction,
    budgets: &mut HashMap<String, Option<RateRow>>,
    dirty: &mut HashMap<String, RateRow>,
    host: &str,
    now: u64,
    rps_milli: i64,
    retry_at_ms: &mut Option<u64>,
) -> Result<bool, ControlError> {
    let key = rate_key(host);
    let current = if let Some(row) = budgets.get(&key) {
        row.clone()
    } else {
        let loaded = match txn_get(txn, &key).await? {
            Some(bytes) => serde_json::from_slice(&bytes).ok(),
            None => None,
        };
        budgets.insert(key.clone(), loaded.clone());
        loaded
    };
    match take_token(current.clone(), now, rps_milli) {
        Some(next) => {
            budgets.insert(key.clone(), Some(next.clone()));
            dirty.insert(key, next);
            Ok(true)
        }
        None => {
            if let Some(row) = current {
                let needed = TOKEN_MILLI.saturating_sub(row.tokens_milli).max(0) as u64;
                let refill_ms = needed
                    .saturating_mul(1_000)
                    .div_ceil(rps_milli.max(1) as u64);
                let retry = row.updated_ms.saturating_add(refill_ms).max(now);
                *retry_at_ms = Some(retry_at_ms.map_or(retry, |current| current.min(retry)));
            }
            Ok(false)
        }
    }
}

#[async_trait]
impl UsageLedger for TikvStore {
    async fn add(
        &self,
        tenant: &str,
        pages: i64,
        browser_pages: i64,
        artifact_bytes: i64,
        llm_calls: i64,
    ) -> Result<(), ControlError> {
        let tenant = tenant.to_string();
        state_txn!(self, txn, {
            add_usage(
                &mut txn,
                &tenant,
                None,
                DailyUsage {
                    pages,
                    browser_pages,
                    artifact_bytes,
                    llm_calls,
                },
            )
            .await
        })
    }

    async fn delete_tenant(&self, tenant: &str) -> Result<(), ControlError> {
        let prefix = format!("c4/u/{:016x}/", xxh3_64(tenant.as_bytes()));
        self.delete_prefix_batched(&prefix).await
    }
}

async fn add_usage(
    txn: &mut Transaction,
    tenant: &str,
    crawl_id: Option<&str>,
    delta: DailyUsage,
) -> Result<(), ControlError> {
    let daily_key = usage_key(tenant, &today());
    let key = match crawl_id {
        Some(crawl_id) => usage_shard_key(&daily_key, xxh3_64(crawl_id.as_bytes()) % USAGE_SHARDS),
        None => daily_key,
    };
    let mut row = txn_get(txn, &key)
        .await?
        .map_or_else(|| Ok(DailyUsage::default()), |bytes| decode_usage(&bytes))?;
    row.accumulate(delta);
    let bytes = serde_json::to_vec(&row).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &key, &bytes).await
}

async fn write_event(
    txn: &mut Transaction,
    crawl_id: &str,
    event: &serde_json::Value,
) -> Result<(), ControlError> {
    let seq = bump_seq(txn, &event_seq_key(crawl_id), |row| row.event_seq).await?;
    txn_put(txn, &event_key(crawl_id, seq), event.to_string().as_bytes()).await
}

fn header_of(row: CrawlRow) -> CrawlHeader {
    CrawlHeader {
        id: row.id,
        tenant: row.tenant,
        status: row.status,
        idempotency_key: row.idempotency_key,
        webhook_url: row.webhook_url,
        payload_json: row.payload_json,
        created_at: row.created_at,
        webhook_result: row.webhook_result,
    }
}

fn summary_of(row: &CrawlRow, counters: &CrawlCounters) -> CrawlSummary {
    CrawlSummary {
        id: row.id.clone(),
        status: row.status.clone(),
        created_at: row.created_at,
        remaining: counters.remaining,
        enqueued: counters.enqueued,
        page_limit: counters.page_limit,
        webhook_url: row.webhook_url.clone(),
        webhook_result: row.webhook_result.clone(),
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

async fn put_new_lease(
    txn: &mut Transaction,
    item: &FrontierItem,
    now: u64,
) -> Result<(), ControlError> {
    let lease = Lease {
        item: item.clone(),
        at_ms: now,
    };
    let bytes = serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
    let key = lease_key(item.shard, &item.id);
    txn_put(txn, &key, &bytes).await?;
    let ack = AckRef {
        shard: item.shard,
        crawl_id: item.crawl_id.clone(),
    };
    let ack_key = ack_key(&item.id);
    let bytes = serde_json::to_vec(&ack).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &ack_key, &bytes).await?;
    put_frontier_ref(
        txn,
        &item.crawl_id,
        &item.id,
        &FrontierRef {
            key,
            ack: Some(ack_key),
        },
    )
    .await
}

async fn put_started_event(
    txn: &mut Transaction,
    crawl_id: &str,
    count: usize,
    page_limit: i64,
) -> Result<(), ControlError> {
    let event = serde_json::json!({"kind": "started", "pages": count, "page_limit": page_limit});
    put_seq(txn, &event_seq_key(crawl_id), 1).await?;
    txn_put(txn, &event_key(crawl_id, 1), event.to_string().as_bytes()).await
}

async fn insert_crawl(
    txn: &mut Transaction,
    header: &CrawlHeader,
    page_limit: i64,
) -> Result<CrawlRow, ControlError> {
    txn_put(
        txn,
        &tenant_index_key(&header.tenant, &header.id),
        header.id.as_bytes(),
    )
    .await?;
    let row = CrawlRow {
        id: header.id.clone(),
        tenant: header.tenant.clone(),
        status: header.status.clone(),
        idempotency_key: header.idempotency_key.clone(),
        webhook_url: header.webhook_url.clone(),
        payload_json: header.payload_json.clone(),
        remaining: 0,
        enqueued: 0,
        page_limit: 0,
        page_seq: 0,
        event_seq: 0,
        created_at: now_secs(),
        webhook_result: None,
    };
    put_row(txn, &row).await?;
    put_counters(
        txn,
        &header.id,
        &CrawlCounters {
            page_limit,
            ..CrawlCounters::default()
        },
    )
    .await?;
    put_seq(txn, &page_seq_key(&header.id), 0).await?;
    put_seq(txn, &event_seq_key(&header.id), 0).await?;
    Ok(row)
}

fn validate_candidates(crawl_id: &str, items: &[FrontierItem]) -> Result<(), ControlError> {
    if items.len() > ENQUEUE_BATCH
        || items.iter().any(|item| {
            item.crawl_id != crawl_id
                || item.id.is_empty()
                || !matches!(item.lane.as_str(), "http" | "browser")
        })
    {
        return Err(ControlError::msg("invalid frontier candidates"));
    }
    Ok(())
}

async fn enqueue_candidates(
    txn: &mut Transaction,
    row: &CrawlRow,
    items: &[FrontierItem],
) -> Result<usize, ControlError> {
    let mut counters = load_counters(txn, &row.id, row).await?;
    let room = counters.page_limit.saturating_sub(counters.enqueued).max(0) as usize;
    if room == 0 {
        return Ok(0);
    }
    let policy: DiscoveryDeduplication =
        serde_json::from_str(&row.payload_json).unwrap_or_default();
    let mut aliases = None;
    if !policy.batch && (policy.deduplicate_similar || policy.ignore_query) {
        let mut keys = HashSet::new();
        if counters.enqueued > 0 {
            // Reuse the exact-URL index, including rows written by older workers.
            // Admission bounds each regional crawl to 100 pages.
            let prefix = format!("c4/s/{}/", row.id);
            let pairs = txn
                .scan(prefix.clone()..prefix_end(&prefix), MAX_ADMITTED_PAGES + 1)
                .await
                .map_err(txn_read_error)?;
            for (index, pair) in pairs.enumerate() {
                if index == MAX_ADMITTED_PAGES as usize {
                    return Err(ControlError::msg("crawl seen index exceeds page limit"));
                }
                let url = std::str::from_utf8(&pair.1)
                    .map_err(|_| ControlError::msg("invalid seen URL in crawl index"))?;
                keys.insert(policy.key(url));
            }
        }
        aliases = Some(keys);
    }
    let mut added = 0;
    for item in items {
        if added == room {
            break;
        }
        if aliases
            .as_mut()
            .is_some_and(|keys| !keys.insert(policy.key(&item.url)))
        {
            continue;
        }
        let seen = seen_key(&row.id, &item.url);
        if txn_get(txn, &seen).await?.is_some() {
            continue;
        }
        txn_put(txn, &seen, item.url.as_bytes()).await?;
        put_queued_item(txn, item).await?;
        added += 1;
    }
    if added != 0 {
        counters.enqueued += added as i64;
        counters.remaining += added as i64;
        put_counters(txn, &row.id, &counters).await?;
    }
    Ok(added)
}

#[derive(Deserialize)]
struct QueuedItem {
    #[serde(flatten)]
    item: FrontierItem,
    #[serde(default)]
    enqueued_at_ms: Option<u64>,
}

fn decode_queued(bytes: &[u8]) -> Result<(FrontierItem, Option<u64>), ControlError> {
    let queued: QueuedItem =
        serde_json::from_slice(bytes).map_err(|err| ControlError::msg(err.to_string()))?;
    Ok((queued.item, queued.enqueued_at_ms))
}

fn pending_age_prefix(lane: &str) -> String {
    format!("c4/pending-age/{lane}/")
}

fn pending_age_key(item: &FrontierItem, enqueued_at_ms: u64) -> String {
    format!(
        "{}{enqueued_at_ms:020}/{:010}/{}",
        pending_age_prefix(item_lane(item)),
        item.shard,
        item.id,
    )
}

async fn remove_pending_age(
    txn: &mut Transaction,
    item: &FrontierItem,
    enqueued_at_ms: Option<u64>,
) -> Result<(), ControlError> {
    if let Some(enqueued_at_ms) = enqueued_at_ms {
        txn.delete(pending_age_key(item, enqueued_at_ms))
            .await
            .map_err(txn_error)?;
    }
    Ok(())
}

async fn put_queued_item(txn: &mut Transaction, item: &FrontierItem) -> Result<(), ControlError> {
    #[derive(Serialize)]
    struct TimestampedItem<'a> {
        #[serde(flatten)]
        item: &'a FrontierItem,
        enqueued_at_ms: u64,
    }

    let key = queue_key(item);
    let enqueued_at_ms = match txn_get(txn, &key).await? {
        Some(bytes) => decode_queued(&bytes)?.1.unwrap_or_else(unix_ms),
        None => unix_ms(),
    };
    let bytes = serde_json::to_vec(&TimestampedItem {
        item,
        enqueued_at_ms,
    })
    .map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &key, &bytes).await?;
    txn_put(txn, &pending_age_key(item, enqueued_at_ms), key.as_bytes()).await?;
    let hint = match item_lane(item) {
        "http" => Some(HTTP_QUEUE_HINT_PREFIX),
        "browser" => Some(BROWSER_QUEUE_HINT_PREFIX),
        _ => None,
    };
    if let Some(prefix) = hint {
        let hint_key = format!("{prefix}{:010}", item.shard);
        let now = unix_ms();
        let fresh_http_hint = prefix == HTTP_QUEUE_HINT_PREFIX
            && txn_get(txn, &hint_key)
                .await?
                .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
                .is_some_and(|bytes| {
                    now.saturating_sub(u64::from_be_bytes(bytes)) < HTTP_QUEUE_HINT_REFRESH_MS
                });
        // Coalesce writes to a busy partition's shared hint key.
        if !fresh_http_hint {
            txn_put(txn, &hint_key, &now.to_be_bytes()).await?;
        }
    }
    put_frontier_ref(
        txn,
        &item.crawl_id,
        &item.id,
        &FrontierRef { key, ack: None },
    )
    .await
}

async fn get_row(txn: &mut Transaction, id: &str) -> Result<Option<CrawlRow>, ControlError> {
    let Some(bytes) = txn_get(txn, &format!("c4/c/{id}")).await? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|err| ControlError::msg(err.to_string()))
}

/// Join the crawl header to the same conflict set as result and event writes.
async fn lock_crawl(txn: &mut Transaction, id: &str) -> Result<Option<CrawlRow>, ControlError> {
    txn.get_for_update(format!("c4/c/{id}"))
        .await
        .map_err(txn_read_error)?
        .map(|bytes| {
            serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))
        })
        .transpose()
}

/// tikv-client can surface a missing primary without retrying its status check
/// after the lock expires. Use TiKV's targeted cleanup to establish the outcome
/// of that old transaction, then let the next delivery attempt fence again.
async fn recover_stopped_header_lock(
    client: &TransactionClient,
    item: &FrontierItem,
) -> Result<bool, ControlError> {
    let now = client.current_timestamp().await.map_err(txn_error)?;
    let cutoff = Timestamp {
        physical: now.physical.saturating_sub(STOPPED_LOCK_MIN_AGE_MS).max(0),
        ..Default::default()
    };
    let header = format!("c4/c/{}", item.crawl_id);
    // [key, key+NUL) covers just the header.
    let range = Key::from(header.clone())..Key::from(format!("{header}\0"));
    let locks = client
        .scan_locks(&cutoff, range.clone(), 1)
        .await
        .map_err(txn_error)?;
    let Some(lock) = locks.first() else {
        return Ok(false);
    };
    let primary = lease_key(item.shard, &item.id);
    if !recoverable_header_lock(lock, &header, &primary, &now) {
        return Ok(false);
    }
    let options = ResolveLocksOptions {
        batch_size: 1,
        ..Default::default()
    };
    client
        .cleanup_locks(range, &Timestamp::from_version(lock.lock_version), options)
        .await
        .map(|result| result.resolved_locks > 0)
        .map_err(txn_error)
}

fn recoverable_header_lock(
    lock: &tikv_client::ProtoLockInfo,
    header: &str,
    primary: &str,
    now: &Timestamp,
) -> bool {
    // 2 is TiKV's optimistic Lock mutation, used for fenced reads.
    const LOCK_MUTATION: i32 = 2;
    let written = Timestamp::from_version(lock.lock_version);
    lock.lock_type == LOCK_MUTATION
        && !lock.use_async_commit
        && !lock.is_txn_file
        && lock.key == header.as_bytes()
        && lock.primary_lock == primary.as_bytes()
        && now.physical.saturating_sub(written.physical)
            > i64::try_from(lock.lock_ttl)
                .unwrap_or(i64::MAX)
                .saturating_add(STOPPED_LOCK_MIN_AGE_MS)
}

async fn lock_crawl_for_result_write(
    txn: &mut Transaction,
    id: &str,
) -> Result<CrawlRow, ControlError> {
    let bytes = txn
        .get_for_update(format!("c4/c/{id}"))
        .await
        .map_err(txn_error)?;
    decode_crawl_row_for_result(bytes)
}

fn decode_crawl_row_for_result(bytes: Option<Vec<u8>>) -> Result<CrawlRow, ControlError> {
    let bytes = bytes.ok_or_else(|| ControlError::msg("missing crawl"))?;
    let row: CrawlRow =
        serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()))?;
    if row.status == "purging" {
        return Err(ControlError::msg("crawl is being purged"));
    }
    Ok(row)
}

/// Join cancellation to the same conflict set as v3 authorization/completion.
async fn ensure_credit_running(txn: &mut Transaction, id: &str) -> Result<(), ControlError> {
    let row = get_row(txn, id)
        .await?
        .ok_or_else(|| ControlError::msg("missing billing crawl"))?;
    if billing_budget(&row.payload_json)?.is_some_and(|b| b.credit_contract.is_some()) {
        require_running_credit_crawl(txn, id).await?;
    }
    Ok(())
}

async fn require_running_credit_crawl(txn: &mut Transaction, id: &str) -> Result<(), ControlError> {
    let bytes = txn
        .get_for_update(format!("c4/c/{id}"))
        .await
        .map_err(txn_error)?
        .ok_or_else(|| ControlError::msg("missing billing crawl"))?;
    let row: CrawlRow =
        serde_json::from_slice(&bytes).map_err(|_| ControlError::msg("invalid billing crawl"))?;
    if row.status != "running" {
        return Err(ControlError::msg("credit execution is terminal"));
    }
    Ok(())
}

async fn put_row(txn: &mut Transaction, row: &CrawlRow) -> Result<(), ControlError> {
    // Persist meta only; counters live under `c4/n`.
    let meta = CrawlRow {
        remaining: 0,
        enqueued: 0,
        page_limit: 0,
        page_seq: 0,
        event_seq: 0,
        ..row.clone()
    };
    let bytes = serde_json::to_vec(&meta).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &format!("c4/c/{}", row.id), &bytes).await
}

async fn load_counters(
    txn: &mut Transaction,
    id: &str,
    row: &CrawlRow,
) -> Result<CrawlCounters, ControlError> {
    if let Some(bytes) = txn_get(txn, &counter_key(id)).await? {
        return serde_json::from_slice(&bytes).map_err(|err| ControlError::msg(err.to_string()));
    }
    Ok(CrawlCounters {
        remaining: row.remaining,
        enqueued: row.enqueued,
        page_limit: row.page_limit,
    })
}

async fn put_counters(
    txn: &mut Transaction,
    id: &str,
    counters: &CrawlCounters,
) -> Result<(), ControlError> {
    let bytes = serde_json::to_vec(counters).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &counter_key(id), &bytes).await
}

async fn put_seq(txn: &mut Transaction, key: &str, seq: i64) -> Result<(), ControlError> {
    let bytes = serde_json::to_vec(&seq).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, key, &bytes).await
}

async fn bump_seq(
    txn: &mut Transaction,
    key: &str,
    legacy: impl FnOnce(&CrawlRow) -> i64,
) -> Result<i64, ControlError> {
    let current = if let Some(bytes) = txn_get(txn, key).await? {
        serde_json::from_slice::<i64>(&bytes).unwrap_or(0)
    } else {
        // Fall back once for rows written before the split.
        let id = key.rsplit('/').next().unwrap_or_default().to_string();
        get_row(txn, &id)
            .await?
            .map(|row| legacy(&row))
            .unwrap_or(0)
    };
    let seq = current + 1;
    put_seq(txn, key, seq).await?;
    Ok(seq)
}

async fn put_frontier_ref(
    txn: &mut Transaction,
    crawl_id: &str,
    item_id: &str,
    refer: &FrontierRef,
) -> Result<(), ControlError> {
    let bytes = serde_json::to_vec(refer).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &frontier_index_key(crawl_id, item_id), &bytes).await
}

fn parse_ack(bytes: &[u8]) -> (u32, String) {
    if let Ok(ack) = serde_json::from_slice::<AckRef>(bytes) {
        return (ack.shard, ack.crawl_id);
    }
    let shard = String::from_utf8_lossy(bytes).parse().unwrap_or(0);
    (shard, String::new())
}

async fn advance_lane_wake(txn: &mut Transaction, lane: &str) -> Result<(), ControlError> {
    let key = wake_key(lane);
    let previous = txn_get(txn, &key)
        .await?
        .and_then(|bytes| serde_json::from_slice::<u64>(&bytes).ok())
        .unwrap_or_default();
    let epoch = next_wake_epoch(previous);
    txn_put(txn, &key, epoch.to_string().as_bytes()).await
}

async fn scan_lane_presence(
    txn: &mut Transaction,
    lane: &str,
    replica: &str,
    now: u64,
) -> Result<Option<usize>, ControlError> {
    // Read one extra row to distinguish an exact fit from a truncated scan.
    let rows = scan_prefix(txn, &live_prefix(lane), LIVE_SCAN_LIMIT + 1).await?;
    let complete = rows.len() <= LIVE_SCAN_LIMIT as usize;
    let own_key = live_key(lane, replica);
    let mut others = 0;
    for row in rows {
        let Ok(at_ms) = serde_json::from_slice::<u64>(row.value()) else {
            continue;
        };
        if now.saturating_sub(at_ms) >= CLAIM_MS {
            // The optimistic delete conflicts with a concurrent heartbeat on
            // this key. The claim is retried from a fresh snapshot in that case.
            txn.delete(row.key().clone()).await.map_err(txn_error)?;
        } else if key_text(row.key()) != own_key {
            others += 1;
        }
    }
    Ok(complete.then_some(others))
}

pub(in crate::tikv) async fn txn_get(
    txn: &mut Transaction,
    key: &str,
) -> Result<Option<Vec<u8>>, ControlError> {
    txn.get(key.to_string()).await.map_err(txn_read_error)
}

pub(in crate::tikv) async fn txn_put(
    txn: &mut Transaction,
    key: &str,
    value: &[u8],
) -> Result<(), ControlError> {
    txn.put(key.to_string(), value.to_vec())
        .await
        .map_err(txn_error)
}

async fn scan_prefix(
    txn: &mut Transaction,
    prefix: &str,
    limit: u32,
) -> Result<Vec<tikv_client::KvPair>, ControlError> {
    let end = prefix_end(prefix);
    let pairs = txn
        .scan(Key::from(prefix.to_string())..Key::from(end), limit.max(1))
        .await
        .map_err(txn_read_error)?;
    Ok(pairs.collect())
}

/// Every pair under `prefix`, read in windows. For small indexes only; bulk data is deleted in batches.
async fn scan_all(
    txn: &mut Transaction,
    prefix: &str,
) -> Result<Vec<tikv_client::KvPair>, ControlError> {
    const WINDOW: u32 = 1024;
    let end = prefix_end(prefix);
    let mut start = prefix.to_string();
    let mut all = Vec::new();
    loop {
        let pairs = txn
            .scan(Key::from(start.clone())..Key::from(end.clone()), WINDOW)
            .await
            .map_err(txn_read_error)?
            .collect::<Vec<_>>();
        let count = pairs.len() as u32;
        let last = pairs.last().map(|pair| key_text(pair.key()));
        all.extend(pairs);
        match last {
            Some(last) if count >= WINDOW => {
                let mut next = last.into_bytes();
                next.push(0);
                start = String::from_utf8(next).unwrap_or_else(|_| format!("{prefix}~"));
            }
            _ => return Ok(all),
        }
    }
}

fn usage_key(tenant: &str, day: &str) -> String {
    format!("c4/u/{:016x}/{day}", xxh3_64(tenant.as_bytes()))
}

const USAGE_SHARDS: u64 = 64;

fn usage_shard_key(daily_key: &str, shard: u64) -> String {
    format!("{daily_key}/s{shard:02x}")
}

fn decode_usage(bytes: &[u8]) -> Result<DailyUsage, ControlError> {
    serde_json::from_slice(bytes).map_err(|err| ControlError::msg(err.to_string()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct DailyUsage {
    pub pages: i64,
    pub browser_pages: i64,
    pub artifact_bytes: i64,
    pub llm_calls: i64,
}

impl DailyUsage {
    fn accumulate(&mut self, delta: Self) {
        self.pages = self.pages.saturating_add(delta.pages);
        self.browser_pages = self.browser_pages.saturating_add(delta.browser_pages);
        self.artifact_bytes = self.artifact_bytes.saturating_add(delta.artifact_bytes);
        self.llm_calls = self.llm_calls.saturating_add(delta.llm_calls);
    }
}

impl TikvStore {
    /// Read both daily usage layouts from a single regional TiKV snapshot.
    pub async fn daily_usage(&self, tenant: &str, day: &str) -> Result<DailyUsage, ControlError> {
        if day.len() != 10
            || !day.bytes().enumerate().all(|(index, byte)| match index {
                4 | 7 => byte == b'-',
                _ => byte.is_ascii_digit(),
            })
        {
            return Err(ControlError::msg("usage day must use YYYY-MM-DD"));
        }
        let key = usage_key(tenant, day);
        state_txn!(self, txn, false, {
            let mut total = txn_get(&mut txn, &key)
                .await?
                .map_or_else(|| Ok(DailyUsage::default()), |bytes| decode_usage(&bytes))?;
            let shards = txn
                .batch_get((0..USAGE_SHARDS).map(|shard| usage_shard_key(&key, shard)))
                .await
                .map_err(txn_read_error)?;
            for pair in shards {
                total.accumulate(decode_usage(pair.value())?);
            }
            Ok(total)
        })
    }
}

pub(in crate::tikv) fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.pop() {
        if last < 0xff {
            bytes.push(last + 1);
            break;
        }
    }
    String::from_utf8(bytes).unwrap_or_else(|_| format!("{prefix}~"))
}

pub(in crate::tikv) fn key_text(key: &Key) -> String {
    let bytes: &[u8] = key.into();
    String::from_utf8_lossy(bytes).into_owned()
}

fn seq_of(key: &Key) -> i64 {
    key_text(key)
        .rsplit('/')
        .next()
        .and_then(|seq| seq.parse().ok())
        .unwrap_or(0)
}

fn idem_key(tenant: &str, key: &str) -> String {
    format!(
        "c4/i/{:016x}",
        xxh3_64(format!("{tenant}\n{key}").as_bytes())
    )
}

fn tenant_index_key(tenant: &str, id: &str) -> String {
    format!("c4/t/{:016x}/{id}", xxh3_64(tenant.as_bytes()))
}

/// Removes up to `limit` frontier entries of one crawl. Returns how many index rows it saw.
async fn delete_frontier_index(
    txn: &mut Transaction,
    crawl_id: &str,
    limit: u32,
) -> Result<u32, ControlError> {
    let pairs = scan_prefix(txn, &frontier_index_prefix(crawl_id), limit).await?;
    let seen = pairs.len() as u32;
    for pair in pairs {
        if let Ok(refer) = serde_json::from_slice::<FrontierRef>(pair.value()) {
            if refer.key.starts_with(QUEUE_KEYS)
                && let Some(bytes) = txn_get(txn, &refer.key).await?
                && let Ok((item, enqueued)) = decode_queued(&bytes)
            {
                remove_pending_age(txn, &item, enqueued).await?;
            }
            txn.delete(refer.key)
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            if let Some(ack) = refer.ack {
                txn.delete(ack)
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
            }
        }
        txn.delete(key_text(pair.key()))
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
    }
    Ok(seen)
}

/// Crawls written before the per-crawl index have no `c4/x` rows; find their items by value.
async fn delete_frontier_legacy(txn: &mut Transaction, crawl_id: &str) -> Result<(), ControlError> {
    for prefix in [QUEUE_KEYS, LEASE_KEYS] {
        let end = prefix_end(prefix);
        let mut start = prefix.to_string();
        loop {
            let pairs = txn
                .scan(Key::from(start.clone())..Key::from(end.clone()), 128)
                .await
                .map_err(txn_read_error)?
                .collect::<Vec<_>>();
            if pairs.is_empty() {
                break;
            }
            let mut last = String::new();
            for pair in &pairs {
                last = key_text(pair.key());
                if frontier_belongs(pair.value(), crawl_id) {
                    txn.delete(last.clone())
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                }
            }
            if pairs.len() < 128 {
                break;
            }
            let mut next = last.into_bytes();
            next.push(0);
            start = String::from_utf8(next).unwrap_or_else(|_| format!("{prefix}~"));
        }
    }
    Ok(())
}

impl TikvStore {
    /// Deletes every key under `prefix`, [`DELETE_BATCH`] per transaction.
    async fn delete_prefix_batched(&self, prefix: &str) -> Result<(), ControlError> {
        loop {
            let removed = state_txn!(self, txn, {
                let pairs = scan_prefix(&mut txn, prefix, DELETE_BATCH).await?;
                let count = pairs.len() as u32;
                for pair in pairs {
                    let key = key_text(pair.key());
                    if key.starts_with("c4/p/")
                        && let Ok(body) = serde_json::from_slice(pair.value())
                        && let Some(expiry) = extracted_expiry(&body)
                    {
                        txn.delete(projection_expiry_key(expiry, &key))
                            .await
                            .map_err(txn_error)?;
                    }
                    if let Some((crawl_id, _)) = key
                        .strip_prefix("c4/e/")
                        .and_then(|event_path| event_path.rsplit_once('/'))
                        && let Ok(body) = serde_json::from_slice::<serde_json::Value>(pair.value())
                        && let Some(expiry) = body["expires_at"].as_u64()
                    {
                        let marker = audit_event_expiry_key(expiry, crawl_id, seq_of(pair.key()));
                        txn.delete(marker).await.map_err(txn_error)?;
                    }
                    txn.delete(key)
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                }
                Ok(count)
            })?;
            if removed < DELETE_BATCH {
                return Ok(());
            }
        }
    }

    async fn delete_frontier_batched(&self, crawl_id: &str) -> Result<(), ControlError> {
        let mut indexed = false;
        loop {
            let seen = state_txn!(self, txn, {
                delete_frontier_index(&mut txn, crawl_id, DELETE_BATCH).await
            })?;
            indexed |= seen > 0;
            if seen < DELETE_BATCH {
                break;
            }
        }
        if !indexed {
            state_txn!(self, txn, {
                delete_frontier_legacy(&mut txn, crawl_id).await
            })?;
        }
        Ok(())
    }
}

fn frontier_belongs(value: &[u8], crawl_id: &str) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(value) else {
        return false;
    };
    value.get("crawl_id").and_then(|item| item.as_str()) == Some(crawl_id)
        || value
            .get("item")
            .and_then(|item| item.get("crawl_id"))
            .and_then(|item| item.as_str())
            == Some(crawl_id)
}

fn page_key(crawl_id: &str, seq: i64) -> String {
    format!("c4/p/{crawl_id}/{seq:020}")
}

fn event_key(crawl_id: &str, seq: i64) -> String {
    format!("c4/e/{crawl_id}/{seq:020}")
}

fn next_sequence(after: i64) -> Option<i64> {
    after.checked_add(1).map(|seq| seq.max(1))
}

fn audit_event_expiry_key(expires_at: u64, crawl_id: &str, seq: i64) -> String {
    format!(
        "c4/audit/event-expiry/{:012}/{crawl_id}/{seq:020}",
        expires_at / 60
    )
}

fn seen_key(crawl_id: &str, url: &str) -> String {
    format!("c4/s/{crawl_id}/{:016x}", xxh3_64(url.as_bytes()))
}

fn done_key(crawl_id: &str, item_id: &str) -> String {
    format!("c4/d/{crawl_id}/{item_id}")
}

fn counter_key(id: &str) -> String {
    format!("c4/n/{id}")
}

fn page_seq_key(id: &str) -> String {
    format!("c4/seq/p/{id}")
}

fn event_seq_key(id: &str) -> String {
    format!("c4/seq/e/{id}")
}

fn ready_item(mut item: FrontierItem) -> FrontierItem {
    if item.id.is_empty() {
        item.id = uuid::Uuid::new_v4().to_string();
    }
    if item.lane.is_empty() {
        item.lane = "http".to_string();
    }
    item
}

fn page_item_key(crawl_id: &str, item_id: &str) -> String {
    format!("c4/pi/{crawl_id}/{item_id}")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartitionClaim {
    replica: String,
    at_ms: u64,
}

fn current_partition_owner(
    bytes: Option<&[u8]>,
    replica: &str,
    now: u64,
) -> Result<bool, ControlError> {
    let Some(bytes) = bytes else {
        return Ok(false);
    };
    let claim: PartitionClaim =
        serde_json::from_slice(bytes).map_err(|error| ControlError::msg(error.to_string()))?;
    Ok(claim.replica == replica && now.saturating_sub(claim.at_ms) < CLAIM_MS)
}

fn conflicted(err: &tikv_client::Error) -> bool {
    use tikv_client::Error;
    match err {
        Error::ResolveLockError(_) => true,
        Error::KeyError(key) => {
            key.abort.is_empty()
                && (key.locked.is_some() || key.conflict.is_some() || !key.retryable.is_empty())
        }
        Error::ExtractedErrors(errors) | Error::MultipleKeyErrors(errors) => {
            !errors.is_empty() && errors.iter().all(conflicted)
        }
        _ => false,
    }
}

pub(in crate::tikv) fn txn_error(error: tikv_client::Error) -> ControlError {
    if matches!(error, tikv_client::Error::UndeterminedError(_)) {
        ControlError::TiKvCommitUnknown
    } else if conflicted(&error) {
        ControlError::TiKvRetryableConflict
    } else {
        ControlError::TiKvFailure(tikv_error_category(&error))
    }
}

fn txn_commit_error(error: tikv_client::Error) -> ControlError {
    match error {
        tikv_client::Error::Grpc(_) | tikv_client::Error::GrpcAPI(_) => {
            ControlError::TiKvCommitUnknown
        }
        error => txn_error(error),
    }
}

fn tikv_error_category(error: &tikv_client::Error) -> &'static str {
    use tikv_client::Error;
    match error {
        Error::KeyError(key) if key.commit_ts_expired.is_some() => "tikv_commit_ts_expired",
        Error::KeyError(key) if key.commit_ts_too_large.is_some() => "tikv_commit_ts_too_large",
        Error::KeyError(key) if key.primary_mismatch.is_some() => "tikv_primary_mismatch",
        Error::KeyError(key) if key.assertion_failed.is_some() => "tikv_assertion_failed",
        Error::KeyError(key) if key.txn_not_found.is_some() => "tikv_txn_not_found",
        Error::KeyError(key) if !key.abort.is_empty() => "tikv_key_abort",
        Error::KeyError(_) => "tikv_key_error",
        Error::ExtractedErrors(errors) | Error::MultipleKeyErrors(errors) => {
            let mut categories = errors.iter().map(tikv_error_category);
            match categories.next() {
                Some(category) if categories.all(|other| other == category) => category,
                _ => "tikv_grouped_errors",
            }
        }
        Error::TxnNotFound(_) => "tikv_txn_not_found",
        Error::RegionError(_)
        | Error::RegionForKeyNotFound { .. }
        | Error::RegionForRangeNotFound { .. }
        | Error::RegionNotFoundInResponse { .. }
        | Error::LeaderNotFound { .. } => "tikv_region_error",
        Error::Grpc(_) | Error::GrpcAPI(_) => "tikv_transport_error",
        Error::KvError { .. } => "tikv_server_error",
        Error::StringError(message) if message.starts_with("2PC min_commit_ts is too large") => {
            "tikv_min_commit_ts_too_large"
        }
        Error::StringError(message) if message.contains("but the key is not the primary key") => {
            "tikv_primary_mismatch"
        }
        Error::InternalError { .. } | Error::StringError(_) => "tikv_client_error",
        _ => "tikv_operation_error",
    }
}

fn txn_read_error(error: tikv_client::Error) -> ControlError {
    fn retryable(error: &tikv_client::Error) -> bool {
        use tikv_client::Error;
        match error {
            Error::TxnNotFound(_) => true,
            Error::KeyError(key) if key.abort.is_empty() && key.txn_not_found.is_some() => true,
            Error::ExtractedErrors(errors) | Error::MultipleKeyErrors(errors) => {
                !errors.is_empty() && errors.iter().all(retryable)
            }
            _ => conflicted(error),
        }
    }
    if retryable(&error) {
        ControlError::TiKvRetryableConflict
    } else {
        txn_error(error)
    }
}

fn logical_page_id(item: &FrontierItem) -> String {
    if item.logical_page_id.is_empty() {
        item.id.clone()
    } else {
        item.logical_page_id.clone()
    }
}
fn billing_page_key(crawl: &str, page: &str) -> String {
    format!("c4/billing/page/{crawl}/{page}")
}
fn billing_budget(
    payload: &str,
) -> Result<Option<crawl4rs_core::publisher_billing::BillingBudget>, ControlError> {
    let value: serde_json::Value = serde_json::from_str(payload)
        .map_err(|_| ControlError::msg("invalid crawl billing payload"))?;
    value
        .pointer("/config/billing")
        .filter(|v| !v.is_null())
        .map(|v| {
            let budget: crawl4rs_core::publisher_billing::BillingBudget =
                serde_json::from_value(v.clone())
                    .map_err(|_| ControlError::msg("invalid billing budget"))?;
            budget
                .validate()
                .map_err(|e| ControlError::msg(e.to_string()))?;
            Ok(budget)
        })
        .transpose()
}

fn billing_authorized_key(crawl: &str, page: &str, origin: &str) -> String {
    // Origin is canonical HTTPS without a path; bounded by the price validator.
    format!("c4/billing/authorized/{crawl}/{page}/{origin}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temporary_frontier_override_matches_one_host_until_expiry() {
        let override_ = BenchmarkRateOverride {
            host: "httpbin.org".to_owned(),
            until_ms: 1_000,
        };
        assert!(override_.matches("httpbin.org", 999));
        assert!(!override_.matches("other.example", 999));
        assert!(!override_.matches("httpbin.org", 1_000));
    }

    #[compio::test]
    #[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn oldest_pending_age_tracks_lane_and_survives_legacy_dequeue() -> Result<(), ControlError>
    {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
        assert!(pd.starts_with("127.0.0.1:"));
        let store = TikvStore::connect(&pd).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let mut old = queued(&format!("{id}.example"), &id);
        old.crawl_id.clone_from(&id);
        let mut browser = old.clone();
        browser.id = uuid::Uuid::new_v4().to_string();
        browser.lane = "browser".into();
        let old_time = unix_ms() - 10_000;
        let old_key = queue_key(&old);
        let index = pending_age_key(&old, old_time);

        // Simulate an already persisted queue row and a later duplicate enqueue.
        let mut row = serde_json::to_value(&old).unwrap();
        row["enqueued_at_ms"] = serde_json::json!(old_time);
        let bytes = serde_json::to_vec(&row).unwrap();
        state_txn!(&store, txn, { txn_put(&mut txn, &old_key, &bytes).await }).unwrap();
        store.enqueue(old.clone()).await.unwrap();
        store.enqueue(browser.clone()).await.unwrap();
        assert!(store.oldest_pending_age_ms("http").await.unwrap().unwrap() >= 10_000);
        assert!(
            store
                .oldest_pending_age_ms("browser")
                .await
                .unwrap()
                .unwrap()
                < 10_000
        );

        let pulled = store.pull(&[old.shard], "http", 1).await.unwrap();
        assert_eq!(pulled[0].id, old.id);
        assert_eq!(store.oldest_pending_age_ms("http").await.unwrap(), Some(0));
        store.ack_item(&pulled[0]).await.unwrap();

        // Old code can leave a stale index while removing the queued delivery.
        state_txn!(&store, txn, {
            txn_put(&mut txn, &index, old_key.as_bytes()).await
        })
        .unwrap();
        assert_eq!(store.oldest_pending_age_ms("http").await.unwrap(), Some(0));
        assert!(
            state_txn!(&store, txn, { txn_get(&mut txn, &index).await })
                .unwrap()
                .is_none()
        );

        // Legacy rows carry the original flat FrontierItem shape.
        let bytes = serde_json::to_vec(&old).unwrap();
        assert_eq!(decode_queued(&bytes).unwrap(), (old, None));
        state_txn!(&store, txn, {
            delete_frontier_index(&mut txn, &browser.crawl_id, 8).await
        })
        .unwrap();
        assert_eq!(
            store.oldest_pending_age_ms("browser").await.unwrap(),
            Some(0)
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn http_hints_prioritize_recent_work_and_recover_unhinted_items()
    -> Result<(), ControlError> {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
        let store = TikvStore::connect(&pd).await.unwrap();
        let owned: Vec<_> = (0..partitions()).collect();
        for use_hint in [true, false] {
            let host = format!("{}.example", uuid::Uuid::new_v4());
            let mut item = queued(&host, &uuid::Uuid::new_v4().to_string());
            item.crawl_id.clone_from(&item.id);
            item.shard = *owned.last().unwrap();
            store.enqueue(item.clone()).await.unwrap();
            if !use_hint {
                let key = format!("{HTTP_QUEUE_HINT_PREFIX}{:010}", item.shard);
                state_txn!(&store, txn, {
                    txn.delete(key.clone()).await.map_err(txn_error)
                })
                .unwrap();
            }
            store
                .http_recovery_at_ms
                .store(unix_ms(), Ordering::Relaxed);
            let mut result = store
                .pull_with_retry(&owned, "http", 1)
                .await
                .unwrap()
                .items;
            assert_eq!(result.len(), 1);
            let delivery = result.remove(0);
            assert_eq!(delivery.id, item.id);
            assert!(!delivery.lease_token.is_empty());
            assert_eq!(
                store.pull_cursor.load(Ordering::Relaxed),
                usize::from(!use_hint)
            );
            store.ack_item(&delivery).await.unwrap();
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn browser_handoff_uses_queue_hints_and_reports_rate_deadline() -> Result<(), ControlError>
    {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV required");
        assert!(pd.starts_with("127.0.0.1:"));
        let mut producer = TikvStore::connect(&pd).await.unwrap();
        let mut worker = TikvStore::connect(&pd).await.unwrap();
        producer.rps_milli = 1_000;
        worker.rps_milli = 1_000;
        let owned: Vec<u32> = (0..partitions()).collect();
        let mut baseline = Vec::new();
        let mut hinted = Vec::new();

        // Exercise both paths at the same 256-partition, one-free-slot limit.
        for sample in 0..21 {
            let host = format!("{}.example", uuid::Uuid::new_v4());
            let mut seed = queued(&host, &uuid::Uuid::new_v4().to_string());
            seed.crawl_id.clone_from(&seed.id);
            seed.shard = *owned.last().unwrap();
            producer.enqueue(seed.clone()).await.unwrap();
            let source = producer
                .pull(&[seed.shard], "http", 1)
                .await
                .unwrap()
                .remove(0);
            let mut next = seed;
            next.logical_page_id.clone_from(&source.id);
            next.id = uuid::Uuid::new_v4().to_string();
            next.lane = "browser".into();
            assert!(producer.handoff(&source, next.clone()).await.unwrap());
            producer.ack_item(&source).await.unwrap();
            if sample == 0 {
                let ready_at = state_txn!(&producer, txn, {
                    let bytes = txn_get(&mut txn, &rate_key(&host)).await?.unwrap();
                    let row: RateRow = serde_json::from_slice(&bytes).unwrap();
                    Ok(row.updated_ms + 1_000)
                })?;
                worker
                    .browser_recovery_at_ms
                    .store(unix_ms(), Ordering::Relaxed);
                let blocked = worker.pull_with_retry(&owned, "browser", 1).await.unwrap();
                assert!(blocked.items.is_empty());
                assert_eq!(blocked.retry_at_ms, Some(ready_at));
                assert_eq!(worker.pull_cursor.load(Ordering::Relaxed), 0);
                tokio::time::sleep(std::time::Duration::from_millis(
                    ready_at.saturating_sub(unix_ms()),
                ))
                .await;
            } else if sample == 1 {
                // A browser item from an older writer has no queue hint.
                let key = format!("{BROWSER_QUEUE_HINT_PREFIX}{:010}", next.shard);
                state_txn!(&producer, txn, {
                    txn.delete(key.clone()).await.map_err(txn_error)
                })?;
                let last_recovery = unix_ms();
                worker
                    .browser_recovery_at_ms
                    .store(last_recovery, Ordering::Relaxed);
                let waiting = worker.pull_with_retry(&owned, "browser", 1).await.unwrap();
                assert!(waiting.items.is_empty());
                assert_eq!(
                    waiting.retry_at_ms,
                    Some(last_recovery + BROWSER_RECOVERY_INTERVAL_MS)
                );
            }
            worker.pull_cursor.store(0, Ordering::Relaxed);
            let use_hint = sample % 2 == 0;
            // Force the periodic compatibility sweep for the control group.
            worker
                .browser_recovery_at_ms
                .store(if use_hint { unix_ms() } else { 0 }, Ordering::Relaxed);
            let started = std::time::Instant::now();
            let mut delivered = worker
                .pull_with_retry(&owned, "browser", 1)
                .await
                .unwrap()
                .items;
            let elapsed = started.elapsed();
            assert_eq!(delivered.len(), 1);
            let delivered = delivered.remove(0);
            assert_eq!(delivered.id, next.id);
            assert_eq!(delivered.logical_page_id, source.id);
            assert!(!delivered.lease_token.is_empty());
            assert_eq!(
                worker.pull_cursor.load(Ordering::Relaxed),
                usize::from(!use_hint)
            );
            worker.ack_item(&delivered).await.unwrap();
            if sample == 0 {
                // Isolate queue scans in the timed samples.
                producer.rps_milli = 2_000;
                worker.rps_milli = 2_000;
            } else if use_hint {
                hinted.push(elapsed);
            } else {
                baseline.push(elapsed);
            }
        }
        baseline.sort_unstable();
        hinted.sort_unstable();
        eprintln!(
            "browser handoff pull median (10 runs each): full scan {:?}, hinted {:?}",
            baseline[baseline.len() / 2],
            hinted[hinted.len() / 2],
        );
        Ok(())
    }

    #[tokio::test]
    async fn default_client_refuses_to_downgrade_https_endpoints() {
        let error = TikvStore::connect_configured("127.0.0.1:1, HTTPS://127.0.0.1:2", None)
            .await
            .err()
            .expect("reject HTTPS before opening a connection");
        assert_eq!(
            error.to_string(),
            "HTTPS PD endpoints require a configured TiKV TLS client"
        );
    }

    #[test]
    fn grouped_tikv_conflicts_retry_without_retrying_terminal_or_unknown_outcomes() {
        use tikv_client::{Error, ProtoKeyError};
        let conflict = || {
            Error::KeyError(Box::new(ProtoKeyError {
                retryable: "write conflict".into(),
                ..Default::default()
            }))
        };
        let aborted = Error::KeyError(Box::new(ProtoKeyError {
            abort: "transaction aborted".into(),
            ..Default::default()
        }));
        assert!(matches!(
            txn_error(Error::MultipleKeyErrors(vec![conflict()])),
            ControlError::TiKvRetryableConflict
        ));
        assert!(!conflicted(&Error::MultipleKeyErrors(vec![
            conflict(),
            aborted
        ])));
        assert!(!conflicted(&Error::UndeterminedError(Box::new(conflict()))));
        assert!(!conflicted(&Error::ExtractedErrors(vec![])));
        let error = txn_error(Error::ExtractedErrors(vec![Error::KeyError(Box::new(
            ProtoKeyError {
                abort: "internal fields must not be logged".into(),
                ..Default::default()
            },
        ))]));
        assert_eq!(error.diagnostic_code(), "tikv_key_abort");
        assert_eq!(error.to_string(), "TiKV operation failed (tikv_key_abort)");
        let missing_status = || {
            Error::MultipleKeyErrors(vec![Error::KeyError(Box::new(ProtoKeyError {
                txn_not_found: Some(Default::default()),
                ..Default::default()
            }))])
        };
        assert!(matches!(
            txn_read_error(missing_status()),
            ControlError::TiKvRetryableConflict
        ));
        assert!(!conflicted(&missing_status()));
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn heartbeat_refresh_survives_stale_presence_cleanup() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
        assert!(pd.starts_with("127.0.0.1:"));
        let first = TikvStore::connect(&pd).await.unwrap();
        let replica = TikvStore::connect(&pd).await.unwrap();
        let lane = format!("refresh-fixture-{}", uuid::Uuid::new_v4());
        let key = live_key(&lane, "peer");
        let mut setup = first.client.begin_optimistic().await.unwrap();
        txn_put(&mut setup, &key, b"0").await.unwrap();
        setup.commit().await.unwrap();

        let mut cleanup = first.client.begin_optimistic().await.unwrap();
        assert_eq!(
            scan_lane_presence(&mut cleanup, &lane, "replacement", unix_ms())
                .await
                .unwrap(),
            Some(0)
        );
        replica.heartbeat("peer", &lane).await.unwrap();
        let error = cleanup.commit().await.unwrap_err();
        assert!(matches!(
            txn_commit_error(error),
            ControlError::TiKvRetryableConflict
        ));
        cleanup.rollback().await.unwrap();

        let claims = first.claim("replacement", &lane).await.unwrap();
        assert_eq!(claims.len(), (partitions() as usize).div_ceil(2));
        first.leave_lane("replacement", &lane).await.unwrap();
        replica.leave_lane("peer", &lane).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn partition_errors_preserve_deliveries_committed_elsewhere() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
        assert!(pd.starts_with("127.0.0.1:"));
        let invalid = partitions();
        let plans = [
            vec![invalid, 0],
            (0..PULL_FANOUT as u32).chain([invalid]).collect(),
        ];
        for plan in plans {
            let store = TikvStore::connect(&pd).await.unwrap();
            let id = uuid::Uuid::new_v4().to_string();
            let mut item = queued(&format!("{id}.example"), &id);
            item.crawl_id.clone_from(&id);
            item.shard = 0;
            store.enqueue(item).await.unwrap();

            let items = store.pull(&plan, "http", plan.len()).await.unwrap();
            assert_eq!(items.len(), 1);
            let delivery = &items[0];
            assert_eq!(delivery.id, id);
            assert!(!delivery.lease_token.is_empty());
            store.ack_item(delivery).await.unwrap();
            assert!(store.pull(&[invalid], "http", 1).await.is_err());
        }
    }

    #[test]
    fn stopped_delivery_recovery_only_accepts_the_expired_header_lock() {
        let header = "c4/c/crawl";
        let primary = "c4/w/0000000001/delivery";
        let started = Timestamp {
            physical: 10_000,
            ..Default::default()
        };
        let mut now = started.clone();
        let mut lock = tikv_client::ProtoLockInfo {
            key: header.as_bytes().to_vec(),
            primary_lock: primary.as_bytes().to_vec(),
            lock_version: started.version(),
            lock_type: 2,
            lock_ttl: 3_000,
            ..Default::default()
        };
        now.physical += 3_000 + STOPPED_LOCK_MIN_AGE_MS;
        assert!(!recoverable_header_lock(&lock, header, primary, &now));
        now.physical += 1;
        assert!(recoverable_header_lock(&lock, header, primary, &now));
        assert!(!recoverable_header_lock(
            &lock,
            header,
            "another lease",
            &now
        ));
        assert!(!recoverable_header_lock(
            &lock,
            "another crawl",
            primary,
            &now
        ));
        lock.use_async_commit = true;
        assert!(!recoverable_header_lock(&lock, header, primary, &now));
        lock.use_async_commit = false;
        lock.lock_type = 0;
        assert!(!recoverable_header_lock(&lock, header, primary, &now));
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn cancelling_before_commit_does_not_panic_or_write() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV required");
        assert!(pd.starts_with("127.0.0.1:"), "test requires loopback PD");
        let store = TikvStore::connect(&pd).await.unwrap();
        let key = format!("fixture/cancellation/{}", uuid::Uuid::new_v4());
        let buffered = tokio::sync::Notify::new();
        let pending_txn = async {
            state_txn!(&store, txn, {
                txn_put(&mut txn, &key, b"uncommitted").await?;
                buffered.notify_one();
                std::future::pending::<Result<(), ControlError>>().await
            })
        };
        tokio::select! {
            _ = buffered.notified() => {},
            result = pending_txn => panic!("transaction returned before cancellation: {result:?}"),
        }
        let value = async { state_txn!(&store, txn, { txn_get(&mut txn, &key).await }) }
            .await
            .unwrap();
        assert!(value.is_none());
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn lock_resolution_retry_checks_the_lease_again() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV required");
        assert!(pd.starts_with("127.0.0.1:"), "test requires loopback PD");
        let store = TikvStore::connect(&pd).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let item = queued(&format!("{id}.example"), &id);
        let shard = item.shard;
        store.enqueue(item).await.unwrap();
        let item = store.pull(&[shard], "http", 1).await.unwrap().remove(0);

        crate::with_item_lease(item.clone(), async {
            let mut attempts = 0;
            let result = state_txn!(&store, _txn, {
                attempts += 1;
                if attempts == 1 {
                    return Err(txn_error(tikv_client::Error::ResolveLockError(vec![])));
                }
                Ok(())
            });
            result.unwrap();
            assert_eq!(attempts, 2);

            let mut attempts = 0;
            let result: Result<(), _> = state_txn!(&store, _txn, {
                attempts += 1;
                store.ack_item(&item).await?;
                Err(txn_error(tikv_client::Error::ResolveLockError(vec![])))
            });
            assert!(matches!(result, Err(ControlError::LeaseMissing)));
            assert_eq!(attempts, 1);
            Ok::<_, ControlError>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
    async fn stopped_delivery_is_atomic_across_redelivery_and_lost_commit_reply()
    -> Result<(), ControlError> {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV required");
        assert!(pd.starts_with("127.0.0.1:"));
        let contract = crate::ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
        let first = TikvStore::connect_regional(&pd, contract.clone())
            .await
            .unwrap();
        let second = TikvStore::connect_regional(&pd, contract).await.unwrap();
        for cancelled in [false, true] {
            let id = format!("ap-northeast-1~{}", uuid::Uuid::new_v4());
            let host = format!("{}.example", uuid::Uuid::new_v4());
            let mut seed = queued(&host, &uuid::Uuid::new_v4().to_string());
            seed.shard = crate::partition_of(&host);
            seed.crawl_id = id.clone();
            seed.lane = "browser".into();
            let header = CrawlHeader {
                id: id.clone(),
                tenant: seed.tenant.clone(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "{}".into(),
                created_at: 0,
                webhook_result: None,
            };
            first
                .admit_queued(&header, 1, std::slice::from_ref(&seed))
                .await
                .unwrap();
            if !cancelled {
                // Older rows keep the event sequence in the crawl header.
                state_txn!(&first, txn, {
                    let mut row = get_row(&mut txn, &id).await?.unwrap();
                    row.event_seq = 7;
                    txn_put(
                        &mut txn,
                        &format!("c4/c/{id}"),
                        &serde_json::to_vec(&row).unwrap(),
                    )
                    .await?;
                    txn.delete(event_seq_key(&id)).await.map_err(txn_error)
                })?;
            }
            let previous = first
                .pull(&[seed.shard], "browser", 1)
                .await
                .unwrap()
                .remove(0);
            let created = first.get(&id).await.unwrap().unwrap().created_at;
            assert!(
                first
                    .finish_stopped(&previous, Some(created))
                    .await
                    .is_err()
            );
            assert_eq!(first.progress(&id).await.unwrap().unwrap().remaining, 1);

            // Model a dead worker and force its lease past expiry without waiting
            // for the full reclaim interval. Both workers use the real TiKV API.
            let key = lease_key(seed.shard, &seed.id);
            state_txn!(&first, txn, {
                let mut lease = check_item_lease(&mut txn, &previous).await?;
                lease.at_ms = unix_ms() - LEASE_MS;
                txn_put(&mut txn, &key, &serde_json::to_vec(&lease).unwrap()).await
            })?;
            let next = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if let Some(item) = second
                        .pull(&[seed.shard], "browser", 1)
                        .await
                        .unwrap()
                        .pop()
                    {
                        break item;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(next.redelivered, 1);
            assert!(matches!(
                first.finish_stopped(&previous, Some(created + 1)).await,
                Err(ControlError::LeaseSuperseded)
            ));
            assert!(
                crate::with_item_lease(
                    previous.clone(),
                    first.append_page_once(&id, &seed.id, &serde_json::json!({}))
                )
                .await
                .is_err()
            );
            if cancelled {
                first.set_status(&id, "cancelled").await.unwrap();
            }
            let expected = if cancelled {
                StoppedDelivery::Acknowledged
            } else {
                StoppedDelivery::Expired
            };
            assert_eq!(
                second
                    .finish_stopped(&next, Some(created + 1))
                    .await
                    .unwrap(),
                Some(expected)
            );

            // Replay after the caller lost the commit reply. Completion and the
            // failure event are durable and an older token cannot reuse the receipt.
            assert_eq!(
                first
                    .finish_stopped(&next, Some(created + 1))
                    .await
                    .unwrap(),
                Some(StoppedDelivery::AlreadyAcknowledged)
            );
            assert!(matches!(
                first.finish_stopped(&previous, Some(created + 1)).await,
                Err(ControlError::LeaseMissing)
            ));
            let status = if cancelled { "cancelled" } else { "failed" };
            assert_eq!(first.get(&id).await.unwrap().unwrap().status, status);
            assert_eq!(first.progress(&id).await.unwrap().unwrap().remaining, 0);
            let events = first.events_after(&id, 0).await.unwrap();
            let failures: Vec<_> = events
                .iter()
                .filter(|event| event.kind == "failed")
                .map(|event| event.seq)
                .collect();
            assert_eq!(failures.as_slice(), if cancelled { &[][..] } else { &[8] });
            assert!(
                second
                    .pull(&[seed.shard], "browser", 1)
                    .await
                    .unwrap()
                    .is_empty()
            );
            first.delete_crawl(&id).await.unwrap();
        }
        // This disposable fixture also runs the legacy-cluster tests.
        let mut txn = first.client.begin_optimistic().await.unwrap();
        txn.delete(crate::cluster::CLUSTER_KEY.to_string())
            .await
            .unwrap();
        txn.commit().await.unwrap();
        Ok(())
    }

    #[test]
    fn shard_prefixes_do_not_overlap() {
        let first = prefix_end("c4/f/0000000001/");
        assert!(first.as_str() <= "c4/f/0000000002/");
    }

    #[test]
    fn ack_bytes_round_trip_shard_and_crawl() {
        let bytes = serde_json::to_vec(&AckRef {
            shard: 7,
            crawl_id: "c1".into(),
        })
        .unwrap();
        let (shard, crawl_id) = parse_ack(&bytes);
        assert_eq!(shard, 7);
        assert_eq!(crawl_id, "c1");
        let (legacy_shard, legacy_crawl) = parse_ack(b"12");
        assert_eq!(legacy_shard, 12);
        assert!(legacy_crawl.is_empty());
    }

    #[test]
    fn lease_tokens_fence_redelivery_and_expiry() {
        let mut item = queued("example.com", "fence");
        item.lease_token = "first".into();
        let lease = Lease {
            item: item.clone(),
            at_ms: 100,
        };
        assert!(lease_matches(&lease, &item, 101));
        item.lease_token = "second".into();
        assert!(!lease_matches(&lease, &item, 101));
        item.lease_token = "first".into();
        assert!(!lease_matches(&lease, &item, 100 + LEASE_MS));
        item.lease_token.clear();
        assert!(!lease_matches(&lease, &item, 101));
    }

    fn queued(host: &str, id: &str) -> FrontierItem {
        FrontierItem {
            logical_page_id: String::new(),
            page_execution: None,
            id: id.into(),
            crawl_id: "c1".into(),
            tenant: "acme".into(),
            url: format!("https://{host}/{id}"),
            host: host.into(),
            shard: 3,
            attempt: 0,
            depth: 0,
            lane: "http".into(),
            redelivered: 0,
            lease_token: String::new(),
        }
    }

    #[test]
    fn frontier_keys_keep_the_persisted_format() {
        let mut item = queued("a.example", "delivery");
        item.lane.clear();
        assert_eq!(queue_key(&item), "c4/f/0000000003/http/a.example/delivery");
        item.lane = "browser".into();
        item.host = "a/b".into();
        assert_eq!(queue_key(&item), "c4/f/0000000003/browser/a_b/delivery");
        let lane = queue_prefix(3, "browser");
        assert_eq!(lane, "c4/f/0000000003/browser/");
        assert_eq!(
            queue_host_prefix(&lane, "a/b"),
            "c4/f/0000000003/browser/a_b/"
        );

        assert_eq!(lease_prefix(3), "c4/w/0000000003/");
        assert_eq!(lease_key(3, "delivery"), "c4/w/0000000003/delivery");
        assert_eq!(ack_key("delivery"), "c4/a/delivery");
        assert_eq!(frontier_index_prefix("c1"), "c4/x/c1/");
        assert_eq!(frontier_index_key("c1", "delivery"), "c4/x/c1/delivery");
        assert_eq!(claim_prefix("http"), "c4/claim/http/");
        assert_eq!(claim_key("http", 3), "c4/claim/http/0000000003");
        assert_eq!(live_prefix("http"), "c4/live/http/");
        assert_eq!(live_key("http", "replica"), "c4/live/http/replica");
        assert_eq!(wake_key("browser"), "c4/wake/browser");
        assert_eq!(rate_key("a.example.com"), "c4/rate/example.com");
        assert_eq!(rate_key(""), "c4/rate/_");
    }

    #[test]
    fn skipping_a_host_lands_on_the_next_one() {
        let lane = "c4/f/0000000003/http/";
        let skip = prefix_end(&queue_host_prefix(lane, "a.example"));
        let same_host = queue_key(&queued("a.example", "zzz"));
        let next_host = queue_key(&queued("b.example", "aaa"));
        assert!(
            same_host < skip,
            "every key of the skipped host sorts before the cursor"
        );
        assert!(
            next_host >= skip,
            "the next host is still ahead of the cursor"
        );
        let empty = queue_key(&queued("", "x"));
        assert!(empty.starts_with(&format!("{lane}_/")));
    }

    #[test]
    fn conflict_backoff_grows_and_stays_bounded() {
        for attempt in 0..20 {
            let wait = conflict_backoff(attempt);
            assert!(wait.as_millis() >= 4);
            assert!(wait.as_millis() < 400, "capped at 2x the 200ms base");
        }
        assert!(conflict_backoff(0).as_millis() < 8);
    }

    #[test]
    fn a_ready_item_gets_an_id_and_a_lane() {
        let mut item = queued("a.example", "");
        item.lane.clear();
        let item = ready_item(item);
        assert!(!item.id.is_empty());
        assert_eq!(item.lane, "http");
    }
}
