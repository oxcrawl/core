//! Cluster state in TiKV. HTML, screenshots, and PDF stay in the object store.
//!
//! `c4/c` crawl row, `c4/i` idempotency, `c4/t` tenant index, `c4/p` pages,
//! `c4/e` events, `c4/s` seen URLs, `c4/d` finished items, `c4/f` queued URLs,
//! `c4/w` leases, `c4/claim` partition owners, `c4/live` replica heartbeats,
//! `c4/rate` per-host tokens. `c4/u` is the usage ledger. Crawl execution does
//! not read the ledger.

use crate::error::ControlError;
use crate::frontier::{
    Frontier, FrontierItem, HeldClaim, PARTITIONS, RateRow, classify_claims, item_lane, take_token,
    unix_ms,
};
use crate::job::{
    CrawlEvent, CrawlHeader, CrawlProgress, CrawlSummary, ItemFinish, JobStore, StoredPage,
};
use crate::ledger::{UsageLedger, today};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tikv_client::{Key, Transaction, TransactionClient};
use xxhash_rust::xxh3::xxh3_64;

const LEASE_MS: u64 = 180_000;

macro_rules! state_txn {
    ($self:expr, $txn:ident, $body:block) => {{
        let mut last = ControlError::msg("tikv write conflict");
        let mut done = None;
        for _ in 0..8 {
            let mut $txn = $self
                .client
                .begin_optimistic()
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let outcome = async { $body }.await;
            match outcome {
                Ok(value) => match $txn.commit().await {
                    Ok(_) => {
                        done = Some(Ok(value));
                        break;
                    }
                    Err(err) if conflicted(&err) => {
                        let _ = $txn.rollback().await;
                        last = ControlError::msg(err.to_string());
                    }
                    Err(err) => {
                        let _ = $txn.rollback().await;
                        done = Some(Err(ControlError::msg(err.to_string())));
                        break;
                    }
                },
                Err(err) => {
                    let _ = $txn.rollback().await;
                    done = Some(Err(err));
                    break;
                }
            }
        }
        done.unwrap_or(Err(last))
    }};
}

pub struct TikvStore {
    client: TransactionClient,
    rps_milli: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CrawlRow {
    id: String,
    tenant: String,
    status: String,
    idempotency_key: Option<String>,
    webhook_url: Option<String>,
    payload_json: String,
    remaining: i64,
    enqueued: i64,
    page_limit: i64,
    page_seq: i64,
    event_seq: i64,
    #[serde(default)]
    created_at: i64,
    #[serde(default)]
    webhook_result: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Lease {
    item: FrontierItem,
    at_ms: u64,
}

impl TikvStore {
    pub async fn connect(pd: &str) -> Result<Self, ControlError> {
        let endpoints: Vec<String> = pd
            .split(',')
            .map(str::trim)
            .filter(|endpoint| !endpoint.is_empty())
            .map(str::to_string)
            .collect();
        if endpoints.is_empty() {
            return Err(ControlError::msg("CRAWL4RS_TIKV_PD is empty"));
        }
        let client = TransactionClient::new(endpoints)
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            client,
            rps_milli: rps_milli_from_env(),
        })
    }
}

fn rps_milli_from_env() -> i64 {
    let rps = std::env::var("CRAWL4RS_RPS")
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or(10.0)
        .max(0.1);
    (rps * 1_000.0) as i64
}

#[async_trait]
impl JobStore for TikvStore {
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
            txn_put(
                &mut txn,
                &tenant_index_key(&header.tenant, &header.id),
                header.id.as_bytes(),
            )
            .await?;
            put_row(
                &mut txn,
                &CrawlRow {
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
                },
            )
            .await?;
            Ok(())
        })
    }

    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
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
            if let Some(mut row) = get_row(&mut txn, &id).await? {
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
        let crawl_id = crawl_id.to_string();
        let body = body.to_string();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &crawl_id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            row.page_seq += 1;
            let seq = row.page_seq;
            txn_put(&mut txn, &page_key(&crawl_id, seq), body.as_bytes()).await?;
            put_row(&mut txn, &row).await?;
            Ok(seq)
        })
    }

    async fn list_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError> {
        let crawl_id = crawl_id.to_string();
        state_txn!(self, txn, {
            let pairs = scan_prefix(
                &mut txn,
                &format!("c4/p/{crawl_id}/"),
                (after + limit).max(1) as u32,
            )
            .await?;
            let mut pages = Vec::new();
            for pair in pairs {
                let seq = seq_of(pair.key());
                if seq <= after {
                    continue;
                }
                let json = String::from_utf8_lossy(pair.value());
                pages.push(StoredPage {
                    seq,
                    body: serde_json::from_str(&json).unwrap_or(serde_json::Value::Null),
                });
                if pages.len() as i64 >= limit.max(1) {
                    break;
                }
            }
            Ok(pages)
        })
    }

    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
    ) -> Result<CrawlEvent, ControlError> {
        let crawl_id = crawl_id.to_string();
        let kind = kind.to_string();
        let mut stored = body.clone();
        if let Some(map) = stored.as_object_mut() {
            map.insert("kind".into(), serde_json::Value::String(kind.clone()));
        }
        let json = stored.to_string();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &crawl_id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            row.event_seq += 1;
            let seq = row.event_seq;
            txn_put(&mut txn, &event_key(&crawl_id, seq), json.as_bytes()).await?;
            put_row(&mut txn, &row).await?;
            let body = serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
            Ok(CrawlEvent {
                seq,
                kind: kind.clone(),
                body,
            })
        })
    }

    async fn events_after(
        &self,
        crawl_id: &str,
        after: i64,
    ) -> Result<Vec<CrawlEvent>, ControlError> {
        let crawl_id = crawl_id.to_string();
        state_txn!(self, txn, {
            let pairs = scan_prefix(&mut txn, &format!("c4/e/{crawl_id}/"), 10_000).await?;
            let mut events = Vec::new();
            for pair in pairs {
                let seq = seq_of(pair.key());
                if seq <= after {
                    continue;
                }
                let json = String::from_utf8_lossy(pair.value());
                let body: serde_json::Value =
                    serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                let kind = body
                    .get("kind")
                    .and_then(|value| value.as_str())
                    .unwrap_or("event")
                    .to_string();
                events.push(CrawlEvent { seq, kind, body });
            }
            Ok(events)
        })
    }

    async fn set_page_limit(&self, id: &str, page_limit: i64) -> Result<(), ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            row.page_limit = page_limit.max(0);
            put_row(&mut txn, &row).await?;
            Ok(())
        })
    }

    async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            Ok(get_row(&mut txn, &id).await?.map(|row| CrawlProgress {
                remaining: row.remaining,
                enqueued: row.enqueued,
                page_limit: row.page_limit,
            }))
        })
    }

    async fn reserve(&self, crawl_id: &str, urls: &[String]) -> Result<Vec<String>, ControlError> {
        let crawl_id = crawl_id.to_string();
        let urls = urls.to_vec();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &crawl_id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            if row.status != "running" {
                return Ok(Vec::new());
            }
            let room = row.page_limit.saturating_sub(row.enqueued).max(0) as usize;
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
            row.enqueued += added;
            row.remaining += added;
            put_row(&mut txn, &row).await?;
            Ok(accepted)
        })
    }

    async fn item_finished(&self, crawl_id: &str, item_id: &str) -> Result<bool, ControlError> {
        let key = done_key(crawl_id, item_id);
        state_txn!(self, txn, { Ok(txn_get(&mut txn, &key).await?.is_some()) })
    }

    async fn finish_item(&self, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError> {
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        state_txn!(self, txn, {
            let Some(mut row) = get_row(&mut txn, &crawl_id).await? else {
                return Err(ControlError::msg("missing crawl"));
            };
            let key = done_key(&crawl_id, &item_id);
            if txn_get(&mut txn, &key).await?.is_some() {
                return Ok(ItemFinish {
                    applied: false,
                    remaining: row.remaining,
                    done: false,
                });
            }
            txn_put(&mut txn, &key, b"1").await?;
            if row.remaining > 0 {
                row.remaining -= 1;
            }
            let done = row.remaining == 0 && row.status == "running";
            if done {
                row.status = "done".into();
            }
            let remaining = row.remaining;
            put_row(&mut txn, &row).await?;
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
            let pairs = scan_prefix(&mut txn, &prefix, 1024).await?;
            let mut ids = Vec::new();
            for pair in pairs {
                if let Ok(id) = String::from_utf8(pair.value().to_vec()) {
                    ids.push(id);
                }
            }
            Ok(ids)
        })
    }

    async fn delete_crawl(&self, id: &str) -> Result<(), ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            if let Some(row) = get_row(&mut txn, &id).await? {
                if let Some(key) = &row.idempotency_key {
                    txn.delete(idem_key(&row.tenant, key))
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                }
                txn.delete(tenant_index_key(&row.tenant, &id))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                delete_prefix(&mut txn, &format!("c4/p/{id}/")).await?;
                delete_prefix(&mut txn, &format!("c4/e/{id}/")).await?;
                delete_prefix(&mut txn, &format!("c4/s/{id}/")).await?;
                delete_prefix(&mut txn, &format!("c4/d/{id}/")).await?;
                delete_frontier(&mut txn, &id).await?;
                txn.delete(format!("c4/c/{id}"))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
            }
            Ok(())
        })
    }

    async fn list_for_tenant(
        &self,
        tenant: &str,
        limit: i64,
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
                if row.tenant == tenant {
                    rows.push(summary_of(row));
                }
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
    async fn enqueue(&self, mut item: FrontierItem) -> Result<(), ControlError> {
        if item.id.is_empty() {
            item.id = uuid::Uuid::new_v4().to_string();
        }
        if item.lane.is_empty() {
            item.lane = "http".to_string();
        }
        state_txn!(self, txn, {
            let bytes =
                serde_json::to_vec(&item).map_err(|err| ControlError::msg(err.to_string()))?;
            txn_put(&mut txn, &queue_key(&item), &bytes).await?;
            Ok(())
        })
    }

    async fn pull(
        &self,
        partitions: &[u32],
        lane: &str,
        limit: usize,
    ) -> Result<Vec<FrontierItem>, ControlError> {
        let mut batch = Vec::new();
        let limit = limit.max(1);
        for partition in partitions {
            if batch.len() >= limit {
                break;
            }
            let more = self
                .pull_partition(*partition, lane, limit - batch.len())
                .await?;
            batch.extend(more);
        }
        Ok(batch)
    }

    async fn claim(&self, replica: &str, lane: &str) -> Result<Vec<u32>, ControlError> {
        let replica = replica.to_string();
        let lane = lane.to_string();
        state_txn!(self, txn, {
            let now = unix_ms();
            let live_pairs = scan_prefix(&mut txn, &format!("c4/live/{lane}/"), 1024).await?;
            let mut others = 0usize;
            for pair in live_pairs {
                let Ok(at_ms) = serde_json::from_slice::<u64>(pair.value()) else {
                    continue;
                };
                if now.saturating_sub(at_ms) >= crate::frontier::CLAIM_MS {
                    continue;
                }
                let key = key_text(pair.key());
                let Some(id) = key.rsplit('/').next() else {
                    continue;
                };
                if id != replica {
                    others += 1;
                }
            }
            txn_put(
                &mut txn,
                &live_key(&lane, &replica),
                &serde_json::to_vec(&now).unwrap_or_default(),
            )
            .await?;
            let claim_pairs =
                scan_prefix(&mut txn, &format!("c4/claim/{lane}/"), PARTITIONS).await?;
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
            for partition in &plan.release {
                txn.delete(claim_key(&lane, *partition))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
            }
            let claim = PartitionClaim {
                replica: replica.clone(),
                at_ms: now,
            };
            let bytes =
                serde_json::to_vec(&claim).map_err(|err| ControlError::msg(err.to_string()))?;
            for partition in plan.keep.iter().chain(plan.take.iter()) {
                txn_put(&mut txn, &claim_key(&lane, *partition), &bytes).await?;
            }
            let mut owned = plan.keep;
            owned.extend(plan.take);
            Ok(owned)
        })
    }

    async fn ack(&self, id: &str) -> Result<(), ControlError> {
        let id = id.to_string();
        state_txn!(self, txn, {
            if let Some(bytes) = txn_get(&mut txn, &ack_key(&id)).await? {
                let shard: u32 = String::from_utf8_lossy(&bytes).parse().unwrap_or(0);
                txn.delete(lease_key(shard, &id))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
                txn.delete(ack_key(&id))
                    .await
                    .map_err(|err| ControlError::msg(err.to_string()))?;
            }
            Ok(())
        })
    }

    fn is_distributed(&self) -> bool {
        true
    }
}

impl TikvStore {
    async fn pull_partition(
        &self,
        partition: u32,
        lane: &str,
        limit: usize,
    ) -> Result<Vec<FrontierItem>, ControlError> {
        let rps = self.rps_milli;
        state_txn!(self, txn, {
            let now = unix_ms();
            let mut batch = Vec::new();
            let mut budgets: HashMap<String, Option<RateRow>> = HashMap::new();
            let mut dirty: HashMap<String, RateRow> = HashMap::new();
            let leases = scan_prefix(
                &mut txn,
                &format!("c4/w/{partition:010}/"),
                limit.saturating_mul(4).max(limit) as u32,
            )
            .await?;
            for pair in leases {
                if batch.len() >= limit {
                    break;
                }
                let Ok(mut lease) = serde_json::from_slice::<Lease>(pair.value()) else {
                    continue;
                };
                if now.saturating_sub(lease.at_ms) < LEASE_MS {
                    continue;
                }
                if item_lane(&lease.item) != lane {
                    continue;
                }
                if !host_allowed(
                    &mut txn,
                    &mut budgets,
                    &mut dirty,
                    &lease.item.host,
                    now,
                    rps,
                )
                .await?
                {
                    continue;
                }
                lease.at_ms = now;
                let bytes =
                    serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key_text(pair.key()), &bytes).await?;
                batch.push(lease.item);
            }
            if batch.len() < limit {
                let queued = scan_prefix(
                    &mut txn,
                    &format!("c4/f/{partition:010}/{lane}/"),
                    limit.saturating_mul(4).max(8) as u32,
                )
                .await?;
                for pair in queued {
                    if batch.len() >= limit {
                        break;
                    }
                    let Ok(item) = serde_json::from_slice::<FrontierItem>(pair.value()) else {
                        continue;
                    };
                    if item_lane(&item) != lane {
                        continue;
                    }
                    if !host_allowed(&mut txn, &mut budgets, &mut dirty, &item.host, now, rps)
                        .await?
                    {
                        continue;
                    }
                    txn.delete(key_text(pair.key()))
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                    let lease = Lease {
                        item: item.clone(),
                        at_ms: now,
                    };
                    let bytes = serde_json::to_vec(&lease)
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                    txn_put(&mut txn, &lease_key(partition, &item.id), &bytes).await?;
                    txn_put(
                        &mut txn,
                        &ack_key(&item.id),
                        partition.to_string().as_bytes(),
                    )
                    .await?;
                    batch.push(item);
                }
            }
            for (key, row) in dirty {
                let bytes =
                    serde_json::to_vec(&row).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key, &bytes).await?;
            }
            Ok(batch)
        })
    }
}

async fn host_allowed(
    txn: &mut Transaction,
    budgets: &mut HashMap<String, Option<RateRow>>,
    dirty: &mut HashMap<String, RateRow>,
    host: &str,
    now: u64,
    rps_milli: i64,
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
    match take_token(current, now, rps_milli) {
        Some(next) => {
            budgets.insert(key.clone(), Some(next.clone()));
            dirty.insert(key, next);
            Ok(true)
        }
        None => Ok(false),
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
            let key = usage_key(&tenant, &today());
            let mut row = match txn_get(&mut txn, &key).await? {
                Some(bytes) => serde_json::from_slice::<UsageRow>(&bytes).unwrap_or_default(),
                None => UsageRow::default(),
            };
            row.pages += pages;
            row.browser_pages += browser_pages;
            row.artifact_bytes += artifact_bytes;
            row.llm_calls += llm_calls;
            let bytes =
                serde_json::to_vec(&row).map_err(|err| ControlError::msg(err.to_string()))?;
            txn_put(&mut txn, &key, &bytes).await?;
            Ok(())
        })
    }

    async fn delete_tenant(&self, tenant: &str) -> Result<(), ControlError> {
        let prefix = format!("c4/u/{:016x}/", xxh3_64(tenant.as_bytes()));
        state_txn!(self, txn, {
            delete_prefix(&mut txn, &prefix).await?;
            Ok(())
        })
    }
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

fn summary_of(row: CrawlRow) -> CrawlSummary {
    CrawlSummary {
        id: row.id,
        status: row.status,
        created_at: row.created_at,
        remaining: row.remaining,
        enqueued: row.enqueued,
        page_limit: row.page_limit,
        webhook_url: row.webhook_url,
        webhook_result: row.webhook_result,
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

async fn get_row(txn: &mut Transaction, id: &str) -> Result<Option<CrawlRow>, ControlError> {
    let Some(bytes) = txn_get(txn, &format!("c4/c/{id}")).await? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|err| ControlError::msg(err.to_string()))
}

async fn put_row(txn: &mut Transaction, row: &CrawlRow) -> Result<(), ControlError> {
    let bytes = serde_json::to_vec(row).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &format!("c4/c/{}", row.id), &bytes).await
}

async fn txn_get(txn: &mut Transaction, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
    txn.get(key.to_string())
        .await
        .map_err(|err| ControlError::msg(err.to_string()))
}

async fn txn_put(txn: &mut Transaction, key: &str, value: &[u8]) -> Result<(), ControlError> {
    txn.put(key.to_string(), value.to_vec())
        .await
        .map_err(|err| ControlError::msg(err.to_string()))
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
        .map_err(|err| ControlError::msg(err.to_string()))?;
    Ok(pairs.collect())
}

fn usage_key(tenant: &str, day: &str) -> String {
    format!("c4/u/{:016x}/{day}", xxh3_64(tenant.as_bytes()))
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct UsageRow {
    pages: i64,
    browser_pages: i64,
    artifact_bytes: i64,
    llm_calls: i64,
}

async fn delete_prefix(txn: &mut Transaction, prefix: &str) -> Result<(), ControlError> {
    let pairs = scan_prefix(txn, prefix, 1024).await?;
    for pair in pairs {
        txn.delete(key_text(pair.key()))
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
    }
    Ok(())
}

fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.pop() {
        if last < 0xff {
            bytes.push(last + 1);
            break;
        }
    }
    String::from_utf8(bytes).unwrap_or_else(|_| format!("{prefix}~"))
}

fn key_text(key: &Key) -> String {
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

async fn delete_frontier(txn: &mut Transaction, crawl_id: &str) -> Result<(), ControlError> {
    for prefix in ["c4/f/", "c4/w/"] {
        let end = prefix_end(prefix);
        let mut start = prefix.to_string();
        loop {
            let pairs = txn
                .scan(Key::from(start.clone())..Key::from(end.clone()), 128)
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?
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

fn seen_key(crawl_id: &str, url: &str) -> String {
    format!("c4/s/{crawl_id}/{:016x}", xxh3_64(url.as_bytes()))
}

fn done_key(crawl_id: &str, item_id: &str) -> String {
    format!("c4/d/{crawl_id}/{item_id}")
}

fn queue_key(item: &FrontierItem) -> String {
    let host = if item.host.is_empty() {
        "_".into()
    } else {
        item.host.replace('/', "_")
    };
    format!(
        "c4/f/{:010}/{}/{host}/{}",
        item.shard,
        item_lane(item),
        item.id
    )
}

fn claim_key(lane: &str, partition: u32) -> String {
    format!("c4/claim/{lane}/{partition:010}")
}

fn live_key(lane: &str, replica: &str) -> String {
    format!("c4/live/{lane}/{replica}")
}

fn rate_key(host: &str) -> String {
    let name = if host.is_empty() {
        "_".to_string()
    } else {
        crawl4rs_core::registrable_host(host)
    };
    format!("c4/rate/{}", name.replace('/', "_"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartitionClaim {
    replica: String,
    at_ms: u64,
}

fn lease_key(shard: u32, id: &str) -> String {
    format!("c4/w/{shard:010}/{id}")
}

fn ack_key(id: &str) -> String {
    format!("c4/a/{id}")
}

fn conflicted(err: &tikv_client::Error) -> bool {
    let text = err.to_string().to_ascii_lowercase();
    text.contains("conflict") || text.contains("locked")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_prefixes_do_not_overlap() {
        let first = prefix_end("c4/f/0000000001/");
        assert!(first.as_str() <= "c4/f/0000000002/");
        assert!(first.starts_with("c4/f/"));
    }
}
