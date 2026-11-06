//! Cluster state in TiKV. HTML, screenshots, and PDF stay in the object store.
//!
//! `c4/c` crawl row, `c4/i` idempotency, `c4/p` pages, `c4/e` events,
//! `c4/s` seen URLs, `c4/d` finished items, `c4/f` queued URLs, `c4/w` leases.

use crate::error::ControlError;
use crate::frontier::{Frontier, FrontierItem};
use crate::job::{CrawlEvent, CrawlHeader, CrawlProgress, ItemFinish, JobStore, StoredPage};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};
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
        Ok(Self { client })
    }
}

#[async_trait]
impl JobStore for TikvStore {
    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError> {
        let header = header.clone();
        state_txn!(self, txn, {
            if let Some(key) = &header.idempotency_key {
                if txn_get(&mut txn, &idem_key(&header.tenant, key)).await?.is_some() {
                    return Err(ControlError::msg("idempotency key exists"));
                }
                txn_put(&mut txn, &idem_key(&header.tenant, key), header.id.as_bytes()).await?;
            }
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

    async fn find_idempotency(&self, tenant: &str, key: &str) -> Result<Option<String>, ControlError> {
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

    async fn append_page(&self, crawl_id: &str, body: &serde_json::Value) -> Result<i64, ControlError> {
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

    async fn list_pages(&self, crawl_id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, ControlError> {
        let crawl_id = crawl_id.to_string();
        state_txn!(self, txn, {
            let pairs = scan_prefix(&mut txn, &format!("c4/p/{crawl_id}/"), (after + limit).max(1) as u32).await?;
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
            Ok(CrawlEvent { seq, kind: kind.clone(), body })
        })
    }

    async fn events_after(&self, crawl_id: &str, after: i64) -> Result<Vec<CrawlEvent>, ControlError> {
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
                let body: serde_json::Value = serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                let kind = body.get("kind").and_then(|value| value.as_str()).unwrap_or("event").to_string();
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
        state_txn!(self, txn, {
            Ok(txn_get(&mut txn, &key).await?.is_some())
        })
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
                return Ok(ItemFinish { applied: false, remaining: row.remaining, done: false });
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
            Ok(ItemFinish { applied: true, remaining, done })
        })
    }
}

#[async_trait]
impl Frontier for TikvStore {
    async fn enqueue(&self, mut item: FrontierItem) -> Result<(), ControlError> {
        if item.id.is_empty() {
            item.id = uuid::Uuid::new_v4().to_string();
        }
        state_txn!(self, txn, {
            let bytes = serde_json::to_vec(&item).map_err(|err| ControlError::msg(err.to_string()))?;
            txn_put(&mut txn, &queue_key(&item), &bytes).await?;
            Ok(())
        })
    }

    async fn pull(&self, shard: u32, limit: usize) -> Result<Vec<FrontierItem>, ControlError> {
        let limit = limit.max(1) as u32;
        state_txn!(self, txn, {
            let now = now_ms();
            let mut batch = Vec::new();
            let leases = scan_prefix(&mut txn, &format!("c4/w/{shard:010}/"), limit.saturating_mul(4).max(limit)).await?;
            for pair in leases {
                if batch.len() as u32 >= limit {
                    break;
                }
                let Ok(mut lease) = serde_json::from_slice::<Lease>(pair.value()) else {
                    continue;
                };
                if now.saturating_sub(lease.at_ms) < LEASE_MS {
                    continue;
                }
                lease.at_ms = now;
                let bytes = serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
                txn_put(&mut txn, &key_text(pair.key()), &bytes).await?;
                batch.push(lease.item);
            }
            let room = limit.saturating_sub(batch.len() as u32);
            if room > 0 {
                let queued = scan_prefix(&mut txn, &format!("c4/f/{shard:010}/"), room).await?;
                for pair in queued {
                    let Ok(item) = serde_json::from_slice::<FrontierItem>(pair.value()) else {
                        continue;
                    };
                    txn.delete(key_text(pair.key()))
                        .await
                        .map_err(|err| ControlError::msg(err.to_string()))?;
                    let lease = Lease { item: item.clone(), at_ms: now };
                    let bytes = serde_json::to_vec(&lease).map_err(|err| ControlError::msg(err.to_string()))?;
                    txn_put(&mut txn, &lease_key(shard, &item.id), &bytes).await?;
                    txn_put(&mut txn, &ack_key(&item.id), shard.to_string().as_bytes()).await?;
                    batch.push(item);
                }
            }
            Ok(batch)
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

fn header_of(row: CrawlRow) -> CrawlHeader {
    CrawlHeader {
        id: row.id,
        tenant: row.tenant,
        status: row.status,
        idempotency_key: row.idempotency_key,
        webhook_url: row.webhook_url,
        payload_json: row.payload_json,
    }
}

async fn get_row(txn: &mut Transaction, id: &str) -> Result<Option<CrawlRow>, ControlError> {
    let Some(bytes) = txn_get(txn, &format!("c4/c/{id}")).await? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|err| ControlError::msg(err.to_string()))
}

async fn put_row(txn: &mut Transaction, row: &CrawlRow) -> Result<(), ControlError> {
    let bytes = serde_json::to_vec(row).map_err(|err| ControlError::msg(err.to_string()))?;
    txn_put(txn, &format!("c4/c/{}", row.id), &bytes).await
}

async fn txn_get(txn: &mut Transaction, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
    txn.get(key.to_string()).await.map_err(|err| ControlError::msg(err.to_string()))
}

async fn txn_put(txn: &mut Transaction, key: &str, value: &[u8]) -> Result<(), ControlError> {
    txn.put(key.to_string(), value.to_vec()).await.map_err(|err| ControlError::msg(err.to_string()))
}

async fn scan_prefix(txn: &mut Transaction, prefix: &str, limit: u32) -> Result<Vec<tikv_client::KvPair>, ControlError> {
    let end = prefix_end(prefix);
    let pairs = txn
        .scan(Key::from(prefix.to_string())..Key::from(end), limit.max(1))
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?;
    Ok(pairs.collect())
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
    key_text(key).rsplit('/').next().and_then(|seq| seq.parse().ok()).unwrap_or(0)
}

fn idem_key(tenant: &str, key: &str) -> String {
    format!("c4/i/{:016x}", xxh3_64(format!("{tenant}\n{key}").as_bytes()))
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
    let host = if item.host.is_empty() { "_".into() } else { item.host.replace('/', "_") };
    format!("c4/f/{:010}/{host}/{:020}/{}", item.shard, 0_u64, item.id)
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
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
