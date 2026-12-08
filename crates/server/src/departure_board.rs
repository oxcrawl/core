//! Live departure board for successful crawls.
//!
//! The crawl task only enqueues a small notice. A separate consumer owns the
//! rows the public page reads. A full queue drops the notice; the crawl never
//! waits, and neither side reads crawl-task state.

use serde_json::{Value, json};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

const BOARD_ROWS: usize = 32;
const QUEUE_CAPACITY: usize = 1024;
const ARCHIVE_BATCH: usize = 32;
const SIGNATURE_STASH: usize = 512;
const SIGNATURE_TTL_SECS: u64 = 600;

struct SignatureNote {
    request_id: String,
    signature: String,
    signature_input: String,
    at: u64,
}

#[derive(Clone)]
struct Arrival {
    origin: String,
    url: String,
    crawled_at: u64,
    crawled_at_ms: u64,
    suffix: String,
    crawl_id: String,
    request_id: String,
    signature: String,
    signature_input: String,
}

struct Snapshot {
    revision: u64,
    rows: Vec<Arrival>,
}

/// A bounded, best-effort display of successful crawls.
pub struct DepartureBoard {
    tx: mpsc::Sender<Arrival>,
    signatures: Mutex<HashMap<String, SignatureNote>>,
    view: Mutex<Snapshot>,
    archive: Mutex<Option<Arc<dyn crawl4rs_control::JobStore>>>,
}

impl DepartureBoard {
    pub fn start() -> Arc<Self> {
        let (tx, mut rx) = mpsc::channel(QUEUE_CAPACITY);
        let board = Arc::new(Self {
            tx,
            signatures: Mutex::new(HashMap::new()),
            view: Mutex::new(Snapshot {
                revision: 0,
                rows: Vec::new(),
            }),
            archive: Mutex::new(None),
        });
        if tokio::runtime::Handle::try_current().is_ok() {
            let consumer = Arc::downgrade(&board);
            tokio::spawn(async move {
                while let Some(arrival) = rx.recv().await {
                    let Some(consumer) = consumer.upgrade() else {
                        break;
                    };
                    let mut batch = vec![arrival];
                    while batch.len() < ARCHIVE_BATCH {
                        match rx.try_recv() {
                            Ok(more) => batch.push(more),
                            Err(_) => break,
                        }
                    }
                    for arrival in &batch {
                        consumer.push(arrival.clone());
                    }
                    consumer.archive_batch(&batch).await;
                }
            });
        }
        board
    }

    /// The archive writer is the display consumer. Crawl tasks never call it.
    pub fn attach_archive(&self, jobs: Arc<dyn crawl4rs_control::JobStore>) {
        *self.archive.lock().expect("departure board mutex poisoned") = Some(jobs);
    }

    async fn archive_batch(&self, batch: &[Arrival]) {
        let Some(jobs) = self
            .archive
            .lock()
            .expect("departure board mutex poisoned")
            .clone()
        else {
            return;
        };
        let rows: Vec<_> = batch
            .iter()
            .map(|arrival| {
                let evidence =
                    (!arrival.signature.is_empty()).then(|| crawl4rs_control::DepartureEvidence {
                        request_id: arrival.request_id.clone(),
                        signature: arrival.signature.clone(),
                        signature_input: arrival.signature_input.clone(),
                    });
                crawl4rs_control::PublicDeparture {
                    origin: arrival.origin.clone(),
                    url: arrival.url.clone(),
                    at_ms: arrival.crawled_at_ms,
                    id: arrival.suffix.clone(),
                    crawl_id: arrival.crawl_id.clone(),
                    evidence,
                }
            })
            .collect();
        if let Err(err) = jobs.record_public_departures(&rows).await {
            tracing::debug!(%err, "public archive append");
        }
    }

    /// Remember a signature until the matching page succeeds. Memory only.
    pub fn remember(
        &self,
        item_id: &str,
        request_id: &str,
        signature: &str,
        signature_input: &str,
    ) {
        if item_id.is_empty()
            || request_id.len() != 64
            || !request_id.bytes().all(|byte| byte.is_ascii_hexdigit())
            || signature.is_empty()
            || signature.len() > 4096
            || signature_input.len() > 8192
        {
            return;
        }
        let mut stash = self
            .signatures
            .lock()
            .expect("departure board mutex poisoned");
        let now = unix_secs();
        stash.retain(|_, note| now.saturating_sub(note.at) < SIGNATURE_TTL_SECS);
        if stash.len() >= SIGNATURE_STASH && !stash.contains_key(item_id) {
            return;
        }
        stash.insert(
            item_id.to_string(),
            SignatureNote {
                request_id: request_id.to_ascii_lowercase(),
                signature: signature.to_string(),
                signature_input: signature_input.to_string(),
                at: now,
            },
        );
    }

    /// Offer one successful crawl to the display consumer. Never waits.
    pub fn arrive(&self, crawl_id: &str, item_id: Option<&str>, page_url: &str) {
        let Some((origin, url)) = public_crawl_target(page_url) else {
            return;
        };
        let crawled_at_ms = unix_millis();
        let note = item_id.and_then(|id| {
            self.signatures
                .lock()
                .expect("departure board mutex poisoned")
                .remove(id)
        });
        let arrival = Arrival {
            origin,
            url,
            crawled_at: crawled_at_ms / 1000,
            crawled_at_ms,
            suffix: departure_suffix(),
            crawl_id: crawl_id.to_owned(),
            request_id: note
                .as_ref()
                .map(|note| note.request_id.clone())
                .unwrap_or_default(),
            signature: note
                .as_ref()
                .map(|note| note.signature.clone())
                .unwrap_or_default(),
            signature_input: note.map(|note| note.signature_input).unwrap_or_default(),
        };
        let _ = self.tx.try_send(arrival);
    }

    fn push(&self, arrival: Arrival) {
        let mut view = self.view.lock().expect("departure board mutex poisoned");
        view.rows.insert(0, arrival);
        view.rows.truncate(BOARD_ROWS);
        view.revision = view.revision.wrapping_add(1);
    }

    pub fn public_json(&self) -> Value {
        let view = self.view.lock().expect("departure board mutex poisoned");
        json!({
            "profile": "oxcrawl-crawl-board-v1",
            "evidence": "successful_crawl_display",
            "revision": view.revision,
            "entries": view.rows.iter().map(|row| json!({
                "origin": row.origin,
                "url": row.url,
                "crawled_at": row.crawled_at,
                "crawled_at_ms": row.crawled_at_ms,
                "crawl_id": row.crawl_id,
            })).collect::<Vec<_>>(),
        })
    }

    pub fn signed_json(&self) -> Value {
        let view = self.view.lock().expect("departure board mutex poisoned");
        json!({
            "profile": "oxcrawl-crawl-board-v1",
            "evidence": "successful_crawl_display",
            "revision": view.revision,
            "entries": view.rows.iter().map(|row| {
                let mut entry = json!({
                    "origin": row.origin,
                    "url": row.url,
                    "crawled_at": row.crawled_at,
                    "crawled_at_ms": row.crawled_at_ms,
                    "crawl_id": row.crawl_id,
                });
                if !row.signature.is_empty() {
                    entry["request_id"] = json!(row.request_id);
                    entry["signature"] = json!(row.signature);
                    entry["signature_input"] = json!(row.signature_input);
                }
                entry
            }).collect::<Vec<_>>(),
        })
    }
}

pub(crate) fn archived_board(mut archive: Value) -> Option<Value> {
    let mut entries = archive.get_mut("entries")?.take();
    let rows = entries.as_array_mut()?;
    rows.sort_by_key(|row| std::cmp::Reverse(row["crawled_at_ms"].as_u64()));
    let mut hasher = DefaultHasher::new();
    rows.hash(&mut hasher);
    Some(json!({
        "profile": "oxcrawl-crawl-board-v1",
        "evidence": "successful_crawl_display",
        "revision": hasher.finish() >> 11,
        "entries": entries,
    }))
}

fn departure_suffix() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(0))
        .unwrap_or(0)
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// Origin for the index, and the crawled address without credentials or a fragment.
fn public_crawl_target(page_url: &str) -> Option<(String, String)> {
    let origin = http_origin(page_url)?;
    let trimmed = page_url.trim();
    let without_fragment = trimmed
        .split_once('#')
        .map(|(head, _)| head)
        .unwrap_or(trimmed);
    let rest = without_fragment.split_once("://")?.1;
    let path = rest
        .find(['/', '?'])
        .map(|index| &rest[index..])
        .unwrap_or("");
    if path.contains(' ') || path.contains('\\') {
        return None;
    }
    let url = if path.is_empty() || path == "/" {
        origin.clone()
    } else {
        format!("{origin}{path}")
    };
    if url.len() > 2048 {
        return None;
    }
    Some((origin, url))
}

fn http_origin(page_url: &str) -> Option<String> {
    let origin = crawl4rs_core::origin_of(page_url)?;
    let host_port = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))?;
    if host_port.is_empty() || host_port.contains('@') || origin.len() > 512 {
        return None;
    }
    let host = host_port.split(':').next()?;
    let ip = host.parse::<std::net::IpAddr>().is_ok();
    if !ip && !host.contains('.') {
        return None;
    }
    Some(origin)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CRAWL_ID: &str = "ap-northeast-1~7c9d9a51-7149-405a-bfa6-cba4e1b2157e";

    #[tokio::test]
    async fn dropping_the_last_board_handle_releases_an_idle_consumer() {
        let board = DepartureBoard::start();
        let reference = Arc::downgrade(&board);
        tokio::task::yield_now().await;
        drop(board);
        assert!(reference.upgrade().is_none());
    }

    #[tokio::test]
    async fn public_board_shows_website_and_time_without_the_signature() {
        let board = DepartureBoard::start();
        let id = "a".repeat(64);
        board.remember(
            "item-1",
            &id,
            "crawl=:c2ln:",
            "crawl=(\"@method\");created=1",
        );
        board.arrive(
            CRAWL_ID,
            Some("item-1"),
            "https://user:secret@example.com/docs/intro?q=1#section",
        );
        board.arrive(
            CRAWL_ID,
            None,
            "http://user:secret@example.com/http-only#section",
        );
        board.arrive(CRAWL_ID, None, "https://customer-name/hidden");
        let mut public_text = board.public_json().to_string();
        for _ in 0..40 {
            if public_text.contains("https://example.com/docs/intro?q=1")
                && public_text.contains("http://example.com/http-only")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            public_text = board.public_json().to_string();
        }
        assert!(public_text.contains("https://example.com/docs/intro?q=1"));
        assert!(public_text.contains("http://example.com/http-only"));
        assert!(public_text.contains("crawled_at_ms"));
        assert_eq!(board.public_json()["entries"][0]["crawl_id"], CRAWL_ID);
        assert!(!public_text.contains("secret@"));
        assert!(!public_text.contains("#section"));
        assert!(!public_text.contains("signature"));
        assert!(!public_text.contains("request_id"));
        assert!(!public_text.contains("customer-name"));
        let signed = board.signed_json();
        let entries = signed["entries"].as_array().unwrap();
        let https = entries
            .iter()
            .find(|entry| entry["url"] == "https://example.com/docs/intro?q=1")
            .unwrap();
        assert_eq!(https["origin"], "https://example.com");
        assert_eq!(https["signature"], "crawl=:c2ln:");
        assert_eq!(https["request_id"], id);
        assert!(https.get("billing").is_none());
        let http = entries
            .iter()
            .find(|entry| entry["url"] == "http://example.com/http-only")
            .unwrap();
        assert_eq!(http["origin"], "http://example.com");
        assert!(http.get("signature").is_none());
    }

    #[test]
    fn archived_board_keeps_crawl_ids_in_latest_order() {
        let latest = json!({"crawl_id": CRAWL_ID, "crawled_at_ms": 200});
        let older = json!({"crawled_at_ms": 150});
        let archived = json!({"entries": [older, latest]});
        let board = archived_board(archived.clone()).unwrap();
        assert_eq!(board["profile"], "oxcrawl-crawl-board-v1");
        assert_eq!(board["entries"], json!([latest, older]));
        assert_eq!(
            board["revision"],
            archived_board(archived).unwrap()["revision"]
        );
    }

    #[tokio::test]
    async fn a_full_display_queue_drops_the_notice() {
        let (tx, mut rx) = mpsc::channel(1);
        let board = Arc::new(DepartureBoard {
            tx,
            signatures: Mutex::new(HashMap::new()),
            view: Mutex::new(Snapshot {
                revision: 0,
                rows: Vec::new(),
            }),
            archive: Mutex::new(None),
        });
        board.arrive(CRAWL_ID, None, "https://one.example/a");
        board.arrive(CRAWL_ID, None, "https://two.example/b");
        assert!(
            board.public_json()["entries"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let first = rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(first.origin, "https://one.example");
        assert_eq!(first.url, "https://one.example/a");
    }
}
