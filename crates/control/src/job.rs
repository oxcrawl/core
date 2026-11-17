use crate::error::ControlError;
use async_trait::async_trait;
#[cfg(any(test, feature = "local"))]
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
#[cfg(any(test, feature = "local"))]
use std::path::Path;
#[cfg(any(test, feature = "local"))]
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CrawlHeader {
    pub id: String,
    pub tenant: String,
    pub status: String,
    pub idempotency_key: Option<String>,
    pub webhook_url: Option<String>,
    pub payload_json: String,
    /// Unix seconds. The store writes this on insert; callers may leave it at 0.
    #[serde(default)]
    pub created_at: i64,
    /// Last webhook delivery: an HTTP status, or the error text. Empty until a delivery finishes.
    #[serde(default)]
    pub webhook_result: Option<String>,
}

/// One row for a tenant's recent crawls. Ordered newest first by the store.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CrawlSummary {
    pub id: String,
    pub status: String,
    pub created_at: i64,
    pub remaining: i64,
    pub enqueued: i64,
    pub page_limit: i64,
    pub webhook_url: Option<String>,
    pub webhook_result: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CrawlEvent {
    pub seq: i64,
    pub kind: String,
    pub body: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredPage {
    pub seq: i64,
    pub body: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrawlProgress {
    pub remaining: i64,
    pub enqueued: i64,
    pub page_limit: i64,
}

/// Outcome of [`JobStore::append_page_once`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageWrite {
    pub seq: i64,
    /// False when this item already had a page.
    pub created: bool,
}

/// Result of closing one frontier item. `done` is true once, when remaining hits zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ItemFinish {
    pub applied: bool,
    pub remaining: i64,
    pub done: bool,
}

#[cfg(any(test, feature = "local"))]
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS crawls (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    status TEXT NOT NULL,
    idempotency_key TEXT,
    webhook_url TEXT,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    remaining INTEGER NOT NULL DEFAULT 0,
    enqueued INTEGER NOT NULL DEFAULT 0,
    page_limit INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS crawls_idem
    ON crawls(tenant, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS pages (
    crawl_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (crawl_id, seq)
);
CREATE TABLE IF NOT EXISTS page_items (
    crawl_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY (crawl_id, item_id)
);
CREATE TABLE IF NOT EXISTS events (
    crawl_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (crawl_id, seq)
);
CREATE TABLE IF NOT EXISTS seen (
    crawl_id TEXT NOT NULL,
    url TEXT NOT NULL,
    PRIMARY KEY (crawl_id, url)
);
CREATE TABLE IF NOT EXISTS finished (
    crawl_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    PRIMARY KEY (crawl_id, item_id)
);
";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditCursor {
    pub minute: u64,
    pub after: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditAnchorClaim {
    pub cursor: AuditCursor,
    pub token: String,
    pub until_ms: u64,
}

#[async_trait]
pub trait JobStore: Send + Sync {
    async fn publisher_ledger(
        &self,
        _command: crate::PublisherCommand,
    ) -> Result<serde_json::Value, ControlError> {
        Err(ControlError::msg("regional publisher ledger unavailable"))
    }

    /// Allocate once under a delivery lease; unsupported stores fail closed.
    async fn page_billing(
        &self,
        _page_id: &str,
    ) -> Result<Option<crawl4rs_core::publisher_billing::PageBilling>, ControlError> {
        Err(ControlError::msg("regional page billing unavailable"))
    }
    async fn validate_billing(
        &self,
        _record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<(), ControlError> {
        Err(ControlError::msg("regional billing validation unavailable"))
    }

    async fn defer_origin_budget(
        &self,
        _origin: &str,
        _duration_ms: u64,
    ) -> Result<(), ControlError> {
        Err(ControlError::msg("regional origin cooldown unavailable"))
    }
    async fn validate_origin_budget(&self, _rps_milli: u32) -> Result<(), ControlError> {
        Err(ControlError::msg(
            "regional origin budget configuration unavailable",
        ))
    }
    /// Every wire attempt shares this fenced regional origin budget. A positive
    /// return value is a wait hint and consumes no token.
    async fn reserve_origin_budget(
        &self,
        _origin: &str,
        _rps_milli: u32,
        _min_spacing_ms: u64,
    ) -> Result<u64, ControlError> {
        Err(ControlError::msg("regional origin budget unavailable"))
    }
    /// Broker admission must consume an identity and budget in the same transaction as fencing.
    /// Non-regional stores cannot be used as a production signer authority.
    async fn reserve_request_signature(
        &self,
        _request_id: &str,
        _created: u64,
        _regional_rps: u32,
    ) -> Result<(), ControlError> {
        Err(ControlError::msg("durable signing admission unavailable"))
    }
    async fn public_crawl_origins(
        &self,
        _after: &str,
        _limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        Err(ControlError::msg("public origin registry unavailable"))
    }
    /// Paginated anonymous log. `query` is empty, a website origin, or a request ID.
    async fn public_crawl_records(
        &self,
        _query: &str,
        _after: &str,
        _limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        Err(ControlError::msg("public crawl records unavailable"))
    }

    /// Durable recent departures written by the display consumer, never by a crawl task.
    /// Each row is origin, full URL, unix seconds, unix milliseconds, and a unique suffix.
    async fn record_public_departures(
        &self,
        _rows: &[(String, String, u64, u64, String)],
    ) -> Result<(), ControlError> {
        Ok(())
    }

    /// Newest-first recent archive. `query` is empty or a website. No request ID, no signature.
    async fn public_recent_archive(
        &self,
        _query: &str,
        _after: &str,
        _limit: u32,
    ) -> Result<serde_json::Value, ControlError> {
        Err(ControlError::msg("public crawl records unavailable"))
    }

    async fn claim_audit_anchor(
        &self,
        _seed_minute: u64,
    ) -> Result<Option<AuditAnchorClaim>, ControlError> {
        Err(ControlError::msg(
            "regional audit anchor claims unavailable",
        ))
    }
    async fn audit_proof_link(
        &self,
        _id: &str,
        _minute: u64,
    ) -> Result<Option<String>, ControlError> {
        Err(ControlError::msg("audit receipts unavailable"))
    }
    async fn finish_audit_anchor(
        &self,
        _claim: &AuditAnchorClaim,
        _next: &AuditCursor,
        _links: &[(String, String)],
    ) -> Result<(), ControlError> {
        Err(ControlError::msg(
            "regional audit anchor claims unavailable",
        ))
    }

    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError>;
    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError>;
    async fn find_idempotency(
        &self,
        tenant: &str,
        key: &str,
    ) -> Result<Option<String>, ControlError>;
    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError>;
    async fn set_payload(&self, id: &str, payload_json: &str) -> Result<(), ControlError>;
    async fn append_page(
        &self,
        crawl_id: &str,
        body: &serde_json::Value,
    ) -> Result<i64, ControlError>;
    /// Writes the page for one frontier item at most once. A second call for the same item
    /// (the lease expired and another replica ran it) returns the stored seq with `created` false.
    async fn append_page_once(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
    ) -> Result<PageWrite, ControlError>;
    async fn list_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError>;
    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
    ) -> Result<CrawlEvent, ControlError>;
    async fn events_after(
        &self,
        crawl_id: &str,
        after: i64,
    ) -> Result<Vec<CrawlEvent>, ControlError>;
    async fn set_page_limit(&self, id: &str, page_limit: i64) -> Result<(), ControlError>;
    async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, ControlError>;
    /// Keeps unseen URLs that still fit in the page budget and counts them as outstanding.
    async fn reserve(&self, crawl_id: &str, urls: &[String]) -> Result<Vec<String>, ControlError>;
    async fn item_finished(&self, crawl_id: &str, item_id: &str) -> Result<bool, ControlError>;
    /// Decrements outstanding work once per item. Marks the crawl done at zero.
    async fn finish_item(&self, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError>;
    /// Marks the item finished without changing `remaining`. The browser lane owns the slot.
    async fn release_item(&self, crawl_id: &str, item_id: &str) -> Result<(), ControlError>;
    async fn tenant_crawl_ids(&self, tenant: &str) -> Result<Vec<String>, ControlError>;
    async fn delete_crawl(&self, id: &str) -> Result<(), ControlError>;
    /// Newest first. `limit` is clamped to 1–50.
    async fn list_for_tenant(
        &self,
        tenant: &str,
        limit: i64,
    ) -> Result<Vec<CrawlSummary>, ControlError>;
    async fn set_webhook_result(&self, id: &str, result: &str) -> Result<(), ControlError>;
    /// Marks every `running` crawl failed and returns their ids. For a single process whose
    /// frontier lives in memory: after a restart nothing is left to finish those crawls.
    /// Shared stores keep the default, because another replica may still be working on them.
    async fn interrupt_running(&self) -> Result<Vec<String>, ControlError> {
        Ok(Vec::new())
    }
}

#[cfg(any(test, feature = "local"))]
pub struct SqliteJobs {
    conn: Arc<Mutex<Connection>>,
}

#[cfg(any(test, feature = "local"))]
impl SqliteJobs {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path).map_err(std::io::Error::other)?;
        conn.execute_batch(SCHEMA).map_err(std::io::Error::other)?;
        migrate(&conn).map_err(std::io::Error::other)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(std::io::Error::other)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }
}

#[cfg(any(test, feature = "local"))]
#[async_trait]
impl JobStore for SqliteJobs {
    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let header = header.clone();
        spawn(move || {
            let conn = lock(&conn)?;
            conn.execute(
                "INSERT INTO crawls (id, tenant, status, idempotency_key, webhook_url, payload_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    header.id,
                    header.tenant,
                    header.status,
                    header.idempotency_key,
                    header.webhook_url,
                    header.payload_json,
                    now_secs()
                ],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare("SELECT id, tenant, status, idempotency_key, webhook_url, payload_json, created_at, webhook_result FROM crawls WHERE id = ?1")
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let mut rows = stmt
                .query_map(params![id], read_header)
                .map_err(|err| ControlError::msg(err.to_string()))?;
            match rows.next() {
                Some(row) => row.map_err(|err| ControlError::msg(err.to_string())).map(Some),
                None => Ok(None),
            }
        })
        .await
    }

    async fn find_idempotency(
        &self,
        tenant: &str,
        key: &str,
    ) -> Result<Option<String>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let tenant = tenant.to_string();
        let key = key.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare("SELECT id FROM crawls WHERE tenant = ?1 AND idempotency_key = ?2")
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let mut rows = stmt
                .query_map(params![tenant, key], |row| row.get::<_, String>(0))
                .map_err(|err| ControlError::msg(err.to_string()))?;
            match rows.next() {
                Some(row) => row
                    .map(Some)
                    .map_err(|err| ControlError::msg(err.to_string())),
                None => Ok(None),
            }
        })
        .await
    }

    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        let status = status.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            conn.execute(
                "UPDATE crawls SET status = ?2 WHERE id = ?1",
                params![id, status],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn set_payload(&self, id: &str, payload_json: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        let payload_json = payload_json.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            conn.execute(
                "UPDATE crawls SET payload_json = ?2 WHERE id = ?1",
                params![id, payload_json],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn append_page(
        &self,
        crawl_id: &str,
        body: &serde_json::Value,
    ) -> Result<i64, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let body = body.to_string();
        spawn(move || append_seq(&conn, "pages", &crawl_id, &body)).await
    }

    async fn append_page_once(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
    ) -> Result<PageWrite, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        let body = body.to_string();
        spawn(move || {
            let mut conn = lock(&conn)?;
            let tx = conn
                .transaction()
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let existing: Option<i64> = tx
                .query_row(
                    "SELECT seq FROM page_items WHERE crawl_id = ?1 AND item_id = ?2",
                    params![crawl_id, item_id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|err| ControlError::msg(err.to_string()))?;
            if let Some(seq) = existing {
                return Ok(PageWrite {
                    seq,
                    created: false,
                });
            }
            let seq: i64 = tx
                .query_row(
                    "SELECT COALESCE(MAX(seq), 0) + 1 FROM pages WHERE crawl_id = ?1",
                    params![crawl_id],
                    |row| row.get(0),
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            tx.execute(
                "INSERT INTO pages (crawl_id, seq, body_json) VALUES (?1, ?2, ?3)",
                params![crawl_id, seq, body],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            tx.execute(
                "INSERT INTO page_items (crawl_id, item_id, seq) VALUES (?1, ?2, ?3)",
                params![crawl_id, item_id, seq],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            tx.commit()
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(PageWrite { seq, created: true })
        })
        .await
    }

    async fn list_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare(
                    "SELECT seq, body_json FROM pages WHERE crawl_id = ?1 AND seq > ?2 ORDER BY seq LIMIT ?3",
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let rows = stmt
                .query_map(params![crawl_id, after, limit.max(1)], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let mut pages = Vec::new();
            for row in rows {
                let (seq, json) = row.map_err(|err| ControlError::msg(err.to_string()))?;
                let body = serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                pages.push(StoredPage { seq, body });
            }
            Ok(pages)
        })
        .await
    }

    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
    ) -> Result<CrawlEvent, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let mut stored = body.clone();
        if let Some(map) = stored.as_object_mut() {
            map.insert("kind".into(), serde_json::Value::String(kind.to_string()));
        }
        let json = stored.to_string();
        let kind = kind.to_string();
        spawn(move || {
            let seq = append_seq(&conn, "events", &crawl_id, &json)?;
            Ok(CrawlEvent {
                seq,
                kind,
                body: serde_json::from_str(&json).unwrap_or(serde_json::Value::Null),
            })
        })
        .await
    }

    async fn events_after(
        &self,
        crawl_id: &str,
        after: i64,
    ) -> Result<Vec<CrawlEvent>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare(
                    "SELECT seq, body_json FROM events WHERE crawl_id = ?1 AND seq > ?2 ORDER BY seq",
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let rows = stmt
                .query_map(params![crawl_id, after], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let mut events = Vec::new();
            for row in rows {
                let (seq, json) = row.map_err(|err| ControlError::msg(err.to_string()))?;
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
        .await
    }

    async fn set_page_limit(&self, id: &str, page_limit: i64) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            conn.execute(
                "UPDATE crawls SET page_limit = ?2 WHERE id = ?1",
                params![id, page_limit.max(0)],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare("SELECT remaining, enqueued, page_limit FROM crawls WHERE id = ?1")
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let mut rows = stmt
                .query_map(params![id], |row| {
                    Ok(CrawlProgress {
                        remaining: row.get(0)?,
                        enqueued: row.get(1)?,
                        page_limit: row.get(2)?,
                    })
                })
                .map_err(|err| ControlError::msg(err.to_string()))?;
            match rows.next() {
                Some(row) => row
                    .map(Some)
                    .map_err(|err| ControlError::msg(err.to_string())),
                None => Ok(None),
            }
        })
        .await
    }

    async fn reserve(&self, crawl_id: &str, urls: &[String]) -> Result<Vec<String>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let urls = urls.to_vec();
        spawn(move || {
            let conn = lock(&conn)?;
            reserve_tx(&conn, &crawl_id, &urls)
        })
        .await
    }

    async fn item_finished(&self, crawl_id: &str, item_id: &str) -> Result<bool, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let found: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM finished WHERE crawl_id = ?1 AND item_id = ?2",
                    params![crawl_id, item_id],
                    |row| row.get(0),
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(found > 0)
        })
        .await
    }

    async fn finish_item(&self, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            finish_tx(&conn, &crawl_id, &item_id)
        })
        .await
    }

    async fn release_item(&self, crawl_id: &str, item_id: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let item_id = item_id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            conn.execute(
                "INSERT OR IGNORE INTO finished (crawl_id, item_id) VALUES (?1, ?2)",
                params![crawl_id, item_id],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
    }

    async fn tenant_crawl_ids(&self, tenant: &str) -> Result<Vec<String>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let tenant = tenant.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare("SELECT id FROM crawls WHERE tenant = ?1")
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let rows = stmt
                .query_map(params![tenant], |row| row.get::<_, String>(0))
                .map_err(|err| ControlError::msg(err.to_string()))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|err| ControlError::msg(err.to_string()))
        })
        .await
    }

    async fn delete_crawl(&self, id: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            for sql in [
                "DELETE FROM pages WHERE crawl_id = ?1",
                "DELETE FROM page_items WHERE crawl_id = ?1",
                "DELETE FROM events WHERE crawl_id = ?1",
                "DELETE FROM seen WHERE crawl_id = ?1",
                "DELETE FROM finished WHERE crawl_id = ?1",
                "DELETE FROM crawls WHERE id = ?1",
            ] {
                conn.execute(sql, params![id])
                    .map_err(|err| ControlError::msg(err.to_string()))?;
            }
            Ok(())
        })
        .await
    }

    async fn list_for_tenant(
        &self,
        tenant: &str,
        limit: i64,
    ) -> Result<Vec<CrawlSummary>, ControlError> {
        let conn = Arc::clone(&self.conn);
        let tenant = tenant.to_string();
        let limit = limit.clamp(1, 50);
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare(
                    "SELECT id, status, created_at, remaining, enqueued, page_limit, webhook_url, webhook_result
                     FROM crawls WHERE tenant = ?1
                     ORDER BY created_at DESC, id DESC
                     LIMIT ?2",
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let rows = stmt
                .query_map(params![tenant, limit], read_summary)
                .map_err(|err| ControlError::msg(err.to_string()))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|err| ControlError::msg(err.to_string()))
        })
        .await
    }

    async fn interrupt_running(&self) -> Result<Vec<String>, ControlError> {
        let conn = Arc::clone(&self.conn);
        spawn(move || {
            let conn = lock(&conn)?;
            let mut stmt = conn
                .prepare(
                    "UPDATE crawls SET status = 'failed' WHERE status = 'running' RETURNING id",
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|err| ControlError::msg(err.to_string()))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|err| ControlError::msg(err.to_string()))
        })
        .await
    }

    async fn set_webhook_result(&self, id: &str, result: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let id = id.to_string();
        let result = result.to_string();
        spawn(move || {
            let conn = lock(&conn)?;
            let changed = conn
                .execute(
                    "UPDATE crawls SET webhook_result = ?1 WHERE id = ?2",
                    params![result, id],
                )
                .map_err(|err| ControlError::msg(err.to_string()))?;
            if changed == 0 {
                return Err(ControlError::msg("crawl not found"));
            }
            Ok(())
        })
        .await
    }
}

#[cfg(any(test, feature = "local"))]
fn append_seq(
    conn: &Mutex<Connection>,
    table: &str,
    crawl_id: &str,
    body: &str,
) -> Result<i64, ControlError> {
    let conn = lock(conn)?;
    let sql = format!("SELECT COALESCE(MAX(seq), 0) + 1 FROM {table} WHERE crawl_id = ?1");
    let seq: i64 = conn
        .query_row(&sql, params![crawl_id], |row| row.get(0))
        .map_err(|err| ControlError::msg(err.to_string()))?;
    let insert = format!("INSERT INTO {table} (crawl_id, seq, body_json) VALUES (?1, ?2, ?3)");
    conn.execute(&insert, params![crawl_id, seq, body])
        .map_err(|err| ControlError::msg(err.to_string()))?;
    Ok(seq)
}

#[cfg(any(test, feature = "local"))]
fn read_header(row: &rusqlite::Row<'_>) -> rusqlite::Result<CrawlHeader> {
    Ok(CrawlHeader {
        id: row.get(0)?,
        tenant: row.get(1)?,
        status: row.get(2)?,
        idempotency_key: row.get(3)?,
        webhook_url: row.get(4)?,
        payload_json: row.get(5)?,
        created_at: row.get(6)?,
        webhook_result: row.get(7)?,
    })
}

#[cfg(any(test, feature = "local"))]
fn read_summary(row: &rusqlite::Row<'_>) -> rusqlite::Result<CrawlSummary> {
    Ok(CrawlSummary {
        id: row.get(0)?,
        status: row.get(1)?,
        created_at: row.get(2)?,
        remaining: row.get(3)?,
        enqueued: row.get(4)?,
        page_limit: row.get(5)?,
        webhook_url: row.get(6)?,
        webhook_result: row.get(7)?,
    })
}

#[cfg(any(test, feature = "local"))]
fn lock(conn: &Mutex<Connection>) -> Result<std::sync::MutexGuard<'_, Connection>, ControlError> {
    conn.lock()
        .map_err(|_| ControlError::msg("job store lock poisoned"))
}

#[cfg(any(test, feature = "local"))]
async fn spawn<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ControlError> + Send + 'static,
) -> Result<T, ControlError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
}

#[cfg(any(test, feature = "local"))]
fn migrate(conn: &Connection) -> rusqlite::Result<()> {
    for (name, ddl) in [
        (
            "remaining",
            "ALTER TABLE crawls ADD COLUMN remaining INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "enqueued",
            "ALTER TABLE crawls ADD COLUMN enqueued INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "page_limit",
            "ALTER TABLE crawls ADD COLUMN page_limit INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "webhook_result",
            "ALTER TABLE crawls ADD COLUMN webhook_result TEXT",
        ),
    ] {
        if !column_exists(conn, name)? {
            conn.execute(ddl, [])?;
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "local"))]
fn column_exists(conn: &Connection, column: &str) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare("PRAGMA table_info(crawls)")?;
    let names = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for name in names {
        if name? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(any(test, feature = "local"))]
fn reserve_tx(
    conn: &Connection,
    crawl_id: &str,
    urls: &[String],
) -> Result<Vec<String>, ControlError> {
    let tx = conn
        .unchecked_transaction()
        .map_err(|err| ControlError::msg(err.to_string()))?;
    let row = tx
        .query_row(
            "SELECT status, enqueued, page_limit FROM crawls WHERE id = ?1",
            params![crawl_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .map_err(|err| ControlError::msg(err.to_string()))?;
    if row.0 != "running" {
        tx.commit()
            .map_err(|err| ControlError::msg(err.to_string()))?;
        return Ok(Vec::new());
    }
    let room = row.2.saturating_sub(row.1).max(0) as usize;
    let mut accepted = Vec::new();
    for url in urls {
        if accepted.len() >= room {
            break;
        }
        let inserted = tx
            .execute(
                "INSERT OR IGNORE INTO seen (crawl_id, url) VALUES (?1, ?2)",
                params![crawl_id, url],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
        if inserted == 1 {
            accepted.push(url.clone());
        }
    }
    let added = accepted.len() as i64;
    if added > 0 {
        tx.execute(
            "UPDATE crawls SET enqueued = enqueued + ?2, remaining = remaining + ?2 WHERE id = ?1",
            params![crawl_id, added],
        )
        .map_err(|err| ControlError::msg(err.to_string()))?;
    }
    tx.commit()
        .map_err(|err| ControlError::msg(err.to_string()))?;
    Ok(accepted)
}

#[cfg(any(test, feature = "local"))]
fn finish_tx(conn: &Connection, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError> {
    let tx = conn
        .unchecked_transaction()
        .map_err(|err| ControlError::msg(err.to_string()))?;
    let inserted = tx
        .execute(
            "INSERT OR IGNORE INTO finished (crawl_id, item_id) VALUES (?1, ?2)",
            params![crawl_id, item_id],
        )
        .map_err(|err| ControlError::msg(err.to_string()))?;
    if inserted == 0 {
        let remaining = tx
            .query_row(
                "SELECT remaining FROM crawls WHERE id = ?1",
                params![crawl_id],
                |row| row.get(0),
            )
            .unwrap_or(0);
        tx.commit()
            .map_err(|err| ControlError::msg(err.to_string()))?;
        return Ok(ItemFinish {
            applied: false,
            remaining,
            done: false,
        });
    }
    tx.execute(
        "UPDATE crawls SET remaining = remaining - 1 WHERE id = ?1 AND remaining > 0",
        params![crawl_id],
    )
    .map_err(|err| ControlError::msg(err.to_string()))?;
    let (remaining, status): (i64, String) = tx
        .query_row(
            "SELECT remaining, status FROM crawls WHERE id = ?1",
            params![crawl_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|err| ControlError::msg(err.to_string()))?;
    let done = remaining == 0 && status == "running";
    if done {
        tx.execute(
            "UPDATE crawls SET status = 'done' WHERE id = ?1 AND status = 'running'",
            params![crawl_id],
        )
        .map_err(|err| ControlError::msg(err.to_string()))?;
    }
    tx.commit()
        .map_err(|err| ControlError::msg(err.to_string()))?;
    Ok(ItemFinish {
        applied: true,
        remaining,
        done,
    })
}

#[cfg(any(test, feature = "local"))]
fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn running(id: &str) -> CrawlHeader {
        CrawlHeader {
            id: id.into(),
            tenant: "acme".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "null".into(),
            created_at: 0,
            webhook_result: None,
        }
    }

    #[tokio::test]
    async fn a_redelivered_item_writes_its_page_once() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        jobs.insert(&running("c1")).await.unwrap();
        let body = serde_json::json!({"url": "https://example.com/a"});
        let first = jobs.append_page_once("c1", "item-a", &body).await.unwrap();
        let again = jobs.append_page_once("c1", "item-a", &body).await.unwrap();
        let other = jobs.append_page_once("c1", "item-b", &body).await.unwrap();
        assert_eq!(
            first,
            PageWrite {
                seq: 1,
                created: true
            }
        );
        assert_eq!(
            again,
            PageWrite {
                seq: 1,
                created: false
            }
        );
        assert_eq!(
            other,
            PageWrite {
                seq: 2,
                created: true
            }
        );
        assert_eq!(jobs.list_pages("c1", 0, 10).await.unwrap().len(), 2);
        jobs.delete_crawl("c1").await.unwrap();
        jobs.insert(&running("c1")).await.unwrap();
        let fresh = jobs.append_page_once("c1", "item-a", &body).await.unwrap();
        assert!(
            fresh.created,
            "deleting a crawl forgets which items wrote a page"
        );
    }

    #[tokio::test]
    async fn restart_fails_only_the_running_crawls() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        jobs.insert(&running("live")).await.unwrap();
        jobs.insert(&running("done")).await.unwrap();
        jobs.set_status("done", "done").await.unwrap();
        let interrupted = jobs.interrupt_running().await.unwrap();
        assert_eq!(interrupted, vec!["live".to_string()]);
        assert_eq!(jobs.get("live").await.unwrap().unwrap().status, "failed");
        assert_eq!(jobs.get("done").await.unwrap().unwrap().status, "done");
        assert!(jobs.interrupt_running().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn idempotency_pages_and_events_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        let header = CrawlHeader {
            id: "c1".into(),
            tenant: "acme".into(),
            status: "running".into(),
            idempotency_key: Some("key-1".into()),
            webhook_url: None,
            payload_json: "null".into(),
            created_at: 0,
            webhook_result: None,
        };
        jobs.insert(&header).await.unwrap();
        assert_eq!(
            jobs.find_idempotency("acme", "key-1")
                .await
                .unwrap()
                .as_deref(),
            Some("c1")
        );
        let seq = jobs
            .append_page("c1", &serde_json::json!({"url": "https://example.com"}))
            .await
            .unwrap();
        assert_eq!(seq, 1);
        let event = jobs
            .append_event(
                "c1",
                "page",
                &serde_json::json!({"url": "https://example.com"}),
            )
            .await
            .unwrap();
        assert_eq!(event.seq, 1);
        jobs.set_status("c1", "done").await.unwrap();
        let loaded = jobs.get("c1").await.unwrap().unwrap();
        assert_eq!(loaded.status, "done");
        assert_eq!(jobs.list_pages("c1", 0, 10).await.unwrap().len(), 1);
        assert_eq!(jobs.events_after("c1", 0).await.unwrap()[0].kind, "page");
    }

    #[tokio::test]
    async fn reserve_stops_at_the_budget_and_finish_is_once() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        jobs.insert(&CrawlHeader {
            id: "c1".into(),
            tenant: "acme".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
        jobs.set_page_limit("c1", 2).await.unwrap();
        let accepted = jobs
            .reserve(
                "c1",
                &[
                    "https://example.com/a".into(),
                    "https://example.com/a".into(),
                    "https://example.com/b".into(),
                    "https://example.com/c".into(),
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            accepted,
            vec![
                "https://example.com/a".to_string(),
                "https://example.com/b".to_string()
            ]
        );
        let again = jobs
            .reserve("c1", &["https://example.com/b".into()])
            .await
            .unwrap();
        assert!(again.is_empty());
        let progress = jobs.progress("c1").await.unwrap().unwrap();
        assert_eq!(progress.remaining, 2);
        assert_eq!(progress.enqueued, 2);
        let first = jobs.finish_item("c1", "item-a").await.unwrap();
        assert!(first.applied);
        assert!(!first.done);
        let repeat = jobs.finish_item("c1", "item-a").await.unwrap();
        assert!(!repeat.applied);
        let last = jobs.finish_item("c1", "item-b").await.unwrap();
        assert!(last.done);
        assert_eq!(last.remaining, 0);
        assert_eq!(jobs.get("c1").await.unwrap().unwrap().status, "done");
        assert!(
            jobs.reserve("c1", &["https://example.com/d".into()])
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn release_keeps_the_remaining_count() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        jobs.insert(&CrawlHeader {
            id: "c1".into(),
            tenant: "acme".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
        jobs.set_page_limit("c1", 1).await.unwrap();
        jobs.reserve("c1", &["https://example.com/a".into()])
            .await
            .unwrap();
        jobs.release_item("c1", "http-item").await.unwrap();
        assert!(jobs.item_finished("c1", "http-item").await.unwrap());
        let progress = jobs.progress("c1").await.unwrap().unwrap();
        assert_eq!(progress.remaining, 1);
        assert_eq!(jobs.get("c1").await.unwrap().unwrap().status, "running");
        let done = jobs.finish_item("c1", "browser-item").await.unwrap();
        assert!(done.done);
        assert_eq!(done.remaining, 0);
    }

    #[tokio::test]
    async fn list_is_newest_first_for_one_tenant_and_keeps_webhook_result() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = SqliteJobs::open(dir.path().join("jobs.sqlite")).unwrap();
        for (id, tenant) in [("older", "acme"), ("newer", "acme"), ("other", "beta")] {
            jobs.insert(&CrawlHeader {
                id: id.into(),
                tenant: tenant.into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: Some("https://example.com/hook".into()),
                payload_json: "null".into(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        }
        jobs.set_webhook_result("newer", "webhook status 500")
            .await
            .unwrap();
        let listed = jobs.list_for_tenant("acme", 50).await.unwrap();
        assert_eq!(
            listed.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            vec!["newer", "older"]
        );
        assert_eq!(
            listed[0].webhook_result.as_deref(),
            Some("webhook status 500")
        );
        assert_eq!(
            listed[0].webhook_url.as_deref(),
            Some("https://example.com/hook")
        );
        assert_eq!(jobs.get("newer").await.unwrap().unwrap().status, "running");
        assert!(jobs.list_for_tenant("beta", 1).await.unwrap().len() == 1);
        assert!(
            jobs.list_for_tenant("missing", 50)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
