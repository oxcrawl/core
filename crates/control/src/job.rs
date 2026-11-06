use crate::error::ControlError;
use async_trait::async_trait;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CrawlHeader {
    pub id: String,
    pub tenant: String,
    pub status: String,
    pub idempotency_key: Option<String>,
    pub webhook_url: Option<String>,
    pub payload_json: String,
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

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS crawls (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    status TEXT NOT NULL,
    idempotency_key TEXT,
    webhook_url TEXT,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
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
CREATE TABLE IF NOT EXISTS events (
    crawl_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    body_json TEXT NOT NULL,
    PRIMARY KEY (crawl_id, seq)
);
";

#[async_trait]
pub trait JobStore: Send + Sync {
    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError>;
    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError>;
    async fn find_idempotency(&self, tenant: &str, key: &str) -> Result<Option<String>, ControlError>;
    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError>;
    async fn set_payload(&self, id: &str, payload_json: &str) -> Result<(), ControlError>;
    async fn append_page(&self, crawl_id: &str, body: &serde_json::Value) -> Result<i64, ControlError>;
    async fn list_pages(&self, crawl_id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, ControlError>;
    async fn append_event(&self, crawl_id: &str, kind: &str, body: &serde_json::Value) -> Result<CrawlEvent, ControlError>;
    async fn events_after(&self, crawl_id: &str, after: i64) -> Result<Vec<CrawlEvent>, ControlError>;
}

pub struct SqliteJobs {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteJobs {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path).map_err(std::io::Error::other)?;
        conn.execute_batch(SCHEMA).map_err(std::io::Error::other)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(std::io::Error::other)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }
}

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
                .prepare("SELECT id, tenant, status, idempotency_key, webhook_url, payload_json FROM crawls WHERE id = ?1")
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

    async fn find_idempotency(&self, tenant: &str, key: &str) -> Result<Option<String>, ControlError> {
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
                Some(row) => row.map(Some).map_err(|err| ControlError::msg(err.to_string())),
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
            conn.execute("UPDATE crawls SET status = ?2 WHERE id = ?1", params![id, status])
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

    async fn append_page(&self, crawl_id: &str, body: &serde_json::Value) -> Result<i64, ControlError> {
        let conn = Arc::clone(&self.conn);
        let crawl_id = crawl_id.to_string();
        let body = body.to_string();
        spawn(move || append_seq(&conn, "pages", &crawl_id, &body)).await
    }

    async fn list_pages(&self, crawl_id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, ControlError> {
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

    async fn events_after(&self, crawl_id: &str, after: i64) -> Result<Vec<CrawlEvent>, ControlError> {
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
}

fn append_seq(conn: &Mutex<Connection>, table: &str, crawl_id: &str, body: &str) -> Result<i64, ControlError> {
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

fn read_header(row: &rusqlite::Row<'_>) -> rusqlite::Result<CrawlHeader> {
    Ok(CrawlHeader {
        id: row.get(0)?,
        tenant: row.get(1)?,
        status: row.get(2)?,
        idempotency_key: row.get(3)?,
        webhook_url: row.get(4)?,
        payload_json: row.get(5)?,
    })
}

fn lock(conn: &Mutex<Connection>) -> Result<std::sync::MutexGuard<'_, Connection>, ControlError> {
    conn.lock().map_err(|_| ControlError::msg("job store lock poisoned"))
}

async fn spawn<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ControlError> + Send + 'static,
) -> Result<T, ControlError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        };
        jobs.insert(&header).await.unwrap();
        assert_eq!(jobs.find_idempotency("acme", "key-1").await.unwrap().as_deref(), Some("c1"));
        let seq = jobs
            .append_page("c1", &serde_json::json!({"url": "https://example.com"}))
            .await
            .unwrap();
        assert_eq!(seq, 1);
        let event = jobs
            .append_event("c1", "page", &serde_json::json!({"url": "https://example.com"}))
            .await
            .unwrap();
        assert_eq!(event.seq, 1);
        jobs.set_status("c1", "done").await.unwrap();
        let loaded = jobs.get("c1").await.unwrap().unwrap();
        assert_eq!(loaded.status, "done");
        assert_eq!(jobs.list_pages("c1", 0, 10).await.unwrap().len(), 1);
        assert_eq!(jobs.events_after("c1", 0).await.unwrap()[0].kind, "page");
    }
}
