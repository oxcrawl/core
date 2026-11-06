use crate::error::ControlError;
use crate::job::{CrawlEvent, CrawlHeader, JobStore, StoredPage};
use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio_postgres::Client;

pub struct PostgresJobs {
    client: Mutex<Client>,
}

impl PostgresJobs {
    pub async fn connect(url: &str) -> Result<Self, ControlError> {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::warn!(%err, "postgres connection closed");
            }
        });
        client
            .batch_execute(
                "CREATE TABLE IF NOT EXISTS crawls (
                    id TEXT PRIMARY KEY,
                    tenant TEXT NOT NULL,
                    status TEXT NOT NULL,
                    idempotency_key TEXT,
                    webhook_url TEXT,
                    payload_json TEXT NOT NULL,
                    created_at BIGINT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS crawls_idem
                    ON crawls(tenant, idempotency_key)
                    WHERE idempotency_key IS NOT NULL;
                CREATE TABLE IF NOT EXISTS pages (
                    crawl_id TEXT NOT NULL,
                    seq BIGINT NOT NULL,
                    body_json TEXT NOT NULL,
                    PRIMARY KEY (crawl_id, seq)
                );
                CREATE TABLE IF NOT EXISTS events (
                    crawl_id TEXT NOT NULL,
                    seq BIGINT NOT NULL,
                    body_json TEXT NOT NULL,
                    PRIMARY KEY (crawl_id, seq)
                );",
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            client: Mutex::new(client),
        })
    }
}

#[async_trait]
impl JobStore for PostgresJobs {
    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError> {
        let client = self.client.lock().await;
        client
            .execute(
                "INSERT INTO crawls (id, tenant, status, idempotency_key, webhook_url, payload_json, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &header.id,
                    &header.tenant,
                    &header.status,
                    &header.idempotency_key,
                    &header.webhook_url,
                    &header.payload_json,
                    &now_secs(),
                ],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError> {
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                "SELECT id, tenant, status, idempotency_key, webhook_url, payload_json FROM crawls WHERE id = $1",
                &[&id],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(row.map(header_from_row))
    }

    async fn find_idempotency(&self, tenant: &str, key: &str) -> Result<Option<String>, ControlError> {
        let client = self.client.lock().await;
        let row = client
            .query_opt(
                "SELECT id FROM crawls WHERE tenant = $1 AND idempotency_key = $2",
                &[&tenant, &key],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(row.map(|row| row.get(0)))
    }

    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError> {
        let client = self.client.lock().await;
        client
            .execute("UPDATE crawls SET status = $2 WHERE id = $1", &[&id, &status])
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn set_payload(&self, id: &str, payload_json: &str) -> Result<(), ControlError> {
        let client = self.client.lock().await;
        client
            .execute(
                "UPDATE crawls SET payload_json = $2 WHERE id = $1",
                &[&id, &payload_json],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn append_page(&self, crawl_id: &str, body: &serde_json::Value) -> Result<i64, ControlError> {
        let json = body.to_string();
        let client = self.client.lock().await;
        let row = client
            .query_one(
                "INSERT INTO pages (crawl_id, seq, body_json)
                 VALUES ($1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM pages WHERE crawl_id = $1), $2)
                 RETURNING seq",
                &[&crawl_id, &json],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(row.get(0))
    }

    async fn list_pages(&self, crawl_id: &str, after: i64, limit: i64) -> Result<Vec<StoredPage>, ControlError> {
        let client = self.client.lock().await;
        let rows = client
            .query(
                "SELECT seq, body_json FROM pages WHERE crawl_id = $1 AND seq > $2 ORDER BY seq LIMIT $3",
                &[&crawl_id, &after, &limit.max(1)],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let json: String = row.get(1);
                StoredPage {
                    seq: row.get(0),
                    body: serde_json::from_str(&json).unwrap_or(serde_json::Value::Null),
                }
            })
            .collect())
    }

    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &serde_json::Value,
    ) -> Result<CrawlEvent, ControlError> {
        let mut stored = body.clone();
        if let Some(map) = stored.as_object_mut() {
            map.insert("kind".into(), serde_json::Value::String(kind.to_string()));
        }
        let json = stored.to_string();
        let client = self.client.lock().await;
        let row = client
            .query_one(
                "INSERT INTO events (crawl_id, seq, body_json)
                 VALUES ($1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE crawl_id = $1), $2)
                 RETURNING seq",
                &[&crawl_id, &json],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(CrawlEvent {
            seq: row.get(0),
            kind: kind.to_string(),
            body: serde_json::from_str(&json).unwrap_or(serde_json::Value::Null),
        })
    }

    async fn events_after(&self, crawl_id: &str, after: i64) -> Result<Vec<CrawlEvent>, ControlError> {
        let client = self.client.lock().await;
        let rows = client
            .query(
                "SELECT seq, body_json FROM events WHERE crawl_id = $1 AND seq > $2 ORDER BY seq",
                &[&crawl_id, &after],
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let json: String = row.get(1);
                let body: serde_json::Value =
                    serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
                let kind = body
                    .get("kind")
                    .and_then(|value| value.as_str())
                    .unwrap_or("event")
                    .to_string();
                CrawlEvent {
                    seq: row.get(0),
                    kind,
                    body,
                }
            })
            .collect())
    }
}

fn header_from_row(row: tokio_postgres::Row) -> CrawlHeader {
    CrawlHeader {
        id: row.get(0),
        tenant: row.get(1),
        status: row.get(2),
        idempotency_key: row.get(3),
        webhook_url: row.get(4),
        payload_json: row.get(5),
    }
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}
