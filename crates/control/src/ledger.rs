//! Daily usage counters. Crawl rows, pages, and the frontier do not read this.

use crate::error::ControlError;
use crate::job::today;
use async_trait::async_trait;
use rusqlite::{params, Connection};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[async_trait]
pub trait UsageLedger: Send + Sync {
    async fn add(
        &self,
        tenant: &str,
        pages: i64,
        browser_pages: i64,
        artifact_bytes: i64,
        llm_calls: i64,
    ) -> Result<(), ControlError>;

    async fn delete_tenant(&self, tenant: &str) -> Result<(), ControlError>;
}

pub struct SqliteLedger {
    conn: Arc<Mutex<Connection>>,
}

impl SqliteLedger {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path).map_err(std::io::Error::other)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS usage (
                tenant TEXT NOT NULL,
                day TEXT NOT NULL,
                pages INTEGER NOT NULL DEFAULT 0,
                browser_pages INTEGER NOT NULL DEFAULT 0,
                artifact_bytes INTEGER NOT NULL DEFAULT 0,
                llm_calls INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (tenant, day)
            );",
        )
        .map_err(std::io::Error::other)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }
}

#[async_trait]
impl UsageLedger for SqliteLedger {
    async fn add(
        &self,
        tenant: &str,
        pages: i64,
        browser_pages: i64,
        artifact_bytes: i64,
        llm_calls: i64,
    ) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let tenant = tenant.to_string();
        let day = today();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().map_err(|_| ControlError::msg("usage ledger lock poisoned"))?;
            conn.execute(
                "INSERT INTO usage (tenant, day, pages, browser_pages, artifact_bytes, llm_calls)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(tenant, day) DO UPDATE SET
                    pages = pages + excluded.pages,
                    browser_pages = browser_pages + excluded.browser_pages,
                    artifact_bytes = artifact_bytes + excluded.artifact_bytes,
                    llm_calls = llm_calls + excluded.llm_calls",
                params![tenant, day, pages, browser_pages, artifact_bytes, llm_calls],
            )
            .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
    }

    async fn delete_tenant(&self, tenant: &str) -> Result<(), ControlError> {
        let conn = Arc::clone(&self.conn);
        let tenant = tenant.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = conn.lock().map_err(|_| ControlError::msg("usage ledger lock poisoned"))?;
            conn.execute("DELETE FROM usage WHERE tenant = ?1", params![tenant])
                .map_err(|err| ControlError::msg(err.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn totals_add_and_delete_by_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = SqliteLedger::open(dir.path().join("billing.sqlite")).unwrap();
        ledger.add("acme", 1, 0, 10, 0).await.unwrap();
        ledger.add("acme", 2, 1, 5, 1).await.unwrap();
        ledger.add("other", 1, 0, 0, 0).await.unwrap();
        let conn = ledger.conn.lock().unwrap();
        let pages: i64 = conn
            .query_row("SELECT pages FROM usage WHERE tenant = 'acme'", [], |row| row.get(0))
            .unwrap();
        drop(conn);
        assert_eq!(pages, 3);
        ledger.delete_tenant("acme").await.unwrap();
        let conn = ledger.conn.lock().unwrap();
        let left: i64 = conn.query_row("SELECT COUNT(*) FROM usage", [], |row| row.get(0)).unwrap();
        assert_eq!(left, 1);
    }
}
