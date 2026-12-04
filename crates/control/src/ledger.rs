//! Daily usage counters. Crawl rows, pages, and the frontier do not read this.

use crate::error::ControlError;
use async_trait::async_trait;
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

#[cfg(any(test, feature = "local"))]
pub struct PostgresLedger {
    db: crate::local_postgres::LocalPostgres,
}

#[cfg(any(test, feature = "local"))]
impl PostgresLedger {
    pub async fn open(dsn: &str) -> std::io::Result<Self> {
        let db = crate::local_postgres::LocalPostgres::connect(dsn).await?;
        Self::initialize(db).await
    }

    async fn initialize(db: crate::local_postgres::LocalPostgres) -> std::io::Result<Self> {
        db.client
            .lock()
            .await
            .batch_execute(include_str!("postgres_usage.sql"))
            .await
            .map_err(std::io::Error::other)?;
        Ok(Self { db })
    }
}

#[cfg(any(test, feature = "local"))]
#[async_trait]
impl UsageLedger for PostgresLedger {
    async fn add(
        &self,
        tenant: &str,
        pages: i64,
        browser_pages: i64,
        artifact_bytes: i64,
        llm_calls: i64,
    ) -> Result<(), ControlError> {
        let tenant = tenant.to_owned();
        self.db
            .run(move |client| async move {
                client.lock().await.execute(
                "INSERT INTO usage (tenant, day, pages, browser_pages, artifact_bytes, llm_calls)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT(tenant, day) DO UPDATE SET
                pages = usage.pages + excluded.pages,
                browser_pages = usage.browser_pages + excluded.browser_pages,
                artifact_bytes = usage.artifact_bytes + excluded.artifact_bytes,
                llm_calls = usage.llm_calls + excluded.llm_calls",
                &[
                    &tenant,
                    &today(),
                    &pages,
                    &browser_pages,
                    &artifact_bytes,
                    &llm_calls,
                ],
            )
            .await.map(drop)
            })
            .await
    }

    async fn delete_tenant(&self, tenant: &str) -> Result<(), ControlError> {
        let tenant = tenant.to_owned();
        self.db
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .execute("DELETE FROM usage WHERE tenant = $1", &[&tenant])
                    .await
                    .map(drop)
            })
            .await
    }
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) fn today() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let days = (secs / 86_400) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL fixture via OXCRAWL_TEST_POSTGRES"]
    async fn totals_add_and_delete_by_tenant() {
        let (db, _) = crate::local_postgres::LocalPostgres::test_fixture().await;
        let ledger = PostgresLedger::initialize(db).await.unwrap();
        let tenant = uuid::Uuid::new_v4().to_string();
        let other = uuid::Uuid::new_v4().to_string();
        let (a, b) = tokio::join!(
            ledger.add(&tenant, 1, 0, 10, 0),
            ledger.add(&tenant, 2, 1, 5, 1)
        );
        a.unwrap();
        b.unwrap();
        ledger.add(&other, 1, 0, 0, 0).await.unwrap();
        let row = ledger
            .db
            .client
            .lock()
            .await
            .query_one("SELECT pages FROM usage WHERE tenant = $1", &[&tenant])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), 3);
        ledger.delete_tenant(&tenant).await.unwrap();
        let rows = ledger
            .db
            .client
            .lock()
            .await
            .query(
                "SELECT tenant FROM usage WHERE tenant IN ($1, $2)",
                &[&tenant, &other],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, String>(0), other);
        ledger.delete_tenant(&other).await.unwrap();
    }
}
