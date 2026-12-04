//! PostgreSQL job state for the optional single-process local control plane.
use crate::{
    ControlError, CrawlEvent, CrawlHeader, CrawlListingScope, CrawlProgress, CrawlSummary,
    EventWindow, ItemFinish, JobStore, PageWrite, StoredPage, job::MAX_EVENT_SCAN_ROWS,
    local_postgres::LocalPostgres,
};
use async_trait::async_trait;
use serde_json::Value;
use tokio_postgres::{Row, Transaction, types::ToSql};

const SCHEMA: &str = include_str!("postgres_jobs.sql");

pub struct PostgresJobs(LocalPostgres);

impl PostgresJobs {
    pub async fn open(dsn: &str) -> std::io::Result<Self> {
        let db = LocalPostgres::connect(dsn).await?;
        initialize(&db).await.map_err(std::io::Error::other)?;
        Ok(Self(db))
    }

    #[cfg(any(test, feature = "postgres-test-fixtures"))]
    pub async fn test_fixture() -> Self {
        let (db, _) = LocalPostgres::test_fixture().await;
        initialize(&db).await.expect("fixture job tables");
        Self(db)
    }

    #[cfg(feature = "postgres-test-fixtures")]
    pub async fn test_hide_job_schema(&self) {
        self.0
            .client
            .lock()
            .await
            .batch_execute("SET search_path TO pg_catalog")
            .await
            .expect("hide isolated fixture job tables");
    }

    #[cfg(feature = "postgres-test-fixtures")]
    pub async fn test_reject_item_writes(&self, table: &str, reject: bool) {
        assert!(matches!(table, "pages" | "finished"));
        let change = if reject {
            "ADD CONSTRAINT reject_fixture_write CHECK (false) NOT VALID"
        } else {
            "DROP CONSTRAINT reject_fixture_write"
        };
        self.0
            .client
            .lock()
            .await
            .batch_execute(&format!("ALTER TABLE {table} {change}"))
            .await
            .expect("configure isolated fixture write failure");
    }

    async fn read_events(
        &self,
        crawl_id: &str,
        after: i64,
        limit: Option<i64>,
    ) -> Result<Vec<CrawlEvent>, ControlError> {
        let crawl_id = crawl_id.to_owned();
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query(
                        "SELECT e.seq, e.body_json FROM events e JOIN crawls c ON c.id = e.crawl_id
                WHERE e.crawl_id = $1 AND e.seq > $2 AND c.status <> 'purging' ORDER BY e.seq LIMIT $3",
                        &[&crawl_id, &after, &limit],
                    )
                    .await?
                    .into_iter()
                    .map(|r| {
                        let json: String = r.try_get(1)?;
                        let body: Value = serde_json::from_str(&json).unwrap_or(Value::Null);
                        let kind = body
                            .get("kind")
                            .and_then(Value::as_str)
                            .unwrap_or("event")
                            .to_owned();
                        Ok(CrawlEvent {
                            seq: r.try_get(0)?,
                            kind,
                            body,
                        })
                    })
                    .collect()
            })
            .await
    }

    async fn update(
        &self,
        sql: &'static str,
        id: &str,
        value: impl ToSql + Sync + Send + 'static,
    ) -> Result<u64, ControlError> {
        let id = id.to_owned();
        self.0
            .run(
                move |client| async move { client.lock().await.execute(sql, &[&id, &value]).await },
            )
            .await
    }

    async fn append(
        &self,
        crawl_id: &str,
        body: String,
        table: SequenceTable,
    ) -> Result<i64, ControlError> {
        let crawl_id = crawl_id.to_owned();
        self.0
            .run(move |client| async move {
                let mut client = client.lock().await;
                let tx = client.transaction().await?;
                lock_crawl(&tx, &crawl_id).await?;
                let seq = append_record(&tx, &crawl_id, &body, table).await?;
                tx.commit().await?;
                Ok(seq)
            })
            .await
    }

    async fn read_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
        for_purge: bool,
    ) -> Result<Vec<StoredPage>, ControlError> {
        let crawl_id = crawl_id.to_owned();
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query(
                        "SELECT p.seq, p.body_json FROM pages p JOIN crawls c ON c.id = p.crawl_id
                     WHERE p.crawl_id = $1 AND p.seq > $2 AND (c.status = 'purging') = $4
                     ORDER BY p.seq LIMIT $3",
                        &[&crawl_id, &after, &limit.max(1), &for_purge],
                    )
                    .await?
                    .into_iter()
                    .map(|r| {
                        let json: String = r.try_get(1)?;
                        let mut body = serde_json::from_str(&json).unwrap_or(Value::Null);
                        if !for_purge {
                            crate::job::redact_expired_projection(
                                &mut body,
                                crate::unix_ms() / 1000,
                            );
                        }
                        Ok(StoredPage {
                            seq: r.try_get(0)?,
                            body,
                        })
                    })
                    .collect()
            })
            .await
    }
}

async fn initialize(db: &LocalPostgres) -> Result<(), tokio_postgres::Error> {
    let mut client = db.client.lock().await;
    let tx = client.transaction().await?;
    tx.batch_execute("SELECT pg_advisory_xact_lock(696554836914051211);")
        .await?;
    tx.batch_execute(SCHEMA).await?;
    tx.commit().await
}

async fn lock_crawl(tx: &Transaction<'_>, crawl_id: &str) -> Result<Row, tokio_postgres::Error> {
    tx.query_one(
        "SELECT status, remaining, enqueued, page_limit FROM crawls
         WHERE id = $1 AND status <> 'purging' FOR UPDATE",
        &[&crawl_id],
    )
    .await
}

#[derive(Clone, Copy)]
enum SequenceTable {
    Pages,
    Events,
}

async fn append_record(
    tx: &Transaction<'_>,
    crawl_id: &str,
    body: &str,
    table: SequenceTable,
) -> Result<i64, tokio_postgres::Error> {
    let sql = match table {
        SequenceTable::Pages => {
            "INSERT INTO pages (crawl_id, seq, body_json) SELECT $1, COALESCE(MAX(seq), 0) + 1, $2 FROM pages WHERE crawl_id = $1 RETURNING seq"
        }
        SequenceTable::Events => {
            "INSERT INTO events (crawl_id, seq, body_json) SELECT $1, COALESCE(MAX(seq), 0) + 1, $2 FROM events WHERE crawl_id = $1 RETURNING seq"
        }
    };
    tx.query_one(sql, &[&crawl_id, &body]).await?.try_get(0)
}

#[async_trait]
impl JobStore for PostgresJobs {
    async fn insert(&self, header: &CrawlHeader) -> Result<(), ControlError> {
        let header = header.clone();
        self.0.run(move |client| async move {
            client.lock().await.execute(
                "INSERT INTO crawls (id, tenant, status, idempotency_key, webhook_url, payload_json, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, FLOOR(EXTRACT(EPOCH FROM clock_timestamp()))::BIGINT)",
                &[&header.id, &header.tenant, &header.status, &header.idempotency_key, &header.webhook_url, &header.payload_json],
            ).await.map(drop)
        }).await
    }

    async fn get(&self, id: &str) -> Result<Option<CrawlHeader>, ControlError> {
        let id = id.to_owned();
        self.0.run(move |client| async move {
            client.lock().await.query_opt(
                "SELECT id, tenant, status, idempotency_key, webhook_url, payload_json, created_at, webhook_result FROM crawls WHERE id = $1",
                &[&id],
            ).await?.map(|r| Ok(CrawlHeader {
                id: r.try_get(0)?, tenant: r.try_get(1)?, status: r.try_get(2)?,
                idempotency_key: r.try_get(3)?, webhook_url: r.try_get(4)?, payload_json: r.try_get(5)?,
                created_at: r.try_get(6)?, webhook_result: r.try_get(7)?,
            })).transpose()
        }).await
    }

    async fn find_idempotency(
        &self,
        tenant: &str,
        key: &str,
    ) -> Result<Option<String>, ControlError> {
        let (tenant, key) = (tenant.to_owned(), key.to_owned());
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query_opt(
                        "SELECT id FROM crawls WHERE tenant = $1 AND idempotency_key = $2",
                        &[&tenant, &key],
                    )
                    .await?
                    .map(|r| r.try_get(0))
                    .transpose()
            })
            .await
    }

    async fn set_status(&self, id: &str, status: &str) -> Result<(), ControlError> {
        self.update(
            "UPDATE crawls SET status = $2 WHERE id = $1 AND status <> 'purging'",
            id,
            status.to_owned(),
        )
        .await
        .map(drop)
    }

    async fn set_payload(&self, id: &str, body: &str) -> Result<(), ControlError> {
        self.update(
            "UPDATE crawls SET payload_json = $2 WHERE id = $1",
            id,
            body.to_owned(),
        )
        .await
        .map(drop)
    }

    async fn append_page(&self, crawl_id: &str, body: &Value) -> Result<i64, ControlError> {
        self.append(crawl_id, body.to_string(), SequenceTable::Pages)
            .await
    }

    async fn append_page_once(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &Value,
    ) -> Result<PageWrite, ControlError> {
        let (crawl_id, item_id, body) = (crawl_id.to_owned(), item_id.to_owned(), body.to_string());
        self.0
            .run(move |client| async move {
                let mut client = client.lock().await;
                let tx = client.transaction().await?;
                lock_crawl(&tx, &crawl_id).await?;
                if let Some(row) = tx
                    .query_opt(
                        "SELECT seq FROM page_items WHERE crawl_id = $1 AND item_id = $2",
                        &[&crawl_id, &item_id],
                    )
                    .await?
                {
                    return Ok(PageWrite {
                        seq: row.try_get(0)?,
                        created: false,
                    });
                }
                let seq = append_record(&tx, &crawl_id, &body, SequenceTable::Pages).await?;
                tx.execute(
                    "INSERT INTO page_items(crawl_id, item_id, seq) VALUES ($1, $2, $3)",
                    &[&crawl_id, &item_id, &seq],
                )
                .await?;
                tx.commit().await?;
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

    async fn append_event(
        &self,
        crawl_id: &str,
        kind: &str,
        body: &Value,
    ) -> Result<CrawlEvent, ControlError> {
        let mut body = body.clone();
        if let Some(object) = body.as_object_mut() {
            object.insert("kind".into(), Value::String(kind.to_owned()));
        }
        let seq = self
            .append(crawl_id, body.to_string(), SequenceTable::Events)
            .await?;
        Ok(CrawlEvent {
            seq,
            kind: kind.to_owned(),
            body,
        })
    }

    async fn events_after(
        &self,
        crawl_id: &str,
        after: i64,
    ) -> Result<Vec<CrawlEvent>, ControlError> {
        self.read_events(crawl_id, after, None).await
    }

    async fn event_window(
        &self,
        crawl_id: &str,
        after: i64,
        limit: u32,
    ) -> Result<EventWindow, ControlError> {
        let limit = limit.clamp(1, MAX_EVENT_SCAN_ROWS);
        let events = self
            .read_events(crawl_id, after, Some(i64::from(limit)))
            .await?;
        let next_after = events
            .last()
            .filter(|event| events.len() == limit as usize && event.seq != i64::MAX)
            .map(|event| event.seq);
        Ok(EventWindow { events, next_after })
    }

    async fn set_page_limit(&self, id: &str, limit: i64) -> Result<(), ControlError> {
        self.update(
            "UPDATE crawls SET page_limit = $2 WHERE id = $1",
            id,
            limit.max(0),
        )
        .await
        .map(drop)
    }

    async fn progress(&self, id: &str) -> Result<Option<CrawlProgress>, ControlError> {
        let id = id.to_owned();
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query_opt(
                        "SELECT remaining, enqueued, page_limit FROM crawls WHERE id = $1",
                        &[&id],
                    )
                    .await?
                    .map(|r| {
                        Ok(CrawlProgress {
                            remaining: r.try_get(0)?,
                            enqueued: r.try_get(1)?,
                            page_limit: r.try_get(2)?,
                        })
                    })
                    .transpose()
            })
            .await
    }

    async fn reserve(&self, crawl_id: &str, urls: &[String]) -> Result<Vec<String>, ControlError> {
        let (crawl_id, urls) = (crawl_id.to_owned(), urls.to_vec());
        self.0.run(move |client| async move {
            let mut client = client.lock().await;
            let tx = client.transaction().await?;
            let row = lock_crawl(&tx, &crawl_id).await?;
            if row.try_get::<_, String>(0)? != "running" {
                return Ok(Vec::new());
            }
            let enqueued: i64 = row.try_get(2)?;
            let limit: i64 = row.try_get(3)?;
            let room = limit.saturating_sub(enqueued).max(0) as usize;
            let mut accepted = Vec::new();
            for url in urls {
                if accepted.len() == room { break; }
                if tx.execute("INSERT INTO seen (crawl_id, url) VALUES ($1, $2) ON CONFLICT DO NOTHING", &[&crawl_id, &url]).await? == 1 {
                    accepted.push(url);
                }
            }
            let added = accepted.len() as i64;
            if added != 0 {
                tx.execute("UPDATE crawls SET remaining = remaining + $2, enqueued = enqueued + $2 WHERE id = $1", &[&crawl_id, &added]).await?;
            }
            tx.commit().await?;
            Ok(accepted)
        }).await
    }

    async fn item_finished(&self, crawl_id: &str, item_id: &str) -> Result<bool, ControlError> {
        let (crawl_id, item_id) = (crawl_id.to_owned(), item_id.to_owned());
        self.0.run(move |client| async move {
            client.lock().await.query_one("SELECT EXISTS (SELECT 1 FROM finished WHERE crawl_id = $1 AND item_id = $2)", &[&crawl_id, &item_id]).await?.try_get(0)
        }).await
    }

    async fn finish_item(&self, crawl_id: &str, item_id: &str) -> Result<ItemFinish, ControlError> {
        let (crawl_id, item_id) = (crawl_id.to_owned(), item_id.to_owned());
        self.0.run(move |client| async move {
            let mut client = client.lock().await;
            let tx = client.transaction().await?;
            let row = lock_crawl(&tx, &crawl_id).await?;
            let remaining: i64 = row.try_get(1)?;
            let applied = tx.execute("INSERT INTO finished (crawl_id, item_id) VALUES ($1, $2) ON CONFLICT DO NOTHING", &[&crawl_id, &item_id]).await? == 1;
            if !applied {
                return Ok(ItemFinish { applied, remaining, done: false });
            }
            let remaining = remaining.saturating_sub(1).max(0);
            let done = remaining == 0 && row.try_get::<_, String>(0)? == "running";
            tx.execute("UPDATE crawls SET remaining = $2, status = CASE WHEN $3 THEN 'done' ELSE status END WHERE id = $1",
                &[&crawl_id, &remaining, &done]).await?;
            tx.commit().await?;
            Ok(ItemFinish { applied, remaining, done })
        }).await
    }

    async fn release_item(&self, crawl_id: &str, item_id: &str) -> Result<(), ControlError> {
        let (crawl_id, item_id) = (crawl_id.to_owned(), item_id.to_owned());
        self.0.run(move |client| async move {
            let mut client = client.lock().await;
            let tx = client.transaction().await?;
            lock_crawl(&tx, &crawl_id).await?;
            tx.execute("INSERT INTO finished (crawl_id, item_id) VALUES ($1, $2) ON CONFLICT DO NOTHING", &[&crawl_id, &item_id]).await?;
            tx.commit().await
        }).await
    }

    async fn tenant_crawl_ids(&self, tenant: &str) -> Result<Vec<String>, ControlError> {
        let tenant = tenant.to_owned();
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query("SELECT id FROM crawls WHERE tenant = $1", &[&tenant])
                    .await?
                    .into_iter()
                    .map(|r| r.try_get(0))
                    .collect()
            })
            .await
    }

    async fn delete_crawl(&self, id: &str) -> Result<(), ControlError> {
        let id = id.to_owned();
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .execute("DELETE FROM crawls WHERE id = $1", &[&id])
                    .await
                    .map(drop)
            })
            .await
    }

    async fn list_for_tenant_scoped(
        &self,
        tenant: &str,
        limit: i64,
        scope: CrawlListingScope,
    ) -> Result<Vec<CrawlSummary>, ControlError> {
        let tenant = tenant.to_owned();
        let limit = limit.clamp(1, 50);
        let scan_limit = match scope {
            CrawlListingScope::All => limit,
            CrawlListingScope::Policy(_) => 256,
        };
        self.0.run(move |client| async move {
            let rows = client.lock().await.query(
                "SELECT id, status, created_at, remaining, enqueued, page_limit, webhook_url, webhook_result, payload_json
                 FROM crawls WHERE tenant = $1 ORDER BY created_at DESC, id DESC LIMIT $2",
                &[&tenant, &scan_limit],
            ).await?;
            let mut selected = Vec::new();
            for r in rows {
                let payload: &str = r.try_get(8)?;
                if !scope.includes(payload) {
                    continue;
                }
                selected.push(CrawlSummary {
                    id: r.try_get(0)?, status: r.try_get(1)?, created_at: r.try_get(2)?, remaining: r.try_get(3)?,
                    enqueued: r.try_get(4)?, page_limit: r.try_get(5)?, webhook_url: r.try_get(6)?, webhook_result: r.try_get(7)?,
                });
                if selected.len() == limit as usize {
                    break;
                }
            }
            Ok(selected)
        }).await
    }

    async fn interrupt_running(&self) -> Result<Vec<String>, ControlError> {
        self.0
            .run(move |client| async move {
                client
                    .lock()
                    .await
                    .query(
                        "UPDATE crawls SET status = 'failed' WHERE status = 'running' RETURNING id",
                        &[],
                    )
                    .await?
                    .into_iter()
                    .map(|r| r.try_get(0))
                    .collect()
            })
            .await
    }

    async fn set_webhook_result(&self, id: &str, result: &str) -> Result<(), ControlError> {
        let updated = self
            .update(
                "UPDATE crawls SET webhook_result = $2 WHERE id = $1",
                id,
                result.to_owned(),
            )
            .await?;
        if updated == 0 {
            return Err(ControlError::msg("crawl not found"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL fixture via OXCRAWL_TEST_POSTGRES"]
    async fn concurrent_jobs_share_budget_and_deduplicate_pages() {
        let (first, schema) = LocalPostgres::test_fixture().await;
        initialize(&first).await.unwrap();
        let a = PostgresJobs(first);
        let b = PostgresJobs(LocalPostgres::test_connection(&schema).await);
        let id = uuid::Uuid::new_v4().to_string();
        let header = CrawlHeader {
            id: id.clone(),
            tenant: id.clone(),
            status: "running".into(),
            idempotency_key: Some("request".into()),
            webhook_url: None,
            webhook_result: None,
            payload_json: "{}".into(),
            created_at: 0,
        };
        a.insert(&header).await.unwrap();
        assert_eq!(
            b.find_idempotency(&id, "request").await.unwrap(),
            Some(id.clone())
        );
        a.set_page_limit(&id, 2).await.unwrap();
        let urls = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let (a_reserved, b_reserved) =
            tokio::try_join!(a.reserve(&id, &urls[..2]), b.reserve(&id, &urls[1..])).unwrap();
        assert_eq!(a_reserved.len() + b_reserved.len(), 2);
        let body = serde_json::json!({"body": "a"});
        let (x, y) = tokio::try_join!(
            a.append_page_once(&id, "item", &body),
            b.append_page_once(&id, "item", &body),
        )
        .unwrap();
        assert_eq!(x.seq, y.seq);
        assert_ne!(x.created, y.created);
        assert_eq!(b.append_page(&id, &body).await.unwrap(), x.seq + 1);
        assert_eq!(a.list_pages(&id, 0, 10).await.unwrap().len(), 2);
        a.append_event(&id, "page", &body).await.unwrap();
        assert_eq!(b.events_after(&id, 0).await.unwrap()[0].kind, "page");
        let (first, duplicate) =
            tokio::try_join!(a.finish_item(&id, "one"), b.finish_item(&id, "one")).unwrap();
        assert_ne!(first.applied, duplicate.applied);
        assert_eq!(first.remaining, 1);
        assert!(b.finish_item(&id, "two").await.unwrap().done);
        assert_eq!(a.get(&id).await.unwrap().unwrap().status, "done");
        a.set_webhook_result(&id, "204").await.unwrap();
        assert_eq!(
            b.list_for_tenant(&id, 10).await.unwrap()[0]
                .webhook_result
                .as_deref(),
            Some("204")
        );
        a.delete_crawl(&id).await.unwrap();
        assert!(b.get(&id).await.unwrap().is_none());
        assert!(b.list_pages(&id, 0, 10).await.unwrap().is_empty());
    }
}
