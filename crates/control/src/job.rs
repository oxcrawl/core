use crate::error::ControlError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub fn approved_policy_binding(payload: &str) -> Result<Option<String>, ControlError> {
    let value: serde_json::Value = serde_json::from_str(payload)
        .map_err(|_| ControlError::msg("invalid crawl policy payload"))?;
    let envelope = value
        .pointer("/operation/PolicyBound")
        .is_some_and(serde_json::Value::is_object);
    match value.get("approved_policy_fingerprint") {
        None | Some(serde_json::Value::Null) if !envelope => Ok(None),
        Some(serde_json::Value::String(value))
            if envelope
                && value.len() == 64
                && value
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) =>
        {
            Ok(Some(value.clone()))
        }
        _ => Err(ControlError::msg(
            "invalid approved source policy fingerprint",
        )),
    }
}

pub enum CrawlListingScope {
    All,
    Policy(Option<String>),
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
impl CrawlListingScope {
    pub(crate) fn includes(&self, payload: &str) -> bool {
        match self {
            Self::All => true,
            Self::Policy(expected) => {
                approved_policy_binding(payload).is_ok_and(|binding| &binding == expected)
            }
        }
    }
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) fn extracted_expiry(body: &serde_json::Value) -> Option<u64> {
    body.pointer("/policy/extracted_expires_at")?.as_u64()
}

#[cfg(any(test, feature = "local", feature = "tikv"))]
pub(crate) fn redact_expired_projection(body: &mut serde_json::Value, now: u64) -> bool {
    extracted_expiry(body).is_some_and(|expires| expires <= now)
        && body
            .as_object_mut()
            .and_then(|object| object.remove("extracted"))
            .is_some_and(|value| !value.is_null())
}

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

/// A window of stored crawl events and its continuation before visibility filtering.
#[derive(Debug, Default)]
pub struct EventWindow {
    pub events: Vec<CrawlEvent>,
    /// The last inspected sequence when more rows may remain.
    pub next_after: Option<i64>,
}

pub(crate) const MAX_EVENT_SCAN_ROWS: u32 = 10_000;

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

/// Usage recorded once with the page publication transaction.
#[derive(Debug, Clone, Copy)]
pub struct PageUsage {
    pub browser: bool,
    pub llm: bool,
    pub artifact_bytes: u64,
}

/// Result of closing one frontier item. `done` is true once, when remaining hits zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ItemFinish {
    pub applied: bool,
    pub remaining: i64,
    pub done: bool,
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DepartureEvidence {
    pub request_id: String,
    pub signature: String,
    pub signature_input: String,
}

#[derive(Debug, Clone)]
pub struct PublicDeparture {
    pub origin: String,
    pub url: String,
    pub at_ms: u64,
    pub id: String,
    pub crawl_id: String,
    pub evidence: Option<DepartureEvidence>,
}

/// Public projection of a fenced request signing record.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PublicSigningRecord {
    pub origin: String,
    pub created: u64,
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

    /// Validate any attached billing and determine the archive's visibility.
    async fn request_audit_is_private(
        &self,
        crawl_id: &str,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<bool, ControlError> {
        if record.billing.is_some() {
            self.validate_billing(record).await?;
        }
        let header = self
            .get(crawl_id)
            .await?
            .ok_or_else(|| ControlError::msg("request audit crawl missing"))?;
        Ok(approved_policy_binding(&header.payload_json)?.is_some())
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
    /// Only the public robots transport uses this lease-free entry to the same bucket.
    async fn reserve_robots_budget(
        &self,
        _origin: &str,
        _rps_milli: u32,
        _min_spacing_ms: u64,
        _probe_id: Option<&str>,
    ) -> Result<u64, ControlError> {
        Err(ControlError::msg("regional robots budget unavailable"))
    }
    /// The first signed page wire attempt may redeem its own robots rate grant.
    async fn reserve_probed_page_budget(
        &self,
        _origin: &str,
        _rps_milli: u32,
        _min_spacing_ms: u64,
        _probe_id: &str,
    ) -> Result<u64, ControlError> {
        Err(ControlError::msg("regional probed page budget unavailable"))
    }
    async fn defer_robots_budget(
        &self,
        _origin: &str,
        _duration_ms: u64,
    ) -> Result<(), ControlError> {
        Err(ControlError::msg("regional robots cooldown unavailable"))
    }
    /// Consume a request identity and its workspace budget in the fenced transaction.
    /// Non-regional stores cannot be used as a production signer authority.
    async fn reserve_request_signature(
        &self,
        _request_id: &str,
        _created: u64,
        _workspace_rps: u32,
    ) -> Result<(), ControlError> {
        Err(ControlError::msg("durable signing admission unavailable"))
    }
    /// Verify the signed billing context before consuming signing capacity.
    async fn reserve_billed_request_signature(
        &self,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
        workspace_rps: u32,
    ) -> Result<(), ControlError> {
        self.validate_billing(record)
            .await
            .map_err(|_| ControlError::SigningBillingRejected)?;
        self.reserve_request_signature(&record.request_id, record.created, workspace_rps)
            .await
    }

    async fn prune_expired_request_signatures(&self) -> Result<(), ControlError> {
        Err(ControlError::msg(
            "durable signing identity cleanup unavailable",
        ))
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
    async fn record_public_departures(
        &self,
        _rows: &[PublicDeparture],
    ) -> Result<(), ControlError> {
        Ok(())
    }

    async fn recent_departure_board(
        &self,
        _signed: bool,
    ) -> Result<serde_json::Value, ControlError> {
        Err(ControlError::msg("regional departure board unavailable"))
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
    async fn public_signing_record(
        &self,
        _digest: &str,
    ) -> Result<Option<PublicSigningRecord>, ControlError> {
        Err(ControlError::msg("public signing lookup unavailable"))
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

    /// Commit the crawl, idempotency record, page budget and initial queue together.
    /// Returns the existing crawl ID when another admit replica won the same key.
    async fn admit_queued(
        &self,
        _header: &CrawlHeader,
        _page_limit: i64,
        _items: &[crate::FrontierItem],
    ) -> Result<Option<String>, ControlError> {
        Err(ControlError::msg("atomic regional admission unavailable"))
    }

    /// Commit a new single-page crawl with its initial delivery already leased.
    /// A declined delivery leaves no crawl behind.
    async fn admit_direct(
        &self,
        _header: &CrawlHeader,
        _item: &crate::FrontierItem,
    ) -> Result<Option<crate::FrontierItem>, ControlError> {
        Err(ControlError::msg("atomic direct admission unavailable"))
    }

    /// Deduplicate and spend page budget only for items committed to the frontier.
    async fn enqueue_discovered(
        &self,
        _crawl_id: &str,
        _items: &[crate::FrontierItem],
    ) -> Result<usize, ControlError> {
        Err(ControlError::msg("atomic regional discovery unavailable"))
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
    async fn publish_page(
        &self,
        crawl_id: &str,
        item_id: &str,
        body: &serde_json::Value,
        _usage: PageUsage,
    ) -> Result<PageWrite, ControlError> {
        self.append_page_once(crawl_id, item_id, body).await
    }
    async fn list_pages(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError>;
    /// Internal inventory for object deletion after a crawl has been fenced.
    async fn list_pages_for_purge(
        &self,
        crawl_id: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<StoredPage>, ControlError>;
    /// Removes expired extracted values in a bounded batch.
    async fn purge_expired_projections(&self) -> Result<usize, ControlError> {
        Ok(0)
    }
    /// Fence the audit archive write and return its visibility.
    async fn begin_request_audit(
        &self,
        crawl_id: &str,
        record: &crawl4rs_core::request_signing::RequestAuthorization,
    ) -> Result<bool, ControlError> {
        let private = self.request_audit_is_private(crawl_id, record).await?;
        self.append_event(
            crawl_id,
            "request_authorizing",
            &serde_json::json!({"request_id":record.request_id,"created":record.created}),
        )
        .await?;
        Ok(private)
    }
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
    /// Reads at most one window. A filtered window can be empty and still have a continuation.
    async fn event_window(
        &self,
        crawl_id: &str,
        after: i64,
        limit: u32,
    ) -> Result<EventWindow, ControlError> {
        let limit = limit.clamp(1, MAX_EVENT_SCAN_ROWS) as usize;
        let mut events = self.events_after(crawl_id, after).await?;
        let more = events.len() > limit;
        events.truncate(limit);
        let next_after = events.last().filter(|_| more).map(|event| event.seq);
        Ok(EventWindow { events, next_after })
    }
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
    ) -> Result<Vec<CrawlSummary>, ControlError> {
        self.list_for_tenant_scoped(tenant, limit, CrawlListingScope::All)
            .await
    }
    /// Restrict the listing to the current policy, general crawls, or all crawls.
    async fn list_for_tenant_scoped(
        &self,
        tenant: &str,
        limit: i64,
        scope: CrawlListingScope,
    ) -> Result<Vec<CrawlSummary>, ControlError>;
    async fn set_webhook_result(&self, id: &str, result: &str) -> Result<(), ControlError>;
    /// Marks every `running` crawl failed and returns their ids. For a single process whose
    /// frontier lives in memory: after a restart nothing is left to finish those crawls.
    /// Shared stores keep the default, because another replica may still be working on them.
    async fn interrupt_running(&self) -> Result<Vec<String>, ControlError> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PostgresJobs;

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
        let jobs = PostgresJobs::test_fixture().await;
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
        let jobs = PostgresJobs::test_fixture().await;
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
        let jobs = PostgresJobs::test_fixture().await;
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
        let jobs = PostgresJobs::test_fixture().await;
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
        let jobs = PostgresJobs::test_fixture().await;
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
        let jobs = PostgresJobs::test_fixture().await;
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
