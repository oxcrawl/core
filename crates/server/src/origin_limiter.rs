//! Fenced regional admission shared by every actual signed wire attempt.
use crawl4rs_control::JobStore;
use crawl4rs_core::{CrawlError, OriginLimiter};
use std::{sync::Arc, time::Duration};

pub struct RegionalOriginLimiter {
    jobs: Arc<dyn JobStore>,
    rps_milli: u32,
    policy_probe: bool,
}
impl RegionalOriginLimiter {
    pub fn new(jobs: Arc<dyn JobStore>, rps_milli: u32) -> Result<Self, &'static str> {
        if !(1..=1000).contains(&rps_milli) {
            return Err("origin milli-rps must be in 1..=1000");
        }
        Ok(Self {
            jobs,
            rps_milli,
            policy_probe: false,
        })
    }
    pub fn for_robots(jobs: Arc<dyn JobStore>, rps_milli: u32) -> Result<Self, &'static str> {
        let mut limiter = Self::new(jobs, rps_milli)?;
        limiter.policy_probe = true;
        Ok(limiter)
    }
}
#[async_trait::async_trait]
impl OriginLimiter for RegionalOriginLimiter {
    async fn defer(
        &self,
        origin: &str,
        duration: Duration,
        lease: Option<crawl4rs_core::request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        let millis = u64::try_from(duration.as_millis())
            .map_err(|_| CrawlError::PolicyDenied("origin cooldown overflow".into()))?;
        if self.policy_probe {
            return self
                .jobs
                .defer_robots_budget(origin, millis)
                .await
                .map_err(|error| CrawlError::PolicyDenied(error.to_string()));
        }
        let item = execution_item(lease)?;
        crawl4rs_control::with_item_lease(item, self.jobs.defer_origin_budget(origin, millis))
            .await
            .map_err(|e| CrawlError::PolicyDenied(e.to_string()))
    }
    async fn acquire(
        &self,
        origin: &str,
        spacing: Duration,
        lease: Option<crawl4rs_core::request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        self.acquire_with_deadline(origin, spacing, lease, None)
            .await
    }
    async fn acquire_until(
        &self,
        origin: &str,
        spacing: Duration,
        lease: Option<crawl4rs_core::request_signing::SigningLease>,
        deadline: crawl4rs_async::Instant,
    ) -> Result<(), CrawlError> {
        crawl4rs_async::timeout_at(
            deadline,
            self.acquire_with_deadline(origin, spacing, lease, Some(deadline)),
        )
        .await
        .map_err(|_| crawl4rs_core::origin_budget_deadline())?
    }
}

impl RegionalOriginLimiter {
    async fn acquire_with_deadline(
        &self,
        origin: &str,
        spacing: Duration,
        lease: Option<crawl4rs_core::request_signing::SigningLease>,
        deadline: Option<crawl4rs_async::Instant>,
    ) -> Result<(), CrawlError> {
        let spacing = u64::try_from(spacing.as_nanos().div_ceil(1_000_000))
            .map_err(|_| CrawlError::PolicyDenied("origin spacing overflow".into()))?;
        let item = if self.policy_probe {
            None
        } else {
            Some(execution_item(lease)?)
        };
        let probe = crawl4rs_core::page_probe_for_origin(origin);
        for _ in 0..64 {
            let wait = match (&item, probe.as_deref()) {
                (Some(item), Some(probe_id)) => {
                    crawl4rs_control::with_item_lease(
                        item.clone(),
                        self.jobs.reserve_probed_page_budget(
                            origin,
                            self.rps_milli,
                            spacing,
                            probe_id,
                        ),
                    )
                    .await
                }
                (Some(item), None) => {
                    crawl4rs_control::with_item_lease(
                        item.clone(),
                        self.jobs
                            .reserve_origin_budget(origin, self.rps_milli, spacing),
                    )
                    .await
                }
                (None, probe_id) => {
                    self.jobs
                        .reserve_robots_budget(origin, self.rps_milli, spacing, probe_id)
                        .await
                }
            }
            .map_err(|error| match error {
                crawl4rs_control::ControlError::TiKvRetryableConflict => {
                    CrawlError::OriginBudgetUnavailable
                }
                error => CrawlError::PolicyDenied(error.to_string()),
            })?;
            if wait == 0 {
                return Ok(());
            }
            let wait = Duration::from_millis(wait);
            if deadline.is_some_and(|until| {
                wait >= until.saturating_duration_since(crawl4rs_async::Instant::now())
            }) {
                return Err(crawl4rs_core::origin_budget_deadline());
            }
            // Do not retain a ring admission permit while waiting for source budget.
            crawl4rs_async::sleep(wait).await;
        }
        Err(CrawlError::OriginBudgetUnavailable)
    }
}

fn execution_item(
    lease: Option<crawl4rs_core::request_signing::SigningLease>,
) -> Result<crawl4rs_control::FrontierItem, CrawlError> {
    let lease = lease.ok_or_else(|| {
        CrawlError::PolicyDenied("origin budget requires captured execution lease".into())
    })?;
    if lease.partition >= 256
        || uuid::Uuid::parse_str(&lease.item_id).is_err()
        || uuid::Uuid::parse_str(&lease.token).is_err()
    {
        return Err(CrawlError::PolicyDenied(
            "invalid origin budget lease".into(),
        ));
    }
    Ok(crawl4rs_control::FrontierItem {
        logical_page_id: String::new(),
        page_execution: None,
        id: lease.item_id,
        crawl_id: lease.crawl_id,
        tenant: String::new(),
        url: String::new(),
        host: String::new(),
        shard: lease.partition,
        attempt: 0,
        depth: 0,
        lane: String::new(),
        redelivered: 0,
        lease_token: lease.token,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_control::{CrawlHeader, Frontier, FrontierItem, TikvStore, partition_of};
    #[tokio::test]
    #[ignore = "requires isolated local TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn captured_lease_authorizes_child_tasks_and_rejects_stale_tokens() {
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").unwrap();
        assert!(pd.starts_with("127.0.0.1:"));
        let store = Arc::new(TikvStore::connect(&pd).await.unwrap());
        store.validate_origin_budget(1000).await.unwrap();
        let id = format!("child-origin-{}", uuid::Uuid::new_v4());
        let host = format!("{}.test", uuid::Uuid::new_v4());
        let origin = format!("https://{host}");
        store
            .insert(&CrawlHeader {
                id: id.clone(),
                tenant: "fixture".into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "{}".into(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let item = FrontierItem {
            logical_page_id: String::new(),
            page_execution: None,
            id: uuid::Uuid::new_v4().to_string(),
            crawl_id: id.clone(),
            tenant: "fixture".into(),
            url: origin.clone(),
            host: host.clone(),
            shard: partition_of(&host),
            attempt: 0,
            depth: 0,
            lane: "http".into(),
            redelivered: 0,
            lease_token: String::new(),
        };
        store.enqueue(item.clone()).await.unwrap();
        let item = store
            .pull(&[item.shard], "http", 1)
            .await
            .unwrap()
            .remove(0);
        let authority = crawl4rs_core::request_signing::SigningLease {
            crawl_id: id.clone(),
            item_id: item.id.clone(),
            partition: item.shard,
            token: item.lease_token.clone(),
        };
        let limiter = Arc::new(RegionalOriginLimiter::new(store.clone(), 1000).unwrap());
        let shared_origin = format!("https://{}.test", uuid::Uuid::new_v4());
        assert_eq!(
            store
                .reserve_robots_budget(&shared_origin, 1000, 60_000, None)
                .await
                .unwrap(),
            0
        );
        let wait = crawl4rs_control::with_item_lease(
            item.clone(),
            store.reserve_origin_budget(&shared_origin, 1000, 0),
        )
        .await
        .unwrap();
        assert!(
            wait > 0,
            "a signed page must observe the unsigned robots interval"
        );
        let paired_origin = format!("https://{}.test", uuid::Uuid::new_v4());
        let probe = uuid::Uuid::new_v4().to_string();
        assert_eq!(
            store
                .reserve_robots_budget(&paired_origin, 1000, 0, None)
                .await
                .unwrap(),
            0,
        );
        assert_eq!(
            store
                .reserve_robots_budget(&paired_origin, 1000, 0, Some(&probe))
                .await
                .unwrap(),
            0,
        );
        let page_grant = || {
            crawl4rs_control::with_item_lease(
                item.clone(),
                store.reserve_probed_page_budget(&paired_origin, 1000, 0, &probe),
            )
        };
        assert_eq!(
            page_grant().await.unwrap(),
            0,
            "the page reuses the robots token"
        );
        assert!(
            page_grant().await.unwrap() > 0,
            "the rate grant is one-time"
        );
        for _ in 0..2 {
            let (limiter, origin, authority) = (limiter.clone(), origin.clone(), authority.clone());
            tokio::spawn(async move {
                limiter
                    .acquire(&origin, Duration::ZERO, Some(authority))
                    .await
            })
            .await
            .unwrap()
            .unwrap();
        }
        let mut stale = authority.clone();
        stale.token = uuid::Uuid::new_v4().to_string();
        assert!(
            limiter
                .acquire(&origin, Duration::ZERO, Some(stale.clone()))
                .await
                .is_err()
        );
        assert!(
            limiter
                .defer(&origin, Duration::from_secs(10), Some(stale))
                .await
                .is_err()
        );
        assert!(
            limiter
                .acquire(&origin, Duration::ZERO, None)
                .await
                .is_err()
        );
        limiter
            .defer(&origin, Duration::from_secs(5), Some(authority.clone()))
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(50),
                limiter.acquire(&origin, Duration::ZERO, Some(authority))
            )
            .await
            .is_err()
        );
        store.ack_item(&item).await.unwrap();
        store.delete_crawl(&id).await.unwrap();
    }
}
