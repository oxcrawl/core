//! Quotas at the public door, and a usage notice for a finished page.
//!
//! The gateway calls [`Admission`] before a page or a crawl is accepted.
//! The crawl worker calls [`UsageReporter`] after a page is stored. A ledger
//! failure is logged and does not change that page. Crawl execution does not
//! read counters and does not reject work because a quota was exceeded.

use crawl4rs_control::UsageLedger;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct Admission {
    inner: Arc<Inner>,
}

struct Inner {
    max_global: usize,
    max_tenant: usize,
    pages_per_min: u64,
    global: AtomicUsize,
    tenants: Mutex<HashMap<String, Slot>>,
}

struct Slot {
    inflight: usize,
    window: Instant,
    pages: u64,
}

pub struct Permit {
    inner: Arc<Inner>,
    tenant: String,
}

impl Admission {
    pub fn from_env() -> Self {
        Self::new(
            env_usize("CRAWL4RS_MAX_CRAWLS", 64),
            env_usize("CRAWL4RS_TENANT_CRAWLS", 8),
            env_u64("CRAWL4RS_TENANT_PAGES_PER_MIN", 120),
        )
    }

    pub fn unlimited() -> Self {
        Self::new(1_000_000, 1_000_000, u64::MAX / 4)
    }

    pub fn limited(max_global: usize, max_tenant: usize, pages_per_min: u64) -> Self {
        Self::new(max_global, max_tenant, pages_per_min)
    }

    fn new(max_global: usize, max_tenant: usize, pages_per_min: u64) -> Self {
        Self {
            inner: Arc::new(Inner {
                max_global: max_global.max(1),
                max_tenant: max_tenant.max(1),
                pages_per_min: pages_per_min.max(1),
                global: AtomicUsize::new(0),
                tenants: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Reserves concurrent work and this minute's page budget.
    /// The permit releases the concurrency slot when it is dropped.
    pub fn reserve(&self, tenant: &str, pages: u64) -> Result<Permit, String> {
        let mut map = self
            .inner
            .tenants
            .lock()
            .map_err(|_| "quota: admission lock".to_string())?;
        let slot = map.entry(tenant.to_string()).or_insert_with(|| Slot {
            inflight: 0,
            window: Instant::now(),
            pages: 0,
        });
        if slot.window.elapsed() >= Duration::from_secs(60) {
            slot.window = Instant::now();
            slot.pages = 0;
        }
        if slot.pages.saturating_add(pages) > self.inner.pages_per_min {
            return Err("quota: page rate exceeded".into());
        }
        if slot.inflight >= self.inner.max_tenant {
            return Err("quota: too many crawls for this key".into());
        }
        if self.inner.global.load(Ordering::Acquire) >= self.inner.max_global {
            return Err("quota: server is at capacity".into());
        }
        slot.pages += pages;
        slot.inflight += 1;
        self.inner.global.fetch_add(1, Ordering::AcqRel);
        Ok(Permit {
            inner: Arc::clone(&self.inner),
            tenant: tenant.to_string(),
        })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Ok(mut map) = self.inner.tenants.lock()
            && let Some(slot) = map.get_mut(&self.tenant)
        {
            slot.inflight = slot.inflight.saturating_sub(1);
        }
        self.inner.global.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Usage waiting for the next ledger write.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Totals {
    pages: i64,
    browser_pages: i64,
    artifact_bytes: i64,
    llm_calls: i64,
}

impl Totals {
    fn merge(&mut self, other: Totals) {
        self.pages += other.pages;
        self.browser_pages += other.browser_pages;
        self.artifact_bytes += other.artifact_bytes;
        self.llm_calls += other.llm_calls;
    }
}

/// Counts finished pages per tenant in memory and writes them to the ledger in batches.
///
/// One ledger row per tenant and day is shared by every replica, so a write per page makes
/// that row the hottest key in the store. A batch is one write per tenant per interval.
/// A failed write goes back into the batch and is tried again at the next flush.
#[derive(Clone)]
pub struct UsageReporter {
    ledger: Arc<dyn UsageLedger>,
    pending: Arc<Mutex<HashMap<String, Totals>>>,
}

impl UsageReporter {
    pub fn new(ledger: Arc<dyn UsageLedger>) -> Self {
        Self {
            ledger,
            pending: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Notes one finished page. Does not touch the ledger.
    pub fn record(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64) {
        let Ok(mut pending) = self.pending.lock() else {
            return;
        };
        pending
            .entry(tenant.to_string())
            .or_default()
            .merge(Totals {
                pages: 1,
                browser_pages: i64::from(browser),
                artifact_bytes: artifact_bytes as i64,
                llm_calls: i64::from(llm),
            });
    }

    /// Writes what has accumulated. Call it on shutdown too, or the last interval is lost.
    pub async fn flush(&self) {
        let batch = match self.pending.lock() {
            Ok(mut pending) => std::mem::take(&mut *pending),
            Err(_) => return,
        };
        for (tenant, totals) in batch {
            let written = self
                .ledger
                .add(
                    &tenant,
                    totals.pages,
                    totals.browser_pages,
                    totals.artifact_bytes,
                    totals.llm_calls,
                )
                .await;
            if let Err(err) = written {
                tracing::warn!(%err, %tenant, "usage ledger write failed; will retry");
                if let Ok(mut pending) = self.pending.lock() {
                    pending.entry(tenant).or_default().merge(totals);
                }
            }
        }
    }

    /// Flushes every `every` until the returned task is aborted.
    pub fn spawn_flusher(&self, every: Duration) -> crawl4rs_async::JoinHandle<()> {
        let reporter = self.clone();
        crawl4rs_async::spawn(async move {
            let mut tick = crawl4rs_async::interval(every);
            tick.set_missed_tick_behavior(crawl4rs_async::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                reporter.flush().await;
            }
        })
    }

    pub async fn forget(&self, tenant: &str) -> Result<(), String> {
        if let Ok(mut pending) = self.pending.lock() {
            pending.remove(tenant);
        }
        self.ledger
            .delete_tenant(tenant)
            .await
            .map_err(|err| err.to_string())
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_rate_rejects_the_next_call() {
        let admission = Admission::limited(4, 4, 1);
        assert!(admission.reserve("acme", 1).is_ok());
        match admission.reserve("acme", 1) {
            Err(err) => assert!(err.starts_with("quota:")),
            Ok(_) => panic!("second page should be over the rate"),
        }
    }

    type UsageWrite = (String, i64, i64, i64, i64);

    /// Records every `add` and fails the first `fail` of them.
    struct TestLedger {
        fail: std::sync::atomic::AtomicUsize,
        writes: Mutex<Vec<UsageWrite>>,
    }

    impl TestLedger {
        fn failing(fail: usize) -> Arc<Self> {
            Arc::new(Self {
                fail: AtomicUsize::new(fail),
                writes: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait::async_trait]
    impl UsageLedger for TestLedger {
        async fn add(
            &self,
            tenant: &str,
            pages: i64,
            browser_pages: i64,
            artifact_bytes: i64,
            llm_calls: i64,
        ) -> Result<(), crawl4rs_control::ControlError> {
            if self
                .fail
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(crawl4rs_control::ControlError::msg("ledger down"));
            }
            self.writes.lock().unwrap().push((
                tenant.to_string(),
                pages,
                browser_pages,
                artifact_bytes,
                llm_calls,
            ));
            Ok(())
        }

        async fn delete_tenant(&self, _tenant: &str) -> Result<(), crawl4rs_control::ControlError> {
            Ok(())
        }
    }

    #[compio::test]
    async fn pages_of_one_tenant_become_one_ledger_write() {
        let ledger = TestLedger::failing(0);
        let usage = UsageReporter::new(ledger.clone());
        for _ in 0..50 {
            usage.record("acme", false, false, 10);
        }
        usage.record("acme", true, true, 100);
        usage.record("other", false, false, 1);
        usage.flush().await;
        let mut writes = ledger.writes.lock().unwrap().clone();
        writes.sort();
        assert_eq!(
            writes,
            vec![
                ("acme".to_string(), 51, 1, 600, 1),
                ("other".to_string(), 1, 0, 1, 0),
            ]
        );
        usage.flush().await;
        assert_eq!(
            ledger.writes.lock().unwrap().len(),
            2,
            "nothing is written twice"
        );
    }

    #[compio::test]
    async fn a_failed_write_is_kept_and_added_to_the_next_batch() {
        let ledger = TestLedger::failing(1);
        let usage = UsageReporter::new(ledger.clone());
        usage.record("acme", false, false, 5);
        usage.flush().await;
        assert!(ledger.writes.lock().unwrap().is_empty());
        usage.record("acme", false, false, 5);
        usage.flush().await;
        assert_eq!(
            ledger.writes.lock().unwrap().clone(),
            vec![("acme".to_string(), 2, 0, 10, 0)]
        );
    }

    #[compio::test]
    async fn forgetting_a_tenant_drops_what_it_had_not_written() {
        let ledger = TestLedger::failing(0);
        let usage = UsageReporter::new(ledger.clone());
        usage.record("acme", false, false, 5);
        usage.forget("acme").await.unwrap();
        usage.flush().await;
        assert!(ledger.writes.lock().unwrap().is_empty());
    }
}
