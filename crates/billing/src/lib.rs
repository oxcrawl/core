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
        if let Ok(mut map) = self.inner.tenants.lock() {
            if let Some(slot) = map.get_mut(&self.tenant) {
                slot.inflight = slot.inflight.saturating_sub(1);
            }
        }
        self.inner.global.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Writes one finished page to the ledger. The caller does not wait for it.
#[derive(Clone)]
pub struct UsageReporter {
    ledger: Arc<dyn UsageLedger>,
}

impl UsageReporter {
    pub fn new(ledger: Arc<dyn UsageLedger>) -> Self {
        Self { ledger }
    }

    pub fn record(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64) {
        let ledger = Arc::clone(&self.ledger);
        let tenant = tenant.to_string();
        tokio::spawn(async move {
            if let Err(err) = ledger
                .add(
                    &tenant,
                    1,
                    i64::from(browser),
                    artifact_bytes as i64,
                    i64::from(llm),
                )
                .await
            {
                tracing::debug!(%err, "usage ledger");
            }
        });
    }

    pub async fn forget(&self, tenant: &str) -> Result<(), String> {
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
}
