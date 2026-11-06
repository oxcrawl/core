//! Quotas and the usage ledger.
//!
//! Crawl execution reserves a slot at the door and reports a finished page.
//! It does not store counters, and a ledger failure does not change the page.

use crate::service::{CrawlService, PageObserver, Quota};
use crawl4rs_control::{ControlError, UsageLedger};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Billing {
    admission: Arc<Admission>,
    ledger: Arc<dyn UsageLedger>,
    pages: AtomicU64,
    browser: AtomicU64,
    llm: AtomicU64,
    rejected: AtomicU64,
}

impl Billing {
    pub fn from_env(ledger: Arc<dyn UsageLedger>) -> Arc<Self> {
        Arc::new(Self {
            admission: Admission::from_env(),
            ledger,
            pages: AtomicU64::new(0),
            browser: AtomicU64::new(0),
            llm: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        })
    }

    /// Quotas that do not reject, and a ledger that keeps nothing.
    pub fn disabled() -> Arc<Self> {
        Arc::new(Self {
            admission: Admission::new(1_000_000, 1_000_000, u64::MAX / 4),
            ledger: Arc::new(NopLedger),
            pages: AtomicU64::new(0),
            browser: AtomicU64::new(0),
            llm: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        })
    }

    pub fn limited(max_global: usize, max_tenant: usize, pages_per_min: u64) -> Arc<Self> {
        Arc::new(Self {
            admission: Admission::new(max_global, max_tenant, pages_per_min),
            ledger: Arc::new(NopLedger),
            pages: AtomicU64::new(0),
            browser: AtomicU64::new(0),
            llm: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        })
    }

    pub fn attach(self: &Arc<Self>, service: &mut CrawlService) {
        service.charge(Arc::clone(self) as Arc<dyn Quota>, Arc::clone(self) as Arc<dyn PageObserver>);
    }

    pub async fn forget(&self, tenant: &str) -> Result<(), String> {
        self.ledger.delete_tenant(tenant).await.map_err(|err| err.to_string())
    }

    pub fn metrics_text(&self) -> String {
        format!(
            "# HELP crawl4rs_pages_total Pages recorded for billing\n\
             # TYPE crawl4rs_pages_total counter\n\
             crawl4rs_pages_total {}\n\
             # HELP crawl4rs_browser_pages_total Pages that asked for the browser lane\n\
             # TYPE crawl4rs_browser_pages_total counter\n\
             crawl4rs_browser_pages_total {}\n\
             # HELP crawl4rs_llm_calls_total LLM extractions\n\
             # TYPE crawl4rs_llm_calls_total counter\n\
             crawl4rs_llm_calls_total {}\n\
             # HELP crawl4rs_rejected_total Requests rejected by quota\n\
             # TYPE crawl4rs_rejected_total counter\n\
             crawl4rs_rejected_total {}\n",
            self.pages.load(Ordering::Relaxed),
            self.browser.load(Ordering::Relaxed),
            self.llm.load(Ordering::Relaxed),
            self.rejected.load(Ordering::Relaxed),
        )
    }
}

impl Quota for Billing {
    fn reserve(&self, tenant: &str, pages: u64) -> Result<Box<dyn Send + Sync>, String> {
        match self.admission.enter(tenant, pages) {
            Ok(permit) => Ok(Box::new(permit)),
            Err(err) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }
}

impl PageObserver for Billing {
    fn on_page(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64) {
        self.pages.fetch_add(1, Ordering::Relaxed);
        if browser {
            self.browser.fetch_add(1, Ordering::Relaxed);
        }
        if llm {
            self.llm.fetch_add(1, Ordering::Relaxed);
        }
        let ledger = Arc::clone(&self.ledger);
        let tenant = tenant.to_string();
        tokio::spawn(async move {
            if let Err(err) = ledger
                .add(&tenant, 1, i64::from(browser), artifact_bytes as i64, i64::from(llm))
                .await
            {
                tracing::debug!(%err, "usage ledger");
            }
        });
    }
}

struct NopLedger;

#[async_trait::async_trait]
impl UsageLedger for NopLedger {
    async fn add(
        &self,
        _tenant: &str,
        _pages: i64,
        _browser_pages: i64,
        _artifact_bytes: i64,
        _llm_calls: i64,
    ) -> Result<(), ControlError> {
        Ok(())
    }

    async fn delete_tenant(&self, _tenant: &str) -> Result<(), ControlError> {
        Ok(())
    }
}

struct Slot {
    inflight: usize,
    window: Instant,
    pages: u64,
}

struct Admission {
    max_global: usize,
    max_tenant: usize,
    pages_per_min: u64,
    global: std::sync::atomic::AtomicUsize,
    tenants: Mutex<HashMap<String, Slot>>,
}

struct Permit {
    admission: Arc<Admission>,
    tenant: String,
}

impl Admission {
    fn new(max_global: usize, max_tenant: usize, pages_per_min: u64) -> Arc<Self> {
        Arc::new(Self {
            max_global: max_global.max(1),
            max_tenant: max_tenant.max(1),
            pages_per_min: pages_per_min.max(1),
            global: std::sync::atomic::AtomicUsize::new(0),
            tenants: Mutex::new(HashMap::new()),
        })
    }

    fn from_env() -> Arc<Self> {
        Self::new(
            env_usize("CRAWL4RS_MAX_CRAWLS", 64),
            env_usize("CRAWL4RS_TENANT_CRAWLS", 8),
            env_u64("CRAWL4RS_TENANT_PAGES_PER_MIN", 120),
        )
    }

    fn enter(self: &Arc<Self>, tenant: &str, pages: u64) -> Result<Permit, String> {
        let mut map = self.tenants.lock().map_err(|_| "quota: admission lock".to_string())?;
        let slot = map.entry(tenant.to_string()).or_insert_with(|| Slot {
            inflight: 0,
            window: Instant::now(),
            pages: 0,
        });
        if slot.window.elapsed() >= Duration::from_secs(60) {
            slot.window = Instant::now();
            slot.pages = 0;
        }
        if slot.pages.saturating_add(pages) > self.pages_per_min {
            return Err("quota: page rate exceeded".into());
        }
        if slot.inflight >= self.max_tenant {
            return Err("quota: too many crawls for this key".into());
        }
        if self.global.load(std::sync::atomic::Ordering::Acquire) >= self.max_global {
            return Err("quota: server is at capacity".into());
        }
        slot.pages += pages;
        slot.inflight += 1;
        self.global.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Ok(Permit {
            admission: Arc::clone(self),
            tenant: tenant.to_string(),
        })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Ok(mut map) = self.admission.tenants.lock() {
            if let Some(slot) = map.get_mut(&self.tenant) {
                slot.inflight = slot.inflight.saturating_sub(1);
            }
        }
        self.admission.global.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_rate_rejects_the_next_call() {
        let billing = Billing::limited(4, 4, 1);
        assert!(billing.reserve("acme", 1).is_ok());
        match billing.reserve("acme", 1) {
            Err(err) => assert!(err.starts_with("quota:")),
            Ok(_) => panic!("second page should be over the rate"),
        }
    }
}
