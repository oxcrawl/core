use async_trait::async_trait;
use crawl4rs_core::{BrowserConfig, CrawlError, FetchRequest, FetchedPage, Fetcher};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use xxhash_rust::xxh3::Xxh3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    Permanent,
    Hot,
    Cold,
}

#[async_trait]
pub trait BrowserSession: Send {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError>;

    fn is_running(&mut self) -> bool {
        true
    }

    /// A guarded request may return the process to the pool after its context is gone.
    fn guarded_context_disposed(&self) -> bool {
        false
    }
}

#[async_trait]
pub trait BrowserFactory: Send + Sync {
    async fn launch(&self, cfg: &BrowserConfig) -> Result<Box<dyn BrowserSession>, CrawlError>;
}

struct Slot {
    sig: u64,
    hits: u32,
    tier: Tier,
    last: Instant,
    session_id: Option<String>,
    session: Box<dyn BrowserSession>,
}

struct Inner {
    slots: HashMap<u64, Slot>,
    next_id: u64,
    sessions: HashMap<String, u64>,
}

pub struct BrowserPool {
    factory: Arc<dyn BrowserFactory>,
    inner: Mutex<Inner>,
    returned: Notify,
    active: AtomicUsize,
    cold_ttl: Duration,
    hot_ttl: Duration,
    max_sessions: usize,
}

// This guard sits outside all awaits. Cancellation during launch or
// navigation releases capacity and wakes callers even if no session returns.
struct Activity<'a>(&'a BrowserPool);

impl Drop for Activity<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
        self.0.returned.notify_waiters();
    }
}

impl BrowserPool {
    pub fn new(factory: Arc<dyn BrowserFactory>) -> Arc<Self> {
        Arc::new(Self {
            factory,
            inner: Mutex::new(Inner {
                slots: HashMap::new(),
                next_id: 1,
                sessions: HashMap::new(),
            }),
            returned: Notify::new(),
            active: AtomicUsize::new(0),
            cold_ttl: Duration::from_secs(30),
            hot_ttl: Duration::from_secs(180),
            max_sessions: std::env::var("OXCRAWL_BROWSERS")
                .or_else(|_| std::env::var("CRAWL4RS_BROWSERS"))
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(4)
                .max(1),
        })
    }

    pub fn signature(cfg: &BrowserConfig) -> u64 {
        let mut key = Xxh3::new();
        (
            std::mem::discriminant(&cfg.browser_type),
            cfg.headless,
            cfg.viewport_width,
            cfg.viewport_height,
            &cfg.user_agent,
            cfg.proxy
                .as_ref()
                .map(|p| (&p.server, &p.username, &p.password)),
            &cfg.user_data_dir,
            cfg.text_mode,
            cfg.signed_transport,
            cfg.ignore_https_errors,
            &cfg.extra_args,
        )
            .hash(&mut key);
        key.finish()
    }

    // Hold inner while changing the count or transferring a session.
    fn occupy(&self) -> Activity<'_> {
        self.active.fetch_add(1, Ordering::Relaxed);
        Activity(self)
    }

    fn available(&self, inner: &Inner) -> bool {
        inner.slots.len() + self.active.load(Ordering::Relaxed) < self.max_sessions
    }

    /// Start the resident browser before the first page arrives.
    pub async fn warm(self: &Arc<Self>, cfg: &BrowserConfig) -> Result<(), CrawlError> {
        crawl4rs_async::island::initialize();
        let pool = Arc::clone(self);
        let cfg = cfg.clone();
        crawl4rs_async::island::spawn(async move { pool.warm_on_island(&cfg).await }).await
    }

    async fn warm_on_island(&self, cfg: &BrowserConfig) -> Result<(), CrawlError> {
        let sig = Self::signature(cfg);
        let activity = {
            let inner = self.inner.lock().await;
            if inner.slots.values().any(|slot| slot.sig == sig) || !self.available(&inner) {
                return Ok(());
            }
            self.occupy()
        };
        let session = self.factory.launch(cfg).await?;
        let mut inner = self.inner.lock().await;
        if inner.slots.values().any(|slot| slot.sig == sig) {
            return Ok(());
        }
        let id = inner.next_id;
        inner.next_id += 1;
        let tier = if inner.slots.is_empty() {
            Tier::Permanent
        } else {
            Tier::Cold
        };
        inner.slots.insert(
            id,
            Slot {
                sig,
                hits: 0,
                tier,
                last: Instant::now(),
                session_id: None,
                session,
            },
        );
        drop(activity);
        Ok(())
    }

    /// Run a browser fetch on the excluded Tokio island (CDP WebSocket + timers).
    pub async fn run(self: &Arc<Self>, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        crawl4rs_async::island::initialize();
        let pool = Arc::clone(self);
        let req = req.clone();
        crawl4rs_async::island::spawn(async move { pool.run_on_island(&req).await }).await
    }

    async fn run_on_island(&self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        let deadline = Instant::now() + req.timeout;
        let mut stage = "admission";
        match tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            self.run_until(req, deadline, &mut stage),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(CrawlError::fetch(format!(
                "browser {stage} exceeded the request deadline"
            ))
            .diagnosed(crawl4rs_core::FailureCode::BrowserDeadline)),
        }
    }

    async fn run_until(
        &self,
        req: &FetchRequest,
        deadline: Instant,
        stage: &mut &'static str,
    ) -> Result<FetchedPage, CrawlError> {
        if req.signing.is_some()
            && (!req.browser.signed_transport
                || req.browser.ignore_https_errors
                || req.browser.user_data_dir.is_some()
                || !req.browser.extra_args.is_empty()
                || req.browser.proxy.is_some()
                || req.proxy.is_some())
        {
            return Err(CrawlError::fetch(
                "signed browser transport requires hardened settings without TLS bypass or custom flags",
            ));
        }
        let sig = Self::signature(&req.browser);
        let mut pool_wait = Some(crawl4rs_core::latency::Phase::start("browser_pool_wait"));
        let ((id, mut slot), activity) = loop {
            let waiter = self.returned.notified();
            let mut inner = self.inner.lock().await;
            self.evict_locked(&mut inner, Instant::now());
            if let Some(ready) = checkout(&mut inner, req, sig, false) {
                break (ready, self.occupy());
            }
            let retired = if self.available(&inner) {
                None
            } else {
                if self.max_sessions == 1
                    && req.network_policy.is_none()
                    && let Some(ready) = checkout(&mut inner, req, sig, true)
                {
                    break (ready, self.occupy());
                }
                let idle = inner
                    .slots
                    .iter()
                    .filter(|(_, slot)| slot.session_id.is_none())
                    .min_by_key(|(_, slot)| {
                        let reuse = match slot.tier {
                            Tier::Cold => 0,
                            Tier::Hot => 1,
                            Tier::Permanent => 2,
                        };
                        (reuse, slot.last)
                    })
                    .map(|(id, _)| *id);
                idle.and_then(|id| inner.slots.remove(&id))
            };
            if self.available(&inner) {
                let activity = self.occupy();
                drop(inner);
                drop(retired);
                pool_wait.take().unwrap().complete(true);
                *stage = "launch";
                let launch = crawl4rs_core::latency::Phase::start("browser_launch");
                let session = self.factory.launch(&req.browser).await;
                launch.complete(session.is_ok());
                let session = session?;
                let mut inner = self.inner.lock().await;
                let id = inner.next_id;
                inner.next_id += 1;
                let tier = if inner.slots.is_empty() {
                    Tier::Permanent
                } else {
                    Tier::Cold
                };
                let slot = Slot {
                    sig,
                    hits: 1,
                    tier,
                    last: Instant::now(),
                    session_id: req.session_id.clone(),
                    session,
                };
                break ((id, slot), activity);
            }
            drop(inner);
            waiter.await;
        };
        if let Some(wait) = pool_wait {
            wait.complete(true);
        }
        *stage = "navigation";
        let mut request = req.clone();
        request.timeout = deadline.saturating_duration_since(Instant::now());
        let page = slot.session.go(&request).await;
        let guarded = req.network_policy.is_some();
        if guarded && !slot.session.guarded_context_disposed() {
            drop(slot);
            drop(activity);
            return page;
        }
        if guarded {
            slot.session_id = None;
        }
        let mut inner = self.inner.lock().await;
        if let Some(key) = &slot.session_id {
            inner.sessions.insert(key.clone(), id);
        }
        slot.sig = sig;
        slot.last = Instant::now();
        inner.slots.insert(id, slot);
        drop(activity);
        page
    }

    fn evict_locked(&self, inner: &mut Inner, now: Instant) {
        let stale: Vec<u64> = inner
            .slots
            .iter()
            .filter_map(|(id, slot)| {
                let keep = match slot.tier {
                    Tier::Permanent => true,
                    Tier::Hot => now.duration_since(slot.last) < self.hot_ttl,
                    Tier::Cold => now.duration_since(slot.last) < self.cold_ttl,
                };
                if keep { None } else { Some(*id) }
            })
            .collect();
        for id in stale {
            if let Some(slot) = inner.slots.remove(&id)
                && let Some(session_id) = slot.session_id
            {
                inner.sessions.remove(&session_id);
            }
        }
    }

    pub async fn evict(&self, now: Instant) {
        let mut inner = self.inner.lock().await;
        self.evict_locked(&mut inner, now);
        self.returned.notify_waiters();
    }

    pub async fn tier_of_sig(&self, sig: u64) -> Option<Tier> {
        let inner = self.inner.lock().await;
        inner.slots.values().find(|s| s.sig == sig).map(|s| s.tier)
    }

    pub async fn len(&self) -> usize {
        self.inner.lock().await.slots.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.inner.lock().await.slots.is_empty()
    }
}

fn checkout(
    inner: &mut Inner,
    req: &FetchRequest,
    sig: u64,
    allow_resident: bool,
) -> Option<(u64, Slot)> {
    let requested_session = req
        .session_id
        .as_ref()
        .filter(|_| req.network_policy.is_none());
    let existing = requested_session.and_then(|session_id| {
        inner
            .sessions
            .get(session_id)
            .copied()
            .filter(|id| inner.slots.contains_key(id))
    });
    let reusable = inner
        .slots
        .iter()
        .find(|(_, slot)| slot.sig == sig && slot.session_id.is_none())
        .map(|(id, _)| *id);
    let resident = if allow_resident && req.session_id.is_none() {
        inner
            .slots
            .iter()
            .find(|(_, slot)| slot.tier == Tier::Permanent && slot.session_id.is_none())
            .map(|(id, _)| *id)
    } else {
        None
    };
    let id = existing.or(reusable).or(resident)?;
    let mut slot = inner.slots.remove(&id)?;
    if let Some(session_id) = &slot.session_id {
        inner.sessions.remove(session_id);
    }
    if !slot.session.is_running() {
        return None;
    }
    slot.hits += 1;
    if slot.tier != Tier::Permanent && slot.hits >= 3 {
        slot.tier = Tier::Hot;
    }
    if let Some(session_id) = requested_session {
        slot.session_id = Some(session_id.clone());
    }
    Some((id, slot))
}

pub struct BrowserFetcher {
    pool: Arc<BrowserPool>,
}

impl BrowserFetcher {
    pub fn new(pool: Arc<BrowserPool>) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &Arc<BrowserPool> {
        &self.pool
    }
}

#[async_trait]
impl Fetcher for BrowserFetcher {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        self.pool.run(&req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FakeSession;
    #[async_trait]
    impl BrowserSession for FakeSession {
        async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url.clone(),
                status: 200,
                headers: vec![],
                body: b"<html>rendered</html>".to_vec(),
                early_links: vec![],
                screenshot: None,
                pdf: None,
                js_result: Some("ok".into()),
                ..FetchedPage::default()
            })
        }
    }

    struct FakeFactory {
        launches: AtomicUsize,
    }
    #[async_trait]
    impl BrowserFactory for FakeFactory {
        async fn launch(
            &self,
            _cfg: &BrowserConfig,
        ) -> Result<Box<dyn BrowserSession>, CrawlError> {
            self.launches.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeSession))
        }
    }

    #[tokio::test]
    async fn browser_launch_consumes_the_navigation_budget() {
        struct DelayedLaunch;
        struct ReportBudget;
        #[async_trait]
        impl BrowserFactory for DelayedLaunch {
            async fn launch(
                &self,
                _: &BrowserConfig,
            ) -> Result<Box<dyn BrowserSession>, CrawlError> {
                tokio::time::sleep(Duration::from_millis(40)).await;
                Ok(Box::new(ReportBudget))
            }
        }
        #[async_trait]
        impl BrowserSession for ReportBudget {
            async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert!(req.timeout <= Duration::from_millis(475));
                Ok(FetchedPage {
                    status: 200,
                    ..Default::default()
                })
            }
        }
        let pool = BrowserPool::new(Arc::new(DelayedLaunch));
        let req = FetchRequest {
            timeout: Duration::from_millis(500),
            ..req()
        };
        assert_eq!(pool.run(&req).await.unwrap().status, 200);
    }

    #[tokio::test]
    async fn native_browser_deadline_cancels_a_stuck_launch_and_releases_capacity() {
        struct StuckLaunch(AtomicUsize);
        #[async_trait]
        impl BrowserFactory for StuckLaunch {
            async fn launch(
                &self,
                _: &BrowserConfig,
            ) -> Result<Box<dyn BrowserSession>, CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(Box::new(FakeSession))
                }
            }
        }
        let mut pool = BrowserPool::new(Arc::new(StuckLaunch(AtomicUsize::new(0))));
        Arc::get_mut(&mut pool).unwrap().max_sessions = 1;
        let first = FetchRequest {
            timeout: Duration::from_millis(15),
            ..req()
        };
        let error = tokio::time::timeout(Duration::from_secs(1), pool.run(&first))
            .await
            .expect("the pool must enforce its own deadline")
            .unwrap_err();
        assert_eq!(
            error.failure_code(),
            crawl4rs_core::FailureCode::BrowserDeadline
        );
        assert!(error.to_string().contains("launch"));
        assert_eq!(pool.run(&req()).await.unwrap().status, 200);
    }

    #[tokio::test]
    async fn browser_pool_replaces_an_idle_incompatible_browser() {
        let factory = Arc::new(FakeFactory {
            launches: AtomicUsize::new(0),
        });
        let mut pool = BrowserPool::new(factory.clone());
        Arc::get_mut(&mut pool).unwrap().max_sessions = 2;
        let resident = BrowserConfig::default();
        let idle = BrowserConfig {
            viewport_width: 1000,
            ..resident.clone()
        };
        pool.warm(&resident).await.unwrap();
        pool.warm(&idle).await.unwrap();
        let req = FetchRequest {
            browser: BrowserConfig {
                viewport_width: 1100,
                ..resident.clone()
            },
            timeout: Duration::from_millis(100),
            ..req()
        };
        assert_eq!(pool.run(&req).await.unwrap().status, 200);
        assert_eq!(factory.launches.load(Ordering::SeqCst), 3);
        assert_eq!(
            pool.tier_of_sig(BrowserPool::signature(&resident)).await,
            Some(Tier::Permanent)
        );
        assert_eq!(pool.tier_of_sig(BrowserPool::signature(&idle)).await, None);
    }

    #[tokio::test]
    async fn cancelled_browser_launch_releases_the_only_slot() {
        struct FirstLaunchStalls(AtomicUsize);
        #[async_trait]
        impl BrowserFactory for FirstLaunchStalls {
            async fn launch(
                &self,
                _: &BrowserConfig,
            ) -> Result<Box<dyn BrowserSession>, CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    Ok(Box::new(FakeSession))
                }
            }
        }

        let factory = Arc::new(FirstLaunchStalls(AtomicUsize::new(0)));
        let mut pool = BrowserPool::new(factory.clone());
        Arc::get_mut(&mut pool).unwrap().max_sessions = 1;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), pool.run(&req()))
                .await
                .is_err()
        );
        assert_eq!(factory.0.load(Ordering::SeqCst), 1);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), pool.run(&req()))
                .await
                .unwrap()
                .is_ok()
        );
    }

    fn req() -> FetchRequest {
        FetchRequest {
            url: "https://example.com".into(),
            timeout: Duration::from_secs(1),
            user_agent: "ua".into(),
            ..FetchRequest::default()
        }
    }

    #[tokio::test]
    async fn promotes_to_hot_and_reuses() {
        let factory = Arc::new(FakeFactory {
            launches: AtomicUsize::new(0),
        });
        let pool = BrowserPool::new(factory.clone());
        let sig = BrowserPool::signature(&BrowserConfig::default());
        for _ in 0..3 {
            let page = pool.run(&req()).await.unwrap();
            assert!(page.body.starts_with(b"<html>"));
        }
        assert_eq!(factory.launches.load(Ordering::SeqCst), 1);
        assert_eq!(pool.tier_of_sig(sig).await, Some(Tier::Permanent));
        assert_eq!(pool.len().await, 1);
    }

    #[tokio::test]
    async fn warm_reuses_the_permanent_slot() {
        let factory = Arc::new(FakeFactory {
            launches: AtomicUsize::new(0),
        });
        let pool = BrowserPool::new(factory.clone());
        pool.warm(&BrowserConfig::default()).await.unwrap();
        assert_eq!(factory.launches.load(Ordering::SeqCst), 1);
        let page = pool.run(&req()).await.unwrap();
        assert!(page.body.starts_with(b"<html>"));
        assert_eq!(factory.launches.load(Ordering::SeqCst), 1);
        assert_eq!(pool.len().await, 1);
    }
}
