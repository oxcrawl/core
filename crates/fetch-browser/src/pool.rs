use async_trait::async_trait;
use crawl4rs_core::{BrowserConfig, CrawlError, FetchRequest, FetchedPage, Fetcher};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    Permanent,
    Hot,
    Cold,
}

#[async_trait]
pub trait BrowserSession: Send {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError>;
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
    launching: usize,
}

pub struct BrowserPool {
    factory: Arc<dyn BrowserFactory>,
    inner: Mutex<Inner>,
    returned: Notify,
    cold_ttl: Duration,
    hot_ttl: Duration,
    max_sessions: usize,
}

impl BrowserPool {
    pub fn new(factory: Arc<dyn BrowserFactory>) -> Arc<Self> {
        Arc::new(Self {
            factory,
            inner: Mutex::new(Inner {
                slots: HashMap::new(),
                next_id: 1,
                sessions: HashMap::new(),
                launching: 0,
            }),
            returned: Notify::new(),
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
        let key = format!(
            "{}:{}:{}:{}:{:?}:{:?}:{}:{}",
            cfg.headless,
            cfg.viewport_width,
            cfg.viewport_height,
            cfg.user_agent,
            cfg.proxy.as_ref().map(|p| &p.server),
            cfg.user_data_dir,
            cfg.text_mode,
            cfg.signed_transport
        );
        xxh3_64(key.as_bytes())
    }

    /// Start the resident browser before the first page arrives.
    pub async fn warm(&self, cfg: &BrowserConfig) -> Result<(), CrawlError> {
        let sig = Self::signature(cfg);
        {
            let inner = self.inner.lock().await;
            if inner.slots.values().any(|slot| slot.sig == sig) {
                return Ok(());
            }
        }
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
        self.returned.notify_waiters();
        Ok(())
    }

    pub async fn run(&self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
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
        let (id, mut session, hits, tier, session_id) = loop {
            let mut inner = self.inner.lock().await;
            self.evict_locked(&mut inner, Instant::now());
            if let Some(ready) = checkout(&mut inner, req, sig, false) {
                break ready;
            }
            if inner.slots.len() + inner.launching < self.max_sessions {
                inner.launching += 1;
                drop(inner);
                let launched = self.factory.launch(&req.browser).await;
                let mut inner = self.inner.lock().await;
                inner.launching = inner.launching.saturating_sub(1);
                let session = match launched {
                    Ok(session) => session,
                    Err(err) => {
                        self.returned.notify_waiters();
                        return Err(err);
                    }
                };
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
                if let Some(ready) = checkout(&mut inner, req, sig, false) {
                    break ready;
                }
                self.returned.notify_waiters();
                continue;
            }
            let resident = self.max_sessions == 1;
            let waiter = self.returned.notified();
            if let Some(ready) = checkout(&mut inner, req, sig, resident) {
                break ready;
            }
            drop(inner);
            waiter.await;
        };
        let page = session.go(req).await;
        // Guarded sessions are disposable: no background page, cookies, storage,
        // or pending authorization survives completion or a failed crawl.
        if req.network_policy.is_some() {
            drop(session);
            self.returned.notify_waiters();
            return page;
        }
        let mut inner = self.inner.lock().await;
        inner.slots.insert(
            id,
            Slot {
                sig,
                hits,
                tier,
                last: Instant::now(),
                session_id,
                session,
            },
        );
        self.returned.notify_waiters();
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
            if let Some(slot) = inner.slots.remove(&id) {
                if let Some(session_id) = slot.session_id {
                    inner.sessions.remove(&session_id);
                }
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
}

fn checkout(
    inner: &mut Inner,
    req: &FetchRequest,
    sig: u64,
    allow_resident: bool,
) -> Option<(u64, Box<dyn BrowserSession>, u32, Tier, Option<String>)> {
    let existing = req.session_id.as_ref().and_then(|session_id| {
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
    slot.hits += 1;
    slot.last = Instant::now();
    if slot.tier != Tier::Permanent && slot.hits >= 3 {
        slot.tier = Tier::Hot;
    }
    if let Some(session_id) = &req.session_id {
        slot.session_id = Some(session_id.clone());
        inner.sessions.insert(session_id.clone(), id);
    }
    Some((id, slot.session, slot.hits, slot.tier, slot.session_id))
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
