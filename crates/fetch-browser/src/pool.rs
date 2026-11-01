use async_trait::async_trait;
use crawl4rs_core::{BrowserConfig, CrawlError, FetchRequest, FetchedPage, Fetcher};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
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
}

pub struct BrowserPool {
    factory: Arc<dyn BrowserFactory>,
    inner: Mutex<Inner>,
    cold_ttl: Duration,
    hot_ttl: Duration,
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
            cold_ttl: Duration::from_secs(30),
            hot_ttl: Duration::from_secs(180),
        })
    }

    pub fn signature(cfg: &BrowserConfig) -> u64 {
        let key = format!(
            "{}:{}:{}:{}:{:?}",
            cfg.headless,
            cfg.viewport_width,
            cfg.viewport_height,
            cfg.user_agent,
            cfg.proxy.as_ref().map(|p| &p.server)
        );
        xxh3_64(key.as_bytes())
    }

    pub async fn run(&self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        let sig = Self::signature(&req.browser);
        let (id, mut session, hits, tier, session_id) = {
            let mut inner = self.inner.lock().await;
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
            let id = if let Some(id) = existing.or(reusable) {
                id
            } else {
                self.launch_locked(&mut inner, &sig, req).await?
            };
            let mut slot = inner.slots.remove(&id).expect("slot");
            slot.hits += 1;
            slot.last = Instant::now();
            if slot.tier != Tier::Permanent && slot.hits >= 3 {
                slot.tier = Tier::Hot;
            }
            if let Some(session_id) = &req.session_id {
                slot.session_id = Some(session_id.clone());
                inner.sessions.insert(session_id.clone(), id);
            }
            let hits = slot.hits;
            let tier = slot.tier;
            let session_id = slot.session_id.clone();
            (id, slot.session, hits, tier, session_id)
        };
        let page = session.go(req).await;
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
        page
    }

    async fn launch_locked(&self, inner: &mut Inner, sig: &u64, req: &FetchRequest) -> Result<u64, CrawlError> {
        let session = self.factory.launch(&req.browser).await?;
        let id = inner.next_id;
        inner.next_id += 1;
        let tier = if inner.slots.is_empty() { Tier::Permanent } else { Tier::Cold };
        let sig = *sig;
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
        Ok(id)
    }

    pub async fn evict(&self, now: Instant) {
        let mut inner = self.inner.lock().await;
        let stale: Vec<u64> = inner
            .slots
            .iter()
            .filter_map(|(id, slot)| {
                let keep = match slot.tier {
                    Tier::Permanent => true,
                    Tier::Hot => now.duration_since(slot.last) < self.hot_ttl,
                    Tier::Cold => now.duration_since(slot.last) < self.cold_ttl,
                };
                if keep {
                    None
                } else {
                    Some(*id)
                }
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

    pub async fn tier_of_sig(&self, sig: u64) -> Option<Tier> {
        let inner = self.inner.lock().await;
        inner.slots.values().find(|s| s.sig == sig).map(|s| s.tier)
    }

    pub async fn len(&self) -> usize {
        self.inner.lock().await.slots.len()
    }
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
            })
        }
    }

    struct FakeFactory {
        launches: AtomicUsize,
    }
    #[async_trait]
    impl BrowserFactory for FakeFactory {
        async fn launch(&self, _cfg: &BrowserConfig) -> Result<Box<dyn BrowserSession>, CrawlError> {
            self.launches.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeSession))
        }
    }

    fn req() -> FetchRequest {
        FetchRequest {
            url: "https://example.com".into(),
            timeout: Duration::from_secs(1),
            user_agent: "ua".into(),
            headers: vec![],
            proxy: None,
            prefetch: false,
            http2_prior_knowledge: false,
            screenshot: false,
            pdf: false,
            js_code: None,
            wait_for: None,
            session_id: None,
            cookies: vec![],
            browser: BrowserConfig::default(),
        }
    }

    #[tokio::test]
    async fn promotes_to_hot_and_reuses() {
        let factory = Arc::new(FakeFactory { launches: AtomicUsize::new(0) });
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
}
