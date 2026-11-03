use aho_corasick::AhoCorasick;
use crawl4rs_core::{CrawlerRunConfig, DeepStrategy, Link, Pipeline};
use crawl4rs_core::CrawlResult;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::fs;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use url::Url;

const CHECKPOINT_EVERY: usize = 16;
/// Best-first stays inside a small window so a high score is not buried behind a wide fan-out.
const SCORE_WINDOW: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub visited: Vec<String>,
    pub queue: Vec<Queued>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Queued {
    pub url: String,
    pub depth: u32,
    pub score: f64,
}

#[derive(Clone)]
struct Item {
    score_bits: u64,
    depth: u32,
    url: String,
}

impl PartialEq for Item {
    fn eq(&self, other: &Self) -> bool {
        self.score_bits == other.score_bits && self.url == other.url
    }
}
impl Eq for Item {}
impl PartialOrd for Item {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Item {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score_bits
            .cmp(&other.score_bits)
            .then_with(|| other.depth.cmp(&self.depth))
    }
}

pub async fn deep_crawl(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
    tx: Option<UnboundedSender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let deep = cfg.deep.clone().unwrap_or_default();
    let matcher = if deep.keywords.is_empty() {
        None
    } else {
        AhoCorasick::new(deep.keywords.iter().map(|k| k.to_ascii_lowercase())).ok()
    };
    let mut visited = HashSet::new();
    let mut results = Vec::new();
    let mut bfs = VecDeque::new();
    let mut dfs = Vec::new();
    let mut best = std::collections::BinaryHeap::new();
    if deep.resume {
        if let Some(path) = &deep.checkpoint_path {
            if let Ok(text) = fs::read_to_string(path) {
                if let Ok(saved) = serde_json::from_str::<Checkpoint>(&text) {
                    visited.extend(saved.visited);
                    for item in saved.queue {
                        push_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, item.url, item.depth, item.score);
                    }
                }
            }
        }
    }
    if visited.is_empty() && bfs.is_empty() && dfs.is_empty() && best.is_empty() {
        push_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, strip_fragment(start), 0, 1.0);
        if deep.seed_sitemap {
            if let Ok(origin) = Url::parse(start) {
                let origin = format!("{}://{}", origin.scheme(), origin.host_str().unwrap_or(""));
                if let Ok(urls) = crate::seed_sitemaps(pipeline.http.as_ref(), &origin, &pipeline.default_user_agent).await {
                    for url in urls {
                        let url = strip_fragment(&url);
                        if url == strip_fragment(start) {
                            continue;
                        }
                        push_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, url, 1, 0.5);
                    }
                }
            }
        }
    }
    let mut inflight_meta: Vec<Queued> = Vec::new();
    let mut inflight: Vec<JoinHandle<CrawlResult>> = Vec::new();
    let mut since_checkpoint = 0usize;
    loop {
        if results.len() >= deep.max_pages {
            abort_handles(&mut inflight);
            inflight_meta.clear();
            break;
        }
        let cap = window_cap(&deep.strategy, pipeline.memory.limit());
        while results.len() + inflight.len() < deep.max_pages && inflight.len() < cap {
            if matches!(deep.strategy, DeepStrategy::Bfs) {
                if let (Some(front), Some(oldest)) = (bfs.front(), inflight_meta.first()) {
                    if front.depth != oldest.depth {
                        break;
                    }
                }
            }
            let Some(item) = pop_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best) else {
                break;
            };
            if item.depth > deep.max_depth || !visited.insert(item.url.clone()) {
                continue;
            }
            if item.score < deep.score_threshold {
                continue;
            }
            if matches!(deep.strategy, DeepStrategy::Bfs) {
                if let Some(oldest) = inflight_meta.first() {
                    if item.depth != oldest.depth {
                        bfs.push_front(item);
                        break;
                    }
                }
            }
            inflight.push(spawn_page(pipeline, &cfg, &item.url));
            inflight_meta.push(item);
        }
        if inflight.is_empty() {
            break;
        }
        let (index, joined) = crate::window::wait_first(&mut inflight).await;
        let item = inflight_meta.swap_remove(index);
        let mut result = match joined {
            Ok(result) => result,
            Err(err) => CrawlResult::failure(&item.url, format!("crawl task failed: {err}")),
        };
        result.depth = item.depth;
        result.score = item.score;
        if let Some(tx) = &tx {
            let _ = tx.send(result.clone());
        }
        if item.depth < deep.max_depth {
            let mut links = follow_links(&result, &deep, &matcher);
            for href in &result.early_links {
                links.push(Link {
                    href: href.clone(),
                    text: String::new(),
                    ..Link::default()
                });
            }
            let mut queued = HashSet::new();
            for link in links {
                let href = strip_fragment(&link.href);
                if visited.contains(&href) || !queued.insert(href.clone()) {
                    continue;
                }
                let score = score_link(&link, &matcher);
                if score < deep.score_threshold {
                    continue;
                }
                push_strategy(
                    &deep.strategy,
                    &mut bfs,
                    &mut dfs,
                    &mut best,
                    href,
                    item.depth + 1,
                    score,
                );
            }
        }
        results.push(result);
        since_checkpoint += 1;
        if since_checkpoint >= CHECKPOINT_EVERY {
            save_checkpoint(&deep, &visited, &inflight_meta, &bfs, &dfs, &best);
            since_checkpoint = 0;
        }
    }
    save_checkpoint(&deep, &visited, &inflight_meta, &bfs, &dfs, &best);
    results
}

fn window_cap(strategy: &DeepStrategy, memory_limit: usize) -> usize {
    let limit = memory_limit.max(1);
    match strategy {
        DeepStrategy::BestFirst => limit.min(SCORE_WINDOW),
        DeepStrategy::Bfs | DeepStrategy::Dfs => limit,
    }
}

fn spawn_page(pipeline: &Pipeline, cfg: &CrawlerRunConfig, url: &str) -> JoinHandle<CrawlResult> {
    let pipeline = pipeline.clone();
    let mut one = cfg.clone();
    one.deep = None;
    one.adaptive = None;
    let url = url.to_string();
    tokio::spawn(async move { pipeline.arun(&url, &one).await })
}

fn abort_handles(handles: &mut Vec<JoinHandle<CrawlResult>>) {
    for handle in handles.drain(..) {
        handle.abort();
    }
}

fn push_strategy(strategy: &DeepStrategy, bfs: &mut VecDeque<Queued>, dfs: &mut Vec<Queued>, best: &mut std::collections::BinaryHeap<Item>, url: String, depth: u32, score: f64) {
    match strategy {
        DeepStrategy::Bfs => bfs.push_back(Queued { url, depth, score }),
        DeepStrategy::Dfs => dfs.push(Queued { url, depth, score }),
        DeepStrategy::BestFirst => best.push(Item {
            score_bits: score.to_bits() ^ (1u64 << 63),
            depth,
            url,
        }),
    }
}

fn pop_strategy(strategy: &DeepStrategy, bfs: &mut VecDeque<Queued>, dfs: &mut Vec<Queued>, best: &mut std::collections::BinaryHeap<Item>) -> Option<Queued> {
    match strategy {
        DeepStrategy::Bfs => bfs.pop_front(),
        DeepStrategy::Dfs => dfs.pop(),
        DeepStrategy::BestFirst => best.pop().map(|item| Queued {
            url: item.url,
            depth: item.depth,
            score: f64::from_bits(item.score_bits ^ (1u64 << 63)),
        }),
    }
}

fn follow_links(result: &CrawlResult, deep: &crawl4rs_core::DeepCrawlConfig, _matcher: &Option<AhoCorasick>) -> Vec<Link> {
    let mut links = result.links.internal.clone();
    if deep.include_external {
        links.extend(result.links.external.clone());
    }
    links.retain(|link| allowed(link, deep));
    links
}

fn allowed(link: &Link, deep: &crawl4rs_core::DeepCrawlConfig) -> bool {
    if is_cdn_cgi(&link.href) {
        return false;
    }
    let Ok(url) = Url::parse(&link.href) else {
        return false;
    };
    let host = url.host_str().unwrap_or("");
    if !deep.allow_domains.is_empty() && !deep.allow_domains.iter().any(|d| host.ends_with(d)) {
        return false;
    }
    if deep.block_domains.iter().any(|d| host.ends_with(d)) {
        return false;
    }
    if !deep.url_patterns.is_empty() && !deep.url_patterns.iter().any(|pat| glob_match(pat, url.path())) {
        return false;
    }
    true
}

fn glob_match(pattern: &str, path: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return path.contains(pattern);
    }
    let mut rest = path;
    if !pattern.starts_with('*') {
        if !rest.starts_with(parts[0]) {
            return false;
        }
        rest = &rest[parts[0].len()..];
    }
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if i + 1 == parts.len() && !pattern.ends_with('*') {
            return rest.ends_with(part);
        }
        if let Some(pos) = rest.find(part) {
            rest = &rest[pos + part.len()..];
        } else {
            return false;
        }
    }
    true
}

fn score_link(link: &Link, matcher: &Option<AhoCorasick>) -> f64 {
    let intrinsic = intrinsic_score(link);
    let Some(matcher) = matcher else {
        return intrinsic;
    };
    let hay = format!("{} {}", link.href, link.text).to_ascii_lowercase();
    let hits = matcher.find_iter(&hay).count() as f64;
    let contextual = (hits / matcher.patterns_len().max(1) as f64).min(1.0);
    intrinsic * 0.3 + contextual * 0.7
}

fn intrinsic_score(link: &Link) -> f64 {
    let mut score: f64 = 0.2;
    let text = link.text.trim();
    if !text.is_empty() && !matches!(text.to_ascii_lowercase().as_str(), "click here" | "here" | "read more") {
        score += 0.3;
    }
    if let Ok(url) = Url::parse(&link.href) {
        let path = url.path();
        let segments = path.split('/').filter(|part| !part.is_empty()).count();
        if segments > 0 && segments <= 4 && !path.contains('?') {
            score += 0.3;
        }
        if path.chars().any(|ch| ch.is_ascii_alphabetic()) {
            score += 0.2;
        }
    }
    score.min(1.0)
}

pub(crate) fn strip_fragment(url: &str) -> String {
    match Url::parse(url) {
        Ok(mut url) => {
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => url.to_string(),
    }
}

pub(crate) fn is_cdn_cgi(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    let path = parsed.path();
    path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/")
}

fn save_checkpoint(
    deep: &crawl4rs_core::DeepCrawlConfig,
    visited: &HashSet<String>,
    inflight: &[Queued],
    bfs: &VecDeque<Queued>,
    dfs: &Vec<Queued>,
    best: &std::collections::BinaryHeap<Item>,
) {
    let Some(path) = &deep.checkpoint_path else {
        return;
    };
    let mut inflight_urls = HashSet::new();
    let mut queue = Vec::with_capacity(inflight.len() + bfs.len() + dfs.len() + best.len());
    for item in inflight {
        inflight_urls.insert(item.url.clone());
        queue.push(item.clone());
    }
    queue.extend(bfs.iter().cloned());
    queue.extend(dfs.iter().cloned());
    for item in best.iter() {
        queue.push(Queued {
            url: item.url.clone(),
            depth: item.depth,
            score: f64::from_bits(item.score_bits ^ (1u64 << 63)),
        });
    }
    let saved = Checkpoint {
        visited: visited
            .iter()
            .filter(|url| !inflight_urls.contains(*url))
            .cloned()
            .collect(),
        queue,
    };
    if let Ok(text) = serde_json::to_string(&saved) {
        let _ = fs::write(path, text);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use crawl4rs_core::{
        AllowAllRobots, BrowserConfig, CacheMode, CrawlError, CrawlerRunConfig, FetchMode,
        FetchRequest, FetchedPage, Fetcher, Link, LinkSet, MarkdownBody, MediaSet, NoLimit,
        NoMemoryGate, NullCache, PageProcessor, Pipeline, ProcessedPage,
    };
    use std::collections::BTreeMap;
    use std::sync::Arc;

    struct MapFetch;

    #[async_trait]
    impl Fetcher for MapFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: Vec::new(),
                body: Vec::new(),
                early_links: Vec::new(),
                screenshot: None,
                pdf: None,
                js_result: None,
            ..FetchedPage::default()
            })
        }
    }

    struct LinkProc;

    impl PageProcessor for LinkProc {
        fn process(&self, page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
            let mut links = LinkSet::default();
            if page.final_url.contains("/start") {
                links.internal.push(Link {
                    href: "https://example.com/next".into(),
                    text: "next".into(),
                    ..Link::default()
                });
            }
            ProcessedPage {
                cleaned_html: String::new(),
                fit_html: String::new(),
                markdown: MarkdownBody { raw: String::new(), fit: String::new(), ..MarkdownBody::default() },
                links,
                media: MediaSet::default(),
                metadata: BTreeMap::new(),
                tables: Vec::new(),
                plain_text: String::new(),
            }
        }
    }

    struct NoExtract;

    #[async_trait]
    impl crawl4rs_core::Extractor for NoExtract {
        async fn extract(
            &self,
            _page: &ProcessedPage,
            _html: &str,
            _cfg: &CrawlerRunConfig,
        ) -> Result<Option<serde_json::Value>, CrawlError> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn bfs_follows_one_internal_link() {
        let fetch = Arc::new(MapFetch);
        let pipeline = Pipeline {
            http: fetch.clone(),
            browser: fetch,
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(LinkProc),
            extract: Arc::new(NoExtract),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: "test".into(),
            hooks: Arc::new(crawl4rs_core::NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = false;
        cfg.deep = Some(crawl4rs_core::DeepCrawlConfig {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: 5,
            ..crawl4rs_core::DeepCrawlConfig::default()
        });
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg, None).await;
        let urls: Vec<_> = pages.iter().map(|p| p.url.clone()).collect();
        assert_eq!(urls.len(), 2);
        assert!(urls[0].contains("/start"));
        assert!(urls[1].contains("/next"));
        assert_eq!(pages[1].depth, 1);
    }

    struct NoiseProc;

    impl PageProcessor for NoiseProc {
        fn process(&self, page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
            let mut links = LinkSet::default();
            if page.final_url.contains("/start") {
                links.internal.push(Link {
                    href: "https://example.com/start#section".into(),
                    text: "here".into(),
                    ..Link::default()
                });
                links.internal.push(Link {
                    href: "https://example.com/cdn-cgi/content?id=1".into(),
                    text: String::new(),
                    ..Link::default()
                });
                links.internal.push(Link {
                    href: "https://example.com/post#top".into(),
                    text: "post".into(),
                    ..Link::default()
                });
                links.internal.push(Link {
                    href: "https://example.com/post".into(),
                    text: "post again".into(),
                    ..Link::default()
                });
            }
            ProcessedPage {
                cleaned_html: String::new(),
                fit_html: String::new(),
                markdown: MarkdownBody { raw: String::new(), fit: String::new(), ..MarkdownBody::default() },
                links,
                media: MediaSet::default(),
                metadata: BTreeMap::new(),
                tables: Vec::new(),
                plain_text: String::new(),
            }
        }
    }

    #[tokio::test]
    async fn bfs_skips_fragment_and_cdn_cgi() {
        let fetch = Arc::new(MapFetch);
        let pipeline = Pipeline {
            http: fetch.clone(),
            browser: fetch,
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(NoiseProc),
            extract: Arc::new(NoExtract),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: "test".into(),
            hooks: Arc::new(crawl4rs_core::NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = false;
        cfg.deep = Some(crawl4rs_core::DeepCrawlConfig {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: 8,
            ..crawl4rs_core::DeepCrawlConfig::default()
        });
        let pages = deep_crawl(&pipeline, "https://example.com/start#ignored", cfg, None).await;
        let urls: Vec<_> = pages.iter().map(|page| page.url.clone()).collect();
        assert_eq!(
            urls,
            vec![
                "https://example.com/start".to_string(),
                "https://example.com/post".to_string(),
            ]
        );
    }

    struct FanProc;

    impl PageProcessor for FanProc {
        fn process(&self, page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
            let mut links = LinkSet::default();
            if page.final_url.contains("/start") {
                links.internal.push(Link {
                    href: "https://example.com/a".into(),
                    text: "a".into(),
                    ..Link::default()
                });
                links.internal.push(Link {
                    href: "https://example.com/b".into(),
                    text: "b".into(),
                    ..Link::default()
                });
            }
            ProcessedPage {
                cleaned_html: String::new(),
                fit_html: String::new(),
                markdown: MarkdownBody { raw: String::new(), fit: String::new(), ..MarkdownBody::default() },
                links,
                media: MediaSet::default(),
                metadata: BTreeMap::new(),
                tables: Vec::new(),
                plain_text: String::new(),
            }
        }
    }

    struct OverlapFetch {
        current: Arc<std::sync::atomic::AtomicUsize>,
        peak: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl Fetcher for OverlapFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            let now = self.current.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            self.peak.fetch_max(now, std::sync::atomic::Ordering::SeqCst);
            if !req.url.contains("/start") {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            }
            self.current.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: Vec::new(),
                body: Vec::new(),
                early_links: Vec::new(),
                screenshot: None,
                pdf: None,
                js_result: None,
            ..FetchedPage::default()
            })
        }
    }

    #[tokio::test]
    async fn bfs_overlaps_same_depth() {
        let current = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = Arc::new(OverlapFetch {
            current: current.clone(),
            peak: peak.clone(),
        });
        let pipeline = Pipeline {
            http: fetch.clone(),
            browser: fetch,
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(FanProc),
            extract: Arc::new(NoExtract),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: "test".into(),
            hooks: Arc::new(crawl4rs_core::NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = false;
        cfg.deep = Some(crawl4rs_core::DeepCrawlConfig {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: 5,
            ..crawl4rs_core::DeepCrawlConfig::default()
        });
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg, None).await;
        assert_eq!(pages.len(), 3);
        assert!(pages[0].url.contains("/start"));
        assert!(peak.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    }
}
