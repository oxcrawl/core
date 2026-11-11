use aho_corasick::AhoCorasick;
use crawl4rs_core::CrawlResult;
use crawl4rs_core::{CrawlerRunConfig, DeepStrategy, Link, Pipeline};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use tokio::sync::mpsc::Sender;
use tokio::task::JoinHandle;
use url::Url;

const CHECKPOINT_EVERY: usize = 16;
/// Best-first stays inside a small window so a high score is not buried behind a wide fan-out.
const SCORE_WINDOW: usize = 8;
/// Hot frontier. Anything past this is appended to the spill file.
const FRONTIER_RAM: usize = 4096;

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

impl Item {
    fn from_queued(item: Queued) -> Self {
        Self {
            score_bits: item.score.to_bits() ^ (1u64 << 63),
            depth: item.depth,
            url: item.url,
        }
    }

    fn into_queued(self) -> Queued {
        Queued {
            url: self.url,
            depth: self.depth,
            score: f64::from_bits(self.score_bits ^ (1u64 << 63)),
        }
    }
}

pub async fn deep_crawl(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let deep = cfg.deep.clone().unwrap_or_default();
    if !deep.resume {
        if let Some(path) = &deep.checkpoint_path {
            let _ = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(path);
        }
    }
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
    let spill_path = deep
        .checkpoint_path
        .as_ref()
        .map(|path| PathBuf::from(format!("{path}.spill")))
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("crawl4rs-frontier-{}", std::process::id()))
        });
    let mut spill = if deep.resume {
        if let Some(path) = &deep.checkpoint_path {
            if let Some(saved) = load_checkpoint(path) {
                visited.extend(saved.visited);
                for item in saved.queue {
                    push_hot(&deep.strategy, &mut bfs, &mut dfs, &mut best, item);
                }
                crate::spill::Spill::resume(spill_path, saved.spill_pos)
            } else {
                crate::spill::Spill::open(spill_path, deep.checkpoint_path.is_none())
            }
        } else {
            crate::spill::Spill::open(spill_path, true)
        }
    } else {
        crate::spill::Spill::open(spill_path, deep.checkpoint_path.is_none())
    };
    if visited.is_empty()
        && bfs.is_empty()
        && dfs.is_empty()
        && best.is_empty()
        && spill.pending() == 0
    {
        push_strategy(
            &deep.strategy,
            &mut bfs,
            &mut dfs,
            &mut best,
            &mut spill,
            strip_fragment(start),
            0,
            1.0,
        );
        if deep.seed_sitemap && !matches!(deep.sitemap, crawl4rs_core::SitemapMode::Skip) {
            if let Ok(origin) = Url::parse(start) {
                let origin = origin.origin().ascii_serialization();
                if let Ok(urls) =
                    crate::seed_sitemaps(pipeline, &origin, &cfg).await
                {
                    for url in urls {
                        let url = strip_fragment(&url);
                        if url == strip_fragment(start) {
                            continue;
                        }
                        push_strategy(
                            &deep.strategy,
                            &mut bfs,
                            &mut dfs,
                            &mut best,
                            &mut spill,
                            url,
                            1,
                            0.5,
                        );
                    }
                }
            }
        }
    }
    let mut inflight_meta: Vec<Queued> = Vec::new();
    let mut inflight: Vec<JoinHandle<CrawlResult>> = Vec::new();
    let mut since_checkpoint = 0usize;
    let mut completed = 0usize;
    let mut fresh_visits = Vec::new();
    let keep_results = tx.is_none();
    loop {
        if completed >= deep.max_pages {
            abort_handles(&mut inflight);
            inflight_meta.clear();
            break;
        }
        let cap = window_cap(&deep.strategy, pipeline.memory.limit());
        while completed + inflight.len() < deep.max_pages && inflight.len() < cap {
            if matches!(deep.strategy, DeepStrategy::Bfs) {
                if let (Some(front), Some(oldest)) = (bfs.front(), inflight_meta.first()) {
                    if front.depth != oldest.depth {
                        break;
                    }
                }
            }
            let Some(item) =
                pop_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, &mut spill)
            else {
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
                    &mut spill,
                    href,
                    item.depth + 1,
                    score,
                );
            }
        }
        fresh_visits.push(item.url.clone());
        completed += 1;
        if let Some(tx) = &tx {
            if tx.send(result).await.is_err() {
                abort_handles(&mut inflight);
                break;
            }
        } else if keep_results {
            results.push(result);
        }
        since_checkpoint += 1;
        if since_checkpoint >= CHECKPOINT_EVERY {
            write_checkpoint(
                &deep,
                &fresh_visits,
                &inflight_meta,
                &bfs,
                &dfs,
                &best,
                &spill,
            );
            fresh_visits.clear();
            since_checkpoint = 0;
        }
    }
    write_checkpoint(
        &deep,
        &fresh_visits,
        &inflight_meta,
        &bfs,
        &dfs,
        &best,
        &spill,
    );
    results
}

fn window_cap(strategy: &DeepStrategy, memory_limit: usize) -> usize {
    let limit = memory_limit.max(1);
    match strategy {
        DeepStrategy::BestFirst => limit.min(SCORE_WINDOW),
        // The memory gate still caps bodies in flight. The extra tasks are
        // the ones waiting to dial while a finished page is parsed.
        DeepStrategy::Bfs | DeepStrategy::Dfs => limit.saturating_mul(2),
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

fn push_hot(
    strategy: &DeepStrategy,
    bfs: &mut VecDeque<Queued>,
    dfs: &mut Vec<Queued>,
    best: &mut std::collections::BinaryHeap<Item>,
    item: Queued,
) {
    match strategy {
        DeepStrategy::Bfs => bfs.push_back(item),
        DeepStrategy::Dfs => dfs.push(item),
        DeepStrategy::BestFirst => best.push(Item::from_queued(item)),
    }
}

fn push_strategy(
    strategy: &DeepStrategy,
    bfs: &mut VecDeque<Queued>,
    dfs: &mut Vec<Queued>,
    best: &mut std::collections::BinaryHeap<Item>,
    spill: &mut crate::spill::Spill,
    url: String,
    depth: u32,
    score: f64,
) {
    let item = Queued { url, depth, score };
    match strategy {
        DeepStrategy::Bfs => {
            if spill.pending() > 0 || bfs.len() >= FRONTIER_RAM {
                spill.push_all(std::slice::from_ref(&item));
            } else {
                bfs.push_back(item);
            }
        }
        DeepStrategy::Dfs => {
            dfs.push(item);
            if dfs.len() > FRONTIER_RAM {
                let overflow = dfs.len() - FRONTIER_RAM;
                let cold: Vec<Queued> = dfs.drain(..overflow).collect();
                spill.push_all(&cold);
            }
        }
        DeepStrategy::BestFirst => {
            best.push(Item::from_queued(item));
            if best.len() > FRONTIER_RAM {
                let mut all = std::mem::take(best).into_vec();
                all.sort();
                let overflow = all.len() - FRONTIER_RAM;
                let cold: Vec<Queued> = all.drain(..overflow).map(Item::into_queued).collect();
                spill.push_all(&cold);
                *best = std::collections::BinaryHeap::from(all);
            }
        }
    }
}

fn pop_strategy(
    strategy: &DeepStrategy,
    bfs: &mut VecDeque<Queued>,
    dfs: &mut Vec<Queued>,
    best: &mut std::collections::BinaryHeap<Item>,
    spill: &mut crate::spill::Spill,
) -> Option<Queued> {
    match strategy {
        DeepStrategy::Bfs => {
            if let Some(item) = bfs.pop_front() {
                return Some(item);
            }
            bfs.extend(spill.refill(FRONTIER_RAM));
            bfs.pop_front()
        }
        DeepStrategy::Dfs => {
            if let Some(item) = dfs.pop() {
                return Some(item);
            }
            dfs.extend(spill.refill::<Queued>(FRONTIER_RAM));
            dfs.pop()
        }
        DeepStrategy::BestFirst => {
            if let Some(item) = best.pop() {
                return Some(item.into_queued());
            }
            let top = spill.take_best(
                FRONTIER_RAM,
                |item: &Queued| item.score,
                |item| serde_json::to_string(item).unwrap_or_default(),
            );
            for item in top {
                best.push(Item::from_queued(item));
            }
            best.pop().map(Item::into_queued)
        }
    }
}

fn follow_links(
    result: &CrawlResult,
    deep: &crawl4rs_core::DeepCrawlConfig,
    _matcher: &Option<AhoCorasick>,
) -> Vec<Link> {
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
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    let host = url.host_str().unwrap_or("");
    if !deep.allow_domains.is_empty() && !deep.allow_domains.iter().any(|d| host.ends_with(d)) {
        return false;
    }
    if deep.block_domains.iter().any(|d| host.ends_with(d)) {
        return false;
    }
    if !deep.url_patterns.is_empty()
        && !deep
            .url_patterns
            .iter()
            .any(|pat| glob_match(pat, url.path()))
    {
        return false;
    }
    if matches!(deep.sitemap, crawl4rs_core::SitemapMode::Only) {
        return false;
    }
    crawl4rs_core::path_allowed(
        &link.href,
        &deep.include_paths,
        &deep.exclude_paths,
        deep.regex_on_full_url,
    )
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
    if !text.is_empty()
        && !matches!(
            text.to_ascii_lowercase().as_str(),
            "click here" | "here" | "read more"
        )
    {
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

struct Loaded {
    visited: Vec<String>,
    queue: Vec<Queued>,
    spill_pos: u64,
}

fn load_checkpoint(path: &str) -> Option<Loaded> {
    let text = fs::read_to_string(path).ok()?;
    if let Ok(saved) = serde_json::from_str::<Checkpoint>(&text) {
        return Some(Loaded {
            visited: saved.visited,
            queue: saved.queue,
            spill_pos: 0,
        });
    }
    let mut visited = Vec::new();
    let mut queue = Vec::new();
    let mut spill_pos = 0u64;
    for line in text.lines() {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        match value.get("op").and_then(|op| op.as_str()) {
            Some("visit") => {
                if let Some(url) = value.get("url").and_then(|url| url.as_str()) {
                    visited.push(url.to_string());
                }
            }
            Some("queue") => {
                if let Some(items) = value.get("items") {
                    if let Ok(parsed) = serde_json::from_value::<Vec<Queued>>(items.clone()) {
                        queue = parsed;
                    }
                }
                spill_pos = value.get("spill_pos").and_then(|n| n.as_u64()).unwrap_or(0);
            }
            _ => {}
        }
    }
    if visited.is_empty() && queue.is_empty() {
        None
    } else {
        Some(Loaded {
            visited,
            queue,
            spill_pos,
        })
    }
}

fn write_checkpoint(
    deep: &crawl4rs_core::DeepCrawlConfig,
    fresh: &[String],
    inflight: &[Queued],
    bfs: &VecDeque<Queued>,
    dfs: &Vec<Queued>,
    best: &std::collections::BinaryHeap<Item>,
    spill: &crate::spill::Spill,
) {
    let Some(path) = &deep.checkpoint_path else {
        return;
    };
    let mut queue = Vec::with_capacity(inflight.len() + bfs.len() + dfs.len() + best.len());
    queue.extend(inflight.iter().cloned());
    queue.extend(bfs.iter().cloned());
    queue.extend(dfs.iter().cloned());
    for item in best.iter() {
        queue.push(Queued {
            url: item.url.clone(),
            depth: item.depth,
            score: f64::from_bits(item.score_bits ^ (1u64 << 63)),
        });
    }
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return;
    };
    for url in fresh {
        let _ = writeln!(file, "{}", serde_json::json!({"op": "visit", "url": url}));
    }
    let _ = writeln!(
        file,
        "{}",
        serde_json::json!({
            "op": "queue",
            "items": queue,
            "spill_pos": spill.read_pos(),
        })
    );
    let _ = file.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use crawl4rs_core::{
        AllowAllRobots, BrowserConfig, CacheMode, CrawlError, CrawlerRunConfig, FetchMode,
        FetchRequest, FetchedPage, Fetcher, HostPace, Link, LinkSet, MarkdownBody, MediaSet,
        NoLimit, NoMemoryGate, NullCache, PageProcessor, Pipeline, ProcessedPage,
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
                markdown: MarkdownBody {
                    raw: String::new(),
                    fit: String::new(),
                    ..MarkdownBody::default()
                },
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
            site_policies: Arc::new(Vec::new()),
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
            local_browser: true,
            host_pace: HostPace::new(),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = true;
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
                markdown: MarkdownBody {
                    raw: String::new(),
                    fit: String::new(),
                    ..MarkdownBody::default()
                },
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
            site_policies: Arc::new(Vec::new()),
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
            local_browser: true,
            host_pace: HostPace::new(),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = true;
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
                markdown: MarkdownBody {
                    raw: String::new(),
                    fit: String::new(),
                    ..MarkdownBody::default()
                },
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
            let now = self
                .current
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            self.peak
                .fetch_max(now, std::sync::atomic::Ordering::SeqCst);
            if !req.url.contains("/start") {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            }
            self.current
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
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
    async fn bfs_serializes_same_origin() {
        let current = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch = Arc::new(OverlapFetch {
            current: current.clone(),
            peak: peak.clone(),
        });
        let pipeline = Pipeline {
            site_policies: Arc::new(Vec::new()),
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
            local_browser: true,
            host_pace: HostPace::new(),
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.fetch_mode = FetchMode::Http;
        cfg.cache_mode = CacheMode::Bypass;
        cfg.check_robots_txt = true;
        cfg.deep = Some(crawl4rs_core::DeepCrawlConfig {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: 5,
            ..crawl4rs_core::DeepCrawlConfig::default()
        });
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg, None).await;
        assert_eq!(pages.len(), 3);
        assert!(pages[0].url.contains("/start"));
        assert_eq!(peak.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
