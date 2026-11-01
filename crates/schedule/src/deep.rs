use aho_corasick::AhoCorasick;
use crawl4rs_core::{CrawlerRunConfig, DeepStrategy, Link, Pipeline};
use crawl4rs_core::CrawlResult;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::fs;
use tokio::sync::mpsc::UnboundedSender;
use url::Url;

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
        push_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, normalize(start), 0, 1.0);
    }
    while results.len() < deep.max_pages {
        let Some(item) = pop_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best) else {
            break;
        };
        if item.depth > deep.max_depth || !visited.insert(item.url.clone()) {
            continue;
        }
        if item.score < deep.score_threshold {
            continue;
        }
        let mut one = cfg.clone();
        one.deep = None;
        one.adaptive = None;
        let mut result = pipeline.arun(&item.url, &one).await;
        result.depth = item.depth;
        result.score = item.score;
        if let Some(tx) = &tx {
            let _ = tx.send(result.clone());
        }
        if item.depth < deep.max_depth {
            let links = follow_links(&result, &deep, &matcher);
            for link in links {
                let score = score_link(&link, &matcher);
                if score < deep.score_threshold {
                    continue;
                }
                push_strategy(&deep.strategy, &mut bfs, &mut dfs, &mut best, link.href, item.depth + 1, score);
            }
        }
        results.push(result);
        save_checkpoint(&deep, &visited, &bfs, &dfs, &best);
    }
    results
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
    let Some(matcher) = matcher else {
        return 1.0;
    };
    let hay = format!("{} {}", link.href, link.text).to_ascii_lowercase();
    matcher.find_iter(&hay).count() as f64
}

fn normalize(url: &str) -> String {
    match Url::parse(url) {
        Ok(mut url) => {
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => url.to_string(),
    }
}

fn save_checkpoint(deep: &crawl4rs_core::DeepCrawlConfig, visited: &HashSet<String>, bfs: &VecDeque<Queued>, dfs: &Vec<Queued>, best: &std::collections::BinaryHeap<Item>) {
    let Some(path) = &deep.checkpoint_path else {
        return;
    };
    let mut queue: Vec<Queued> = bfs.iter().cloned().chain(dfs.iter().cloned()).collect();
    for item in best.iter() {
        queue.push(Queued {
            url: item.url.clone(),
            depth: item.depth,
            score: f64::from_bits(item.score_bits ^ (1u64 << 63)),
        });
    }
    let saved = Checkpoint {
        visited: visited.iter().cloned().collect(),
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
                });
            }
            ProcessedPage {
                cleaned_html: String::new(),
                fit_html: String::new(),
                markdown: MarkdownBody { raw: String::new(), fit: String::new() },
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
}
