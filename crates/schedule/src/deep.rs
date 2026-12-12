use aho_corasick::AhoCorasick;
use oxcrawl_async::sync::mpsc::Sender;
use oxcrawl_core::{
    CrawlResult, CrawlerRunConfig, DeepCrawlConfig, DeepStrategy, FailureCode, Link, PathFilter,
    Pipeline,
};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use url::Url;

const FRONTIER_CAPACITY: usize = 4096;
pub(crate) const MAX_DISCOVERY_URL_BYTES: usize = 8192;

/// Legacy serialized shape; durable production recovery lives in the regional frontier.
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

enum Frontier {
    Bfs(VecDeque<Queued>),
    Dfs(VecDeque<Queued>),
    BestFirst {
        pending: BinaryHeap<Ranked>,
        next_sequence: usize,
    },
}

struct Ranked {
    item: Queued,
    sequence: usize,
}

enum DiscoverySource {
    Page,
    Sitemap,
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        // Equal scores retain the existing preference for the newest entry.
        self.item
            .score
            .total_cmp(&other.item.score)
            .then_with(|| self.sequence.cmp(&other.sequence))
    }
}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Ranked {}

impl Frontier {
    fn new(strategy: DeepStrategy) -> Self {
        match strategy {
            DeepStrategy::Bfs => Self::Bfs(VecDeque::new()),
            DeepStrategy::Dfs => Self::Dfs(VecDeque::new()),
            DeepStrategy::BestFirst => Self::BestFirst {
                pending: BinaryHeap::new(),
                next_sequence: 0,
            },
        }
    }

    fn push(&mut self, item: Queued, source: DiscoverySource) {
        match self {
            // A depth-first crawl visits links before sitemap entries.
            Self::Dfs(pending) if matches!(source, DiscoverySource::Sitemap) => {
                pending.push_front(item);
            }
            Self::Bfs(pending) | Self::Dfs(pending) => pending.push_back(item),
            Self::BestFirst {
                pending,
                next_sequence,
            } => {
                pending.push(Ranked {
                    item,
                    sequence: *next_sequence,
                });
                *next_sequence += 1;
            }
        }
    }

    fn pop(&mut self) -> Option<Queued> {
        match self {
            Self::Bfs(pending) => pending.pop_front(),
            Self::Dfs(pending) => pending.pop_back(),
            Self::BestFirst { pending, .. } => pending.pop().map(|entry| entry.item),
        }
    }
}

/// Bounded local traversal. Distributed jobs use the regional TiKV frontier.
/// The configured delay applies between page fetches. A full result channel
/// pauses fetching and sitemap discovery. Closing it cancels the traversal.
pub async fn deep_crawl(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let Some(cancellation) = tx.clone() else {
        return deep_crawl_inner(pipeline, start, cfg, None).await;
    };
    oxcrawl_async::select! {
        biased;
        _ = cancellation.closed() => Vec::new(),
        results = deep_crawl_inner(pipeline, start, cfg, tx) => results,
    }
}

async fn deep_crawl_inner(
    pipeline: &Pipeline,
    start: &str,
    mut cfg: CrawlerRunConfig,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    if let Err(error) = cfg.validate() {
        return deliver_failure(start, error, tx).await;
    }
    let deep = cfg.deep.take().unwrap_or_default();
    cfg.adaptive = None;
    if deep.checkpoint_path.is_some() || deep.resume {
        return deliver_failure(
            start,
            "local checkpoint/resume is unavailable; use the regional task API".into(),
            tx,
        )
        .await;
    }
    let deep = Arc::new(deep);
    let root = Url::parse(start).ok();
    let seed = seed_url(pipeline, start);
    let options = Arc::clone(&deep);
    let mut discovery = oxcrawl_core::run_cpu(move || Discovery::new(root, seed, options)).await;
    let mut results = Vec::new();
    let mut completed = 0usize;
    let mut output = None;
    while completed < deep.max_pages {
        let Some(item) = discovery.frontier.pop() else {
            break;
        };
        if !discovery.redirect_targets.is_empty()
            && discovery
                .redirect_targets
                .contains(&discovery_key(&item.url, &deep))
        {
            continue;
        }
        if let Some(sender) = &tx
            && output.is_none()
        {
            let Ok(slot) = sender.reserve().await else {
                break;
            };
            output = Some(slot);
        }
        if completed > 0 && deep.delay_ms > 0 {
            oxcrawl_async::sleep(Duration::from_millis(deep.delay_ms)).await;
        }
        let mut result = pipeline.arun(&item.url, &cfg).await;
        result.depth = item.depth;
        result.score = item.score;
        completed += 1;
        if result.success && result.final_url != item.url {
            // A destination already fetched through this redirect may also be queued directly.
            let key = discovery_key(&result.final_url, &deep);
            discovery.redirect_targets.insert(key);
        }
        if completed < deep.max_pages
            && result.success
            && item.depth < deep.max_depth
            && deep.sitemap != oxcrawl_core::SitemapMode::Only
            && discovery.has_capacity()
            && !(result.links.internal.is_empty() && result.links.external.is_empty())
        {
            (discovery, result) = oxcrawl_core::run_cpu(move || {
                discovery.add_links(&result, item.depth + 1);
                (discovery, result)
            })
            .await;
            if !discovery.has_capacity() {
                tracing::info!("local crawl reached the frontier capacity during link discovery");
            }
        }
        if let Some(slot) = output.take() {
            slot.send(result);
        } else {
            results.push(result);
        }
        if item.depth == 0
            && completed < deep.max_pages
            && discovery.has_capacity()
            && deep.seed_sitemap
            && deep.max_depth > 0
            && deep.sitemap != oxcrawl_core::SitemapMode::Skip
            && let Some(root) = &discovery.root
        {
            // The seed is already queued. Reserve the next page's slot before
            // probing sitemaps so discovery also respects downstream backpressure.
            if let Some(sender) = &tx {
                let Ok(slot) = sender.reserve().await else {
                    break;
                };
                output = Some(slot);
            }
            if let Ok(urls) =
                crate::seed_sitemaps(pipeline, &root.origin().ascii_serialization(), &cfg).await
                && !urls.is_empty()
            {
                discovery = oxcrawl_core::run_cpu(move || {
                    discovery.add_sitemap(urls);
                    discovery
                })
                .await;
                if !discovery.has_capacity() {
                    tracing::info!(
                        "local crawl reached the frontier capacity during sitemap discovery"
                    );
                }
            }
        }
    }
    results
}

async fn deliver_failure(
    start: &str,
    error: String,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let result = CrawlResult::failure_with_code(start, FailureCode::InvalidOptions, error);
    if let Some(sender) = tx {
        let _ = sender.send(result).await;
        Vec::new()
    } else {
        vec![result]
    }
}

struct Discovery {
    root: Option<Url>,
    config: Arc<DeepCrawlConfig>,
    paths: PathFilter,
    keywords: Option<AhoCorasick>,
    frontier: Frontier,
    seen: HashSet<String>,
    redirect_targets: HashSet<String>,
}

impl Discovery {
    fn new(root: Option<Url>, seed: String, config: Arc<DeepCrawlConfig>) -> Self {
        let paths = PathFilter::new(
            &config.include_paths,
            &config.exclude_paths,
            config.regex_on_full_url,
        );
        let keywords = if config.keywords.is_empty() {
            None
        } else {
            AhoCorasick::builder()
                .ascii_case_insensitive(true)
                .build(config.keywords.iter().map(String::as_str))
                .ok()
        };
        let mut frontier = Frontier::new(config.strategy);
        let seen = HashSet::from([discovery_key(&seed, &config)]);
        frontier.push(
            Queued {
                url: seed,
                depth: 0,
                score: 1.0,
            },
            DiscoverySource::Page,
        );
        Self {
            root,
            config,
            paths,
            keywords,
            frontier,
            seen,
            redirect_targets: HashSet::new(),
        }
    }

    fn has_capacity(&self) -> bool {
        self.seen.len() < FRONTIER_CAPACITY
    }

    fn add_links(&mut self, result: &CrawlResult, depth: u32) {
        for link in result.links.internal.iter().chain(&result.links.external) {
            let Some(url) = self.in_scope(&link.href) else {
                continue;
            };
            let score = score_link(link, url.path(), self.keywords.as_ref());
            if score < self.config.score_threshold {
                continue;
            }
            self.enqueue(url, depth, score, DiscoverySource::Page);
            if !self.has_capacity() {
                break;
            }
        }
    }

    fn add_sitemap(&mut self, urls: Vec<String>) {
        for raw in urls {
            let Some(url) = self.in_scope(&raw) else {
                continue;
            };
            self.enqueue(url, 1, 0.5, DiscoverySource::Sitemap);
            if !self.has_capacity() {
                break;
            }
        }
    }

    fn enqueue(&mut self, mut url: Url, depth: u32, score: f64, source: DiscoverySource) {
        url.set_fragment(None);
        let url: String = url.into();
        let key = if self.config.deduplicate_similar || self.config.ignore_query {
            discovery_key(&url, &self.config)
        } else {
            url.clone()
        };
        if !self.redirect_targets.contains(&key) && self.seen.insert(key) {
            self.frontier.push(Queued { url, depth, score }, source);
        }
    }

    fn in_scope(&self, raw: &str) -> Option<Url> {
        if raw.len() > MAX_DISCOVERY_URL_BYTES {
            return None;
        }
        let root = self.root.as_ref()?;
        let url = Url::parse(raw).ok()?;
        if !matches!(url.scheme(), "http" | "https") || is_cdn_cgi_path(url.path()) {
            return None;
        }

        let deep = &self.config;
        let host = url.host_str().unwrap_or("");
        let root_host = root.host_str().unwrap_or("");
        if !deep.include_external
            && host != root_host
            && !(deep.allow_subdomains
                && oxcrawl_core::registrable_host(host)
                    == oxcrawl_core::registrable_host(root_host))
        {
            return None;
        }
        if !deep.allow_domains.is_empty()
            && !deep
                .allow_domains
                .iter()
                .any(|domain| domain_matches(host, domain))
        {
            return None;
        }
        if deep
            .block_domains
            .iter()
            .any(|domain| domain_matches(host, domain))
        {
            return None;
        }
        if !deep.url_patterns.is_empty()
            && !deep
                .url_patterns
                .iter()
                .any(|pattern| oxcrawl_core::glob_url(pattern, url.path()))
        {
            return None;
        }
        self.paths.allows(&url, raw).then_some(url)
    }
}

fn discovery_key(url: &str, deep: &DeepCrawlConfig) -> String {
    oxcrawl_core::discovery_url_key(url, deep.deduplicate_similar, deep.ignore_query)
}

fn domain_matches(host: &str, domain: &str) -> bool {
    if host.eq_ignore_ascii_case(domain) {
        return true;
    }
    let Some(suffix) = host.get(host.len().saturating_sub(domain.len().saturating_add(1))..) else {
        return false;
    };
    suffix.as_bytes().first() == Some(&b'.') && suffix[1..].eq_ignore_ascii_case(domain)
}

fn score_link(link: &Link, path: &str, matcher: Option<&AhoCorasick>) -> f64 {
    let intrinsic = intrinsic_score(&link.text, path);
    let Some(matcher) = matcher else {
        return intrinsic;
    };
    let mut hay = String::with_capacity(link.href.len() + link.text.len() + 1);
    hay.push_str(&link.href);
    hay.push(' ');
    hay.push_str(&link.text);
    let hits = matcher.find_iter(&hay).count() as f64;
    let contextual = (hits / matcher.patterns_len().max(1) as f64).min(1.0);
    intrinsic * 0.3 + contextual * 0.7
}

fn intrinsic_score(text: &str, path: &str) -> f64 {
    let mut score: f64 = 0.2;
    let text = text.trim();
    if !text.is_empty()
        && !text.eq_ignore_ascii_case("click here")
        && !text.eq_ignore_ascii_case("here")
        && !text.eq_ignore_ascii_case("read more")
    {
        score += 0.3;
    }
    let segments = path.split('/').filter(|part| !part.is_empty()).count();
    if segments > 0 && segments <= 4 && !path.contains('?') {
        score += 0.3;
    }
    if path.chars().any(|ch| ch.is_ascii_alphabetic()) {
        score += 0.2;
    }
    score.min(1.0)
}

pub(crate) fn seed_url(pipeline: &Pipeline, url: &str) -> String {
    if pipeline.approved_sources.is_some() {
        return url.to_owned();
    }
    strip_fragment(url)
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

pub(crate) fn is_cdn_cgi_path(path: &str) -> bool {
    path.eq_ignore_ascii_case("/cdn-cgi")
        || (path.len() >= 9 && path.as_bytes()[..9].eq_ignore_ascii_case(b"/cdn-cgi/"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use oxcrawl_core::{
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
                body: b"<html><body><p>Valid scheduler fixture content.</p></body></html>".to_vec(),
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
    impl oxcrawl_core::Extractor for NoExtract {
        async fn extract(
            &self,
            _page: &ProcessedPage,
            _html: &str,
            _cfg: &CrawlerRunConfig,
        ) -> Result<Option<serde_json::Value>, CrawlError> {
            Ok(None)
        }
    }

    fn map_pipeline(process: impl PageProcessor + 'static) -> Pipeline {
        let fetch = Arc::new(MapFetch);
        Pipeline {
            approved_sources: None,
            site_policies: Arc::new(Vec::new()),
            http: fetch.clone(),
            browser: fetch,
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(process),
            extract: Arc::new(NoExtract),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: "test".into(),
            hooks: Arc::new(oxcrawl_core::NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: true,
            host_pace: HostPace::new(),
            unpaced: false,
        }
    }

    #[test]
    fn frontier_preserves_strategy_and_sitemap_order() {
        for (strategy, expected) in [
            (
                DeepStrategy::Bfs,
                ["low", "high", "equal", "map-a", "map-b"],
            ),
            (
                DeepStrategy::Dfs,
                ["equal", "high", "low", "map-a", "map-b"],
            ),
            (
                DeepStrategy::BestFirst,
                ["equal", "high", "map-b", "map-a", "low"],
            ),
        ] {
            let mut frontier = Frontier::new(strategy);
            for (url, score, source) in [
                ("low", 0.2, DiscoverySource::Page),
                ("high", 0.9, DiscoverySource::Page),
                ("equal", 0.9, DiscoverySource::Page),
                ("map-a", 0.5, DiscoverySource::Sitemap),
                ("map-b", 0.5, DiscoverySource::Sitemap),
            ] {
                frontier.push(
                    Queued {
                        url: url.into(),
                        depth: 1,
                        score,
                    },
                    source,
                );
            }
            for url in expected {
                assert_eq!(frontier.pop().unwrap().url, url, "{strategy:?}");
            }
            assert!(frontier.pop().is_none());
        }
    }

    #[tokio::test]
    async fn crawl_ends_without_waiting_after_the_last_fetch() {
        for (url, max_pages) in [
            ("https://example.com/start", 1),
            ("https://example.com/empty", 2),
        ] {
            let pipeline = map_pipeline(LinkProc);
            let config = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                deep: Some(oxcrawl_core::DeepCrawlConfig {
                    max_pages,
                    seed_sitemap: false,
                    delay_ms: 60_000,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let pages = tokio::time::timeout(
                Duration::from_secs(5),
                deep_crawl(&pipeline, url, config, None),
            )
            .await
            .expect("the delay applies only before another fetch");
            assert_eq!(pages.len(), 1);
            assert!(pages[0].success);
        }
    }

    #[tokio::test]
    async fn bfs_follows_one_internal_link() {
        let mut pipeline = map_pipeline(LinkProc);
        let mut cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            deep: Some(oxcrawl_core::DeepCrawlConfig {
                strategy: DeepStrategy::Bfs,
                max_depth: 1,
                max_pages: 5,
                ..oxcrawl_core::DeepCrawlConfig::default()
            }),
            ..Default::default()
        };
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg.clone(), None).await;
        let urls: Vec<_> = pages.iter().map(|p| p.url.clone()).collect();
        assert_eq!(urls.len(), 2);
        assert!(urls[0].contains("/start"));
        assert!(urls[1].contains("/next"));
        assert_eq!(pages[1].depth, 1);
        let approved = "https://example.com/start";
        pipeline.approved_sources = Some(Arc::new(
            oxcrawl_core::ApprovedSources::new([(approved.into(), "review-1".into())].into())
                .unwrap(),
        ));
        cfg.public_only = true;
        let with_fragment = format!("{approved}#unapproved");
        let deep = deep_crawl(&pipeline, &with_fragment, cfg.clone(), None).await;
        let adaptive = crate::adaptive_crawl(&pipeline, &with_fragment, cfg).await;
        for pages in [deep, adaptive] {
            assert_eq!(pages.len(), 1);
            assert!(pages[0].error_message.contains("no operator approval"));
        }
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
    async fn local_path_and_full_url_filters_match_before_fragment_removal() {
        let pipeline = map_pipeline(NoiseProc);
        let config = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            deep: Some(DeepCrawlConfig {
                include_paths: vec![r"/post#top$".into()],
                url_patterns: vec!["/po*st".into()],
                regex_on_full_url: true,
                seed_sitemap: false,
                ..Default::default()
            }),
            ..Default::default()
        };
        let pages = deep_crawl(&pipeline, "https://example.com/start", config, None).await;
        assert_eq!(
            pages
                .iter()
                .map(|page| page.url.as_str())
                .collect::<Vec<_>>(),
            ["https://example.com/start", "https://example.com/post"]
        );
    }

    #[tokio::test]
    async fn bfs_skips_fragment_and_cdn_cgi() {
        let pipeline = map_pipeline(NoiseProc);
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            deep: Some(oxcrawl_core::DeepCrawlConfig {
                strategy: DeepStrategy::Bfs,
                max_depth: 1,
                max_pages: 8,
                ..oxcrawl_core::DeepCrawlConfig::default()
            }),
            ..Default::default()
        };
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
                body: b"<html><body><p>Valid scheduler fixture content.</p></body></html>".to_vec(),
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
            approved_sources: None,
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
            hooks: Arc::new(oxcrawl_core::NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: true,
            host_pace: HostPace::new(),
            unpaced: false,
        };
        let cfg = CrawlerRunConfig {
            fetch_mode: FetchMode::Http,
            cache_mode: CacheMode::Bypass,
            check_robots_txt: true,
            deep: Some(oxcrawl_core::DeepCrawlConfig {
                strategy: DeepStrategy::Bfs,
                max_depth: 1,
                max_pages: 5,
                ..oxcrawl_core::DeepCrawlConfig::default()
            }),
            ..Default::default()
        };
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg, None).await;
        assert_eq!(pages.len(), 3);
        assert!(pages[0].url.contains("/start"));
        assert_eq!(peak.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn link_checks_match_the_copying_scans() {
        let hosts = [
            ("WWW.Example.COM", "example.com", true),
            ("cdn.example.com", "example.com", true),
            ("example.com.evil", "example.com", false),
            ("example.com", "example.com", true),
            ("bücher.example", "example", true),
            ("short", "example.com", false),
            ("example.com.", "", true),
            ("example.com", "", false),
        ];
        for (host, domain, expected) in hosts {
            assert_eq!(
                domain_matches(host, domain),
                domain_matches_copy(host, domain),
                "{host} {domain}"
            );
            assert_eq!(domain_matches(host, domain), expected, "{host} {domain}");
        }
        let paths = [
            "/cdn-cgi",
            "/CDN-CGI/trace",
            "/cdn-cgi",
            "/blog",
            "/cdn-cgix",
        ];
        for path in paths {
            assert_eq!(is_cdn_cgi_path(path), cdn_path_copy(path), "{path}");
        }
        let link = Link {
            href: "https://Example.com/Docs".into(),
            text: "Read More".into(),
            ..Link::default()
        };
        let patterns = AhoCorasick::builder()
            .ascii_case_insensitive(true)
            .build(["docs", "machine learning"])
            .unwrap();
        let folded = AhoCorasick::new(["docs", "machine learning"]).unwrap();
        assert_eq!(
            score_link(&link, "/docs", Some(&patterns)),
            score_link_copy(&link, "/docs", &folded)
        );
        let spanning = Link {
            href: "machine".into(),
            text: "learning".into(),
            ..Link::default()
        };
        assert_eq!(
            score_link(&spanning, "/", Some(&patterns)),
            score_link_copy(&spanning, "/", &folded)
        );
        assert!(intrinsic_score("CLICK HERE", "/docs") < intrinsic_score("Docs", "/docs"));

        if std::env::var_os("OXCRAWL_SCAN_BENCH").is_some() {
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for (host, domain, _) in hosts {
                    for _ in 0..20_000 {
                        std::hint::black_box(domain_matches_copy(host, domain));
                    }
                }
            }
            let copied = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for (host, domain, _) in hosts {
                    for _ in 0..20_000 {
                        std::hint::black_box(domain_matches(host, domain));
                    }
                }
            }
            eprintln!("domain copy {copied:?} scan {:?}", started.elapsed());
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for path in paths {
                    for _ in 0..20_000 {
                        std::hint::black_box(cdn_path_copy(path));
                    }
                }
            }
            let copied = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for path in paths {
                    for _ in 0..20_000 {
                        std::hint::black_box(is_cdn_cgi_path(path));
                    }
                }
            }
            eprintln!("cdn copy {copied:?} scan {:?}", started.elapsed());
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for _ in 0..20_000 {
                    std::hint::black_box(score_link_copy(&link, "/docs", &folded));
                }
            }
            let copy_score = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for _ in 0..20_000 {
                    std::hint::black_box(score_link(&link, "/docs", Some(&patterns)));
                }
            }
            eprintln!("score copy {copy_score:?} scan {:?}", started.elapsed());
        }
    }

    fn domain_matches_copy(host: &str, domain: &str) -> bool {
        host.eq_ignore_ascii_case(domain)
            || host
                .to_ascii_lowercase()
                .ends_with(&format!(".{}", domain.to_ascii_lowercase()))
    }

    fn cdn_path_copy(path: &str) -> bool {
        path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/")
    }

    fn score_link_copy(link: &Link, path: &str, matcher: &AhoCorasick) -> f64 {
        let intrinsic = {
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
            let segments = path.split('/').filter(|part| !part.is_empty()).count();
            if segments > 0 && segments <= 4 && !path.contains('?') {
                score += 0.3;
            }
            if path.chars().any(|ch| ch.is_ascii_alphabetic()) {
                score += 0.2;
            }
            score.min(1.0)
        };
        let hay = format!("{} {}", link.href, link.text).to_ascii_lowercase();
        let hits = matcher.find_iter(&hay).count() as f64;
        let contextual = (hits / matcher.patterns_len().max(1) as f64).min(1.0);
        intrinsic * 0.3 + contextual * 0.7
    }
}
