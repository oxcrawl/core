use aho_corasick::AhoCorasick;
use crawl4rs_core::{CrawlResult, CrawlerRunConfig, DeepStrategy, Link, Pipeline};
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use tokio::sync::mpsc::Sender;
use url::Url;

const FRONTIER_CAPACITY: usize = 4096;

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

/// Bounded local traversal. Distributed jobs use the regional TiKV frontier.
pub async fn deep_crawl(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let Some(cancellation) = tx.clone() else {
        return deep_crawl_inner(pipeline, start, cfg, None).await;
    };
    tokio::select! {
        biased;
        _ = cancellation.closed() => Vec::new(),
        results = deep_crawl_inner(pipeline, start, cfg, tx) => results,
    }
}

async fn deep_crawl_inner(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    if let Err(error) = cfg.validate() {
        return deliver_failure(start, error, tx).await;
    }
    let deep = cfg.deep.clone().unwrap_or_default();
    if deep.checkpoint_path.is_some() || deep.resume {
        return deliver_failure(
            start,
            "local checkpoint/resume is unavailable; use the regional task API".into(),
            tx,
        )
        .await;
    }
    let matcher = if deep.keywords.is_empty() {
        None
    } else {
        AhoCorasick::new(deep.keywords.iter().map(|word| word.to_ascii_lowercase())).ok()
    };
    let mut queue = VecDeque::new();
    let mut seen = HashSet::new();
    let mut redirect_targets = HashSet::new();
    let root = seed_url(pipeline, start);
    seen.insert(discovery_key(&root, &deep));
    queue.push_back(Queued {
        url: root,
        depth: 0,
        score: 1.0,
    });
    let mut results = Vec::new();
    let mut completed = 0usize;
    let mut one = cfg.clone();
    one.deep = None;
    one.adaptive = None;
    while !queue.is_empty() && completed < deep.max_pages {
        let item = match deep.strategy {
            DeepStrategy::Bfs => queue.pop_front().unwrap(),
            DeepStrategy::Dfs => queue.pop_back().unwrap(),
            DeepStrategy::BestFirst => {
                let index = queue
                    .iter()
                    .enumerate()
                    .max_by(|(_, a), (_, b)| a.score.total_cmp(&b.score))
                    .map(|(index, _)| index)
                    .unwrap();
                queue.remove(index).unwrap()
            }
        };
        if !redirect_targets.is_empty()
            && redirect_targets.contains(&discovery_key(&item.url, &deep))
        {
            continue;
        }
        let mut result = pipeline.arun(&item.url, &one).await;
        result.depth = item.depth;
        result.score = item.score;
        completed += 1;
        if result.success && result.final_url != item.url {
            // A destination already fetched through this redirect may also be queued directly.
            let key = discovery_key(&result.final_url, &deep);
            redirect_targets.insert(key);
        }
        if result.success
            && item.depth < deep.max_depth
            && deep.sitemap != crawl4rs_core::SitemapMode::Only
            && seen.len() < FRONTIER_CAPACITY
        {
            for link in result.links.internal.iter().chain(&result.links.external) {
                if !in_scope(start, link, &deep) {
                    continue;
                }
                let score = score_link(link, &matcher);
                if score < deep.score_threshold {
                    continue;
                }
                let key = discovery_key(&link.href, &deep);
                if redirect_targets.contains(&key) || !seen.insert(key) {
                    continue;
                }
                queue.push_back(Queued {
                    url: strip_fragment(&link.href),
                    depth: item.depth + 1,
                    score,
                });
                if seen.len() == FRONTIER_CAPACITY {
                    tracing::info!(
                        "local crawl reached the frontier capacity during link discovery"
                    );
                    break;
                }
            }
        }
        if let Some(sender) = &tx {
            if sender.send(result).await.is_err() {
                break;
            }
        } else {
            results.push(result);
        }
        if item.depth == 0
            && completed < deep.max_pages
            && seen.len() < FRONTIER_CAPACITY
            && deep.seed_sitemap
            && deep.max_depth > 0
            && deep.sitemap != crawl4rs_core::SitemapMode::Skip
            && let Ok(origin) = Url::parse(start)
            && let Ok(urls) =
                crate::seed_sitemaps(pipeline, &origin.origin().ascii_serialization(), &cfg).await
        {
            for url in urls {
                let link = Link {
                    href: url,
                    ..Default::default()
                };
                if !in_scope(start, &link, &deep) {
                    continue;
                }
                let key = discovery_key(&link.href, &deep);
                if redirect_targets.contains(&key) || !seen.insert(key) {
                    continue;
                }
                let item = Queued {
                    url: strip_fragment(&link.href),
                    depth: 1,
                    score: 0.5,
                };
                if matches!(deep.strategy, DeepStrategy::Dfs) {
                    queue.push_front(item);
                } else {
                    queue.push_back(item);
                }
                if seen.len() == FRONTIER_CAPACITY {
                    tracing::info!(
                        "local crawl reached the frontier capacity during sitemap discovery"
                    );
                    break;
                }
            }
        }
        if deep.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(deep.delay_ms)).await;
        }
    }
    results
}

async fn deliver_failure(
    start: &str,
    error: String,
    tx: Option<Sender<CrawlResult>>,
) -> Vec<CrawlResult> {
    let result = CrawlResult::failure(start, error);
    if let Some(sender) = tx {
        let _ = sender.send(result).await;
        Vec::new()
    } else {
        vec![result]
    }
}

fn discovery_key(url: &str, deep: &crawl4rs_core::DeepCrawlConfig) -> String {
    crawl4rs_core::discovery_url_key(url, deep.deduplicate_similar, deep.ignore_query)
}

fn domain_matches(host: &str, domain: &str) -> bool {
    host.eq_ignore_ascii_case(domain)
        || host
            .to_ascii_lowercase()
            .ends_with(&format!(".{}", domain.to_ascii_lowercase()))
}

fn in_scope(start: &str, link: &Link, deep: &crawl4rs_core::DeepCrawlConfig) -> bool {
    if link.href.len() > 8192 || is_cdn_cgi(&link.href) {
        return false;
    }
    let (Ok(root), Ok(url)) = (Url::parse(start), Url::parse(&link.href)) else {
        return false;
    };
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    let host = url.host_str().unwrap_or("");
    let root_host = root.host_str().unwrap_or("");
    if !deep.include_external
        && host != root_host
        && !(deep.allow_subdomains
            && crawl4rs_core::registrable_host(host) == crawl4rs_core::registrable_host(root_host))
    {
        return false;
    }
    if !deep.allow_domains.is_empty()
        && !deep
            .allow_domains
            .iter()
            .any(|domain| domain_matches(host, domain))
    {
        return false;
    }
    if deep
        .block_domains
        .iter()
        .any(|domain| domain_matches(host, domain))
    {
        return false;
    }
    if !deep.url_patterns.is_empty()
        && !deep
            .url_patterns
            .iter()
            .any(|pattern| glob_match(pattern, url.path()))
    {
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

pub(crate) fn is_cdn_cgi(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    let path = parsed.path();
    path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/")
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
        let mut pipeline = Pipeline {
            approved_sources: None,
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
        let pages = deep_crawl(&pipeline, "https://example.com/start", cfg.clone(), None).await;
        let urls: Vec<_> = pages.iter().map(|p| p.url.clone()).collect();
        assert_eq!(urls.len(), 2);
        assert!(urls[0].contains("/start"));
        assert!(urls[1].contains("/next"));
        assert_eq!(pages[1].depth, 1);
        let approved = "https://example.com/start";
        pipeline.approved_sources = Some(Arc::new(
            crawl4rs_core::ApprovedSources::new([(approved.into(), "review-1".into())].into())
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
    async fn bfs_skips_fragment_and_cdn_cgi() {
        let fetch = Arc::new(MapFetch);
        let pipeline = Pipeline {
            approved_sources: None,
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
