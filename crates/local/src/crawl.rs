//! Same-host site crawl on the local fetcher.
//!
//! The regional `deep_crawl` path can run with `check_robots_txt` turned off,
//! but it also signs, paces, and can open TiKV. This loop stays on the local
//! HTTP and browser fetchers, which do none of those.

use std::collections::{HashSet, VecDeque};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use url::Url;

use crate::browser::browser_available;
use crate::history::{PageTraceSummary, now_unix_ms};
use crate::polling::{self, PageDocument};
use crate::timing::{CrawlTimingSummary, ProgressTx, elapsed_ms, emit_stage, round_tenths};
use crate::{LOCAL_IN_FLIGHT, LocalFetchMode, LocalPage, PageQuery, require_http_url};

pub const DEFAULT_CRAWL_DEPTH: u32 = 2;
pub const MAX_CRAWL_DEPTH: u32 = 32;
pub const DEFAULT_CRAWL_PAGES: usize = 100;
pub const MAX_CRAWL_PAGES: usize = 500;
pub const DEFAULT_CRAWL_DEADLINE_MS: u64 = 120_000;
pub const MIN_CRAWL_DEADLINE_MS: u64 = 1_000;
pub const MAX_CRAWL_DEADLINE_MS: u64 = 600_000;
pub const CRAWL_MARKDOWN_BUDGET: usize = 4 * 1024 * 1024;

const THIN_MARKDOWN_CHARS: usize = 40;
const MAX_SITEMAP_CHILDREN: usize = 32;
const MAX_SITEMAP_LOCS: usize = 2_000;
const MAX_QUEUE: usize = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrawlFetchMode {
    Http,
    Browser,
    Auto,
}

#[derive(Clone)]
pub struct CrawlQuery {
    url: String,
    fetch_mode: CrawlFetchMode,
    page_timeout_ms: u64,
    user_agent: String,
    user_agent_explicit: bool,
    allow_private_ips: bool,
    wait_ms: Option<u64>,
    wait_for_selector: Option<String>,
    max_depth: u32,
    max_pages: usize,
    deadline: Duration,
    include_paths: Vec<String>,
    exclude_paths: Vec<String>,
    browser_available: bool,
    #[cfg(test)]
    script: Option<std::sync::Arc<ScriptSite>>,
}

/// One crawled page with its link depth and start offset relative to the crawl start.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CrawlPageEvent {
    pub page: LocalPage,
    pub depth: u32,
    pub started_offset_ms: f64,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct CrawlFinished {
    pub pending_urls: Vec<String>,
    pub stop_reason: String,
    pub seed_success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<CrawlTimingSummary>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct CrawlSiteResult {
    pub pages: Vec<LocalPage>,
    pub pending_urls: Vec<String>,
    pub stop_reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<CrawlTimingSummary>,
}

pub fn parse_crawl_fetch_mode(value: &str) -> Result<CrawlFetchMode, String> {
    match value {
        "auto" => Ok(CrawlFetchMode::Auto),
        "http" => Ok(CrawlFetchMode::Http),
        "browser" => Ok(CrawlFetchMode::Browser),
        _ => Err("fetch_mode must be auto, http, or browser".into()),
    }
}

pub fn crawl_limits(
    depth: Option<u32>,
    pages: Option<u64>,
    deadline_ms: Option<u64>,
) -> Result<(u32, usize, u64), String> {
    let depth = depth.unwrap_or(DEFAULT_CRAWL_DEPTH);
    if depth > MAX_CRAWL_DEPTH {
        return Err(format!("max_depth must be between 0 and {MAX_CRAWL_DEPTH}"));
    }
    let pages = pages.unwrap_or(DEFAULT_CRAWL_PAGES as u64);
    if pages == 0 || pages > MAX_CRAWL_PAGES as u64 {
        return Err(format!("max_pages must be between 1 and {MAX_CRAWL_PAGES}"));
    }
    let deadline = deadline_ms.unwrap_or(DEFAULT_CRAWL_DEADLINE_MS);
    if !(MIN_CRAWL_DEADLINE_MS..=MAX_CRAWL_DEADLINE_MS).contains(&deadline) {
        return Err(format!(
            "deadline_ms must be between {MIN_CRAWL_DEADLINE_MS} and {MAX_CRAWL_DEADLINE_MS}"
        ));
    }
    Ok((depth, pages as usize, deadline))
}

impl CrawlQuery {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        url: String,
        fetch_mode: CrawlFetchMode,
        page_timeout_ms: u64,
        user_agent: String,
        max_depth: u32,
        max_pages: usize,
        deadline_ms: u64,
        include_paths: Vec<String>,
        exclude_paths: Vec<String>,
    ) -> Result<Self, String> {
        require_http_url(&url)?;
        let (max_depth, max_pages, deadline_ms) =
            crawl_limits(Some(max_depth), Some(max_pages as u64), Some(deadline_ms))?;
        Ok(Self {
            url,
            fetch_mode,
            page_timeout_ms,
            user_agent,
            user_agent_explicit: false,
            allow_private_ips: false,
            wait_ms: None,
            wait_for_selector: None,
            max_depth,
            max_pages,
            deadline: Duration::from_millis(deadline_ms),
            include_paths: normalize_prefixes(include_paths)?,
            exclude_paths: normalize_prefixes(exclude_paths)?,
            browser_available: browser_available(),
            #[cfg(test)]
            script: None,
        })
    }

    pub fn with_policy(mut self, policy: &crate::LocalPolicy) -> Self {
        self.user_agent = policy.user_agent.clone();
        self.user_agent_explicit = policy.user_agent_explicit;
        self.allow_private_ips = policy.allow_private_ips;
        self
    }

    pub fn with_wait(mut self, wait_ms: Option<u64>, wait_for_selector: Option<String>) -> Self {
        self.wait_ms = wait_ms;
        self.wait_for_selector = wait_for_selector;
        self
    }

    pub(crate) fn user_agent_explicit(&self) -> bool {
        self.user_agent_explicit
    }

    pub(crate) fn allow_private_ips(&self) -> bool {
        self.allow_private_ips
    }

    pub(crate) fn wait_ms(&self) -> Option<u64> {
        self.wait_ms
    }

    pub(crate) fn wait_for_selector(&self) -> Option<&str> {
        self.wait_for_selector.as_deref()
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn mode_name(&self) -> &'static str {
        match self.fetch_mode {
            CrawlFetchMode::Http => "http",
            CrawlFetchMode::Browser => "browser",
            CrawlFetchMode::Auto => "auto",
        }
    }

    pub(crate) fn page_timeout_ms(&self) -> u64 {
        self.page_timeout_ms
    }

    pub(crate) fn user_agent(&self) -> &str {
        &self.user_agent
    }

    pub(crate) fn max_depth(&self) -> u32 {
        self.max_depth
    }

    pub(crate) fn max_pages(&self) -> usize {
        self.max_pages
    }

    pub(crate) fn deadline_ms(&self) -> u64 {
        self.deadline.as_millis() as u64
    }

    pub(crate) fn include_paths(&self) -> &[String] {
        &self.include_paths
    }

    pub(crate) fn exclude_paths(&self) -> &[String] {
        &self.exclude_paths
    }
}

pub fn trim_crawl_markdown(pages: &mut [LocalPage]) {
    let mut used = 0usize;
    for page in pages {
        let len = page.markdown.len();
        if used.saturating_add(len) > CRAWL_MARKDOWN_BUDGET {
            page.markdown.clear();
        } else {
            used += len;
        }
    }
}

pub async fn crawl_collect(
    engine: &crate::LocalEngine,
    query: CrawlQuery,
    mut on_page: impl FnMut(LocalPage),
) -> CrawlFinished {
    crawl_collect_with_events(engine, query, "cli", None, |event| on_page(event.page)).await
}

pub async fn crawl_collect_with_events(
    engine: &crate::LocalEngine,
    query: CrawlQuery,
    source: &str,
    progress: Option<ProgressTx>,
    mut on_page: impl FnMut(CrawlPageEvent),
) -> CrawlFinished {
    let url = query.url.clone();
    let mode = query.mode_name().to_owned();
    let started_at_unix_ms = now_unix_ms();
    let started = Instant::now();
    let _active = engine.stats().start_crawl();
    let (mut pages, done) = engine.jobs.begin_crawl(query, progress).await;
    let mut page_count = 0u64;
    let mut trace_pages = Vec::new();
    while let Some(event) = pages.recv().await {
        page_count += 1;
        engine.stats().record_crawl_page();
        trace_pages.push(PageTraceSummary {
            url: event.page.url.clone(),
            final_url: event.page.final_url.clone(),
            depth: event.depth,
            started_offset_ms: event.started_offset_ms,
            success: event.page.success,
            status_code: event.page.status_code,
            failure_code: event.page.failure_code.clone(),
            message: event.page.message.clone(),
            markdown_bytes: event.page.markdown.len(),
            timing: event.page.timing.clone(),
        });
        on_page(event);
    }
    let total_ms = elapsed_ms(started);
    let mut finished = done.await.unwrap_or(CrawlFinished {
        pending_urls: Vec::new(),
        stop_reason: "frontier_empty".into(),
        seed_success: false,
        timing: None,
    });
    let summary = finished.timing.clone().unwrap_or_else(|| {
        let succeeded = trace_pages.iter().filter(|page| page.success).count();
        CrawlTimingSummary {
            total_ms,
            sitemap_ms: 0.0,
            sitemap_urls_found: 0,
            pages_total: trace_pages.len(),
            pages_succeeded: succeeded,
            pages_failed: trace_pages.len().saturating_sub(succeeded),
            upgraded_to_browser: 0,
        }
    });
    finished.timing = Some(summary.clone());
    engine.stats().record_crawl_finish(&finished.stop_reason);
    engine.stats().history().record_crawl(
        source,
        &url,
        &mode,
        finished.seed_success,
        &finished.stop_reason,
        summary,
        trace_pages,
        started_at_unix_ms,
    );
    tracing::info!(
        url = %url,
        pages = page_count,
        seed_success = finished.seed_success,
        stop_reason = %finished.stop_reason,
        duration_ms = started.elapsed().as_millis() as u64,
        "crawl completed"
    );
    finished
}

const SITEMAP_CONCURRENCY: usize = 8;
const SITEMAP_TIMEOUT_CAP_MS: u64 = 5_000;

pub(crate) async fn execute_crawl(
    query: CrawlQuery,
    page_tx: tokio::sync::mpsc::Sender<CrawlPageEvent>,
    progress: Option<ProgressTx>,
) -> CrawlFinished {
    let crawl_started = Instant::now();
    let Some(frontier) = Frontier::new(&query) else {
        let _ = page_tx
            .send(CrawlPageEvent {
                page: LocalPage::failed(
                    &query.url,
                    "invalid_url",
                    "validation",
                    "url must be an http or https URL",
                ),
                depth: 0,
                started_offset_ms: 0.0,
            })
            .await;
        return CrawlFinished {
            pending_urls: Vec::new(),
            stop_reason: "frontier_empty".into(),
            seed_success: false,
            timing: Some(CrawlTimingSummary {
                total_ms: elapsed_ms(crawl_started),
                pages_total: 1,
                pages_failed: 1,
                ..CrawlTimingSummary::default()
            }),
        };
    };
    let mut frontier = frontier;
    let deadline = Instant::now() + query.deadline;
    let ctx = FetchCtx::from_query(&query, progress.clone());
    let in_flight_limit = match query.fetch_mode {
        CrawlFetchMode::Browser => crate::browser::MAX_BROWSER_CONCURRENCY,
        CrawlFetchMode::Http | CrawlFetchMode::Auto => LOCAL_IN_FLIGHT,
    };

    let mut seed_success = false;
    let mut sitemap_ms = 0.0;
    let mut sitemap_urls_found = 0usize;
    let mut pages_total = 0usize;
    let mut pages_succeeded = 0usize;
    let mut pages_failed = 0usize;
    let mut upgraded_to_browser = 0usize;

    let mut in_flight: Vec<(String, u32)> = Vec::new();
    let mut pending = FuturesUnordered::new();

    // Start /sitemap.xml discovery concurrently with the seed fetch when max_depth > 0.
    let mut sitemap_running = !frontier.sitemap_done && frontier.max_depth > 0;
    let sm_url = sitemap_url(&frontier.seed);
    let sitemap_started = Instant::now();
    if sitemap_running {
        emit_stage(
            progress.as_ref(),
            &sm_url,
            "sitemap_start",
            crawl_started,
            0.0,
            None,
        );
    }
    let sitemap_ctx = ctx.clone();
    let sitemap_seed = frontier.seed.clone();
    let sitemap_fut = async move {
        if sitemap_running {
            sitemap_pages(&sitemap_ctx, &sitemap_seed, deadline).await
        } else {
            Vec::new()
        }
    };
    oxcrawl_async::pin!(sitemap_fut);

    loop {
        let now = Instant::now();
        let deadline_hit = now >= deadline;
        if deadline_hit && frontier.fetched > 0 {
            for (url, depth) in in_flight.drain(..) {
                frontier.requeue(url, depth);
            }
            frontier.stop_early();
            break;
        }

        // Fill the sliding concurrency window up to `in_flight_limit` and `max_pages`.
        while pending.len() < in_flight_limit
            && frontier.fetched + pending.len() < frontier.max_pages
        {
            if frontier.fetched > 0 && Instant::now() >= deadline {
                break;
            }
            let Some(item) = frontier.pop_next() else {
                break;
            };
            let ctx = ctx.clone();
            let mode = initial_mode(query.fetch_mode);
            let remaining_ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis() as u64;
            let budget_ms = if frontier.fetched == 0 {
                query.page_timeout_ms
            } else {
                query.page_timeout_ms.min(remaining_ms.max(1))
            };
            let page_query = page_query(&query, item.url.clone(), mode, budget_ms);
            let started_offset_ms = elapsed_ms(crawl_started);
            in_flight.push((item.url.clone(), item.depth));
            pending.push(async move {
                let doc = fetch_one_page(ctx, page_query).await;
                (item.url, item.depth, started_offset_ms, doc)
            });
        }

        if pending.is_empty() && !sitemap_running {
            frontier.finish_stop();
            break;
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() && frontier.fetched > 0 {
            for (url, depth) in in_flight.drain(..) {
                frontier.requeue(url, depth);
            }
            frontier.stop_early();
            break;
        }

        let timer = oxcrawl_async::time::sleep(remaining);
        oxcrawl_async::select! {
            maybe_done = pending.next(), if !pending.is_empty() => {
                let Some((url, depth, started_offset_ms, doc)) = maybe_done else {
                    continue;
                };
                if let Some(pos) = in_flight.iter().position(|(pending_url, _)| pending_url == &url) {
                    in_flight.swap_remove(pos);
                }
                if depth == 0 {
                    seed_success = doc.page.success;
                }
                pages_total += 1;
                if doc.page.success {
                    pages_succeeded += 1;
                } else {
                    pages_failed += 1;
                }
                if doc
                    .page
                    .timing
                    .as_ref()
                    .is_some_and(|timing| timing.upgraded_from_http)
                {
                    upgraded_to_browser += 1;
                }
                let links = doc.links.clone();
                if page_tx
                    .send(CrawlPageEvent {
                        page: doc.page,
                        depth,
                        started_offset_ms,
                    })
                    .await
                    .is_err()
                {
                    for (url, depth) in in_flight.drain(..) {
                        frontier.requeue(url, depth);
                    }
                    frontier.stop_early();
                    break;
                }
                frontier.finish_page(depth, &links);
            }
            pages = &mut sitemap_fut, if sitemap_running => {
                sitemap_running = false;
                sitemap_ms = elapsed_ms(sitemap_started);
                sitemap_urls_found = pages.len();
                emit_stage(
                    progress.as_ref(),
                    &sm_url,
                    "sitemap_done",
                    crawl_started,
                    sitemap_ms,
                    Some(format!("{sitemap_urls_found} urls")),
                );
                frontier.finish_sitemap(&pages);
            }
            _ = timer, if frontier.fetched > 0 => {
                for (url, depth) in in_flight.drain(..) {
                    frontier.requeue(url, depth);
                }
                frontier.stop_early();
                break;
            }
        }
    }
    CrawlFinished {
        pending_urls: frontier.pending(),
        stop_reason: frontier.stop.unwrap_or("frontier_empty").to_owned(),
        seed_success,
        timing: Some(CrawlTimingSummary {
            total_ms: elapsed_ms(crawl_started),
            sitemap_ms,
            sitemap_urls_found,
            pages_total,
            pages_succeeded,
            pages_failed,
            upgraded_to_browser,
        }),
    }
}

#[derive(Clone)]
struct FetchCtx {
    fetch_mode: CrawlFetchMode,
    browser_available: bool,
    user_agent: String,
    allow_private_ips: bool,
    page_timeout_ms: u64,
    progress: Option<ProgressTx>,
    #[cfg(test)]
    script: Option<std::sync::Arc<ScriptSite>>,
}

impl FetchCtx {
    fn from_query(query: &CrawlQuery, progress: Option<ProgressTx>) -> Self {
        Self {
            fetch_mode: query.fetch_mode,
            browser_available: query.browser_available,
            user_agent: query.user_agent.clone(),
            allow_private_ips: query.allow_private_ips,
            page_timeout_ms: query.page_timeout_ms,
            progress,
            #[cfg(test)]
            script: query.script.clone(),
        }
    }
}

fn initial_mode(mode: CrawlFetchMode) -> LocalFetchMode {
    match mode {
        CrawlFetchMode::Browser => LocalFetchMode::Browser,
        CrawlFetchMode::Http | CrawlFetchMode::Auto => LocalFetchMode::Http,
    }
}

fn page_query(
    query: &CrawlQuery,
    url: String,
    fetch_mode: LocalFetchMode,
    page_timeout_ms: u64,
) -> PageQuery {
    PageQuery {
        url,
        fetch_mode,
        page_timeout_ms,
        user_agent: query.user_agent.clone(),
        user_agent_explicit: query.user_agent_explicit,
        allow_private_ips: query.allow_private_ips,
        wait_ms: query.wait_ms,
        wait_for_selector: query.wait_for_selector.clone(),
    }
}

async fn fetch_one_page(ctx: FetchCtx, query: PageQuery) -> PageDocument {
    let mut doc = load_page(&ctx, query.clone()).await;
    if should_upgrade(ctx.fetch_mode, &doc, ctx.browser_available) {
        let initial_http_ms = doc.page.timing.as_ref().map(|timing| timing.total_ms);
        let upgrade_started = Instant::now();
        emit_stage(
            ctx.progress.as_ref(),
            &query.url,
            "upgrade_browser",
            upgrade_started,
            0.0,
            Some("thin markdown; retrying with browser".to_owned()),
        );
        let mut retry = query;
        retry.fetch_mode = LocalFetchMode::Browser;
        let mut upgraded = load_page(&ctx, retry).await;
        if upgraded.page.success {
            if let Some(timing) = upgraded.page.timing.as_mut() {
                timing.mode = "http->browser".to_owned();
                timing.upgraded_from_http = true;
                timing.initial_http_ms = initial_http_ms;
                if let Some(http_ms) = initial_http_ms {
                    timing.total_ms = round_tenths(timing.total_ms + http_ms);
                }
            }
            doc = upgraded;
        }
    }
    doc
}

fn should_upgrade(mode: CrawlFetchMode, doc: &PageDocument, browser_available: bool) -> bool {
    mode == CrawlFetchMode::Auto
        && browser_available
        && doc.page.success
        && markdown_is_thin(&doc.page.markdown)
}

fn markdown_is_thin(markdown: &str) -> bool {
    markdown.chars().filter(|ch| !ch.is_whitespace()).count() < THIN_MARKDOWN_CHARS
}

async fn load_page(ctx: &FetchCtx, query: PageQuery) -> PageDocument {
    #[cfg(test)]
    if let Some(site) = &ctx.script {
        return site.render(&query).await;
    }
    polling::fetch_document_with_progress(&query, ctx.progress.clone()).await
}

async fn load_text(ctx: &FetchCtx, url: &str, timeout_ms: u64) -> Result<String, String> {
    #[cfg(test)]
    if let Some(site) = &ctx.script {
        let _ = timeout_ms;
        return site
            .texts
            .get(url)
            .cloned()
            .ok_or_else(|| "missing sitemap".into());
    }
    polling::fetch_text(url, &ctx.user_agent, timeout_ms, ctx.allow_private_ips).await
}

fn sitemap_timeout_ms(ctx: &FetchCtx, deadline: Instant) -> Option<u64> {
    let remaining_ms = deadline
        .saturating_duration_since(Instant::now())
        .as_millis() as u64;
    if remaining_ms == 0 {
        return None;
    }
    Some(
        ctx.page_timeout_ms
            .min(SITEMAP_TIMEOUT_CAP_MS)
            .min(remaining_ms),
    )
}

async fn sitemap_pages(ctx: &FetchCtx, seed: &Url, deadline: Instant) -> Vec<String> {
    let Some(timeout_ms) = sitemap_timeout_ms(ctx, deadline) else {
        return Vec::new();
    };
    let index_url = sitemap_url(seed);
    let Ok(body) = load_text(ctx, &index_url, timeout_ms).await else {
        return Vec::new();
    };
    let locs = xml_locs(&body);
    if !is_sitemap_index(&body) {
        return resolve_locs(&index_url, &locs);
    }
    let child_urls: Vec<String> = locs
        .into_iter()
        .take(MAX_SITEMAP_CHILDREN)
        .filter_map(|child| {
            let child_url = resolve_loc(&index_url, &child)?;
            let parsed = Url::parse(&child_url).ok()?;
            same_site(&parsed, seed).then_some(child_url)
        })
        .collect();

    let mut pages = Vec::new();
    let mut pending = FuturesUnordered::new();
    let mut iter = child_urls.into_iter();
    loop {
        while pending.len() < SITEMAP_CONCURRENCY {
            let Some(timeout_ms) = sitemap_timeout_ms(ctx, deadline) else {
                break;
            };
            let Some(child_url) = iter.next() else {
                break;
            };
            let ctx = ctx.clone();
            pending.push(async move {
                let body = load_text(&ctx, &child_url, timeout_ms).await;
                (child_url, body)
            });
        }
        if pending.is_empty() {
            break;
        }
        let Some((child_url, result)) = pending.next().await else {
            break;
        };
        let Ok(body) = result else {
            continue;
        };
        if is_sitemap_index(&body) {
            continue;
        }
        pages.extend(resolve_locs(&child_url, &xml_locs(&body)));
        if pages.len() >= MAX_SITEMAP_LOCS {
            pages.truncate(MAX_SITEMAP_LOCS);
            break;
        }
    }
    pages
}

struct Queued {
    url: String,
    depth: u32,
}

struct Frontier {
    queue: VecDeque<Queued>,
    seen: HashSet<String>,
    fetched: usize,
    max_pages: usize,
    max_depth: u32,
    seed: Url,
    include_paths: Vec<String>,
    exclude_paths: Vec<String>,
    sitemap_done: bool,
    stop: Option<&'static str>,
}

impl Frontier {
    fn new(query: &CrawlQuery) -> Option<Self> {
        let parsed = Url::parse(&query.url).ok()?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return None;
        }
        parsed.host_str()?;
        let url = canonical_url(&parsed);
        let mut seen = HashSet::new();
        seen.insert(url.clone());
        let mut queue = VecDeque::new();
        queue.push_back(Queued { url, depth: 0 });
        Some(Self {
            queue,
            seen,
            fetched: 0,
            max_pages: query.max_pages,
            max_depth: query.max_depth,
            seed: parsed,
            include_paths: query.include_paths.clone(),
            exclude_paths: query.exclude_paths.clone(),
            sitemap_done: query.max_depth == 0,
            stop: None,
        })
    }

    fn pop_next(&mut self) -> Option<Queued> {
        self.queue.pop_front()
    }

    fn finish_stop(&mut self) {
        if self.stop.is_some() {
            return;
        }
        if self.fetched >= self.max_pages && !self.queue.is_empty() {
            self.stop = Some("max_pages");
        } else {
            self.stop = Some("frontier_empty");
        }
    }

    fn finish_page(&mut self, depth: u32, links: &[String]) {
        self.fetched += 1;
        if depth >= self.max_depth {
            return;
        }
        for link in links {
            self.admit(link, depth + 1);
        }
    }

    fn finish_sitemap(&mut self, urls: &[String]) {
        self.sitemap_done = true;
        if self.max_depth == 0 {
            return;
        }
        for url in urls {
            self.admit(url, 1);
        }
    }

    fn admit(&mut self, raw: &str, depth: u32) {
        if self.seen.len() >= MAX_QUEUE || depth > self.max_depth {
            return;
        }
        let Ok(url) = Url::parse(raw) else {
            return;
        };
        if !same_site(&url, &self.seed) || is_cdn_cgi(&url) {
            return;
        }
        if !path_allowed(url.path(), &self.include_paths, &self.exclude_paths) {
            return;
        }
        let url = canonical_url(&url);
        if url.len() > 8192 || !self.seen.insert(url.clone()) {
            return;
        }
        self.queue.push_back(Queued { url, depth });
    }

    fn requeue(&mut self, url: String, depth: u32) {
        self.queue.push_front(Queued { url, depth });
    }

    fn pending(&self) -> Vec<String> {
        self.queue.iter().map(|item| item.url.clone()).collect()
    }

    fn stop_early(&mut self) {
        if self.stop.is_some() {
            return;
        }
        let idle = self.queue.is_empty() && self.sitemap_done;
        self.stop = Some(if idle { "frontier_empty" } else { "deadline" });
    }
}

fn same_site(url: &Url, seed: &Url) -> bool {
    url.scheme() == seed.scheme()
        && url.host_str().is_some_and(|host| {
            seed.host_str()
                .is_some_and(|seed_host| host.eq_ignore_ascii_case(seed_host))
        })
        && url.port_or_known_default() == seed.port_or_known_default()
}

fn is_cdn_cgi(url: &Url) -> bool {
    let path = url.path();
    path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/")
}

fn path_allowed(path: &str, include: &[String], exclude: &[String]) -> bool {
    if exclude
        .iter()
        .any(|prefix| path.starts_with(prefix.as_str()))
    {
        return false;
    }
    include.is_empty()
        || include
            .iter()
            .any(|prefix| path.starts_with(prefix.as_str()))
}

fn canonical_url(url: &Url) -> String {
    let mut url = url.clone();
    url.set_fragment(None);
    if url.path().is_empty() {
        url.set_path("/");
    }
    url.to_string()
}

fn sitemap_url(seed: &Url) -> String {
    let mut url = seed.clone();
    url.set_path("/sitemap.xml");
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

fn normalize_prefixes(values: Vec<String>) -> Result<Vec<String>, String> {
    if values.len() > 32 {
        return Err("at most 32 path prefixes".into());
    }
    values
        .into_iter()
        .map(|value| {
            let value = value.trim();
            if value.is_empty() || value.contains("://") || value.len() > 256 {
                return Err("path prefix must be a site path such as /docs".into());
            }
            Ok(if value.starts_with('/') {
                value.to_owned()
            } else {
                format!("/{value}")
            })
        })
        .collect()
}

fn is_sitemap_index(xml: &str) -> bool {
    xml.to_ascii_lowercase().contains("<sitemapindex")
}

fn xml_locs(xml: &str) -> Vec<String> {
    let lower = xml.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut offset = 0;
    let mut locs = Vec::new();
    while let Some(rel) = find_bytes(&bytes[offset..], b"<loc") {
        let start = offset + rel;
        let Some(rel_end) = find_bytes(&bytes[start..], b">") else {
            break;
        };
        let content_at = start + rel_end + 1;
        let Some(rel_close) = find_bytes(&bytes[content_at..], b"</loc>") else {
            break;
        };
        let mut raw = xml[content_at..content_at + rel_close].trim();
        if let Some(inner) = raw
            .strip_prefix("<![CDATA[")
            .and_then(|value| value.strip_suffix("]]>"))
        {
            raw = inner.trim();
        }
        if !raw.is_empty() {
            locs.push(raw.to_owned());
        }
        offset = content_at + rel_close + "</loc>".len();
        if locs.len() == MAX_SITEMAP_LOCS {
            break;
        }
    }
    locs
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn resolve_locs(base: &str, locs: &[String]) -> Vec<String> {
    locs.iter()
        .filter_map(|loc| resolve_loc(base, loc))
        .collect()
}

fn resolve_loc(base: &str, loc: &str) -> Option<String> {
    let base = Url::parse(base).ok()?;
    let url = Url::parse(loc).or_else(|_| base.join(loc.trim())).ok()?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return None;
    }
    Some(canonical_url(&url))
}

#[cfg(test)]
struct ScriptPage {
    http_markdown: String,
    http_links: Vec<String>,
    browser_markdown: String,
    browser_links: Vec<String>,
}

#[cfg(test)]
struct ScriptSite {
    pages: std::collections::HashMap<String, ScriptPage>,
    texts: std::collections::HashMap<String, String>,
    delay: Duration,
}

#[cfg(test)]
impl ScriptSite {
    fn new() -> Self {
        Self {
            pages: std::collections::HashMap::new(),
            texts: std::collections::HashMap::new(),
            delay: Duration::ZERO,
        }
    }

    async fn render(&self, query: &PageQuery) -> PageDocument {
        if !self.delay.is_zero() {
            oxcrawl_async::time::sleep(self.delay).await;
        }
        let key = Url::parse(&query.url)
            .ok()
            .map(|url| canonical_url(&url))
            .unwrap_or_else(|| query.url.clone());
        let Some(page) = self.pages.get(&key) else {
            return PageDocument {
                page: LocalPage::failed(&query.url, "fetch_failed", "acquisition", "missing page"),
                links: Vec::new(),
            };
        };
        let (markdown, links) = if query.fetch_mode == LocalFetchMode::Browser {
            (&page.browser_markdown, &page.browser_links)
        } else {
            (&page.http_markdown, &page.http_links)
        };
        PageDocument {
            page: LocalPage {
                url: key.clone(),
                final_url: key,
                success: true,
                status_code: Some(200),
                markdown: markdown.clone(),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
                timing: None,
            },
            links: links.clone(),
        }
    }
}

#[cfg(test)]
fn run_script(mut query: CrawlQuery, site: ScriptSite) -> (Vec<LocalPage>, CrawlFinished) {
    query.script = Some(std::sync::Arc::new(site));
    let runtime = compio::runtime::Runtime::new().expect("runtime");
    runtime.block_on(async {
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let crawl = execute_crawl(query, tx, None);
        let collect = async {
            let mut pages = Vec::new();
            while let Some(event) = rx.recv().await {
                pages.push(event.page);
            }
            pages
        };
        let (finished, pages) = futures_util::future::join(crawl, collect).await;
        (pages, finished)
    })
}

#[cfg(test)]
fn script_query(url: &str, mode: CrawlFetchMode, pages: usize, depth: u32) -> CrawlQuery {
    let mut query = CrawlQuery::new(
        url.into(),
        mode,
        30_000,
        "oxcrawl_local".into(),
        depth,
        pages,
        120_000,
        Vec::new(),
        vec!["/skip".into()],
    )
    .expect("query");
    query.browser_available = true;
    query
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(markdown: &str, links: &[&str]) -> ScriptPage {
        ScriptPage {
            http_markdown: markdown.into(),
            http_links: links.iter().map(|link| (*link).to_owned()).collect(),
            browser_markdown: markdown.into(),
            browser_links: links.iter().map(|link| (*link).to_owned()).collect(),
        }
    }

    #[test]
    fn crawl_follows_same_host_links_and_one_sitemap_level() {
        let seed = "http://127.0.0.1:9/";
        let mut site = ScriptSite::new();
        site.pages.insert(
            seed.into(),
            page(
                "Home page with enough text for the local crawl test body.",
                &[
                    "http://127.0.0.1:9/a",
                    "https://example.com/out",
                    "http://127.0.0.1:9/cdn-cgi/l/email",
                    "http://127.0.0.1:9/skip/secret",
                ],
            ),
        );
        site.pages.insert(
            "http://127.0.0.1:9/a".into(),
            page(
                "Page A has a paragraph long enough to stay on HTTP.",
                &["http://127.0.0.1:9/b"],
            ),
        );
        site.pages.insert(
            "http://127.0.0.1:9/b".into(),
            page("Page B stays on this host and ends the depth.", &[]),
        );
        site.pages.insert(
            "http://127.0.0.1:9/mapped".into(),
            page("Mapped page came from the sitemap urlset.", &[]),
        );
        site.texts.insert(
            "http://127.0.0.1:9/sitemap.xml".into(),
            "<sitemapindex><sitemap><loc>http://127.0.0.1:9/child.xml</loc></sitemap><sitemap><loc>http://127.0.0.1:9/nested.xml</loc></sitemap></sitemapindex>".into(),
        );
        site.texts.insert(
            "http://127.0.0.1:9/child.xml".into(),
            "<urlset><url><loc>http://127.0.0.1:9/mapped</loc></url></urlset>".into(),
        );
        site.texts.insert(
            "http://127.0.0.1:9/nested.xml".into(),
            "<sitemapindex><sitemap><loc>http://127.0.0.1:9/too-deep.xml</loc></sitemap></sitemapindex>".into(),
        );
        let (pages, finished) = run_script(script_query(seed, CrawlFetchMode::Http, 20, 2), site);
        let urls: HashSet<_> = pages.iter().map(|page| page.url.as_str()).collect();
        assert_eq!(
            urls,
            HashSet::from([
                "http://127.0.0.1:9/",
                "http://127.0.0.1:9/a",
                "http://127.0.0.1:9/b",
                "http://127.0.0.1:9/mapped",
            ]),
            "{urls:?} pending {:?}",
            finished.pending_urls
        );
        assert_eq!(finished.stop_reason, "frontier_empty");
        assert!(finished.seed_success);
        assert!(finished.pending_urls.is_empty());
    }

    #[test]
    fn max_pages_keeps_discovered_urls() {
        let seed = "http://127.0.0.1:9/";
        let mut site = ScriptSite::new();
        site.pages.insert(
            seed.into(),
            page(
                "Home page with enough text for the local crawl test body.",
                &["http://127.0.0.1:9/a"],
            ),
        );
        site.texts.insert(
            "http://127.0.0.1:9/sitemap.xml".into(),
            "<urlset><url><loc>http://127.0.0.1:9/mapped</loc></url></urlset>".into(),
        );
        let (pages, finished) = run_script(script_query(seed, CrawlFetchMode::Http, 1, 2), site);
        assert_eq!(pages.len(), 1, "{pages:?}");
        assert_eq!(finished.stop_reason, "max_pages");
        let pending: HashSet<_> = finished.pending_urls.iter().map(String::as_str).collect();
        assert_eq!(
            pending,
            HashSet::from(["http://127.0.0.1:9/a", "http://127.0.0.1:9/mapped"])
        );
    }

    #[test]
    fn auto_retries_only_a_thin_page_in_the_browser() {
        let seed = "http://127.0.0.1:9/thin";
        let mut site = ScriptSite::new();
        let mut thin = page("hi", &[]);
        thin.browser_markdown =
            "Rendered article text that is definitely long enough for this page.".into();
        site.pages.insert(seed.into(), thin);
        let (pages, finished) = run_script(script_query(seed, CrawlFetchMode::Auto, 1, 0), site);
        assert_eq!(finished.stop_reason, "frontier_empty");
        assert!(pages[0].markdown.contains("Rendered article"), "{pages:?}");

        let mut site = ScriptSite::new();
        site.pages.insert(seed.into(), page("hi", &[]));
        let (pages, _) = run_script(script_query(seed, CrawlFetchMode::Http, 1, 0), site);
        assert_eq!(pages[0].markdown, "hi");
    }

    #[test]
    fn deadline_stops_before_the_next_page() {
        let seed = "http://127.0.0.1:9/";
        let mut site = ScriptSite::new();
        site.delay = Duration::from_millis(40);
        site.pages.insert(
            seed.into(),
            page(
                "Home page with enough text for the local crawl test body.",
                &["http://127.0.0.1:9/a"],
            ),
        );
        site.pages.insert(
            "http://127.0.0.1:9/a".into(),
            page("Page A should not be fetched after the deadline.", &[]),
        );
        let mut query = script_query(seed, CrawlFetchMode::Http, 10, 2);
        query.deadline = Duration::from_millis(1_000);
        query.deadline = Duration::from_millis(1_000);
        // The minimum accepted deadline is 1000ms, so the script delay has to
        // outlast a shorter clock. Override after validation.
        query.deadline = Duration::from_millis(20);
        let (pages, finished) = run_script(query, site);
        assert_eq!(pages.len(), 1, "{pages:?}");
        assert_eq!(finished.stop_reason, "deadline");
        assert!(
            finished.pending_urls.iter().any(|url| url.ends_with("/a")),
            "{:?}",
            finished.pending_urls
        );
    }

    #[test]
    fn markdown_budget_drops_later_bodies() {
        let mut pages = vec![
            LocalPage {
                url: "https://example.com/a".into(),
                final_url: "https://example.com/a".into(),
                success: true,
                status_code: Some(200),
                markdown: "a".repeat(CRAWL_MARKDOWN_BUDGET),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
                timing: None,
            },
            LocalPage {
                url: "https://example.com/b".into(),
                final_url: "https://example.com/b".into(),
                success: true,
                status_code: Some(200),
                markdown: "tail".into(),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
                timing: None,
            },
        ];
        trim_crawl_markdown(&mut pages);
        assert_eq!(pages[0].markdown.len(), CRAWL_MARKDOWN_BUDGET);
        assert!(pages[1].markdown.is_empty());
        assert_eq!(pages[1].url, "https://example.com/b");
    }

    #[test]
    fn sitemap_locs_ignore_a_nested_index_tag_shape() {
        let body = "<urlset><url><loc><![CDATA[http://127.0.0.1/mapped]]></loc></url></urlset>";
        assert_eq!(xml_locs(body), vec!["http://127.0.0.1/mapped".to_owned()]);
        assert!(!is_sitemap_index(body));
        assert!(is_sitemap_index("<sitemapindex></sitemapindex>"));
    }

    #[test]
    fn deadline_interrupts_slow_in_flight_page_promptly() {
        let seed = "http://127.0.0.1:9/";
        let mut site = ScriptSite::new();
        site.delay = Duration::from_millis(60);
        site.pages.insert(
            seed.into(),
            page(
                "Home page with enough text for the local crawl test body.",
                &["http://127.0.0.1:9/slow1", "http://127.0.0.1:9/slow2"],
            ),
        );
        site.pages
            .insert("http://127.0.0.1:9/slow1".into(), page("Slow page 1", &[]));
        site.pages
            .insert("http://127.0.0.1:9/slow2".into(), page("Slow page 2", &[]));
        let mut query = script_query(seed, CrawlFetchMode::Http, 10, 2);
        // Seed takes 60ms; deadline at 80ms should cancel slow1/slow2 in flight at ~80ms
        // rather than waiting the full 120ms for them to finish.
        query.deadline = Duration::from_millis(80);
        let started = Instant::now();
        let (pages, finished) = run_script(query, site);
        assert_eq!(pages.len(), 1, "{pages:?}");
        assert_eq!(finished.stop_reason, "deadline");
        assert!(
            started.elapsed() < Duration::from_millis(115),
            "crawl overshot deadline: {:?}",
            started.elapsed()
        );
        assert_eq!(
            finished.pending_urls.len(),
            2,
            "{:?}",
            finished.pending_urls
        );
    }
}
