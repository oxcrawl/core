//! Runtime statistics and observability snapshots for `oxcrawl-local`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use compio::io::AsyncWriteAtExt;

use crate::history::TraceHistory;
use crate::{LocalFetchMode, LocalPage};

/// Filename inside the data directory used to persist cumulative counters.
pub const STATS_FILE_NAME: &str = "stats.json";

/// Maximum concurrent HTTP connections accepted by the local HTTP server.
pub const MAX_HTTP_CONNECTIONS: usize = 64;

/// Maximum buffering window before dirty runtime counters are flushed to disk.
///
/// Graceful shutdown (`SIGINT`/`SIGTERM`) performs an immediate final flush.
/// On an unclean shutdown (such as `SIGKILL` or power loss), at most this
/// duration of recent counter updates can be lost.
pub const PERSIST_FLUSH_INTERVAL: Duration = Duration::from_secs(1);

/// Upper bounds in milliseconds for fetch latency histogram buckets.
pub const FETCH_DURATION_BUCKETS_MS: [u64; 11] = [
    25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 30_000, 90_000,
];

const BUCKET_SLOT_COUNT: usize = FETCH_DURATION_BUCKETS_MS.len() + 1;

const PERSISTED_SCHEMA_VERSION: u32 = 1;

fn persisted_schema_version() -> u32 {
    PERSISTED_SCHEMA_VERSION
}

/// Low-cardinality HTTP route label for observability counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpRoute {
    Mcp,
    Stats,
    Metrics,
    Healthz,
    Readyz,
    Ui,
    Api,
    Other,
}

impl HttpRoute {
    pub fn from_path(path: &str) -> Self {
        if path == "/mcp" || path.starts_with("/mcp/") {
            Self::Mcp
        } else if path == "/stats" {
            Self::Stats
        } else if path == "/metrics" {
            Self::Metrics
        } else if path == "/healthz" {
            Self::Healthz
        } else if path == "/readyz" {
            Self::Readyz
        } else if path == "/" || path == "/ui" {
            Self::Ui
        } else if path == "/api" || path.starts_with("/api/") {
            Self::Api
        } else {
            Self::Other
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mcp => "mcp",
            Self::Stats => "stats",
            Self::Metrics => "metrics",
            Self::Healthz => "healthz",
            Self::Readyz => "readyz",
            Self::Ui => "ui",
            Self::Api => "api",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::Mcp => 0,
            Self::Stats => 1,
            Self::Metrics => 2,
            Self::Healthz => 3,
            Self::Readyz => 4,
            Self::Ui => 5,
            Self::Api => 6,
            Self::Other => 7,
        }
    }

    const ALL: [Self; 8] = [
        Self::Mcp,
        Self::Stats,
        Self::Metrics,
        Self::Healthz,
        Self::Readyz,
        Self::Ui,
        Self::Api,
        Self::Other,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusClass {
    S2xx,
    S4xx,
    S5xx,
    Other,
}

impl StatusClass {
    const fn from_status(status: u16) -> Self {
        match status {
            200..=299 => Self::S2xx,
            400..=499 => Self::S4xx,
            500..=599 => Self::S5xx,
            _ => Self::Other,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::S2xx => "2xx",
            Self::S4xx => "4xx",
            Self::S5xx => "5xx",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::S2xx => 0,
            Self::S4xx => 1,
            Self::S5xx => 2,
            Self::Other => 3,
        }
    }

    const ALL: [Self; 4] = [Self::S2xx, Self::S4xx, Self::S5xx, Self::Other];
}

/// Low-cardinality MCP tool identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpTool {
    FetchPage,
    FetchPages,
    CrawlSite,
}

impl McpTool {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FetchPage => "fetch_page",
            Self::FetchPages => "fetch_pages",
            Self::CrawlSite => "crawl_site",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::FetchPage => 0,
            Self::FetchPages => 1,
            Self::CrawlSite => 2,
        }
    }

    const ALL: [Self; 3] = [Self::FetchPage, Self::FetchPages, Self::CrawlSite];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureReason {
    HttpStatus,
    Timeout,
    Transport,
    IncompleteBody,
    BrowserUnavailable,
    InvalidUrl,
    InvalidOptions,
    Other,
}

impl FailureReason {
    fn from_page(page: &LocalPage) -> Self {
        match page.failure_code.as_deref() {
            Some("http_status") => Self::HttpStatus,
            Some("incomplete_body") => Self::IncompleteBody,
            Some("browser_unavailable") => Self::BrowserUnavailable,
            Some("invalid_url") => Self::InvalidUrl,
            Some("invalid_options" | "invalid_mode" | "invalid_timeout" | "bad_request") => {
                Self::InvalidOptions
            }
            Some("fetch_failed") => {
                if page.message.to_ascii_lowercase().contains("timed out") {
                    Self::Timeout
                } else {
                    Self::Transport
                }
            }
            _ => Self::Other,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::HttpStatus => "http_status",
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::IncompleteBody => "incomplete_body",
            Self::BrowserUnavailable => "browser_unavailable",
            Self::InvalidUrl => "invalid_url",
            Self::InvalidOptions => "invalid_options",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::HttpStatus => 0,
            Self::Timeout => 1,
            Self::Transport => 2,
            Self::IncompleteBody => 3,
            Self::BrowserUnavailable => 4,
            Self::InvalidUrl => 5,
            Self::InvalidOptions => 6,
            Self::Other => 7,
        }
    }

    const ALL: [Self; 8] = [
        Self::HttpStatus,
        Self::Timeout,
        Self::Transport,
        Self::IncompleteBody,
        Self::BrowserUnavailable,
        Self::InvalidUrl,
        Self::InvalidOptions,
        Self::Other,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrawlStopReason {
    FrontierEmpty,
    MaxPages,
    Deadline,
    Cancelled,
    Other,
}

impl CrawlStopReason {
    fn parse(reason: &str) -> Self {
        match reason {
            "frontier_empty" => Self::FrontierEmpty,
            "max_pages" => Self::MaxPages,
            "deadline" => Self::Deadline,
            "cancelled" => Self::Cancelled,
            _ => Self::Other,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::FrontierEmpty => "frontier_empty",
            Self::MaxPages => "max_pages",
            Self::Deadline => "deadline",
            Self::Cancelled => "cancelled",
            Self::Other => "other",
        }
    }

    const fn index(self) -> usize {
        match self {
            Self::FrontierEmpty => 0,
            Self::MaxPages => 1,
            Self::Deadline => 2,
            Self::Cancelled => 3,
            Self::Other => 4,
        }
    }

    const ALL: [Self; 5] = [
        Self::FrontierEmpty,
        Self::MaxPages,
        Self::Deadline,
        Self::Cancelled,
        Self::Other,
    ];
}

/// Lock-free fixed-bucket latency histogram in milliseconds.
struct AtomicHistogram {
    /// Per-bucket non-cumulative counts; last slot is `+Inf`.
    buckets: [AtomicU64; BUCKET_SLOT_COUNT],
    sum_ms: AtomicU64,
    count: AtomicU64,
}

impl AtomicHistogram {
    fn from_persisted(data: &PersistedHistogram) -> Self {
        let buckets = std::array::from_fn(|idx| {
            let value = data.buckets.get(idx).copied().unwrap_or(0);
            AtomicU64::new(value)
        });
        Self {
            buckets,
            sum_ms: AtomicU64::new(data.sum_ms),
            count: AtomicU64::new(data.count),
        }
    }

    fn observe(&self, duration_ms: u64) {
        let slot = FETCH_DURATION_BUCKETS_MS
            .iter()
            .position(|&bound| duration_ms <= bound)
            .unwrap_or(FETCH_DURATION_BUCKETS_MS.len());
        self.buckets[slot].fetch_add(1, Ordering::Relaxed);
        self.sum_ms.fetch_add(duration_ms, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn persisted(&self) -> PersistedHistogram {
        let mut buckets = Vec::with_capacity(BUCKET_SLOT_COUNT);
        for slot in &self.buckets {
            buckets.push(slot.load(Ordering::Relaxed));
        }
        PersistedHistogram {
            buckets,
            sum_ms: self.sum_ms.load(Ordering::Relaxed),
            count: self.count.load(Ordering::Relaxed),
        }
    }

    fn snapshot(&self) -> HistogramSnapshot {
        let persisted = self.persisted();
        HistogramSnapshot::from_persisted(persisted)
    }
}

/// Serializable histogram state persisted in `stats.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PersistedHistogram {
    #[serde(default)]
    pub buckets: Vec<u64>,
    #[serde(default)]
    pub sum_ms: u64,
    #[serde(default)]
    pub count: u64,
}

/// Point-in-time histogram snapshot with quantile estimates.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub sum_ms: u64,
    pub avg_ms: f64,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    #[serde(default)]
    pub buckets: Vec<u64>,
}

impl HistogramSnapshot {
    fn from_persisted(data: PersistedHistogram) -> Self {
        let count = data.count;
        let sum_ms = data.sum_ms;
        let avg_ms = if count == 0 {
            0.0
        } else {
            ((sum_ms as f64 / count as f64) * 10.0).round() / 10.0
        };
        let p50_ms = estimate_quantile_ms(&data.buckets, count, 0.50);
        let p95_ms = estimate_quantile_ms(&data.buckets, count, 0.95);
        let p99_ms = estimate_quantile_ms(&data.buckets, count, 0.99);
        Self {
            count,
            sum_ms,
            avg_ms,
            p50_ms,
            p95_ms,
            p99_ms,
            buckets: data.buckets,
        }
    }

    fn write_prometheus(&self, out: &mut String, mode: &str) {
        let mut cumulative = 0u64;
        for (idx, &bound_ms) in FETCH_DURATION_BUCKETS_MS.iter().enumerate() {
            cumulative = cumulative.saturating_add(self.buckets.get(idx).copied().unwrap_or(0));
            let le_secs = bound_ms as f64 / 1000.0;
            let _ = writeln!(
                out,
                "oxcrawl_local_fetch_duration_seconds_bucket{{mode=\"{mode}\",le=\"{le_secs}\"}} {cumulative}"
            );
        }
        let inf_count = cumulative.saturating_add(
            self.buckets
                .get(FETCH_DURATION_BUCKETS_MS.len())
                .copied()
                .unwrap_or(0),
        );
        let total = inf_count.max(self.count);
        let _ = writeln!(
            out,
            "oxcrawl_local_fetch_duration_seconds_bucket{{mode=\"{mode}\",le=\"+Inf\"}} {total}"
        );
        let sum_secs = self.sum_ms as f64 / 1000.0;
        let _ = writeln!(
            out,
            "oxcrawl_local_fetch_duration_seconds_sum{{mode=\"{mode}\"}} {sum_secs:.6}"
        );
        let _ = writeln!(
            out,
            "oxcrawl_local_fetch_duration_seconds_count{{mode=\"{mode}\"}} {}",
            self.count
        );
    }
}

fn estimate_quantile_ms(buckets: &[u64], count: u64, quantile: f64) -> u64 {
    if count == 0 {
        return 0;
    }
    let target = ((count as f64) * quantile).ceil() as u64;
    let mut cumulative = 0u64;
    for (idx, &bound_ms) in FETCH_DURATION_BUCKETS_MS.iter().enumerate() {
        cumulative = cumulative.saturating_add(buckets.get(idx).copied().unwrap_or(0));
        if cumulative >= target {
            return bound_ms;
        }
    }
    *FETCH_DURATION_BUCKETS_MS.last().unwrap_or(&90_000)
}

/// Resolves the data directory used for persistent runtime state (`stats.json`).
///
/// Precedence:
/// 1. Explicit `--data-dir` path.
/// 2. `OXCRAWL_LOCAL_DATA_DIR` environment variable.
/// 3. Platform state/data directory (`%LOCALAPPDATA%\oxcrawl` on Windows,
///    `$XDG_STATE_HOME/oxcrawl`, `$XDG_DATA_HOME/oxcrawl`, or
///    `$HOME/.local/state/oxcrawl` on Unix).
pub fn resolve_data_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }
    if let Ok(value) = std::env::var("OXCRAWL_LOCAL_DATA_DIR") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    #[cfg(windows)]
    {
        let root = std::env::var_os("LOCALAPPDATA").or_else(|| std::env::var_os("APPDATA"))?;
        Some(PathBuf::from(root).join("oxcrawl"))
    }
    #[cfg(not(windows))]
    {
        if let Some(state) = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
        {
            return Some(state.join("oxcrawl"));
        }
        if let Some(data) = std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
        {
            return Some(data.join("oxcrawl"));
        }
        let home = std::env::var_os("HOME")?;
        Some(
            Path::new(&home)
                .join(".local")
                .join("state")
                .join("oxcrawl"),
        )
    }
}

/// Cumulative runtime counters persisted across `oxcrawl-local` restarts.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PersistedCounters {
    #[serde(default = "persisted_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub fetch_total: u64,
    #[serde(default)]
    pub fetch_http_total: u64,
    #[serde(default)]
    pub fetch_browser_total: u64,
    #[serde(default)]
    pub fetch_success_total: u64,
    #[serde(default)]
    pub fetch_error_total: u64,
    #[serde(default)]
    pub fetch_duration_ms_total: u64,
    #[serde(default)]
    pub fetch_markdown_bytes_total: u64,
    #[serde(default)]
    pub crawl_total: u64,
    #[serde(default)]
    pub crawl_pages_total: u64,
    #[serde(default)]
    pub http_requests_total: u64,
    #[serde(default)]
    pub http_unauthorized_total: u64,
    #[serde(default)]
    pub http_forbidden_total: u64,
    #[serde(default)]
    pub fetch_http_duration: PersistedHistogram,
    #[serde(default)]
    pub fetch_browser_duration: PersistedHistogram,
    #[serde(default)]
    pub fetch_errors_by_reason: BTreeMap<String, u64>,
    #[serde(default)]
    pub crawl_stop_reasons: BTreeMap<String, u64>,
    #[serde(default)]
    pub mcp_tool_calls: BTreeMap<String, u64>,
    #[serde(default)]
    pub http_requests_by_route: BTreeMap<String, u64>,
}

/// Reads persisted cumulative counters from `<data_dir>/stats.json` if present.
pub async fn read_persisted_counters(data_dir: &Path) -> Option<PersistedCounters> {
    let path = data_dir.join(STATS_FILE_NAME);
    let bytes = compio::fs::read(&path).await.ok()?;
    serde_json::from_slice::<PersistedCounters>(&bytes).ok()
}

struct StatsPersistence {
    path: PathBuf,
    revision: AtomicU64,
    flushed_revision: AtomicU64,
    dirty: Arc<tokio::sync::Notify>,
    write_lock: tokio::sync::Mutex<()>,
}

impl StatsPersistence {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            revision: AtomicU64::new(0),
            flushed_revision: AtomicU64::new(0),
            dirty: Arc::new(tokio::sync::Notify::new()),
            write_lock: tokio::sync::Mutex::new(()),
        }
    }
}

/// Live counters for a running `oxcrawl-local` instance.
pub struct LocalStats {
    started_at: Instant,
    in_flight_fetches: AtomicU64,
    active_crawls: AtomicU64,
    http_active_connections: AtomicU64,
    fetch_total: AtomicU64,
    fetch_http_total: AtomicU64,
    fetch_browser_total: AtomicU64,
    fetch_success_total: AtomicU64,
    fetch_error_total: AtomicU64,
    fetch_duration_ms_total: AtomicU64,
    fetch_markdown_bytes_total: AtomicU64,
    crawl_total: AtomicU64,
    crawl_pages_total: AtomicU64,
    http_requests_total: AtomicU64,
    http_unauthorized_total: AtomicU64,
    http_forbidden_total: AtomicU64,
    fetch_http_duration: AtomicHistogram,
    fetch_browser_duration: AtomicHistogram,
    fetch_errors: [AtomicU64; FailureReason::ALL.len()],
    crawl_stop_reasons: [AtomicU64; CrawlStopReason::ALL.len()],
    /// Indexed by `tool.index() * 2 + (0 for ok, 1 for error)`.
    mcp_tool_calls: [AtomicU64; McpTool::ALL.len() * 2],
    /// Indexed by `route.index() * 4 + status_class.index()`.
    http_by_route: [AtomicU64; HttpRoute::ALL.len() * StatusClass::ALL.len()],
    history: TraceHistory,
    persistence: Option<StatsPersistence>,
}

impl Drop for LocalStats {
    fn drop(&mut self) {
        if let Some(persistence) = &self.persistence {
            persistence.dirty.notify_one();
        }
    }
}

impl Default for LocalStats {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalStats {
    pub fn new() -> Self {
        Self::from_persisted(PersistedCounters::default(), None)
    }

    fn from_persisted(counters: PersistedCounters, path: Option<PathBuf>) -> Self {
        let fetch_errors = std::array::from_fn(|idx| {
            let key = FailureReason::ALL[idx].as_str();
            AtomicU64::new(
                counters
                    .fetch_errors_by_reason
                    .get(key)
                    .copied()
                    .unwrap_or(0),
            )
        });
        let crawl_stop_reasons = std::array::from_fn(|idx| {
            let key = CrawlStopReason::ALL[idx].as_str();
            AtomicU64::new(counters.crawl_stop_reasons.get(key).copied().unwrap_or(0))
        });
        let mcp_tool_calls = std::array::from_fn(|idx| {
            let tool = McpTool::ALL[idx / 2].as_str();
            let outcome = if idx % 2 == 0 { "ok" } else { "error" };
            let key = format!("{tool}:{outcome}");
            AtomicU64::new(counters.mcp_tool_calls.get(&key).copied().unwrap_or(0))
        });
        let http_by_route = std::array::from_fn(|idx| {
            let route = HttpRoute::ALL[idx / StatusClass::ALL.len()].as_str();
            let class = StatusClass::ALL[idx % StatusClass::ALL.len()].as_str();
            let key = format!("{route}:{class}");
            AtomicU64::new(
                counters
                    .http_requests_by_route
                    .get(&key)
                    .copied()
                    .unwrap_or(0),
            )
        });
        Self {
            started_at: Instant::now(),
            in_flight_fetches: AtomicU64::new(0),
            active_crawls: AtomicU64::new(0),
            http_active_connections: AtomicU64::new(0),
            fetch_total: AtomicU64::new(counters.fetch_total),
            fetch_http_total: AtomicU64::new(counters.fetch_http_total),
            fetch_browser_total: AtomicU64::new(counters.fetch_browser_total),
            fetch_success_total: AtomicU64::new(counters.fetch_success_total),
            fetch_error_total: AtomicU64::new(counters.fetch_error_total),
            fetch_duration_ms_total: AtomicU64::new(counters.fetch_duration_ms_total),
            fetch_markdown_bytes_total: AtomicU64::new(counters.fetch_markdown_bytes_total),
            crawl_total: AtomicU64::new(counters.crawl_total),
            crawl_pages_total: AtomicU64::new(counters.crawl_pages_total),
            http_requests_total: AtomicU64::new(counters.http_requests_total),
            http_unauthorized_total: AtomicU64::new(counters.http_unauthorized_total),
            http_forbidden_total: AtomicU64::new(counters.http_forbidden_total),
            fetch_http_duration: AtomicHistogram::from_persisted(&counters.fetch_http_duration),
            fetch_browser_duration: AtomicHistogram::from_persisted(
                &counters.fetch_browser_duration,
            ),
            fetch_errors,
            crawl_stop_reasons,
            mcp_tool_calls,
            http_by_route,
            history: TraceHistory::new(),
            persistence: path.map(StatsPersistence::new),
        }
    }

    /// Loads persisted cumulative counters from `<data_dir>/stats.json` if
    /// present, starts a background flusher on the current compio runtime, and
    /// returns the initialized [`LocalStats`].
    ///
    /// Process-scoped gauges (`uptime_secs`, `in_flight_fetches`,
    /// `active_crawls`, `http_active_connections`) always start at zero.
    /// A missing or unreadable stats file starts from zero with a warning log
    /// rather than failing startup.
    pub async fn load_or_new(data_dir: &Path) -> Arc<Self> {
        let path = data_dir.join(STATS_FILE_NAME);
        let counters = match compio::fs::read(&path).await {
            Ok(bytes) => match serde_json::from_slice::<PersistedCounters>(&bytes) {
                Ok(counters) => {
                    tracing::info!(
                        path = %path.display(),
                        fetch_total = counters.fetch_total,
                        http_requests_total = counters.http_requests_total,
                        "restored persisted runtime stats"
                    );
                    counters
                }
                Err(error) => {
                    tracing::warn!(
                        path = %path.display(),
                        %error,
                        "ignoring corrupt persisted stats file; starting from zero"
                    );
                    PersistedCounters::default()
                }
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => PersistedCounters::default(),
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "failed to read persisted stats file; starting from zero"
                );
                PersistedCounters::default()
            }
        };
        let stats = Arc::new(Self::from_persisted(counters, Some(path)));
        Self::spawn_persister(&stats);
        stats
    }

    fn spawn_persister(stats: &Arc<Self>) {
        let Some(persistence) = &stats.persistence else {
            return;
        };
        let dirty = Arc::clone(&persistence.dirty);
        let weak = Arc::downgrade(stats);
        compio::runtime::spawn(async move {
            loop {
                dirty.notified().await;
                if weak.strong_count() == 0 {
                    break;
                }
                oxcrawl_async::time::sleep(PERSIST_FLUSH_INTERVAL).await;
                let Some(stats) = weak.upgrade() else {
                    break;
                };
                if let Err(error) = stats.flush().await {
                    tracing::warn!(%error, "failed to persist runtime stats");
                }
            }
        })
        .detach();
    }

    fn mark_dirty(&self) {
        if let Some(persistence) = &self.persistence {
            persistence.revision.fetch_add(1, Ordering::Release);
            persistence.dirty.notify_one();
        }
    }

    pub fn persisted_counters(&self) -> PersistedCounters {
        let mut fetch_errors_by_reason = BTreeMap::new();
        for reason in FailureReason::ALL {
            let value = self.fetch_errors[reason.index()].load(Ordering::Relaxed);
            if value > 0 {
                fetch_errors_by_reason.insert(reason.as_str().to_owned(), value);
            }
        }
        let mut crawl_stop_reasons = BTreeMap::new();
        for reason in CrawlStopReason::ALL {
            let value = self.crawl_stop_reasons[reason.index()].load(Ordering::Relaxed);
            if value > 0 {
                crawl_stop_reasons.insert(reason.as_str().to_owned(), value);
            }
        }
        let mut mcp_tool_calls = BTreeMap::new();
        for tool in McpTool::ALL {
            let ok = self.mcp_tool_calls[tool.index() * 2].load(Ordering::Relaxed);
            let err = self.mcp_tool_calls[tool.index() * 2 + 1].load(Ordering::Relaxed);
            if ok > 0 {
                mcp_tool_calls.insert(format!("{}:ok", tool.as_str()), ok);
            }
            if err > 0 {
                mcp_tool_calls.insert(format!("{}:error", tool.as_str()), err);
            }
        }
        let mut http_requests_by_route = BTreeMap::new();
        for route in HttpRoute::ALL {
            for class in StatusClass::ALL {
                let idx = route.index() * StatusClass::ALL.len() + class.index();
                let value = self.http_by_route[idx].load(Ordering::Relaxed);
                if value > 0 {
                    http_requests_by_route
                        .insert(format!("{}:{}", route.as_str(), class.as_str()), value);
                }
            }
        }
        PersistedCounters {
            schema_version: PERSISTED_SCHEMA_VERSION,
            fetch_total: self.fetch_total.load(Ordering::Relaxed),
            fetch_http_total: self.fetch_http_total.load(Ordering::Relaxed),
            fetch_browser_total: self.fetch_browser_total.load(Ordering::Relaxed),
            fetch_success_total: self.fetch_success_total.load(Ordering::Relaxed),
            fetch_error_total: self.fetch_error_total.load(Ordering::Relaxed),
            fetch_duration_ms_total: self.fetch_duration_ms_total.load(Ordering::Relaxed),
            fetch_markdown_bytes_total: self.fetch_markdown_bytes_total.load(Ordering::Relaxed),
            crawl_total: self.crawl_total.load(Ordering::Relaxed),
            crawl_pages_total: self.crawl_pages_total.load(Ordering::Relaxed),
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_unauthorized_total: self.http_unauthorized_total.load(Ordering::Relaxed),
            http_forbidden_total: self.http_forbidden_total.load(Ordering::Relaxed),
            fetch_http_duration: self.fetch_http_duration.persisted(),
            fetch_browser_duration: self.fetch_browser_duration.persisted(),
            fetch_errors_by_reason,
            crawl_stop_reasons,
            mcp_tool_calls,
            http_requests_by_route,
        }
    }

    /// Flushes any dirty cumulative counters to disk atomically.
    ///
    /// No-op when persistence is not configured or no counters have changed
    /// since the last flush.
    pub async fn flush(&self) -> io::Result<()> {
        let Some(persistence) = &self.persistence else {
            return Ok(());
        };
        let _guard = persistence.write_lock.lock().await;
        let target_rev = persistence.revision.load(Ordering::Acquire);
        if target_rev == persistence.flushed_revision.load(Ordering::Acquire) {
            return Ok(());
        }
        let counters = self.persisted_counters();
        write_counters_atomic(&persistence.path, &counters).await?;
        persistence
            .flushed_revision
            .store(target_rev, Ordering::Release);
        Ok(())
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn in_flight_fetches(&self) -> u64 {
        self.in_flight_fetches.load(Ordering::Relaxed)
    }

    pub fn http_active_connections(&self) -> u64 {
        self.http_active_connections.load(Ordering::Relaxed)
    }

    pub fn history(&self) -> &TraceHistory {
        &self.history
    }

    pub fn start_fetch(&self) -> FetchGuard<'_> {
        self.in_flight_fetches.fetch_add(1, Ordering::Relaxed);
        FetchGuard {
            stats: self,
            started: Instant::now(),
        }
    }

    pub fn start_crawl(&self) -> CrawlGuard<'_> {
        self.active_crawls.fetch_add(1, Ordering::Relaxed);
        self.record_crawl_start();
        CrawlGuard { stats: self }
    }

    pub fn inc_http_connections(&self) {
        self.http_active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_http_connections(&self) {
        self.http_active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn record_fetch(&self, mode: LocalFetchMode, page: &LocalPage, duration_ms: u64) {
        self.fetch_total.fetch_add(1, Ordering::Relaxed);
        match mode {
            LocalFetchMode::Http => {
                self.fetch_http_total.fetch_add(1, Ordering::Relaxed);
                self.fetch_http_duration.observe(duration_ms);
            }
            LocalFetchMode::Browser => {
                self.fetch_browser_total.fetch_add(1, Ordering::Relaxed);
                self.fetch_browser_duration.observe(duration_ms);
            }
        }
        if page.success {
            self.fetch_success_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.fetch_error_total.fetch_add(1, Ordering::Relaxed);
            let reason = FailureReason::from_page(page);
            self.fetch_errors[reason.index()].fetch_add(1, Ordering::Relaxed);
        }
        self.fetch_duration_ms_total
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.fetch_markdown_bytes_total
            .fetch_add(page.markdown.len() as u64, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_crawl_start(&self) {
        self.crawl_total.fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_crawl_page(&self) {
        self.crawl_pages_total.fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_crawl_finish(&self, stop_reason: &str) {
        let reason = CrawlStopReason::parse(stop_reason);
        self.crawl_stop_reasons[reason.index()].fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_mcp_tool_call(&self, tool: McpTool, success: bool) {
        let offset = if success { 0 } else { 1 };
        self.mcp_tool_calls[tool.index() * 2 + offset].fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_http_request(&self) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn record_http_response(&self, route: HttpRoute, status: u16) {
        let class = StatusClass::from_status(status);
        let idx = route.index() * StatusClass::ALL.len() + class.index();
        self.http_by_route[idx].fetch_add(1, Ordering::Relaxed);
        if status == 403 {
            self.http_forbidden_total.fetch_add(1, Ordering::Relaxed);
        }
        self.mark_dirty();
    }

    pub fn record_http_unauthorized(&self) {
        self.http_unauthorized_total.fetch_add(1, Ordering::Relaxed);
        self.mark_dirty();
    }

    pub fn snapshot(&self, io_driver: &'static str, browser: String) -> StatsSnapshot {
        let fetch_total = self.fetch_total.load(Ordering::Relaxed);
        let fetch_duration_ms_total = self.fetch_duration_ms_total.load(Ordering::Relaxed);
        let fetch_avg_duration_ms = if fetch_total == 0 {
            0.0
        } else {
            ((fetch_duration_ms_total as f64 / fetch_total as f64) * 10.0).round() / 10.0
        };
        let persisted = self.persisted_counters();
        StatsSnapshot {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            io_driver: io_driver.to_owned(),
            browser_available: browser != "none",
            browser,
            uptime_secs: self.uptime_secs(),
            in_flight_fetches: self.in_flight_fetches.load(Ordering::Relaxed),
            active_crawls: self.active_crawls.load(Ordering::Relaxed),
            http_active_connections: self.http_active_connections.load(Ordering::Relaxed),
            http_max_connections: MAX_HTTP_CONNECTIONS as u64,
            fetch_total,
            fetch_http_total: self.fetch_http_total.load(Ordering::Relaxed),
            fetch_browser_total: self.fetch_browser_total.load(Ordering::Relaxed),
            fetch_success_total: self.fetch_success_total.load(Ordering::Relaxed),
            fetch_error_total: self.fetch_error_total.load(Ordering::Relaxed),
            fetch_duration_ms_total,
            fetch_avg_duration_ms,
            fetch_http_latency: self.fetch_http_duration.snapshot(),
            fetch_browser_latency: self.fetch_browser_duration.snapshot(),
            fetch_errors_by_reason: persisted.fetch_errors_by_reason,
            fetch_markdown_bytes_total: self.fetch_markdown_bytes_total.load(Ordering::Relaxed),
            crawl_total: self.crawl_total.load(Ordering::Relaxed),
            crawl_pages_total: self.crawl_pages_total.load(Ordering::Relaxed),
            crawl_stop_reasons: persisted.crawl_stop_reasons,
            mcp_tool_calls: persisted.mcp_tool_calls,
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_unauthorized_total: self.http_unauthorized_total.load(Ordering::Relaxed),
            http_forbidden_total: self.http_forbidden_total.load(Ordering::Relaxed),
            http_requests_by_route: persisted.http_requests_by_route,
        }
    }
}

pub struct FetchGuard<'a> {
    stats: &'a LocalStats,
    started: Instant,
}

impl FetchGuard<'_> {
    pub fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }
}

impl Drop for FetchGuard<'_> {
    fn drop(&mut self) {
        self.stats.in_flight_fetches.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct CrawlGuard<'a> {
    stats: &'a LocalStats,
}

impl Drop for CrawlGuard<'_> {
    fn drop(&mut self) {
        self.stats.active_crawls.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn write_counters_atomic(path: &Path, counters: &PersistedCounters) -> io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        compio::fs::create_dir_all(parent).await?;
    }
    let mut payload = serde_json::to_vec_pretty(counters).map_err(io::Error::other)?;
    payload.push(b'\n');

    let tmp_name = format!(".{STATS_FILE_NAME}.{}.tmp", std::process::id());
    let tmp_path = path.with_file_name(tmp_name);
    let mut file = compio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp_path)
        .await?;
    let (write_res, _) = file.write_all_at(payload, 0).await.into();
    write_res?;
    file.sync_all().await?;
    file.close().await?;
    compio::fs::rename(&tmp_path, path).await?;
    Ok(())
}

/// Serializable point-in-time snapshot of [`LocalStats`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StatsSnapshot {
    pub version: String,
    pub io_driver: String,
    pub browser: String,
    #[serde(default)]
    pub browser_available: bool,
    pub uptime_secs: u64,
    pub in_flight_fetches: u64,
    #[serde(default)]
    pub active_crawls: u64,
    #[serde(default)]
    pub http_active_connections: u64,
    #[serde(default)]
    pub http_max_connections: u64,
    pub fetch_total: u64,
    pub fetch_http_total: u64,
    pub fetch_browser_total: u64,
    pub fetch_success_total: u64,
    pub fetch_error_total: u64,
    pub fetch_duration_ms_total: u64,
    pub fetch_avg_duration_ms: f64,
    #[serde(default)]
    pub fetch_http_latency: HistogramSnapshot,
    #[serde(default)]
    pub fetch_browser_latency: HistogramSnapshot,
    #[serde(default)]
    pub fetch_errors_by_reason: BTreeMap<String, u64>,
    pub fetch_markdown_bytes_total: u64,
    pub crawl_total: u64,
    pub crawl_pages_total: u64,
    #[serde(default)]
    pub crawl_stop_reasons: BTreeMap<String, u64>,
    #[serde(default)]
    pub mcp_tool_calls: BTreeMap<String, u64>,
    pub http_requests_total: u64,
    pub http_unauthorized_total: u64,
    #[serde(default)]
    pub http_forbidden_total: u64,
    #[serde(default)]
    pub http_requests_by_route: BTreeMap<String, u64>,
}

impl StatsSnapshot {
    /// Formats the snapshot in Prometheus text exposition format (0.0.4).
    pub fn to_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        let _ = writeln!(
            out,
            concat!(
                "# HELP oxcrawl_local_build_info Build and runtime driver information.\n",
                "# TYPE oxcrawl_local_build_info gauge\n",
                "oxcrawl_local_build_info{{version=\"{}\",io_driver=\"{}\"}} 1\n",
                "# HELP oxcrawl_local_browser_available Whether a supported local Chromium-based browser is available (1=yes, 0=no).\n",
                "# TYPE oxcrawl_local_browser_available gauge\n",
                "oxcrawl_local_browser_available {}\n",
                "# HELP oxcrawl_local_uptime_seconds Process uptime in seconds.\n",
                "# TYPE oxcrawl_local_uptime_seconds gauge\n",
                "oxcrawl_local_uptime_seconds {}\n",
                "# HELP oxcrawl_local_fetches_in_flight Currently active page fetches.\n",
                "# TYPE oxcrawl_local_fetches_in_flight gauge\n",
                "oxcrawl_local_fetches_in_flight {}\n",
                "# HELP oxcrawl_local_crawls_active Currently active site crawls.\n",
                "# TYPE oxcrawl_local_crawls_active gauge\n",
                "oxcrawl_local_crawls_active {}\n",
                "# HELP oxcrawl_local_http_active_connections Currently active HTTP connections.\n",
                "# TYPE oxcrawl_local_http_active_connections gauge\n",
                "oxcrawl_local_http_active_connections {}\n",
                "# HELP oxcrawl_local_http_max_connections Configured maximum concurrent HTTP connections.\n",
                "# TYPE oxcrawl_local_http_max_connections gauge\n",
                "oxcrawl_local_http_max_connections {}\n",
                "# HELP oxcrawl_local_fetches_total Completed page fetches by mode.\n",
                "# TYPE oxcrawl_local_fetches_total counter\n",
                "oxcrawl_local_fetches_total{{mode=\"http\"}} {}\n",
                "oxcrawl_local_fetches_total{{mode=\"browser\"}} {}\n",
                "# HELP oxcrawl_local_fetch_results_total Completed page fetches by outcome.\n",
                "# TYPE oxcrawl_local_fetch_results_total counter\n",
                "oxcrawl_local_fetch_results_total{{outcome=\"success\"}} {}\n",
                "oxcrawl_local_fetch_results_total{{outcome=\"error\"}} {}\n",
                "# HELP oxcrawl_local_fetch_duration_milliseconds_total Cumulative page fetch duration in milliseconds.\n",
                "# TYPE oxcrawl_local_fetch_duration_milliseconds_total counter\n",
                "oxcrawl_local_fetch_duration_milliseconds_total {}\n",
                "# HELP oxcrawl_local_fetch_markdown_bytes_total Total Markdown bytes produced.\n",
                "# TYPE oxcrawl_local_fetch_markdown_bytes_total counter\n",
                "oxcrawl_local_fetch_markdown_bytes_total {}\n",
                "# HELP oxcrawl_local_crawls_total Total site crawls started.\n",
                "# TYPE oxcrawl_local_crawls_total counter\n",
                "oxcrawl_local_crawls_total {}\n",
                "# HELP oxcrawl_local_crawl_pages_total Total pages yielded by site crawls.\n",
                "# TYPE oxcrawl_local_crawl_pages_total counter\n",
                "oxcrawl_local_crawl_pages_total {}\n",
                "# HELP oxcrawl_local_http_requests_total Total HTTP requests handled.\n",
                "# TYPE oxcrawl_local_http_requests_total counter\n",
                "oxcrawl_local_http_requests_total {}\n",
                "# HELP oxcrawl_local_http_unauthorized_total Total HTTP requests rejected with 401.\n",
                "# TYPE oxcrawl_local_http_unauthorized_total counter\n",
                "oxcrawl_local_http_unauthorized_total {}\n",
                "# HELP oxcrawl_local_http_forbidden_total Total HTTP requests rejected with 403 (Host validation).\n",
                "# TYPE oxcrawl_local_http_forbidden_total counter\n",
                "oxcrawl_local_http_forbidden_total {}",
            ),
            escape_label(&self.version),
            escape_label(&self.io_driver),
            u8::from(self.browser_available),
            self.uptime_secs,
            self.in_flight_fetches,
            self.active_crawls,
            self.http_active_connections,
            self.http_max_connections,
            self.fetch_http_total,
            self.fetch_browser_total,
            self.fetch_success_total,
            self.fetch_error_total,
            self.fetch_duration_ms_total,
            self.fetch_markdown_bytes_total,
            self.crawl_total,
            self.crawl_pages_total,
            self.http_requests_total,
            self.http_unauthorized_total,
            self.http_forbidden_total,
        );

        let _ = writeln!(
            out,
            "# HELP oxcrawl_local_fetch_duration_seconds Page fetch duration distribution in seconds by mode.\n# TYPE oxcrawl_local_fetch_duration_seconds histogram"
        );
        self.fetch_http_latency.write_prometheus(&mut out, "http");
        self.fetch_browser_latency
            .write_prometheus(&mut out, "browser");

        let _ = writeln!(
            out,
            "# HELP oxcrawl_local_fetch_errors_total Failed page fetches by normalized reason.\n# TYPE oxcrawl_local_fetch_errors_total counter"
        );
        for reason in FailureReason::ALL {
            let count = self
                .fetch_errors_by_reason
                .get(reason.as_str())
                .copied()
                .unwrap_or(0);
            let _ = writeln!(
                out,
                "oxcrawl_local_fetch_errors_total{{reason=\"{}\"}} {count}",
                reason.as_str()
            );
        }

        let _ = writeln!(
            out,
            "# HELP oxcrawl_local_crawl_stop_reasons_total Completed site crawls by stop reason.\n# TYPE oxcrawl_local_crawl_stop_reasons_total counter"
        );
        for reason in CrawlStopReason::ALL {
            let count = self
                .crawl_stop_reasons
                .get(reason.as_str())
                .copied()
                .unwrap_or(0);
            let _ = writeln!(
                out,
                "oxcrawl_local_crawl_stop_reasons_total{{reason=\"{}\"}} {count}",
                reason.as_str()
            );
        }

        let _ = writeln!(
            out,
            "# HELP oxcrawl_local_mcp_tool_calls_total MCP tool invocations by tool name and outcome.\n# TYPE oxcrawl_local_mcp_tool_calls_total counter"
        );
        for tool in McpTool::ALL {
            for outcome in ["ok", "error"] {
                let key = format!("{}:{outcome}", tool.as_str());
                let count = self.mcp_tool_calls.get(&key).copied().unwrap_or(0);
                let _ = writeln!(
                    out,
                    "oxcrawl_local_mcp_tool_calls_total{{tool=\"{}\",outcome=\"{outcome}\"}} {count}",
                    tool.as_str()
                );
            }
        }

        let _ = writeln!(
            out,
            "# HELP oxcrawl_local_http_requests_by_route_total HTTP requests by route and status class.\n# TYPE oxcrawl_local_http_requests_by_route_total counter"
        );
        for route in HttpRoute::ALL {
            for class in StatusClass::ALL {
                let key = format!("{}:{}", route.as_str(), class.as_str());
                let count = self.http_requests_by_route.get(&key).copied().unwrap_or(0);
                if count > 0 || matches!(route, HttpRoute::Mcp) {
                    let _ = writeln!(
                        out,
                        "oxcrawl_local_http_requests_by_route_total{{route=\"{}\",status_class=\"{}\"}} {count}",
                        route.as_str(),
                        class.as_str()
                    );
                }
            }
        }

        out
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stats_track_fetches_histograms_errors_and_render_prometheus() {
        let stats = LocalStats::new();
        {
            let guard = stats.start_fetch();
            assert_eq!(
                stats.snapshot("polling", "none".into()).in_flight_fetches,
                1
            );
            let page = LocalPage {
                url: "https://example.com".into(),
                final_url: "https://example.com".into(),
                success: true,
                status_code: Some(200),
                markdown: "# Hello".into(),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
                timing: None,
            };
            stats.record_fetch(LocalFetchMode::Http, &page, guard.elapsed_ms().max(42));
        }
        let timeout_page = LocalPage {
            url: "https://slow.example".into(),
            final_url: "https://slow.example".into(),
            success: false,
            status_code: None,
            markdown: String::new(),
            failure_code: Some("fetch_failed".into()),
            failure_stage: Some("acquisition".into()),
            message: "page fetch timed out".into(),
            timing: None,
        };
        stats.record_fetch(LocalFetchMode::Browser, &timeout_page, 3_000);
        {
            let _crawl = stats.start_crawl();
            assert_eq!(stats.snapshot("polling", "none".into()).active_crawls, 1);
            stats.record_crawl_page();
            stats.record_crawl_finish("max_pages");
        }
        stats.record_mcp_tool_call(McpTool::FetchPage, true);
        stats.record_mcp_tool_call(McpTool::CrawlSite, false);
        stats.record_http_request();
        stats.record_http_response(HttpRoute::Mcp, 403);
        let snap = stats.snapshot("polling", "chromium /usr/local/bin/chromium".into());
        assert_eq!(snap.in_flight_fetches, 0);
        assert_eq!(snap.active_crawls, 0);
        assert!(snap.browser_available);
        assert_eq!(snap.fetch_total, 2);
        assert_eq!(snap.fetch_http_total, 1);
        assert_eq!(snap.fetch_browser_total, 1);
        assert_eq!(snap.fetch_success_total, 1);
        assert_eq!(snap.fetch_error_total, 1);
        assert_eq!(snap.fetch_markdown_bytes_total, 7);
        assert_eq!(snap.fetch_http_latency.count, 1);
        assert_eq!(snap.fetch_http_latency.p50_ms, 50);
        assert_eq!(snap.fetch_browser_latency.count, 1);
        assert_eq!(snap.fetch_browser_latency.p95_ms, 5_000);
        assert_eq!(snap.fetch_errors_by_reason.get("timeout"), Some(&1));
        assert_eq!(snap.crawl_total, 1);
        assert_eq!(snap.crawl_pages_total, 1);
        assert_eq!(snap.crawl_stop_reasons.get("max_pages"), Some(&1));
        assert_eq!(snap.http_forbidden_total, 1);
        let prom = snap.to_prometheus();
        assert!(prom.contains("oxcrawl_local_build_info{version="));
        assert!(prom.contains("oxcrawl_local_browser_available 1\n"));
        assert!(prom.contains("oxcrawl_local_fetches_total{mode=\"http\"} 1\n"));
        assert!(prom.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 1\n"));
        assert!(prom.contains("oxcrawl_local_fetch_errors_total{reason=\"timeout\"} 1\n"));
        assert!(prom.contains("oxcrawl_local_fetch_duration_seconds_count{mode=\"http\"} 1\n"));
        assert!(prom.contains("oxcrawl_local_fetch_duration_seconds_count{mode=\"browser\"} 1\n"));
        assert!(prom.contains("oxcrawl_local_crawl_stop_reasons_total{reason=\"max_pages\"} 1\n"));
        assert!(prom.contains(
            "oxcrawl_local_mcp_tool_calls_total{tool=\"fetch_page\",outcome=\"ok\"} 1\n"
        ));
        assert!(prom.contains(
            "oxcrawl_local_mcp_tool_calls_total{tool=\"crawl_site\",outcome=\"error\"} 1\n"
        ));
        assert!(prom.contains("oxcrawl_local_http_forbidden_total 1\n"));
        assert!(prom.contains(
            "oxcrawl_local_http_requests_by_route_total{route=\"mcp\",status_class=\"4xx\"} 1\n"
        ));
    }

    fn unique_test_dir(label: &str) -> PathBuf {
        use std::sync::atomic::AtomicU64;
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "oxcrawl-local-stats-{label}-{}-{id}",
            std::process::id()
        ))
    }

    fn sample_page(success: bool, markdown: &str) -> LocalPage {
        LocalPage {
            url: "https://example.com".into(),
            final_url: "https://example.com".into(),
            success,
            status_code: if success { Some(200) } else { Some(502) },
            markdown: markdown.into(),
            failure_code: if success {
                None
            } else {
                Some("http_status".into())
            },
            failure_stage: if success { None } else { Some("http".into()) },
            message: String::new(),
            timing: None,
        }
    }

    #[test]
    fn persisted_counters_survive_restart_and_reset_process_gauges() {
        let dir = unique_test_dir("restart");
        let _ = std::fs::remove_dir_all(&dir);
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let stats = LocalStats::load_or_new(&dir).await;
            let _in_flight = stats.start_fetch();
            assert_eq!(
                stats.snapshot("polling", "none".into()).in_flight_fetches,
                1
            );
            stats.record_fetch(LocalFetchMode::Http, &sample_page(true, "# Hello"), 25);
            stats.record_fetch(LocalFetchMode::Http, &sample_page(false, ""), 15);
            stats.record_fetch(
                LocalFetchMode::Browser,
                &sample_page(true, "## Rendered"),
                110,
            );
            stats.record_crawl_start();
            stats.record_crawl_page();
            stats.record_crawl_page();
            stats.record_crawl_finish("frontier_empty");
            stats.record_mcp_tool_call(McpTool::FetchPage, true);
            stats.record_http_request();
            stats.record_http_request();
            stats.record_http_unauthorized();
            stats.record_http_response(HttpRoute::Mcp, 403);
            stats.flush().await.unwrap();
            drop(_in_flight);
            drop(stats);

            let restored = LocalStats::load_or_new(&dir).await;
            let snap = restored.snapshot("polling", "none".into());
            assert_eq!(snap.in_flight_fetches, 0);
            assert_eq!(snap.fetch_total, 3);
            assert_eq!(snap.fetch_http_total, 2);
            assert_eq!(snap.fetch_browser_total, 1);
            assert_eq!(snap.fetch_success_total, 2);
            assert_eq!(snap.fetch_error_total, 1);
            assert_eq!(snap.fetch_duration_ms_total, 150);
            assert_eq!(snap.fetch_avg_duration_ms, 50.0);
            assert_eq!(snap.fetch_http_latency.count, 2);
            assert_eq!(snap.fetch_browser_latency.count, 1);
            assert_eq!(snap.fetch_errors_by_reason.get("http_status"), Some(&1));
            assert_eq!(snap.fetch_markdown_bytes_total, 7 + 11);
            assert_eq!(snap.crawl_total, 1);
            assert_eq!(snap.crawl_pages_total, 2);
            assert_eq!(snap.crawl_stop_reasons.get("frontier_empty"), Some(&1));
            assert_eq!(snap.mcp_tool_calls.get("fetch_page:ok"), Some(&1));
            assert_eq!(snap.http_requests_total, 2);
            assert_eq!(snap.http_unauthorized_total, 1);
            assert_eq!(snap.http_forbidden_total, 1);

            let prom = snap.to_prometheus();
            assert!(prom.contains("oxcrawl_local_fetches_in_flight 0\n"));
            assert!(prom.contains("oxcrawl_local_fetches_total{mode=\"http\"} 2\n"));
            assert!(prom.contains("oxcrawl_local_fetches_total{mode=\"browser\"} 1\n"));
            assert!(prom.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 2\n"));
            assert!(prom.contains("oxcrawl_local_fetch_results_total{outcome=\"error\"} 1\n"));
            assert!(prom.contains("oxcrawl_local_fetch_duration_milliseconds_total 150\n"));
            assert!(prom.contains("oxcrawl_local_fetch_markdown_bytes_total 18\n"));
            assert!(prom.contains("oxcrawl_local_crawls_total 1\n"));
            assert!(prom.contains("oxcrawl_local_crawl_pages_total 2\n"));
            assert!(prom.contains("oxcrawl_local_http_requests_total 2\n"));
            assert!(prom.contains("oxcrawl_local_http_unauthorized_total 1\n"));
            assert!(prom.contains("oxcrawl_local_http_forbidden_total 1\n"));

            // New activity increments from the restored totals.
            restored.record_fetch(LocalFetchMode::Http, &sample_page(true, "more"), 50);
            restored.flush().await.unwrap();
            let after = restored.snapshot("polling", "none".into());
            assert_eq!(after.fetch_total, 4);
            assert_eq!(after.fetch_http_total, 3);
            assert_eq!(after.fetch_success_total, 3);
            assert_eq!(after.fetch_duration_ms_total, 200);
            assert_eq!(after.fetch_markdown_bytes_total, 22);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_stats_json_without_new_fields_deserializes_cleanly() {
        let legacy = r#"{
            "schema_version": 1,
            "fetch_total": 10,
            "fetch_http_total": 8,
            "fetch_browser_total": 2,
            "fetch_success_total": 9,
            "fetch_error_total": 1,
            "fetch_duration_ms_total": 1200,
            "fetch_markdown_bytes_total": 4096,
            "crawl_total": 1,
            "crawl_pages_total": 5,
            "http_requests_total": 20,
            "http_unauthorized_total": 2
        }"#;
        let parsed: PersistedCounters = serde_json::from_str(legacy).unwrap();
        assert_eq!(parsed.fetch_total, 10);
        assert_eq!(parsed.http_forbidden_total, 0);
        assert_eq!(parsed.fetch_http_duration.count, 0);
        assert!(parsed.fetch_errors_by_reason.is_empty());
    }

    #[test]
    fn corrupt_stats_file_starts_from_zero_and_recovers() {
        let dir = unique_test_dir("corrupt");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(STATS_FILE_NAME), "{not valid json").unwrap();

        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let stats = LocalStats::load_or_new(&dir).await;
            assert_eq!(stats.snapshot("polling", "none".into()).fetch_total, 0);
            stats.record_http_request();
            stats.flush().await.unwrap();
            drop(stats);

            let reloaded = LocalStats::load_or_new(&dir).await;
            assert_eq!(
                reloaded
                    .snapshot("polling", "none".into())
                    .http_requests_total,
                1
            );
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn background_persister_flushes_dirty_counters() {
        let dir = unique_test_dir("bg-flush");
        let _ = std::fs::remove_dir_all(&dir);
        let runtime = compio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let stats = LocalStats::load_or_new(&dir).await;
            stats.record_fetch(LocalFetchMode::Http, &sample_page(true, "hi"), 10);
            oxcrawl_async::time::sleep(PERSIST_FLUSH_INTERVAL + Duration::from_millis(250)).await;
            drop(stats);

            let reloaded = LocalStats::load_or_new(&dir).await;
            let snap = reloaded.snapshot("polling", "none".into());
            assert_eq!(snap.fetch_total, 1);
            assert_eq!(snap.fetch_markdown_bytes_total, 2);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }
}
