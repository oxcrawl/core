//! Runtime statistics and observability snapshots for `oxcrawl-local`.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use compio::io::AsyncWriteAtExt;

use crate::{LocalFetchMode, LocalPage};

/// Filename inside the data directory used to persist cumulative counters.
pub const STATS_FILE_NAME: &str = "stats.json";

/// Maximum buffering window before dirty runtime counters are flushed to disk.
///
/// Graceful shutdown (`SIGINT`/`SIGTERM`) performs an immediate final flush.
/// On an unclean shutdown (such as `SIGKILL` or power loss), at most this
/// duration of recent counter updates can be lost.
pub const PERSIST_FLUSH_INTERVAL: Duration = Duration::from_secs(1);

const PERSISTED_SCHEMA_VERSION: u32 = 1;

fn persisted_schema_version() -> u32 {
    PERSISTED_SCHEMA_VERSION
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
        Self {
            started_at: Instant::now(),
            in_flight_fetches: AtomicU64::new(0),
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
            persistence: path.map(StatsPersistence::new),
        }
    }

    /// Loads persisted cumulative counters from `<data_dir>/stats.json` if
    /// present, starts a background flusher on the current compio runtime, and
    /// returns the initialized [`LocalStats`].
    ///
    /// Process-scoped gauges (`uptime_secs`, `in_flight_fetches`) always start
    /// at zero. A missing or unreadable stats file starts from zero with a
    /// warning log rather than failing startup.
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

    pub fn start_fetch(&self) -> FetchGuard<'_> {
        self.in_flight_fetches.fetch_add(1, Ordering::Relaxed);
        FetchGuard {
            stats: self,
            started: Instant::now(),
        }
    }

    pub fn record_fetch(&self, mode: LocalFetchMode, page: &LocalPage, duration_ms: u64) {
        self.fetch_total.fetch_add(1, Ordering::Relaxed);
        match mode {
            LocalFetchMode::Http => {
                self.fetch_http_total.fetch_add(1, Ordering::Relaxed);
            }
            LocalFetchMode::Browser => {
                self.fetch_browser_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        if page.success {
            self.fetch_success_total.fetch_add(1, Ordering::Relaxed);
        } else {
            self.fetch_error_total.fetch_add(1, Ordering::Relaxed);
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

    pub fn record_http_request(&self) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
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
        StatsSnapshot {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            io_driver: io_driver.to_owned(),
            browser,
            uptime_secs: self.uptime_secs(),
            in_flight_fetches: self.in_flight_fetches.load(Ordering::Relaxed),
            fetch_total,
            fetch_http_total: self.fetch_http_total.load(Ordering::Relaxed),
            fetch_browser_total: self.fetch_browser_total.load(Ordering::Relaxed),
            fetch_success_total: self.fetch_success_total.load(Ordering::Relaxed),
            fetch_error_total: self.fetch_error_total.load(Ordering::Relaxed),
            fetch_duration_ms_total,
            fetch_avg_duration_ms,
            fetch_markdown_bytes_total: self.fetch_markdown_bytes_total.load(Ordering::Relaxed),
            crawl_total: self.crawl_total.load(Ordering::Relaxed),
            crawl_pages_total: self.crawl_pages_total.load(Ordering::Relaxed),
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_unauthorized_total: self.http_unauthorized_total.load(Ordering::Relaxed),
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
#[derive(Debug, Clone, serde::Serialize)]
pub struct StatsSnapshot {
    pub version: String,
    pub io_driver: String,
    pub browser: String,
    pub uptime_secs: u64,
    pub in_flight_fetches: u64,
    pub fetch_total: u64,
    pub fetch_http_total: u64,
    pub fetch_browser_total: u64,
    pub fetch_success_total: u64,
    pub fetch_error_total: u64,
    pub fetch_duration_ms_total: u64,
    pub fetch_avg_duration_ms: f64,
    pub fetch_markdown_bytes_total: u64,
    pub crawl_total: u64,
    pub crawl_pages_total: u64,
    pub http_requests_total: u64,
    pub http_unauthorized_total: u64,
}

impl StatsSnapshot {
    /// Formats the snapshot in Prometheus text exposition format (0.0.4).
    pub fn to_prometheus(&self) -> String {
        format!(
            concat!(
                "# HELP oxcrawl_local_uptime_seconds Process uptime in seconds.\n",
                "# TYPE oxcrawl_local_uptime_seconds gauge\n",
                "oxcrawl_local_uptime_seconds {}\n",
                "# HELP oxcrawl_local_fetches_in_flight Currently active page fetches.\n",
                "# TYPE oxcrawl_local_fetches_in_flight gauge\n",
                "oxcrawl_local_fetches_in_flight {}\n",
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
            ),
            self.uptime_secs,
            self.in_flight_fetches,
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
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stats_track_fetches_and_render_prometheus() {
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
            };
            stats.record_fetch(LocalFetchMode::Http, &page, guard.elapsed_ms().max(12));
        }
        stats.record_crawl_start();
        stats.record_crawl_page();
        stats.record_http_request();
        let snap = stats.snapshot("polling", "chromium /usr/local/bin/chromium".into());
        assert_eq!(snap.in_flight_fetches, 0);
        assert_eq!(snap.fetch_total, 1);
        assert_eq!(snap.fetch_http_total, 1);
        assert_eq!(snap.fetch_success_total, 1);
        assert_eq!(snap.fetch_markdown_bytes_total, 7);
        assert_eq!(snap.crawl_total, 1);
        assert_eq!(snap.crawl_pages_total, 1);
        let prom = snap.to_prometheus();
        assert!(prom.contains("oxcrawl_local_fetches_total{mode=\"http\"} 1"));
        assert!(prom.contains("oxcrawl_local_fetch_results_total{outcome=\"success\"} 1"));
        assert!(prom.contains("oxcrawl_local_http_requests_total 1"));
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
                Some("http_error".into())
            },
            failure_stage: if success { None } else { Some("fetch".into()) },
            message: String::new(),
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
            stats.record_http_request();
            stats.record_http_request();
            stats.record_http_unauthorized();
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
            assert_eq!(snap.fetch_markdown_bytes_total, 7 + 11);
            assert_eq!(snap.crawl_total, 1);
            assert_eq!(snap.crawl_pages_total, 2);
            assert_eq!(snap.http_requests_total, 2);
            assert_eq!(snap.http_unauthorized_total, 1);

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
