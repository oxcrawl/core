//! Bounded in-memory ring buffer of recent fetch and crawl timing traces.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{CrawlTimingSummary, LocalFetchMode, LocalPage, PageTiming};

/// Maximum number of recent fetch/crawl traces retained in memory.
pub const MAX_RECENT_TRACES: usize = 100;

/// Maximum per-page timing summaries retained inside one crawl/batch trace.
const MAX_TRACE_PAGES: usize = 500;

/// Lightweight per-page trace summary (omits Markdown body to bound memory).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PageTraceSummary {
    pub url: String,
    pub final_url: String,
    pub depth: u32,
    pub started_offset_ms: f64,
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    pub markdown_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<PageTiming>,
}

/// Detailed crawl/batch breakdown attached to a [`TraceRecord`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CrawlTraceDetail {
    pub summary: CrawlTimingSummary,
    pub pages: Vec<PageTraceSummary>,
}

/// One recorded fetch, batch fetch, or site crawl trace.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TraceRecord {
    pub id: u64,
    /// `"fetch"`, `"batch"`, or `"crawl"`.
    pub kind: String,
    /// `"web"`, `"mcp"`, or `"cli"`.
    pub source: String,
    pub started_at_unix_ms: u64,
    pub url: String,
    pub mode: String,
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    pub total_ms: f64,
    pub pages_total: usize,
    pub pages_succeeded: usize,
    pub pages_failed: usize,
    pub response_bytes: usize,
    pub markdown_bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timing: Option<PageTiming>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crawl_detail: Option<CrawlTraceDetail>,
}

/// Thread-safe bounded ring buffer of recent [`TraceRecord`] entries.
pub struct TraceHistory {
    next_id: AtomicU64,
    records: Mutex<VecDeque<TraceRecord>>,
}

impl Default for TraceHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceHistory {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            records: Mutex::new(VecDeque::with_capacity(MAX_RECENT_TRACES)),
        }
    }

    pub fn push(&self, mut record: TraceRecord) {
        record.id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.records.lock().expect("trace history lock");
        if guard.len() >= MAX_RECENT_TRACES {
            guard.pop_front();
        }
        guard.push_back(record);
    }

    pub fn record_single_fetch(
        &self,
        source: &str,
        mode: LocalFetchMode,
        page: &LocalPage,
        duration_ms: f64,
        started_at_unix_ms: u64,
    ) {
        let mode_str = match mode {
            LocalFetchMode::Http => "http",
            LocalFetchMode::Browser => "browser",
        };
        let response_bytes = page
            .timing
            .as_ref()
            .map(|timing| timing.response_bytes)
            .unwrap_or(0);
        let total_ms = page
            .timing
            .as_ref()
            .map(|timing| timing.total_ms)
            .unwrap_or(duration_ms);
        self.push(TraceRecord {
            id: 0,
            kind: "fetch".to_owned(),
            source: source.to_owned(),
            started_at_unix_ms,
            url: page.url.clone(),
            mode: mode_str.to_owned(),
            success: page.success,
            status_code: page.status_code,
            total_ms,
            pages_total: 1,
            pages_succeeded: usize::from(page.success),
            pages_failed: usize::from(!page.success),
            response_bytes,
            markdown_bytes: page.markdown.len(),
            stop_reason: None,
            failure_code: page.failure_code.clone(),
            message: (!page.message.is_empty()).then(|| page.message.clone()),
            timing: page.timing.clone(),
            crawl_detail: None,
        });
    }

    pub fn record_batch_fetch(
        &self,
        source: &str,
        mode: LocalFetchMode,
        pages: &[LocalPage],
        total_ms: f64,
        started_at_unix_ms: u64,
    ) {
        let mode_str = match mode {
            LocalFetchMode::Http => "http",
            LocalFetchMode::Browser => "browser",
        };
        let pages_total = pages.len();
        let pages_succeeded = pages.iter().filter(|page| page.success).count();
        let pages_failed = pages_total.saturating_sub(pages_succeeded);
        let response_bytes = pages
            .iter()
            .map(|page| {
                page.timing
                    .as_ref()
                    .map(|timing| timing.response_bytes)
                    .unwrap_or(0)
            })
            .sum();
        let markdown_bytes = pages.iter().map(|page| page.markdown.len()).sum();
        let first_url = pages
            .first()
            .map(|page| page.url.clone())
            .unwrap_or_default();
        let summaries = pages
            .iter()
            .take(MAX_TRACE_PAGES)
            .map(|page| PageTraceSummary {
                url: page.url.clone(),
                final_url: page.final_url.clone(),
                depth: 0,
                started_offset_ms: 0.0,
                success: page.success,
                status_code: page.status_code,
                failure_code: page.failure_code.clone(),
                message: page.message.clone(),
                markdown_bytes: page.markdown.len(),
                timing: page.timing.clone(),
            })
            .collect();
        self.push(TraceRecord {
            id: 0,
            kind: "batch".to_owned(),
            source: source.to_owned(),
            started_at_unix_ms,
            url: first_url,
            mode: mode_str.to_owned(),
            success: pages_failed == 0 && pages_total > 0,
            status_code: None,
            total_ms,
            pages_total,
            pages_succeeded,
            pages_failed,
            response_bytes,
            markdown_bytes,
            stop_reason: None,
            failure_code: None,
            message: None,
            timing: None,
            crawl_detail: Some(CrawlTraceDetail {
                summary: CrawlTimingSummary {
                    total_ms,
                    sitemap_ms: 0.0,
                    sitemap_urls_found: 0,
                    pages_total,
                    pages_succeeded,
                    pages_failed,
                    upgraded_to_browser: 0,
                },
                pages: summaries,
            }),
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_crawl(
        &self,
        source: &str,
        url: &str,
        mode: &str,
        seed_success: bool,
        stop_reason: &str,
        summary: CrawlTimingSummary,
        pages: Vec<PageTraceSummary>,
        started_at_unix_ms: u64,
    ) {
        let response_bytes = pages
            .iter()
            .map(|page| {
                page.timing
                    .as_ref()
                    .map(|timing| timing.response_bytes)
                    .unwrap_or(0)
            })
            .sum();
        let markdown_bytes = pages.iter().map(|page| page.markdown_bytes).sum();
        let mut bounded_pages = pages;
        bounded_pages.truncate(MAX_TRACE_PAGES);
        self.push(TraceRecord {
            id: 0,
            kind: "crawl".to_owned(),
            source: source.to_owned(),
            started_at_unix_ms,
            url: url.to_owned(),
            mode: mode.to_owned(),
            success: seed_success,
            status_code: bounded_pages.first().and_then(|page| page.status_code),
            total_ms: summary.total_ms,
            pages_total: summary.pages_total,
            pages_succeeded: summary.pages_succeeded,
            pages_failed: summary.pages_failed,
            response_bytes,
            markdown_bytes,
            stop_reason: Some(stop_reason.to_owned()),
            failure_code: None,
            message: None,
            timing: None,
            crawl_detail: Some(CrawlTraceDetail {
                summary,
                pages: bounded_pages,
            }),
        });
    }

    /// Returns recent trace records ordered newest first.
    pub fn snapshot(&self) -> Vec<TraceRecord> {
        let guard = self.records.lock().expect("trace history lock");
        guard.iter().rev().cloned().collect()
    }

    /// Clears all retained in-memory trace records.
    pub fn clear(&self) {
        let mut guard = self.records.lock().expect("trace history lock");
        guard.clear();
    }
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_is_bounded_and_returns_newest_first() {
        let history = TraceHistory::new();
        for idx in 0..(MAX_RECENT_TRACES + 25) {
            let page = LocalPage {
                url: format!("https://example.com/{idx}"),
                final_url: format!("https://example.com/{idx}"),
                success: true,
                status_code: Some(200),
                markdown: "ok".into(),
                failure_code: None,
                failure_stage: None,
                message: String::new(),
                timing: None,
            };
            history.record_single_fetch("web", LocalFetchMode::Http, &page, 12.5, idx as u64);
        }
        let records = history.snapshot();
        assert_eq!(records.len(), MAX_RECENT_TRACES);
        assert_eq!(
            records[0].url,
            format!("https://example.com/{}", MAX_RECENT_TRACES + 24)
        );
        assert_eq!(records[MAX_RECENT_TRACES - 1].url, "https://example.com/25");
        history.clear();
        assert!(history.snapshot().is_empty());
    }
}
