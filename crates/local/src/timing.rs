//! Per-stage timing instrumentation and live progress events for `oxcrawl-local`.

use std::time::{Duration, Instant};

use schemars::JsonSchema;

/// Bounded progress event channel for streaming live stage timings.
pub type ProgressTx = tokio::sync::mpsc::Sender<ProgressEvent>;

/// Converts a duration to milliseconds rounded to 0.1 ms.
pub fn duration_ms(duration: Duration) -> f64 {
    ((duration.as_secs_f64() * 1_000.0) * 10.0).round() / 10.0
}

/// Elapsed time since `started`, in milliseconds rounded to 0.1 ms.
pub fn elapsed_ms(started: Instant) -> f64 {
    duration_ms(started.elapsed())
}

/// Timing breakdown for one HTTP request/response hop (including redirect hops).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, JsonSchema)]
pub struct HttpHopTiming {
    pub url: String,
    pub status: u16,
    pub tcp_connect_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_handshake_ms: Option<f64>,
    pub request_write_ms: f64,
    pub ttfb_ms: f64,
    pub body_read_ms: f64,
    pub body_bytes: usize,
    pub total_ms: f64,
}

/// Complete per-stage timing breakdown for one fetched page.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize, JsonSchema)]
pub struct PageTiming {
    /// `"http"`, `"browser"`, or `"http->browser"` (auto-upgraded crawl page).
    pub mode: String,
    pub total_ms: f64,
    #[serde(default)]
    pub queue_wait_ms: f64,
    /// Sum of DNS + TCP connect durations across HTTP hops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp_connect_ms: Option<f64>,
    /// Sum of TLS handshake durations across HTTPS hops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_handshake_ms: Option<f64>,
    /// Sum of HTTP request write durations across hops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_write_ms: Option<f64>,
    /// Sum of time-to-first-headers durations across hops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttfb_ms: Option<f64>,
    /// Sum of response body download durations across hops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_read_ms: Option<f64>,
    #[serde(default)]
    pub redirect_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hops: Vec<HttpHopTiming>,
    /// Browser process launch + wait for DevTools port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser_launch_ms: Option<f64>,
    /// CDP target creation + WebSocket handshake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_create_ms: Option<f64>,
    /// CDP Page.navigate until Page.loadEventFired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_load_ms: Option<f64>,
    /// CDP Runtime.evaluate to read outerHTML.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dom_eval_ms: Option<f64>,
    /// HTML-to-Markdown conversion and link extraction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub html_parse_ms: Option<f64>,
    #[serde(default)]
    pub response_bytes: usize,
    #[serde(default)]
    pub markdown_bytes: usize,
    #[serde(default)]
    pub links_found: usize,
    #[serde(default, skip_serializing_if = "is_false")]
    pub upgraded_from_http: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_http_ms: Option<f64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl PageTiming {
    pub fn from_http_hops(
        hops: Vec<HttpHopTiming>,
        html_parse_ms: Option<f64>,
        response_bytes: usize,
        markdown_bytes: usize,
        links_found: usize,
        total_ms: f64,
    ) -> Self {
        let mut tcp = 0.0;
        let mut tls_sum = 0.0;
        let mut has_tls = false;
        let mut write = 0.0;
        let mut ttfb = 0.0;
        let mut body = 0.0;
        for hop in &hops {
            tcp += hop.tcp_connect_ms;
            if let Some(tls) = hop.tls_handshake_ms {
                tls_sum += tls;
                has_tls = true;
            }
            write += hop.request_write_ms;
            ttfb += hop.ttfb_ms;
            body += hop.body_read_ms;
        }
        let redirect_count = hops.len().saturating_sub(1) as u32;
        Self {
            mode: "http".to_owned(),
            total_ms,
            queue_wait_ms: 0.0,
            tcp_connect_ms: (!hops.is_empty()).then(|| round_tenths(tcp)),
            tls_handshake_ms: has_tls.then(|| round_tenths(tls_sum)),
            request_write_ms: (!hops.is_empty()).then(|| round_tenths(write)),
            ttfb_ms: (!hops.is_empty()).then(|| round_tenths(ttfb)),
            body_read_ms: (!hops.is_empty()).then(|| round_tenths(body)),
            redirect_count,
            hops,
            browser_launch_ms: None,
            target_create_ms: None,
            page_load_ms: None,
            dom_eval_ms: None,
            html_parse_ms,
            response_bytes,
            markdown_bytes,
            links_found,
            upgraded_from_http: false,
            initial_http_ms: None,
        }
    }
}

pub fn round_tenths(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

/// Summary timing metadata for a completed site crawl.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize, JsonSchema)]
pub struct CrawlTimingSummary {
    pub total_ms: f64,
    #[serde(default)]
    pub sitemap_ms: f64,
    #[serde(default)]
    pub sitemap_urls_found: usize,
    #[serde(default)]
    pub pages_total: usize,
    #[serde(default)]
    pub pages_succeeded: usize,
    #[serde(default)]
    pub pages_failed: usize,
    #[serde(default)]
    pub upgraded_to_browser: usize,
}

/// Live progress event emitted during a fetch or crawl.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ProgressEvent {
    pub url: String,
    pub stage: String,
    pub elapsed_ms: f64,
    pub stage_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Best-effort non-blocking emission of a live progress event.
pub fn emit_stage(
    tx: Option<&ProgressTx>,
    url: &str,
    stage: &str,
    started: Instant,
    stage_ms: f64,
    detail: Option<String>,
) {
    let Some(tx) = tx else {
        return;
    };
    let _ = tx.try_send(ProgressEvent {
        url: url.to_owned(),
        stage: stage.to_owned(),
        elapsed_ms: elapsed_ms(started),
        stage_ms,
        detail,
    });
}
