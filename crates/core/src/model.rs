use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarkdownBody {
    pub raw: String,
    pub fit: String,
}

impl std::fmt::Display for MarkdownBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.raw)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LinkSet {
    pub internal: Vec<Link>,
    pub external: Vec<Link>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Link {
    pub href: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MediaSet {
    pub images: Vec<MediaItem>,
    pub videos: Vec<MediaItem>,
    pub audios: Vec<MediaItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaItem {
    pub src: String,
    pub alt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TableData {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

/// One page after fetch plus HTML processing and optional extraction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrawlResult {
    pub url: String,
    pub final_url: String,
    pub html: String,
    pub cleaned_html: String,
    pub fit_html: String,
    pub markdown: MarkdownBody,
    pub links: LinkSet,
    pub media: MediaSet,
    pub metadata: BTreeMap<String, String>,
    pub tables: Vec<TableData>,
    pub extracted: Option<serde_json::Value>,
    pub success: bool,
    pub status_code: Option<u16>,
    pub error_message: String,
    pub response_headers: Vec<(String, String)>,
    pub cache_status: CacheStatus,
    pub screenshot: Option<Vec<u8>>,
    pub pdf: Option<Vec<u8>>,
    pub head_fingerprint: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub depth: u32,
    pub score: f64,
    pub early_links: Vec<String>,
    pub js_result: Option<String>,
    pub fetch_us: u128,
    pub process_us: u128,
}

impl CrawlResult {
    pub fn failure(url: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            final_url: String::new(),
            html: String::new(),
            cleaned_html: String::new(),
            fit_html: String::new(),
            markdown: MarkdownBody::default(),
            links: LinkSet::default(),
            media: MediaSet::default(),
            metadata: BTreeMap::new(),
            tables: Vec::new(),
            extracted: None,
            success: false,
            status_code: None,
            error_message: message.into(),
            response_headers: Vec::new(),
            cache_status: CacheStatus::Miss,
            screenshot: None,
            pdf: None,
            head_fingerprint: 0,
            etag: None,
            last_modified: None,
            depth: 0,
            score: 0.0,
            early_links: Vec::new(),
            js_result: None,
            fetch_us: 0,
            process_us: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheStatus {
    #[default]
    Miss,
    Hit,
    HitValidated,
    Bypassed,
}

/// Bytes the fetcher returns before HTML processing.
#[derive(Debug, Clone)]
pub struct FetchedPage {
    pub url: String,
    pub final_url: String,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub early_links: Vec<String>,
    pub screenshot: Option<Vec<u8>>,
    pub pdf: Option<Vec<u8>>,
    pub js_result: Option<String>,
}

impl FetchedPage {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// HTML processor output. Extraction reads this, the pipeline copies it into `CrawlResult`.
#[derive(Debug, Clone, Default)]
pub struct ProcessedPage {
    pub cleaned_html: String,
    pub fit_html: String,
    pub markdown: MarkdownBody,
    pub links: LinkSet,
    pub media: MediaSet,
    pub metadata: BTreeMap<String, String>,
    pub tables: Vec<TableData>,
    pub plain_text: String,
}

#[derive(Debug, Clone)]
pub struct CachedPage {
    pub result: CrawlResult,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub head_fingerprint: u64,
}

pub fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

pub fn redirect_location(status: u16, headers: &[(String, String)], base: &str) -> Option<String> {
    if !matches!(status, 301 | 302 | 303 | 307 | 308) {
        return None;
    }
    let loc = header_value(headers, "location")?;
    let base = url::Url::parse(base).ok()?;
    base.join(loc.trim()).ok().map(|u| u.to_string())
}

/// Classify obvious interstitials. This is status and marker matching, not a bypass.
pub fn block_reason(status: u16, body: &[u8]) -> Option<&'static str> {
    if matches!(status, 403 | 429 | 503) {
        return Some("http-status");
    }
    let sample = &body[..body.len().min(16 * 1024)];
    const NEEDLES: &[(&[u8], &str)] = &[
        (b"cf-browser-verification", "cloudflare"),
        (b"Just a moment", "cloudflare"),
        (b"Attention Required", "cloudflare"),
        (b"captcha", "captcha"),
    ];
    for (needle, reason) in NEEDLES {
        if memchr::memmem::find(sample, needle).is_some() {
            return Some(reason);
        }
    }
    None
}

/// Heuristic used by `FetchMode::Auto`: little text and several script tags.
pub fn looks_like_shell(body: &[u8]) -> bool {
    let sample = &body[..body.len().min(64 * 1024)];
    let mut scripts = 0usize;
    let mut start = 0usize;
    while let Some(pos) = memchr::memmem::find(&sample[start..], b"<script") {
        scripts += 1;
        start += pos + 7;
        if scripts >= 3 {
            break;
        }
    }
    let textish = sample.iter().filter(|b| b.is_ascii_alphanumeric()).count();
    scripts >= 3 && textish < 500
}
