use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarkdownBody {
    /// Chosen markdown. JSON clients see Crawl4AI's `raw_markdown`.
    #[serde(rename = "raw_markdown", alias = "raw")]
    pub raw: String,
    #[serde(default)]
    pub markdown_with_citations: String,
    #[serde(default)]
    pub references_markdown: String,
    /// Fit markdown. Stays equal to the cleaned markdown when no filter ran.
    #[serde(rename = "fit_markdown", alias = "fit")]
    pub fit: String,
    #[serde(default)]
    pub fit_html: String,
    /// False when no content filter ran. The HTTP API then reports empty fit fields.
    #[serde(default)]
    pub filtered: bool,
}

impl MarkdownBody {
    pub fn from_parts(raw: String, fit: String, fit_html: String, filtered: bool) -> Self {
        let (markdown_with_citations, references_markdown) = cite_markdown(&raw);
        Self {
            raw,
            markdown_with_citations,
            references_markdown,
            fit,
            fit_html,
            filtered,
        }
    }

    pub fn fit_markdown_api(&self) -> &str {
        if self.filtered { &self.fit } else { "" }
    }

    pub fn fit_html_api(&self) -> &str {
        if self.filtered { &self.fit_html } else { "" }
    }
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

#[derive(Debug, Clone, Serialize, Deserialize, Default, utoipa::ToSchema)]
pub struct Link {
    pub href: String,
    pub text: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub context: String,
    #[serde(default)]
    pub domain: String,
    #[serde(default)]
    pub score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MediaSet {
    pub images: Vec<MediaItem>,
    pub videos: Vec<MediaItem>,
    pub audios: Vec<MediaItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MediaItem {
    pub src: String,
    pub alt: String,
    #[serde(default)]
    pub desc: String,
    #[serde(default)]
    pub srcset: String,
    #[serde(default)]
    pub score: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TableData {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

/// Content provenance and recoverable processing anomalies. Missing on older caches.
#[derive(Debug, Clone, Default, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(default)]
pub struct ContentQuality {
    pub input_format: String,
    pub encoding: String,
    pub encoding_source: String,
    pub decoding_errors: bool,
    pub replacement_characters: usize,
    pub truncated: bool,
    pub warnings: Vec<String>,
}

impl ContentQuality {
    pub const CSS_SELECTOR_NO_MATCH: &str = "css_selector_no_match_fallback";
    pub const TARGET_ELEMENTS_NO_MATCH: &str = "target_elements_no_match_fallback";
    pub const TARGET_ELEMENTS_EMPTY: &str = "empty_target_elements";
    pub const FIT_HTML_TRUNCATED: &str = "fit_html_truncated";
}

/// One page after fetch plus HTML processing and optional extraction.
/// Bounded diagnostics for one logical page acquisition, including browser upgrades.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, utoipa::ToSchema)]
pub struct ExecutionReport {
    pub requested_mode: String,
    pub actual_mode: Option<String>,
    pub upgrade_reason: Option<String>,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub attempts: Vec<FetchAttempt>,
    #[serde(default)]
    pub retries_used: u32,
    pub error_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub acquisition: String,
    pub parsing: String,
    pub extraction: String,
    #[serde(default)]
    pub delivery: String,
}

impl ExecutionReport {
    pub(crate) fn set_failure(&mut self, code: crate::FailureCode) {
        self.error_stage = Some(code.stage().into());
        self.error_code = Some(code.as_str().into());
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, utoipa::ToSchema)]
pub struct FetchAttempt {
    pub url: String,
    pub mode: String,
    pub status: Option<u16>,
    pub final_url: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Default)]
pub struct ExecutionContext {
    pub report: std::sync::Mutex<ExecutionReport>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrawlResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<ExecutionReport>,
    #[serde(default)]
    pub policy: Option<crate::PolicyDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_quality: Option<ContentQuality>,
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
    #[serde(default)]
    pub mhtml: Option<String>,
    #[serde(default)]
    pub network_requests: Vec<serde_json::Value>,
    #[serde(default)]
    pub console_messages: Vec<serde_json::Value>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub set_cookies: Vec<(String, String)>,
    /// The HTTP worker should enqueue this URL on the browser lane and return.
    /// The browser worker renders it. This is not a finished page.
    #[serde(default)]
    pub needs_browser: bool,
    #[serde(default)]
    pub attributes: Vec<AttributeHit>,
    #[serde(default)]
    pub branding: Option<serde_json::Value>,
    #[serde(default)]
    pub product: Option<serde_json::Value>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub answer: Option<String>,
    #[serde(default)]
    pub highlights: Vec<String>,
    #[serde(default)]
    pub javascript_returns: Vec<serde_json::Value>,
    #[serde(default)]
    pub change: Option<serde_json::Value>,
    #[serde(default)]
    pub include_raw_html: bool,
    #[serde(default)]
    pub include_links: bool,
    #[serde(default)]
    pub include_images: bool,
}

impl CrawlResult {
    /// Creates a failed result with a human-readable message.
    pub fn failure(url: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            execution: None,
            policy: None,
            content_quality: None,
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
            mhtml: None,
            network_requests: Vec::new(),
            console_messages: Vec::new(),
            session_id: None,
            set_cookies: Vec::new(),
            needs_browser: false,
            attributes: Vec::new(),
            branding: None,
            product: None,
            summary: None,
            answer: None,
            highlights: Vec::new(),
            javascript_returns: Vec::new(),
            change: None,
            include_raw_html: false,
            include_links: false,
            include_images: false,
        }
    }

    /// Creates a failed result with a machine-readable diagnostic code.
    pub fn failure_with_code(
        url: impl Into<String>,
        code: crate::FailureCode,
        message: impl Into<String>,
    ) -> Self {
        let mut result = Self::failure(url, message);
        let mut report = ExecutionReport::default();
        report.set_failure(code);
        result.execution = Some(report);
        result
    }

    /// Returns the known diagnostic code, if the result contains one.
    /// The execution report retains codes introduced by newer versions.
    pub fn failure_code(&self) -> Option<crate::FailureCode> {
        crate::FailureCode::from_code(self.execution.as_ref()?.error_code.as_deref()?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, utoipa::ToSchema)]
pub struct AttributeHit {
    pub selector: String,
    pub attribute: String,
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CacheStatus {
    #[default]
    Miss,
    Hit,
    HitValidated,
    Bypassed,
}

/// Bytes the fetcher returns before HTML processing.
#[derive(Debug, Clone, Default)]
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
    pub mhtml: Option<String>,
    pub network_requests: Vec<serde_json::Value>,
    pub console_messages: Vec<serde_json::Value>,
    pub set_cookies: Vec<(String, String)>,
    /// Body was cut at its transport limit.
    pub truncated: bool,
    pub action_returns: Vec<serde_json::Value>,
    /// Trusted deadline accumulated by the pipeline across approved source hops.
    pub approval_expires_at: Option<u64>,
}

pub const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_PDF_BODY_BYTES: usize = 12 * 1024 * 1024;
/// Maximum size of a single object read or written through Core's blob stores.
pub const MAX_STORED_OBJECT_BYTES: usize = 64 * 1024 * 1024;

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
    /// Unix seconds. Zero means the store did not record a time.
    pub fetched_at: i64,
}

pub fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// `Accept` value used by Crawl4AI's HTTP crawler.
pub const DOCUMENT_ACCEPT: &str = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8";

/// `Accept-Language` value used by Crawl4AI's HTTP crawler.
pub const DOCUMENT_ACCEPT_LANGUAGE: &str = "en-US,en;q=0.5";

/// Document headers the caller did not already set.
///
/// Names stay lowercase so HTTP/2 and HTTP/3 can send them as-is. HTTP/1
/// capitalizes them on the wire.
pub fn document_request_headers(
    existing: &[(String, String)],
) -> Vec<(&'static str, &'static str)> {
    let mut out = Vec::with_capacity(3);
    if header_value(existing, "accept").is_none() {
        out.push(("accept", DOCUMENT_ACCEPT));
    }
    if header_value(existing, "accept-language").is_none() {
        out.push(("accept-language", DOCUMENT_ACCEPT_LANGUAGE));
    }
    if header_value(existing, "upgrade-insecure-requests").is_none() {
        out.push(("upgrade-insecure-requests", "1"));
    }
    out
}

pub fn redirect_location(status: u16, headers: &[(String, String)], base: &str) -> Option<String> {
    if !matches!(status, 301 | 302 | 303 | 307 | 308) {
        return None;
    }
    let loc = header_value(headers, "location")?;
    let base = url::Url::parse(base).ok()?;
    base.join(loc.trim()).ok().map(|u| u.to_string())
}

pub fn response_set_cookies(headers: &[(String, String)]) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("set-cookie"))
        .filter_map(|(_, value)| {
            let (name, rest) = value.split_once('=')?;
            let name = name.trim();
            if name.is_empty() {
                return None;
            }
            let cookie = rest.split(';').next().unwrap_or("").trim();
            Some((name.to_string(), cookie.to_string()))
        })
        .collect()
}

/// One hop from a short HTML stub: a meta refresh, or a single same-host
/// "Click here" link. A long page that mentions those words stays put.
pub fn html_redirect_location(status: u16, body: &[u8], base: &str) -> Option<String> {
    if !(200..300).contains(&status) {
        return None;
    }
    // A normal article passes 160 visible characters immediately. Stop there
    // instead of copying the whole document to count them.
    if visible_trimmed_exceeds(body, 160) {
        return None;
    }
    let cleaned = strip_embedded(body);
    if let Some(next) = meta_refresh_url(&cleaned, base) {
        return Some(next);
    }
    click_here_url(&cleaned, base)
}

fn meta_refresh_url(html: &[u8], base: &str) -> Option<String> {
    let mut i = 0;
    while i + 5 < html.len() {
        if html[i] == b'<' && starts_ci(&html[i..], b"<meta") {
            let end = html[i..]
                .iter()
                .position(|byte| *byte == b'>')
                .map(|pos| i + pos)
                .unwrap_or(html.len());
            let tag = &html[i..end];
            if attr_value(tag, b"http-equiv")
                .is_some_and(|value| value.eq_ignore_ascii_case("refresh"))
                && let Some(content) = attr_value(tag, b"content")
                && let Some(target) = refresh_target(&content)
                && let Some(next) = resolve_http(base, &target)
            {
                return Some(next);
            }
            i = end.saturating_add(1);
            continue;
        }
        i += 1;
    }
    None
}

fn refresh_target(content: &str) -> Option<String> {
    let lower = content.to_ascii_lowercase();
    let idx = lower.find("url=")?;
    let mut rest = content[idx + 4..].trim();
    if let Some(stripped) = rest.strip_prefix('"').or_else(|| rest.strip_prefix('\'')) {
        rest = stripped;
    }
    let end = rest
        .find(|ch: char| ch == ';' || ch == '"' || ch == '\'' || ch.is_whitespace())
        .unwrap_or(rest.len());
    let target = rest[..end].trim();
    if target.is_empty() {
        None
    } else {
        Some(target.to_string())
    }
}

fn click_here_url(html: &[u8], base: &str) -> Option<String> {
    let mut found = None;
    let mut i = 0;
    while i + 2 < html.len() {
        if html[i] == b'<' && starts_ci(&html[i..], b"<a") {
            let boundary = html.get(i + 2).copied().unwrap_or(b' ');
            if boundary.is_ascii_alphanumeric() {
                i += 1;
                continue;
            }
            let Some(end_tag) = find_ci(&html[i..], b">").map(|pos| i + pos) else {
                break;
            };
            let tag = &html[i..end_tag];
            let Some(close) = find_ci(&html[end_tag..], b"</a>").map(|pos| end_tag + pos) else {
                i = end_tag + 1;
                continue;
            };
            let text = visible_text(&html[end_tag + 1..close]);
            let label = text.trim().trim_end_matches('.');
            if label.eq_ignore_ascii_case("click here") {
                let Some(href) = attr_value(tag, b"href") else {
                    i = close + 4;
                    continue;
                };
                let Some(next) = resolve_http(base, href.trim()) else {
                    i = close + 4;
                    continue;
                };
                if !same_host(base, &next) {
                    i = close + 4;
                    continue;
                }
                if found.is_some() {
                    return None;
                }
                found = Some(next);
            }
            i = close + 4;
            continue;
        }
        i += 1;
    }
    found
}

fn resolve_http(base: &str, target: &str) -> Option<String> {
    let base_url = url::Url::parse(base).ok()?;
    let joined = base_url.join(target).ok()?;
    if joined.scheme() != "http" && joined.scheme() != "https" {
        return None;
    }
    let next = joined.to_string();
    if same_document(base, &next) {
        None
    } else {
        Some(next)
    }
}

fn same_host(left: &str, right: &str) -> bool {
    match (url::Url::parse(left), url::Url::parse(right)) {
        (Ok(a), Ok(b)) => a.host_str() == b.host_str(),
        _ => false,
    }
}

fn same_document(left: &str, right: &str) -> bool {
    match (url::Url::parse(left), url::Url::parse(right)) {
        (Ok(a), Ok(b)) => {
            a.scheme() == b.scheme()
                && a.host_str() == b.host_str()
                && a.port_or_known_default() == b.port_or_known_default()
                && a.path().trim_end_matches('/') == b.path().trim_end_matches('/')
                && a.query() == b.query()
        }
        _ => left == right,
    }
}

fn attr_value(tag: &[u8], name: &[u8]) -> Option<String> {
    let mut start = 0;
    while let Some(pos) = find_ci(&tag[start..], name) {
        let abs = start + pos;
        let before = if abs == 0 { b' ' } else { tag[abs - 1] };
        if !before.is_ascii_whitespace() && before != b'<' {
            start = abs + 1;
            continue;
        }
        let mut rest = &tag[abs + name.len()..];
        rest = trim_ascii_start(rest);
        if !rest.starts_with(b"=") {
            start = abs + 1;
            continue;
        }
        rest = trim_ascii_start(&rest[1..]);
        return Some(read_attr_value(rest));
    }
    None
}

fn read_attr_value(value: &[u8]) -> String {
    if value
        .first()
        .is_some_and(|byte| *byte == b'"' || *byte == b'\'')
    {
        let quote = value[0];
        let inner = &value[1..];
        let end = inner
            .iter()
            .position(|byte| *byte == quote)
            .unwrap_or(inner.len());
        return String::from_utf8_lossy(&inner[..end]).into_owned();
    }
    let end = value
        .iter()
        .position(|byte| byte.is_ascii_whitespace() || *byte == b'>')
        .unwrap_or(value.len());
    String::from_utf8_lossy(&value[..end]).into_owned()
}

fn trim_ascii_start(body: &[u8]) -> &[u8] {
    let start = body
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(body.len());
    &body[start..]
}

/// Why this response cannot be used. A real article is not blocked just because
/// it mentions captcha, and a 403 that still carries the page is kept.
/// 429, challenge pages, short block pages, and body-less shells are failures.
pub fn block_reason(status: u16, body: &[u8]) -> Option<&'static str> {
    if status == 429 {
        return Some("HTTP 429 Too Many Requests");
    }
    if let Some(reason) = challenge_reason(body) {
        return Some(reason);
    }
    if let Some(reason) = short_page_reason(body) {
        return Some(reason);
    }
    if structural_shell(body) {
        return Some(STRUCTURAL_NO_BODY);
    }
    if looks_like_data(body) || usable_content(body) {
        return None;
    }
    Some("Near-empty content")
}

/// Whether a response is an explicit access challenge or anti-bot block.
/// This classification prevents automatic retry and alternate fetch paths.
pub fn access_restriction_reason(
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
) -> Option<&'static str> {
    if header_value(headers, "cf-mitigated")
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("challenge"))
    {
        return Some("Cloudflare challenge response");
    }
    if let Some(action) = header_value(headers, "x-amzn-waf-action").map(str::trim) {
        if action.eq_ignore_ascii_case("challenge") {
            return Some("AWS WAF challenge response");
        }
        if action.eq_ignore_ascii_case("captcha") {
            return Some("AWS WAF CAPTCHA response");
        }
    }
    if let Some(reason) = challenge_reason(body).or_else(|| short_page_reason(body)) {
        return Some(reason);
    }
    if matches!(status, 401 | 403) {
        return Some("HTTP access denied");
    }
    None
}

const SHORT_PAGE_BYTES: usize = 10_000;
const STRUCTURAL_MAX_BYTES: usize = 50_000;
pub(crate) const STRUCTURAL_NO_BODY: &str = "Structural: no body tag";

/// Crawl4AI tier-2 phrases. They show up in real articles, so they only count
/// on a short page that is not itself a substantial article.
fn short_page_reason(body: &[u8]) -> Option<&'static str> {
    if body.len() >= SHORT_PAGE_BYTES || substantial_article(body) {
        return None;
    }
    const PATTERNS: &[(&[u8], &str)] = &[
        (b"Access Denied", "Access Denied on short page"),
        (b"Checking your browser", "Cloudflare browser check"),
        (b"g-recaptcha", "reCAPTCHA on block page"),
        (b"h-captcha", "hCaptcha on block page"),
        (
            b"Access to This Page Has Been Blocked",
            "PerimeterX block page",
        ),
        (b"blocked by security", "Blocked by security"),
        (b"Request unsuccessful", "Request unsuccessful (Imperva)"),
    ];
    for (needle, reason) in PATTERNS {
        if find_ci(body, needle).is_some() {
            return Some(reason);
        }
    }
    None
}

/// A page under 50KB with no `<body>` that would otherwise look usable.
/// Empty documents stay "Near-empty content" so they are not retried as blocks.
fn structural_shell(body: &[u8]) -> bool {
    if body.len() > STRUCTURAL_MAX_BYTES || looks_like_data(body) || substantial_article(body) {
        return false;
    }
    if find_ci(body, b"<body").is_some() {
        return false;
    }
    usable_content(body)
}

/// Visible text long enough to keep, or a content tag that actually has text.
pub fn usable_content(body: &[u8]) -> bool {
    let cleaned = strip_embedded(body);
    let text = strip_block_phrases(
        visible_text(&cleaned),
        &[
            "Pardon Our Interruption",
            "blocked by network security",
            "Sucuri WebSite Firewall",
            "Incapsula incident ID",
        ],
    );
    let trimmed = text.trim();
    if trimmed.chars().count() >= 50 {
        return true;
    }
    !trimmed.is_empty() && has_content_tag(&cleaned)
}

fn remove_ci(hay: &str, needle: &str) -> String {
    if needle.is_empty() {
        return hay.to_string();
    }
    let needle_bytes = needle.as_bytes();
    let bytes = hay.as_bytes();
    // These phrases are ASCII, so a match starts on a character boundary.
    // Copy the gaps instead of pushing one character at a time.
    let Some(mut next) = find_ci(bytes, needle_bytes) else {
        return hay.to_string();
    };
    let mut out = String::with_capacity(hay.len());
    let mut i = 0;
    loop {
        out.push_str(&hay[i..next]);
        i = next + needle_bytes.len();
        match find_ci(&bytes[i..], needle_bytes) {
            Some(pos) => next = i + pos,
            None => {
                out.push_str(&hay[i..]);
                break;
            }
        }
    }
    out
}

/// Drop known block phrases. When none are present, keep the original string
/// instead of copying it once per phrase.
fn strip_block_phrases(mut text: String, phrases: &[&str]) -> String {
    if phrases
        .iter()
        .any(|phrase| find_ci(text.as_bytes(), phrase.as_bytes()).is_some())
    {
        for phrase in phrases {
            text = remove_ci(&text, phrase);
        }
    }
    text
}

fn looks_like_data(body: &[u8]) -> bool {
    let trimmed = trim_ascii(body);
    if trimmed.is_empty() {
        return false;
    }
    if trimmed[0] == b'{' || trimmed[0] == b'[' {
        return true;
    }
    if starts_ci(trimmed, b"<?xml") {
        return true;
    }
    let head = &trimmed[..trimmed.len().min(800)];
    find_ci(head, b"<pre").is_some()
        && (find_ci(head, b"{").is_some() || find_ci(head, b"[").is_some())
}

const ARTICLE_CHARS: usize = 800;

fn challenge_reason(body: &[u8]) -> Option<&'static str> {
    let sample = &body[..body.len().min(200_000)];
    let reason = challenge_signature(sample)?;
    if substantial_article(sample) {
        None
    } else {
        Some(reason)
    }
}

fn substantial_article(body: &[u8]) -> bool {
    let cleaned = strip_embedded(body);
    let text = strip_block_phrases(
        visible_text(&cleaned),
        &[
            "Pardon Our Interruption",
            "Sorry, you have been blocked",
            "Attention Required! | Cloudflare",
            "blocked by network security",
            "Sucuri WebSite Firewall",
            "Incapsula incident ID",
            "Just a moment",
        ],
    );
    text.trim().chars().count() >= ARTICLE_CHARS
}

fn challenge_patterns() -> &'static aho_corasick::AhoCorasick {
    use std::sync::LazyLock;
    static PATTERNS: LazyLock<aho_corasick::AhoCorasick> = LazyLock::new(|| {
        aho_corasick::AhoCorasick::builder()
            .ascii_case_insensitive(true)
            .build([
                "Pardon Our Interruption",
                "reference #",
                "challenge-form",
                "__cf_chl_f_tk=",
                "Sorry, you have been blocked",
                "Attention Required! | Cloudflare",
                "cf-error-code",
                "/cdn-cgi/challenge-platform/",
                "orchestrate",
                "challenges.cloudflare.com/turnstile/v0/api.js",
                "Verify to continue",
                "Checking if the site connection is secure",
                "window._pxAppId",
                "captcha.px-cdn.net",
                "captcha-delivery.com",
                "_Incapsula_Resource",
                "Incapsula incident ID",
                "Sucuri WebSite Firewall",
                "KPSDK.scriptStart",
                "KPSDK.now()",
                "blocked by network security",
                "Just a moment",
            ])
            .expect("challenge patterns are valid")
    });
    &PATTERNS
}

fn challenge_hits(sample: &[u8]) -> [bool; 22] {
    let mut hit = [false; 22];
    for matched in challenge_patterns().find_overlapping_iter(sample) {
        hit[matched.pattern().as_usize()] = true;
    }
    hit
}

fn challenge_signature(sample: &[u8]) -> Option<&'static str> {
    let hit = challenge_hits(sample);
    if hit[0] {
        return Some("Akamai challenge (Pardon Our Interruption)");
    }
    if hit[1] && akamai_reference(sample) {
        return Some("Akamai block (Reference #)");
    }
    if hit[2] && hit[3] {
        return Some("Cloudflare challenge form");
    }
    if hit[4] || hit[5] {
        return Some("Cloudflare firewall block");
    }
    if hit[6] && cf_error_code(sample) {
        return Some("Cloudflare firewall block");
    }
    if hit[7] && hit[8] {
        return Some("Cloudflare JS challenge");
    }
    // Turnstile also appears in legitimate forms. Require the interstitial's
    // verification copy and progress heading in the document markup.
    if hit[9] && hit[10] && hit[11] {
        let markup = strip_embedded(sample);
        if find_ci(&markup, b"Verify to continue").is_some()
            && find_ci(&markup, b"confirm that you're a human").is_some()
            && (find_ci(&markup, b"id=\"challenge-running\"").is_some()
                || find_ci(&markup, b"id='challenge-running'").is_some())
            && find_ci(&markup, b"Checking if the site connection is secure").is_some()
        {
            return Some("Cloudflare human verification interstitial");
        }
    }
    if hit[12] {
        return Some("PerimeterX block");
    }
    if hit[13] {
        return Some("PerimeterX captcha");
    }
    if hit[14] {
        return Some("DataDome captcha");
    }
    if hit[15] {
        return Some("Imperva/Incapsula block");
    }
    if hit[16] {
        return Some("Imperva/Incapsula incident");
    }
    if hit[17] {
        return Some("Sucuri firewall block");
    }
    if hit[18] && hit[19] {
        return Some("Kasada challenge");
    }
    if hit[20] {
        return Some("Network security block");
    }
    if hit[21] {
        return Some("Cloudflare interstitial (Just a moment)");
    }
    None
}

fn akamai_reference(hay: &[u8]) -> bool {
    let needle = b"reference #";
    let mut rest = hay;
    while let Some(pos) = find_ci(rest, needle) {
        if akamai_tail(&rest[pos + needle.len()..]) {
            return true;
        }
        rest = &rest[pos + needle.len()..];
    }
    false
}

fn akamai_tail(mut s: &[u8]) -> bool {
    while s.first().is_some_and(|b| b.is_ascii_whitespace()) {
        s = &s[1..];
    }
    let (digits, s) = take_while(s, |b| b.is_ascii_digit());
    if digits == 0 || !s.starts_with(b".") {
        return false;
    }
    let (hex, s) = take_while(&s[1..], |b| b.is_ascii_hexdigit());
    if hex == 0 || !s.starts_with(b".") {
        return false;
    }
    let (digits, s) = take_while(&s[1..], |b| b.is_ascii_digit());
    if digits == 0 || !s.starts_with(b".") {
        return false;
    }
    let (hex, _) = take_while(&s[1..], |b| b.is_ascii_hexdigit());
    hex > 0
}

fn cf_error_code(hay: &[u8]) -> bool {
    let needle = b"cf-error-code";
    let mut rest = hay;
    while let Some(pos) = find_ci(rest, needle) {
        let after = &rest[pos + needle.len()..];
        let window = &after[..after.len().min(48)];
        if window
            .windows(4)
            .any(|w| w.iter().all(|b| b.is_ascii_digit()))
        {
            return true;
        }
        rest = &rest[pos + needle.len()..];
    }
    false
}

fn take_while(s: &[u8], pred: impl Fn(u8) -> bool) -> (usize, &[u8]) {
    let n = s.iter().take_while(|b| pred(**b)).count();
    (n, &s[n..])
}

fn has_content_tag(html: &[u8]) -> bool {
    const TAGS: &[&[u8]] = &[
        b"article", b"section", b"pre", b"td", b"li", b"h1", b"h2", b"h3", b"h4", b"h5", b"h6",
        b"p", b"a",
    ];
    let mut rest = html;
    while let Some(pos) = memchr::memchr(b'<', rest) {
        let after = &rest[pos + 1..];
        for tag in TAGS {
            if after.len() >= tag.len() && after[..tag.len()].eq_ignore_ascii_case(tag) {
                let boundary = after.get(tag.len()).copied().unwrap_or(b' ');
                if !boundary.is_ascii_alphanumeric() {
                    return true;
                }
            }
        }
        rest = &rest[pos + 1..];
    }
    false
}

/// True when visible text, after dropping script and style, trims to more
/// than `limit` characters. Counting stops at `limit + 1`.
fn visible_trimmed_exceeds(html: &[u8], limit: usize) -> bool {
    let mut count = 0usize;
    let mut pending_ws = 0usize;
    let mut started = false;
    let mut bump = |byte: u8| -> bool {
        if char::from(byte).is_whitespace() {
            if started {
                pending_ws += 1;
            }
        } else {
            count += pending_ws + 1;
            pending_ws = 0;
            started = true;
            if count > limit {
                return true;
            }
        }
        false
    };
    let mut i = 0;
    while i < html.len() {
        let Some(rel) = memchr::memchr(b'<', &html[i..]) else {
            for &byte in &html[i..] {
                if bump(byte) {
                    return true;
                }
            }
            break;
        };
        let at = i + rel;
        for &byte in &html[i..at] {
            if bump(byte) {
                return true;
            }
        }
        if starts_ci(&html[at..], b"<script") {
            i = skip_until(&html[at..], b"</script>")
                .map(|n| at + n)
                .unwrap_or(html.len());
            continue;
        }
        if starts_ci(&html[at..], b"<style") {
            i = skip_until(&html[at..], b"</style>")
                .map(|n| at + n)
                .unwrap_or(html.len());
            continue;
        }
        if let Some(end) = memchr::memchr(b'>', &html[at + 1..]) {
            i = at + end + 2;
            continue;
        }
        if bump(b'<') {
            return true;
        }
        i = at + 1;
    }
    count > limit
}

fn visible_text(html: &[u8]) -> String {
    let mut out = String::with_capacity(html.len());
    let mut i = 0;
    while i < html.len() {
        let Some(rel) = memchr::memchr(b'<', &html[i..]) else {
            out.extend(html[i..].iter().map(|byte| *byte as char));
            break;
        };
        let at = i + rel;
        out.extend(html[i..at].iter().map(|byte| *byte as char));
        if let Some(end) = memchr::memchr(b'>', &html[at + 1..]) {
            i = at + end + 2;
            continue;
        }
        out.push('<');
        i = at + 1;
    }
    out
}

fn strip_embedded(html: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(html.len());
    let mut i = 0;
    while i < html.len() {
        let Some(rel) = memchr::memchr(b'<', &html[i..]) else {
            out.extend_from_slice(&html[i..]);
            break;
        };
        let at = i + rel;
        out.extend_from_slice(&html[i..at]);
        if starts_ci(&html[at..], b"<script") {
            i = skip_until(&html[at..], b"</script>")
                .map(|n| at + n)
                .unwrap_or(html.len());
            continue;
        }
        if starts_ci(&html[at..], b"<style") {
            i = skip_until(&html[at..], b"</style>")
                .map(|n| at + n)
                .unwrap_or(html.len());
            continue;
        }
        out.push(b'<');
        i = at + 1;
    }
    out
}

fn skip_until(hay: &[u8], needle: &[u8]) -> Option<usize> {
    find_ci(hay, needle).map(|pos| pos + needle.len())
}

fn starts_ci(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len() && hay[..needle.len()].eq_ignore_ascii_case(needle)
}

/// First case-insensitive ASCII match.
///
/// Block classification scans every response body for many phrases. `memchr`
/// finds the next candidate for the first byte; the tail is compared with
/// `eq_ignore_ascii_case`.
fn find_ci(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    let first = needle[0];
    let lower = first.to_ascii_lowercase();
    let upper = first.to_ascii_uppercase();
    let mut offset = 0;
    while offset + needle.len() <= hay.len() {
        let found = if lower == upper {
            memchr::memchr(first, &hay[offset..])?
        } else {
            memchr::memchr2(lower, upper, &hay[offset..])?
        };
        let at = offset + found;
        if at + needle.len() > hay.len() {
            return None;
        }
        if hay[at..at + needle.len()].eq_ignore_ascii_case(needle) {
            return Some(at);
        }
        offset = at + 1;
    }
    None
}

fn trim_ascii(body: &[u8]) -> &[u8] {
    let start = body
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(body.len());
    let end = body
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map(|i| i + 1)
        .unwrap_or(start);
    &body[start..end]
}

/// Heuristic used by `FetchMode::Auto`: SPA shells and thin client-hydrated pages.
pub fn looks_like_shell(body: &[u8]) -> bool {
    html_browser_upgrade(body, None, &[], None).is_some()
}

#[derive(Clone, Copy)]
pub(crate) enum BrowserUpgrade {
    JavascriptShell,
    LoadingContent,
    EmbeddedDocument,
    MissingContentSelector,
    MissingTargetElements,
}

impl BrowserUpgrade {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::JavascriptShell => "javascript_shell",
            Self::LoadingContent => "loading_content",
            Self::EmbeddedDocument => "embedded_document",
            Self::MissingContentSelector => "missing_content_selector",
            Self::MissingTargetElements => "missing_target_elements",
        }
    }
}

pub(crate) fn recovery_target_selector(targets: &[String]) -> Option<String> {
    // Bound the combined selector sent to Chromium for repeated readiness probes.
    let mut remaining = 8192usize;
    let mut valid = Vec::new();
    for target in targets {
        remaining = remaining.checked_sub(target.len().saturating_add(2))?;
        if scraper::Selector::parse(target).is_ok() {
            valid.push(target.as_str());
        }
    }
    (!valid.is_empty()).then(|| valid.join(", "))
}

pub(crate) fn html_browser_upgrade(
    body: &[u8],
    selector: Option<&str>,
    targets: &[String],
    page_url: Option<&str>,
) -> Option<BrowserUpgrade> {
    // Inspect the complete, bounded document. A head full of hydration data can
    // precede either an empty app root or a perfectly usable server-rendered article.
    // Prefix sampling cannot distinguish those cases. Call on the CPU executor.
    if body.len() > crate::MAX_BODY_BYTES {
        return None;
    }
    use html5ever::tendril::TendrilSink;
    let html = String::from_utf8_lossy(body);
    let check_loading_mount = selector.is_none()
        && targets.is_empty()
        && memchr::memmem::find(body, b"ajax-loader.").is_some();
    let check_styles = hidden_display().is_match(&html);
    let requested = match selector {
        Some(value) => scraper::Selector::parse(value)
            .ok()
            .map(|selector| (selector, BrowserUpgrade::MissingContentSelector)),
        None => recovery_target_selector(targets)
            .and_then(|value| scraper::Selector::parse(&value).ok())
            .map(|selector| (selector, BrowserUpgrade::MissingTargetElements)),
    };
    let mut parser = html5ever::parse_document(
        scraper::HtmlTreeSink::new(scraper::Html::new_document()),
        Default::default(),
    );
    // Stop building the classification DOM once there is enough real text.
    // Exponential checkpoints avoid a full DOM rescan for every small chunk.
    // Shell decisions still require the entire document.
    let mut start = 0;
    let mut checkpoint = 64 * 1024;
    while start < html.len() {
        let mut end = checkpoint.min(html.len());
        while !html.is_char_boundary(end) {
            end += 1;
        }
        parser.process(html5ever::tendril::StrTendril::from_slice(
            &html[start..end],
        ));
        let doc = parser.tokenizer.sink.sink.0.borrow();
        if !check_loading_mount
            && !check_styles
            && shell_signals(&doc, false, &HashSet::new()).0
            && requested
                .as_ref()
                .is_none_or(|(selector, _)| selector_has_content(&doc, selector))
        {
            return None;
        }
        start = end;
        checkpoint = checkpoint.saturating_mul(4);
    }
    let doc = parser.finish();
    let hidden = if check_styles {
        stylesheet_hidden_elements(&doc)
    } else {
        HashSet::new()
    };
    if let Some((selector, upgrade)) = requested
        && !selector_has_visible_content(&doc, &selector, &hidden)
        && has_executable_script(&doc)
    {
        return Some(upgrade);
    }
    if check_loading_mount && loading_content_pending(&doc) && has_executable_script(&doc) {
        return Some(BrowserUpgrade::LoadingContent);
    }
    let (readable, scripts) = shell_signals(&doc, true, &hidden);
    if !readable
        && selector.is_none()
        && targets.is_empty()
        && let Some(url) = page_url
        && has_embedded_main_frame(&doc, url)
    {
        return Some(BrowserUpgrade::EmbeddedDocument);
    }
    (!readable && scripts).then_some(BrowserUpgrade::JavascriptShell)
}

fn has_executable_script(doc: &scraper::Html) -> bool {
    doc.tree.nodes().any(|node| {
        scraper::ElementRef::wrap(node).is_some_and(|el| {
            executable_script(el.value()) && (script_source(el.value()) || inline_script(el))
        })
    })
}

#[doc(hidden)]
pub const LOADING_MOUNT_MARKER: &str =
    "div[id] + img:is([src^='ajax-loader.'], [src*='/ajax-loader.'])";
#[doc(hidden)]
pub const LOADING_MOUNT_CHROME: &str = "nav, header, footer, aside, [role='navigation' i], [role='contentinfo' i], [hidden], [aria-hidden='true' i]";

fn loading_content_pending(doc: &scraper::Html) -> bool {
    use scraper::{ElementRef, Selector};
    use std::sync::LazyLock;

    static MARKER: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse(LOADING_MOUNT_MARKER).expect("static selector"));
    static CHROME: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse(LOADING_MOUNT_CHROME).expect("static selector"));
    static LANDMARKS: LazyLock<Selector> = LazyLock::new(|| {
        Selector::parse("main, article, [role='main' i]").expect("static selector")
    });

    doc.select(&MARKER).any(|loader| {
        !CHROME.matches(&loader)
            && !loader
                .ancestors()
                .filter_map(ElementRef::wrap)
                .any(|element| CHROME.matches(&element))
            && loader
                .prev_siblings()
                .find_map(ElementRef::wrap)
                .is_some_and(|mount| {
                    mount.children().all(|child| {
                        child.value().as_comment().is_some()
                            || child
                                .value()
                                .as_text()
                                .is_some_and(|text| text.trim().is_empty())
                    })
                })
    }) && !selector_has_content(doc, &LANDMARKS)
}

pub(crate) fn still_loading_content(html: &str) -> bool {
    memchr::memmem::find(html.as_bytes(), b"ajax-loader.").is_some()
        && loading_content_pending(&scraper::Html::parse_document(html))
}

fn has_embedded_main_frame(doc: &scraper::Html, url: &str) -> bool {
    use scraper::{ElementRef, Selector};
    use std::sync::LazyLock;

    static FRAMES: LazyLock<Selector> = LazyLock::new(|| {
        Selector::parse(r#":is(main, article, [role="main" i]) iframe[title][src]:not([srcdoc])"#)
            .expect("static selector")
    });
    static BASE: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse("base[href]").expect("static selector"));
    static CONTENT: LazyLock<Selector> = LazyLock::new(|| {
        Selector::parse(
            r#":is(main, article, [role="main" i]) :is(p, li, table, img, video, audio)"#,
        )
        .expect("static selector")
    });

    let Ok(page) = url::Url::parse(url) else {
        return false;
    };
    let base = doc
        .select(&BASE)
        .next()
        .and_then(|tag| page.join(tag.attr("href")?).ok())
        .unwrap_or_else(|| page.clone());
    doc.select(&FRAMES).any(|frame| {
        let title = frame.attr("title").unwrap_or_default().trim();
        if title.is_empty()
            || ["ad", "ads", "advertisement", "tracking"]
                .iter()
                .any(|label| title.eq_ignore_ascii_case(label))
            || frame.attr("sandbox").is_some_and(|value| {
                !value
                    .split_ascii_whitespace()
                    .any(|token| token.eq_ignore_ascii_case("allow-same-origin"))
            })
            || frame
                .ancestors()
                .filter_map(ElementRef::wrap)
                .any(|element| {
                    hidden_element(element.value())
                        || matches!(element.value().name(), "nav" | "footer" | "aside")
                })
        {
            return false;
        }
        let source = frame.attr("src").unwrap_or_default().trim();
        !source.is_empty()
            && base.join(source).is_ok_and(|embedded| {
                matches!(embedded.scheme(), "http" | "https")
                    && embedded.origin() == page.origin()
                    && (embedded.path(), embedded.query()) != (page.path(), page.query())
            })
    }) && !selector_has_content(doc, &CONTENT)
}

pub(crate) fn projected_main_frame_has_content(html: &str) -> bool {
    use std::sync::LazyLock;
    static FRAMES: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse(
            r#":is(main, article, [role="main" i]) [data-crawl4rs-iframe][title]"#,
        )
        .expect("static selector")
    });
    html.contains("data-crawl4rs-iframe")
        && selector_has_content(&scraper::Html::parse_document(html), &FRAMES)
}

fn selector_has_content(doc: &scraper::Html, selector: &scraper::Selector) -> bool {
    selector_has_visible_content(doc, selector, &HashSet::new())
}

fn selector_has_visible_content(
    doc: &scraper::Html,
    selector: &scraper::Selector,
    hidden: &HashSet<ego_tree::NodeId>,
) -> bool {
    let mut pending = vec![(doc.tree.root(), false)];
    while let Some((node, selected_ancestor)) = pending.pop() {
        if let Some(sibling) = node.next_sibling() {
            pending.push((sibling, selected_ancestor));
        }
        let mut selected = selected_ancestor;
        if let Some(element) = scraper::ElementRef::wrap(node) {
            let value = element.value();
            if hidden_element(value) || hidden.contains(&node.id()) {
                continue;
            }
            selected = selected || selector.matches(&element);
            if selected {
                let has = |key| {
                    value
                        .attr(key)
                        .is_some_and(|source| !source.trim().is_empty())
                };
                let media = match value.name() {
                    "img" => has("src") || has("srcset"),
                    "video" | "audio" => has("src"),
                    "source" => {
                        has("src")
                            && node
                                .parent()
                                .and_then(scraper::ElementRef::wrap)
                                .is_some_and(|parent| {
                                    matches!(parent.value().name(), "video" | "audio")
                                })
                    }
                    _ => false,
                };
                if media {
                    return true;
                }
            }
        } else if selected
            && node
                .value()
                .as_text()
                .is_some_and(|text| !text.trim().is_empty())
        {
            return true;
        }
        if let Some(child) = node.first_child() {
            pending.push((child, selected));
        }
    }
    false
}

fn hidden_display() -> &'static regex::Regex {
    static DECLARATION: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)(?:^|[;{])\s*display\s*:\s*none\s*(?:!\s*important\s*)?(?:[;}]|$)")
            .expect("static CSS declaration")
    });
    &DECLARATION
}

// Use only simple, unconditional inline stylesheet rules as recovery hints.
// Chromium decides actual visibility after applying the cascade and running scripts.
fn stylesheet_hidden_elements(doc: &scraper::Html) -> HashSet<ego_tree::NodeId> {
    use std::sync::LazyLock;
    static STYLE: LazyLock<scraper::Selector> =
        LazyLock::new(|| scraper::Selector::parse("style:not([media])").expect("static selector"));
    static RULE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?:^|[}])\s*([.#][a-zA-Z_][a-zA-Z0-9_-]*)\s*\{([^{}]*)")
            .expect("static CSS rule")
    });
    let mut hidden = HashSet::new();
    let mut remaining = 16;
    for style in doc.select(&STYLE).take(32) {
        let css: String = style.text().collect();
        if css.contains('@') || css.contains("/*") {
            continue;
        }
        for rule in RULE.captures_iter(&css) {
            if hidden_display().is_match(&rule[2])
                && let Ok(selector) = scraper::Selector::parse(&rule[1])
            {
                hidden.extend(doc.select(&selector).map(|element| element.id()));
                remaining -= 1;
                if remaining == 0 {
                    return hidden;
                }
            }
        }
    }
    hidden
}

fn hidden_element(element: &scraper::node::Element) -> bool {
    matches!(
        element.name(),
        "head" | "script" | "style" | "template" | "noscript"
    ) || element.attr("hidden").is_some()
        || element
            .attr("style")
            .is_some_and(|style| hidden_display().is_match(style))
        || element
            .attr("aria-hidden")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// (Enough visible text, executable-script evidence). No script text counts.
fn shell_signals(
    doc: &scraper::Html,
    complete: bool,
    hidden_elements: &HashSet<ego_tree::NodeId>,
) -> (bool, bool) {
    let mut scripts = 0;
    let mut script_content = false;
    let mut external = false;
    let mut redirect_title = false;
    let mut inline_navigation = false;
    let mut empty_mount = false;
    let mut main_region = false;
    let mut boilerplate = 0usize;
    let mut visible = 0usize;
    let mut content_text = 0usize;
    let mut visible_headline = false;
    let mut first_prose_block = None;
    let mut multiple_prose_blocks = false;
    for node in doc.tree.nodes() {
        if let Some(element_ref) = scraper::ElementRef::wrap(node) {
            let element = element_ref.value();
            main_region |= main_region_element(element);
            empty_mount |= element.attr("id").is_some_and(|id| {
                matches!(id, "app" | "root" | "__next" | "__nuxt" | "svelte")
                    && node.children().all(|child| {
                        child.value().as_comment().is_some()
                            || child
                                .value()
                                .as_text()
                                .is_some_and(|text| text.trim().is_empty())
                    })
            });
            if executable_script(element) {
                scripts += 1;
                external |= script_source(element);
                script_content |= inline_script(element_ref);
                if complete && !inline_navigation && !script_source(element) {
                    inline_navigation = element_ref.text().any(|text| {
                        text.contains("location.replace(") || text.contains("location.assign(")
                    });
                }
            } else if complete && element.name() == "title" {
                redirect_title |= element_ref.text().any(|text| {
                    text.trim()
                        .trim_end_matches(['.', '…'])
                        .trim_end()
                        .eq_ignore_ascii_case("redirecting")
                });
            }
        }
        let Some(text) = node.value().as_text() else {
            continue;
        };
        let mut navigation = false;
        let mut chrome = false;
        let mut semantic = false;
        let mut headline = false;
        let mut control = false;
        let mut linked = false;
        let hidden = node
            .ancestors()
            .filter_map(scraper::ElementRef::wrap)
            .any(|el| {
                let element = el.value();
                semantic |= main_region_element(element);
                chrome |= matches!(element.name(), "header" | "aside")
                    || element.attr("role").is_some_and(|role| {
                        role.eq_ignore_ascii_case("banner")
                            || role.eq_ignore_ascii_case("complementary")
                    });
                navigation |= matches!(element.name(), "nav" | "footer")
                    || element.attr("role").is_some_and(|role| {
                        role.eq_ignore_ascii_case("navigation")
                            || role.eq_ignore_ascii_case("contentinfo")
                    });
                if complete {
                    headline |= element.name() == "h1"
                        || (element
                            .attr("role")
                            .is_some_and(|role| role.eq_ignore_ascii_case("heading"))
                            && element.attr("aria-level") == Some("1"));
                    let role = element.attr("role").unwrap_or("");
                    control |= matches!(element.name(), "button" | "form")
                        || role.eq_ignore_ascii_case("button");
                    linked |= element.name() == "a" || role.eq_ignore_ascii_case("link");
                }
                hidden_element(element) || hidden_elements.contains(&el.id())
            });
        if hidden {
            continue;
        }
        navigation |= chrome && !semantic;
        let total = if navigation {
            &mut boilerplate
        } else {
            &mut visible
        };
        let count = text
            .chars()
            .filter(|c| c.is_alphanumeric())
            .take(400 - *total)
            .count();
        *total += count;
        if semantic && !navigation {
            content_text += count;
        }
        if complete && !navigation && count > 0 {
            visible_headline |= headline;
            if !headline
                && !control
                && count >= if linked { 48 } else { 24 }
                && !multiple_prose_blocks
                && let Some(parent) = node.parent().and_then(scraper::ElementRef::wrap)
                && matches!(parent.value().name(), "p" | "div")
            {
                let first = first_prose_block.get_or_insert(parent.id());
                multiple_prose_blocks = *first != parent.id();
            }
        }
        // Short server-rendered chapters/articles can be complete even with scripts.
        if visible >= 400 || content_text >= 120 {
            return (true, false);
        }
    }
    (
        complete
            && !empty_mount
            && ((!main_region && visible + boilerplate >= 400)
                // Some server-rendered indexes use layout divs or custom elements.
                || (visible_headline && multiple_prose_blocks && visible >= 250)),
        external
            || scripts >= 3
            || (empty_mount && script_content)
            || (visible == 0 && boilerplate == 0 && redirect_title && inline_navigation),
    )
}

fn executable_script(element: &scraper::node::Element) -> bool {
    let kind = element.attr("type").unwrap_or("").trim();
    element.name() == "script"
        && (kind.is_empty()
            || ["module", "text/javascript", "application/javascript"]
                .iter()
                .any(|name| kind.eq_ignore_ascii_case(name)))
}

fn script_source(element: &scraper::node::Element) -> bool {
    element
        .attr("src")
        .is_some_and(|src| !src.trim().is_empty())
}

fn inline_script(node: scraper::ElementRef<'_>) -> bool {
    node.children().any(|child| {
        child
            .value()
            .as_text()
            .is_some_and(|text| !text.trim().is_empty())
    })
}

fn main_region_element(element: &scraper::node::Element) -> bool {
    matches!(element.name(), "main" | "article")
        || element
            .attr("role")
            .is_some_and(|role| role.eq_ignore_ascii_case("main"))
}

/// Turn inline markdown links into numbered citations plus a reference list.
pub fn cite_markdown(markdown: &str) -> (String, String) {
    crate::markdown_citations(markdown)
}

/// `<meta charset>` when the HTTP header did not name one.
pub fn meta_charset(body: &[u8]) -> Option<String> {
    let head = String::from_utf8_lossy(&body[..body.len().min(1024)]);
    let doc = scraper::Html::parse_document(&head);
    let selector = scraper::Selector::parse("meta").expect("static selector");
    for meta in doc.select(&selector) {
        if let Some(label) = meta.value().attr("charset") {
            return Some(label.trim().to_owned());
        }
        if meta
            .value()
            .attr("http-equiv")
            .is_some_and(|v| v.eq_ignore_ascii_case("content-type"))
            && let Some(content) = meta.value().attr("content")
        {
            for part in content.split(';') {
                if let Some((key, value)) = part.split_once('=')
                    && key.trim().eq_ignore_ascii_case("charset")
                {
                    return Some(value.trim().trim_matches(['\"', '\'']).to_owned());
                }
            }
        }
    }
    None
}

/// Internal bounded download snapshot; never an externally trusted page result.
#[derive(Debug)]
pub struct BodyPrefix {
    pub page: FetchedPage,
    pub encoded: bool,
}

#[cfg(test)]
mod tests {
    use super::{
        challenge_signature, find_ci, has_content_tag, html_redirect_location, remove_ci,
        strip_block_phrases, strip_embedded, visible_text, visible_trimmed_exceeds,
    };

    fn find_ci_scalar(hay: &[u8], needle: &[u8]) -> Option<usize> {
        if needle.is_empty() || hay.len() < needle.len() {
            return None;
        }
        let first = needle[0].to_ascii_lowercase();
        for i in 0..=hay.len() - needle.len() {
            if hay[i].to_ascii_lowercase() != first {
                continue;
            }
            if hay[i..i + needle.len()].eq_ignore_ascii_case(needle) {
                return Some(i);
            }
        }
        None
    }

    #[test]
    fn page_scans_match_the_byte_loop() {
        assert_eq!(find_ci(b"xxAbCyy", b"abc"), Some(2));
        assert_eq!(find_ci(b"aaaa", b"aa"), Some(0));
        assert_eq!(find_ci(b"a", b"ab"), None);
        assert_eq!(find_ci(b"", b"a"), None);
        assert_eq!(find_ci(b"zz", b""), None);
        assert_eq!(visible_text(b"a<b>c</b>d<"), "acd<");
        assert_eq!(
            visible_text(&[0xff, b'z']),
            format!("{}z", char::from(0xff))
        );
        assert_eq!(
            strip_embedded(b"a<script>SECRET</script>b<style>x</style>c"),
            b"abc"
        );
        assert_eq!(strip_embedded(b"a<SCRIPT>x</ScRiPt>b"), b"ab");
        assert_eq!(strip_embedded(b"keep <notscript>"), b"keep <notscript>");
        assert!(has_content_tag(b"<div><P>x</p>"));
        assert!(!has_content_tag(b"<preface>"));
        assert_eq!(
            remove_ci("café Pardon Our Interruption!", "pardon our interruption"),
            "café !"
        );
        assert_eq!(
            strip_block_phrases(
                "Just Pardon Our Interruptiona moment".into(),
                &["Pardon Our Interruption", "Just a moment"],
            ),
            ""
        );
        assert_eq!(
            strip_block_phrases("article text".into(), &["Just a moment"]),
            "article text"
        );
        let samples: &[&[u8]] = &[
            b"  hello <b>there</b> ",
            b"<script>SECRET SECRET</script><p>ok</p>",
            b"<style>body{}</style>x",
            b"no tag",
            &[0xff, b' ', b'z'],
            b"<div",
            b"<\n>",
        ];
        for sample in samples {
            let old = visible_text(&strip_embedded(sample)).trim().chars().count();
            assert_eq!(
                visible_trimmed_exceeds(sample, old),
                false,
                "{}",
                String::from_utf8_lossy(sample)
            );
            if old > 0 {
                assert!(visible_trimmed_exceeds(sample, old - 1));
            }
        }
        let mut boundary = Vec::new();
        boundary.extend(std::iter::repeat(b'a').take(150));
        boundary.extend(br#"<a href="https://example.com/next">Click here</a>"#);
        assert_eq!(
            html_redirect_location(200, &boundary, "https://example.com/").as_deref(),
            Some("https://example.com/next")
        );
        boundary.splice(150..150, std::iter::once(b'a'));
        assert!(html_redirect_location(200, &boundary, "https://example.com/").is_none());
        let mut script = b"<script>".to_vec();
        script.extend(std::iter::repeat(b'x').take(50_000));
        script.extend(br#"</script><a href="https://example.com/next">Click here</a>"#);
        assert_eq!(
            html_redirect_location(200, &script, "https://example.com/").as_deref(),
            Some("https://example.com/next")
        );
        assert!(
            challenge_signature(b"<h1>JUST A MOMENT</h1>")
                .unwrap()
                .contains("Just a moment")
        );
        assert!(challenge_signature(b"challenge-form only").is_none());

        let needles: &[&[u8]] = &[
            b"Access Denied",
            b"<script",
            b"</script>",
            b"Just a moment",
            b"p",
        ];
        let mut hay = Vec::new();
        for i in 0..4_000 {
            hay.extend(format!("<div class='x{i}'>text </div>\n").into_bytes());
        }
        hay.extend(b"<p>Access Denied tail</p>");
        for needle in needles {
            assert_eq!(find_ci(&hay, needle), find_ci_scalar(&hay, needle));
        }

        if std::env::var_os("CRAWL4RS_SCAN_BENCH").is_some() {
            let mut wide = Vec::new();
            for i in 0..40_000 {
                wide.extend(format!("<div class='x{i}'>text </div>\n").into_bytes());
            }
            wide.extend(b"<p>Access Denied tail</p>");
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for needle in needles {
                    std::hint::black_box(find_ci(&wide, needle));
                }
            }
            let fast = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for needle in needles {
                    std::hint::black_box(find_ci_scalar(&wide, needle));
                }
            }
            let slow = started.elapsed();
            eprintln!(
                "page_scan fast={fast:?} scalar={slow:?} bytes={} repeats=8",
                wide.len()
            );
            let started = std::time::Instant::now();
            for _ in 0..8 {
                std::hint::black_box(visible_text(&wide));
            }
            eprintln!("visible_text {:?}", started.elapsed());
            let started = std::time::Instant::now();
            for _ in 0..8 {
                let cleaned = strip_embedded(&wide);
                let text = strip_block_phrases(
                    visible_text(&cleaned),
                    &[
                        "Pardon Our Interruption",
                        "Sorry, you have been blocked",
                        "Attention Required! | Cloudflare",
                        "blocked by network security",
                        "Sucuri WebSite Firewall",
                        "Incapsula incident ID",
                        "Just a moment",
                    ],
                );
                std::hint::black_box(text);
            }
            eprintln!("article text {:?}", started.elapsed());
            let started = std::time::Instant::now();
            for _ in 0..8 {
                let cleaned = strip_embedded(&wide);
                std::hint::black_box(visible_text(&cleaned).trim().chars().count() > 160);
            }
            let full = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                std::hint::black_box(visible_trimmed_exceeds(&wide, 160));
            }
            eprintln!("redirect guard full {full:?} early {:?}", started.elapsed());
            let phrases: &[&[u8]] = &[
                b"Pardon Our Interruption",
                b"reference #",
                b"challenge-form",
                b"__cf_chl_f_tk=",
                b"Sorry, you have been blocked",
                b"Attention Required! | Cloudflare",
                b"cf-error-code",
                b"/cdn-cgi/challenge-platform/",
                b"orchestrate",
                b"challenges.cloudflare.com/turnstile/v0/api.js",
                b"Verify to continue",
                b"Checking if the site connection is secure",
                b"window._pxAppId",
                b"captcha.px-cdn.net",
                b"captcha-delivery.com",
                b"_Incapsula_Resource",
                b"Incapsula incident ID",
                b"Sucuri WebSite Firewall",
                b"KPSDK.scriptStart",
                b"KPSDK.now()",
                b"blocked by network security",
                b"Just a moment",
            ];
            let started = std::time::Instant::now();
            for _ in 0..8 {
                for phrase in phrases {
                    std::hint::black_box(find_ci(&wide, phrase));
                }
            }
            let separate = started.elapsed();
            let started = std::time::Instant::now();
            for _ in 0..8 {
                std::hint::black_box(challenge_signature(&wide));
            }
            eprintln!(
                "challenge separate {separate:?} combined {:?}",
                started.elapsed()
            );
        }
    }
}
