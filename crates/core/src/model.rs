use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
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
            mhtml: None,
            network_requests: Vec::new(),
            console_messages: Vec::new(),
            session_id: None,
            set_cookies: Vec::new(),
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
    pub mhtml: Option<String>,
    pub network_requests: Vec<serde_json::Value>,
    pub console_messages: Vec<serde_json::Value>,
    pub set_cookies: Vec<(String, String)>,
}

impl Default for FetchedPage {
    fn default() -> Self {
        Self {
            url: String::new(),
            final_url: String::new(),
            status: 0,
            headers: Vec::new(),
            body: Vec::new(),
            early_links: Vec::new(),
            screenshot: None,
            pdf: None,
            js_result: None,
            mhtml: None,
            network_requests: Vec::new(),
            console_messages: Vec::new(),
            set_cookies: Vec::new(),
        }
    }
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

/// Why this response cannot be used. A real article is not blocked just because
/// it mentions captcha, and a 403 that still carries the page is kept.
/// 429 and empty or challenge-only bodies are the failures.
pub fn block_reason(status: u16, body: &[u8]) -> Option<&'static str> {
    if status == 429 {
        return Some("HTTP 429 Too Many Requests");
    }
    if let Some(reason) = challenge_reason(body) {
        return Some(reason);
    }
    if looks_like_data(body) || usable_content(body) {
        return None;
    }
    Some("Near-empty content")
}

/// Visible text long enough to keep, or a content tag that actually has text.
pub fn usable_content(body: &[u8]) -> bool {
    let cleaned = strip_embedded(body);
    let mut text = visible_text(&cleaned);
    for phrase in [
        "Pardon Our Interruption",
        "blocked by network security",
        "Sucuri WebSite Firewall",
        "Incapsula incident ID",
    ] {
        text = remove_ci(&text, phrase);
    }
    let trimmed = text.trim();
    if trimmed.chars().count() >= 50 {
        return true;
    }
    !trimmed.is_empty() && has_content_tag(&cleaned)
}

fn remove_ci(hay: &str, needle: &str) -> String {
    let lower = hay.to_ascii_lowercase();
    let target = needle.to_ascii_lowercase();
    let mut out = String::new();
    let mut i = 0;
    let bytes = hay.as_bytes();
    while i < bytes.len() {
        if lower[i..].starts_with(&target) {
            i += needle.len();
            continue;
        }
        let ch = hay[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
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
    find_ci(head, b"<pre").is_some() && (find_ci(head, b"{").is_some() || find_ci(head, b"[").is_some())
}

fn challenge_reason(body: &[u8]) -> Option<&'static str> {
    let sample = &body[..body.len().min(200_000)];
    if find_ci(sample, b"Pardon Our Interruption").is_some() {
        return Some("Akamai challenge (Pardon Our Interruption)");
    }
    if akamai_reference(sample) {
        return Some("Akamai block (Reference #)");
    }
    if find_ci(sample, b"challenge-form").is_some() && find_ci(sample, b"__cf_chl_f_tk=").is_some() {
        return Some("Cloudflare challenge form");
    }
    if find_ci(sample, b"Sorry, you have been blocked").is_some()
        || find_ci(sample, b"Attention Required! | Cloudflare").is_some()
    {
        return Some("Cloudflare firewall block");
    }
    if cf_error_code(sample) {
        return Some("Cloudflare firewall block");
    }
    if find_ci(sample, b"/cdn-cgi/challenge-platform/").is_some() && find_ci(sample, b"orchestrate").is_some()
    {
        return Some("Cloudflare JS challenge");
    }
    if find_ci(sample, b"window._pxAppId").is_some() {
        return Some("PerimeterX block");
    }
    if find_ci(sample, b"captcha.px-cdn.net").is_some() {
        return Some("PerimeterX captcha");
    }
    if find_ci(sample, b"captcha-delivery.com").is_some() {
        return Some("DataDome captcha");
    }
    if find_ci(sample, b"_Incapsula_Resource").is_some() {
        return Some("Imperva/Incapsula block");
    }
    if find_ci(sample, b"Incapsula incident ID").is_some() {
        return Some("Imperva/Incapsula incident");
    }
    if find_ci(sample, b"Sucuri WebSite Firewall").is_some() {
        return Some("Sucuri firewall block");
    }
    if find_ci(sample, b"KPSDK.scriptStart").is_some() && find_ci(sample, b"KPSDK.now()").is_some() {
        return Some("Kasada challenge");
    }
    if find_ci(sample, b"blocked by network security").is_some() {
        return Some("Network security block");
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
        if window.windows(4).any(|w| w.iter().all(|b| b.is_ascii_digit())) {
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
        b"article", b"section", b"pre", b"td", b"li", b"h1", b"h2", b"h3", b"h4", b"h5", b"h6", b"p", b"a",
    ];
    let mut i = 0;
    while i < html.len() {
        if html[i] == b'<' {
            let rest = &html[i + 1..];
            for tag in TAGS {
                if rest.len() >= tag.len() && rest[..tag.len()].eq_ignore_ascii_case(tag) {
                    let boundary = rest.get(tag.len()).copied().unwrap_or(b' ');
                    if !boundary.is_ascii_alphanumeric() {
                        return true;
                    }
                }
            }
        }
        i += 1;
    }
    false
}

fn visible_text(html: &[u8]) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < html.len() {
        if html[i] == b'<' {
            if let Some(end) = html[i + 1..].iter().position(|b| *b == b'>') {
                i += end + 2;
                continue;
            }
        }
        out.push(html[i] as char);
        i += 1;
    }
    out
}

fn strip_embedded(html: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(html.len());
    let mut i = 0;
    while i < html.len() {
        if starts_ci(&html[i..], b"<script") {
            i = skip_until(&html[i..], b"</script>").map(|n| i + n).unwrap_or(html.len());
            continue;
        }
        if starts_ci(&html[i..], b"<style") {
            i = skip_until(&html[i..], b"</style>").map(|n| i + n).unwrap_or(html.len());
            continue;
        }
        out.push(html[i]);
        i += 1;
    }
    out
}

fn skip_until(hay: &[u8], needle: &[u8]) -> Option<usize> {
    find_ci(hay, needle).map(|pos| pos + needle.len())
}

fn starts_ci(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len() && hay[..needle.len()].eq_ignore_ascii_case(needle)
}

fn find_ci(hay: &[u8], needle: &[u8]) -> Option<usize> {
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

fn trim_ascii(body: &[u8]) -> &[u8] {
    let start = body.iter().position(|b| !b.is_ascii_whitespace()).unwrap_or(body.len());
    let end = body.iter().rposition(|b| !b.is_ascii_whitespace()).map(|i| i + 1).unwrap_or(start);
    &body[start..end]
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

/// Turn inline markdown links into numbered citations plus a reference list.
pub fn cite_markdown(markdown: &str) -> (String, String) {
    let mut out = String::with_capacity(markdown.len());
    let mut refs: Vec<(String, String)> = Vec::new();
    let mut rest = markdown;
    while let Some(start) = rest.find('[') {
        let image = rest[..start].ends_with('!');
        out.push_str(&rest[..start]);
        if image {
            out.push('[');
            rest = &rest[start + 1..];
            continue;
        }
        let after = &rest[start..];
        if let Some((text, url, consumed)) = split_md_link(after) {
            let n = refs.len() + 1;
            refs.push((text.clone(), url));
            if text.is_empty() {
                out.push_str(&format!("[{n}]"));
            } else {
                out.push_str(&text);
                out.push_str(&format!("[{n}]"));
            }
            rest = &after[consumed..];
        } else {
            out.push('[');
            rest = &rest[start + 1..];
        }
    }
    out.push_str(rest);
    let mut references = String::new();
    for (i, (text, url)) in refs.iter().enumerate() {
        if text.is_empty() {
            references.push_str(&format!("[{}]: {url}\n", i + 1));
        } else {
            references.push_str(&format!("[{}]: {url} \"{text}\"\n", i + 1));
        }
    }
    (out, references)
}

fn split_md_link(s: &str) -> Option<(String, String, usize)> {
    if !s.starts_with('[') {
        return None;
    }
    let close = s.find("](")?;
    let text = s[1..close].to_string();
    if text.contains('\n') {
        return None;
    }
    let url_start = close + 2;
    let tail = &s[url_start..];
    let end = find_link_end(tail)?;
    let inside = tail[..end].trim();
    let url = inside.split_whitespace().next()?.trim_matches('"').to_string();
    if url.is_empty() || url.contains(' ') {
        return None;
    }
    Some((text, url, url_start + end + 1))
}

fn find_link_end(tail: &str) -> Option<usize> {
    let bytes = tail.as_bytes();
    let mut quote = false;
    for (i, byte) in bytes.iter().enumerate() {
        match byte {
            b'"' => quote = !quote,
            b')' if !quote => return Some(i),
            _ => {}
        }
    }
    None
}

/// `<meta charset>` when the HTTP header did not name one.
pub fn meta_charset(body: &[u8]) -> Option<String> {
    let head = &body[..body.len().min(8 * 1024)];
    let lower = head.to_ascii_lowercase();
    let key = b"charset=";
    let pos = lower.windows(key.len()).position(|w| w == key)?;
    let rest = &head[pos + key.len()..];
    let rest = rest.strip_prefix(b"\"").or_else(|| rest.strip_prefix(b"'")).unwrap_or(rest);
    let end = rest
        .iter()
        .position(|b| !b.is_ascii_alphanumeric() && *b != b'-' && *b != b'_')
        .unwrap_or(rest.len());
    if end == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(&rest[..end]).into_owned())
}
