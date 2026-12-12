use async_trait::async_trait;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub(crate) const MAX_PAGE_REDIRECTS: usize = 5;
pub(crate) const MAX_BATCH_CONCURRENCY: usize = 1024;
const MAX_BATCH_CONFIGS: usize = 100;

pub fn default_user_agent() -> String {
    // Crawlers must identify themselves truthfully. Operators may override
    // this with a stable, documented identity and contact URL, but it must
    // never default to a browser impersonation string.
    std::env::var("OXCRAWL_USER_AGENT")
        .or_else(|_| std::env::var("OXCRAWL_USER_AGENT"))
        .ok()
        .filter(|value| valid_header_value(value))
        .unwrap_or_else(|| {
            format!(
                "oxcrawl/{} (+https://github.com/oxcrawl/core)",
                env!("CARGO_PKG_VERSION")
            )
        })
}

fn valid_header_value(value: &str) -> bool {
    !value.trim().is_empty() && value.bytes().all(|byte| byte.is_ascii() && byte >= 0x20)
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BrowserConfig {
    /// Internal transport policy, never configurable through request JSON.
    #[serde(skip)]
    pub signed_transport: bool,
    pub browser_type: BrowserKind,
    pub headless: bool,
    pub viewport_width: u32,
    pub viewport_height: u32,
    pub user_agent: String,
    pub proxy: Option<ProxyConfig>,
    pub verbose: bool,
    #[serde(default)]
    pub user_data_dir: Option<String>,
    #[serde(default)]
    pub ignore_https_errors: bool,
    #[serde(default)]
    pub text_mode: bool,
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub cookies: Vec<Cookie>,
}

impl fmt::Debug for BrowserConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrowserConfig")
            .field("browser_type", &self.browser_type)
            .field("headless", &self.headless)
            .field("viewport", &(self.viewport_width, self.viewport_height))
            .field("signed_transport", &self.signed_transport)
            .field("has_proxy", &self.proxy.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for BrowserConfig {
    fn default() -> Self {
        Self {
            signed_transport: false,
            browser_type: BrowserKind::Chromium,
            headless: true,
            viewport_width: 1280,
            viewport_height: 720,
            user_agent: default_user_agent(),
            proxy: None,
            verbose: false,
            user_data_dir: None,
            // Do not suppress TLS failures when visiting protected sites.
            ignore_https_errors: false,
            text_mode: false,
            extra_args: Vec::new(),
            headers: Vec::new(),
            cookies: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum BrowserKind {
    #[default]
    Chromium,
    Firefox,
    Webkit,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct Cookie {
    pub name: String,
    pub value: String,
    #[serde(default)]
    pub domain: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProxyConfig {
    pub server: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl fmt::Debug for Cookie {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cookie").finish_non_exhaustive()
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("has_username", &self.username.is_some())
            .field("has_password", &self.password.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheMode {
    Enabled,
    #[default]
    Disabled,
    ReadOnly,
    WriteOnly,
    Bypass,
}

impl CacheMode {
    pub fn reads(self) -> bool {
        matches!(self, Self::Enabled | Self::ReadOnly)
    }

    pub fn writes(self) -> bool {
        matches!(self, Self::Enabled | Self::WriteOnly)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FetchMode {
    /// Render with Chromium.
    Browser,
    /// HTTP only. The result stays on this response.
    Http,
    /// HTTP first. A JavaScript shell may be handed to the browser.
    #[default]
    Auto,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MarkdownSource {
    Raw,
    #[default]
    Cleaned,
    Fit,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ContentFilterKind {
    #[default]
    None,
    Pruning,
    Bm25,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DeepStrategy {
    #[default]
    Bfs,
    Dfs,
    BestFirst,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum SitemapMode {
    #[default]
    Include,
    Skip,
    Only,
}

/// One browser step. At most 50 steps, and the waits add up to at most 60 seconds.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PageAction {
    Wait {
        #[serde(default)]
        milliseconds: Option<u64>,
        #[serde(default)]
        selector: Option<String>,
    },
    Click {
        selector: String,
        #[serde(default)]
        all: bool,
    },
    Write {
        text: String,
    },
    Press {
        key: String,
    },
    Scroll {
        #[serde(default)]
        direction: Option<String>,
        #[serde(default)]
        selector: Option<String>,
    },
    Screenshot {
        #[serde(default)]
        full_page: bool,
    },
    Scrape,
    ExecuteJavascript {
        script: String,
    },
    Pdf {
        #[serde(default)]
        format: Option<String>,
        #[serde(default)]
        landscape: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttributeSelector {
    pub selector: String,
    pub attribute: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ChangeTracking {
    /// `git_diff`, `json`, or both. Empty means both.
    #[serde(default)]
    pub modes: Vec<String>,
    #[serde(default)]
    pub tag: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DeepCrawlConfig {
    pub strategy: DeepStrategy,
    pub max_depth: u32,
    pub max_pages: usize,
    pub include_external: bool,
    // JSON has no negative infinity; omitting the sentinel restores the same
    // default on decode and keeps default crawl options usable over the wire.
    #[serde(skip_serializing_if = "unbounded_score_threshold")]
    pub score_threshold: f64,
    pub allow_domains: Vec<String>,
    pub block_domains: Vec<String>,
    pub url_patterns: Vec<String>,
    pub keywords: Vec<String>,
    pub checkpoint_path: Option<String>,
    pub resume: bool,
    #[serde(default = "default_true")]
    pub seed_sitemap: bool,
    #[serde(default)]
    pub include_paths: Vec<String>,
    #[serde(default)]
    pub exclude_paths: Vec<String>,
    #[serde(default)]
    pub regex_on_full_url: bool,
    /// Compare the registrable host. False keeps the crawl on the exact host.
    #[serde(default)]
    pub allow_subdomains: bool,
    #[serde(default)]
    pub sitemap: SitemapMode,
    #[serde(default)]
    pub deduplicate_similar: bool,
    #[serde(default)]
    pub ignore_query: bool,
    /// Milliseconds between local page fetches or before regional discovery.
    /// At most 300 seconds.
    #[serde(default)]
    pub delay_ms: u64,
}

impl DeepCrawlConfig {
    /// Validates the delay used for local and persisted regional traversals.
    ///
    /// # Errors
    ///
    /// Returns an error when the delay exceeds 300 seconds.
    pub fn checked_delay(delay_ms: u64) -> Result<Duration, &'static str> {
        if delay_ms > 300_000 {
            return Err("deep.delay_ms must be <=300000 milliseconds");
        }
        Ok(Duration::from_millis(delay_ms))
    }
}

fn unbounded_score_threshold(score: &f64) -> bool {
    *score == f64::NEG_INFINITY
}

impl Default for DeepCrawlConfig {
    fn default() -> Self {
        Self {
            strategy: DeepStrategy::Bfs,
            max_depth: 1,
            max_pages: 50,
            include_external: false,
            score_threshold: f64::NEG_INFINITY,
            allow_domains: Vec::new(),
            block_domains: Vec::new(),
            url_patterns: Vec::new(),
            keywords: Vec::new(),
            checkpoint_path: None,
            resume: false,
            seed_sitemap: true,
            include_paths: Vec::new(),
            exclude_paths: Vec::new(),
            regex_on_full_url: false,
            allow_subdomains: false,
            sitemap: SitemapMode::Include,
            deduplicate_similar: false,
            ignore_query: false,
            delay_ms: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdaptiveConfig {
    pub query: String,
    pub confidence_threshold: f64,
    pub max_pages: usize,
    pub top_k_links: usize,
    pub min_gain: f64,
    pub use_embeddings: bool,
}

impl Default for AdaptiveConfig {
    fn default() -> Self {
        Self {
            query: String::new(),
            confidence_threshold: 0.7,
            max_pages: 20,
            top_k_links: 3,
            min_gain: 0.05,
            use_embeddings: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    #[default]
    Text,
    Attribute,
    Html,
    Regex,
    List,
    Nested,
    NestedList,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CssField {
    pub name: String,
    #[serde(default)]
    pub selector: String,
    #[serde(default, alias = "attribute")]
    pub attr: Option<String>,
    #[serde(default, rename = "type")]
    pub kind: FieldType,
    #[serde(default)]
    pub pattern: Option<String>,
    #[serde(default)]
    pub fields: Vec<CssField>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CssSchema {
    #[serde(default)]
    pub name: String,
    #[serde(default, alias = "baseSelector")]
    pub base_selector: String,
    #[serde(default, alias = "baseFields")]
    pub base_fields: Vec<CssField>,
    #[serde(default)]
    pub fields: Vec<CssField>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct XPathField {
    pub name: String,
    #[serde(default)]
    pub expression: String,
    #[serde(default, alias = "selector")]
    pub selector: String,
    #[serde(default, rename = "type")]
    pub kind: FieldType,
    #[serde(default, alias = "attribute")]
    pub attr: Option<String>,
    #[serde(default)]
    pub pattern: Option<String>,
    #[serde(default)]
    pub fields: Vec<XPathField>,
}

impl XPathField {
    pub fn query(&self) -> &str {
        if self.expression.is_empty() {
            &self.selector
        } else {
            &self.expression
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct XPathSchema {
    #[serde(default)]
    pub name: String,
    #[serde(default, alias = "baseSelector")]
    pub base_selector: String,
    #[serde(default, alias = "baseFields")]
    pub base_fields: Vec<XPathField>,
    #[serde(default)]
    pub fields: Vec<XPathField>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ChunkKind {
    #[default]
    Words,
    Sentence,
    Regex,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RegexInput {
    Html,
    #[default]
    Markdown,
    FitHtml,
    Text,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExtractionMode {
    #[default]
    None,
    Css(CssSchema),
    XPath(XPathSchema),
    Llm {
        instruction: String,
        #[serde(default = "default_chunk_words")]
        chunk_words: usize,
        #[serde(default)]
        overlap_words: usize,
        #[serde(default)]
        schema: Option<serde_json::Value>,
        #[serde(default)]
        chunking: ChunkKind,
        #[serde(default)]
        chunk_pattern: String,
    },
    Regex {
        #[serde(default)]
        patterns: Vec<String>,
        #[serde(default)]
        custom: BTreeMap<String, String>,
        #[serde(default)]
        input: RegexInput,
    },
}

fn default_chunk_words() -> usize {
    800
}

fn default_word_count() -> usize {
    0
}

fn default_image_words() -> usize {
    1
}

fn default_page_timeout() -> u64 {
    30_000
}

fn default_scroll_delay() -> u64 {
    200
}

fn default_method() -> String {
    "GET".into()
}

fn default_semaphore() -> usize {
    64
}

fn default_scroll_count() -> u32 {
    10
}

fn default_scroll_by() -> String {
    "container_height".into()
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WaitUntil {
    #[default]
    #[serde(rename = "load", skip_deserializing)]
    Default,
    DomContentLoaded,
    Load,
    NetworkIdle,
}

impl WaitUntil {
    fn is_default(&self) -> bool {
        *self == Self::Default
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    #[default]
    Or,
    And,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum UrlMatcher {
    One(String),
    Many(Vec<String>),
}

impl UrlMatcher {
    pub fn matches(&self, url: &str, mode: MatchMode) -> bool {
        match self {
            Self::One(pattern) => glob_url(pattern, url),
            Self::Many(patterns) => match mode {
                MatchMode::Or => patterns.iter().any(|pattern| glob_url(pattern, url)),
                MatchMode::And => {
                    !patterns.is_empty() && patterns.iter().all(|pattern| glob_url(pattern, url))
                }
            },
        }
    }
}

/// Matches a substring when there is no wildcard. A `*` matches any sequence
/// of characters, with literal prefixes and suffixes anchored to the input.
pub fn glob_url(pattern: &str, url: &str) -> bool {
    let Some((prefix, tail)) = pattern.split_once('*') else {
        return url.contains(pattern);
    };
    let (middle, suffix) = tail.rsplit_once('*').unwrap_or(("", tail));
    let Some(mut rest) = url
        .strip_prefix(prefix)
        .and_then(|url| url.strip_suffix(suffix))
    else {
        return false;
    };
    for part in middle.split('*').filter(|part| !part.is_empty()) {
        let Some(offset) = rest.find(part) else {
            return false;
        };
        rest = &rest[offset + part.len()..];
    }
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeolocationConfig {
    pub latitude: f64,
    pub longitude: f64,
    #[serde(default = "default_geo_accuracy")]
    pub accuracy: f64,
}

fn default_geo_accuracy() -> f64 {
    100.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VirtualScrollConfig {
    pub container_selector: String,
    #[serde(default = "default_scroll_count")]
    pub scroll_count: u32,
    #[serde(default = "default_scroll_by")]
    pub scroll_by: String,
    #[serde(default = "default_scroll_delay")]
    pub wait_after_scroll_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct HookAction {
    pub js: Vec<String>,
    pub headers: Vec<(String, String)>,
}

/// Browser callbacks. They return CDP-sized actions, not a Playwright page.
#[async_trait]
pub trait PageHooks: Send + Sync {
    async fn before_goto(&self, _url: &str) -> HookAction {
        HookAction::default()
    }
    async fn after_goto(&self, _url: &str) -> HookAction {
        HookAction::default()
    }
    async fn before_retrieve_html(&self, _url: &str) -> HookAction {
        HookAction::default()
    }
    async fn before_return_html(&self, _url: &str, html: &str) -> String {
        html.to_string()
    }
}

pub struct NoHooks;

#[async_trait]
impl PageHooks for NoHooks {}

#[derive(Clone)]
pub struct SharedHooks(pub Arc<dyn PageHooks>);

impl std::fmt::Debug for SharedHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedHooks")
    }
}

fn string_or_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::String(text) => Ok(vec![text]),
        serde_json::Value::Array(items) => items
            .into_iter()
            .map(|item| {
                item.as_str()
                    .map(|s| s.to_string())
                    .ok_or_else(|| serde::de::Error::custom("js_code entries must be strings"))
            })
            .collect(),
        _ => Err(serde::de::Error::custom(
            "js_code must be a string or a list",
        )),
    }
}

fn cookies_flexible<'de, D>(deserializer: D) -> Result<Vec<Cookie>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::Array(items) => items
            .into_iter()
            .map(|item| match item {
                serde_json::Value::Array(pair) if pair.len() == 2 => Ok(Cookie {
                    name: pair[0].as_str().unwrap_or("").to_string(),
                    value: pair[1].as_str().unwrap_or("").to_string(),
                    ..Cookie::default()
                }),
                serde_json::Value::Object(_) => {
                    serde_json::from_value(item).map_err(serde::de::Error::custom)
                }
                _ => Err(serde::de::Error::custom(
                    "cookie must be an object or a pair",
                )),
            })
            .collect(),
        serde_json::Value::Object(map) => Ok(map
            .into_iter()
            .map(|(name, value)| Cookie {
                name,
                value: value.as_str().unwrap_or("").to_string(),
                ..Cookie::default()
            })
            .collect()),
        _ => Err(serde::de::Error::custom(
            "cookies must be a list or an object",
        )),
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CrawlerRunConfig {
    #[serde(skip)]
    pub body_prefix: Option<oxcrawl_async::sync::mpsc::Sender<crate::BodyPrefix>>,

    /// Emit bounded provisional text for an explicitly requested page stream.
    #[serde(default)]
    pub emit_preview: bool,

    /// Trusted gateway metadata; never copied from public page options.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing: Option<crate::publisher_billing::BillingBudget>,
    #[serde(skip)]
    pub execution: Option<std::sync::Arc<crate::ExecutionContext>>,
    pub content_purpose: crate::ContentPurpose,
    pub saving_mode: crate::SavingMode,
    pub allow_policy_downgrade: bool,
    pub site_policies: Vec<crate::SitePolicy>,
    pub cache_mode: CacheMode,
    pub check_cache_freshness: bool,
    /// When false, this crawl does not fetch robots.txt or apply its allow
    /// rules and content signals. Response headers are still checked.
    pub check_robots_txt: bool,
    /// Per-host request rate override for this crawl. The crawler's configured
    /// maximum rate remains an upper bound.
    #[serde(default)]
    pub host_rps: Option<f64>,
    pub fetch_mode: FetchMode,
    pub markdown_source: MarkdownSource,
    pub content_filter: ContentFilterKind,
    #[serde(default = "default_word_count")]
    pub word_count_threshold: usize,
    pub excluded_tags: Vec<String>,
    pub exclude_external_links: bool,
    pub css_selector: Option<String>,
    #[serde(default)]
    pub target_elements: Vec<String>,
    #[serde(default)]
    pub excluded_selector: Option<String>,
    #[serde(default)]
    pub only_text: bool,
    #[serde(default)]
    pub keep_data_attributes: bool,
    #[serde(default)]
    pub remove_forms: bool,
    #[serde(default)]
    pub exclude_social_media_links: bool,
    #[serde(default)]
    pub exclude_domains: Vec<String>,
    #[serde(default)]
    pub exclude_external_images: bool,
    #[serde(default)]
    pub image_score_threshold: i32,
    #[serde(default = "default_image_words")]
    pub image_description_min_word_threshold: usize,
    pub screenshot: bool,
    pub pdf: bool,
    #[serde(default)]
    pub capture_mhtml: bool,
    #[serde(default)]
    pub capture_network_requests: bool,
    #[serde(default)]
    pub capture_console_messages: bool,
    pub prefetch: bool,
    pub prettiify: bool,
    #[serde(default = "default_page_timeout", alias = "page_timeout")]
    pub page_timeout_ms: u64,
    pub max_retries: u32,
    pub proxies: Vec<ProxyConfig>,
    pub user_agent: Option<String>,
    pub session_id: Option<String>,
    pub headers: Vec<(String, String)>,
    #[serde(default, deserialize_with = "cookies_flexible")]
    pub cookies: Vec<Cookie>,
    #[serde(default, deserialize_with = "string_or_list")]
    pub js_code: Vec<String>,
    #[serde(default, deserialize_with = "string_or_list")]
    pub js_code_before_wait: Vec<String>,
    #[serde(default)]
    pub js_only: bool,
    pub wait_for: Option<String>,
    #[serde(default, skip_serializing_if = "WaitUntil::is_default")]
    pub wait_until: WaitUntil,
    #[serde(default)]
    pub delay_before_return_html_ms: u64,
    #[serde(default)]
    pub scan_full_page: bool,
    #[serde(default = "default_scroll_delay")]
    pub scroll_delay_ms: u64,
    #[serde(default)]
    pub process_iframes: bool,
    /// Include composed content from open shadow roots in the captured HTML.
    #[serde(default)]
    pub flatten_shadow_dom: bool,
    #[serde(default)]
    pub remove_overlay_elements: bool,
    /// Skip media downloads for text acquisition. Visual/custom browser work
    /// retains full loading; Some(false) explicitly requests full resources.
    #[serde(default)]
    pub text_mode: Option<bool>,
    #[serde(default)]
    pub virtual_scroll: Option<VirtualScrollConfig>,
    #[serde(default)]
    pub locale: Option<String>,
    #[serde(default)]
    pub timezone_id: Option<String>,
    #[serde(default)]
    pub geolocation: Option<GeolocationConfig>,
    pub bm25_query: Option<String>,
    #[serde(default, alias = "extraction_strategy")]
    pub extraction: ExtractionMode,
    pub deep: Option<DeepCrawlConfig>,
    pub adaptive: Option<AdaptiveConfig>,
    pub http2_prior_knowledge: bool,
    #[serde(default = "default_method")]
    pub method: String,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default = "default_semaphore")]
    pub semaphore_count: usize,
    #[serde(default)]
    pub mean_delay_ms: u64,
    #[serde(default)]
    pub max_range_ms: u64,
    #[serde(default)]
    pub stream: bool,
    #[serde(default)]
    pub url_matcher: Option<UrlMatcher>,
    #[serde(default)]
    pub match_mode: MatchMode,
    #[serde(default)]
    pub c4a_script: Option<String>,
    /// Per-URL batch profiles. Profiles cannot contain another `configs` list.
    #[serde(default)]
    pub configs: Vec<CrawlerRunConfig>,
    /// Empty keeps the historical URL-only cache key. Public callers set `public` or `priv:{tenant}`.
    #[serde(default)]
    pub cache_scope: String,
    /// Reject `file://`, `raw://`, and non-public addresses before any fetch.
    #[serde(default)]
    pub public_only: bool,
    /// Ordered browser steps. They force the browser lane.
    #[serde(default)]
    pub actions: Vec<PageAction>,
    /// Return a cached page only when it is younger than this. `Some(0)` always fetches.
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub mobile: bool,
    #[serde(default)]
    pub attributes: Vec<AttributeSelector>,
    #[serde(default)]
    pub include_raw_html: bool,
    #[serde(default)]
    pub include_links: bool,
    #[serde(default)]
    pub include_images: bool,
    #[serde(default)]
    pub summary: bool,
    #[serde(default)]
    pub question: Option<String>,
    #[serde(default)]
    pub highlights: bool,
    #[serde(default)]
    pub branding: bool,
    #[serde(default)]
    pub product: bool,
    #[serde(default)]
    pub redact_pii: bool,
    #[serde(default)]
    pub check_prompt_injection: bool,
    /// Omit raw/processed HTML and capture bytes from the regular page result.
    /// Markdown, extracted data, request metadata, and service records can still be retained.
    #[serde(default)]
    pub zero_data_retention: bool,
    /// Read the cache only. A miss fails the page and does not open a socket.
    #[serde(default)]
    pub lockdown: bool,
    #[serde(default)]
    pub change: Option<ChangeTracking>,
    /// Fetch the given URLs and do not follow links.
    #[serde(default)]
    pub batch: bool,
    /// Allow one retry for a transient HTTP 503 in a batch page.
    #[serde(default)]
    pub batch_retry_503: bool,
    /// `None` parses PDF and images when the body is one of those types.
    /// `Some` is the allow-list. An empty list parses nothing.
    #[serde(default)]
    pub parsers: Option<Vec<String>>,
}

// Debug output is used in diagnostics. Keep arbitrary request contents out
// of it even when credentials are carried in headers, URLs or scripts.
impl fmt::Debug for CrawlerRunConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CrawlerRunConfig")
            .field("fetch_mode", &self.fetch_mode)
            .field("cache_mode", &self.cache_mode)
            .field("page_timeout_ms", &self.page_timeout_ms)
            .field("max_retries", &self.max_retries)
            .field("public_only", &self.public_only)
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl Default for CrawlerRunConfig {
    fn default() -> Self {
        Self {
            body_prefix: None,
            emit_preview: false,
            billing: None,
            execution: None,
            cache_mode: CacheMode::Disabled,
            check_cache_freshness: false,
            check_robots_txt: true,
            content_purpose: crate::ContentPurpose::Collection,
            saving_mode: crate::SavingMode::Full,
            allow_policy_downgrade: true,
            site_policies: Vec::new(),
            host_rps: None,
            fetch_mode: FetchMode::Auto,
            markdown_source: MarkdownSource::Cleaned,
            content_filter: ContentFilterKind::None,
            word_count_threshold: default_word_count(),
            excluded_tags: Vec::new(),
            exclude_external_links: false,
            css_selector: None,
            target_elements: Vec::new(),
            excluded_selector: None,
            only_text: false,
            keep_data_attributes: false,
            remove_forms: false,
            exclude_social_media_links: false,
            exclude_domains: Vec::new(),
            exclude_external_images: false,
            image_score_threshold: 0,
            image_description_min_word_threshold: default_image_words(),
            screenshot: false,
            pdf: false,
            capture_mhtml: false,
            capture_network_requests: false,
            capture_console_messages: false,
            prefetch: false,
            prettiify: false,
            page_timeout_ms: default_page_timeout(),
            max_retries: 0,
            proxies: Vec::new(),
            user_agent: None,
            session_id: None,
            headers: Vec::new(),
            cookies: Vec::new(),
            js_code: Vec::new(),
            js_code_before_wait: Vec::new(),
            js_only: false,
            wait_for: None,
            wait_until: WaitUntil::Default,
            delay_before_return_html_ms: 0,
            scan_full_page: false,
            scroll_delay_ms: default_scroll_delay(),
            process_iframes: false,
            flatten_shadow_dom: false,
            remove_overlay_elements: false,
            text_mode: None,
            virtual_scroll: None,
            locale: None,
            timezone_id: None,
            geolocation: None,
            bm25_query: None,
            extraction: ExtractionMode::None,
            deep: None,
            adaptive: None,
            http2_prior_knowledge: false,
            method: default_method(),
            body: None,
            semaphore_count: default_semaphore(),
            mean_delay_ms: 0,
            max_range_ms: 0,
            stream: false,
            url_matcher: None,
            match_mode: MatchMode::Or,
            c4a_script: None,
            configs: Vec::new(),
            cache_scope: String::new(),
            public_only: false,
            actions: Vec::new(),
            max_age_ms: None,
            mobile: false,
            attributes: Vec::new(),
            include_raw_html: false,
            include_links: false,
            include_images: false,
            summary: false,
            question: None,
            highlights: false,
            branding: false,
            product: false,
            redact_pii: false,
            check_prompt_injection: false,
            zero_data_retention: false,
            lockdown: false,
            change: None,
            batch: false,
            batch_retry_503: false,
            parsers: None,
        }
    }
}

impl CrawlerRunConfig {
    pub fn parses(&self, kind: &str) -> bool {
        match &self.parsers {
            None => matches!(
                kind,
                "pdf"
                    | "image"
                    | "docx"
                    | "pptx"
                    | "xlsx"
                    | "xls"
                    | "xlsb"
                    | "odt"
                    | "odp"
                    | "ods"
                    | "epub"
                    | "csv"
                    | "legacy_office"
            ),
            Some(kinds) => kinds.iter().any(|item| item == kind),
        }
    }
}

impl CrawlerRunConfig {
    pub(crate) fn uses_model_input(&self) -> bool {
        self.summary
            || self.question.is_some()
            || matches!(self.extraction, ExtractionMode::Llm { .. })
    }

    pub fn validate_model_purpose(&self) -> Result<(), String> {
        if self.uses_model_input() && self.content_purpose != crate::ContentPurpose::AiInput {
            return Err(
                "model extraction, summaries and questions require content_purpose=ai_input".into(),
            );
        }
        Ok(())
    }

    /// Shared by API admission, scheduling and direct SDK calls.
    ///
    /// # Errors
    ///
    /// Returns the first invalid page option or unsupported profile-list shape.
    pub fn validate(&self) -> Result<(), String> {
        Self::validate_batch_profiles(&self.configs)?;
        self.validate_page_options()?;
        self.configs
            .iter()
            .try_for_each(Self::validate_page_options)
    }

    pub(crate) fn validate_batch_profiles(configs: &[Self]) -> Result<(), &'static str> {
        if configs.len() > MAX_BATCH_CONFIGS {
            return Err("batch configs must contain <=100 entries");
        }
        if configs.iter().any(|config| !config.configs.is_empty()) {
            return Err("batch configs cannot contain nested configs");
        }
        Ok(())
    }

    fn validate_page_options(&self) -> Result<(), String> {
        self.validate_model_purpose()?;
        if let Some(budget) = &self.billing {
            budget.validate().map_err(|e| e.to_string())?;
        }
        if !matches!(self.cache_mode, CacheMode::Disabled | CacheMode::Bypass) {
            return Err(
                "cache_mode: cached responses are forbidden; use disabled or bypass".into(),
            );
        }
        if self.prefetch {
            return Err(
                "prefetch is discovery-only; crawl requires a complete response body".into(),
            );
        }
        if self
            .session_id
            .as_ref()
            .is_some_and(|id| id.is_empty() || id.len() > 256)
        {
            return Err("session_id must contain 1..=256 bytes".into());
        }
        if self.max_age_ms.is_some_and(|age| age > 0) {
            return Err("max_age_ms: must be zero; every crawl fetches a fresh response".into());
        }
        if self.check_cache_freshness || self.lockdown || self.js_only {
            return Err("check_cache_freshness, lockdown and js_only conflict with mandatory fresh navigation".into());
        }
        if self
            .headers
            .iter()
            .any(|(name, _)| conditional_header(name))
        {
            return Err(
                "headers: conditional and range requests cannot retrieve a fresh complete body"
                    .into(),
            );
        }
        if !self.method.eq_ignore_ascii_case("GET") && !self.method.eq_ignore_ascii_case("POST") {
            return Err("method: crawling supports GET or explicitly configured POST".into());
        }
        if self.fetch_mode == FetchMode::Http && self.requires_browser() {
            return Err("fetch_mode: http conflicts with browser-only options".into());
        }
        if self.page_timeout_ms == 0 || self.page_timeout_ms > 300_000 || self.max_retries > 5 {
            return Err("page_timeout_ms must be 1..=300000 and max_retries must be <=5".into());
        }
        if !(1..=MAX_BATCH_CONCURRENCY).contains(&self.semaphore_count) {
            return Err("semaphore_count must be 1..=1024".into());
        }
        if self.scroll_delay_ms > 60_000
            || self.virtual_scroll.as_ref().is_some_and(|scroll| {
                scroll.scroll_count > 100 || scroll.wait_after_scroll_ms > 60_000
            })
        {
            return Err("scroll count must be <=100 and scroll delays <=60000ms".into());
        }
        if let Some(deep) = &self.deep {
            if deep.max_pages == 0 || deep.max_pages > 100_000 || deep.max_depth > 100 {
                return Err("deep.max_pages must be 1..=100000 and max_depth <=100".into());
            }
            DeepCrawlConfig::checked_delay(deep.delay_ms)?;
        }
        if let Some(adaptive) = &self.adaptive
            && (adaptive.max_pages == 0
                || adaptive.max_pages > 4096
                || adaptive.top_k_links > 32
                || adaptive.query.len() > 8192
                || !adaptive.confidence_threshold.is_finite()
                || !adaptive.min_gain.is_finite())
        {
            return Err("adaptive limits exceeded or thresholds are not finite".into());
        }
        crate::content::check_actions(&self.actions, self.delay_before_return_html_ms)?;
        Ok(())
    }

    pub fn requires_browser(&self) -> bool {
        !self.js_code.is_empty()
            || !self.js_code_before_wait.is_empty()
            || !self.actions.is_empty()
            || self.screenshot
            || self.pdf
            || self.capture_mhtml
            || self.capture_network_requests
            || self.capture_console_messages
            || self.wait_for.is_some()
            || matches!(self.wait_until, WaitUntil::NetworkIdle)
            || self.scan_full_page
            || self.virtual_scroll.is_some()
            || self.process_iframes
            || self.flatten_shadow_dom
            || self.remove_overlay_elements
            || self.locale.is_some()
            || self.timezone_id.is_some()
            || self.geolocation.is_some()
            || self.mobile
            || self.delay_before_return_html_ms > 0
    }

    pub fn effective_fetch_mode(&self) -> FetchMode {
        if self.fetch_mode == FetchMode::Auto && self.requires_browser() {
            FetchMode::Browser
        } else {
            self.fetch_mode
        }
    }

    pub(crate) fn begin_attempt(
        &self,
        url: &str,
        mode: FetchMode,
    ) -> Result<usize, crate::CrawlError> {
        let Some(context) = &self.execution else {
            return Ok(0);
        };
        let mut report = context.report.lock().unwrap();
        // A bounded redirect/retry allowance, plus at most one browser upgrade.
        let retries = self.max_retries.max(u32::from(self.batch_retry_503));
        let budget = (retries as usize + 1) * (MAX_PAGE_REDIRECTS + 1) + 1;
        if report.attempts.len() >= budget {
            return Err(crate::CrawlError::fetch(
                "shared page attempt budget exhausted",
            ));
        }
        let mode = if mode == FetchMode::Browser {
            "browser"
        } else {
            "http"
        }
        .to_owned();
        report.actual_mode = Some(mode.clone());
        let index = report.attempts.len();
        report.attempts.push(crate::FetchAttempt {
            url: url.into(),
            mode,
            status: None,
            final_url: None,
            error: None,
        });
        Ok(index)
    }

    pub(crate) fn end_attempt(
        &self,
        index: usize,
        result: &Result<crate::FetchedPage, crate::CrawlError>,
    ) {
        if let Some(context) = &self.execution {
            let mut report = context.report.lock().unwrap();
            if let Some(attempt) = report.attempts.get_mut(index) {
                match result {
                    Ok(page) => {
                        attempt.status = Some(page.status);
                        attempt.final_url = Some(page.final_url.clone());
                    }
                    Err(error) => attempt.error = Some(error.to_string()),
                }
            }
        }
    }

    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.page_timeout_ms)
    }

    /// Includes time spent on a previous worker lane. Never resets the page budget.
    pub fn remaining_timeout(&self) -> Duration {
        let Some(context) = &self.execution else {
            return self.timeout();
        };
        let started = context.report.lock().unwrap().started_at_ms;
        if started == 0 {
            return self.timeout();
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u64::MAX as u128) as u64;
        Duration::from_millis(
            self.page_timeout_ms
                .saturating_sub(now.saturating_sub(started)),
        )
    }

    pub fn user_agent_or<'a>(&'a self, fallback: &'a str) -> &'a str {
        self.user_agent.as_deref().unwrap_or(fallback)
    }
}

/// One HTTP round trip. Redirect following lives above the ring.
#[derive(Clone)]
pub struct FetchRequest {
    pub body_prefix: Option<oxcrawl_async::sync::mpsc::Sender<crate::BodyPrefix>>,
    /// Internal regional wire admission, never accepted from request JSON.
    pub origin_budget: Option<crate::SharedOriginBudget>,
    pub origin_spacing: Duration,
    /// Exclusive UTC cutoff for approved content or a policy probe.
    pub approval_expires_at: Option<u64>,
    /// Internal body limit for approved identity-encoded content requests.
    pub identity_body_limit: Option<usize>,
    /// Permit the larger identity-encoded PDF budget for a document fetch.
    pub allow_large_pdf: bool,
    /// Set only by browser interception for child requests.
    pub signing_resource: bool,
    /// Internal signing context; never accepted from crawl API JSON.
    pub signing: Option<crate::request_signing::SigningContext>,
    /// Raw transports may follow redirects; policy-controlled callers handle each hop themselves.
    pub follow_redirects: bool,
    pub network_policy: Option<crate::SharedNetworkPolicy>,
    pub url: String,
    pub timeout: Duration,
    pub user_agent: String,
    pub headers: Vec<(String, String)>,
    pub proxy: Option<ProxyConfig>,
    pub prefetch: bool,
    pub http2_prior_knowledge: bool,
    pub screenshot: bool,
    pub pdf: bool,
    pub capture_mhtml: bool,
    pub capture_network_requests: bool,
    pub capture_console_messages: bool,
    pub method: String,
    pub body: Vec<u8>,
    pub js_code: Vec<String>,
    pub js_code_before_wait: Vec<String>,
    pub js_only: bool,
    pub wait_for: Option<String>,
    pub wait_until: WaitUntil,
    pub delay_before_return_html: Duration,
    pub scan_full_page: bool,
    pub scroll_delay: Duration,
    pub process_iframes: bool,
    pub flatten_shadow_dom: bool,
    pub remove_overlay_elements: bool,
    /// Two viewport steps before capture. Set on browser recovery, not by callers.
    pub recovery_scroll: bool,
    /// Briefly wait for visible text after an automatic shell upgrade.
    pub recovery_wait_for_text: bool,
    /// Allow early capture only when an automatic recovery uses default text settings.
    pub recovery_early_capture: bool,
    /// Wait for an empty content mount beside a loading image to be populated.
    pub recovery_loading_mount: bool,
    pub recovery_content_selector: Option<String>,
    pub virtual_scroll: Option<VirtualScrollConfig>,
    pub locale: Option<String>,
    pub timezone_id: Option<String>,
    pub geolocation: Option<GeolocationConfig>,
    pub text_mode: bool,
    pub session_id: Option<String>,
    pub cookies: Vec<Cookie>,
    pub browser: BrowserConfig,
    pub hooks: Option<SharedHooks>,
    /// Refuse private, loopback, and link-local addresses at dial time.
    pub public_only: bool,
    pub actions: Vec<PageAction>,
    pub mobile: bool,
}

impl fmt::Debug for FetchRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FetchRequest")
            .field("timeout", &self.timeout)
            .field("header_count", &self.headers.len())
            .field("body_len", &self.body.len())
            .field("follow_redirects", &self.follow_redirects)
            .field("public_only", &self.public_only)
            .field("signed", &self.signing.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for FetchRequest {
    fn default() -> Self {
        Self {
            signing_resource: false,
            body_prefix: None,
            origin_budget: None,
            origin_spacing: Duration::ZERO,
            approval_expires_at: None,
            identity_body_limit: None,
            allow_large_pdf: false,
            signing: None,
            follow_redirects: true,
            network_policy: None,
            url: String::new(),
            timeout: Duration::from_secs(30),
            user_agent: default_user_agent(),
            headers: Vec::new(),
            proxy: None,
            prefetch: false,
            http2_prior_knowledge: false,
            screenshot: false,
            pdf: false,
            capture_mhtml: false,
            capture_network_requests: false,
            capture_console_messages: false,
            method: "GET".into(),
            body: Vec::new(),
            js_code: Vec::new(),
            js_code_before_wait: Vec::new(),
            js_only: false,
            wait_for: None,
            wait_until: WaitUntil::Load,
            delay_before_return_html: Duration::ZERO,
            scan_full_page: false,
            scroll_delay: Duration::from_millis(200),
            process_iframes: false,
            flatten_shadow_dom: false,
            remove_overlay_elements: false,
            recovery_scroll: false,
            recovery_wait_for_text: false,
            recovery_early_capture: false,
            recovery_loading_mount: false,
            recovery_content_selector: None,
            virtual_scroll: None,
            locale: None,
            timezone_id: None,
            geolocation: None,
            text_mode: false,
            session_id: None,
            cookies: Vec::new(),
            browser: BrowserConfig::default(),
            hooks: None,
            public_only: false,
            actions: Vec::new(),
            mobile: false,
        }
    }
}

impl FetchRequest {
    pub fn approval_remaining(&self) -> Result<Option<Duration>, crate::CrawlError> {
        let Some(expires_at) = self.approval_expires_at else {
            return Ok(None);
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| {
                crate::CrawlError::PolicyDenied("source approval clock unavailable".into())
            })?;
        let remaining = Duration::from_secs(expires_at).saturating_sub(now);
        if remaining.is_zero() {
            return Err(crate::CrawlError::PolicyDenied(
                "source approval has expired".into(),
            ));
        }
        Ok(Some(remaining))
    }

    pub fn from_run(url: &str, cfg: &CrawlerRunConfig, browser: &BrowserConfig) -> Self {
        let mut headers = cfg.headers.clone();
        headers.extend(browser.headers.clone());
        headers.retain(|(name, _)| {
            !conditional_header(name)
                && !name.eq_ignore_ascii_case("cache-control")
                && !name.eq_ignore_ascii_case("pragma")
        });
        headers.push((
            "Cache-Control".into(),
            "no-cache, no-store, max-age=0".into(),
        ));
        headers.push(("Pragma".into(), "no-cache".into()));
        let mut cookies = browser.cookies.clone();
        cookies.extend(cfg.cookies.clone());
        if !cookies.is_empty() {
            let cookie = cookies
                .iter()
                .map(|cookie| format!("{}={}", cookie.name, cookie.value))
                .collect::<Vec<_>>()
                .join("; ");
            headers.push(("Cookie".into(), cookie));
        }
        Self {
            signing_resource: false,
            body_prefix: cfg.body_prefix.clone(),
            origin_budget: None,
            origin_spacing: Duration::ZERO,
            approval_expires_at: None,
            identity_body_limit: None,
            allow_large_pdf: false,
            signing: None,
            follow_redirects: true,
            network_policy: None,
            url: url.to_string(),
            timeout: cfg.timeout(),
            // `mobile` changes rendering behaviour, not crawler identity.
            user_agent: cfg
                .user_agent
                .clone()
                .unwrap_or_else(|| browser.user_agent.clone()),
            headers,
            proxy: cfg
                .proxies
                .first()
                .cloned()
                .or_else(|| browser.proxy.clone()),
            prefetch: cfg.prefetch,
            http2_prior_knowledge: cfg.http2_prior_knowledge,
            screenshot: cfg.screenshot,
            pdf: cfg.pdf,
            capture_mhtml: cfg.capture_mhtml,
            capture_network_requests: cfg.capture_network_requests,
            capture_console_messages: cfg.capture_console_messages,
            method: cfg.method.clone(),
            body: cfg.body.clone().unwrap_or_default().into_bytes(),
            js_code: cfg.js_code.clone(),
            js_code_before_wait: cfg.js_code_before_wait.clone(),
            js_only: cfg.js_only,
            wait_for: cfg.wait_for.clone(),
            wait_until: if cfg.wait_until.is_default() {
                WaitUntil::Load
            } else {
                cfg.wait_until
            },
            delay_before_return_html: Duration::from_millis(cfg.delay_before_return_html_ms),
            scan_full_page: cfg.scan_full_page,
            scroll_delay: Duration::from_millis(cfg.scroll_delay_ms),
            process_iframes: cfg.process_iframes,
            flatten_shadow_dom: cfg.flatten_shadow_dom,
            remove_overlay_elements: cfg.remove_overlay_elements,
            recovery_scroll: false,
            recovery_wait_for_text: false,
            recovery_early_capture: false,
            recovery_loading_mount: false,
            recovery_content_selector: None,
            virtual_scroll: cfg.virtual_scroll.clone(),
            locale: cfg.locale.clone(),
            timezone_id: cfg.timezone_id.clone(),
            geolocation: cfg.geolocation.clone(),
            text_mode: {
                let visual = cfg.screenshot
                    || cfg.pdf
                    || cfg.capture_mhtml
                    || cfg.branding
                    || cfg.capture_network_requests
                    || cfg.capture_console_messages
                    || !cfg.actions.is_empty()
                    || !cfg.js_code.is_empty()
                    || !cfg.js_code_before_wait.is_empty()
                    || cfg.wait_for.is_some()
                    || cfg.scan_full_page
                    || cfg.virtual_scroll.is_some();
                !visual && cfg.text_mode.unwrap_or(true)
            },
            session_id: cfg
                .session_id
                .as_ref()
                .map(|id| format!("{}:{id}", cfg.cache_scope)),
            cookies,
            browser: browser.clone(),
            hooks: None,
            public_only: cfg.public_only,
            actions: cfg.actions.clone(),
            mobile: cfg.mobile,
        }
    }

    /// Keep same-host `Set-Cookie` values on the next hop of a redirect.
    pub fn carry_same_host_cookies(
        &mut self,
        from: &str,
        next: &str,
        set_cookies: &[(String, String)],
    ) {
        if set_cookies.is_empty() || !same_request_host(from, next) {
            return;
        }
        if self.cookies.is_empty()
            && let Some((_, value)) = self
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("cookie"))
        {
            for part in value.split(';') {
                let Some((name, cookie)) = part.trim().split_once('=') else {
                    continue;
                };
                let name = name.trim();
                if name.is_empty() {
                    continue;
                }
                self.cookies.push(Cookie {
                    name: name.to_string(),
                    value: cookie.trim().to_string(),
                    ..Cookie::default()
                });
            }
        }
        for (name, value) in set_cookies {
            if name.is_empty() {
                continue;
            }
            if let Some(existing) = self.cookies.iter_mut().find(|cookie| cookie.name == *name) {
                existing.value = value.clone();
            } else {
                self.cookies.push(Cookie {
                    name: name.clone(),
                    value: value.clone(),
                    ..Cookie::default()
                });
            }
        }
        self.headers
            .retain(|(name, _)| !name.eq_ignore_ascii_case("cookie"));
        if self.cookies.is_empty() {
            return;
        }
        let cookie = self
            .cookies
            .iter()
            .map(|cookie| format!("{}={}", cookie.name, cookie.value))
            .collect::<Vec<_>>()
            .join("; ");
        self.headers.push(("Cookie".into(), cookie));
    }
}

fn same_request_host(left: &str, right: &str) -> bool {
    match (url::Url::parse(left), url::Url::parse(right)) {
        (Ok(a), Ok(b)) => a.host_str() == b.host_str(),
        _ => false,
    }
}

/// Selects the first matching configuration, then the first without a matcher,
/// then the first entry.
///
/// # Panics
///
/// Panics if `configs` is empty.
pub fn match_config<'a>(url: &str, configs: &'a [CrawlerRunConfig]) -> &'a CrawlerRunConfig {
    configs
        .iter()
        .find(|cfg| match &cfg.url_matcher {
            Some(matcher) => matcher.matches(url, cfg.match_mode),
            None => false,
        })
        .or_else(|| configs.iter().find(|cfg| cfg.url_matcher.is_none()))
        .unwrap_or(&configs[0])
}

fn conditional_header(name: &str) -> bool {
    [
        "if-none-match",
        "if-modified-since",
        "if-match",
        "if-unmodified-since",
        "if-range",
        "range",
    ]
    .iter()
    .any(|header| name.eq_ignore_ascii_case(header))
}

#[cfg(test)]
mod crawl_wire_tests {
    use super::*;

    #[test]
    fn deep_crawl_delay_has_an_inclusive_limit() {
        let mut config = CrawlerRunConfig {
            deep: Some(DeepCrawlConfig {
                delay_ms: 300_000,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
        config.deep.as_mut().unwrap().delay_ms += 1;
        assert!(config.validate().unwrap_err().contains("deep.delay_ms"));
    }

    #[test]
    fn wildcard_matches_honor_literal_boundaries_and_order() {
        for (pattern, text, expected) in [
            ("/docs/*", "/docs/rust", true),
            ("/docs/*", "/guide/docs/rust", false),
            ("*/docs", "/guide/docs", true),
            ("*/docs", "/docs/rust", false),
            ("/po*st", "/post", true),
            ("/po*st", "/post/guide", false),
            ("a**b*c", "abc", true),
            ("a*b*c", "acb", false),
            ("a*a", "a", false),
            ("*aa*aa", "aaa", false),
            ("文*档", "文档", true),
            ("**", "", true),
            ("docs", "/guide/docs/rust", true),
        ] {
            assert_eq!(glob_url(pattern, text), expected, "{pattern:?} on {text:?}");
        }
    }

    #[test]
    fn request_debug_omits_urls_and_credentials() {
        const SECRET: &str = "fixture-secret";
        let cookie = Cookie {
            value: SECRET.into(),
            ..Default::default()
        };
        let proxy = ProxyConfig {
            server: format!("http://user:{SECRET}@proxy.example"),
            username: Some("user".into()),
            password: Some(SECRET.into()),
        };
        let browser = BrowserConfig {
            proxy: Some(proxy.clone()),
            headers: vec![("Authorization".into(), SECRET.into())],
            cookies: vec![cookie.clone()],
            ..Default::default()
        };
        let config = CrawlerRunConfig {
            headers: browser.headers.clone(),
            cookies: browser.cookies.clone(),
            proxies: vec![proxy.clone()],
            body: Some(SECRET.into()),
            ..Default::default()
        };
        let request = FetchRequest::from_run(
            &format!("https://example.test/?token={SECRET}"),
            &config,
            &browser,
        );
        for debug in [
            format!("{cookie:?}"),
            format!("{proxy:?}"),
            format!("{browser:?}"),
            format!("{config:?}"),
            format!("{request:?}"),
        ] {
            assert!(!debug.contains(SECRET), "credential in {debug}");
        }
        assert!(format!("{config:?}").contains("fetch_mode"));
    }

    #[test]
    fn default_and_finite_crawl_thresholds_round_trip_json() {
        for score_threshold in [f64::NEG_INFINITY, 0.5] {
            let cfg = DeepCrawlConfig {
                score_threshold,
                ..Default::default()
            };
            let bytes = serde_json::to_vec(&cfg).unwrap();
            let decoded: DeepCrawlConfig = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(decoded.score_threshold, score_threshold);
        }
    }

    #[test]
    fn default_wait_is_distinct_from_explicit_navigation_waits_after_queueing() {
        let config: CrawlerRunConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        let serialized = serde_json::to_value(&config).unwrap();
        assert!(serialized.get("wait_until").is_none());
        assert_eq!(config.wait_until, WaitUntil::Default);
        let request =
            FetchRequest::from_run("https://example.test", &config, &BrowserConfig::default());
        assert_eq!(request.wait_until, WaitUntil::Load);

        for (value, wait) in [
            ("load", WaitUntil::Load),
            ("dom_content_loaded", WaitUntil::DomContentLoaded),
            ("network_idle", WaitUntil::NetworkIdle),
        ] {
            let config: CrawlerRunConfig =
                serde_json::from_value(serde_json::json!({"wait_until": value})).unwrap();
            assert_eq!(config.wait_until, wait);
            assert_eq!(serde_json::to_value(config).unwrap()["wait_until"], value);
        }
    }
}
