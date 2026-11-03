use serde::{Deserialize, Serialize};
use std::time::Duration;

pub fn default_user_agent() -> String {
    // Same string the Chrome 147 Linux profile sends, and the string both
    // comparison jobs pass to Crawl4AI.
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowserConfig {
    pub browser_type: BrowserKind,
    pub headless: bool,
    pub viewport_width: u32,
    pub viewport_height: u32,
    pub user_agent: String,
    pub proxy: Option<ProxyConfig>,
    pub verbose: bool,
}

impl Default for BrowserConfig {
    fn default() -> Self {
        Self {
            browser_type: BrowserKind::Chromium,
            headless: true,
            viewport_width: 1280,
            viewport_height: 720,
            user_agent: default_user_agent(),
            proxy: None,
            verbose: false,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum BrowserKind {
    #[default]
    Chromium,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProxyConfig {
    pub server: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheMode {
    #[default]
    Enabled,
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
    /// Match Crawl4AI: render with Chromium unless the caller opts into HTTP.
    #[default]
    Browser,
    Http,
    /// HTTP first. Escalate to the browser when the body looks like an empty shell.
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeepCrawlConfig {
    pub strategy: DeepStrategy,
    pub max_depth: u32,
    pub max_pages: usize,
    pub include_external: bool,
    pub score_threshold: f64,
    pub allow_domains: Vec<String>,
    pub block_domains: Vec<String>,
    pub url_patterns: Vec<String>,
    pub keywords: Vec<String>,
    pub checkpoint_path: Option<String>,
    pub resume: bool,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CssField {
    pub name: String,
    pub selector: String,
    #[serde(default)]
    pub attr: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CssSchema {
    pub name: String,
    pub base_selector: String,
    pub fields: Vec<CssField>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XPathField {
    pub name: String,
    pub expression: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XPathSchema {
    pub name: String,
    pub fields: Vec<XPathField>,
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
    },
}

fn default_chunk_words() -> usize {
    800
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CrawlerRunConfig {
    pub cache_mode: CacheMode,
    pub check_cache_freshness: bool,
    pub check_robots_txt: bool,
    pub fetch_mode: FetchMode,
    pub markdown_source: MarkdownSource,
    pub content_filter: ContentFilterKind,
    pub word_count_threshold: usize,
    pub excluded_tags: Vec<String>,
    pub exclude_external_links: bool,
    pub css_selector: Option<String>,
    pub screenshot: bool,
    pub pdf: bool,
    pub prefetch: bool,
    pub prettiify: bool,
    pub page_timeout_ms: u64,
    pub max_retries: u32,
    pub proxies: Vec<ProxyConfig>,
    pub user_agent: Option<String>,
    pub session_id: Option<String>,
    pub headers: Vec<(String, String)>,
    pub cookies: Vec<(String, String)>,
    pub js_code: Option<String>,
    pub wait_for: Option<String>,
    pub bm25_query: Option<String>,
    pub extraction: ExtractionMode,
    pub deep: Option<DeepCrawlConfig>,
    pub adaptive: Option<AdaptiveConfig>,
    pub http2_prior_knowledge: bool,
}

impl Default for CrawlerRunConfig {
    fn default() -> Self {
        Self {
            cache_mode: CacheMode::Enabled,
            check_cache_freshness: false,
            check_robots_txt: false,
            fetch_mode: FetchMode::Browser,
            markdown_source: MarkdownSource::Cleaned,
            content_filter: ContentFilterKind::None,
            word_count_threshold: 0,
            excluded_tags: Vec::new(),
            exclude_external_links: false,
            css_selector: None,
            screenshot: false,
            pdf: false,
            prefetch: false,
            prettiify: false,
            page_timeout_ms: 30_000,
            max_retries: 0,
            proxies: Vec::new(),
            user_agent: None,
            session_id: None,
            headers: Vec::new(),
            cookies: Vec::new(),
            js_code: None,
            wait_for: None,
            bm25_query: None,
            extraction: ExtractionMode::None,
            deep: None,
            adaptive: None,
            http2_prior_knowledge: false,
        }
    }
}

impl CrawlerRunConfig {
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.page_timeout_ms)
    }

    pub fn user_agent_or<'a>(&'a self, fallback: &'a str) -> &'a str {
        self.user_agent.as_deref().unwrap_or(fallback)
    }
}

/// One HTTP round trip. Redirect following lives above the ring.
#[derive(Debug, Clone)]
pub struct FetchRequest {
    pub url: String,
    pub timeout: Duration,
    pub user_agent: String,
    pub headers: Vec<(String, String)>,
    pub proxy: Option<ProxyConfig>,
    pub prefetch: bool,
    pub http2_prior_knowledge: bool,
    pub screenshot: bool,
    pub pdf: bool,
    pub js_code: Option<String>,
    pub wait_for: Option<String>,
    pub session_id: Option<String>,
    pub cookies: Vec<(String, String)>,
    pub browser: BrowserConfig,
}

impl FetchRequest {
    pub fn from_run(url: &str, cfg: &CrawlerRunConfig, browser: &BrowserConfig) -> Self {
        let mut headers = cfg.headers.clone();
        if !cfg.cookies.is_empty() {
            let cookie = cfg
                .cookies
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("; ");
            headers.push(("Cookie".into(), cookie));
        }
        Self {
            url: url.to_string(),
            timeout: cfg.timeout(),
            user_agent: cfg
                .user_agent
                .clone()
                .unwrap_or_else(|| browser.user_agent.clone()),
            headers,
            proxy: cfg.proxies.first().cloned().or_else(|| browser.proxy.clone()),
            prefetch: cfg.prefetch,
            http2_prior_knowledge: cfg.http2_prior_knowledge,
            screenshot: cfg.screenshot,
            pdf: cfg.pdf,
            js_code: cfg.js_code.clone(),
            wait_for: cfg.wait_for.clone(),
            session_id: cfg.session_id.clone(),
            cookies: cfg.cookies.clone(),
            browser: browser.clone(),
        }
    }
}
