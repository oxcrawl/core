//! Access decisions and content-use restrictions shared by every network lane.
use crate::{CrawlError, CrawlResult, CrawlerRunConfig, Pipeline};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::OwnedMutexGuard;
use url::Url;

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContentPurpose {
    #[default]
    Collection,
    Search,
    AiInput,
    AiTrain,
}
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum SavingMode {
    Immediate,
    Reference,
    #[default]
    Full,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SitePolicy {
    pub url_prefix: String,
    pub terms_url: Option<String>,
    pub review: String,
    pub prohibited: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContentSignals {
    pub search: Option<bool>,
    pub ai_input: Option<bool>,
    pub ai_train: Option<bool>,
    pub saving: Option<SavingMode>,
}
impl ContentSignals {
    pub fn parse(value: &str) -> Self {
        let mut out = Self::default();
        for part in value.split(',') {
            let mut item = Self::default();
            let Some((key, value)) = part.trim().split_once('=') else {
                continue;
            };
            let yes = match value.trim().to_ascii_lowercase().as_str() {
                "yes" => Some(true),
                "no" => Some(false),
                _ => None,
            };
            match key.trim().to_ascii_lowercase().as_str() {
                "search" => item.search = yes,
                "ai-input" => item.ai_input = yes,
                "ai-train" => item.ai_train = yes,
                "use" => {
                    item.saving = match value.trim().to_ascii_lowercase().as_str() {
                        "immediate" => Some(SavingMode::Immediate),
                        "reference" => Some(SavingMode::Reference),
                        "full" => Some(SavingMode::Full),
                        // An unrecognized explicit storage restriction cannot grant full reuse.
                        _ => Some(SavingMode::Immediate),
                    }
                }
                _ => {}
            }
            out.merge(&item);
        }
        out
    }
    pub fn merge(&mut self, other: &Self) {
        fn restrictive(a: Option<bool>, b: Option<bool>) -> Option<bool> {
            match (a, b) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), _) | (_, Some(true)) => Some(true),
                _ => None,
            }
        }
        self.search = restrictive(self.search, other.search);
        self.ai_input = restrictive(self.ai_input, other.ai_input);
        self.ai_train = restrictive(self.ai_train, other.ai_train);
        self.saving = match (self.saving, other.saving) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    pub fn header(&self) -> String {
        let mut fields = Vec::new();
        for (name, value) in [
            ("search", self.search),
            ("ai-input", self.ai_input),
            ("ai-train", self.ai_train),
        ] {
            if let Some(v) = value {
                fields.push(format!("{name}={}", if v { "yes" } else { "no" }));
            }
        }
        if let Some(mode) = self.saving {
            fields.push(format!(
                "use={}",
                match mode {
                    SavingMode::Immediate => "immediate",
                    SavingMode::Reference => "reference",
                    SavingMode::Full => "full",
                }
            ));
        }
        fields.join(", ")
    }
    pub fn permits(&self, purpose: ContentPurpose) -> bool {
        match purpose {
            ContentPurpose::Collection => true,
            ContentPurpose::Search => self.search != Some(false),
            ContentPurpose::AiInput => self.ai_input != Some(false),
            ContentPurpose::AiTrain => self.ai_train != Some(false),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyDecision {
    pub allowed: bool,
    pub reason: String,
    pub sources: Vec<String>,
    pub checked_at: u64,
    pub purpose: ContentPurpose,
    pub saving_mode: SavingMode,
    pub signals: ContentSignals,
}
pub fn origin(url: &str) -> Result<String, CrawlError> {
    let url = Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(CrawlError::InvalidUrl("expected HTTP(S) origin".into()));
    }
    Ok(url.origin().ascii_serialization())
}
pub fn prefix_matches(prefix: &str, url: &str) -> bool {
    let (Ok(p), Ok(u)) = (Url::parse(prefix), Url::parse(url)) else {
        return false;
    };
    p.origin() == u.origin()
        && (u.path() == p.path()
            || (p.path().ends_with('/') && u.path().starts_with(p.path()))
            || u.path()
                .strip_prefix(p.path())
                .is_some_and(|x| x.starts_with('/')))
}

/// A lease holds the origin's single in-flight slot until the response completes.
pub struct NetworkLease {
    pub min_spacing: Duration,
    _guard: OwnedMutexGuard<Instant>,
    pub signals: ContentSignals,
}
impl NetworkLease {
    pub fn new(guard: OwnedMutexGuard<Instant>) -> Self {
        Self {
            min_spacing: Duration::ZERO,
            _guard: guard,
            signals: ContentSignals::default(),
        }
    }
}
#[async_trait]
pub trait NetworkPolicy: Send + Sync {
    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError>;
    async fn acquire_origin(&self, _url: &str) -> Result<(), CrawlError> {
        Ok(())
    }
    fn after(&self, url: &str, status: u16, headers: &[(String, String)], body: &[u8]);
    async fn after_network(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<(), CrawlError> {
        self.after(url, status, headers, body);
        Ok(())
    }
    fn response_allowed(&self, _headers: &[(String, String)]) -> bool {
        true
    }
}
#[derive(Clone)]
pub struct SharedNetworkPolicy(pub Arc<dyn NetworkPolicy>);
impl std::fmt::Debug for SharedNetworkPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedNetworkPolicy")
    }
}
#[derive(Clone)]
pub struct CrawlNetworkPolicy {
    lease: Option<crate::request_signing::SigningLease>,
    pub pipeline: Pipeline,
    pub config: CrawlerRunConfig,
}
#[async_trait]
impl NetworkPolicy for CrawlNetworkPolicy {
    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
        let phase = crate::latency::Phase::start("origin_policy_wait");
        validate_network_config(&self.pipeline, &self.config)?;
        let key = origin(url)?;
        if self
            .config
            .host_rps
            .is_some_and(|n| !n.is_finite() || n <= 0.0)
        {
            return Err(CrawlError::PolicyDenied(
                "host_rps must be finite and positive".into(),
            ));
        }
        if self.config.public_only {
            crate::public::screen_public_url_diagnosed(url).await?;
        }
        for site in self
            .pipeline
            .site_policies
            .iter()
            .chain(self.config.site_policies.iter())
        {
            origin(&site.url_prefix)?;
            if site.prohibited && prefix_matches(&site.url_prefix, url) {
                return Err(CrawlError::PolicyDenied(
                    "site policy prohibits automated collection".into(),
                ));
            }
        }
        let ua = self.config.user_agent_or(&self.pipeline.default_user_agent);
        if !self
            .pipeline
            .robots
            .allowed_public(url, ua, self.config.public_only)
            .await?
        {
            return Err(CrawlError::RobotsDenied(url.into()));
        }
        let signals = self
            .pipeline
            .robots
            .signals_public(url, ua, self.config.public_only)
            .await?;
        if !signals.permits(self.config.content_purpose) {
            return Err(CrawlError::PolicyDenied(
                "content purpose denied by Content-Signal".into(),
            ));
        }
        if !self.config.allow_policy_downgrade
            && signals.saving.is_some_and(|m| m < self.config.saving_mode)
        {
            return Err(CrawlError::PolicyDenied(
                "content storage policy requires downgrade".into(),
            ));
        }
        let robots_delay = self.pipeline.robots.pace(url, ua).await;
        let robots_ready = Instant::now().checked_add(robots_delay).ok_or_else(|| {
            CrawlError::PolicyDenied("publisher interval exceeds supported clock range".into())
        })?;
        let gate = {
            let mut gates = self.pipeline.host_pace.gates.lock().await;
            gates
                .entry(key.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(Instant::now())))
                .clone()
        };
        let mut guard = gate.lock_owned().await;
        if self.pipeline.host_pace.restriction_wait(&key).is_some() {
            return Err(CrawlError::AccessRestricted(
                "origin access restriction cooldown".into(),
            ));
        }
        let wait = guard
            .saturating_duration_since(Instant::now())
            .max(robots_ready.saturating_duration_since(Instant::now()));
        let remaining = self.pipeline.host_pace.remaining(&key).max(wait);
        if remaining >= self.config.remaining_timeout() {
            return Err(CrawlError::PolicyDenied(
                "policy wait exceeds task timeout; retry later".into(),
            )
            .diagnosed(crate::FailureCode::Deadline));
        }
        tokio::time::sleep(remaining).await;
        if self.pipeline.host_pace.restriction_wait(&key).is_some() {
            return Err(CrawlError::AccessRestricted(
                "origin access restriction cooldown".into(),
            ));
        }
        let shared = self.pipeline.host_pace.regional.get().is_some();
        let rps = self.config.host_rps.unwrap_or(1.0).min(1.0);
        if !shared || self.config.host_rps.is_some() {
            self.pipeline.limiter.acquire_at(&key, Some(rps)).await;
        }
        let interval = if shared && self.config.host_rps.is_none() {
            Duration::ZERO
        } else {
            Duration::try_from_secs_f64(1.0 / rps).map_err(|_| {
                CrawlError::PolicyDenied("request interval exceeds supported duration".into())
            })?
        };
        *guard = Instant::now().checked_add(interval).ok_or_else(|| {
            CrawlError::PolicyDenied("request interval exceeds supported clock range".into())
        })?;
        phase.complete(true);
        Ok(NetworkLease {
            min_spacing: self.pipeline.robots.min_interval(url, ua).await,
            _guard: guard,
            signals,
        })
    }
    async fn acquire_origin(&self, url: &str) -> Result<(), CrawlError> {
        let phase = crate::latency::Phase::start("regional_origin_wait");
        if let Some(limiter) = self.pipeline.host_pace.regional.get() {
            let spacing = self
                .pipeline
                .robots
                .min_interval(
                    url,
                    self.config.user_agent_or(&self.pipeline.default_user_agent),
                )
                .await;
            limiter
                .acquire_until(
                    &origin(url)?,
                    spacing,
                    self.lease.clone(),
                    tokio::time::Instant::now() + self.config.remaining_timeout(),
                )
                .await?;
        }
        phase.complete(true);
        Ok(())
    }
    async fn after_network(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<(), CrawlError> {
        self.after(url, status, headers, body);
        self.pipeline
            .host_pace
            .defer_regional_lease(url, self.lease.clone())
            .await
    }
    fn response_allowed(&self, headers: &[(String, String)]) -> bool {
        let mut signals = ContentSignals::default();
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("content-signal") {
                signals.merge(&ContentSignals::parse(v));
            }
        }
        signals.permits(self.config.content_purpose)
            && (self.config.allow_policy_downgrade
                || !signals.saving.is_some_and(|m| m < self.config.saving_mode))
    }
    fn after(&self, url: &str, status: u16, headers: &[(String, String)], body: &[u8]) {
        let Ok(key) = origin(url) else { return };
        if crate::access_restriction_reason(status, headers, body).is_some() {
            self.pipeline.host_pace.restrict(&key);
        } else if matches!(status, 429 | 503) {
            self.pipeline.host_pace.press(&key, headers);
        }
    }
}
impl Pipeline {
    pub fn network_policy(&self, cfg: &CrawlerRunConfig) -> SharedNetworkPolicy {
        SharedNetworkPolicy(Arc::new(CrawlNetworkPolicy {
            lease: crate::request_signing::current_request_audit().and_then(|a| a.signing_lease()),
            pipeline: self.clone(),
            config: cfg.clone(),
        }))
    }
    pub async fn content_decision(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        headers: &[(String, String)],
    ) -> Result<PolicyDecision, CrawlError> {
        let mut signals = if url.starts_with("http://") || url.starts_with("https://") {
            self.robots
                .signals_public(
                    url,
                    cfg.user_agent_or(&self.default_user_agent),
                    cfg.public_only,
                )
                .await?
        } else {
            ContentSignals::default()
        };
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("content-signal") {
                signals.merge(&ContentSignals::parse(v));
            }
        }
        let saving = signals
            .saving
            .unwrap_or(SavingMode::Full)
            .min(cfg.saving_mode);
        if !signals.permits(cfg.content_purpose) {
            return Err(CrawlError::PolicyDenied(
                "content purpose denied by Content-Signal".into(),
            ));
        }
        if saving < cfg.saving_mode && !cfg.allow_policy_downgrade {
            return Err(CrawlError::PolicyDenied(
                "content storage policy requires downgrade".into(),
            ));
        }
        Ok(PolicyDecision {
            allowed: true,
            reason: "access and content policy checked; absent signals grant no additional rights"
                .into(),
            sources: vec![
                format!("{}/robots.txt", origin(url).unwrap_or_default()),
                url.into(),
            ],
            checked_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            purpose: cfg.content_purpose,
            saving_mode: saving,
            signals,
        })
    }
}
/// Rebuild restricted outputs from a small allowlist so new result fields cannot leak content.
pub fn restrict_result(result: &mut CrawlResult, decision: PolicyDecision) {
    if decision.saving_mode == SavingMode::Full {
        result.policy = Some(decision);
        return;
    }
    let excerpt: String = result.markdown.raw.chars().take(200).collect();
    let mut safe = CrawlResult::failure(result.url.clone(), result.error_message.clone());
    safe.success = result.success;
    safe.needs_browser = result.needs_browser;
    safe.status_code = result.status_code;
    safe.final_url = result.final_url.clone();
    safe.cache_status = result.cache_status;
    if decision.saving_mode == SavingMode::Reference {
        safe.markdown.raw = excerpt.clone();
        safe.markdown.fit = excerpt;
    }
    safe.policy = Some(decision);
    *result = safe;
}

pub fn validate_network_config(
    pipeline: &Pipeline,
    cfg: &CrawlerRunConfig,
) -> Result<(), CrawlError> {
    cfg.validate().map_err(CrawlError::Other)?;
    if !cfg.check_robots_txt {
        return Err(CrawlError::PolicyDenied(
            "check_robots_txt=false is forbidden for network requests".into(),
        ));
    }
    let ua = cfg.user_agent_or(&pipeline.default_user_agent);
    let token = ua.split('/').next().unwrap_or("");
    if token.is_empty()
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphabetic() || b == b'_' || b == b'-')
        || token.eq_ignore_ascii_case("mozilla")
    {
        return Err(CrawlError::PolicyDenied(
            "crawler identity must begin with its truthful RFC 9309 product token".into(),
        ));
    }
    if ua != pipeline.default_user_agent
        || cfg
            .headers
            .iter()
            .chain(pipeline.browser_config.headers.iter())
            .any(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
    {
        return Err(CrawlError::PolicyDenied(
            "network requests must use the configured stable crawler identity".into(),
        ));
    }
    fn clearance(name: &str) -> bool {
        let n = name.trim().to_ascii_lowercase();
        n == "cf_clearance" || n.starts_with("cf_chl_")
    }
    if cfg
        .cookies
        .iter()
        .chain(pipeline.browser_config.cookies.iter())
        .any(|c| clearance(&c.name))
        || cfg
            .headers
            .iter()
            .chain(pipeline.browser_config.headers.iter())
            .filter(|(k, _)| k.eq_ignore_ascii_case("cookie"))
            .any(|(_, v)| {
                v.split(';')
                    .any(|s| s.split_once('=').is_some_and(|(k, _)| clearance(k)))
            })
    {
        return Err(CrawlError::PolicyDenied(
            "challenge clearance cookies cannot be supplied to the crawler".into(),
        ));
    }
    for site in pipeline
        .site_policies
        .iter()
        .chain(cfg.site_policies.iter())
    {
        let u =
            Url::parse(&site.url_prefix).map_err(|e| CrawlError::PolicyDenied(e.to_string()))?;
        origin(&site.url_prefix)?;
        if !u.username().is_empty()
            || u.password().is_some()
            || u.query().is_some()
            || u.fragment().is_some()
        {
            return Err(CrawlError::PolicyDenied(
                "site policy prefix must not contain credentials, query or fragment".into(),
            ));
        }
    }
    Ok(())
}
