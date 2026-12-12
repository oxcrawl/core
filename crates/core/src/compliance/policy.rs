//! Site approval, network leases, and content-use decisions.
use crate::{CrawlError, CrawlResult, CrawlerRunConfig, FetchMode, Pipeline};
use async_trait::async_trait;
use oxcrawl_async::sync::OwnedMutexGuard;
use serde::{Deserialize, Serialize, de};
use std::{
    collections::{BTreeMap, HashMap},
    marker::PhantomData,
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use url::Url;

pub(crate) const APPROVED_JSON_BODY_LIMIT: usize = 1024 * 1024;

pub fn identity_content_encoding(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("content-encoding"))
        .all(|(_, value)| value.trim().eq_ignore_ascii_case("identity"))
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ContentPurpose {
    #[default]
    Collection,
    Search,
    AiInput,
    AiTrain,
}

impl ContentPurpose {
    pub(crate) fn checks_tdm(self) -> bool {
        matches!(self, Self::AiInput | Self::AiTrain)
    }

    fn permits_tdm_response(self, headers: &[(String, String)]) -> bool {
        !self.checks_tdm()
            || headers
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("tdm-reservation"))
                // Only a valid, explicit zero clears a supplied reservation field.
                .all(|(_, value)| value.trim() == "0")
    }

    pub async fn check_tdm_document(
        self,
        page: crate::FetchedPage,
        already_utf8: bool,
    ) -> Result<crate::FetchedPage, CrawlError> {
        if !self.checks_tdm() {
            return Ok(page);
        }
        if page.status == 206 || page.header("content-range").is_some() {
            return Err(CrawlError::PolicyDenied(
                "partial response prevents TDM metadata verification".into(),
            ));
        }
        let content_type = page.header("content-type").unwrap_or("");
        let mime = content_type.split(';').next().unwrap_or("").trim();
        let kind = crate::sniff_document(&page.body, content_type, &page.final_url);
        let format = if kind == "epub" || mime.eq_ignore_ascii_case("application/epub+zip") {
            "EPUB"
        } else if kind == "pdf" {
            "PDF"
        } else if mime.is_empty()
            || kind == "html"
            || mime.eq_ignore_ascii_case("application/xhtml+xml")
        {
            "HTML"
        } else {
            return Ok(page);
        };
        let limit = if format == "PDF" && page.body.starts_with(b"%PDF-") {
            crate::MAX_PDF_BODY_BYTES
        } else {
            crate::MAX_BODY_BYTES
        };
        if page.truncated || page.body.len() > limit {
            return Err(CrawlError::PolicyDenied(format!(
                "incomplete {format} document prevents TDM metadata verification"
            )));
        }
        crate::run_cpu(move || {
            if format != "HTML" {
                let reserved = if format == "PDF" {
                    super::tdm_document::pdf_reserved(&page.body)
                } else {
                    super::tdm_document::epub_reserved(&page.body)
                }
                .map_err(|()| {
                    CrawlError::PolicyDenied(format!("cannot verify {format} TDM metadata"))
                })?;
                if reserved {
                    return Err(CrawlError::PolicyDenied(format!(
                        "content purpose denied by {format} TDM metadata"
                    )));
                }
                return Ok(page);
            }
            let decoded;
            let html = if already_utf8 {
                std::str::from_utf8(&page.body).map_err(|_| {
                    CrawlError::PolicyDenied("invalid HTML document encoding".into())
                })?
            } else {
                decoded = crate::decode_page(&page).0;
                &decoded
            };
            let document = scraper::Html::parse_document(html);
            let selector = scraper::Selector::parse("meta[name]").expect("static selector");
            let reserved = document.select(&selector).any(|element| {
                let meta = element.value();
                meta.attr("name")
                    .is_some_and(|name| name.trim().eq_ignore_ascii_case("tdm-reservation"))
                    && meta
                        .attr("content")
                        .is_none_or(|content| content.trim() != "0")
            });
            if reserved {
                return Err(CrawlError::PolicyDenied(
                    "content purpose denied by HTML TDM metadata".into(),
                ));
            }
            Ok(page)
        })
        .await
    }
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

/// Operator-managed exact HTTPS URLs and their permitted output fields.
#[derive(Debug, Default)]
pub struct ApprovedSources {
    urls: HashMap<Url, SourceApproval>,
    origins: HashMap<String, SourceOrigin>,
}

#[derive(Debug)]
struct SourceOrigin {
    expires_at: u64,
    min_interval: Duration,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum SourceApproval {
    Fields(ApprovedFields),
    Review(String),
}

impl SourceApproval {
    fn purpose(&self) -> ContentPurpose {
        match self {
            Self::Fields(config) => config.purpose,
            Self::Review(_) => ContentPurpose::Collection,
        }
    }

    fn expires_at(&self) -> u64 {
        match self {
            Self::Fields(config) => config.expires_at.unwrap_or(u64::MAX),
            Self::Review(_) => u64::MAX,
        }
    }

    fn min_interval(&self) -> Duration {
        match self {
            Self::Fields(config) => config
                .min_interval_ms
                .map_or(Duration::ZERO, |ms| Duration::from_millis(ms.get())),
            Self::Review(_) => Duration::ZERO,
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedFields {
    review: String,
    #[serde(default)]
    purpose: ContentPurpose,
    #[serde(default)]
    expires_at: Option<u64>,
    #[serde(default)]
    retention_secs: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_until: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_interval_ms: Option<NonZeroU64>,
    #[serde(deserialize_with = "deserialize_approved_map")]
    fields: BTreeMap<String, ApprovedField>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum ApprovedField {
    Boolean,
    Number,
    IntegerRange(ApprovedIntegerRange),
    OneOf(Vec<String>),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ApprovedIntegerRange {
    min: i64,
    max: i64,
}

fn deserialize_approved_map<'de, D, V>(parser: D) -> Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct ApprovedMap<V>(PhantomData<V>);

    impl<'de, V: Deserialize<'de>> de::Visitor<'de> for ApprovedMap<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a source policy object with unique keys")
        }

        fn visit_map<M: de::MapAccess<'de>>(self, mut input: M) -> Result<Self::Value, M::Error> {
            let mut entries = BTreeMap::new();
            while let Some((key, value)) = input.next_entry()? {
                if entries.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate source policy key"));
                }
            }
            Ok(entries)
        }
    }

    parser.deserialize_map(ApprovedMap(PhantomData))
}

impl ApprovedSources {
    pub fn from_json(json: &str) -> Result<Self, CrawlError> {
        let mut parser = serde_json::Deserializer::from_str(json);
        let invalid = |_| CrawlError::PolicyDenied("invalid approved source manifest JSON".into());
        let entries = deserialize_approved_map(&mut parser).map_err(invalid)?;
        parser.end().map_err(invalid)?;
        Self::with_fields(entries.into_iter().collect())
    }

    pub fn requires_inline_projections(&self) -> bool {
        self.urls.values().any(|entry| {
            matches!(entry, SourceApproval::Fields(fields)
                if fields.retention_secs.is_some() || fields.retention_until.is_some()
                    || fields.expires_at.is_some())
        })
    }

    pub fn new(entries: HashMap<String, String>) -> Result<Self, CrawlError> {
        Self::with_fields(
            entries
                .into_iter()
                .map(|(url, review)| (url, SourceApproval::Review(review)))
                .collect(),
        )
    }

    pub fn with_fields(entries: HashMap<String, SourceApproval>) -> Result<Self, CrawlError> {
        let mut approved = Self::default();
        for (url, entry) in entries {
            let review = match &entry {
                SourceApproval::Review(review) => review,
                SourceApproval::Fields(config) => {
                    if !config.valid() {
                        return Err(CrawlError::PolicyDenied(
                            "invalid approved field schema".into(),
                        ));
                    }
                    &config.review
                }
            };
            let url = Url::parse(&url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
            if !is_approved_source_url(&url) || review.trim().is_empty() {
                return Err(CrawlError::PolicyDenied(
                    "source approvals require HTTPS URLs without credentials, query or fragment and a review reference"
                        .into(),
                ));
            }
            let expiry = entry.expires_at();
            let interval = entry.min_interval();
            approved
                .origins
                .entry(url.origin().ascii_serialization())
                .and_modify(|origin| {
                    origin.expires_at = origin.expires_at.max(expiry);
                    origin.min_interval = origin.min_interval.max(interval);
                })
                .or_insert(SourceOrigin {
                    expires_at: expiry,
                    min_interval: interval,
                });
            if approved.urls.insert(url, entry).is_some() {
                return Err(CrawlError::PolicyDenied(
                    "duplicate canonical approved source URL".into(),
                ));
            }
        }
        Ok(approved)
    }

    fn approval(&self, url: &str, purpose: ContentPurpose) -> Result<&SourceApproval, CrawlError> {
        let entry = Url::parse(url)
            .ok()
            .filter(is_approved_source_url)
            .and_then(|url| self.urls.get(&url))
            .ok_or_else(|| {
                CrawlError::PolicyDenied("source URL has no operator approval".into())
            })?;
        if entry.purpose() != purpose {
            return Err(CrawlError::PolicyDenied(
                "source approval does not cover the requested content purpose".into(),
            ));
        }
        verify_approval_expiry(entry.expires_at())?;
        Ok(entry)
    }

    pub fn validate_policy_origin(&self, url: &str) -> Result<(), CrawlError> {
        self.policy_origin_expiry(url).map(drop)
    }

    pub fn policy_origin_expiry(&self, url: &str) -> Result<Option<u64>, CrawlError> {
        let parsed = Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
        let approved = self
            .origins
            .get(&parsed.origin().ascii_serialization())
            .filter(|_| is_approved_source_url(&parsed))
            .ok_or_else(|| CrawlError::PolicyDenied("origin has no operator approval".into()))?;
        verify_approval_expiry(approved.expires_at)?;
        Ok((approved.expires_at != u64::MAX).then_some(approved.expires_at))
    }

    pub fn origin_min_interval(&self, origin: &str) -> Duration {
        self.origins
            .get(origin)
            .map_or(Duration::ZERO, |entry| entry.min_interval)
    }
}

pub(crate) fn verify_approval_expiry(expires_at: u64) -> Result<(), CrawlError> {
    if expires_at == u64::MAX {
        return Ok(());
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CrawlError::PolicyDenied("source approval clock unavailable".into()))?;
    if now.as_secs() >= expires_at {
        return Err(CrawlError::PolicyDenied(
            "source approval has expired".into(),
        ));
    }
    Ok(())
}

impl ApprovedFields {
    fn valid(&self) -> bool {
        self.expires_at != Some(0)
            && (1..=64).contains(&self.fields.len())
            && self.fields.iter().all(|(name, kind)| {
                (1..=64).contains(&name.len())
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                    && match kind {
                        ApprovedField::IntegerRange(bounds) => bounds.min <= bounds.max,
                        ApprovedField::OneOf(values) => {
                            (1..=64).contains(&values.len())
                                && values.iter().all(|value| {
                                    (1..=128).contains(&value.len())
                                        && !value.chars().any(char::is_control)
                                })
                        }
                        _ => true,
                    }
            })
    }

    fn project(&self, body: &[u8]) -> Result<serde_json::Value, CrawlError> {
        let mismatch =
            || CrawlError::PolicyDenied("response does not match approved fields".into());
        let body = std::str::from_utf8(body).map_err(|_| mismatch())?;
        let mut parser = serde_json::Deserializer::from_str(body);
        let value =
            serde::Deserializer::deserialize_map(&mut parser, ApprovedProjection(&self.fields))
                .map_err(|_| mismatch())?;
        parser.end().map_err(|_| mismatch())?;
        Ok(value)
    }
}

struct ApprovedProjection<'a>(&'a BTreeMap<String, ApprovedField>);

impl<'de> de::Visitor<'de> for ApprovedProjection<'_> {
    type Value = serde_json::Value;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an object with the approved fields")
    }

    fn visit_map<M: de::MapAccess<'de>>(self, mut source: M) -> Result<Self::Value, M::Error> {
        use serde_json::Value;

        let mut output = serde_json::Map::new();
        while let Some(name) = source.next_key::<String>()? {
            let Some(kind) = self.0.get(&name) else {
                source.next_value::<de::IgnoredAny>()?;
                continue;
            };
            if output.contains_key(&name) {
                return Err(de::Error::custom("duplicate approved field"));
            }
            let value = match kind {
                ApprovedField::Boolean => Value::Bool(source.next_value()?),
                ApprovedField::Number => Value::Number(source.next_value()?),
                ApprovedField::IntegerRange(bounds) => {
                    let value = source.next_value::<i64>()?;
                    if !(bounds.min..=bounds.max).contains(&value) {
                        return Err(de::Error::custom(
                            "approved integer outside configured range",
                        ));
                    }
                    Value::from(value)
                }
                ApprovedField::OneOf(values) => {
                    let value = source.next_value::<String>()?;
                    if !values.contains(&value) {
                        return Err(de::Error::custom("unapproved field value"));
                    }
                    Value::String(value)
                }
            };
            output.insert(name, value);
        }
        if output.len() != self.0.len() {
            return Err(de::Error::custom("missing approved field"));
        }
        Ok(Value::Object(output))
    }
}

fn is_approved_source_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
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
    /// Earliest authorization cutoff of any source in the redirect chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extracted_expires_at: Option<u64>,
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

/// A paced lease holds the origin's single in-flight slot until the response
/// completes. An unpaced pipeline keeps a private guard so requests to that
/// origin are not queued behind each other.
pub struct NetworkLease {
    pub min_spacing: Duration,
    _guard: OwnedMutexGuard<Instant>,
    origin: Option<String>,
    pub signals: ContentSignals,
}
impl NetworkLease {
    pub fn new(guard: OwnedMutexGuard<Instant>) -> Self {
        Self {
            min_spacing: Duration::ZERO,
            _guard: guard,
            origin: None,
            signals: ContentSignals::default(),
        }
    }
}
#[async_trait]
pub trait NetworkPolicy: Send + Sync {
    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError>;
    fn before_submit(&self, _url: &str) -> Result<(), CrawlError> {
        Ok(())
    }
    async fn acquire_origin(&self, _url: &str) -> Result<(), CrawlError> {
        Ok(())
    }
    /// Uses the spacing captured when this request obtained its policy lease.
    async fn acquire_origin_for_lease(
        &self,
        url: &str,
        _lease: &NetworkLease,
    ) -> Result<(), CrawlError> {
        self.acquire_origin(url).await
    }

    async fn acquire_document_origin_for_lease(
        &self,
        url: &str,
        lease: &NetworkLease,
    ) -> Result<(), CrawlError> {
        self.acquire_origin_for_lease(url, lease).await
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
    fn requires_complete_document_inspection(&self) -> bool {
        false
    }
    async fn check_document(
        &self,
        _page: crate::FetchedPage,
        _already_utf8: bool,
    ) -> Result<(), CrawlError> {
        Ok(())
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
    page_probe: Option<(String, String)>,
    lease: Option<crate::request_signing::SigningLease>,
    approval_expires_at: u64,
    pub pipeline: Pipeline,
    pub config: CrawlerRunConfig,
}

impl CrawlNetworkPolicy {
    async fn acquire_regional(
        &self,
        origin: &str,
        min_spacing: Duration,
    ) -> Result<(), CrawlError> {
        let phase = crate::latency::Phase::start("regional_origin_wait");
        if let Some(limiter) = self.pipeline.host_pace.regional.get() {
            limiter
                .acquire_until(
                    origin,
                    min_spacing,
                    self.lease.clone(),
                    oxcrawl_async::Instant::now() + self.config.remaining_timeout(),
                )
                .await?;
        }
        phase.complete(true);
        Ok(())
    }

    async fn wait_for_publisher(&self, origin: &str, earliest: Instant) -> Result<(), CrawlError> {
        let phase = crate::latency::Phase::start("publisher_pacing_wait");
        loop {
            let wait = self
                .pipeline
                .host_pace
                .request_wait(origin)?
                .max(earliest.saturating_duration_since(Instant::now()));
            if wait >= self.config.remaining_timeout() {
                return Err(CrawlError::OriginWaitDeadline(
                    "policy wait exceeds task timeout; retry later",
                ));
            }
            if wait.is_zero() {
                phase.complete(true);
                return Ok(());
            }
            oxcrawl_async::sleep(wait).await;
        }
    }
}

#[async_trait]
impl NetworkPolicy for CrawlNetworkPolicy {
    fn requires_complete_document_inspection(&self) -> bool {
        self.config.content_purpose.checks_tdm()
    }

    async fn check_document(
        &self,
        page: crate::FetchedPage,
        already_utf8: bool,
    ) -> Result<(), CrawlError> {
        self.config
            .content_purpose
            .check_tdm_document(page, already_utf8)
            .await
            .map(drop)
    }

    fn before_submit(&self, url: &str) -> Result<(), CrawlError> {
        verify_approval_expiry(self.approval_expires_at)?;
        self.pipeline
            .validate_approved_source(url, self.config.content_purpose)
    }

    async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
        let phase = crate::latency::Phase::start("origin_policy_wait");
        validate_network_config(&self.pipeline, &self.config)?;
        self.before_submit(url)?;
        let key = origin(url)?;
        if self.config.public_only {
            crate::public::screen_public_url_diagnosed(url).await?;
        }
        for site in self
            .pipeline
            .site_policies
            .iter()
            .chain(self.config.site_policies.iter())
        {
            if site.prohibited && prefix_matches(&site.url_prefix, url) {
                return Err(CrawlError::PolicyDenied(
                    "site policy prohibits automated collection".into(),
                ));
            }
        }
        let ua = self.config.user_agent_or(&self.pipeline.default_user_agent);
        let shared = self.pipeline.host_pace.regional.get().is_some();
        let Some(access) = self
            .pipeline
            .robots
            .access(url, ua, self.config.public_only, !shared)
            .await?
        else {
            return Err(CrawlError::RobotsDenied(url.into()));
        };
        let signals = access.signals;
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
        if self.config.content_purpose.checks_tdm()
            && self
                .pipeline
                .robots
                .tdm_reserved(
                    url,
                    ua,
                    self.config.public_only,
                    [&self.pipeline.site_policies, &self.config.site_policies],
                )
                .await?
        {
            return Err(CrawlError::PolicyDenied(
                "content purpose denied by origin TDM reservation".into(),
            ));
        }
        if self.pipeline.unpaced {
            // Local crawls do not pace. The private guard keeps the lease type
            // without taking the shared origin slot. Publisher cooldowns still apply.
            self.wait_for_publisher(&key, Instant::now()).await?;
            self.before_submit(url)?;
            let guard = Arc::new(oxcrawl_async::sync::Mutex::new(Instant::now()))
                .lock_owned()
                .await;
            phase.complete(true);
            return Ok(NetworkLease {
                min_spacing: Duration::ZERO,
                _guard: guard,
                origin: Some(key),
                signals,
            });
        }
        let robots_interval = access.min_interval;
        let robots_ready = access.ready_at.ok_or_else(|| {
            CrawlError::PolicyDenied("publisher interval exceeds supported clock range".into())
        })?;
        let gate = self.pipeline.host_pace.origin_gate(&key).await?;
        let lock_phase = crate::latency::Phase::start("origin_lock_wait");
        let mut guard = gate.lock_owned().await;
        lock_phase.complete(true);
        let earliest = (*guard).max(robots_ready);
        self.wait_for_publisher(&key, earliest).await?;
        let rps = self.config.host_rps.unwrap_or(1.0).min(1.0);
        if !shared || self.config.host_rps.is_some() {
            self.pipeline.limiter.acquire_at(&key, Some(rps)).await;
            self.wait_for_publisher(&key, earliest).await?;
        }
        self.before_submit(url)?;
        let interval = if shared && self.config.host_rps.is_none() {
            Duration::ZERO
        } else {
            request_spacing(rps)?
        };
        let interval = interval.max(
            self.pipeline
                .approved_sources
                .as_ref()
                .map_or(Duration::ZERO, |sources| sources.origin_min_interval(&key)),
        );
        let local_spacing = if shared {
            interval
        } else {
            interval.max(robots_interval)
        };
        *guard = Instant::now().checked_add(local_spacing).ok_or_else(|| {
            CrawlError::PolicyDenied("request interval exceeds supported clock range".into())
        })?;
        phase.complete(true);
        Ok(NetworkLease {
            min_spacing: robots_interval.max(interval),
            _guard: guard,
            origin: Some(key),
            signals,
        })
    }
    async fn acquire_origin(&self, url: &str) -> Result<(), CrawlError> {
        if self.pipeline.host_pace.regional.get().is_none() {
            return Ok(());
        }
        let key = origin(url)?;
        let spacing = self
            .pipeline
            .robots
            .min_interval_public(
                url,
                self.config.user_agent_or(&self.pipeline.default_user_agent),
                self.config.public_only,
            )
            .await;
        let configured = self
            .config
            .host_rps
            .map_or(Ok(Duration::ZERO), request_spacing)?;
        let approved = self
            .pipeline
            .approved_sources
            .as_ref()
            .map_or(Duration::ZERO, |sources| sources.origin_min_interval(&key));
        self.acquire_regional(&key, spacing.max(configured).max(approved))
            .await
    }

    async fn acquire_origin_for_lease(
        &self,
        url: &str,
        lease: &NetworkLease,
    ) -> Result<(), CrawlError> {
        let key = origin(url)?;
        if lease.origin.as_deref() != Some(key.as_str()) {
            return Err(CrawlError::PolicyDenied(
                "network lease belongs to another origin".into(),
            ));
        }
        self.acquire_regional(&key, lease.min_spacing).await
    }
    async fn acquire_document_origin_for_lease(
        &self,
        url: &str,
        lease: &NetworkLease,
    ) -> Result<(), CrawlError> {
        crate::with_page_probe(
            self.page_probe.clone(),
            self.acquire_origin_for_lease(url, lease),
        )
        .await
    }

    async fn after_network(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<(), CrawlError> {
        self.pipeline
            .host_pace
            .observe_response_and_defer(url, status, headers, body, self.lease.clone())
            .await
    }
    fn response_allowed(&self, headers: &[(String, String)]) -> bool {
        let mut signals = ContentSignals::default();
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("content-signal") {
                signals.merge(&ContentSignals::parse(v));
            }
        }
        self.config.content_purpose.permits_tdm_response(headers)
            && signals.permits(self.config.content_purpose)
            && (self.config.allow_policy_downgrade
                || !signals.saving.is_some_and(|m| m < self.config.saving_mode))
    }
    fn after(&self, url: &str, status: u16, headers: &[(String, String)], body: &[u8]) {
        self.pipeline
            .host_pace
            .robots_response(url, status, headers, body);
    }
}
fn request_spacing(rps: f64) -> Result<Duration, CrawlError> {
    if !rps.is_finite() || rps <= 0.0 {
        return Err(
            CrawlError::Other("host_rps must be a finite positive number".into())
                .diagnosed(crate::FailureCode::InvalidOptions),
        );
    }
    Duration::try_from_secs_f64(1.0 / rps.min(1.0)).map_err(|_| {
        CrawlError::Other("request interval exceeds supported duration".into())
            .diagnosed(crate::FailureCode::InvalidOptions)
    })
}
impl Pipeline {
    /// Stable binding between the trusted policy that admitted a crawl and the
    /// policy available to the worker. Map ordering is independent of JSON input.
    pub fn approved_policy_fingerprint(&self) -> Option<String> {
        use aws_lc_rs::digest::{SHA256, digest};
        use std::fmt::Write;

        let sources = self.approved_sources.as_ref()?;
        let urls: BTreeMap<_, _> = sources
            .urls
            .iter()
            .map(|(url, approval)| (url.as_str(), approval))
            .collect();
        let mut sites: Vec<_> = self
            .site_policies
            .iter()
            .map(|site| {
                (
                    &site.url_prefix,
                    &site.terms_url,
                    &site.review,
                    site.prohibited,
                )
            })
            .collect();
        sites.sort_unstable();
        let canonical = serde_json::to_vec(&(
            "approved-source-policy-v4",
            &self.default_user_agent,
            urls,
            sites,
        ))
        .expect("approved source policy contains JSON-compatible values");
        let hash = digest(&SHA256, &canonical);
        let mut fingerprint = String::with_capacity(64);
        for byte in hash.as_ref() {
            write!(fingerprint, "{byte:02x}").expect("writing to a String");
        }
        Some(fingerprint)
    }

    pub fn validate_approved_source(
        &self,
        url: &str,
        purpose: ContentPurpose,
    ) -> Result<(), CrawlError> {
        self.approved_source_expiry(url, purpose).map(drop)
    }

    pub(crate) fn approved_source_expiry(
        &self,
        url: &str,
        purpose: ContentPurpose,
    ) -> Result<Option<u64>, CrawlError> {
        let Some(sources) = &self.approved_sources else {
            return Ok(None);
        };
        let expiry = sources.approval(url, purpose)?.expires_at();
        if self
            .site_policies
            .iter()
            .any(|site| site.prohibited && prefix_matches(&site.url_prefix, url))
        {
            return Err(CrawlError::PolicyDenied(
                "site policy prohibits automated collection".into(),
            ));
        }
        Ok((expiry != u64::MAX).then_some(expiry))
    }

    pub fn validate_approved_origin(&self, url: &str) -> Result<(), CrawlError> {
        if let Some(sources) = &self.approved_sources {
            sources.validate_policy_origin(url)?;
        }
        Ok(())
    }

    pub(crate) async fn project_approved_page(
        &self,
        page: crate::FetchedPage,
        decision: &mut PolicyDecision,
    ) -> Result<Option<serde_json::Value>, CrawlError> {
        let sources = self
            .approved_sources
            .as_ref()
            .expect("approved source mode");
        let purpose = decision.purpose;
        let approval = sources.approval(&page.final_url, purpose)?;
        let SourceApproval::Fields(fields) = approval else {
            return Ok(None);
        };
        if decision.saving_mode != SavingMode::Full {
            return Ok(None);
        }
        let relative_expiry = fields
            .retention_secs
            .map(|retention| {
                decision
                    .checked_at
                    .checked_add(retention.get())
                    .ok_or_else(|| {
                        CrawlError::PolicyDenied(
                            "approved field retention exceeds clock range".into(),
                        )
                    })
            })
            .transpose()?;
        let extracted_expires_at = relative_expiry
            .into_iter()
            .chain(fields.retention_until.map(NonZeroU64::get))
            .min();
        if extracted_expires_at.is_some_and(|cutoff| cutoff <= decision.checked_at) {
            decision.extracted_expires_at = extracted_expires_at;
            return Ok(None);
        }
        let mut content_types = page
            .headers
            .iter()
            .filter_map(|(name, value)| name.eq_ignore_ascii_case("content-type").then_some(value));
        let json = content_types
            .next()
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
            && content_types.next().is_none();
        if page.truncated
            || page.header("content-range").is_some()
            || page.body.len() > APPROVED_JSON_BODY_LIMIT
            || !json
        {
            return Err(CrawlError::PolicyDenied(
                "approved fields require a complete bounded application/json response".into(),
            ));
        }
        let sources = Arc::clone(sources);
        let result = crate::run_cpu(move || {
            verify_approval_expiry(page.approval_expires_at.unwrap_or(u64::MAX))?;
            if extracted_expires_at.is_some_and(|cutoff| verify_approval_expiry(cutoff).is_err()) {
                return Ok(None);
            }
            match sources.approval(&page.final_url, purpose)? {
                SourceApproval::Fields(fields) => fields.project(&page.body).map(Some),
                SourceApproval::Review(_) => Ok(None),
            }
        })
        .await?;
        decision.extracted_expires_at = extracted_expires_at;
        Ok(result)
    }

    pub fn network_policy(&self, cfg: &CrawlerRunConfig) -> SharedNetworkPolicy {
        self.network_policy_until(cfg, u64::MAX)
    }

    pub(crate) fn network_policy_until(
        &self,
        cfg: &CrawlerRunConfig,
        approval_expires_at: u64,
    ) -> SharedNetworkPolicy {
        SharedNetworkPolicy(Arc::new(CrawlNetworkPolicy {
            page_probe: crate::origin_budget::current_page_probe(),
            lease: crate::request_signing::current_request_audit().and_then(|a| a.signing_lease()),
            approval_expires_at,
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
        if !cfg.content_purpose.permits_tdm_response(headers) {
            return Err(CrawlError::PolicyDenied(
                "content purpose denied by TDM-Reservation".into(),
            ));
        }
        let mut signals = if cfg.check_robots_txt
            && (url.starts_with("http://") || url.starts_with("https://"))
        {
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
            sources: {
                let mut sources = Vec::new();
                if cfg.check_robots_txt {
                    sources.push(format!("{}/robots.txt", origin(url).unwrap_or_default()));
                }
                sources.push(url.into());
                sources
            },
            checked_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            extracted_expires_at: None,
            approval_expires_at: None,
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

/// Checks page options and the pipeline's static network policy before I/O.
///
/// # Errors
///
/// Returns `InvalidOptions` for invalid page options or an unrepresentable
/// request rate, or a policy or URL error when network constraints are violated.
pub fn validate_network_config(
    pipeline: &Pipeline,
    cfg: &CrawlerRunConfig,
) -> Result<(), CrawlError> {
    cfg.validate().map_err(|message| {
        CrawlError::Other(message).diagnosed(crate::FailureCode::InvalidOptions)
    })?;
    validate_network_policy(pipeline, cfg)
}

pub(crate) fn validate_network_policy(
    pipeline: &Pipeline,
    cfg: &CrawlerRunConfig,
) -> Result<(), CrawlError> {
    if let Some(rate) = cfg.host_rps {
        let spacing = request_spacing(rate)?;
        if Instant::now().checked_add(spacing).is_none() {
            return Err(
                CrawlError::Other("request interval exceeds supported clock range".into())
                    .diagnosed(crate::FailureCode::InvalidOptions),
            );
        }
    }
    if pipeline.approved_sources.is_some()
        && (!cfg.public_only
            || cfg.effective_fetch_mode() != FetchMode::Http
            || cfg.method != "GET"
            || cfg.body.is_some()
            || !cfg.proxies.is_empty()
            || pipeline.browser_config.proxy.is_some()
            || !cfg.cookies.is_empty()
            || !pipeline.browser_config.cookies.is_empty()
            || !cfg.headers.is_empty()
            || !pipeline.browser_config.headers.is_empty())
    {
        return Err(CrawlError::PolicyDenied(
            "approved source mode requires a public HTTP GET without custom headers, cookies, body or proxy".into(),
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
        if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() {
            return Err(CrawlError::InvalidUrl("expected HTTP(S) origin".into()));
        }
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
