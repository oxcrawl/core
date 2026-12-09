use async_trait::async_trait;
use crawl4rs_async::sync::Mutex;
use crawl4rs_core::{
    ContentSignals, CrawlError, FetchRequest, Fetcher, RetryClass, RobotsAccess, RobotsPolicy,
    access_restriction_reason, origin, redirect_location,
};
use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use url::Url;

const ROBOTS_VERIFICATION_BUDGET: Duration = Duration::from_secs(10);
pub(in crate::robots) const VERIFIED_POLICY_TTL: Duration = Duration::from_secs(3600);
const FIRST_FETCH_BUDGET: Duration = Duration::from_secs(7);

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Rule {
    allow: bool,
    path: String,
}
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct Group {
    agents: Vec<String>,
    rules: Vec<Rule>,
    delay: f64,
    signals: ContentSignals,
    /// Longest-match index. Rebuilt after a Redis round-trip; not part of the policy document.
    #[serde(skip)]
    index: OnceLock<RuleIndex>,
}
/// Byte trie of `*` free rules. The node reached by the longest matching prefix wins.
#[derive(Debug, Clone)]
struct PrefixTrie {
    allow: Vec<Option<bool>>,
    head: Vec<u32>,
    edge_byte: Vec<u8>,
    edge_child: Vec<u32>,
    edge_next: Vec<u32>,
}
#[derive(Debug, Clone, Default)]
struct RuleIndex {
    prefixes: Option<PrefixTrie>,
    exact: HashMap<String, bool>,
    globs: Vec<Rule>,
}
impl RuleIndex {
    fn build(rules: &[Rule]) -> Self {
        let mut prefix_allow = HashMap::<String, bool>::new();
        let mut exact = HashMap::<String, bool>::new();
        let mut globs = Vec::new();
        let prefer_allow = |slot: &mut bool, allow: bool| {
            if allow {
                *slot = true;
            }
        };
        for rule in rules {
            if rule.path.is_empty() {
                continue;
            }
            let allow = rule.allow;
            if rule.path.as_bytes().contains(&b'*') {
                globs.push(rule.clone());
                continue;
            }
            if let Some(path) = rule.path.strip_suffix('$') {
                exact
                    .entry(path.to_owned())
                    .and_modify(|slot| prefer_allow(slot, allow))
                    .or_insert(allow);
            } else {
                prefix_allow
                    .entry(rule.path.clone())
                    .and_modify(|slot| prefer_allow(slot, allow))
                    .or_insert(allow);
            }
        }
        let prefixes = if prefix_allow.is_empty() {
            None
        } else {
            Some(PrefixTrie::from_rules(prefix_allow))
        };
        Self {
            prefixes,
            exact,
            globs,
        }
    }
}
impl PrefixTrie {
    fn from_rules(rules: HashMap<String, bool>) -> Self {
        let mut trie = Self {
            allow: vec![None],
            head: vec![u32::MAX],
            edge_byte: Vec::new(),
            edge_child: Vec::new(),
            edge_next: Vec::new(),
        };
        for (pattern, allow) in rules {
            trie.insert(&pattern, allow);
        }
        trie
    }
    fn insert(&mut self, pattern: &str, allow: bool) {
        let mut node = 0u32;
        for byte in pattern.bytes() {
            node = self.child(node, byte);
        }
        let slot = &mut self.allow[node as usize];
        *slot = Some(slot.unwrap_or(false) || allow);
    }
    fn child(&mut self, node: u32, byte: u8) -> u32 {
        let mut edge = self.head[node as usize];
        while edge != u32::MAX {
            if self.edge_byte[edge as usize] == byte {
                return self.edge_child[edge as usize];
            }
            edge = self.edge_next[edge as usize];
        }
        let child = self.allow.len() as u32;
        self.allow.push(None);
        self.head.push(u32::MAX);
        let edge = self.edge_byte.len() as u32;
        self.edge_byte.push(byte);
        self.edge_child.push(child);
        self.edge_next.push(self.head[node as usize]);
        self.head[node as usize] = edge;
        child
    }
    fn longest(&self, path: &str) -> Option<(usize, bool)> {
        let mut node = 0u32;
        let mut found = None;
        if let Some(allow) = self.allow[0] {
            found = Some((0, allow));
        }
        for (len, byte) in path.bytes().enumerate() {
            let mut edge = self.head[node as usize];
            let mut next = None;
            while edge != u32::MAX {
                if self.edge_byte[edge as usize] == byte {
                    next = Some(self.edge_child[edge as usize]);
                    break;
                }
                edge = self.edge_next[edge as usize];
            }
            let Some(child) = next else {
                break;
            };
            node = child;
            if let Some(allow) = self.allow[node as usize] {
                found = Some((len + 1, allow));
            }
        }
        found
    }
}
impl Group {
    fn rule_index(&self) -> &RuleIndex {
        if let Some(index) = self.index.get() {
            return index;
        }
        let built = RuleIndex::build(&self.rules);
        let _ = self.index.set(built);
        self.index.get().expect("robots rule index")
    }
}
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RobotsTxt {
    groups: Vec<Group>,
    sitemaps: Vec<String>,
    max_delay: f64,
}
pub fn parse_robots(body: &str) -> RobotsTxt {
    let mut out = RobotsTxt::default();
    let mut g = Group::default();
    let mut records = false;
    for line in body.trim_start_matches('\u{feff}').lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if key.trim().eq_ignore_ascii_case("sitemap") {
            out.sitemaps.push(value.to_owned());
            continue;
        }
        if key.trim().eq_ignore_ascii_case("user-agent") {
            if records {
                out.groups.push(std::mem::take(&mut g));
                records = false;
            }
            g.agents.push(value.to_ascii_lowercase());
        } else if !g.agents.is_empty() {
            match key.trim().to_ascii_lowercase().as_str() {
                "allow" | "disallow" => {
                    records = true;
                    g.rules.push(Rule {
                        allow: key.trim().eq_ignore_ascii_case("allow"),
                        path: normalize(value),
                    });
                }
                "crawl-delay" => {
                    records = true;
                    if let Ok(n) = value.parse::<f64>()
                        && n.is_finite()
                        && n > 0.0
                    {
                        g.delay = g.delay.max(n);
                    }
                }
                "request-rate" => {
                    records = true;
                    if let Some(n) = request_rate_delay(value) {
                        g.delay = g.delay.max(n);
                    }
                }
                "content-signal" => {
                    records = true;
                    g.signals.merge(&ContentSignals::parse(value));
                }
                _ => {}
            }
        }
    }
    if !g.agents.is_empty() {
        out.groups.push(g)
    }
    out.max_delay = out
        .groups
        .iter()
        .map(|group| group.delay)
        .fold(0.0, f64::max);
    out
}
fn product(ua: &str) -> String {
    ua.split('/')
        .next()
        .unwrap_or(ua)
        .trim()
        .to_ascii_lowercase()
}
fn canonical_denial_document(body: &str) -> bool {
    body.trim_start_matches('\u{feff}').lines().all(|line| {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            return true;
        }
        let Some((key, _)) = line.split_once(':') else {
            return false;
        };
        [
            "user-agent",
            "disallow",
            "allow",
            "crawl-delay",
            "request-rate",
            "sitemap",
            "content-signal",
            "license",
        ]
        .iter()
        .any(|known| key.trim().eq_ignore_ascii_case(known))
    })
}
impl RobotsTxt {
    fn denies_every_path(&self, ua: &str) -> bool {
        let selected = self.selected(ua);
        selected
            .iter()
            .flat_map(|g| &g.rules)
            .any(|r| !r.allow && r.path == "/")
            && !selected
                .iter()
                .flat_map(|g| &g.rules)
                .any(|r| r.allow && !r.path.is_empty())
    }
    fn selected(&self, ua: &str) -> Vec<&Group> {
        let token = product(ua);
        let exact: Vec<_> = self
            .groups
            .iter()
            .filter(|g| g.agents.iter().any(|a| a == &token))
            .collect();
        if exact.is_empty() {
            self.groups
                .iter()
                .filter(|g| g.agents.iter().any(|a| a == "*"))
                .collect()
        } else {
            exact
        }
    }
    pub fn allowed(&self, ua: &str, path: &str) -> bool {
        fn prefer(winner: &mut Option<(usize, bool)>, len: usize, allow: bool) {
            if winner.is_none_or(|(n, prev)| len > n || (len == n && allow && !prev)) {
                *winner = Some((len, allow));
            }
        }
        let path = normalize(path);
        let mut winner: Option<(usize, bool)> = None;
        for group in self.selected(ua) {
            let index = group.rule_index();
            if let Some(prefixes) = &index.prefixes
                && let Some((len, allow)) = prefixes.longest(&path)
            {
                prefer(&mut winner, len, allow);
            }
            if let Some(allow) = index.exact.get(&path) {
                prefer(&mut winner, path.len(), *allow);
            }
            for rule in &index.globs {
                if !pattern_matches(&rule.path, &path) {
                    continue;
                }
                let len = rule
                    .path
                    .bytes()
                    .filter(|byte| *byte != b'*' && *byte != b'$')
                    .count();
                prefer(&mut winner, len, rule.allow);
            }
        }
        winner.map(|(_, allow)| allow).unwrap_or(true)
    }
    pub fn delay_secs(&self, ua: &str) -> f64 {
        self.selected(ua)
            .iter()
            .map(|g| g.delay)
            .fold(0.0, f64::max)
    }
    pub fn signals(&self, ua: &str) -> ContentSignals {
        let mut out = ContentSignals::default();
        // Content-use restrictions are cumulative: a crawler-specific access
        // group must not erase a publisher's global content-use reservations.
        for g in self.selected(ua).into_iter().chain(
            self.groups
                .iter()
                .filter(|g| g.agents.iter().any(|a| a == "*")),
        ) {
            out.merge(&g.signals)
        }
        out
    }
}
pub(in crate::robots) fn normalize(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(n) = std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|s| u8::from_str_radix(s, 16).ok())
                .ok_or(())
        {
            if n.is_ascii_alphanumeric() || b"-._~".contains(&n) {
                out.push(n as char)
            } else {
                out.push_str(&format!("%{n:02X}"))
            }
            i += 3;
            continue;
        }
        if bytes[i].is_ascii() {
            out.push(bytes[i] as char)
        } else {
            out.push_str(&format!("%{:02X}", bytes[i]))
        }
        i += 1;
    }
    out
}
pub(in crate::robots) fn pattern_matches(pattern: &str, text: &str) -> bool {
    let anchored = pattern.ends_with('$');
    let pattern = pattern.strip_suffix('$').unwrap_or(pattern);
    // A rule without `*` is a prefix, or an exact path when it ends in `$`.
    if !pattern.as_bytes().contains(&b'*') {
        return if anchored {
            text == pattern
        } else {
            text.starts_with(pattern)
        };
    }
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut i, mut j, mut star, mut mark) = (0, 0, None, 0);
    loop {
        if i == p.len() {
            if !anchored || j == t.len() {
                return true;
            }
        } else if p[i] == b'*' {
            star = Some(i);
            i += 1;
            mark = j;
            continue;
        } else if j < t.len() && p[i] == t[j] {
            i += 1;
            j += 1;
            continue;
        }
        if let Some(s) = star
            && mark < t.len()
        {
            mark += 1;
            j = mark;
            i = s + 1;
            continue;
        }
        return false;
    }
}
fn request_rate_delay(value: &str) -> Option<f64> {
    let (r, s) = value.split_once('/')?;
    let r = r.trim().parse::<f64>().ok()?;
    let s = s.trim().parse::<f64>().ok()?;
    (r.is_finite() && s.is_finite() && r > 0.0 && s > 0.0).then_some(s / r)
}
const MAX_POLICY_BYTES: usize = 1024 * 1024;
const MAX_ORIGINS_PER_SCOPE: usize = 1_024;
const EVICTED_POLICY_UNAVAILABLE: &str = "robots policy could not be verified after cache eviction";

#[derive(Clone)]
pub(in crate::robots) struct Entry {
    pub(in crate::robots) robots: Option<Arc<RobotsTxt>>,
    pub(in crate::robots) last_known: Option<Arc<RobotsTxt>>,
    pub(in crate::robots) observed: Option<Instant>,
    pub(in crate::robots) expires: Instant,
    pub(in crate::robots) etag: Option<String>,
    pub(in crate::robots) modified: Option<String>,
    pub(in crate::robots) error: Option<String>,
}

impl Entry {
    fn can_evict(&self, now: Instant) -> bool {
        if self.expires > now {
            return false;
        }
        let Some((observed, policy)) = self.observed.zip(self.last_known.as_deref()) else {
            return true;
        };
        Duration::try_from_secs_f64(policy.max_delay)
            .ok()
            .and_then(|delay| observed.checked_add(delay))
            .is_some_and(|ready| ready <= now)
    }
}

struct PolicySnapshot {
    robots: Arc<RobotsTxt>,
    observed: Option<Instant>,
}

type Cell = Arc<Mutex<Option<Entry>>>;

#[derive(Default)]
struct OriginCache {
    entries: HashMap<String, Cell>,
    evicted_verified_policy: bool,
}

impl OriginCache {
    fn admit(&mut self, key: &str) -> Result<Cell, CrawlError> {
        if let Some(cell) = self.entries.get(key) {
            return Ok(Arc::clone(cell));
        }
        if self.entries.len() == MAX_ORIGINS_PER_SCOPE {
            let now = Instant::now();
            let victim = self
                .entries
                .iter()
                .filter_map(|(origin, cell)| {
                    if Arc::strong_count(cell) != 1 {
                        return None;
                    }
                    let stored = cell.try_lock().ok()?;
                    let entry = stored.as_ref();
                    entry.is_none_or(|entry| entry.can_evict(now)).then(|| {
                        (
                            origin,
                            entry.is_some_and(|entry| entry.last_known.is_some()),
                        )
                    })
                })
                .min_by_key(|(_, verified)| *verified);
            let Some((victim, verified_policy)) = victim else {
                return Err(CrawlError::RobotsUnavailable(
                    "robots cache at capacity".into(),
                ));
            };
            let victim = victim.clone();
            self.entries.remove(&victim);
            self.evicted_verified_policy |= verified_policy;
        }
        let cell = Arc::new(Mutex::new(None));
        self.entries.insert(key.into(), Arc::clone(&cell));
        Ok(cell)
    }
}

pub struct RobotsCache {
    pub(in crate::robots) coordinator: Arc<crawl4rs_core::HostPace>,
    pub(in crate::robots) approved_sources: Option<Arc<crawl4rs_core::ApprovedSources>>,
    pub(in crate::robots) fetcher: Arc<dyn Fetcher>,
    ua: String,
    cache: Mutex<OriginCache>,
    public_cache: Mutex<OriginCache>,
    pub(in crate::robots) tdm: super::tdm::Cache,
    shared: Option<super::shared::SharedCache>,
}
fn robots_deadline_error(stage: &str, retry_cause: Option<&str>) -> CrawlError {
    if stage == "publisher_admission" {
        return CrawlError::OriginWaitDeadline("origin policy wait exceeds robots lookup deadline");
    }
    let mut message =
        format!("robots acquisition deadline exceeded (10s total budget, stage={stage})");
    if let Some(cause) = retry_cause {
        message.push_str("; retry triggered by: ");
        message.extend(cause.chars().take(256));
    }
    CrawlError::Transient(message)
}

impl RobotsCache {
    pub fn new(fetcher: Arc<dyn Fetcher>, ua: impl Into<String>) -> Self {
        Self {
            coordinator: crawl4rs_core::HostPace::new(),
            approved_sources: None,
            fetcher,
            ua: ua.into(),
            cache: Mutex::new(OriginCache::default()),
            public_cache: Mutex::new(OriginCache::default()),
            tdm: super::tdm::Cache::default(),
            shared: None,
        }
    }
    /// Optional second-level cache for verified public policies.
    pub fn with_shared_public_cache(
        mut self,
        url: &str,
        namespace: &str,
        unsigned_probe: bool,
    ) -> Result<Self, &'static str> {
        self.shared = Some(super::shared::SharedCache::new(
            url,
            namespace,
            unsigned_probe,
        )?);
        Ok(self)
    }
    pub fn with_coordinator(mut self, coordinator: Arc<crawl4rs_core::HostPace>) -> Self {
        self.coordinator = coordinator;
        self
    }
    pub fn with_approved_sources(
        mut self,
        sources: Option<Arc<crawl4rs_core::ApprovedSources>>,
    ) -> Self {
        self.approved_sources = sources;
        self
    }
    /// Kept for source compatibility; publisher prefixes can no longer override robots.
    pub fn with_authorized_prefixes(
        fetcher: Arc<dyn Fetcher>,
        ua: impl Into<String>,
        prefixes: impl IntoIterator<Item = String>,
    ) -> Result<Self, String> {
        if prefixes.into_iter().any(|p| !p.trim().is_empty()) {
            return Err("robots authorization prefixes are no longer supported; ask the publisher to update robots.txt or provide an authorized API".into());
        }
        Ok(Self::new(fetcher, ua))
    }
    fn is_plain_text(page: &crawl4rs_core::FetchedPage) -> bool {
        page.header("content-type")
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/plain"))
    }

    fn policy_file_access_error(&self, page: &crawl4rs_core::FetchedPage) -> bool {
        self.approved_sources.is_none()
            && matches!(page.status, 401 | 403)
            && page.header("retry-after").is_none()
    }

    pub(in crate::robots) fn approved_policy_spacing(&self, url: &str) -> Duration {
        self.approved_sources
            .as_ref()
            .map_or(Duration::ZERO, |sources| {
                origin(url).map_or(Duration::ZERO, |key| sources.origin_min_interval(&key))
            })
    }

    async fn load(&self, key: &str) -> Result<Arc<RobotsTxt>, CrawlError> {
        self.load_public(key, false).await
    }

    fn cache_for(&self, public_only: bool) -> &Mutex<OriginCache> {
        if public_only || self.approved_sources.is_some() {
            &self.public_cache
        } else {
            &self.cache
        }
    }

    async fn load_public(
        &self,
        key: &str,
        public_only: bool,
    ) -> Result<Arc<RobotsTxt>, CrawlError> {
        self.load_snapshot(key, public_only)
            .await
            .map(|snapshot| snapshot.robots)
    }

    async fn load_snapshot(
        &self,
        key: &str,
        public_only: bool,
    ) -> Result<PolicySnapshot, CrawlError> {
        let lookup = crawl4rs_core::latency::Phase::start("robots_cache_lookup");
        if let Some(sources) = &self.approved_sources {
            sources.validate_policy_origin(key)?;
        }
        let (cell, evicted_verified_policy) = {
            let mut cache = self.cache_for(public_only).lock().await;
            (cache.admit(key)?, cache.evicted_verified_policy)
        };
        // Cancellation drops this lock; no abandoned Pending marker can strand waiters.
        let mut entry = cell.lock().await;
        if let Some(e) = entry.as_ref().filter(|e| e.expires > Instant::now()) {
            lookup.complete_as("robots_cache_hit", e.robots.is_some());
            return e
                .robots
                .clone()
                .map(|robots| PolicySnapshot {
                    robots,
                    observed: e.observed,
                })
                .ok_or_else(|| CrawlError::RobotsUnavailable(e.error.clone().unwrap_or_default()));
        }
        lookup.complete_as("robots_cache_miss", true);
        let approved = self.approved_sources.is_some();
        let shared = self.shared.as_ref().filter(|_| public_only || approved);
        if let Some(shared) = shared
            && entry.is_none()
        {
            let lookup = crawl4rs_core::latency::Phase::start("robots_redis_lookup");
            if let Some(cached) = shared.get(key, &self.ua, approved).await
                && let Some(robots) = cached.robots.clone()
            {
                // Approval may have expired while the shared lookup was in flight.
                if let Some(sources) = &self.approved_sources {
                    sources.validate_policy_origin(key)?;
                }
                let observed = cached.observed;
                *entry = Some(cached);
                lookup.complete_as("robots_redis_hit", true);
                return Ok(PolicySnapshot { robots, observed });
            }
            lookup.complete_as("robots_redis_miss", true);
        }
        let probe = crawl4rs_core::latency::Phase::start("robots_network_probe");
        let mut headers = Vec::new();
        if let Some(e) = entry.as_ref().filter(|e| e.last_known.is_some()) {
            if let Some(v) = &e.etag {
                headers.push(("If-None-Match".into(), v.clone()))
            }
            if let Some(v) = &e.modified {
                headers.push(("If-Modified-Since".into(), v.clone()))
            }
        }
        let mut attempts = 0;
        let mut hop = 0;
        let mut stage = "publisher_admission";
        let mut retry_cause = None;
        let mut redirect_limit_reached = false;
        let fetched = async {
            let mut url = format!("{key}/robots.txt");
            let mut approval_expires_at = u64::MAX;
            let deadline = Instant::now() + ROBOTS_VERIFICATION_BUDGET;
            let mut retried = false;
            loop {
                stage = "publisher_admission";
                let mut slot = self.coordinator.robots_slot(&url).await?;
                if let Some(sources) = &self.approved_sources {
                    let expiry = sources.policy_origin_expiry(&url)?.unwrap_or(u64::MAX);
                    approval_expires_at = approval_expires_at.min(expiry);
                }
                let spacing = self.approved_policy_spacing(&url);
                let budget = self.coordinator.robots_wire_budget(&url, spacing);
                if budget.is_none() && !spacing.is_zero() {
                    let next = Instant::now().checked_add(spacing).ok_or_else(|| {
                        CrawlError::RobotsUnavailable(
                            "approved origin interval exceeds clock range".into(),
                        )
                    })?;
                    *slot = (*slot).max(next);
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(robots_deadline_error(stage, retry_cause.as_deref()));
                }
                attempts += 1;
                stage = "fetch";
                let request = FetchRequest {
                    public_only: public_only || self.approved_sources.is_some(),
                    follow_redirects: false,
                    url: url.clone(),
                    timeout: remaining,
                    user_agent: self.ua.clone(),
                    headers: headers.clone(),
                    origin_budget: budget,
                    origin_spacing: spacing,
                    approval_expires_at: (approval_expires_at != u64::MAX)
                        .then_some(approval_expires_at),
                    ..FetchRequest::default()
                };
                // A slow first exchange should leave time for the existing
                // transient retry. Both attempts still require a policy slot.
                let response = if !retried && remaining > FIRST_FETCH_BUDGET {
                    match crawl4rs_async::timeout(FIRST_FETCH_BUDGET, self.fetcher.fetch(request))
                        .await
                    {
                        Ok(result) => result,
                        Err(_) => {
                            retried = true;
                            retry_cause = Some("first robots.txt fetch timed out".into());
                            continue;
                        }
                    }
                } else {
                    self.fetcher.fetch(request).await
                };
                let page = match response {
                    Ok(page) => page,
                    Err(error) if !retried && error.retry_class() == RetryClass::Transient => {
                        retried = true;
                        retry_cause = Some(error.to_string());
                        // The next attempt acquires its own policy slot, keeps the
                        // same identity and consumes the original ten-second budget.
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                // An HTTP status on the robots file alone does not establish
                // that the origin restricted access to its content.
                let restriction_status = if self.policy_file_access_error(&page) {
                    200
                } else {
                    page.status
                };
                stage = "regional_policy_update";
                self.coordinator
                    .robots_response_and_defer(&url, restriction_status, &page.headers, &page.body)
                    .await?;
                if let Some(reason) =
                    access_restriction_reason(restriction_status, &page.headers, &page.body)
                {
                    tracing::info!(
                        status = page.status,
                        reason = "access_restricted",
                        "robots response unusable"
                    );
                    return Err(CrawlError::RobotsUnavailable(format!(
                        "HTTP {}: {reason}",
                        page.status
                    )));
                }
                // Preserve any potential restrictive robots document for parsing.
                // A publisher cooldown or Retry-After must never be shortened.
                if !retried
                    && matches!(page.status, 408 | 429 | 500 | 502 | 503 | 504)
                    && page.header("retry-after").is_none()
                    && (page.body.is_empty() || !Self::is_plain_text(&page))
                {
                    retried = true;
                    retry_cause = Some(format!("HTTP {}", page.status));
                    tracing::info!(
                        status = page.status,
                        reason = "transient_http",
                        "robots retry"
                    );
                    continue;
                }
                if let Some(next) = redirect_location(page.status, &page.headers, &url) {
                    if let Some(sources) = &self.approved_sources {
                        sources.validate_policy_origin(&next)?;
                    }
                    if hop == 5 {
                        redirect_limit_reached = true;
                        break;
                    }
                    hop += 1;
                    url = next;
                    headers.clear();
                    continue;
                }
                return Ok(page);
            }
            Err(CrawlError::RobotsUnavailable(
                "robots redirect limit exceeded".into(),
            ))
        };
        let fetched = crawl4rs_async::timeout(ROBOTS_VERIFICATION_BUDGET, fetched)
            .await
            .unwrap_or_else(|_| Err(robots_deadline_error(stage, retry_cause.as_deref())));
        probe.complete(fetched.is_ok());
        let mut page = match fetched {
            Ok(page) => page,
            // A signer outage or a publisher wait deadline gives us no new
            // robots policy. Preserve the typed failure and let the next
            // request retry the refresh as soon as publisher pacing allows.
            Err(e)
                if matches!(
                    e.failure_code(),
                    crawl4rs_core::FailureCode::SignerUnavailable
                        | crawl4rs_core::FailureCode::OriginWaitDeadline
                ) =>
            {
                return Err(e);
            }
            Err(e) => {
                let use_fallback = redirect_limit_reached
                    || (stage == "fetch"
                        && self.approved_sources.is_none()
                        && matches!(e, CrawlError::OriginBudgetUnavailable))
                    || (stage == "fetch"
                        && matches!(
                            e,
                            CrawlError::Fetch(_)
                                | CrawlError::Transient(_)
                                | CrawlError::Io(_)
                                | CrawlError::Tls(_)
                                | CrawlError::Http(_)
                        ))
                    || (stage == "fetch"
                        && matches!(
                            e.failure_code(),
                            crawl4rs_core::FailureCode::Deadline
                                | crawl4rs_core::FailureCode::Dns
                                | crawl4rs_core::FailureCode::DnsNoPublicAddress
                                | crawl4rs_core::FailureCode::Connect
                                | crawl4rs_core::FailureCode::Tls
                                | crawl4rs_core::FailureCode::HttpProtocol
                        ));
                let negative_ttl = if e.retry_class() == RetryClass::Transient
                    || matches!(e, CrawlError::OriginBudgetUnavailable)
                {
                    Duration::from_secs(5)
                } else {
                    Duration::from_secs(60)
                };
                let reason = match &e {
                    CrawlError::Tls(_) => "tls_failure",
                    CrawlError::Http(_) => "http_protocol_failure",
                    CrawlError::OriginBudgetUnavailable => "publisher_budget",
                    CrawlError::PolicyDenied(_) | CrawlError::AccessRestricted(_) => {
                        "policy_denied"
                    }
                    CrawlError::RobotsUnavailable(_) => "robots_policy_or_response",
                    _ if e.retry_class() == RetryClass::Transient => "transient_acquisition",
                    _ => "acquisition_failed",
                };
                tracing::info!(reason, "robots verification failed");
                let msg = format!("{key}/robots.txt: {e} (attempts={attempts}, redirects={hop})");
                let last_known = entry.as_ref().and_then(|cached| cached.last_known.clone());
                let fallback = if use_fallback {
                    last_known
                        .clone()
                        .or_else(|| (!evicted_verified_policy).then(Arc::default))
                } else {
                    None
                };
                let previous = entry.take();
                let observed = previous.as_ref().and_then(|cached| cached.observed);
                *entry = Some(Entry {
                    robots: fallback.clone(),
                    last_known,
                    observed,
                    expires: Instant::now() + negative_ttl,
                    etag: previous.as_ref().and_then(|cached| cached.etag.clone()),
                    modified: previous.and_then(|cached| cached.modified),
                    error: Some(msg.clone()),
                });
                if let Some(robots) = fallback {
                    tracing::info!(
                        reason,
                        "using cached or default robots policy after acquisition failure"
                    );
                    return Ok(PolicySnapshot { robots, observed });
                }
                return Err(CrawlError::RobotsUnavailable(msg));
            }
        };
        // Ordinary client errors indicate an unavailable policy file. Still
        // honor any directives actually returned with that status.
        let missing_policy = (400..500).contains(&page.status)
            && !matches!(page.status, 401 | 403 | 407 | 429 | 451)
            && (self.approved_sources.is_none() || !matches!(page.status, 408 | 425))
            && page.header("retry-after").is_none();
        let temporary_server_error =
            (500..600).contains(&page.status) && page.header("retry-after").is_none();
        let file_access_error = self.policy_file_access_error(&page);
        let restrictive_error = file_access_error
            || (page.status >= 400
                && !missing_policy
                && !temporary_server_error
                && Self::is_plain_text(&page));
        let received_bytes = page.body.len();
        let complete = received_bytes <= MAX_POLICY_BYTES && !page.truncated;
        let parsed = if ((200..300).contains(&page.status)
            || missing_policy
            || temporary_server_error
            || restrictive_error)
            && page.status != 206
            && complete
        {
            let body = std::mem::take(&mut page.body);
            let ua = self.ua.clone();
            crawl4rs_core::run_cpu(move || {
                if restrictive_error {
                    let text = std::str::from_utf8(&body).ok()?;
                    if !canonical_denial_document(text) {
                        return None;
                    }
                }
                let robots = parse_robots(&String::from_utf8_lossy(&body));
                (!restrictive_error || file_access_error || robots.denies_every_path(&ua))
                    .then(|| Arc::new(robots))
            })
            .await
        } else {
            None
        };
        let no_file = self.approved_sources.is_none()
            && (missing_policy
                || file_access_error
                || page.status < 200
                || (300..400).contains(&page.status))
            && page.header("retry-after").is_none();
        let usable_rules = parsed.as_ref().is_some_and(|robots| {
            robots.groups.iter().any(|group| {
                !group.rules.is_empty()
                    || group.delay > 0.0
                    || group.signals.search.is_some()
                    || group.signals.ai_input.is_some()
                    || group.signals.ai_train.is_some()
                    || group.signals.saving.is_some()
            })
        });
        let revalidated = page.status == 304 && hop == 0 && !headers.is_empty();
        if complete && (temporary_server_error || (no_file && !usable_rules && !revalidated)) {
            let previous = entry.take();
            let observed = previous.as_ref().and_then(|cached| cached.observed);
            let retain_validators = !usable_rules;
            let last_known = parsed
                .filter(|_| usable_rules)
                .or_else(|| previous.as_ref()?.last_known.clone());
            let previous = previous.filter(|_| retain_validators);
            let robots = last_known
                .clone()
                .or_else(|| (!evicted_verified_policy).then(Arc::default));
            if robots.is_some() {
                tracing::info!(
                    status = page.status,
                    "using available rules or default for unavailable robots file"
                );
            }
            *entry = Some(Entry {
                robots: robots.clone(),
                last_known,
                observed,
                expires: Instant::now()
                    + Duration::from_secs(if temporary_server_error { 5 } else { 60 }),
                etag: previous.as_ref().and_then(|cached| cached.etag.clone()),
                modified: previous.and_then(|cached| cached.modified),
                error: robots
                    .is_none()
                    .then(|| EVICTED_POLICY_UNAVAILABLE.to_owned()),
            });
            return robots
                .map(|robots| PolicySnapshot { robots, observed })
                .ok_or_else(|| CrawlError::RobotsUnavailable(EVICTED_POLICY_UNAVAILABLE.into()));
        }
        let robots = if page.status == 304 {
            revalidated
                .then(|| entry.as_ref().and_then(|cached| cached.last_known.clone()))
                .flatten()
        } else if parsed.is_some() {
            parsed
        } else {
            None
        };
        let Some(robots) = robots else {
            tracing::info!(
                status = page.status,
                truncated = page.truncated,
                oversized = received_bytes > MAX_POLICY_BYTES,
                "robots response unusable"
            );
            let reason = if page.truncated || page.status == 206 {
                "incomplete policy response"
            } else if received_bytes > MAX_POLICY_BYTES {
                "policy exceeds parsing limit"
            } else if page.status == 304 {
                "no cached rules to revalidate"
            } else {
                "status does not establish crawl permission"
            };
            let msg = format!(
                "{key}/robots.txt returned HTTP {}: {reason} (attempts={attempts}, redirects={hop}, received_bytes={received_bytes}, limit_bytes={MAX_POLICY_BYTES}, truncated={}, retry_after_present={})",
                page.status,
                page.truncated,
                page.header("retry-after").is_some()
            );
            let previous = entry.take();
            *entry = Some(Entry {
                robots: None,
                last_known: previous
                    .as_ref()
                    .and_then(|cached| cached.last_known.clone()),
                observed: previous.as_ref().and_then(|cached| cached.observed),
                expires: Instant::now() + Duration::from_secs(60),
                etag: previous.as_ref().and_then(|cached| cached.etag.clone()),
                modified: previous.and_then(|cached| cached.modified),
                error: Some(msg.clone()),
            });
            return Err(CrawlError::RobotsUnavailable(msg));
        };
        let old = if page.status == 304 {
            entry.clone()
        } else {
            None
        };
        let observed = Instant::now();
        let verified = Entry {
            robots: Some(robots.clone()),
            last_known: Some(robots.clone()),
            observed: Some(observed),
            expires: observed + VERIFIED_POLICY_TTL,
            etag: (hop == 0)
                .then(|| {
                    page.header("etag")
                        .map(str::to_owned)
                        .or_else(|| old.as_ref().and_then(|e| e.etag.clone()))
                })
                .flatten(),
            modified: (hop == 0)
                .then(|| {
                    page.header("last-modified")
                        .map(str::to_owned)
                        .or_else(|| old.and_then(|e| e.modified))
                })
                .flatten(),
            error: None,
        };
        *entry = Some(verified.clone());
        // Share successful direct documents only. Local fallback, redirects and
        // publisher cooldown responses retain their existing acquisition path.
        if let Some(shared) = shared
            && hop == 0
            && super::shared::allows_shared_response(&page)
        {
            shared.put(key, &self.ua, approved, verified).await;
        }
        Ok(PolicySnapshot {
            robots,
            observed: Some(observed),
        })
    }
}
fn allows_url(robots: &RobotsTxt, url: &Url, ua: &str) -> bool {
    let mut path = url.path().to_owned();
    if let Some(query) = url.query() {
        path.push('?');
        path.push_str(query);
    }
    robots.allowed(ua, &path)
}

#[async_trait]
impl RobotsPolicy for RobotsCache {
    async fn tdm_reserved(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
        site_policies: [&[crawl4rs_core::SitePolicy]; 2],
    ) -> Result<bool, CrawlError> {
        self.origin_tdm_reserved(url, ua, public_only, site_policies)
            .await
    }

    async fn sitemaps(
        &self,
        url: &str,
        _ua: &str,
        public_only: bool,
    ) -> Result<Vec<String>, CrawlError> {
        Ok(self
            .load_public(&origin(url)?, public_only)
            .await?
            .sitemaps
            .clone())
    }
    async fn allowed(&self, url: &str, ua: &str) -> Result<bool, CrawlError> {
        self.allowed_public(url, ua, false).await
    }
    async fn allowed_public(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
    ) -> Result<bool, CrawlError> {
        let parsed = Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
        let robots = self.load_public(&origin(url)?, public_only).await?;
        Ok(allows_url(&robots, &parsed, ua))
    }
    async fn access(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
        local_pacing: bool,
    ) -> Result<Option<RobotsAccess>, CrawlError> {
        let parsed = Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
        let snapshot = self.load_snapshot(&origin(url)?, public_only).await?;
        if !allows_url(&snapshot.robots, &parsed, ua) {
            return Ok(None);
        }
        let min_interval =
            Duration::try_from_secs_f64(snapshot.robots.delay_secs(ua)).map_err(|_| {
                CrawlError::PolicyDenied("publisher interval exceeds supported duration".into())
            })?;
        let ready_at = if local_pacing && let Some(observed) = snapshot.observed {
            observed.checked_add(min_interval)
        } else {
            Some(Instant::now())
        };
        Ok(Some(RobotsAccess {
            signals: snapshot.robots.signals(ua),
            min_interval,
            ready_at,
        }))
    }
    async fn signals_public(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
    ) -> Result<ContentSignals, CrawlError> {
        Ok(self
            .load_public(&origin(url)?, public_only)
            .await?
            .signals(ua))
    }
    async fn signals(&self, url: &str, ua: &str) -> Result<ContentSignals, CrawlError> {
        Ok(self.load(&origin(url)?).await?.signals(ua))
    }
    async fn min_interval(&self, url: &str, ua: &str) -> Duration {
        self.min_interval_public(url, ua, false).await
    }
    async fn min_interval_public(&self, url: &str, ua: &str, public_only: bool) -> Duration {
        let Ok(key) = origin(url) else {
            return Duration::ZERO;
        };
        let cell = self
            .cache_for(public_only)
            .lock()
            .await
            .entries
            .get(&key)
            .cloned();
        let Some(cell) = cell else {
            return Duration::ZERO;
        };
        let entry = cell.lock().await;
        let Some(robots) = entry.as_ref().and_then(|e| e.robots.as_ref()) else {
            return Duration::ZERO;
        };
        Duration::try_from_secs_f64(robots.delay_secs(ua)).unwrap_or(Duration::MAX)
    }
    async fn pace(&self, url: &str, ua: &str) -> Duration {
        self.pace_public(url, ua, false).await
    }
    async fn pace_public(&self, url: &str, ua: &str, public_only: bool) -> Duration {
        let Ok(key) = origin(url) else {
            return Duration::ZERO;
        };
        let cell = self
            .cache_for(public_only)
            .lock()
            .await
            .entries
            .get(&key)
            .cloned();
        let Some(cell) = cell else {
            return Duration::ZERO;
        };
        let entry = cell.lock().await;
        let Some(entry) = entry.as_ref() else {
            return Duration::ZERO;
        };
        let Some(robots) = &entry.robots else {
            return Duration::ZERO;
        };
        let Ok(delay) = Duration::try_from_secs_f64(robots.delay_secs(ua)) else {
            return Duration::MAX;
        };
        entry.observed.map_or(Duration::ZERO, |observed| {
            observed.checked_add(delay).map_or(Duration::MAX, |ready| {
                ready.saturating_duration_since(Instant::now())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::FetchedPage;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn robots_match_bench() {
        if std::env::var_os("CRAWL4RS_SCAN_BENCH").is_none() {
            return;
        }
        let mut body = String::from("User-agent: *\n");
        for i in 0..4_000 {
            body.push_str(&format!(
                "Disallow: /dir{i}/private\nAllow: /dir{i}/private/public\n"
            ));
        }
        let robots = parse_robots(&body);
        let paths: Vec<String> = (0..500)
            .map(|i| format!("/dir{}/private/page", i * 8))
            .collect();
        let index_started = std::time::Instant::now();
        std::hint::black_box(robots.allowed("oxcrawl/1", &paths[0]));
        let indexed = index_started.elapsed();
        let started = std::time::Instant::now();
        for _ in 0..8 {
            for path in &paths {
                std::hint::black_box(robots.allowed("oxcrawl/1", path));
            }
        }
        eprintln!(
            "robots index {indexed:?} checks {:?} rules={} paths={}",
            started.elapsed(),
            8_000,
            paths.len()
        );
    }

    #[test]
    fn full_robots_cache_preserves_fresh_in_use_and_paced_entries() {
        let mut cache = OriginCache::default();
        let now = Instant::now();
        let policy = Arc::new(parse_robots("User-agent: *\nDisallow: /private\n"));
        let fresh = Entry {
            robots: Some(Arc::clone(&policy)),
            last_known: Some(policy),
            observed: Some(now),
            expires: now + Duration::from_secs(60),
            etag: None,
            modified: None,
            error: None,
        };
        for index in 0..MAX_ORIGINS_PER_SCOPE - 2 {
            let cell = cache.admit(&format!("https://origin{index}.test")).unwrap();
            *cell.try_lock().unwrap() = Some(fresh.clone());
        }
        let delayed = Arc::new(parse_robots("User-agent: *\nCrawl-delay: 30\n"));
        *cache
            .admit("https://paced.test")
            .unwrap()
            .try_lock()
            .unwrap() = Some(Entry {
            robots: Some(Arc::clone(&delayed)),
            last_known: Some(delayed),
            expires: now,
            ..fresh.clone()
        });
        let pinned = cache.admit("https://pinned.test").unwrap();
        *pinned.try_lock().unwrap() = Some(Entry {
            expires: now,
            ..fresh
        });

        assert!(matches!(
            cache.admit("https://new.test"),
            Err(CrawlError::RobotsUnavailable(_))
        ));
        assert_eq!(cache.entries.len(), MAX_ORIGINS_PER_SCOPE);
        assert!(!cache.evicted_verified_policy);
        drop(pinned);
        assert!(cache.admit("https://new.test").is_ok());
        assert_eq!(cache.entries.len(), MAX_ORIGINS_PER_SCOPE);
        assert!(cache.entries.contains_key("https://paced.test"));
        assert!(!cache.entries.contains_key("https://pinned.test"));
        assert!(cache.evicted_verified_policy);
    }

    #[tokio::test]
    async fn after_eviction_missing_or_unreachable_rules_do_not_grant_permission() {
        struct Responses(AtomicUsize);

        #[async_trait]
        impl Fetcher for Responses {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                if request.url.contains("unreachable.test") {
                    return Err(CrawlError::Io(std::io::ErrorKind::ConnectionRefused.into()));
                }
                let status = if request.url.contains("empty.test") {
                    200
                } else {
                    404
                };
                Ok(FetchedPage {
                    status,
                    ..Default::default()
                })
            }
        }

        let responses = Arc::new(Responses(AtomicUsize::new(0)));
        let cache = RobotsCache::new(responses.clone(), "oxcrawl/1");
        cache.public_cache.lock().await.evicted_verified_policy = true;
        for url in [
            "https://missing.test/private",
            "https://unreachable.test/private",
        ] {
            assert!(matches!(
                cache.allowed_public(url, "oxcrawl/1", true).await,
                Err(CrawlError::RobotsUnavailable(_))
            ));
        }
        assert!(
            cache
                .allowed_public("https://empty.test/", "oxcrawl/1", true)
                .await
                .unwrap()
        );
        assert!(
            cache
                .allowed("https://missing.test/", "oxcrawl/1")
                .await
                .unwrap()
        );
        assert_eq!(responses.0.load(Ordering::SeqCst), 5);
    }
    #[test]
    fn combined_groups_preserve_cloudflare_and_publisher_rules() {
        let r = parse_robots(
            "User-agent: *\nContent-signal: ai-train=no, use=reference\nAllow: /\nUser-agent: *\nDisallow: /private\nUser-agent: oxcrawl\nDisallow: /one\nUser-agent: OxCrawl\nDisallow: /two\n",
        );
        assert!(!r.allowed("otherbot/1", "/private"));
        assert!(!r.allowed("oxcrawl/1", "/one"));
        assert!(!r.allowed("oxcrawl/1", "/two"));
        assert!(r.allowed("oxcrawl/1", "/private"));
        assert_eq!(r.signals("otherbot/1").ai_train, Some(false));
        assert_eq!(r.signals("oxcrawl/1").ai_train, Some(false));
        assert_eq!(
            r.signals("otherbot/1").saving,
            Some(crawl4rs_core::SavingMode::Reference)
        );
    }
    #[test]
    fn longest_prefix_survives_a_policy_round_trip() {
        let robots = parse_robots(
            "User-agent: *\nDisallow: /\nAllow: /public\nDisallow: /public/secret\nAllow: /public$\n",
        );
        assert!(!robots.allowed("bot", "/"));
        assert!(robots.allowed("bot", "/public"));
        assert!(!robots.allowed("bot", "/public/secret"));
        assert!(robots.allowed("bot", "/public/other"));
        let encoded = serde_json::to_string(&robots).unwrap();
        let restored: RobotsTxt = serde_json::from_str(&encoded).unwrap();
        assert!(restored.allowed("bot", "/public"));
        assert!(!restored.allowed("bot", "/public/secret"));
        assert!(!restored.allowed("bot", "/secret"));
    }
    #[test]
    fn indexed_allowed_matches_a_linear_scan() {
        fn linear(rules: &[&Rule], path: &str) -> bool {
            let mut winner: Option<(usize, bool)> = None;
            for rule in rules {
                if rule.path.is_empty() || !pattern_matches(&rule.path, path) {
                    continue;
                }
                let len = rule
                    .path
                    .bytes()
                    .filter(|byte| *byte != b'*' && *byte != b'$')
                    .count();
                if winner.is_none_or(|(n, allow)| len > n || (len == n && rule.allow && !allow)) {
                    winner = Some((len, rule.allow));
                }
            }
            winner.map(|(_, allow)| allow).unwrap_or(true)
        }
        let mut body = String::from("User-agent: *\n");
        for i in 0..200 {
            body.push_str(&format!(
                "Disallow: /dir{i}/private\nAllow: /dir{i}/private/public$\n"
            ));
            if i % 17 == 0 {
                body.push_str(&format!("Disallow: /dir{i}/*.pdf$\n"));
            }
        }
        let robots = parse_robots(&body);
        let rules: Vec<&Rule> = robots
            .groups
            .iter()
            .flat_map(|group| &group.rules)
            .collect();
        for i in 0..80 {
            for path in [
                format!("/dir{i}/private/page"),
                format!("/dir{i}/private/public"),
                format!("/dir{i}/private/public/more"),
                format!("/dir{i}/notes.pdf"),
                format!("/dir{i}/notes.pdf?x=1"),
                format!("/other{i}"),
            ] {
                let expected = linear(&rules, &normalize(&path));
                assert_eq!(robots.allowed("*", &path), expected, "{path}");
            }
        }
    }
    #[test]
    fn patterns_encoding_query_and_longest_allow() {
        let r = parse_robots(
            "User-agent: *\nDisallow: /*.pdf$\nDisallow: /search?q=secret\nDisallow: /a%62c\nDisallow: /中文\nDisallow: /private/*\nAllow: /private/public$\n",
        );
        for p in [
            "/book.pdf",
            "/search?q=secret",
            "/abc",
            "/%E4%B8%AD%E6%96%87",
            "/private/a",
        ] {
            assert!(!r.allowed("oxcrawl/1", p), "{p}");
        }
        for p in ["/book.pdf?download=1", "/search?q=open", "/private/public"] {
            assert!(r.allowed("oxcrawl/1", p), "{p}");
        }
        assert!(!r.allowed("oxcrawl/1", "/private/public/more"));
        assert!(!pattern_matches("/foo$", "/foobar"));
        // Malformed percent encodings must not panic at UTF-8 boundaries.
        let _ = normalize("/%中%");
    }
    #[test]
    fn same_length_allow_wins_and_identity_is_exact() {
        let r = parse_robots(
            "User-agent: *\nDisallow: /\nUser-agent: oxcrawl\nDisallow: /a\nAllow: /a\n",
        );
        assert!(r.allowed("OxCrawl/2", "/a"));
        assert!(!r.allowed("pretend-oxcrawl/2", "/a"));
    }
    struct Fake {
        calls: Arc<AtomicUsize>,
        status: u16,
        challenge: bool,
    }
    #[async_trait]
    impl Fetcher for Fake {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: self.status,
                headers: if self.challenge {
                    vec![("cf-mitigated".into(), "challenge".into())]
                } else {
                    vec![("etag".into(), "v1".into())]
                },
                body: b"User-agent: *\nDisallow: /private\n".to_vec(),
                ..Default::default()
            })
        }
    }
    fn cache(status: u16, challenge: bool) -> (Arc<RobotsCache>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(RobotsCache::new(
                Arc::new(Fake {
                    calls: calls.clone(),
                    status,
                    challenge,
                }),
                "oxcrawl/1",
            )),
            calls,
        )
    }

    #[tokio::test]
    async fn reading_robots_spacing_does_not_reserve_a_future_request() {
        let (cache, _) = cache(200, false);
        let key = "https://publisher.test";
        let robots = Arc::new(parse_robots("User-agent: *\nCrawl-delay: 30\n"));
        let observed = Instant::now();
        let entry = Entry {
            robots: Some(robots.clone()),
            last_known: Some(robots),
            observed: Some(observed),
            expires: observed + Duration::from_secs(60),
            etag: None,
            modified: None,
            error: None,
        };
        cache
            .cache
            .lock()
            .await
            .entries
            .insert(key.into(), Arc::new(Mutex::new(Some(entry))));
        for _ in 0..3 {
            let wait = cache.pace(key, "oxcrawl/1").await;
            assert!(wait > Duration::from_secs(29) && wait <= Duration::from_secs(30));
        }
        let cell = cache.cache.lock().await.entries[key].clone();
        assert_eq!(cell.lock().await.as_ref().unwrap().observed, Some(observed));
    }

    #[tokio::test]
    async fn public_robots_policy_and_spacing_use_the_public_cache_entry() {
        struct ScopedFetch(AtomicUsize);

        #[async_trait]
        impl Fetcher for ScopedFetch {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                let body = if request.public_only {
                    "User-agent: *\nDisallow: /private\nCrawl-delay: 30\n"
                } else {
                    "User-agent: *\nAllow: /\nCrawl-delay: 1\n"
                };
                Ok(FetchedPage {
                    status: 200,
                    body: body.as_bytes().to_vec(),
                    ..Default::default()
                })
            }
        }

        let fetcher = Arc::new(ScopedFetch(AtomicUsize::new(0)));
        let cache = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
        let (url, ua) = ("https://example.com/private", "oxcrawl/1");
        assert!(cache.allowed(url, ua).await.unwrap());
        assert!(!cache.allowed_public(url, ua, true).await.unwrap());
        assert!(cache.allowed(url, ua).await.unwrap());
        assert!(!cache.allowed_public(url, ua, true).await.unwrap());
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 2);
        assert_eq!(cache.min_interval(url, ua).await, Duration::from_secs(1));
        assert_eq!(
            cache.min_interval_public(url, ua, true).await,
            Duration::from_secs(30)
        );
        assert!(cache.pace_public(url, ua, true).await > Duration::from_secs(28));
        assert!(cache.access(url, ua, true, true).await.unwrap().is_none());
        let access = cache
            .access("https://example.com/allowed", ua, true, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(access.min_interval, Duration::from_secs(30));
        assert!(access.ready_at.unwrap() > Instant::now() + Duration::from_secs(28));
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn approved_robots_probe_does_not_follow_an_unapproved_origin() {
        struct Redirect(AtomicUsize);
        #[async_trait]
        impl Fetcher for Redirect {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                assert!(req.public_only);
                assert_eq!(req.url, "https://publisher.test/robots.txt");
                assert_eq!(req.origin_spacing, Duration::from_millis(1500));
                assert_eq!(req.approval_expires_at, Some(4_000_000_000));
                Ok(FetchedPage {
                    status: 302,
                    headers: vec![("location".into(), "https://outside.test/robots.txt".into())],
                    ..Default::default()
                })
            }
        }
        let url = "https://publisher.test/feed";
        let approved = crawl4rs_core::ApprovedSources::from_json(r#"{
            "https://publisher.test/feed":{"review":"origin-review","expires_at":4000000000,"min_interval_ms":1500,"fields":{"count":"number"}}
        }"#).unwrap();
        let fetcher = Arc::new(Redirect(AtomicUsize::new(0)));
        let cache = RobotsCache::new(fetcher.clone(), "oxcrawl/1")
            .with_approved_sources(Some(Arc::new(approved)));
        assert!(cache.allowed(url, "oxcrawl/1").await.is_err());
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn large_complete_policy_applies_final_rule_but_partial_policy_never_allows() {
        struct LargePolicy(usize, bool);
        #[async_trait]
        impl Fetcher for LargePolicy {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let mut body = vec![b'#'; self.0];
                body.extend_from_slice(b"\nUser-agent: *\nDisallow: /private\n");
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 200,
                    body,
                    truncated: self.1,
                    ..Default::default()
                })
            }
        }
        let url = "https://example.com/private";
        for (size, truncated) in [(816_285, false), (816_285, true), (MAX_POLICY_BYTES, false)] {
            let cache = RobotsCache::new(Arc::new(LargePolicy(size, truncated)), "oxcrawl/1");
            let verdict = cache.allowed(url, "oxcrawl/1").await;
            if truncated || size >= MAX_POLICY_BYTES {
                assert!(verdict.is_err());
            } else {
                assert!(!verdict.unwrap());
                assert!(
                    cache
                        .allowed("https://example.com/public", "oxcrawl/1")
                        .await
                        .unwrap()
                );
            }
        }
    }
    #[tokio::test]
    async fn origins_include_ports_and_errors_are_cached() {
        let (r, calls) = cache(200, false);
        assert!(
            !r.allowed("http://localhost:1000/private", "oxcrawl/1")
                .await
                .unwrap()
        );
        assert!(
            r.allowed("http://localhost:1000/public", "oxcrawl/1")
                .await
                .unwrap()
        );
        r.allowed("http://localhost:1001/public", "oxcrawl/1")
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let (r, calls) = cache(503, false);
        for _ in 0..3 {
            assert!(
                r.allowed("http://localhost:1000/", "oxcrawl/1")
                    .await
                    .unwrap()
            );
            assert!(
                !r.allowed("http://localhost:1000/private", "oxcrawl/1")
                    .await
                    .unwrap()
            );
        }
        // The negative cache absorbs later calls after the one retry.
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn transient_failure_recovers_once_and_concurrent_callers_keep_the_rules() {
        struct ResetOnce(AtomicUsize);
        #[async_trait]
        impl Fetcher for ResetOnce {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                assert_eq!(req.user_agent, "oxcrawl/1");
                assert!(req.timeout <= Duration::from_secs(10));
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(CrawlError::Io(std::io::ErrorKind::UnexpectedEof.into()));
                }
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 200,
                    body: b"User-agent: *\nDisallow: /private\n".to_vec(),
                    ..Default::default()
                })
            }
        }
        let fetcher = Arc::new(ResetOnce(AtomicUsize::new(0)));
        let r = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
        let (allowed, denied) = tokio::join!(
            r.allowed("https://example.com/public", "oxcrawl/1"),
            r.allowed("https://example.com/private", "oxcrawl/1")
        );
        assert!(allowed.unwrap());
        assert!(!denied.unwrap());
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn signer_outage_does_not_cache_a_robots_verdict() {
        struct FetchAfterSignerRecovery(AtomicUsize);
        #[async_trait]
        impl Fetcher for FetchAfterSignerRecovery {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(CrawlError::SignerUnavailable);
                }
                Ok(FetchedPage {
                    status: 200,
                    body: b"User-agent: *\nDisallow: /private\n".to_vec(),
                    ..Default::default()
                })
            }
        }

        let fetcher = Arc::new(FetchAfterSignerRecovery(AtomicUsize::new(0)));
        let robots = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
        let url = "https://example.com/private";
        assert!(matches!(
            robots.allowed(url, "oxcrawl/1").await,
            Err(CrawlError::SignerUnavailable)
        ));
        assert!(!robots.allowed(url, "oxcrawl/1").await.unwrap());
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn only_transient_errors_retry_and_get_short_negative_cache() {
        struct Errors {
            calls: AtomicUsize,
            transient: bool,
        }
        #[async_trait]
        impl Fetcher for Errors {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(CrawlError::Io(std::io::Error::from(if self.transient {
                    std::io::ErrorKind::ConnectionReset
                } else {
                    std::io::ErrorKind::InvalidData
                })))
            }
        }
        for transient in [true, false] {
            let fetcher = Arc::new(Errors {
                calls: AtomicUsize::new(0),
                transient,
            });
            let r = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
            for _ in 0..2 {
                assert!(
                    r.allowed("https://example.com/", "oxcrawl/1")
                        .await
                        .unwrap()
                );
            }
            assert_eq!(
                fetcher.calls.load(Ordering::SeqCst),
                if transient { 2 } else { 1 }
            );
            let cell = r
                .cache
                .lock()
                .await
                .entries
                .get("https://example.com")
                .unwrap()
                .clone();
            let negative = cell.lock().await;
            let ttl = negative
                .as_ref()
                .unwrap()
                .expires
                .saturating_duration_since(Instant::now());
            if transient {
                assert!(ttl <= Duration::from_secs(5));
            } else {
                assert!(ttl > Duration::from_secs(30));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn temporary_robots_response_retries_within_the_existing_budget() {
        struct GatewayErrorOnce {
            status: u16,
            retry_after: bool,
            calls: AtomicUsize,
        }
        #[async_trait]
        impl Fetcher for GatewayErrorOnce {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: if first { self.status } else { 200 },
                    headers: if first && self.retry_after {
                        vec![("retry-after".into(), "30".into())]
                    } else if first && self.status == 429 {
                        vec![("content-type".into(), "text/html".into())]
                    } else {
                        vec![]
                    },
                    body: if first && self.status == 429 {
                        b"<html><title>Too Many Requests</title></html>".to_vec()
                    } else if first {
                        Vec::new()
                    } else {
                        b"User-agent: *\nDisallow: /private\n".to_vec()
                    },
                    ..Default::default()
                })
            }
        }
        for (status, retry_after) in [
            (408, false),
            (429, false),
            (429, true),
            (500, false),
            (502, false),
            (503, false),
            (504, false),
            (503, true),
        ] {
            let fetcher = Arc::new(GatewayErrorOnce {
                status,
                retry_after,
                calls: AtomicUsize::new(0),
            });
            let robots = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
            let public = robots.allowed("https://example.com/", "oxcrawl/1").await;
            if retry_after {
                assert!(public.is_err());
                assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);
            } else {
                assert!(public.unwrap());
                assert!(
                    !robots
                        .allowed("https://example.com/private", "oxcrawl/1")
                        .await
                        .unwrap()
                );
                assert_eq!(fetcher.calls.load(Ordering::SeqCst), 2);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_first_robots_fetch_leaves_time_for_a_restrictive_reply() {
        struct StallsOnce(AtomicUsize);
        #[async_trait]
        impl Fetcher for StallsOnce {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending().await
                } else {
                    assert!(req.timeout <= Duration::from_secs(3));
                    Ok(FetchedPage {
                        final_url: req.url,
                        status: 200,
                        headers: vec![("content-type".into(), "text/plain".into())],
                        body: b"User-agent: *\nDisallow: /private\n".to_vec(),
                        ..Default::default()
                    })
                }
            }
        }
        let fetch = Arc::new(StallsOnce(AtomicUsize::new(0)));
        let robots = RobotsCache::new(fetch.clone(), "oxcrawl/1");
        assert!(
            !robots
                .allowed("https://example.com/private", "oxcrawl/1")
                .await
                .unwrap()
        );
        assert_eq!(fetch.0.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn robots_retry_consumes_one_total_deadline() {
        struct SlowReset(AtomicUsize);
        #[async_trait]
        impl Fetcher for SlowReset {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                // Use orchestration timers so the fetch shares the wall-clock budget.
                crawl4rs_async::sleep(Duration::from_secs(6)).await;
                Err(CrawlError::Io(std::io::ErrorKind::ConnectionReset.into()))
            }
        }
        let fetcher = Arc::new(SlowReset(AtomicUsize::new(0)));
        let r = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
        let started = crawl4rs_async::Instant::now();
        assert!(
            r.allowed("https://example.com/", "oxcrawl/1")
                .await
                .unwrap()
        );
        let cell = r.cache.lock().await.entries["https://example.com"].clone();
        let error = cell.lock().await.as_ref().unwrap().error.clone().unwrap();
        assert!(error.contains("10s total budget"), "{error}");
        assert!(error.contains("stage=fetch"), "{error}");
        assert!(
            error.to_string().contains("retry triggered by: io:"),
            "{error}"
        );
        assert!(started.elapsed() >= Duration::from_secs(10));
        assert!(started.elapsed() < Duration::from_secs(12));
        assert!(
            r.allowed("https://example.com/", "oxcrawl/1")
                .await
                .unwrap()
        );
        assert_eq!(fetcher.0.load(Ordering::SeqCst), 2);
    }
    #[tokio::test(start_paused = true)]
    async fn robots_lookup_reports_the_deadline_while_waiting_for_the_origin_slot() {
        let (cache, fetches) = cache(404, false);
        let url = "https://example.com/";
        let slot = cache.coordinator.robots_slot(url).await.unwrap();
        assert!(matches!(
            cache.allowed(url, "oxcrawl/1").await,
            Err(CrawlError::OriginWaitDeadline(_))
        ));
        assert_eq!(fetches.load(Ordering::SeqCst), 0);
        drop(slot);
        assert!(cache.allowed(url, "oxcrawl/1").await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn origin_wait_deadline_does_not_cache_missing_policy() {
        struct Budget(AtomicUsize);

        #[async_trait]
        impl Fetcher for Budget {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(CrawlError::OriginWaitDeadline(
                        "regional origin wait exceeds page deadline",
                    ));
                }
                Ok(FetchedPage {
                    status: 200,
                    body: b"User-agent: *\nDisallow: /private\n".to_vec(),
                    ..Default::default()
                })
            }
        }

        let cache = RobotsCache::new(Arc::new(Budget(AtomicUsize::new(0))), "oxcrawl/1");
        let url = "https://example.com/private";
        assert!(matches!(
            cache.allowed(url, "oxcrawl/1").await,
            Err(CrawlError::OriginWaitDeadline(_))
        ));
        assert!(!cache.allowed(url, "oxcrawl/1").await.unwrap());
    }

    #[tokio::test]
    async fn challenged_missing_files_never_allow_content() {
        for status in [200, 401, 403, 404, 410] {
            let (r, _) = cache(status, true);
            assert!(
                r.allowed("https://example.com/", "oxcrawl/1")
                    .await
                    .is_err()
            );
        }
        let (r, _) = cache(404, false);
        assert!(
            r.allowed("https://example.com/", "oxcrawl/1")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn inaccessible_policy_file_uses_known_rules_or_allows_collection() {
        struct Unavailable(u16, bool);
        #[async_trait]
        impl Fetcher for Unavailable {
            async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.0 == 0 {
                    return Err(CrawlError::OriginBudgetUnavailable);
                }
                Ok(FetchedPage {
                    status: self.0,
                    body: if self.1 {
                        b"User-agent: *\nRequest-rate: 1/10\nDisallow: /private\n".to_vec()
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                })
            }
        }
        let public = "https://example.com/public";
        let private = "https://example.com/private";
        for status in [0, 103, 304, 401, 403, 404, 520] {
            let robots = RobotsCache::new(Arc::new(Unavailable(status, false)), "oxcrawl/1");
            assert!(
                robots.allowed(private, "oxcrawl/1").await.unwrap(),
                "{status}"
            );

            let cell = robots.cache.lock().await.entries["https://example.com"].clone();
            {
                let mut entry = cell.lock().await;
                let cached = entry.as_mut().unwrap();
                cached.last_known = Some(Arc::new(parse_robots(
                    "User-agent: *\nDisallow: /private\n",
                )));
                cached.expires = Instant::now();
            }
            assert!(
                !robots.allowed(private, "oxcrawl/1").await.unwrap(),
                "{status}"
            );
            assert!(
                robots.allowed(public, "oxcrawl/1").await.unwrap(),
                "{status}"
            );
        }
        for status in [401, 403] {
            let robots = RobotsCache::new(Arc::new(Unavailable(status, true)), "oxcrawl/1");
            assert!(
                !robots.allowed(private, "oxcrawl/1").await.unwrap(),
                "{status}"
            );
            assert!(
                robots.allowed(public, "oxcrawl/1").await.unwrap(),
                "{status}"
            );
        }
        for status in [407, 429, 451] {
            let robots = RobotsCache::new(Arc::new(Unavailable(status, false)), "oxcrawl/1");
            assert!(
                robots.allowed(public, "oxcrawl/1").await.is_err(),
                "{status}"
            );
        }
    }

    #[tokio::test]
    async fn client_error_applies_available_rules_and_defaults_to_allow() {
        struct Response {
            body: &'static str,
            mime: &'static str,
            truncated: bool,
            calls: AtomicUsize,
        }
        #[async_trait]
        impl Fetcher for Response {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                assert!(req.url.ends_with("/robots.txt"));
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 418,
                    headers: vec![("content-type".into(), self.mime.into())],
                    body: self.body.as_bytes().to_vec(),
                    truncated: self.truncated,
                    ..Default::default()
                })
            }
        }
        for (body, mime, truncated, denied) in [
            (
                "License: https://example.com/license.xml\nUser-agent: *\nContent-signal: search=no, ai-train=no\nDisallow: /\n",
                "text/plain",
                false,
                true,
            ),
            (
                "User-agent: *\nDisallow: /\nAllow: /public\n",
                "text/plain",
                false,
                false,
            ),
            (
                "User-agent: otherbot\nDisallow: /\n",
                "text/plain",
                false,
                false,
            ),
            ("User-agent: *\nAllow: /\n", "text/plain", false, false),
            ("User-agent: *\nDisallow: /\n", "text/html", false, true),
            ("User-agent: *\nDisallow: /\n", "text/plain", true, false),
            (
                "<html><pre>\nUser-agent: *\nDisallow: /\n</pre></html>",
                "text/plain",
                false,
                true,
            ),
            ("I'm a teapot", "text/plain", false, false),
        ] {
            let fetcher = Arc::new(Response {
                body,
                mime,
                truncated,
                calls: AtomicUsize::new(0),
            });
            let r = RobotsCache::new(fetcher.clone(), "oxcrawl/1");
            for _ in 0..2 {
                let result = r.allowed("https://example.com/public", "oxcrawl/1").await;
                if truncated {
                    let error = result.unwrap_err().to_string();
                    for detail in [
                        "HTTP 418",
                        "incomplete policy response",
                        "attempts=1",
                        "truncated=true",
                    ] {
                        assert!(error.contains(detail), "{error}");
                    }
                } else {
                    assert_eq!(result.unwrap(), !denied, "{body}");
                }
            }
            assert_eq!(fetcher.calls.load(Ordering::SeqCst), 1);
        }
    }
    #[tokio::test]
    #[ignore = "requires isolated OXCRAWL_TEST_ROBOTS_REDIS_URL"]
    async fn public_verified_policy_is_shared_with_original_expiry() {
        let url = std::env::var("OXCRAWL_TEST_ROBOTS_REDIS_URL").unwrap();
        let namespace = format!(
            "test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let replica = |ua: &str, endpoint: &str, unsigned| {
            let mut cache = RobotsCache::new(
                Arc::new(Fake {
                    calls: calls.clone(),
                    status: 200,
                    challenge: false,
                }),
                ua,
            )
            .with_shared_public_cache(endpoint, &namespace, unsigned)
            .unwrap();
            // Check policy sharing independently of the CI or LAN scheduling latency.
            cache.shared.as_mut().unwrap().allow_fixture_latency();
            cache
        };
        let writer = replica("oxcrawl/1", &url, false);
        let reader = replica("oxcrawl/1", &url, false);
        let origin = "https://example.com";
        let path = "https://example.com/private";
        assert!(
            !writer
                .allowed_public(path, "oxcrawl/1", true)
                .await
                .unwrap()
        );
        assert!(
            !reader
                .allowed_public(path, "oxcrawl/1", true)
                .await
                .unwrap()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let first = writer.public_cache.lock().await.entries[origin].clone();
        let second = reader.public_cache.lock().await.entries[origin].clone();
        let first = first.lock().await;
        let second = second.lock().await;
        assert!(second.as_ref().unwrap().expires <= first.as_ref().unwrap().expires);
        assert_eq!(second.as_ref().unwrap().etag.as_deref(), Some("v1"));

        assert!(!reader.allowed(path, "oxcrawl/1").await.unwrap());
        assert!(
            !replica("oxcrawl/2", &url, false)
                .allowed_public(path, "oxcrawl/2", true)
                .await
                .unwrap()
        );
        assert!(
            !replica("oxcrawl/1", &url, true)
                .allowed_public(path, "oxcrawl/1", true)
                .await
                .unwrap()
        );
        assert!(
            !replica("oxcrawl/1", "redis://127.0.0.1:0", false)
                .allowed_public(path, "oxcrawl/1", true)
                .await
                .unwrap()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 5);

        let sources = Arc::new(crawl4rs_core::ApprovedSources::from_json(r#"{
            "https://example.com/feed":{"review":"review-1","expires_at":4000000000,"min_interval_ms":1500,"fields":{"count":"number"}}
        }"#).unwrap());
        let approved_writer =
            replica("oxcrawl/1", &url, false).with_approved_sources(Some(sources.clone()));
        let approved_reader =
            replica("oxcrawl/1", &url, false).with_approved_sources(Some(sources));
        assert!(!approved_writer.allowed(path, "oxcrawl/1").await.unwrap());
        assert!(!approved_reader.allowed(path, "oxcrawl/1").await.unwrap());
        let unapproved = replica("oxcrawl/1", &url, false).with_approved_sources(Some(Arc::new(
            crawl4rs_core::ApprovedSources::from_json("{}").unwrap(),
        )));
        assert!(matches!(
            unapproved.allowed(path, "oxcrawl/1").await,
            Err(CrawlError::PolicyDenied(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn concurrent_loads_share_one_fetch_and_expired_entries_refresh() {
        let (r, calls) = cache(200, false);
        let (a, b) = tokio::join!(
            r.allowed("https://example.com/a", "oxcrawl/1"),
            r.allowed("https://example.com/b", "oxcrawl/1")
        );
        assert!(a.unwrap() && b.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let cell = r
            .cache
            .lock()
            .await
            .entries
            .get("https://example.com")
            .unwrap()
            .clone();
        cell.lock().await.as_mut().unwrap().expires = Instant::now();
        r.allowed("https://example.com/a", "oxcrawl/1")
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
    #[tokio::test]
    async fn cancelled_loading_does_not_strand_waiters() {
        struct Hanging {
            calls: AtomicUsize,
        }
        #[async_trait]
        impl Fetcher for Hanging {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 404,
                    ..Default::default()
                })
            }
        }
        let fetcher = Arc::new(Hanging {
            calls: AtomicUsize::new(0),
        });
        let r = Arc::new(RobotsCache::new(fetcher.clone(), "oxcrawl/1"));
        let other = r.clone();
        let task =
            tokio::spawn(async move { other.allowed("https://example.com/", "oxcrawl/1").await });
        while fetcher.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        assert!(
            tokio::time::timeout(
                Duration::from_secs(3), // the cancelled attempt reserved a one-second origin interval
                r.allowed("https://example.com/", "oxcrawl/1")
            )
            .await
            .unwrap()
            .unwrap()
        );
    }
    #[test]
    fn authorization_prefixes_are_rejected() {
        let (r, _) = cache(200, false);
        assert!(
            RobotsCache::with_authorized_prefixes(
                r.fetcher.clone(),
                "oxcrawl",
                ["https://example.com/".into()]
            )
            .is_err()
        );
    }
    #[tokio::test]
    async fn conditional_refresh_preserves_rules_on_304() {
        struct Conditional(AtomicUsize);
        #[async_trait]
        impl Fetcher for Conditional {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                if n > 0 {
                    assert!(
                        req.headers
                            .iter()
                            .any(|(k, v)| k.eq_ignore_ascii_case("if-none-match") && v == "v1")
                    );
                }
                if n == 1 {
                    return Err(CrawlError::Io(std::io::ErrorKind::InvalidData.into()));
                }
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: if n == 0 { 200 } else { 304 },
                    headers: vec![("etag".into(), "v1".into())],
                    body: if n == 0 {
                        b"User-agent: *\nDisallow: /private\n".to_vec()
                    } else {
                        vec![]
                    },
                    ..Default::default()
                })
            }
        }
        let r = RobotsCache::new(Arc::new(Conditional(AtomicUsize::new(0))), "oxcrawl/1");
        assert!(
            !r.allowed("https://example.com/private", "oxcrawl/1")
                .await
                .unwrap()
        );
        let cell = r
            .cache
            .lock()
            .await
            .entries
            .get("https://example.com")
            .unwrap()
            .clone();
        for _ in 0..2 {
            cell.lock().await.as_mut().unwrap().expires = Instant::now();
            assert!(
                !r.allowed("https://example.com/private", "oxcrawl/1")
                    .await
                    .unwrap()
            );
        }
        assert!(cell.lock().await.as_ref().unwrap().error.is_none());
    }
}
