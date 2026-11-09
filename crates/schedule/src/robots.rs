use async_trait::async_trait;
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, RobotsPolicy, access_restriction_reason};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use url::Url;

#[derive(Debug, Clone)]
struct Rule {
    allow: bool,
    path: String,
}

#[derive(Debug, Clone, Default)]
pub struct RobotsTxt {
    groups: Vec<(String, Vec<Rule>)>,
    delays: Vec<(String, f64)>,
}

pub fn parse_robots(body: &str) -> RobotsTxt {
    let mut groups = Vec::new();
    let mut delays = Vec::new();
    let mut agents: Vec<String> = Vec::new();
    let mut rules = Vec::new();
    let flush =
        |agents: &mut Vec<String>, rules: &mut Vec<Rule>, groups: &mut Vec<(String, Vec<Rule>)>| {
            if agents.is_empty() {
                return;
            }
            for agent in agents.drain(..) {
                groups.push((agent, rules.clone()));
            }
            rules.clear();
        };
    for line in body.lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("user-agent") {
            if !rules.is_empty() {
                flush(&mut agents, &mut rules, &mut groups);
            }
            agents.push(value.to_ascii_lowercase());
        } else if key.eq_ignore_ascii_case("allow") {
            rules.push(Rule {
                allow: true,
                path: value.to_string(),
            });
        } else if key.eq_ignore_ascii_case("disallow") {
            rules.push(Rule {
                allow: false,
                path: value.to_string(),
            });
        } else if key.eq_ignore_ascii_case("crawl-delay") {
            if let Ok(secs) = value.parse::<f64>() {
                if !secs.is_finite() || secs <= 0.0 {
                    continue;
                }
                for agent in agents
                    .iter()
                    .cloned()
                    .chain(agents.is_empty().then(|| "*".into()))
                {
                    delays.push((agent, secs));
                }
            }
        } else if key.eq_ignore_ascii_case("request-rate") {
            if let Some(secs) = request_rate_delay(value) {
                for agent in agents
                    .iter()
                    .cloned()
                    .chain(agents.is_empty().then(|| "*".into()))
                {
                    delays.push((agent, secs));
                }
            }
        }
    }
    flush(&mut agents, &mut rules, &mut groups);
    RobotsTxt { groups, delays }
}

impl RobotsTxt {
    pub fn allowed(&self, user_agent: &str, path: &str) -> bool {
        let group = self
            .specific_group(user_agent)
            .or_else(|| self.groups.iter().find(|(agent, _)| agent == "*"));
        let Some((_, rules)) = group else {
            return true;
        };
        let mut winner: Option<&Rule> = None;
        for rule in rules {
            if rule.path.is_empty() {
                continue;
            }
            if path.starts_with(&rule.path) {
                let replace = match winner {
                    None => true,
                    Some(prev) => {
                        rule.path.len() > prev.path.len()
                            || (rule.path.len() == prev.path.len() && rule.allow && !prev.allow)
                    }
                };
                if replace {
                    winner = Some(rule);
                }
            }
        }
        winner.map(|rule| rule.allow).unwrap_or(true)
    }

    pub fn delay_secs(&self, user_agent: &str) -> f64 {
        if let Some((agent, _)) = self.specific_group(user_agent) {
            if let Some(secs) = self
                .delays
                .iter()
                .filter(|(name, _)| name == agent)
                .map(|(_, secs)| *secs)
                .max_by(f64::total_cmp)
            {
                return secs;
            }
        }
        self.delays
            .iter()
            .filter(|(agent, _)| agent == "*")
            .map(|(_, secs)| *secs)
            .max_by(f64::total_cmp)
            .unwrap_or(0.0)
    }

    /// Longest matching product token. A Chrome UA lists Safari only as a
    /// compatibility token, so that group does not win over Chrome.
    fn specific_group(&self, user_agent: &str) -> Option<&(String, Vec<Rule>)> {
        let ua = user_agent.to_ascii_lowercase();
        let chrome = ua.contains("chrome/");
        let mut best: Option<usize> = None;
        for (idx, (agent, _)) in self.groups.iter().enumerate() {
            if agent.is_empty() || agent == "*" || !ua.contains(agent.as_str()) {
                continue;
            }
            if chrome
                && (agent == "safari"
                    || agent.starts_with("safari/")
                    || agent.starts_with("safari "))
            {
                continue;
            }
            let replace = best
                .map(|prev| agent.len() > self.groups[prev].0.len())
                .unwrap_or(true);
            if replace {
                best = Some(idx);
            }
        }
        best.map(|idx| &self.groups[idx])
    }
}

fn request_rate_delay(value: &str) -> Option<f64> {
    let (requests, seconds) = value.split_once('/')?;
    let requests = requests.trim().parse::<f64>().ok()?;
    let seconds = seconds.trim().parse::<f64>().ok()?;
    (requests.is_finite() && seconds.is_finite() && requests > 0.0 && seconds > 0.0)
        .then_some(seconds / requests)
}

enum Slot {
    Pending(Arc<Notify>),
    Ready(RobotsTxt),
}

pub struct RobotsCache {
    fetcher: Arc<dyn Fetcher>,
    ua: String,
    cache: Mutex<HashMap<String, Slot>>,
    last: Mutex<HashMap<String, std::time::Instant>>,
    authorized_prefixes: Vec<Url>,
}

impl RobotsCache {
    pub fn new(fetcher: Arc<dyn Fetcher>, ua: impl Into<String>) -> Self {
        Self {
            fetcher,
            ua: ua.into(),
            cache: Mutex::new(HashMap::new()),
            last: Mutex::new(HashMap::new()),
            authorized_prefixes: Vec::new(),
        }
    }

    /// Adds trusted, operator-configured URL prefixes with explicit publisher
    /// permission. Prefixes affect robots denial only, never challenge handling.
    pub fn with_authorized_prefixes(
        fetcher: Arc<dyn Fetcher>,
        ua: impl Into<String>,
        prefixes: impl IntoIterator<Item = String>,
    ) -> Result<Self, String> {
        let authorized_prefixes = prefixes
            .into_iter()
            .map(|prefix| {
                let parsed = Url::parse(&prefix)
                    .map_err(|error| format!("invalid authorized URL prefix {prefix:?}: {error}"))?;
                if !matches!(parsed.scheme(), "http" | "https")
                    || parsed.host_str().is_none()
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                    || parsed.query().is_some()
                    || parsed.fragment().is_some()
                {
                    return Err(format!(
                        "invalid authorized URL prefix {prefix:?}: expected an HTTP(S) URL prefix without credentials, query, or fragment"
                    ));
                }
                Ok(parsed)
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(Self {
            fetcher,
            ua: ua.into(),
            cache: Mutex::new(HashMap::new()),
            last: Mutex::new(HashMap::new()),
            authorized_prefixes,
        })
    }

    fn publisher_authorized_url(&self, url: &str) -> bool {
        let Ok(url) = Url::parse(url) else {
            return false;
        };
        self.authorized_prefixes.iter().any(|prefix| {
            if prefix.scheme() != url.scheme()
                || prefix.host_str() != url.host_str()
                || prefix.port_or_known_default() != url.port_or_known_default()
            {
                return false;
            }
            let path = prefix.path();
            if path.ends_with('/') {
                url.path().starts_with(path)
            } else {
                url.path() == path
                    || url
                        .path()
                        .strip_prefix(path)
                        .is_some_and(|rest| rest.starts_with('/'))
            }
        })
    }

    /// The map lock only covers the lookup. The robots.txt fetch runs outside
    /// it, and other origins share one in-flight fetch per origin.
    async fn load(&self, origin: &str) -> Result<RobotsTxt, CrawlError> {
        loop {
            let pending = {
                let cache = self.cache.lock().await;
                match cache.get(origin) {
                    Some(Slot::Ready(robots)) => return Ok(robots.clone()),
                    Some(Slot::Pending(notify)) => Some(Arc::clone(notify)),
                    None => None,
                }
            };
            if let Some(notify) = pending {
                let waiter = notify.notified();
                let ready = {
                    let cache = self.cache.lock().await;
                    match cache.get(origin) {
                        Some(Slot::Ready(robots)) => Some(robots.clone()),
                        _ => None,
                    }
                };
                if let Some(robots) = ready {
                    return Ok(robots);
                }
                waiter.await;
                continue;
            }
            let notify = Arc::new(Notify::new());
            {
                let mut cache = self.cache.lock().await;
                if cache.contains_key(origin) {
                    continue;
                }
                cache.insert(origin.to_string(), Slot::Pending(Arc::clone(&notify)));
            }
            let fetched = self
                .fetcher
                .fetch(FetchRequest {
                    url: format!("{origin}/robots.txt"),
                    timeout: Duration::from_secs(10),
                    user_agent: self.ua.clone(),
                    ..FetchRequest::default()
                })
                .await;
            let mut cache = self.cache.lock().await;
            match fetched {
                Ok(page) => {
                    // A missing robots file is conventionally equivalent to
                    // an empty one. Other denial, challenge, rate-limit, and
                    // server-error responses remain fail-closed.
                    if matches!(page.status, 404 | 410) {
                        let robots = RobotsTxt::default();
                        cache.insert(origin.to_string(), Slot::Ready(robots.clone()));
                        notify.notify_waiters();
                        return Ok(robots);
                    }
                    if !(200..300).contains(&page.status) {
                        cache.remove(origin);
                        notify.notify_waiters();
                        return Err(CrawlError::RobotsUnavailable(format!(
                            "{} returned HTTP {}",
                            page.final_url, page.status
                        )));
                    }
                    if let Some(reason) =
                        access_restriction_reason(page.status, &page.headers, &page.body)
                    {
                        cache.remove(origin);
                        notify.notify_waiters();
                        return Err(CrawlError::RobotsUnavailable(format!(
                            "{}: {reason}",
                            page.final_url
                        )));
                    }
                    let robots = parse_robots(&String::from_utf8_lossy(&page.body));
                    cache.insert(origin.to_string(), Slot::Ready(robots.clone()));
                    notify.notify_waiters();
                    return Ok(robots);
                }
                Err(err) => {
                    cache.remove(origin);
                    notify.notify_waiters();
                    return Err(CrawlError::RobotsUnavailable(err.to_string()));
                }
            }
        }
    }
}

#[async_trait]
impl RobotsPolicy for RobotsCache {
    async fn allowed(&self, url: &str, user_agent: &str) -> Result<bool, CrawlError> {
        let parsed = Url::parse(url).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?;
        let origin = format!("{}://{}", parsed.scheme(), parsed.host_str().unwrap_or(""));
        let robots = self.load(&origin).await?;
        Ok(robots.allowed(user_agent, parsed.path()))
    }

    fn publisher_authorized(&self, url: &str) -> bool {
        self.publisher_authorized_url(url)
    }

    async fn pace(&self, url: &str, user_agent: &str) -> Duration {
        let Ok(parsed) = Url::parse(url) else {
            return Duration::ZERO;
        };
        let origin = format!("{}://{}", parsed.scheme(), parsed.host_str().unwrap_or(""));
        let delay = {
            let cache = self.cache.lock().await;
            match cache.get(&origin) {
                Some(Slot::Ready(robots)) => robots.delay_secs(user_agent),
                _ => 0.0,
            }
        };
        if delay <= 0.0 {
            return Duration::ZERO;
        }
        let wait = {
            let mut last = self.last.lock().await;
            let now = std::time::Instant::now();
            let scheduled = last
                .get(&origin)
                .copied()
                .map(|previous| previous + Duration::from_secs_f64(delay))
                .filter(|scheduled| *scheduled > now)
                .unwrap_or(now);
            last.insert(origin, scheduled);
            scheduled.saturating_duration_since(now).as_secs_f64()
        };
        if wait > 0.0 {
            Duration::from_secs_f64(wait)
        } else {
            Duration::ZERO
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::FetchedPage;

    struct RobotsFetcher;

    #[async_trait]
    impl Fetcher for RobotsFetcher {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                body: b"User-agent: *\nDisallow: /\n".to_vec(),
                ..FetchedPage::default()
            })
        }
    }

    #[test]
    fn longest_rule_wins() {
        let txt = parse_robots("User-agent: *\nDisallow: /private\nAllow: /private/public\n");
        assert!(!txt.allowed("Crawl4rs", "/private/a"));
        assert!(txt.allowed("Crawl4rs", "/private/public/x"));
        assert!(txt.allowed("Crawl4rs", "/open"));
    }

    #[test]
    fn chrome_is_not_treated_as_safari() {
        let txt = parse_robots(
            "User-agent: Safari\nDisallow: /\n\nUser-agent: Chrome\nAllow: /\nDisallow: /private\n\nUser-agent: *\nDisallow: /secret\n",
        );
        let chrome = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36";
        assert!(txt.allowed(chrome, "/"));
        assert!(txt.allowed(chrome, "/secret"));
        assert!(!txt.allowed(chrome, "/private"));
        let safari = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15";
        assert!(!txt.allowed(safari, "/"));
    }

    #[test]
    fn longest_user_agent_token_wins() {
        let txt = parse_robots("User-agent: bot\nDisallow: /\n\nUser-agent: googlebot\nAllow: /\n");
        assert!(txt.allowed("Mozilla/5.0 (compatible; Googlebot/2.1)", "/"));
        assert!(!txt.allowed("somebot/1.0", "/"));
    }

    #[test]
    fn crawl_directives_apply_to_every_agent_and_take_the_slower_rate() {
        let txt = parse_robots(
            "User-agent: firstbot\nUser-agent: secondbot\nCrawl-delay: 2\nRequest-rate: 3/12\n",
        );
        assert_eq!(txt.delay_secs("firstbot/1.0"), 4.0);
        assert_eq!(txt.delay_secs("secondbot/1.0"), 4.0);
    }

    #[test]
    fn operator_authorization_prefix_is_origin_and_path_scoped() {
        let robots = RobotsCache::with_authorized_prefixes(
            Arc::new(RobotsFetcher),
            "Crawl4rs",
            ["https://9to5linux.com/".to_string()],
        )
        .unwrap();

        assert!(robots.publisher_authorized_url("https://9to5linux.com/feed"));
        assert!(robots.publisher_authorized_url("https://9to5linux.com/article/"));
        assert!(!robots.publisher_authorized_url("http://9to5linux.com/feed"));
        assert!(!robots.publisher_authorized_url("https://other.example/feed"));
    }

    #[test]
    fn operator_authorization_rejects_malformed_or_credentialed_prefixes() {
        assert!(
            RobotsCache::with_authorized_prefixes(
                Arc::new(RobotsFetcher),
                "Crawl4rs",
                ["javascript:alert(1)".to_string()],
            )
            .is_err()
        );
        assert!(
            RobotsCache::with_authorized_prefixes(
                Arc::new(RobotsFetcher),
                "Crawl4rs",
                ["https://user:pass@example.com/".to_string()],
            )
            .is_err()
        );
    }

    struct ChallengeRobotsFetcher;

    #[async_trait]
    impl Fetcher for ChallengeRobotsFetcher {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 403,
                headers: vec![("cf-mitigated".into(), "challenge".into())],
                body: b"<title>Just a moment...</title>".to_vec(),
                ..FetchedPage::default()
            })
        }
    }

    #[tokio::test]
    async fn cloudflare_challenge_for_robots_fails_closed() {
        let robots = RobotsCache::new(Arc::new(ChallengeRobotsFetcher), "Crawl4rs");
        let error = robots
            .allowed("https://9to5linux.com/feed/atom", "Crawl4rs")
            .await
            .unwrap_err();
        assert!(matches!(error, CrawlError::RobotsUnavailable(_)));
        assert!(error.to_string().contains("HTTP 403"));
    }

    struct MissingRobotsFetcher;

    #[async_trait]
    impl Fetcher for MissingRobotsFetcher {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 404,
                ..FetchedPage::default()
            })
        }
    }

    #[tokio::test]
    async fn missing_robots_is_an_empty_policy() {
        let robots = RobotsCache::new(Arc::new(MissingRobotsFetcher), "oxcrawl");
        assert!(
            robots
                .allowed("https://example.com/a", "oxcrawl/0.1")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn crawl_delay_reserves_distinct_slots_for_concurrent_callers() {
        let robots = RobotsCache::new(Arc::new(RobotsFetcher), "oxcrawl");
        {
            let mut cache = robots.cache.lock().await;
            cache.insert(
                "https://example.com".into(),
                Slot::Ready(parse_robots("User-agent: *\nCrawl-delay: 0.05\n")),
            );
        }
        assert!(
            robots
                .pace("https://example.com/one", "oxcrawl/0.1")
                .await
                .is_zero()
        );
        let second = robots.pace("https://example.com/two", "oxcrawl/0.1").await;
        let third = robots
            .pace("https://example.com/three", "oxcrawl/0.1")
            .await;
        assert!(second >= Duration::from_millis(40), "second={second:?}");
        assert!(third >= Duration::from_millis(90), "third={third:?}");
    }
}
