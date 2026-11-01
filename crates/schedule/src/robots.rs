use async_trait::async_trait;
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, RobotsPolicy};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use url::Url;

#[derive(Debug, Clone)]
struct Rule {
    allow: bool,
    path: String,
}

#[derive(Debug, Clone, Default)]
pub struct RobotsTxt {
    groups: Vec<(String, Vec<Rule>)>,
}

pub fn parse_robots(body: &str) -> RobotsTxt {
    let mut groups = Vec::new();
    let mut agents: Vec<String> = Vec::new();
    let mut rules = Vec::new();
    let flush = |agents: &mut Vec<String>, rules: &mut Vec<Rule>, groups: &mut Vec<(String, Vec<Rule>)>| {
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
        let Some((key, value)) = line.split_once(':') else { continue };
        let key = key.trim();
        let value = value.trim();
        if key.eq_ignore_ascii_case("user-agent") {
            if !rules.is_empty() {
                flush(&mut agents, &mut rules, &mut groups);
            }
            agents.push(value.to_ascii_lowercase());
        } else if key.eq_ignore_ascii_case("allow") {
            rules.push(Rule { allow: true, path: value.to_string() });
        } else if key.eq_ignore_ascii_case("disallow") {
            rules.push(Rule { allow: false, path: value.to_string() });
        }
    }
    flush(&mut agents, &mut rules, &mut groups);
    RobotsTxt { groups }
}

impl RobotsTxt {
    pub fn allowed(&self, user_agent: &str, path: &str) -> bool {
        let ua = user_agent.to_ascii_lowercase();
        let group = self
            .groups
            .iter()
            .find(|(agent, _)| ua.contains(agent) && agent != "*")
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
                    Some(prev) => rule.path.len() > prev.path.len() || (rule.path.len() == prev.path.len() && rule.allow && !prev.allow),
                };
                if replace {
                    winner = Some(rule);
                }
            }
        }
        winner.map(|rule| rule.allow).unwrap_or(true)
    }
}

pub struct RobotsCache {
    fetcher: Arc<dyn Fetcher>,
    ua: String,
    cache: Mutex<HashMap<String, RobotsTxt>>,
}

impl RobotsCache {
    pub fn new(fetcher: Arc<dyn Fetcher>, ua: impl Into<String>) -> Self {
        Self {
            fetcher,
            ua: ua.into(),
            cache: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl RobotsPolicy for RobotsCache {
    async fn allowed(&self, url: &str, user_agent: &str) -> Result<bool, CrawlError> {
        let parsed = Url::parse(url).map_err(|err| CrawlError::InvalidUrl(err.to_string()))?;
        let origin = format!("{}://{}", parsed.scheme(), parsed.host_str().unwrap_or(""));
        let mut cache = self.cache.lock().await;
        if !cache.contains_key(&origin) {
            let robots_url = format!("{origin}/robots.txt");
            let page = self
                .fetcher
                .fetch(FetchRequest {
                    url: robots_url,
                    timeout: Duration::from_secs(10),
                    user_agent: self.ua.clone(),
                    headers: Vec::new(),
                    proxy: None,
                    prefetch: false,
                    http2_prior_knowledge: false,
                    screenshot: false,
                    pdf: false,
                    js_code: None,
                    wait_for: None,
                    session_id: None,
                    cookies: Vec::new(),
                    browser: crawl4rs_core::BrowserConfig::default(),
                })
                .await?;
            let text = String::from_utf8_lossy(&page.body);
            cache.insert(origin.clone(), parse_robots(&text));
        }
        let path = parsed.path();
        Ok(cache.get(&origin).map(|r| r.allowed(user_agent, path)).unwrap_or(true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longest_rule_wins() {
        let txt = parse_robots(
            "User-agent: *\nDisallow: /private\nAllow: /private/public\n",
        );
        assert!(!txt.allowed("Crawl4rs", "/private/a"));
        assert!(txt.allowed("Crawl4rs", "/private/public/x"));
        assert!(txt.allowed("Crawl4rs", "/open"));
    }
}
