use super::{RobotsCache, normalize, pattern_matches};
use crawl4rs_core::{
    CrawlError, FetchRequest, RobotsPolicy, SitePolicy, access_restriction_reason, origin,
    prefix_matches, redirect_location,
};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use url::Url;

const MAX_ORIGINS: usize = 2048;
const MAX_POLICY_BYTES: usize = 32 * 1024;
const MAX_RULES: usize = 256;
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const SITE_DENIED: &str = "site policy disallows retrieving the TDM policy";

#[derive(Deserialize)]
struct Rule {
    location: String,
    #[serde(rename = "tdm-reservation")]
    reservation: u8,
}

struct Entry {
    rules: Result<Arc<[Rule]>, &'static str>,
    expires: Instant,
}

type Cell = Arc<Mutex<Option<Entry>>>;
#[derive(Default)]
pub(super) struct Cache {
    entries: Mutex<HashMap<(String, String, bool), Cell>>,
}

impl RobotsCache {
    pub(super) async fn origin_tdm_reserved(
        &self,
        url: &str,
        ua: &str,
        public_only: bool,
        site_policies: [&[SitePolicy]; 2],
    ) -> Result<bool, CrawlError> {
        let lookup = crawl4rs_core::latency::Phase::start("tdm_cache_lookup");
        let key = origin(url)?;
        let url = Url::parse(url).map_err(|e| CrawlError::InvalidUrl(e.to_string()))?;
        let public_only = public_only || self.approved_sources.is_some();
        let cache_key = (key.clone(), ua.to_owned(), public_only);
        let cell = {
            let mut cache = self.tdm.entries.lock().await;
            if let Some(cell) = cache.get(&cache_key) {
                cell.clone()
            } else {
                if cache.len() >= MAX_ORIGINS {
                    let replace = cache
                        .iter()
                        .find(|(_, value)| Arc::strong_count(value) == 1)
                        .map(|(key, _)| key.clone())
                        .ok_or_else(|| {
                            CrawlError::PolicyDenied("origin TDM cache at capacity".into())
                        })?;
                    cache.remove(&replace);
                }
                let cell = Arc::new(Mutex::new(None));
                cache.insert(cache_key, cell.clone());
                cell
            }
        };
        let rules = {
            let mut entry = cell.lock().await;
            if let Some(cached) = entry
                .as_ref()
                .filter(|entry| entry.expires > Instant::now())
            {
                lookup.complete_as("tdm_cache_hit", cached.rules.is_ok());
                cached.rules.clone()
            } else {
                lookup.complete_as("tdm_cache_miss", true);
                let probe = crawl4rs_core::latency::Phase::start("tdm_network_probe");
                let result = tokio::time::timeout(
                    PROBE_TIMEOUT,
                    self.fetch_tdm(&key, ua, public_only, site_policies),
                )
                .await
                .unwrap_or(Err("origin TDM policy probe timed out"));
                probe.complete(result.is_ok());
                let lifetime = match &result {
                    Ok(rules) if !rules.is_empty() => Duration::from_secs(300),
                    Ok(_) => Duration::from_secs(30),
                    Err(reason) if *reason == SITE_DENIED => Duration::ZERO,
                    Err(_) => Duration::from_secs(10),
                };
                *entry = Some(Entry {
                    rules: result.clone(),
                    expires: Instant::now() + lifetime,
                });
                result
            }
        }
        .map_err(|reason| CrawlError::PolicyDenied(reason.into()))?;
        Ok(crawl4rs_core::run_cpu(move || {
            let path = normalize(url.path())
                .replace('$', "%24")
                .replace('*', "%2A");
            rules
                .iter()
                .find(|rule| pattern_matches(&rule.location, &path))
                .is_some_and(|rule| rule.reservation == 1)
        })
        .await)
    }

    async fn fetch_tdm(
        &self,
        key: &str,
        ua: &str,
        public_only: bool,
        site_policies: [&[SitePolicy]; 2],
    ) -> Result<Arc<[Rule]>, &'static str> {
        let mut url = format!("{key}/.well-known/tdmrep.json");
        for hop in 0..=3 {
            let target = Url::parse(&url).map_err(|_| "invalid TDM policy URL")?;
            if target.origin().ascii_serialization() != key
                || !target.username().is_empty()
                || target.password().is_some()
                || target.fragment().is_some()
            {
                return Err("unsafe TDM policy redirect");
            }
            let approval_expires_at = self
                .approved_sources
                .as_ref()
                .map(|sources| sources.policy_origin_expiry(&url))
                .transpose()
                .map_err(|_| "TDM policy origin is unapproved")?
                .flatten();
            if site_policies
                .into_iter()
                .flatten()
                .any(|site| site.prohibited && prefix_matches(&site.url_prefix, &url))
            {
                return Err(SITE_DENIED);
            }
            if !self
                .allowed_public(&url, ua, public_only)
                .await
                .map_err(|_| "TDM policy robots verification unavailable")?
            {
                return Err("robots.txt disallows retrieving the TDM policy");
            }
            let spacing = self.min_interval(&url, ua).await;
            let approved_spacing = self.approved_policy_spacing(&url);
            let budget = self.coordinator.wire_budget(spacing.max(approved_spacing));
            let mut slot = self
                .coordinator
                .robots_slot(&url)
                .await
                .map_err(|_| "TDM policy publisher budget unavailable")?;
            if budget.is_none() && !spacing.is_zero() {
                if spacing >= PROBE_TIMEOUT {
                    return Err("TDM policy publisher interval exceeds probe deadline");
                }
                tokio::time::sleep(spacing).await;
                *slot = (*slot).max(Instant::now() + spacing);
            }
            if let Some(sources) = &self.approved_sources {
                sources
                    .validate_policy_origin(&url)
                    .map_err(|_| "TDM policy origin is unapproved")?;
            }
            if budget.is_none() && !approved_spacing.is_zero() {
                let next = Instant::now()
                    .checked_add(approved_spacing)
                    .ok_or("approved origin interval exceeds clock range")?;
                *slot = (*slot).max(next);
            }
            let response = self
                .fetcher
                .fetch(FetchRequest {
                    url: url.clone(),
                    user_agent: ua.into(),
                    public_only,
                    follow_redirects: false,
                    timeout: PROBE_TIMEOUT,
                    origin_budget: budget,
                    origin_spacing: spacing.max(approved_spacing),
                    approval_expires_at,
                    signing_resource: true,
                    ..FetchRequest::default()
                })
                .await
                .map_err(|_| "origin TDM policy fetch failed")?;
            self.coordinator.robots_response(
                &url,
                response.status,
                &response.headers,
                &response.body,
            );
            self.coordinator
                .defer_regional(&url)
                .await
                .map_err(|_| "TDM policy cooldown unavailable")?;
            drop(slot);
            if access_restriction_reason(response.status, &response.headers, &response.body)
                .is_some()
            {
                return Err("origin TDM policy access restricted");
            }
            if let Some(next) = redirect_location(response.status, &response.headers, &url) {
                if hop == 3 {
                    return Err("origin TDM policy redirect limit reached");
                }
                url = next;
                continue;
            }
            return match response.status {
                404 | 410 => Ok(Arc::from([])),
                200 if !response.truncated && response.body.len() <= MAX_POLICY_BYTES => {
                    crawl4rs_core::run_cpu(move || parse_rules(&response.body)).await
                }
                _ => Err("origin TDM policy response unavailable"),
            };
        }
        Err("origin TDM policy unavailable")
    }
}

fn parse_rules(body: &[u8]) -> Result<Arc<[Rule]>, &'static str> {
    let mut rules: Vec<Rule> =
        serde_json::from_slice(body).map_err(|_| "invalid origin TDM JSON")?;
    if rules.len() > MAX_RULES
        || rules.iter().any(|r| {
            !r.location.starts_with('/')
                || r.location.len() > 1024
                || r.location.chars().any(char::is_control)
                || r.reservation > 1
        })
    {
        return Err("invalid origin TDM reservation rule");
    }
    for rule in &mut rules {
        rule.location = normalize(&rule.location);
    }
    Ok(rules.into())
}
