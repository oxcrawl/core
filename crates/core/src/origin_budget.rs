//! Pure regional token-bucket arithmetic; durable admission lives in TiKV.
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OriginBudgetState {
    pub rate_milli: u32,
    pub updated_ms: u64,
    pub tokens_milli: u64,
    pub next_start_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    probe_grants: Vec<ProbeGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refill_from_ms: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProbeGrant {
    id: String,
    expires_ms: u64,
    used: bool,
}

#[derive(Clone, Copy)]
pub enum ProbeBudget<'a> {
    Robots(&'a str),
    Page(&'a str),
}

tokio::task_local! {
    static PAGE_PROBE: Option<(String, String)>;
}

pub async fn with_page_probe<T>(
    probe: Option<(String, String)>,
    run: impl std::future::Future<Output = T>,
) -> T {
    PAGE_PROBE.scope(probe, run).await
}

pub(crate) fn current_page_probe() -> Option<(String, String)> {
    PAGE_PROBE.try_with(Clone::clone).ok().flatten()
}

pub fn page_probe_for_origin(origin: &str) -> Option<String> {
    PAGE_PROBE
        .try_with(|probe| {
            probe
                .as_ref()
                .filter(|(bound, _)| bound == origin)
                .map(|(_, id)| id.clone())
        })
        .ok()
        .flatten()
}

impl OriginBudgetState {
    pub fn defer_until(&mut self, until: u64) {
        self.next_start_ms = self.next_start_ms.max(until);
        self.tokens_milli = 0;
        self.refill_from_ms = None;
    }

    pub fn reserve(
        previous: Option<Self>,
        now: u64,
        rps_milli: u32,
        min_spacing_ms: u64,
    ) -> Result<(Self, u64), &'static str> {
        Self::reserve_with_probe(previous, now, rps_milli, min_spacing_ms, None)
    }

    pub fn reserve_with_probe(
        previous: Option<Self>,
        now: u64,
        rps_milli: u32,
        min_spacing_ms: u64,
        probe: Option<ProbeBudget<'_>>,
    ) -> Result<(Self, u64), &'static str> {
        Self::reserve_inner(previous, now, rps_milli, min_spacing_ms, probe, true)
    }

    /// Bypasses only the token wait. Still honors the shared spacing and cooldown.
    pub fn reserve_without_token_limit(
        previous: Option<Self>,
        now: u64,
        rps_milli: u32,
        min_spacing_ms: u64,
        probe: Option<ProbeBudget<'_>>,
    ) -> Result<(Self, u64), &'static str> {
        Self::reserve_inner(previous, now, rps_milli, min_spacing_ms, probe, false)
    }

    fn reserve_inner(
        previous: Option<Self>,
        now: u64,
        rps_milli: u32,
        min_spacing_ms: u64,
        probe: Option<ProbeBudget<'_>>,
        enforce_token_limit: bool,
    ) -> Result<(Self, u64), &'static str> {
        if !(1..=1000).contains(&rps_milli) {
            return Err("regional origin rate must be in 1..=1000 milli-rps");
        }
        let has_previous = previous.is_some();
        let mut row = previous.unwrap_or(Self {
            rate_milli: rps_milli,
            updated_ms: now,
            tokens_milli: 2000,
            next_start_ms: 0,
            probe_grants: Vec::new(),
            refill_from_ms: None,
        });
        if row.rate_milli != rps_milli {
            return Err("regional origin budget configuration mismatch");
        }
        if now < row.updated_ms {
            return Err("origin budget clock moved backwards");
        }
        let refill_from = row.refill_from_ms.unwrap_or(row.updated_ms);
        if now < refill_from {
            return Err("origin refill clock moved backwards");
        }
        let refill = u128::from(now - refill_from) * u128::from(rps_milli) / 1000;
        // Preserve sub-token time; repeated denied probes must not lose refill.
        let tokens = (u128::from(row.tokens_milli) + refill).min(2000) as u64;
        row.probe_grants.retain(|grant| grant.expires_ms > now);
        let prepaid = match probe {
            Some(ProbeBudget::Page(id)) => row
                .probe_grants
                .iter()
                .position(|grant| grant.id == id && !grant.used),
            _ => None,
        };
        let token_wait = if !enforce_token_limit || prepaid.is_some() || tokens >= 1000 {
            0
        } else {
            ((1000 - tokens) * 1000).div_ceil(u64::from(rps_milli))
        };
        let discovered_spacing = if has_previous {
            row.updated_ms
                .checked_add(min_spacing_ms)
                .ok_or("origin interval exceeds clock range")?
                .saturating_sub(now)
        } else {
            0
        };
        let wait = token_wait
            .max(row.next_start_ms.saturating_sub(now))
            .max(discovered_spacing);
        if wait > 0 {
            return Ok((row, wait));
        }
        if let Some(index) = prepaid {
            row.probe_grants[index].used = true;
            // Keep the token refill time unchanged for a prepaid exchange.
            row.refill_from_ms = Some(refill_from);
        } else {
            if let Some(ProbeBudget::Robots(id)) = probe
                && row.probe_grants.len() < 320
                && !row.probe_grants.iter().any(|grant| grant.id == id)
            {
                row.probe_grants.push(ProbeGrant {
                    id: id.into(),
                    expires_ms: now.saturating_add(315_000),
                    used: false,
                });
            }
            row.tokens_milli = if enforce_token_limit {
                tokens - 1000
            } else {
                tokens
            };
            row.refill_from_ms = None;
        }
        row.updated_ms = now;
        row.next_start_ms = now
            .checked_add(min_spacing_ms)
            .ok_or("origin interval exceeds clock range")?;
        Ok((row, 0))
    }
}
#[async_trait::async_trait]
pub trait OriginLimiter: Send + Sync {
    async fn defer(
        &self,
        origin: &str,
        duration: std::time::Duration,
        lease: Option<crate::request_signing::SigningLease>,
    ) -> Result<(), crate::CrawlError>;
    async fn acquire(
        &self,
        origin: &str,
        min_spacing: std::time::Duration,
        lease: Option<crate::request_signing::SigningLease>,
    ) -> Result<(), crate::CrawlError>;
    async fn acquire_until(
        &self,
        origin: &str,
        min_spacing: std::time::Duration,
        lease: Option<crate::request_signing::SigningLease>,
        deadline: crawl4rs_async::Instant,
    ) -> Result<(), crate::CrawlError> {
        crawl4rs_async::timeout_at(deadline, self.acquire(origin, min_spacing, lease))
            .await
            .map_err(|_| origin_budget_deadline())?
    }
}
pub fn origin_budget_deadline() -> crate::CrawlError {
    crate::CrawlError::OriginWaitDeadline("regional origin wait exceeds page deadline")
}

#[derive(Clone)]
pub struct SharedOriginBudget {
    pub lease: Option<crate::request_signing::SigningLease>,
    pub limiter: std::sync::Arc<dyn OriginLimiter>,
    pub min_spacing: std::time::Duration,
}
impl std::fmt::Debug for SharedOriginBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedOriginBudget")
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn benchmark_bypasses_only_the_token_wait() {
        let (first, _) = OriginBudgetState::reserve(None, 1000, 1000, 0).unwrap();
        let (second, _) = OriginBudgetState::reserve(Some(first), 1000, 1000, 0).unwrap();
        assert_eq!(
            OriginBudgetState::reserve(Some(second.clone()), 1000, 1000, 0)
                .unwrap()
                .1,
            1000
        );
        let (next, wait) =
            OriginBudgetState::reserve_without_token_limit(Some(second), 1000, 1000, 50, None)
                .unwrap();
        assert_eq!(wait, 50);
        let (mut next, wait) =
            OriginBudgetState::reserve_without_token_limit(Some(next), 1050, 1000, 50, None)
                .unwrap();
        assert_eq!(wait, 0);
        next.defer_until(1250);
        assert_eq!(
            OriginBudgetState::reserve_without_token_limit(Some(next), 1100, 1000, 0, None)
                .unwrap()
                .1,
            150
        );
    }

    use super::*;
    #[test]
    fn two_initial_tokens_then_one_per_second_without_probe_starvation() {
        let (one, wait) = OriginBudgetState::reserve(None, 1000, 1000, 0).unwrap();
        assert_eq!(wait, 0);
        let (two, wait) = OriginBudgetState::reserve(Some(one), 1000, 1000, 0).unwrap();
        assert_eq!(wait, 0);
        let (same, wait) = OriginBudgetState::reserve(Some(two), 1500, 1000, 0).unwrap();
        assert_eq!(wait, 500);
        let (_, wait) = OriginBudgetState::reserve(Some(same), 2000, 1000, 0).unwrap();
        assert_eq!(wait, 0);
    }
    #[test]
    fn robots_and_its_first_page_share_one_token_but_not_publisher_spacing() {
        let (used, _) = OriginBudgetState::reserve(None, 1000, 1000, 0).unwrap();
        let (robots, wait) = OriginBudgetState::reserve_with_probe(
            Some(used),
            1000,
            1000,
            0,
            Some(ProbeBudget::Robots("trial")),
        )
        .unwrap();
        assert_eq!(wait, 0);
        let (_, other_wait) = OriginBudgetState::reserve_with_probe(
            Some(robots.clone()),
            1100,
            1000,
            0,
            Some(ProbeBudget::Page("other")),
        )
        .unwrap();
        assert_eq!(other_wait, 900);
        let (_, spacing_wait) = OriginBudgetState::reserve_with_probe(
            Some(robots.clone()),
            1100,
            1000,
            500,
            Some(ProbeBudget::Page("trial")),
        )
        .unwrap();
        assert_eq!(spacing_wait, 400);
        let (page, wait) = OriginBudgetState::reserve_with_probe(
            Some(robots),
            1500,
            1000,
            500,
            Some(ProbeBudget::Page("trial")),
        )
        .unwrap();
        assert_eq!(wait, 0);
        assert_eq!(page.tokens_milli, 0);
        let (_, replay_wait) = OriginBudgetState::reserve_with_probe(
            Some(page),
            1600,
            1000,
            0,
            Some(ProbeBudget::Page("trial")),
        )
        .unwrap();
        assert_eq!(replay_wait, 400);
    }

    #[test]
    fn a_prepaid_page_still_honors_a_publisher_cooldown() {
        let (mut robots, _) = OriginBudgetState::reserve_with_probe(
            None,
            1000,
            1000,
            0,
            Some(ProbeBudget::Robots("trial")),
        )
        .unwrap();
        robots.defer_until(6000);
        let (_, wait) = OriginBudgetState::reserve_with_probe(
            Some(robots),
            1100,
            1000,
            0,
            Some(ProbeBudget::Page("trial")),
        )
        .unwrap();
        assert_eq!(wait, 4900);
    }

    #[test]
    fn newly_discovered_rules_cover_the_prior_robots_request() {
        let (robots, _) = OriginBudgetState::reserve(None, 1000, 1000, 0).unwrap();
        let (_, wait) = OriginBudgetState::reserve(Some(robots), 1100, 1000, 5000).unwrap();
        assert_eq!(wait, 4900);
    }
    #[test]
    fn publisher_spacing_and_region_allocation_remain_binding() {
        let (row, _) = OriginBudgetState::reserve(None, 1000, 500, 5000).unwrap();
        let (row, wait) = OriginBudgetState::reserve(Some(row), 1100, 500, 0).unwrap();
        assert_eq!(wait, 4900);
        assert!(OriginBudgetState::reserve(Some(row), 999, 500, 0).is_err());
    }
}
