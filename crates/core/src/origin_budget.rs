//! Pure regional token-bucket arithmetic; durable admission lives in TiKV.
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OriginBudgetState {
    pub rate_milli: u32,
    pub updated_ms: u64,
    pub tokens_milli: u64,
    pub next_start_ms: u64,
}
impl OriginBudgetState {
    pub fn reserve(
        previous: Option<Self>,
        now: u64,
        rps_milli: u32,
        min_spacing_ms: u64,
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
        });
        if row.rate_milli != rps_milli {
            return Err("regional origin budget configuration mismatch");
        }
        if now < row.updated_ms {
            return Err("origin budget clock moved backwards");
        }
        let refill = u128::from(now - row.updated_ms) * u128::from(rps_milli) / 1000;
        // Preserve sub-token time; repeated denied probes must not lose refill.
        let tokens = (u128::from(row.tokens_milli) + refill).min(2000) as u64;
        let token_wait = if tokens >= 1000 {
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
        row.tokens_milli = tokens - 1000;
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
        deadline: tokio::time::Instant,
    ) -> Result<(), crate::CrawlError> {
        tokio::time::timeout_at(deadline, self.acquire(origin, min_spacing, lease))
            .await
            .map_err(|_| origin_budget_deadline())?
    }
}
pub fn origin_budget_deadline() -> crate::CrawlError {
    crate::CrawlError::PolicyDenied("regional origin wait exceeds page deadline".into())
        .diagnosed(crate::FailureCode::Deadline)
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
