use async_trait::async_trait;
use crawl4rs_async::{Instant, sync::Mutex};
use crawl4rs_core::HostLimiter;
use std::collections::HashMap;
use std::time::Duration;
use xxhash_rust::xxh3::xxh3_64;

const SHARDS: usize = 32;
const BUCKETS_PER_SHARD: usize = 128;
const MIN_RATE: f64 = 0.1;

struct Bucket {
    tokens: f64,
    updated: Instant,
}

impl Bucket {
    fn acquire(&mut self, now: Instant, rate: f64, burst: f64) -> Option<Duration> {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        self.tokens = (self.tokens.min(burst) + elapsed * rate).min(burst);
        self.updated = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            None
        } else {
            Some(refill_wait(1.0 - self.tokens, rate))
        }
    }

    fn wait_until_full(&self, now: Instant, burst: f64) -> Duration {
        let elapsed = now.saturating_duration_since(self.updated).as_secs_f64();
        // The next request may select a different rate or burst for this key.
        let available = self.tokens + elapsed * MIN_RATE;
        if available >= burst {
            Duration::ZERO
        } else {
            refill_wait(burst - available, MIN_RATE)
        }
    }
}

fn refill_wait(missing: f64, rate: f64) -> Duration {
    Duration::try_from_secs_f64(missing / rate)
        .unwrap_or(Duration::MAX)
        .max(Duration::from_nanos(1))
}

/// Bounded per-origin token buckets with independent locks for each shard.
pub struct TokenLimiter {
    rps: f64,
    burst: f64,
    shards: [Mutex<HashMap<String, Bucket>>; SHARDS],
}

impl TokenLimiter {
    pub fn new(rps: f64, burst: f64) -> Self {
        Self {
            rps: rps.max(MIN_RATE),
            burst: burst.max(1.0),
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }

    fn shard(&self, host: &str) -> usize {
        (xxh3_64(host.as_bytes()) % SHARDS as u64) as usize
    }

    fn acquire_in_shard(
        &self,
        buckets: &mut HashMap<String, Bucket>,
        host: &str,
        now: Instant,
        rate: f64,
        burst: f64,
    ) -> Option<Duration> {
        if let Some(bucket) = buckets.get_mut(host) {
            return bucket.acquire(now, rate, burst);
        }
        if buckets.len() == BUCKETS_PER_SHARD {
            let mut earliest = Duration::MAX;
            let victim = buckets.iter().find_map(|(key, bucket)| {
                let wait = bucket.wait_until_full(now, self.burst);
                earliest = earliest.min(wait);
                wait.is_zero().then(|| key.clone())
            });
            let Some(victim) = victim else {
                return Some(earliest);
            };
            buckets.remove(&victim);
        }
        buckets.insert(
            host.to_owned(),
            Bucket {
                tokens: burst - 1.0,
                updated: now,
            },
        );
        None
    }

    async fn acquire_with_rate(&self, host: &str, override_rps: Option<f64>) {
        let rate = override_rps
            .filter(|value| value.is_finite() && *value > 0.0)
            .map(|value| value.min(self.rps))
            .unwrap_or(self.rps)
            .max(MIN_RATE);
        let burst = if override_rps.is_some() {
            1.0
        } else {
            self.burst
        };
        let shard = &self.shards[self.shard(host)];
        loop {
            let wait = {
                let mut buckets = shard.lock().await;
                self.acquire_in_shard(&mut buckets, host, Instant::now(), rate, burst)
            };
            let Some(wait) = wait else {
                return;
            };
            crawl4rs_async::sleep(wait).await;
        }
    }
}

#[async_trait]
impl HostLimiter for TokenLimiter {
    async fn acquire(&self, host: &str) {
        self.acquire_with_rate(host, None).await;
    }

    async fn acquire_at(&self, host: &str, rps: Option<f64>) {
        self.acquire_with_rate(host, rps).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn saturated_shard_reuses_only_a_fully_refilled_bucket() {
        let limiter = TokenLimiter::new(1.0, 3.0);
        let newcomer = "new.example.test";
        let shard = limiter.shard(newcomer);
        let origins: Vec<_> = (0..)
            .map(|index| format!("origin{index}.example.test"))
            .filter(|host| limiter.shard(host) == shard)
            .take(BUCKETS_PER_SHARD)
            .collect();
        let start = Instant::now();
        for origin in &origins {
            limiter.acquire_at(origin, Some(MIN_RATE)).await;
        }
        let independent = (0..)
            .map(|index| format!("independent{index}.example.test"))
            .find(|host| limiter.shard(host) != shard)
            .unwrap();
        limiter.acquire(&independent).await;
        // Instant is wall-clock; saturated acquisition must not intentionally sleep.
        assert!(start.elapsed() < Duration::from_millis(100));
        assert!(
            tokio::time::timeout(Duration::from_secs(10), limiter.acquire(newcomer))
                .await
                .is_err()
        );
        {
            let buckets = limiter.shards[shard].lock().await;
            assert_eq!(buckets.len(), BUCKETS_PER_SHARD);
            assert!(!buckets.contains_key(newcomer));
        }

        limiter.acquire(newcomer).await;
        assert!(start.elapsed() >= Duration::from_secs(30));
        let buckets = limiter.shards[shard].lock().await;
        assert_eq!(buckets.len(), BUCKETS_PER_SHARD);
        assert_eq!(buckets[newcomer].tokens, 2.0);
    }
}
