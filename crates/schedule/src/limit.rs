use async_trait::async_trait;
use crawl4rs_core::HostLimiter;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use xxhash_rust::xxh3::xxh3_64;

struct Bucket {
    tokens: f64,
    updated: Instant,
}

pub struct TokenLimiter {
    rps: f64,
    burst: f64,
    shards: Vec<Mutex<HashMap<String, Bucket>>>,
}

impl TokenLimiter {
    pub fn new(rps: f64, burst: f64) -> Self {
        let mut shards = Vec::with_capacity(32);
        for _ in 0..32 {
            shards.push(Mutex::new(HashMap::new()));
        }
        Self {
            rps: rps.max(0.1),
            burst: burst.max(1.0),
            shards,
        }
    }

    fn shard(&self, host: &str) -> usize {
        (xxh3_64(host.as_bytes()) as usize) % self.shards.len()
    }
}

#[async_trait]
impl HostLimiter for TokenLimiter {
    async fn acquire(&self, host: &str) {
        loop {
            let wait = {
                let mut guard = self.shards[self.shard(host)].lock().await;
                let burst = self.burst;
                let rps = self.rps;
                let bucket = guard.entry(host.to_string()).or_insert_with(|| Bucket {
                    tokens: burst,
                    updated: Instant::now(),
                });
                let elapsed = bucket.updated.elapsed().as_secs_f64();
                bucket.tokens = (bucket.tokens + elapsed * rps).min(burst);
                bucket.updated = Instant::now();
                if bucket.tokens >= 1.0 {
                    bucket.tokens -= 1.0;
                    Duration::ZERO
                } else {
                    let missing = 1.0 - bucket.tokens;
                    Duration::from_secs_f64(missing / rps)
                }
            };
            if wait.is_zero() {
                return;
            }
            tokio::time::sleep(wait).await;
        }
    }
}
