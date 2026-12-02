use super::{Entry, RobotsTxt, VERIFIED_POLICY_TTL};
use redis::aio::MultiplexedConnection;
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, Semaphore};

const BUDGET: Duration = Duration::from_millis(30);
const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_BYTES: usize = 1024 * 1024;
const MAX_IN_FLIGHT: usize = 8;

pub(super) struct SharedCache {
    client: redis::Client,
    namespace: String,
    unsigned_probe: bool,
    connection: Mutex<Connection>,
    in_flight: Semaphore,
}

#[derive(Default)]
struct Connection {
    active: Option<Arc<MultiplexedConnection>>,
    retry_at: Option<Instant>,
}

#[derive(Serialize, Deserialize)]
struct Policy {
    expires_at_ms: u64,
    robots: RobotsTxt,
    etag: Option<String>,
    modified: Option<String>,
}

impl SharedCache {
    pub(super) fn new(
        url: &str,
        namespace: &str,
        unsigned_probe: bool,
    ) -> Result<Self, &'static str> {
        if !url.starts_with("redis://") {
            return Err("robots Redis requires a redis:// URL");
        }
        if !(1..=64).contains(&namespace.len())
            || !namespace
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err("invalid robots Redis namespace");
        }
        Ok(Self {
            client: redis::Client::open(url).map_err(|_| "invalid robots Redis URL")?,
            namespace: namespace.to_owned(),
            unsigned_probe,
            connection: Mutex::default(),
            in_flight: Semaphore::new(MAX_IN_FLIGHT),
        })
    }

    fn key(&self, origin: &str, ua: &str, approved: bool) -> String {
        format!(
            "oxcrawl:{}:robots-public:v1:{approved}:{}:{}:{ua}:{origin}",
            self.namespace,
            self.unsigned_probe,
            ua.len()
        )
    }

    pub(super) async fn get(&self, origin: &str, ua: &str, approved: bool) -> Option<Entry> {
        let _permit = self.in_flight.try_acquire().ok()?;
        let key = self.key(origin, ua, approved);
        let started = Instant::now();
        let mut command = redis::pipe();
        // Read the same version of the value and its TTL, with a bounded reply.
        command
            .atomic()
            .cmd("GETRANGE")
            .arg(&key)
            .arg(0)
            .arg(MAX_BYTES)
            .cmd("PTTL")
            .arg(&key);
        let (bytes, ttl): (Vec<u8>, i64) = self.query(command).await?;
        if bytes.is_empty() || bytes.len() > MAX_BYTES || ttl <= 0 {
            return None;
        }
        let policy: Policy =
            crawl4rs_core::run_cpu(move || serde_json::from_slice(&bytes).ok()).await?;
        let remaining = Duration::from_millis(policy.expires_at_ms.checked_sub(unix_ms()?)?)
            .min(Duration::from_millis(u64::try_from(ttl).ok()?).saturating_sub(started.elapsed()));
        if remaining.is_zero() || remaining > VERIFIED_POLICY_TTL {
            return None;
        }
        let now = Instant::now();
        let robots = Arc::new(policy.robots);
        Some(Entry {
            robots: Some(robots.clone()),
            last_known: Some(robots),
            // A shared policy inherits its expiry, but starts local publisher pacing afresh.
            observed: Some(now),
            expires: now + remaining,
            etag: policy.etag,
            modified: policy.modified,
            error: None,
        })
    }

    pub(super) async fn put(&self, origin: &str, ua: &str, approved: bool, entry: Entry) {
        let Ok(_permit) = self.in_flight.try_acquire() else {
            return;
        };
        let (Some(robots), Some(now_ms)) = (entry.robots, unix_ms()) else {
            return;
        };
        let remaining = entry.expires.saturating_duration_since(Instant::now());
        let expires_at_ms = now_ms.saturating_add(remaining.as_millis() as u64);
        let encoded = crawl4rs_core::run_cpu(move || {
            // Serialize from the shared policy without cloning the rule tree.
            #[derive(Serialize)]
            struct BorrowedPolicy<'a> {
                expires_at_ms: u64,
                robots: &'a RobotsTxt,
                etag: Option<String>,
                modified: Option<String>,
            }
            serde_json::to_vec(&BorrowedPolicy {
                expires_at_ms,
                robots: &robots,
                etag: entry.etag,
                modified: entry.modified,
            })
            .ok()
            .filter(|bytes| bytes.len() <= MAX_BYTES)
        })
        .await;
        let Some(encoded) = encoded else { return };
        let ttl = entry
            .expires
            .saturating_duration_since(Instant::now())
            .saturating_sub(BUDGET)
            .as_millis() as u64;
        if ttl == 0 {
            return;
        }
        let mut command = redis::pipe();
        command
            .cmd("SET")
            .arg(self.key(origin, ua, approved))
            .arg(encoded)
            .arg("PX")
            .arg(ttl)
            .arg("NX")
            .ignore();
        let _: Option<()> = self.query(command).await;
    }

    async fn query<T: redis::FromRedisValue>(&self, command: redis::Pipeline) -> Option<T> {
        let deadline = tokio::time::Instant::now() + BUDGET;
        let shared = {
            let mut state = self.connection.try_lock().ok()?;
            if let Some(active) = &state.active {
                active.clone()
            } else {
                if state.retry_at.is_some_and(|retry| retry > Instant::now()) {
                    return None;
                }
                let config = redis::AsyncConnectionConfig::new()
                    .set_connection_timeout(Some(BUDGET))
                    .set_response_timeout(Some(BUDGET));
                let result = tokio::time::timeout_at(
                    deadline,
                    self.client
                        .get_multiplexed_async_connection_with_config(&config),
                )
                .await;
                let Ok(Ok(active)) = result else {
                    state.retry_at = Some(Instant::now() + RETRY_DELAY);
                    return None;
                };
                let active = Arc::new(active);
                state.active = Some(active.clone());
                state.retry_at = None;
                active
            }
        };
        let mut connection = shared.as_ref().clone();
        match tokio::time::timeout_at(deadline, command.query_async(&mut connection)).await {
            Ok(Ok(value)) => Some(value),
            _ => {
                if let Ok(mut state) = self.connection.try_lock()
                    && state
                        .active
                        .as_ref()
                        .is_some_and(|active| Arc::ptr_eq(active, &shared))
                {
                    state.active = None;
                    state.retry_at = Some(Instant::now() + RETRY_DELAY);
                }
                None
            }
        }
    }
}

fn unix_ms() -> Option<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_millis(),
    )
    .ok()
}
