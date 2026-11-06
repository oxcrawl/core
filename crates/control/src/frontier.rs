use crate::error::ControlError;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrontierItem {
    pub id: String,
    pub crawl_id: String,
    pub tenant: String,
    pub url: String,
    pub host: String,
    pub shard: u32,
    pub attempt: u32,
    #[serde(default)]
    pub depth: u32,
}

#[async_trait]
pub trait Frontier: Send + Sync {
    async fn enqueue(&self, item: FrontierItem) -> Result<(), ControlError>;
    async fn pull(&self, shard: u32, limit: usize) -> Result<Vec<FrontierItem>, ControlError>;
    async fn ack(&self, id: &str) -> Result<(), ControlError>;
    async fn enqueue_many(&self, items: Vec<FrontierItem>) -> Result<(), ControlError> {
        for item in items {
            self.enqueue(item).await?;
        }
        Ok(())
    }
    fn is_distributed(&self) -> bool {
        false
    }
}

/// Single-process frontier. Interactive calls never enqueue.
pub struct MemoryFrontier {
    queued: Mutex<HashMap<u32, VecDeque<FrontierItem>>>,
    inflight: Mutex<HashMap<String, FrontierItem>>,
    distributed: bool,
}

impl MemoryFrontier {
    pub fn new() -> Self {
        Self {
            queued: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            distributed: false,
        }
    }

    /// Same queue as [`Self::new`], but admit treats it as a cluster frontier.
    pub fn cluster() -> Self {
        Self {
            queued: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashMap::new()),
            distributed: true,
        }
    }
}

impl Default for MemoryFrontier {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Frontier for MemoryFrontier {
    async fn enqueue(&self, mut item: FrontierItem) -> Result<(), ControlError> {
        if item.id.is_empty() {
            item.id = Uuid::new_v4().to_string();
        }
        let mut queued = self
            .queued
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        queued.entry(item.shard).or_default().push_back(item);
        Ok(())
    }

    async fn pull(&self, shard: u32, limit: usize) -> Result<Vec<FrontierItem>, ControlError> {
        let mut queued = self
            .queued
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let mut inflight = self
            .inflight
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        let Some(queue) = queued.get_mut(&shard) else {
            return Ok(Vec::new());
        };
        let mut batch = Vec::new();
        while batch.len() < limit.max(1) {
            let Some(item) = queue.pop_front() else {
                break;
            };
            inflight.insert(item.id.clone(), item.clone());
            batch.push(item);
        }
        Ok(batch)
    }

    async fn ack(&self, id: &str) -> Result<(), ControlError> {
        let mut inflight = self
            .inflight
            .lock()
            .map_err(|_| ControlError::msg("frontier lock poisoned"))?;
        inflight.remove(id);
        Ok(())
    }

    fn is_distributed(&self) -> bool {
        self.distributed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pull_is_per_shard_and_ack_drops_the_lease() {
        let frontier = MemoryFrontier::new();
        frontier
            .enqueue(FrontierItem {
                id: "a".into(),
                crawl_id: "c".into(),
                tenant: "t".into(),
                url: "https://example.com".into(),
                host: "example.com".into(),
                shard: 1,
                attempt: 0,
                depth: 0,
            })
            .await
            .unwrap();
        assert!(frontier.pull(0, 10).await.unwrap().is_empty());
        let pulled = frontier.pull(1, 10).await.unwrap();
        assert_eq!(pulled.len(), 1);
        assert!(frontier.pull(1, 10).await.unwrap().is_empty());
        frontier.ack(&pulled[0].id).await.unwrap();
    }
}
