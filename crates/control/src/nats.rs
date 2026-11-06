use crate::error::ControlError;
use crate::frontier::{Frontier, FrontierItem};
use async_nats::jetstream;
use async_nats::jetstream::consumer::PullConsumer;
use async_trait::async_trait;
use futures_util::StreamExt;
use std::collections::HashMap;
use tokio::sync::Mutex;

/// Host-sharded work log. Interactive page calls do not publish here.
pub struct NatsFrontier {
    context: jetstream::Context,
    consumer: PullConsumer,
    shard: u32,
    leased: Mutex<HashMap<String, async_nats::jetstream::Message>>,
}

impl NatsFrontier {
    pub async fn connect(url: &str, shard: u32) -> Result<Self, ControlError> {
        let client = async_nats::connect(url)
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        let context = jetstream::new(client);
        let _stream = context
            .get_or_create_stream(jetstream::stream::Config {
                name: "crawl-frontier".into(),
                subjects: vec!["frontier.>".into()],
                ..Default::default()
            })
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        let stream = context
            .get_stream("crawl-frontier")
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        let consumer = stream
            .get_or_create_consumer(
                &format!("shard-{shard}"),
                jetstream::consumer::pull::Config {
                    durable_name: Some(format!("shard-{shard}")),
                    filter_subject: format!("frontier.{shard}"),
                    ack_policy: jetstream::consumer::AckPolicy::Explicit,
                    ..Default::default()
                },
            )
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(Self {
            context,
            consumer,
            shard,
            leased: Mutex::new(HashMap::new()),
        })
    }
}

#[async_trait]
impl Frontier for NatsFrontier {
    async fn enqueue(&self, item: FrontierItem) -> Result<(), ControlError> {
        let payload = serde_json::to_vec(&item).map_err(|err| ControlError::msg(err.to_string()))?;
        self.context
            .publish(format!("frontier.{}", item.shard), payload.into())
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        Ok(())
    }

    async fn pull(&self, shard: u32, limit: usize) -> Result<Vec<FrontierItem>, ControlError> {
        if shard != self.shard {
            return Ok(Vec::new());
        }
        let mut messages = self
            .consumer
            .fetch()
            .max_messages(limit.max(1))
            .messages()
            .await
            .map_err(|err| ControlError::msg(err.to_string()))?;
        let mut batch = Vec::new();
        let mut leased = self.leased.lock().await;
        while let Some(next) = messages.next().await {
            let message = next.map_err(|err| ControlError::msg(err.to_string()))?;
            let item: FrontierItem = serde_json::from_slice(&message.payload)
                .map_err(|err| ControlError::msg(err.to_string()))?;
            leased.insert(item.id.clone(), message);
            batch.push(item);
            if batch.len() >= limit.max(1) {
                break;
            }
        }
        Ok(batch)
    }

    async fn ack(&self, id: &str) -> Result<(), ControlError> {
        let message = self.leased.lock().await.remove(id);
        if let Some(message) = message {
            message
                .ack()
                .await
                .map_err(|err| ControlError::msg(err.to_string()))?;
        }
        Ok(())
    }

    fn is_distributed(&self) -> bool {
        true
    }
}
