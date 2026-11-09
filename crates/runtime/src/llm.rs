//! OpenAI-compatible chat client. Ollama and most gateways speak the same JSON.

use async_trait::async_trait;
use bytes::Bytes;
use crawl4rs_core::{CrawlError, LlmClient};
use http_body_util::{BodyExt, Full};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct LlmSettings {
    pub provider: String,
    pub api_token: String,
    pub base_url: String,
    pub model: String,
    pub temperature: f32,
    pub attempts: u32,
    pub base_delay: Duration,
    pub factor: f32,
    /// Longest one request may take. Without it a provider that stops answering holds the
    /// page for as long as the connection stays open.
    pub request_timeout: Duration,
}

impl LlmSettings {
    pub fn from_env() -> Option<Self> {
        let provider = std::env::var("CRAWL4RS_LLM_PROVIDER")
            .or_else(|_| std::env::var("CRAWL4AI_LLM_PROVIDER"))
            .unwrap_or_else(|_| {
                if std::env::var_os("OPENAI_API_KEY").is_some() {
                    "openai/gpt-4o-mini".into()
                } else {
                    String::new()
                }
            });
        if provider.is_empty() {
            return None;
        }
        let (kind, model) = match provider.split_once('/') {
            Some((kind, model)) => (kind.to_string(), model.to_string()),
            None => ("openai".to_string(), provider.clone()),
        };
        let base_url =
            std::env::var("CRAWL4RS_LLM_BASE_URL").unwrap_or_else(|_| match kind.as_str() {
                "ollama" => "http://127.0.0.1:11434/v1".into(),
                _ => "https://api.openai.com/v1".into(),
            });
        let token = std::env::var("CRAWL4RS_LLM_API_TOKEN")
            .or_else(|_| std::env::var("OPENAI_API_KEY"))
            .unwrap_or_default();
        Some(Self {
            provider,
            api_token: token,
            base_url: base_url.trim_end_matches('/').to_string(),
            model,
            temperature: 0.0,
            attempts: 3,
            base_delay: Duration::from_secs(2),
            factor: 2.0,
            request_timeout: std::env::var("CRAWL4RS_LLM_TIMEOUT_SECS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|secs| *secs > 0)
                .map(Duration::from_secs)
                .unwrap_or(Duration::from_secs(60)),
        })
    }
}

pub struct OpenAiLlm {
    settings: LlmSettings,
    client: Client<
        hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
        Full<Bytes>,
    >,
}

impl OpenAiLlm {
    pub fn new(settings: LlmSettings) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let https = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_or_http()
            .enable_http1()
            .build();
        Self {
            settings,
            client: Client::builder(TokioExecutor::new()).build(https),
        }
    }
}

#[async_trait]
impl LlmClient for OpenAiLlm {
    async fn complete(&self, prompt: &str) -> Result<String, CrawlError> {
        let url = format!("{}/chat/completions", self.settings.base_url);
        let payload = json!({
            "model": self.settings.model,
            "temperature": self.settings.temperature,
            "messages": [{"role": "user", "content": prompt}],
        });
        let mut delay = self.settings.base_delay;
        let attempts = self.settings.attempts.max(1);
        let mut last = CrawlError::Other("llm request failed".into());
        for attempt in 0..attempts {
            let outcome =
                tokio::time::timeout(self.settings.request_timeout, self.once(&url, &payload))
                    .await
                    .unwrap_or_else(|_| {
                        Err(CrawlError::Other(format!(
                            "llm request timed out after {}s",
                            self.settings.request_timeout.as_secs_f32()
                        )))
                    });
            match outcome {
                Ok(text) => return Ok(text),
                Err(err) => {
                    last = err;
                    if attempt + 1 < attempts {
                        tokio::time::sleep(delay).await;
                        delay = delay.mul_f32(self.settings.factor.max(1.0));
                    }
                }
            }
        }
        Err(last)
    }
}

impl OpenAiLlm {
    async fn once(&self, url: &str, payload: &Value) -> Result<String, CrawlError> {
        let body = serde_json::to_vec(payload).map_err(|err| CrawlError::Other(err.to_string()))?;
        let mut builder = hyper::Request::builder()
            .method("POST")
            .uri(url)
            .header("content-type", "application/json");
        if !self.settings.api_token.is_empty() {
            builder = builder.header(
                "authorization",
                format!("Bearer {}", self.settings.api_token),
            );
        }
        let request = builder
            .body(Full::new(Bytes::from(body)))
            .map_err(|err| CrawlError::Other(err.to_string()))?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|err| CrawlError::Other(err.to_string()))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|err| CrawlError::Other(err.to_string()))?
            .to_bytes();
        if !status.is_success() {
            return Err(CrawlError::Other(format!(
                "llm status {status}: {}",
                String::from_utf8_lossy(&bytes)
            )));
        }
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|err| CrawlError::Other(err.to_string()))?;
        value["choices"][0]["message"]["content"]
            .as_str()
            .map(|text| text.to_string())
            .ok_or_else(|| CrawlError::Other("llm response missing content".into()))
    }
}

pub fn llm_from_env() -> ArcDyn {
    match LlmSettings::from_env() {
        Some(settings) => std::sync::Arc::new(OpenAiLlm::new(settings)),
        None => std::sync::Arc::new(crawl4rs_core::DisabledLlm),
    }
}

pub type ArcDyn = std::sync::Arc<dyn LlmClient>;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_provider_that_never_answers_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept the connection and then say nothing.
        let held = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(socket);
        });
        let llm = OpenAiLlm::new(LlmSettings {
            provider: "openai/test".into(),
            api_token: String::new(),
            base_url: format!("http://{addr}"),
            model: "test".into(),
            temperature: 0.0,
            attempts: 1,
            base_delay: Duration::from_millis(1),
            factor: 1.0,
            request_timeout: Duration::from_millis(150),
        });
        let started = std::time::Instant::now();
        let err = llm.complete("hello").await.unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(5));
        held.abort();
    }
}
