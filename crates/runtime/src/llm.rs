//! OpenAI-compatible chat client. Ollama and most gateways speak the same JSON.

use async_trait::async_trait;
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, LlmClient};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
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

impl std::fmt::Debug for LlmSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LlmSettings")
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("attempts", &self.attempts)
            .field("request_timeout", &self.request_timeout)
            .finish_non_exhaustive()
    }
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
    transport: Arc<dyn Fetcher>,
}

impl OpenAiLlm {
    /// Use the application's probed io_uring transport; no alternate HTTP backend.
    pub fn new(settings: LlmSettings, transport: Arc<dyn Fetcher>) -> Self {
        Self {
            settings,
            transport,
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
        let attempts = self.settings.attempts.clamp(1, 6);
        let mut last = CrawlError::Other("llm request failed".into());
        for attempt in 0..attempts {
            let outcome =
                crawl4rs_async::timeout(self.settings.request_timeout, self.once(&url, &payload))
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
                        crawl4rs_async::sleep(delay).await;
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
        let payload = payload.clone();
        let body = crawl4rs_core::run_cpu(move || serde_json::to_vec(&payload))
            .await
            .map_err(|err| CrawlError::Other(err.to_string()))?;
        let mut headers = vec![("content-type".into(), "application/json".into())];
        if !self.settings.api_token.is_empty() {
            headers.push((
                "authorization".into(),
                format!("Bearer {}", self.settings.api_token),
            ));
        }
        let response = self
            .transport
            .fetch(FetchRequest {
                url: url.into(),
                method: "POST".into(),
                body,
                headers,
                timeout: self.settings.request_timeout,
                follow_redirects: false,
                ..Default::default()
            })
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(CrawlError::Other(format!("llm status {}", response.status)));
        }
        if response.truncated || response.body.len() > 8 * 1024 * 1024 {
            return Err(CrawlError::Other("llm response exceeds limit".into()));
        }
        let bytes = response.body;
        let value: Value = crawl4rs_core::run_cpu(move || serde_json::from_slice(&bytes))
            .await
            .map_err(|err| CrawlError::Other(err.to_string()))?;
        value["choices"][0]["message"]["content"]
            .as_str()
            .map(|text| text.to_string())
            .ok_or_else(|| CrawlError::Other("llm response missing content".into()))
    }
}

pub fn llm_from_env(transport: Arc<dyn Fetcher>) -> ArcDyn {
    match LlmSettings::from_env() {
        Some(settings) => std::sync::Arc::new(OpenAiLlm::new(settings, transport)),
        None => std::sync::Arc::new(crawl4rs_core::DisabledLlm),
    }
}

pub type ArcDyn = std::sync::Arc<dyn LlmClient>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_debug_hides_token_and_endpoint() {
        let settings = LlmSettings {
            provider: "openai/test".into(),
            api_token: "fixture-token".into(),
            base_url: "https://example.test/?key=fixture-key".into(),
            model: "test".into(),
            temperature: 0.0,
            attempts: 1,
            base_delay: Duration::from_millis(1),
            factor: 1.0,
            request_timeout: Duration::from_secs(1),
        };
        let debug = format!("{settings:?}");
        assert!(debug.contains("openai/test"));
        assert!(!debug.contains("fixture-token"));
        assert!(!debug.contains("fixture-key"));
    }

    #[compio::test]
    async fn a_provider_that_never_answers_times_out() {
        use std::sync::atomic::{AtomicBool, Ordering};

        const REQUEST_TIMEOUT: Duration = Duration::from_millis(250);

        #[derive(Default)]
        struct NonRespondingFetcher(AtomicBool);

        #[async_trait]
        impl Fetcher for NonRespondingFetcher {
            async fn fetch(
                &self,
                request: FetchRequest,
            ) -> Result<crawl4rs_core::FetchedPage, CrawlError> {
                assert_eq!(request.timeout, REQUEST_TIMEOUT);
                self.0.store(true, Ordering::Relaxed);
                std::future::pending().await
            }
        }

        let transport = Arc::new(NonRespondingFetcher::default());
        let llm = OpenAiLlm::new(
            LlmSettings {
                provider: "openai/test".into(),
                api_token: String::new(),
                base_url: "https://example.test/v1".into(),
                model: "test".into(),
                temperature: 0.0,
                attempts: 1,
                base_delay: Duration::from_millis(1),
                factor: 1.0,
                request_timeout: REQUEST_TIMEOUT,
            },
            transport.clone(),
        );
        let error = crawl4rs_async::timeout(Duration::from_secs(5), llm.complete("hello"))
            .await
            .expect("the client must enforce its own request timeout")
            .unwrap_err();
        assert!(transport.0.load(Ordering::Relaxed));
        assert_eq!(error.to_string(), "llm request timed out after 0.25s");
    }
}
