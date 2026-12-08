//! Optional OCR/legacy-document service, using the probed io_uring transport.
use async_trait::async_trait;
use base64::Engine;
use crawl4rs_core::{BuiltinDocumentParser, CrawlError, DocumentParser, FetchRequest, Fetcher};
use std::sync::Arc;
use std::time::Duration;

pub fn parser_from_env(transport: Arc<dyn Fetcher>) -> std::io::Result<Arc<dyn DocumentParser>> {
    let Some(endpoint) = std::env::var_os("CRAWL4RS_DOCUMENT_PARSER_URL") else {
        return Ok(Arc::new(BuiltinDocumentParser));
    };
    let endpoint = endpoint
        .into_string()
        .map_err(|_| std::io::Error::other("invalid document parser URL"))?;
    let url = url::Url::parse(&endpoint).map_err(std::io::Error::other)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(std::io::Error::other(
            "document parser URL must be HTTP(S) without credentials",
        ));
    }
    Ok(Arc::new(RemoteParser {
        transport,
        endpoint,
        token: std::env::var("CRAWL4RS_DOCUMENT_PARSER_TOKEN").unwrap_or_default(),
        slots: crawl4rs_async::sync::Semaphore::new(4),
    }))
}

struct RemoteParser {
    transport: Arc<dyn Fetcher>,
    endpoint: String,
    token: String,
    slots: crawl4rs_async::sync::Semaphore,
}

#[async_trait]
impl DocumentParser for RemoteParser {
    async fn parse(
        &self,
        bytes: Vec<u8>,
        content_type: String,
        name: String,
    ) -> Result<String, CrawlError> {
        if bytes.len() > 10 * 1024 * 1024 {
            return Err(CrawlError::Other("document exceeds 10MB limit".into()));
        }
        let kind = crawl4rs_core::sniff_document(&bytes, &content_type, &name);
        // Native supported formats remain local. A configured service supplies OCR and legacy Office.
        if !matches!(kind, "pdf" | "image" | "legacy_office") {
            return BuiltinDocumentParser.parse(bytes, content_type, name).await;
        }
        if kind == "pdf" {
            let candidate = BuiltinDocumentParser
                .parse(bytes.clone(), content_type.clone(), name.clone())
                .await;
            match candidate {
                Ok(text) => return Ok(text),
                Err(error) if error.to_string().contains("OCR unavailable") => {}
                Err(error) => return Err(error),
            }
        }
        let _permit = self
            .slots
            .acquire()
            .await
            .map_err(|_| CrawlError::Other("document parser closed".into()))?;
        let body = crawl4rs_core::run_cpu(move || {
            serde_json::to_vec(&serde_json::json!({
                "content_type": content_type, "name": name,
                "bytes": base64::engine::general_purpose::STANDARD.encode(&bytes),
            }))
        })
        .await
        .map_err(|error| CrawlError::Other(error.to_string()))?;
        let mut headers = vec![("content-type".into(), "application/json".into())];
        if !self.token.is_empty() {
            headers.push(("authorization".into(), format!("Bearer {}", self.token)));
        }
        let response = crawl4rs_async::timeout(
            Duration::from_secs(60),
            self.transport.fetch(FetchRequest {
                url: self.endpoint.clone(),
                method: "POST".into(),
                body,
                headers,
                follow_redirects: false,
                timeout: Duration::from_secs(60),
                ..Default::default()
            }),
        )
        .await
        .map_err(|_| CrawlError::Other("document parser timeout".into()))??;
        if !(200..300).contains(&response.status)
            || response.truncated
            || response.body.len() > 8 * 1024 * 1024
        {
            return Err(CrawlError::Other(format!(
                "document parser failed or exceeded output limit (HTTP {})",
                response.status
            )));
        }
        crawl4rs_core::run_cpu(move || {
            let value: serde_json::Value = serde_json::from_slice(&response.body)
                .map_err(|error| CrawlError::Other(error.to_string()))?;
            value["markdown"]
                .as_str()
                .filter(|text| !text.trim().is_empty())
                .map(str::to_owned)
                .ok_or_else(|| CrawlError::Other("document parser returned no markdown".into()))
        })
        .await
    }
}
