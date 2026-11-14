//! Client for a regional, separately operated signer. Transport remains on the existing ring.
use crate::UringEngine;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, request_signing::RequestSigner};
use std::{io, sync::Arc, time::Duration};

struct RegionalSigner {
    transport: Arc<UringEngine>,
    endpoint: String,
    token: String,
    key_id: String,
    identity: String,
    public_key: Vec<u8>,
}

pub(crate) fn from_env(transport: Arc<UringEngine>) -> io::Result<Option<Arc<dyn RequestSigner>>> {
    let names = [
        "OXCRAWL_SIGNER_URL",
        "OXCRAWL_SIGNER_TOKEN",
        "OXCRAWL_SIGNER_KEY_ID",
        "OXCRAWL_SIGNER_IDENTITY",
        "OXCRAWL_SIGNER_PUBLIC_KEY",
    ];
    if !names.iter().any(|name| std::env::var_os(name).is_some()) {
        return Ok(None);
    }
    let values = names
        .iter()
        .map(|name| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("missing or invalid {name}"),
                    )
                })
        })
        .collect::<io::Result<Vec<_>>>()?;
    let endpoint = url::Url::parse(&values[0])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid signer URL"))?;
    let identity = url::Url::parse(&values[3])
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid signer identity"))?;
    let safe = |v: &str| {
        !v.is_empty()
            && v.len() <= 512
            && v.bytes()
                .all(|b| (0x21..=0x7e).contains(&b) && b != b'"' && b != b'\\')
    };
    if endpoint.scheme() != "https"
        || endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.fragment().is_some()
        || endpoint.query().is_some()
        || identity.scheme() != "https"
        || identity.origin().ascii_serialization() + "/" != values[3]
        || !safe(&values[2])
        || !safe(&values[3])
        || values[1].len() > 4096
        || !values[1].bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid regional signer configuration",
        ));
    }
    let public_key = STANDARD
        .decode(&values[4])
        .ok()
        .filter(|key| key.len() == 32)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "signer public key must be a base64 Ed25519 public key",
            )
        })?;
    Ok(Some(Arc::new(RegionalSigner {
        transport,
        endpoint: endpoint.to_string(),
        token: values[1].clone(),
        key_id: values[2].clone(),
        identity: values[3].clone(),
        public_key,
    })))
}
#[async_trait]
impl RequestSigner for RegionalSigner {
    fn key_id(&self) -> &str {
        &self.key_id
    }
    fn identity(&self) -> &str {
        &self.identity
    }
    fn public_key(&self) -> &[u8] {
        &self.public_key
    }
    async fn sign(&self, signature_base: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
        if signature_base.len() > 16384 {
            return Err(CrawlError::fetch("signature base too large"));
        }
        let page = self
            .transport
            .fetch(FetchRequest {
                url: self.endpoint.clone(),
                method: "POST".into(),
                body: signature_base,
                headers: vec![
                    ("authorization".into(), format!("Bearer {}", self.token)),
                    (
                        "content-type".into(),
                        "application/oxcrawl-signature-base".into(),
                    ),
                    ("oxcrawl-signing-key".into(), self.key_id.clone()),
                ],
                timeout: Duration::from_secs(5),
                follow_redirects: false,
                ..Default::default()
            })
            .await
            .map_err(|_| CrawlError::fetch("regional signer unavailable"))?;
        if page.status != 200 || page.truncated || page.body.len() != 64 {
            return Err(CrawlError::fetch(
                "regional signer rejected request or returned invalid signature size",
            ));
        }
        Ok(page.body)
    }
}
