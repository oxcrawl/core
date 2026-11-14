//! Client for a regional, separately operated signer. Transport remains on the existing ring.
use crate::UringEngine;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use crawl4rs_core::{
    CrawlError, FetchRequest, Fetcher,
    request_signing::{RequestSigner, SigningLease},
};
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
        || endpoint.path() != "/v1/sign"
        || identity.scheme() != "https"
        || identity.origin().ascii_serialization() + "/" != values[3]
        || !safe(&values[2])
        || !safe(&values[3])
        || !(43..=4096).contains(&values[1].len())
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
    // A private broker CA is scoped to its own engine. Never add it to crawler,
    // KMS, credential or other internal HTTP trust stores.
    let transport = match std::env::var("OXCRAWL_SIGNER_CA_DER") {
        Ok(encoded) => Arc::new(UringEngine::spawn_with_tls(
            1,
            false,
            broker_tls(&encoded)?,
        )?),
        Err(std::env::VarError::NotPresent) => transport,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid broker CA",
            ));
        }
    };
    Ok(Some(Arc::new(RegionalSigner {
        transport,
        endpoint: endpoint.to_string(),
        token: values[1].clone(),
        key_id: values[2].clone(),
        identity: values[3].clone(),
        public_key,
    })))
}

fn broker_tls(encoded: &str) -> io::Result<Arc<rustls::ClientConfig>> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid pinned broker CA");
    if encoded.len() > 8192 {
        return Err(invalid());
    }
    let der = STANDARD.decode(encoded).map_err(|_| invalid())?;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(der))
        .map_err(|_| invalid())?;
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| invalid())?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(Arc::new(config))
}

#[cfg(test)]
mod tests {
    #[test]
    fn pinned_broker_ca_rejects_invalid_or_unbounded_material() {
        for input in ["not base64".to_string(), "AA==".into(), "A".repeat(8193)] {
            assert!(super::broker_tls(&input).is_err());
        }
        assert!(
            super::broker_tls(&base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                include_bytes!("../../core/src/timestamp/digicert-root-g4.der")
            ))
            .is_ok()
        );
    }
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
        if signature_base.len() != b"oxcrawl-key-probe-v1\0".len() + 32
            || !signature_base.starts_with(b"oxcrawl-key-probe-v1\0")
        {
            return Err(CrawlError::fetch(
                "regional signing requires a delivery lease",
            ));
        }
        self.request(signature_base, None, true).await
    }
    fn persists_audit(&self) -> bool {
        true
    }
    async fn sign_for_request(
        &self,
        signature_base: Vec<u8>,
        lease: Option<SigningLease>,
    ) -> Result<Vec<u8>, CrawlError> {
        let lease =
            lease.ok_or_else(|| CrawlError::fetch("regional signing requires a delivery lease"))?;
        self.request(signature_base, Some(lease), false).await
    }
}

impl RegionalSigner {
    async fn request(
        &self,
        signature_base: Vec<u8>,
        lease: Option<SigningLease>,
        probe: bool,
    ) -> Result<Vec<u8>, CrawlError> {
        if signature_base.len() > 4096 {
            return Err(CrawlError::fetch("signature base too large"));
        }
        let body = crawl4rs_core::run_cpu(move || {
            serde_json::to_vec(&serde_json::json!({
                "signature_base": STANDARD.encode(signature_base), "lease": lease,
            }))
        })
        .await
        .map_err(|_| CrawlError::fetch("signer request encoding failed"))?;
        let endpoint = if probe {
            self.endpoint.strip_suffix("/v1/sign").unwrap().to_string() + "/v1/probe"
        } else {
            self.endpoint.clone()
        };
        let page = self
            .transport
            .fetch(FetchRequest {
                url: endpoint,
                method: "POST".into(),
                body,
                headers: vec![
                    ("authorization".into(), format!("Bearer {}", self.token)),
                    ("content-type".into(), "application/json".into()),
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
