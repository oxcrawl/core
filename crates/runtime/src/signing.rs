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
    let tls_names = [
        "OXCRAWL_SIGNER_CA_DER",
        "OXCRAWL_SIGNER_CLIENT_CERT_DER",
        "OXCRAWL_SIGNER_CLIENT_KEY_DER",
        "OXCRAWL_SIGNER_MTLS_REQUIRED",
    ];
    if !names
        .iter()
        .chain(tls_names.iter())
        .any(|name| std::env::var_os(name).is_some())
    {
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
        || format!("{}/", identity.origin().ascii_serialization()) != values[3]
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
    let tls_values = tls_names.map(|name| match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid signer TLS configuration",
        )),
    });
    let [ca, cert, key, required] = tls_values;
    let (ca, cert, key, required) = (ca?, cert?, key?, required?);
    let transport = match signer_tls(
        ca.as_deref(),
        cert.as_deref(),
        key.as_deref(),
        required.as_deref(),
    )? {
        Some(config) => Arc::new(UringEngine::spawn_with_tls(1, false, config)?),
        None => transport,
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

fn signer_tls(
    ca: Option<&str>,
    cert: Option<&str>,
    key: Option<&str>,
    required: Option<&str>,
) -> io::Result<Option<Arc<rustls::ClientConfig>>> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid signer TLS configuration",
        )
    };
    let required = match required {
        None | Some("0") => false,
        Some("1") => true,
        _ => return Err(invalid()),
    };
    let identity = match (cert, key) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) if !required => None,
        _ => return Err(invalid()),
    };
    match ca {
        Some(ca) => broker_tls(ca, identity).map(Some),
        None if identity.is_none() => Ok(None),
        None => Err(invalid()),
    }
}

fn broker_tls(
    encoded: &str,
    identity: Option<(&str, &str)>,
) -> io::Result<Arc<rustls::ClientConfig>> {
    // Configuration is bounded before decoding; no files, DNS or new transport
    // backend are involved. The private key belongs only to this broker engine.
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid signer TLS configuration",
        )
    };
    let decode = |encoded: &str, limit: usize| {
        if encoded.is_empty() || encoded.len() > limit {
            return Err(invalid());
        }
        STANDARD.decode(encoded).map_err(|_| invalid())
    };
    if encoded.len() > 8192 {
        return Err(invalid());
    }
    let der = STANDARD.decode(encoded).map_err(|_| invalid())?;
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(der))
        .map_err(|_| invalid())?;
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| invalid())?
    .with_root_certificates(roots);
    let config = match identity {
        Some((cert, key)) => {
            let cert = rustls::pki_types::CertificateDer::from(decode(cert, 8192)?);
            let key = rustls::pki_types::PrivateKeyDer::try_from(decode(key, 8192)?)
                .map_err(|_| invalid())?;
            builder
                .with_client_auth_cert(vec![cert], key)
                .map_err(|_| invalid())?
        }
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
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
        self.request(signature_base, None, "probe").await
    }
    async fn sign_directory(&self, base: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
        self.request(base, None, "directory").await
    }
    async fn sign_bundle(
        &self,
        base: Vec<u8>,
        lease: Option<SigningLease>,
    ) -> Result<crawl4rs_core::web_bot_auth::SignatureBundle, CrawlError> {
        let lease =
            lease.ok_or_else(|| CrawlError::fetch("regional signing requires delivery lease"))?;
        // Keep the existing RPC path for compatibility with v3 workers and routing.
        let raw = self.request(base, Some(lease), "sign-v3").await?;
        crawl4rs_core::run_cpu(move || serde_json::from_slice(&raw))
            .await
            .map_err(|_| CrawlError::fetch("invalid regional signature bundle"))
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
        self.request(signature_base, Some(lease), "sign").await
    }
}

impl RegionalSigner {
    async fn request(
        &self,
        signature_base: Vec<u8>,
        lease: Option<SigningLease>,
        profile: &str,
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
        let endpoint = format!(
            "{}/v1/{profile}",
            self.endpoint
                .strip_suffix("/v1/sign")
                .ok_or_else(|| CrawlError::fetch("invalid signing endpoint"))?
        );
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
            .map_err(|_| CrawlError::Signing("regional signer unavailable".into()))?;
        if page.status == 503 {
            return Err(CrawlError::SignerUnavailable);
        }
        if page.status != 200 {
            return Err(CrawlError::Signing(format!(
                "regional signer returned HTTP {}",
                page.status
            )));
        }
        if page.truncated
            || (if profile == "sign-v3" {
                page.body.len() > 2048
            } else {
                page.body.len() != 64
            })
        {
            return Err(CrawlError::Signing(
                "regional signer returned an invalid signature size".into(),
            ));
        }
        Ok(page.body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};

    #[test]
    fn pinned_broker_ca_rejects_invalid_or_unbounded_material() {
        for input in ["not base64".to_string(), "AA==".into(), "A".repeat(8193)] {
            assert!(super::broker_tls(&input, None).is_err());
        }
        assert!(
            super::broker_tls(
                &base64::Engine::encode(
                    &base64::engine::general_purpose::STANDARD,
                    include_bytes!("../../core/src/timestamp/digicert-root-g4.der")
                ),
                None
            )
            .is_ok()
        );
    }

    #[test]
    fn required_mtls_never_falls_back_to_anonymous_tls() {
        assert!(signer_tls(None, None, None, None).unwrap().is_none());
        for (ca, cert, key, required) in [
            (None, None, None, Some("1")),
            (None, Some("AA=="), Some("AA=="), None),
            (Some("AA=="), Some("AA=="), None, None),
            (Some("AA=="), None, Some("AA=="), None),
            (None, None, None, Some("true")),
        ] {
            assert!(signer_tls(ca, cert, key, required).is_err());
        }
    }

    fn fixture() -> (String, Arc<rustls::ServerConfig>, String, String) {
        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        let ca = rcgen::CertifiedIssuer::self_signed(params, rcgen::KeyPair::generate().unwrap())
            .unwrap();
        let leaf = |name: &str, usage| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec![name.to_string()]).unwrap();
            params.extended_key_usages = vec![usage];
            (params.signed_by(&key, &ca).unwrap(), key)
        };
        let (server_cert, server_key) =
            leaf("core-signer", rcgen::ExtendedKeyUsagePurpose::ServerAuth);
        let (client_cert, client_key) =
            leaf("core-worker", rcgen::ExtendedKeyUsagePurpose::ClientAuth);
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.der().clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .unwrap();
        let server = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![server_cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server_key.serialize_der())),
            )
            .unwrap();
        (
            STANDARD.encode(ca.der()),
            Arc::new(server),
            STANDARD.encode(client_cert.der()),
            STANDARD.encode(client_key.serialize_der()),
        )
    }

    // Exercise TLS itself entirely in memory: these fixtures add no production
    // sockets and do not require the actual container's mandatory ring probes.
    fn handshake(
        client: Arc<rustls::ClientConfig>,
        server: Arc<rustls::ServerConfig>,
        name: &'static str,
    ) -> Result<(), rustls::Error> {
        let mut client =
            rustls::ClientConnection::new(client, ServerName::try_from(name).unwrap())?;
        let mut server = rustls::ServerConnection::new(server)?;
        for _ in 0..16 {
            let mut wire = Vec::new();
            client.write_tls(&mut wire).unwrap();
            server.read_tls(&mut std::io::Cursor::new(wire)).unwrap();
            server.process_new_packets()?;
            let mut wire = Vec::new();
            server.write_tls(&mut wire).unwrap();
            client.read_tls(&mut std::io::Cursor::new(wire)).unwrap();
            client.process_new_packets()?;
            if !client.is_handshaking() && !server.is_handshaking() {
                assert!(!server.peer_certificates().unwrap().is_empty());
                return Ok(());
            }
        }
        panic!("fixture handshake did not finish within its round limit");
    }

    #[test]
    fn broker_mtls_authenticates_both_peers() {
        let (ca, server, cert, key) = fixture();
        let client = signer_tls(Some(&ca), Some(&cert), Some(&key), Some("1"))
            .unwrap()
            .unwrap();
        assert!(handshake(client.clone(), server.clone(), "core-signer").is_ok());
        assert!(handshake(client, server.clone(), "other-signer").is_err());
        let anonymous = signer_tls(Some(&ca), None, None, None).unwrap().unwrap();
        assert!(handshake(anonymous, server.clone(), "core-signer").is_err());
        let (_, _, other_cert, other_key) = fixture();
        let untrusted = signer_tls(Some(&ca), Some(&other_cert), Some(&other_key), Some("1"))
            .unwrap()
            .unwrap();
        assert!(handshake(untrusted, server, "core-signer").is_err());
        assert!(signer_tls(Some(&ca), Some(&cert), Some(&other_key), Some("1")).is_err());
        for bad in ["not base64".to_string(), "AA==".into(), "A".repeat(8193)] {
            assert!(signer_tls(Some(&ca), Some(&bad), Some(&key), Some("1")).is_err());
            assert!(signer_tls(Some(&ca), Some(&cert), Some(&bad), Some("1")).is_err());
        }
    }
}
