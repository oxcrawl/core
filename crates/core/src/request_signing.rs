//! RFC 9421 constrained crawler profile. No network, file I/O or key discovery.
//! Signatures authenticate authorizations, not delivery or the identity of a replayer.
use crate::{CrawlError, FetchRequest};
use async_trait::async_trait;
use aws_lc_rs::{
    digest, rand,
    signature::{self, KeyPair},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    future::Future,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const TAG: &str = "oxcrawl-request-v1";
const MAX_LIFETIME: u64 = 60;
const SKEW: u64 = 30;
const FIELDS: &str = "\"@method\" \"@target-uri\" \"content-digest\" \"oxcrawl-request-id\" \"oxcrawl-signer\" \"oxcrawl-signature-version\"";

fn error(message: &str) -> CrawlError {
    CrawlError::fetch(message)
}
fn hash(bytes: &[u8]) -> String {
    STANDARD.encode(digest::digest(&digest::SHA256, bytes).as_ref())
}
fn quoted_safe(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && value
            .bytes()
            .all(|b| (0x21..=0x7e).contains(&b) && b != b'"' && b != b'\\')
}
fn header<'a>(headers: &'a [(String, String)], name: &str) -> Result<&'a str, CrawlError> {
    let mut values = headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case(name));
    let value = values
        .next()
        .ok_or_else(|| error("missing signed header"))?
        .1
        .as_str();
    if values.next().is_some() || value.contains(['\r', '\n']) || value.len() > 4096 {
        return Err(error("ambiguous signed header"));
    }
    Ok(value.trim_matches([' ', '\t']))
}
pub fn reserved_header(name: &str) -> bool {
    [
        "signature",
        "signature-input",
        "content-digest",
        "oxcrawl-request-id",
        "oxcrawl-signer",
        "oxcrawl-signature-version",
    ]
    .iter()
    .any(|n| name.eq_ignore_ascii_case(n))
}
fn target(raw: &str) -> Result<url::Url, CrawlError> {
    if raw.len() > 8192 {
        return Err(error("signed URL too long"));
    }
    let mut url = url::Url::parse(raw).map_err(|_| error("invalid signed URL"))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(error(
            "signed crawling requires HTTPS without URL credentials",
        ));
    }
    url.set_fragment(None);
    Ok(url)
}
fn parameters(created: u64, expires: u64, nonce: &str, keyid: &str, content_type: bool) -> String {
    let extra = if content_type {
        " \"content-type\""
    } else {
        ""
    };
    format!(
        "({FIELDS}{extra});created={created};expires={expires};nonce=\"{nonce}\";keyid=\"{keyid}\";alg=\"ed25519\";tag=\"{TAG}\""
    )
}
fn base(
    method: &str,
    uri: &str,
    headers: &[(String, String)],
    params: &str,
    content_type: bool,
) -> Result<String, CrawlError> {
    if method.is_empty()
        || method.len() > 32
        || !method.bytes().all(|b| b.is_ascii_uppercase() || b == b'-')
    {
        return Err(error("unsupported signed method"));
    }
    let mut result = format!("\"@method\": {method}\n\"@target-uri\": {uri}");
    for name in [
        "content-digest",
        "oxcrawl-request-id",
        "oxcrawl-signer",
        "oxcrawl-signature-version",
    ] {
        result.push_str(&format!("\n\"{name}\": {}", header(headers, name)?));
    }
    if content_type {
        result.push_str(&format!(
            "\n\"content-type\": {}",
            header(headers, "content-type")?
        ));
    }
    result.push_str(&format!("\n\"@signature-params\": {params}"));
    Ok(result)
}

/// Implement in a dedicated signer for production. The caller verifies every returned signature.
#[async_trait]
pub trait RequestSigner: Send + Sync {
    fn key_id(&self) -> &str;
    fn identity(&self) -> &str;
    fn public_key(&self) -> &[u8];
    async fn sign(&self, signature_base: Vec<u8>) -> Result<Vec<u8>, CrawlError>;
}

/// Prove availability and public-key pinning without issuing any crawl request.
pub async fn verify_signer_key(signer: Arc<dyn RequestSigner>) -> Result<(), CrawlError> {
    let mut random = [0u8; 32];
    rand::fill(&mut random).map_err(|_| error("signer probe random source failed"))?;
    let mut challenge = b"oxcrawl-key-probe-v1\0".to_vec();
    challenge.extend_from_slice(&random);
    let signature = signer.sign(challenge.clone()).await?;
    let public = signer.public_key().to_vec();
    crate::run_cpu(move || {
        signature::UnparsedPublicKey::new(&signature::ED25519, public)
            .verify(&challenge, &signature)
            .map_err(|_| error("signer public key probe failed"))
    })
    .await
}

/// Software implementation for explicitly trusted hosts and tests; do not log or export the seed.
pub struct Ed25519Signer {
    key: Arc<signature::Ed25519KeyPair>,
    key_id: String,
    identity: String,
}
impl Ed25519Signer {
    pub fn from_seed(seed: &[u8], key_id: String, identity: String) -> Result<Self, CrawlError> {
        if seed.len() != 32 || !quoted_safe(&key_id) {
            return Err(error("invalid signing key configuration"));
        }
        let url = target(&identity)?;
        if url.as_str() != identity || url.path() != "/" || url.query().is_some() {
            return Err(error(
                "signer identity must be a canonical HTTPS origin ending in /",
            ));
        }
        let key = signature::Ed25519KeyPair::from_seed_unchecked(seed)
            .map_err(|_| error("invalid Ed25519 seed"))?;
        Ok(Self {
            key: Arc::new(key),
            key_id,
            identity,
        })
    }
}
#[async_trait]
impl RequestSigner for Ed25519Signer {
    fn key_id(&self) -> &str {
        &self.key_id
    }
    fn identity(&self) -> &str {
        &self.identity
    }
    fn public_key(&self) -> &[u8] {
        self.key.public_key().as_ref()
    }
    async fn sign(&self, bytes: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
        let key = self.key.clone();
        Ok(crate::run_cpu(move || key.sign(&bytes).as_ref().to_vec()).await)
    }
}

/// This records authorization before enqueue, never claims delivery. No URL path/body/credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestAuthorization {
    pub request_id: String,
    pub origin: String,
    pub method: String,
    pub created: u64,
    pub expires: u64,
    pub key_id: String,
    pub signer: String,
    pub signature_input: String,
    pub signature: String,
    pub signature_base_sha256: String,
    #[serde(default)]
    pub content_digest: String,
    #[serde(default)]
    pub content_type: Option<String>,
}
#[async_trait]
pub trait RequestAudit: Send + Sync {
    /// Must commit durably with the execution lease fenced atomically; errors prevent sending.
    async fn authorize(&self, record: RequestAuthorization) -> Result<(), CrawlError>;
}

tokio::task_local! { static AUDIT: Arc<dyn RequestAudit>; }
pub fn current_request_audit() -> Option<Arc<dyn RequestAudit>> {
    AUDIT.try_with(Clone::clone).ok()
}
pub async fn inherit_request_audit<T>(
    audit: Option<Arc<dyn RequestAudit>>,
    future: impl Future<Output = T>,
) -> T {
    match audit {
        Some(audit) => AUDIT.scope(audit, future).await,
        None => future.await,
    }
}
pub async fn with_request_audit<T>(
    audit: Arc<dyn RequestAudit>,
    future: impl Future<Output = T>,
) -> T {
    AUDIT.scope(audit, future).await
}
#[derive(Clone)]
pub struct SigningContext {
    pub signer: Arc<dyn RequestSigner>,
    pub audit: Arc<dyn RequestAudit>,
}
impl fmt::Debug for SigningContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SigningContext([redacted])")
    }
}
impl SigningContext {
    pub fn current(signer: Arc<dyn RequestSigner>) -> Result<Self, CrawlError> {
        let audit = AUDIT
            .try_with(Clone::clone)
            .map_err(|_| error("signed crawling requires a durable request audit scope"))?;
        Ok(Self { signer, audit })
    }
    /// Each call creates a fresh authorization. Never return/reuse an old signature on retry.
    pub async fn prepare(&self, mut req: FetchRequest) -> Result<FetchRequest, CrawlError> {
        if req.proxy.is_some() {
            return Err(error(
                "signed fixed-egress requests forbid caller-selected proxies",
            ));
        }
        if req.headers.len() > 120 || req.body.len() > crate::MAX_BODY_BYTES {
            return Err(error("signed request exceeds profile limits"));
        }
        if req.headers.iter().any(|(k, _)| {
            reserved_header(k)
                || k.eq_ignore_ascii_case("host")
                || k.eq_ignore_ascii_case("content-length")
                || k.eq_ignore_ascii_case("transfer-encoding")
        }) {
            return Err(error("caller supplied a reserved signing/framing header"));
        }
        let url = target(&req.url)?;
        req.url = url.to_string();
        if req.method.is_empty() {
            req.method = "GET".into();
        }
        let keyid = self.signer.key_id().to_string();
        let identity = self.signer.identity().to_string();
        if !quoted_safe(&keyid)
            || !quoted_safe(&identity)
            || target(&identity)?.origin().ascii_serialization() + "/" != identity
        {
            return Err(error("invalid signer identity"));
        }
        let created = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| error("invalid signing clock"))?
            .as_secs();
        let mut random = [0u8; 32];
        rand::fill(&mut random).map_err(|_| error("signing random source failed"))?;
        let nonce = STANDARD.encode(random);
        // Independent random request identity, not derived from URL or tenant.
        rand::fill(&mut random).map_err(|_| error("signing random source failed"))?;
        let request_id = random
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let body = std::mem::take(&mut req.body);
        let (body, body_hash) = crate::run_cpu(move || {
            let h = hash(&body);
            (body, h)
        })
        .await;
        req.body = body;
        req.headers.extend([
            ("content-digest".into(), format!("sha-256=:{body_hash}:")),
            ("oxcrawl-request-id".into(), request_id.clone()),
            ("oxcrawl-signer".into(), identity.clone()),
            ("oxcrawl-signature-version".into(), "1".into()),
        ]);
        let content_type = req
            .headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        let expires = created
            .checked_add(MAX_LIFETIME)
            .ok_or_else(|| error("invalid signing clock"))?;
        let params = parameters(created, expires, &nonce, &keyid, content_type);
        let bytes = base(&req.method, &req.url, &req.headers, &params, content_type)?.into_bytes();
        let sig = self.signer.sign(bytes.clone()).await?;
        let key = self.signer.public_key().to_vec();
        let evidence_hash = crate::run_cpu(move || {
            signature::UnparsedPublicKey::new(&signature::ED25519, key)
                .verify(&bytes, &sig)
                .map_err(|_| error("signer returned an invalid signature"))?;
            Ok::<_, CrawlError>((hash(&bytes), STANDARD.encode(sig)))
        })
        .await?;
        let signature_input = format!("crawl={params}");
        let signature = format!("crawl=:{}:", evidence_hash.1);
        self.audit
            .authorize(RequestAuthorization {
                request_id,
                origin: url.origin().ascii_serialization(),
                method: req.method.clone(),
                created,
                expires,
                key_id: keyid,
                signer: identity,
                signature_input: signature_input.clone(),
                signature: signature.clone(),
                signature_base_sha256: evidence_hash.0,
                content_digest: header(&req.headers, "content-digest")?.to_string(),
                content_type: if content_type {
                    Some(header(&req.headers, "content-type")?.to_string())
                } else {
                    None
                },
            })
            .await?;
        // A queued/slow signer must not cause an already-expired authorization to be sent.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| error("invalid signing clock"))?
            .as_secs();
        if now.saturating_sub(created) > 10 || now < created {
            return Err(error("signature expired before enqueue"));
        }
        req.headers.extend([
            ("signature-input".into(), signature_input),
            ("signature".into(), signature),
        ]);
        req.prefetch = false;
        Ok(req)
    }
}

/// Search a retained commitment without retaining a sensitive plaintext URL.
/// A match is evidence about signed content, never delivery or the identity of a replayer.
pub fn authorization_matches_target(
    record: &RequestAuthorization,
    candidate: &str,
) -> Result<bool, CrawlError> {
    let uri = target(candidate)?;
    let mut headers = vec![
        ("content-digest".into(), record.content_digest.clone()),
        ("oxcrawl-request-id".into(), record.request_id.clone()),
        ("oxcrawl-signer".into(), record.signer.clone()),
        ("oxcrawl-signature-version".into(), "1".into()),
    ];
    if let Some(content_type) = &record.content_type {
        headers.push(("content-type".into(), content_type.clone()));
    }
    let params = record
        .signature_input
        .strip_prefix("crawl=")
        .ok_or_else(|| error("invalid authorization profile"))?;
    Ok(hash(
        base(
            &record.method,
            uri.as_str(),
            &headers,
            params,
            record.content_type.is_some(),
        )?
        .as_bytes(),
    ) == record.signature_base_sha256)
}

/// Recheck immediately before serialization/continuation, after any transport queue wait.
pub fn check_send_window(headers: &[(String, String)]) -> Result<(), CrawlError> {
    if !headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("signature-input"))
    {
        return Ok(());
    }
    let input = header(headers, "signature-input")?;
    let created = input
        .split_once(";created=")
        .and_then(|(_, rest)| rest.split_once(';'))
        .and_then(|(value, _)| value.parse::<u64>().ok())
        .ok_or_else(|| error("invalid queued signature time"))?;
    let expires = input
        .split_once(";expires=")
        .and_then(|(_, rest)| rest.split_once(';'))
        .and_then(|(value, _)| value.parse::<u64>().ok())
        .ok_or_else(|| error("invalid queued signature time"))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("invalid sending clock"))?
        .as_secs();
    if now < created || now > expires || expires.checked_sub(created) != Some(MAX_LIFETIME) {
        return Err(error("queued signature is no longer valid for sending"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedRequest {
    pub request_id: String,
    pub nonce: String,
    pub created: u64,
    pub expires: u64,
}
/// Public key and identity MUST come from the verifier's trusted configuration, never the request.
/// `now=None` performs historical cryptographic verification, not a freshness/delivery assertion.
/// Live callers must additionally atomically consume (trusted identity, nonce) until expires+30.
pub fn verify_request(
    method: &str,
    uri: &str,
    headers: &[(String, String)],
    body: &[u8],
    trusted_identity: &str,
    trusted_key_id: &str,
    public_key: &[u8],
    now: Option<u64>,
) -> Result<VerifiedRequest, CrawlError> {
    if headers.len() > 128
        || body.len() > crate::MAX_BODY_BYTES
        || headers
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>()
            > 65536
    {
        return Err(error("verification input exceeds limits"));
    }
    if !quoted_safe(trusted_key_id)
        || header(headers, "oxcrawl-signer")? != trusted_identity
        || header(headers, "oxcrawl-signature-version")? != "1"
    {
        return Err(error("untrusted signer or profile"));
    }
    let input = header(headers, "signature-input")?;
    let fields = if headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-type"))
    {
        format!("({FIELDS} \"content-type\")")
    } else {
        format!("({FIELDS})")
    };
    let prefix = format!("crawl={fields};created=");
    let rest = input
        .strip_prefix(&prefix)
        .ok_or_else(|| error("unsupported signature profile"))?;
    let (created, rest) = rest
        .split_once(";expires=")
        .ok_or_else(|| error("invalid signature time"))?;
    let (expires, rest) = rest
        .split_once(";nonce=\"")
        .ok_or_else(|| error("missing nonce"))?;
    let (nonce, _) = rest.split_once('"').ok_or_else(|| error("invalid nonce"))?;
    let created: u64 = created.parse().map_err(|_| error("invalid created"))?;
    let expires: u64 = expires.parse().map_err(|_| error("invalid expires"))?;
    if expires.checked_sub(created) != Some(MAX_LIFETIME)
        || STANDARD
            .decode(nonce)
            .map_err(|_| error("invalid nonce"))?
            .len()
            != 32
    {
        return Err(error("invalid signature lifetime or nonce"));
    }
    let request_id = header(headers, "oxcrawl-request-id")?;
    if request_id.len() != 64
        || !request_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(error("invalid request identity"));
    }
    let params = parameters(
        created,
        expires,
        nonce,
        trusted_key_id,
        fields.contains("\"content-type\""),
    );
    if input != format!("crawl={params}") {
        return Err(error("unexpected signature parameters"));
    }
    if let Some(now) = now {
        if created > now.saturating_add(SKEW) || now > expires.saturating_add(SKEW) {
            return Err(error("stale or future signature"));
        }
    }
    if header(headers, "content-digest")? != format!("sha-256=:{}:", hash(body)) {
        return Err(error("content digest mismatch"));
    }
    let signature = header(headers, "signature")?
        .strip_prefix("crawl=:")
        .and_then(|s| s.strip_suffix(':'))
        .ok_or_else(|| error("invalid signature encoding"))?;
    let signature = STANDARD
        .decode(signature)
        .map_err(|_| error("invalid signature encoding"))?;
    let uri = target(uri)?;
    let bytes = base(
        method,
        uri.as_str(),
        headers,
        &params,
        fields.contains("\"content-type\""),
    )?;
    signature::UnparsedPublicKey::new(&signature::ED25519, public_key)
        .verify(bytes.as_bytes(), &signature)
        .map_err(|_| error("signature verification failed"))?;
    Ok(VerifiedRequest {
        request_id: request_id.into(),
        nonce: nonce.into(),
        created,
        expires,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    #[derive(Default)]
    struct Audit(Mutex<Vec<RequestAuthorization>>);
    #[async_trait]
    impl RequestAudit for Audit {
        async fn authorize(&self, record: RequestAuthorization) -> Result<(), CrawlError> {
            self.0.lock().unwrap().push(record);
            Ok(())
        }
    }
    struct Deny;
    #[async_trait]
    impl RequestAudit for Deny {
        async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
            Err(error("lease lost"))
        }
    }
    fn signer() -> Arc<Ed25519Signer> {
        Arc::new(
            Ed25519Signer::from_seed(
                &[7; 32],
                "region-a-key-1".into(),
                "https://crawler.example/".into(),
            )
            .unwrap(),
        )
    }
    fn request() -> FetchRequest {
        FetchRequest {
            url: "https://example.com/a?b=%2F#fragment".into(),
            method: "POST".into(),
            body: vec![0, 128, 255, 1],
            headers: vec![("Content-Type".into(), "application/octet-stream".into())],
            ..Default::default()
        }
    }
    fn verify(
        req: &FetchRequest,
        key: &Ed25519Signer,
        now: Option<u64>,
    ) -> Result<VerifiedRequest, CrawlError> {
        verify_request(
            &req.method,
            &req.url,
            &req.headers,
            &req.body,
            key.identity(),
            key.key_id(),
            key.public_key(),
            now,
        )
    }
    #[tokio::test]
    async fn binary_body_roundtrip_history_and_fresh_attempts() {
        let key = signer();
        let audit = Arc::new(Audit::default());
        let ctx = SigningContext {
            signer: key.clone(),
            audit: audit.clone(),
        };
        let one = ctx.prepare(request()).await.unwrap();
        let two = ctx.prepare(request()).await.unwrap();
        let a = verify(&one, &key, None).unwrap();
        let b = verify(&two, &key, None).unwrap();
        assert_ne!(a.request_id, b.request_id);
        assert_ne!(a.nonce, b.nonce);
        assert!(!one.url.contains('#'));
        assert!(verify(&one, &key, Some(a.created)).is_ok());
        assert!(verify(&one, &key, Some(a.expires + 31)).is_err());
        assert!(verify(&one, &key, Some(a.created - 31)).is_err());
        assert!(verify(&one, &key, None).is_ok());
        let rows = audit.0.lock().unwrap();
        assert_eq!(rows.len(), 2);
        let json = serde_json::to_string(&rows[0]).unwrap();
        assert!(!json.contains("b=%2F"));
        assert!(authorization_matches_target(&rows[0], "https://example.com/a?b=%2F").unwrap());
        assert!(!authorization_matches_target(&rows[0], "https://example.com/a?b=%2f").unwrap());
        assert!(json.contains("application/octet-stream"));
        assert_eq!(rows[0].origin, "https://example.com");
    }
    #[tokio::test]
    async fn tampering_duplicate_headers_and_wrong_keys_fail() {
        let key = signer();
        let ctx = SigningContext {
            signer: key.clone(),
            audit: Arc::new(Audit::default()),
        };
        let original = ctx.prepare(request()).await.unwrap();
        for name in [
            "signature-input",
            "signature",
            "content-digest",
            "oxcrawl-request-id",
            "oxcrawl-signer",
            "oxcrawl-signature-version",
            "content-type",
        ] {
            let mut req = original.clone();
            req.headers
                .iter_mut()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .unwrap()
                .1
                .push('x');
            assert!(verify(&req, &key, None).is_err(), "{name}");
            let mut req = original.clone();
            let value = header(&req.headers, name).unwrap().to_string();
            req.headers.push((name.to_uppercase(), value));
            assert!(verify(&req, &key, None).is_err(), "duplicate {name}");
        }
        let mut req = original.clone();
        req.method = "GET".into();
        assert!(verify(&req, &key, None).is_err());
        let mut req = original.clone();
        req.url.push('x');
        assert!(verify(&req, &key, None).is_err());
        let mut req = original.clone();
        req.body[0] ^= 1;
        assert!(verify(&req, &key, None).is_err());
        let other =
            Ed25519Signer::from_seed(&[8; 32], key.key_id().into(), key.identity().into()).unwrap();
        assert!(verify(&original, &other, None).is_err());
    }
    #[tokio::test]
    async fn audit_failure_and_reserved_headers_fail_closed() {
        let ctx = SigningContext {
            signer: signer(),
            audit: Arc::new(Deny),
        };
        assert!(
            ctx.prepare(request())
                .await
                .unwrap_err()
                .to_string()
                .contains("lease lost")
        );
        for name in [
            "Signature",
            "signature-input",
            "content-digest",
            "Host",
            "Content-Length",
            "Transfer-Encoding",
        ] {
            let mut req = request();
            req.headers.push((name.into(), "forged".into()));
            assert!(ctx.prepare(req).await.is_err());
        }
        let mut req = request();
        req.url = "http://example.com/".into();
        assert!(ctx.prepare(req).await.is_err());
        let mut req = request();
        req.url = "https://user:password@example.com/".into();
        assert!(ctx.prepare(req).await.is_err());
        assert!(SigningContext::current(signer()).is_err());
    }

    #[tokio::test]
    async fn invalid_signer_output_never_reaches_the_audit_and_expired_queue_is_blocked() {
        struct Broken(Arc<Ed25519Signer>);
        #[async_trait]
        impl RequestSigner for Broken {
            fn key_id(&self) -> &str {
                self.0.key_id()
            }
            fn identity(&self) -> &str {
                self.0.identity()
            }
            fn public_key(&self) -> &[u8] {
                self.0.public_key()
            }
            async fn sign(&self, _: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
                Ok(vec![0; 64])
            }
        }
        let audit = Arc::new(Audit::default());
        let ctx = SigningContext {
            signer: Arc::new(Broken(signer())),
            audit: audit.clone(),
        };
        assert!(
            ctx.prepare(request())
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid signature")
        );
        assert!(audit.0.lock().unwrap().is_empty());
        let ctx = SigningContext {
            signer: signer(),
            audit,
        };
        let mut req = ctx.prepare(request()).await.unwrap();
        check_send_window(&req.headers).unwrap();
        let input = req
            .headers
            .iter_mut()
            .find(|(name, _)| name == "signature-input")
            .unwrap();
        let past = parameters(1, 61, &STANDARD.encode([0; 32]), "key", true);
        input.1 = format!("crawl={past}");
        assert!(check_send_window(&req.headers).is_err());
    }
    #[tokio::test]
    async fn rfc8032_ed25519_vector() {
        fn hex(s: &str) -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        let key = Ed25519Signer::from_seed(
            &hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"),
            "vector".into(),
            "https://crawler.example/".into(),
        )
        .unwrap();
        assert_eq!(
            key.public_key(),
            hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
        );
        assert_eq!(
            key.sign(vec![]).await.unwrap(),
            hex(
                "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
            )
        );
    }
    #[tokio::test]
    async fn audit_scope_is_explicit_and_captured() {
        let key = signer();
        let audit = Arc::new(Audit::default());
        let ctx = with_request_audit(audit.clone(), async {
            SigningContext::current(key).unwrap()
        })
        .await;
        tokio::spawn(async move {
            ctx.prepare(request()).await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(audit.0.lock().unwrap().len(), 1);
    }
}

/// Shared across every ingress replica that can accept the same target origin.
#[async_trait]
pub trait ReplayStore: Send + Sync {
    /// Atomically insert if absent, retain through `retain_until`, and fail closed on errors.
    /// Must not evict unexpired entries or lose them on restart/failover.
    async fn consume(
        &self,
        signer: &str,
        key_id: &str,
        nonce: &str,
        retain_until: u64,
    ) -> Result<bool, CrawlError>;
}

/// Optional website middleware entry point. Signature verification alone is NOT anti-replay.
/// Invoke before cache lookup/forwarding; pass only preconfigured trusted key material.
pub async fn verify_live_request(
    req: FetchRequest,
    trusted_identity: String,
    trusted_key_id: String,
    public_key: Vec<u8>,
    store: &dyn ReplayStore,
) -> Result<VerifiedRequest, CrawlError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("invalid verification clock"))?
        .as_secs();
    let identity = trusted_identity.clone();
    let key_id = trusted_key_id.clone();
    let verified = crate::run_cpu(move || {
        verify_request(
            &req.method,
            &req.url,
            &req.headers,
            &req.body,
            &identity,
            &key_id,
            &public_key,
            Some(now),
        )
    })
    .await?;
    if !store
        .consume(
            &trusted_identity,
            &trusted_key_id,
            &verified.nonce,
            verified.expires.saturating_add(SKEW),
        )
        .await?
    {
        return Err(error("replayed request authorization"));
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("invalid verification clock"))?
        .as_secs();
    if now > verified.expires.saturating_add(SKEW) {
        return Err(error("authorization expired during verification"));
    }
    Ok(verified)
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    use std::{collections::HashSet, sync::Mutex};
    struct Audit;
    #[async_trait]
    impl RequestAudit for Audit {
        async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
            Ok(())
        }
    }
    #[derive(Default)]
    struct Store(Mutex<HashSet<(String, String, String)>>);
    #[async_trait]
    impl ReplayStore for Store {
        async fn consume(
            &self,
            signer: &str,
            key_id: &str,
            nonce: &str,
            _: u64,
        ) -> Result<bool, CrawlError> {
            Ok(self
                .0
                .lock()
                .unwrap()
                .insert((signer.into(), key_id.into(), nonce.into())))
        }
    }
    #[tokio::test]
    async fn concurrent_replays_accept_exactly_once_and_tampering_cannot_poison_nonce() {
        let key = Arc::new(
            Ed25519Signer::from_seed(&[7; 32], "key".into(), "https://crawler.example/".into())
                .unwrap(),
        );
        let ctx = SigningContext {
            signer: key.clone(),
            audit: Arc::new(Audit),
        };
        let req = ctx
            .prepare(FetchRequest {
                url: "https://example.com/".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let store = Arc::new(Store::default());
        let mut tampered = req.clone();
        tampered.url.push_str("changed");
        assert!(
            verify_live_request(
                tampered,
                key.identity().into(),
                key.key_id().into(),
                key.public_key().to_vec(),
                store.as_ref()
            )
            .await
            .is_err()
        );
        assert!(store.0.lock().unwrap().is_empty());
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let req = req.clone();
            let key = key.clone();
            let store = store.clone();
            tasks.spawn(async move {
                verify_live_request(
                    req,
                    key.identity().into(),
                    key.key_id().into(),
                    key.public_key().to_vec(),
                    store.as_ref(),
                )
                .await
                .is_ok()
            });
        }
        let mut accepted = 0;
        while let Some(result) = tasks.join_next().await {
            if result.unwrap() {
                accepted += 1;
            }
        }
        assert_eq!(accepted, 1);
        let next = ctx
            .prepare(FetchRequest {
                url: "https://example.com/".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            verify_live_request(
                next,
                key.identity().into(),
                key.key_id().into(),
                key.public_key().to_vec(),
                store.as_ref()
            )
            .await
            .is_ok()
        );
    }
}
