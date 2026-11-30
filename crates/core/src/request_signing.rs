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

use crate::publisher_billing::BillingAuthorization;

fn billing_version(billing: &Option<BillingAuthorization>) -> u8 {
    match billing {
        Some(b) if b.revenue.is_some() => 3,
        Some(_) => 2,
        None => 1,
    }
}

const BILLING_FIELD: &str = "oxcrawl-billing";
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
/// CPU-only pinned Ed25519 verification shared by the broker and request client.
pub fn verify_raw_signature(public_key: &[u8], bytes: &[u8], sig: &[u8]) -> Result<(), CrawlError> {
    signature::UnparsedPublicKey::new(&signature::ED25519, public_key)
        .verify(bytes, sig)
        .map_err(|_| error("signer returned an invalid signature"))
}
pub fn encode_billing(billing: &BillingAuthorization) -> Result<String, CrawlError> {
    billing.validate()?;
    let bytes = if let Some(revenue) = &billing.revenue {
        serde_json::to_vec(revenue)
    } else {
        serde_json::to_vec(billing)
    }
    .map_err(|_| error("invalid billing"))?;
    if bytes.len() > 1536 {
        return Err(error("billing header too large"));
    }
    Ok(STANDARD.encode(bytes))
}
fn decode_billing(value: &str) -> Result<BillingAuthorization, CrawlError> {
    if value.len() > 2048 {
        return Err(error("billing header too large"));
    }
    let bytes = STANDARD
        .decode(value)
        .map_err(|_| error("invalid billing encoding"))?;
    let json: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| error("invalid billing"))?;
    let billing: BillingAuthorization = if json.get("policy").is_some() {
        let revenue: crate::credit_billing::RevenueAuthorization =
            serde_json::from_value(json).map_err(|_| error("invalid v3 billing"))?;
        revenue.validate()?;
        let paid = revenue.billing_mode == crate::credit_billing::BillingMode::Paid;
        BillingAuthorization {
            page: crate::publisher_billing::PageBilling {
                credit: None,
                page_id: revenue.authorization.clone(),
                crawl_id: None,
                reservation: "redacted".into(),
                entrypoint: match revenue.operation {
                    crate::credit_billing::Operation::Scrape => "fetch",
                    crate::credit_billing::Operation::Crawl => "crawl",
                }
                .into(),
                funding: if paid {
                    crate::publisher_billing::Funding::Monthly
                } else {
                    crate::publisher_billing::Funding::Free
                },
            },
            payment: if paid {
                crate::publisher_billing::PaymentClass::Paid
            } else {
                crate::publisher_billing::PaymentClass::Free
            },
            price: None,
            resource: revenue.resource,
            revenue: Some(revenue),
        }
    } else {
        serde_json::from_value(json).map_err(|_| error("invalid billing"))?
    };
    if encode_billing(&billing)? != value {
        return Err(error("noncanonical billing"));
    }
    Ok(billing)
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
        "oxcrawl-billing",
        "signature",
        "signature-input",
        "signature-agent",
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
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(error(
            "signed crawling requires HTTP or HTTPS without URL credentials",
        ));
    }
    url.set_fragment(None);
    Ok(url)
}
pub fn public_http_header(name: &str, value: &str) -> bool {
    if name.eq_ignore_ascii_case("connection") {
        return value.eq_ignore_ascii_case("close");
    }
    [
        "accept",
        "accept-encoding",
        "accept-language",
        "cache-control",
        "if-modified-since",
        "if-none-match",
        "pragma",
        "sec-ch-ua",
        "sec-ch-ua-mobile",
        "sec-ch-ua-platform",
        "sec-fetch-dest",
        "sec-fetch-mode",
        "sec-fetch-site",
        "sec-fetch-user",
        "upgrade-insecure-requests",
        "user-agent",
    ]
    .iter()
    .any(|allowed| name.eq_ignore_ascii_case(allowed))
}

fn parameters(
    created: u64,
    expires: u64,
    nonce: &str,
    keyid: &str,
    content_type: bool,
    version: u8,
) -> String {
    let extra = if content_type {
        " \"content-type\""
    } else {
        ""
    };
    let billing_field = if version >= 2 {
        " \"oxcrawl-billing\""
    } else {
        ""
    };
    let tag = match version {
        3 => "oxcrawl-request-v3",
        2 => "oxcrawl-request-v2",
        _ => TAG,
    };
    format!(
        "({FIELDS}{billing_field}{extra});created={created};expires={expires};nonce=\"{nonce}\";keyid=\"{keyid}\";alg=\"ed25519\";tag=\"{tag}\""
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
    if matches!(header(headers, "oxcrawl-signature-version")?, "2" | "3") {
        result.push_str(&format!(
            "\n\"oxcrawl-billing\": {}",
            header(headers, BILLING_FIELD)?
        ));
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
    /// Regional brokers require a fenced delivery; local providers retain their existing API.
    async fn sign_for_request(
        &self,
        signature_base: Vec<u8>,
        _lease: Option<SigningLease>,
    ) -> Result<Vec<u8>, CrawlError> {
        self.sign(signature_base).await
    }
    async fn sign_bundle(
        &self,
        base: Vec<u8>,
        lease: Option<SigningLease>,
    ) -> Result<crate::web_bot_auth::SignatureBundle, CrawlError> {
        let copy = base.clone();
        let identity = self.identity().to_string();
        let key = self.public_key().to_vec();
        let (bot_base, _) =
            crate::run_cpu(move || crate::web_bot_auth::companion(&copy, &identity, &key)).await?;
        let crawl = self.sign_for_request(base, lease.clone()).await?;
        let bot = self.sign_for_request(bot_base, lease).await?;
        Ok(crate::web_bot_auth::SignatureBundle {
            crawl,
            bot: Some(bot),
        })
    }
    async fn sign_directory(&self, base: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
        self.sign(base).await
    }
    /// A broker commits evidence before returning the signature.
    fn persists_audit(&self) -> bool {
        false
    }
}

/// Opaque delivery authority. Never log this value or place it in public evidence.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SigningLease {
    pub crawl_id: String,
    pub item_id: String,
    pub partition: u32,
    pub token: String,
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
        if url.scheme() != "https"
            || url.as_str() != identity
            || url.path() != "/"
            || url.query().is_some()
        {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing: Option<BillingAuthorization>,
}

/// Anonymous crawl log: authorized website, signature and request id.
/// Customer billing and page content never appear in this object.
pub fn public_crawl_record(record: &RequestAuthorization) -> Result<serde_json::Value, CrawlError> {
    let origin =
        url::Url::parse(&record.origin).map_err(|_| error("invalid public crawl record"))?;
    if record.request_id.len() != 64
        || !record.request_id.bytes().all(|b| b.is_ascii_hexdigit())
        || !matches!(origin.scheme(), "http" | "https")
        || origin.origin().ascii_serialization() != record.origin
        || record.method.is_empty()
        || record.method.len() > 32
        || !record
            .method
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b == b'-')
        || record.signature.is_empty()
        || record.signature.len() > 4096
        || record.signature_input.is_empty()
        || record.signature_input.len() > 8192
        || record.signer.is_empty()
        || record.signer.len() > 512
        || record.key_id.is_empty()
        || record.key_id.len() > 128
        || record.signature_base_sha256.is_empty()
        || record.signature_base_sha256.len() > 128
        || record.content_digest.len() > 256
        || record.created == 0
        || record.expires < record.created
    {
        return Err(error("invalid public crawl record"));
    }
    let mut public = serde_json::json!({
        "request_id": record.request_id,
        "origin": record.origin,
        "method": record.method,
        "created": record.created,
        "expires": record.expires,
        "key_id": record.key_id,
        "signer": record.signer,
        "signature": record.signature,
        "signature_input": record.signature_input,
        "signature_base_sha256": record.signature_base_sha256,
        "content_digest": record.content_digest,
    });
    if let Some(content_type) = &record.content_type {
        if content_type.is_empty()
            || content_type.len() > 128
            || content_type.contains(['\r', '\n'])
        {
            return Err(error("invalid public crawl record"));
        }
        public["content_type"] = serde_json::Value::String(content_type.clone());
    }
    Ok(public)
}

/// Rebuild a stored or archived authorization into the anonymous crawl log.
/// Unknown fields, billing and result bodies are dropped.
pub fn parse_public_crawl_record(
    value: &serde_json::Value,
) -> Result<serde_json::Value, CrawlError> {
    let record: RequestAuthorization =
        serde_json::from_value(value.clone()).map_err(|_| error("invalid public crawl record"))?;
    public_crawl_record(&record)
}

pub const PRIVATE_AUDIT_PROFILE: &str = "oxcrawl-audit-private-v1";

pub fn public_audit_view(envelope: &serde_json::Value) -> Result<serde_json::Value, CrawlError> {
    if envelope.get("profile").and_then(|value| value.as_str()) != Some("oxcrawl-audit-v1") {
        return Err(error("invalid public crawl record"));
    }
    parse_public_crawl_record(
        envelope
            .get("authorization")
            .unwrap_or(&serde_json::Value::Null),
    )
}

#[async_trait]
pub trait RequestAudit: Send + Sync {
    async fn preview(&self, _markdown: String, _title: String) -> Result<(), CrawlError> {
        Ok(())
    }

    async fn page_allocation(
        &self,
    ) -> Result<Option<crate::publisher_billing::PageBilling>, CrawlError> {
        Ok(None)
    }

    async fn billing_for(
        &self,
        _url: &str,
        _resource: bool,
    ) -> Result<Option<BillingAuthorization>, CrawlError> {
        Ok(None)
    }
    fn signing_lease(&self) -> Option<SigningLease> {
        None
    }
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
        if url.scheme() == "http" {
            // A valid signature does not protect credentials on a plaintext wire.
            if !matches!(req.method.as_str(), "GET" | "HEAD")
                || !req.body.is_empty()
                || !req.cookies.is_empty()
                || req
                    .headers
                    .iter()
                    .any(|(name, value)| !public_http_header(name, value))
            {
                return Err(error(
                    "plain HTTP crawling requires a public GET or HEAD without credentials or a body",
                ));
            }
        }
        let keyid = self.signer.key_id().to_string();
        let identity = self.signer.identity().to_string();
        let identity_url = target(&identity)?;
        if !quoted_safe(&keyid)
            || !quoted_safe(&identity)
            || identity_url.scheme() != "https"
            || identity_url.origin().ascii_serialization() + "/" != identity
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
        let ((body, body_hash), billing) = tokio::join!(
            crate::run_cpu(move || {
                let body_hash = hash(&body);
                (body, body_hash)
            }),
            self.audit.billing_for(&req.url, req.signing_resource),
        );
        req.body = body;
        let billing = billing?;
        if let Some(billing) = &billing {
            billing.validate()?;
            req.headers
                .push((BILLING_FIELD.into(), encode_billing(billing)?));
        }
        req.headers.extend([
            ("content-digest".into(), format!("sha-256=:{body_hash}:")),
            ("oxcrawl-request-id".into(), request_id.clone()),
            ("oxcrawl-signer".into(), identity.clone()),
            (
                "oxcrawl-signature-version".into(),
                billing_version(&billing).to_string(),
            ),
        ]);
        let content_type = req
            .headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"));
        let expires = created
            .checked_add(MAX_LIFETIME)
            .ok_or_else(|| error("invalid signing clock"))?;
        let params = parameters(
            created,
            expires,
            &nonce,
            &keyid,
            content_type,
            billing_version(&billing),
        );
        let bytes = base(&req.method, &req.url, &req.headers, &params, content_type)?.into_bytes();
        let bundle = self
            .signer
            .sign_bundle(bytes.clone(), self.audit.signing_lease())
            .await?;
        let (copy, who, key, sigs) = (
            bytes.clone(),
            identity.clone(),
            self.signer.public_key().to_vec(),
            bundle.clone(),
        );
        let (signature_input, signature) =
            crate::run_cpu(move || crate::web_bot_auth::headers(&copy, &who, &key, &sigs)).await?;
        let sig = bundle.crawl;
        req.headers.push((
            "signature-agent".into(),
            crate::web_bot_auth::signature_agent(&identity)?,
        ));
        let key = self.signer.public_key().to_vec();
        let evidence_hash = crate::run_cpu(move || {
            signature::UnparsedPublicKey::new(&signature::ED25519, key)
                .verify(&bytes, &sig)
                .map_err(|_| error("signer returned an invalid signature"))?;
            Ok::<_, CrawlError>((hash(&bytes), STANDARD.encode(sig)))
        })
        .await?;
        let _primary_signature = evidence_hash.1;
        if !self.signer.persists_audit() {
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
                    billing: billing
                        .as_ref()
                        .map(|b| encode_billing(b).and_then(|s| decode_billing(&s)))
                        .transpose()?,
                    content_digest: header(&req.headers, "content-digest")?.to_string(),
                    content_type: if content_type {
                        Some(header(&req.headers, "content-type")?.to_string())
                    } else {
                        None
                    },
                })
                .await?;
        }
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
        (
            "oxcrawl-signature-version".into(),
            billing_version(&record.billing).to_string(),
        ),
    ];
    if let Some(billing) = &record.billing {
        headers.push((BILLING_FIELD.into(), encode_billing(billing)?));
    }
    if let Some(content_type) = &record.content_type {
        headers.push(("content-type".into(), content_type.clone()));
    }
    let primary_input = record
        .signature_input
        .split_once(", bot=")
        .map_or(record.signature_input.as_str(), |v| v.0);
    let params = primary_input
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

/// Validate the exact constrained wire profile before a broker invokes KMS. CPU-only.
/// The full URL is used transiently, and must never be logged or archived by the broker.
pub fn inspect_signature_base(
    bytes: &[u8],
    identity: &str,
    key_id: &str,
    now: u64,
) -> Result<RequestAuthorization, CrawlError> {
    if bytes.len() > 4096 || !quoted_safe(key_id) {
        return Err(error("invalid broker signing input"));
    }
    let input = std::str::from_utf8(bytes).map_err(|_| error("invalid signature base"))?;
    let lines: Vec<_> = input.split('\n').collect();
    if !matches!(lines.len(), 7..=9) || input.contains('\r') {
        return Err(error("invalid signature base fields"));
    }
    let field = |index: usize, name: &str| -> Result<&str, CrawlError> {
        lines[index]
            .strip_prefix(&format!("\"{name}\": "))
            .ok_or_else(|| error("invalid signature base field order"))
    };
    let method = field(0, "@method")?;
    let uri = field(1, "@target-uri")?;
    let url = target(uri)?;
    if url.as_str() != uri || url.origin().ascii_serialization() + "/" == "https://localhost/" {
        return Err(error("invalid signing target"));
    }
    // Signature issuance never authorizes credentials/metadata or loopback IP targets.
    if let Some(host) = url.host() {
        let public = match host {
            url::Host::Ipv4(ip) => {
                !(ip.is_private()
                    || ip.is_loopback()
                    || ip.is_link_local()
                    || ip.is_unspecified()
                    || ip.is_multicast()
                    || ip.is_broadcast()
                    || ip.octets()[0] == 0
                    || ip.octets()[0] >= 240
                    || (ip.octets()[0] == 100 && (64..=127).contains(&ip.octets()[1])))
            }
            url::Host::Ipv6(ip) => {
                ip.to_ipv4_mapped().is_none()
                    && !ip.is_loopback()
                    && !ip.is_unspecified()
                    && !ip.is_multicast()
                    && ip.segments()[0] & 0xe000 == 0x2000
            }
            url::Host::Domain(name) => {
                let name = name.trim_end_matches('.');
                name.contains('.')
                    && !["localhost", "local", "internal"]
                        .iter()
                        .any(|suffix| name == *suffix || name.ends_with(&format!(".{suffix}")))
            }
        };
        if !public {
            return Err(error("non-public signing target"));
        }
    }
    let digest = field(2, "content-digest")?;
    let encoded = digest
        .strip_prefix("sha-256=:")
        .and_then(|v| v.strip_suffix(':'))
        .ok_or_else(|| error("invalid signing digest"))?;
    if STANDARD
        .decode(encoded)
        .ok()
        .filter(|v| v.len() == 32 && STANDARD.encode(v) == encoded)
        .is_none()
    {
        return Err(error("invalid signing digest"));
    }
    if url.scheme() == "http" && (!matches!(method, "GET" | "HEAD") || encoded != hash(&[])) {
        return Err(error(
            "plain HTTP signing requires a GET or HEAD without a body",
        ));
    }
    let request_id = field(3, "oxcrawl-request-id")?;
    let version = field(5, "oxcrawl-signature-version")?;
    let billing = if matches!(version, "2" | "3") {
        Some(decode_billing(field(6, BILLING_FIELD)?)?)
    } else {
        None
    };
    if version != billing_version(&billing).to_string() {
        return Err(error("billing version mismatch"));
    }
    let offset = usize::from(billing.is_some());
    if request_id.len() != 64
        || !request_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || field(4, "oxcrawl-signer")? != identity
        || !matches!(version, "1" | "2" | "3")
    {
        return Err(error("invalid signing identity"));
    }
    let content_type = if lines.len() == 8 + offset {
        Some(field(6 + offset, "content-type")?)
    } else {
        None
    };
    let params = field(lines.len() - 1, "@signature-params")?;
    let prefix = format!(
        "({FIELDS}{}{});created=",
        if billing.is_some() {
            " \"oxcrawl-billing\""
        } else {
            ""
        },
        if content_type.is_some() {
            " \"content-type\""
        } else {
            ""
        }
    );
    let rest = params
        .strip_prefix(&prefix)
        .ok_or_else(|| error("invalid signing parameters"))?;
    let (created, rest) = rest
        .split_once(";expires=")
        .ok_or_else(|| error("invalid signing time"))?;
    let (expires, rest) = rest
        .split_once(";nonce=\"")
        .ok_or_else(|| error("invalid signing time"))?;
    let (nonce, _) = rest
        .split_once('"')
        .ok_or_else(|| error("invalid signing nonce"))?;
    let created: u64 = created.parse().map_err(|_| error("invalid signing time"))?;
    let expires: u64 = expires.parse().map_err(|_| error("invalid signing time"))?;
    if created > now.saturating_add(5)
        || now.saturating_sub(created) > 30
        || expires.checked_sub(created) != Some(MAX_LIFETIME)
        || STANDARD
            .decode(nonce)
            .ok()
            .filter(|v| v.len() == 32 && STANDARD.encode(v) == nonce)
            .is_none()
        || params
            != parameters(
                created,
                expires,
                nonce,
                key_id,
                content_type.is_some(),
                billing_version(&billing),
            )
    {
        return Err(error("invalid signing parameters or freshness"));
    }
    let mut headers = vec![
        ("content-digest".into(), digest.into()),
        ("oxcrawl-request-id".into(), request_id.into()),
        ("oxcrawl-signer".into(), identity.into()),
        ("oxcrawl-signature-version".into(), version.into()),
    ];
    if let Some(billing) = &billing {
        headers.push((BILLING_FIELD.into(), encode_billing(billing)?));
    }
    if let Some(value) = content_type {
        headers.push(("content-type".into(), value.into()));
    }
    if base(method, uri, &headers, params, content_type.is_some())? != input {
        return Err(error("non-canonical signing input"));
    }
    Ok(RequestAuthorization {
        request_id: request_id.into(),
        origin: url.origin().ascii_serialization(),
        method: method.into(),
        created,
        expires,
        key_id: key_id.into(),
        signer: identity.into(),
        signature_input: format!("crawl={params}"),
        signature: String::new(),
        signature_base_sha256: hash(bytes),
        content_digest: digest.into(),
        content_type: content_type.map(str::to_string),
        billing,
    })
}

/// Recheck immediately before serialization/continuation, after any transport queue wait.
pub fn check_send_window(headers: &[(String, String)]) -> Result<(), CrawlError> {
    if !headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("signature-input"))
    {
        return Ok(());
    }
    let full_input = header(headers, "signature-input")?;
    let input = full_input.split_once(", bot=").map_or(full_input, |v| v.0);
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
    pub billing: Option<BillingAuthorization>,
    pub request_id: String,
    pub nonce: String,
    pub created: u64,
    pub expires: u64,
}
/// Public key and identity MUST come from the verifier's trusted configuration, never the request.
/// `now=None` performs historical cryptographic verification, not a freshness/delivery assertion.
/// Live callers must additionally atomically consume (trusted identity, nonce) until expires+30.
#[expect(
    clippy::too_many_arguments,
    reason = "The public verification interface keeps the signed request and verification inputs explicit"
)]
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
        || !matches!(
            header(headers, "oxcrawl-signature-version")?,
            "1" | "2" | "3"
        )
    {
        return Err(error("untrusted signer or profile"));
    }
    let billing = if matches!(header(headers, "oxcrawl-signature-version")?, "2" | "3") {
        Some(decode_billing(header(headers, BILLING_FIELD)?)?)
    } else {
        if headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case(BILLING_FIELD))
        {
            return Err(error("billing requires v2 signature"));
        }
        None
    };
    if header(headers, "oxcrawl-signature-version")? != billing_version(&billing).to_string() {
        return Err(error("billing version mismatch"));
    }
    let billing_fields = if billing.is_some() {
        " \"oxcrawl-billing\""
    } else {
        ""
    };
    let full_input = header(headers, "signature-input")?;
    let input = full_input.split_once(", bot=").map_or(full_input, |v| v.0);
    let fields = if headers
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("content-type"))
    {
        format!("({FIELDS}{billing_fields} \"content-type\")")
    } else {
        format!("({FIELDS}{billing_fields})")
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
        billing_version(&billing),
    );
    if input != format!("crawl={params}") {
        return Err(error("unexpected signature parameters"));
    }
    if let Some(now) = now
        && (created > now.saturating_add(SKEW) || now > expires.saturating_add(SKEW))
    {
        return Err(error("stale or future signature"));
    }
    if header(headers, "content-digest")? != format!("sha-256=:{}:", hash(body)) {
        return Err(error("content digest mismatch"));
    }
    let full_signature = header(headers, "signature")?;
    let signature = full_signature
        .split_once(", bot=:")
        .map_or(full_signature, |v| v.0)
        .strip_prefix("crawl=:")
        .and_then(|s| s.strip_suffix(':'))
        .ok_or_else(|| error("invalid signature encoding"))?;
    let signature = STANDARD
        .decode(signature)
        .map_err(|_| error("invalid signature encoding"))?;
    let uri = target(uri)?;
    if let Some(price) = billing.as_ref().and_then(|b| b.price.as_ref())
        && price.origin != uri.origin().ascii_serialization()
    {
        return Err(error("publisher price origin mismatch"));
    }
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
    if let Some(revenue) = billing.as_ref().and_then(|b| b.revenue.as_ref())
        && revenue.origin != uri.origin().ascii_serialization()
    {
        return Err(error("revenue origin mismatch"));
    }
    // Historical crawl-only evidence remains valid. If advertised, the bot
    // signature must be complete and valid for any crawl signature version.
    if full_input != input
        || full_signature.contains(", bot=:")
        || headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("signature-agent"))
    {
        let agent = crate::web_bot_auth::signature_agent(trusted_identity)?;
        if header(headers, "signature-agent")? != agent {
            return Err(error("untrusted signature agent"));
        }
        let (bot_base, bot_params) =
            crate::web_bot_auth::companion(bytes.as_bytes(), trusted_identity, public_key)?;
        if full_input != format!("{input}, bot={bot_params}") {
            return Err(error("invalid companion parameters"));
        }
        let sig = full_signature
            .split_once(", bot=:")
            .and_then(|(_, s)| s.strip_suffix(':'))
            .ok_or_else(|| error("missing companion signature"))?;
        let sig = STANDARD
            .decode(sig)
            .map_err(|_| error("invalid signature encoding"))?;
        verify_raw_signature(public_key, &bot_base, &sig)?;
    }
    Ok(VerifiedRequest {
        billing,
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
    struct BilledAudit {
        budget: crate::publisher_billing::BillingBudget,
        page: crate::publisher_billing::PageBilling,
    }
    #[async_trait]
    impl RequestAudit for BilledAudit {
        async fn billing_for(
            &self,
            url: &str,
            resource: bool,
        ) -> Result<Option<BillingAuthorization>, CrawlError> {
            self.budget.authorize(&self.page, url, resource).map(Some)
        }
        async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn credit_v3_separates_modes_operations_and_has_verifiable_bot_companion() {
        use crate::credit_billing::*;
        use crate::publisher_billing::*;
        for mode in [BillingMode::Free, BillingMode::Paid] {
            for operation in [Operation::Scrape, Operation::Crawl] {
                let paid = mode == BillingMode::Paid;
                let budget = BillingBudget {
                    credit_contract: Some(CreditContract {
                        version: 3,
                        mode,
                        operation,
                        scrape_share_bps: 7000,
                        crawl_share_bps: 8000,
                        agreements: vec![],
                        lots: if paid {
                            vec![CreditLot {
                                id: "private-order".into(),
                                funding: Funding::Purchased,
                                quantity: 1,
                                value: CreditValue {
                                    asset: "USDC".into(),
                                    decimals: 6,
                                    received_atoms: 59_400_000,
                                    purchased_credits: 100_000,
                                },
                            }]
                        } else {
                            vec![]
                        },
                    }),
                    reservation: "private-reservation".into(),
                    entrypoint: if operation == Operation::Scrape {
                        "fetch"
                    } else {
                        "crawl"
                    }
                    .into(),
                    monthly: 0,
                    purchased: u64::from(paid),
                    bonus: u64::from(!paid),
                    prices: vec![],
                };
                let page = budget.allocate("opaque-page".into(), 0).unwrap();
                let key = signer();
                let ctx = SigningContext {
                    signer: key.clone(),
                    audit: Arc::new(BilledAudit { budget, page }),
                };
                let req = ctx.prepare(request()).await.unwrap();
                assert_eq!(
                    header(&req.headers, "oxcrawl-signature-version").unwrap(),
                    "3"
                );
                assert!(
                    header(&req.headers, "signature-input")
                        .unwrap()
                        .contains("tag=\"web-bot-auth\"")
                );
                let verified = verify(&req, &key, None).unwrap();
                let revenue = verified.billing.unwrap().revenue.unwrap();
                assert_eq!(revenue.billing_mode, mode);
                assert_eq!(revenue.operation, operation);
                assert_eq!(revenue.value.is_some(), paid);
                assert_eq!(
                    revenue.share_bps,
                    if paid {
                        if operation == Operation::Scrape {
                            7000
                        } else {
                            8000
                        }
                    } else {
                        0
                    }
                );
                let public = String::from_utf8(
                    STANDARD
                        .decode(header(&req.headers, BILLING_FIELD).unwrap())
                        .unwrap(),
                )
                .unwrap();
                for secret in [
                    "private-order",
                    "private-reservation",
                    "crawl_id",
                    "funding",
                ] {
                    assert!(!public.contains(secret));
                }
                let mut changed = req.clone();
                changed
                    .headers
                    .iter_mut()
                    .find(|(n, _)| n == "signature-agent")
                    .unwrap()
                    .1 = "\"https://attacker.example\"".into();
                assert!(verify(&changed, &key, None).is_err());
                let mut changed = req.clone();
                changed
                    .headers
                    .iter_mut()
                    .find(|(n, _)| n == "signature")
                    .unwrap()
                    .1
                    .push('A');
                assert!(verify(&changed, &key, None).is_err());
                let mut resource = request();
                resource.url = "https://assets.example/x.js".into();
                resource.signing_resource = true;
                let resource = verify(&ctx.prepare(resource).await.unwrap(), &key, None)
                    .unwrap()
                    .billing
                    .unwrap()
                    .revenue
                    .unwrap();
                assert_eq!(resource.share_bps, 0);
                assert!(resource.value.is_none());
                let plain = ctx
                    .prepare(FetchRequest {
                        url: "http://example.com/only-http".into(),
                        method: "GET".into(),
                        ..Default::default()
                    })
                    .await;
                if paid {
                    assert!(plain.is_err());
                } else {
                    let revenue = verify(&plain.unwrap(), &key, None)
                        .unwrap()
                        .billing
                        .unwrap()
                        .revenue
                        .unwrap();
                    assert_eq!(revenue.origin, "http://example.com");
                    assert_eq!(revenue.share_bps, 0);
                    assert!(revenue.value.is_none());
                }
                let again = verify(&ctx.prepare(request()).await.unwrap(), &key, None).unwrap();
                assert_ne!(verified.request_id, again.request_id);
            }
        }
    }

    #[tokio::test]
    async fn web_bot_directory_binds_body_key_and_authority() {
        let key = signer();
        let (base, params) =
            crate::web_bot_auth::directory_base(key.identity(), key.public_key(), 100).unwrap();
        assert!(params.contains("tag=\"http-message-signatures-directory\""));
        let signature = key.sign_directory(base.as_bytes().to_vec()).await.unwrap();
        verify_raw_signature(key.public_key(), base.as_bytes(), &signature).unwrap();
        let wrong = base.replace("sha-256=:", "sha-512=:");
        assert!(verify_raw_signature(key.public_key(), wrong.as_bytes(), &signature).is_err());
        let body = crate::web_bot_auth::directory_body(key.public_key()).unwrap();
        assert!(!body.contains("\"d\""));
        assert!(body.contains(&crate::web_bot_auth::thumbprint(key.public_key()).unwrap()));
    }

    #[tokio::test]
    async fn billing_v2_binds_page_funding_price_and_preserves_identity_across_attempts() {
        use crate::publisher_billing::*;
        for paid in [false, true] {
            let budget = BillingBudget {
                credit_contract: None,
                reservation: "reservation-1".into(),
                entrypoint: "fetch".into(),
                monthly: u64::from(paid),
                purchased: 0,
                bonus: u64::from(!paid),
                prices: vec![PublisherPrice {
                    origin: "https://example.com".into(),
                    agreement: "agreement-1".into(),
                    version: "price-1".into(),
                    currency: "USD".into(),
                    amount: 7,
                }],
            };
            let page = budget.allocate("page-1".into(), 0).unwrap();
            let key = signer();
            let ctx = SigningContext {
                signer: key.clone(),
                audit: Arc::new(BilledAudit {
                    budget,
                    page: page.clone(),
                }),
            };
            let first = ctx.prepare(request()).await.unwrap();
            let second = ctx.prepare(request()).await.unwrap();
            let a = verify(&first, &key, None).unwrap();
            let b = verify(&second, &key, None).unwrap();
            assert_ne!(a.request_id, b.request_id);
            assert_eq!(a.billing, b.billing);
            assert_eq!(a.billing.as_ref().unwrap().price.is_some(), paid);
            let params = header(&first.headers, "signature-input")
                .unwrap()
                .split_once(", bot=")
                .unwrap()
                .0
                .strip_prefix("crawl=")
                .unwrap();
            let bytes = base(&first.method, &first.url, &first.headers, params, true).unwrap();
            let record =
                inspect_signature_base(bytes.as_bytes(), key.identity(), key.key_id(), a.created)
                    .unwrap();
            assert_eq!(record.billing, a.billing);
            assert!(authorization_matches_target(&record, &first.url).unwrap());
            let mut changed = first.clone();
            let mut auth = a.billing.unwrap();
            auth.page.page_id = "another-page".into();
            changed
                .headers
                .iter_mut()
                .find(|(n, _)| n == BILLING_FIELD)
                .unwrap()
                .1 = encode_billing(&auth).unwrap();
            assert!(verify(&changed, &key, None).is_err());
            let mut duplicate = first.clone();
            duplicate.headers.push((
                "OxCrawl-Billing".into(),
                header(&first.headers, BILLING_FIELD).unwrap().into(),
            ));
            assert!(verify(&duplicate, &key, None).is_err());
            let mut resource = request();
            resource.url = "https://assets.example/script.js".into();
            resource.signing_resource = true;
            assert!(
                verify(&ctx.prepare(resource).await.unwrap(), &key, None)
                    .unwrap()
                    .billing
                    .unwrap()
                    .price
                    .is_none()
            );
            let get = ctx
                .prepare(FetchRequest {
                    url: "https://example.com/".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
            let v = verify(&get, &key, None).unwrap();
            let params = header(&get.headers, "signature-input")
                .unwrap()
                .split_once(", bot=")
                .unwrap()
                .0
                .strip_prefix("crawl=")
                .unwrap();
            let bytes = base(&get.method, &get.url, &get.headers, params, false).unwrap();
            assert_eq!(
                inspect_signature_base(bytes.as_bytes(), key.identity(), key.key_id(), v.created)
                    .unwrap()
                    .billing,
                v.billing
            );
            let mut missing = request();
            missing.url = "https://unknown.example/".into();
            assert_eq!(ctx.prepare(missing).await.is_err(), paid);
        }
    }
    #[tokio::test]
    async fn broker_inspection_accepts_canonical_requests_and_rejects_oracle_inputs() {
        let key = signer();
        let ctx = SigningContext {
            signer: key.clone(),
            audit: Arc::new(Audit::default()),
        };
        let req = ctx.prepare(request()).await.unwrap();
        let params = header(&req.headers, "signature-input")
            .unwrap()
            .split_once(", bot=")
            .unwrap()
            .0
            .strip_prefix("crawl=")
            .unwrap();
        let bytes = base(&req.method, &req.url, &req.headers, params, true).unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let inspect =
            |s: &str, now| inspect_signature_base(s.as_bytes(), key.identity(), key.key_id(), now);
        let record = inspect(&bytes, now).unwrap();
        assert_eq!(record.origin, "https://example.com");
        assert!(record.signature.is_empty());
        let incomplete = crate::web_bot_auth::SignatureBundle {
            crawl: key.sign(bytes.as_bytes().to_vec()).await.unwrap(),
            bot: None,
        };
        assert!(
            crate::web_bot_auth::headers(
                bytes.as_bytes(),
                key.identity(),
                key.public_key(),
                &incomplete,
            )
            .is_err()
        );
        assert!(authorization_matches_target(&record, &req.url).unwrap());
        assert!(!serde_json::to_string(&record).unwrap().contains("b=%2F"));
        assert!(inspect(&bytes, record.created + 31).is_err());
        assert!(inspect(&bytes, record.created - 6).is_err());
        for changed in [
            bytes.replace("https://example.com/a?b=%2F", "http://example.com/"),
            bytes.replace(
                "https://example.com/a?b=%2F",
                "https://169.254.170.2/v2/credentials/x",
            ),
            bytes.replace("https://example.com/a?b=%2F", "https://127.0.0.1/admin"),
            bytes.replace("https://example.com/a?b=%2F", "https://[::ffff:127.0.0.1]/"),
            bytes.replace("https://example.com/a?b=%2F", "https://localhost./"),
            bytes.replace("https://example.com/a?b=%2F", "https://host.internal/"),
            bytes.replace("https://crawler.example/", "https://other.example/"),
            bytes.replace(";tag=\"oxcrawl-request-v1\"", ";tag=\"other\""),
            bytes.replace(";alg=\"ed25519\"", ";alg=\"rsa\""),
            bytes.replace("keyid=\"region-a-key-1\"", "keyid=\"other-key\""),
            format!("{bytes}\n"),
            "arbitrary bytes to sign".into(),
        ] {
            assert!(inspect(&changed, now).is_err());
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
    async fn public_http_signs_the_original_url_and_blocks_credential_headers() {
        let key = signer();
        let audit = Arc::new(Audit::default());
        let ctx = SigningContext {
            signer: key.clone(),
            audit: audit.clone(),
        };
        let target = FetchRequest {
            url: "http://example.com/only-http?q=1".into(),
            method: "GET".into(),
            headers: vec![("Accept".into(), "text/html".into())],
            ..Default::default()
        };
        let signed = ctx.prepare(target.clone()).await.unwrap();
        assert_eq!(signed.url, target.url);
        let verified = verify(&signed, &key, None).unwrap();
        let params = header(&signed.headers, "signature-input")
            .unwrap()
            .split_once(", bot=")
            .unwrap()
            .0
            .strip_prefix("crawl=")
            .unwrap();
        let bytes = base(&signed.method, &signed.url, &signed.headers, params, false).unwrap();
        let inspected = inspect_signature_base(
            bytes.as_bytes(),
            key.identity(),
            key.key_id(),
            verified.created,
        )
        .unwrap();
        assert_eq!(inspected.origin, "http://example.com");
        assert!(
            inspect_signature_base(
                bytes
                    .replace("http://example.com/only-http?q=1", "http://127.0.0.1/")
                    .as_bytes(),
                key.identity(),
                key.key_id(),
                verified.created,
            )
            .is_err()
        );
        for name in ["Authorization", "Cookie", "X-API-Key"] {
            let mut request = target.clone();
            request.headers.push((name.into(), "secret".into()));
            assert!(ctx.prepare(request).await.is_err());
        }
        let mut request = target;
        request.body = b"secret".to_vec();
        assert!(ctx.prepare(request).await.is_err());
        let recorded = &audit.0.lock().unwrap()[0];
        assert_eq!(
            public_crawl_record(recorded).unwrap()["origin"],
            "http://example.com"
        );
        assert!(
            Ed25519Signer::from_seed(&[7; 32], "key".into(), "http://crawler.example/".into())
                .is_err()
        );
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
            "signature-agent",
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

        let mut historical = original.clone();
        for (name, value) in &mut historical.headers {
            if matches!(name.as_str(), "signature" | "signature-input") {
                let split = value.find(", bot=").unwrap();
                value.truncate(split);
            }
        }
        assert!(verify(&historical, &key, None).is_err());
        historical
            .headers
            .retain(|(name, _)| name != "signature-agent");
        assert_eq!(
            verify(&historical, &key, None).unwrap(),
            verify(&original, &key, None).unwrap()
        );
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
            "oxcrawl-billing",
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
        let past = parameters(1, 61, &STANDARD.encode([0; 32]), "key", true, 1);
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

    #[test]
    fn public_crawl_record_keeps_website_signature_and_id() {
        use crate::publisher_billing::{BillingBudget, PublisherPrice};
        let budget = BillingBudget {
            credit_contract: None,
            reservation: "customer-hold".into(),
            entrypoint: "crawl".into(),
            monthly: 1,
            purchased: 0,
            bonus: 0,
            prices: vec![PublisherPrice {
                origin: "https://example.com".into(),
                agreement: "customer-agreement".into(),
                version: "v1".into(),
                currency: "USD".into(),
                amount: 2,
            }],
        };
        let page = budget.allocate("customer-page".into(), 0).unwrap();
        let billing = budget
            .authorize(&page, "https://example.com/secret-path", false)
            .unwrap();
        let record = RequestAuthorization {
            request_id: "ab".repeat(32),
            origin: "https://example.com".into(),
            method: "GET".into(),
            created: 1_700_000_000,
            expires: 1_700_000_060,
            key_id: "region-a-key-1".into(),
            signer: "https://oxcrawl.com/".into(),
            signature_input: "crawl=(\"@method\");created=1700000000".into(),
            signature: "c2ln".into(),
            signature_base_sha256: "cd".repeat(32),
            content_digest: "sha-256=:YQ==:".into(),
            content_type: None,
            billing: Some(billing),
        };
        let public = public_crawl_record(&record).unwrap();
        assert_eq!(public["request_id"], record.request_id);
        assert_eq!(public["origin"], "https://example.com");
        assert_eq!(public["signature"], "c2ln");
        let text = public.to_string();
        for secret in [
            "customer-hold",
            "customer-page",
            "customer-agreement",
            "secret-path",
            "markdown",
            "billing",
        ] {
            assert!(!text.contains(secret), "{secret} leaked into {text}");
        }
        let mut envelope = serde_json::json!({
            "profile": "oxcrawl-audit-v1",
            "authorization": record.clone(),
            "result": {"markdown": "crawled page body", "html": "<p>crawled page body</p>"}
        });
        envelope["authorization"]["markdown"] = serde_json::json!("crawled page body");
        envelope["authorization"]["tenant"] = serde_json::json!("acme");
        let view = public_audit_view(&envelope).unwrap();
        let view_text = view.to_string();
        assert_eq!(view["request_id"], public["request_id"]);
        assert!(view.get("billing").is_none());
        assert!(!view_text.contains("crawled page body"));
        assert!(!view_text.contains("acme"));
        assert!(
            public_crawl_record(&RequestAuthorization {
                origin: "https://example.com/secret-path".into(),
                ..record
            })
            .is_err()
        );
    }
}
