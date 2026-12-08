//! KMS Ed25519 with non-exportable key material. SigV4 is CPU-only; all owned HTTP
//! (including rotating ECS task credentials) uses the existing io_uring engine.
use crate::UringEngine;
use async_trait::async_trait;
use aws_credential_types::Credentials;
use base64::{Engine, engine::general_purpose::STANDARD};
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, request_signing::RequestSigner};
use std::{
    io,
    sync::Arc,
    time::{Duration, SystemTime},
};
use crawl4rs_async::sync::Mutex;

fn failure(message: &str) -> CrawlError {
    CrawlError::fetch(message)
}
struct Settings {
    arn: String,
    identity: String,
    public_key: Vec<u8>,
    region: String,
    role: String,
    credential_source: CredentialSource,
    endpoint: Option<String>,
}
enum CredentialSource {
    Ecs(String),
    Local(String),
}

struct KmsSigner {
    transport: Arc<UringEngine>,
    settings: Settings,
    credentials: Mutex<Option<Credentials>>,
}

fn settings(values: &[String; 4], credential_source: CredentialSource) -> io::Result<Settings> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid KMS signing configuration",
        )
    };
    let parts = values[0].split(':').collect::<Vec<_>>();
    if parts.len() != 6
        || parts[0] != "arn"
        || parts[1] != "aws"
        || parts[2] != "kms"
        || !["ap-northeast-1", "ap-southeast-1"].contains(&parts[3])
        || parts[4].len() != 12
        || !parts[4].bytes().all(|b| b.is_ascii_digit())
        || !parts[5].starts_with("key/")
        || parts[5][4..].is_empty()
        || !parts[5][4..]
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'-')
    {
        return Err(invalid());
    }
    if values[1].len() > 512
        || url::Url::parse(&values[1])
            .ok()
            .filter(|u| {
                u.scheme() == "https"
                    && format!("{}/", u.origin().ascii_serialization()) == values[1]
            })
            .is_none()
        || !values[3].starts_with(&format!("arn:aws:iam::{}:role/", parts[4]))
        || values[3].len() > 512
    {
        return Err(invalid());
    }
    let public_key = STANDARD
        .decode(&values[2])
        .ok()
        .filter(|key| key.len() == 32)
        .ok_or_else(invalid)?;
    match &credential_source {
        CredentialSource::Ecs(path) => {
            let suffix = path.strip_prefix("/v2/credentials/").ok_or_else(invalid)?;
            if suffix.is_empty()
                || path.len() > 256
                || !suffix
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(invalid());
            }
        }
        CredentialSource::Local(token) => {
            if token.len() != 64
                || !token
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            {
                return Err(invalid());
            }
        }
    }
    Ok(Settings {
        arn: values[0].clone(),
        identity: values[1].clone(),
        public_key,
        region: parts[3].into(),
        role: values[3].clone(),
        credential_source,
        endpoint: None,
    })
}

pub(crate) fn from_env(transport: Arc<UringEngine>) -> io::Result<Option<Arc<dyn RequestSigner>>> {
    let names = [
        "OXCRAWL_KMS_KEY_ARN",
        "OXCRAWL_KMS_SIGNER_IDENTITY",
        "OXCRAWL_KMS_PUBLIC_KEY",
        "OXCRAWL_KMS_EXPECTED_ROLE_ARN",
    ];
    if !names.iter().any(|n| std::env::var_os(n).is_some()) {
        return Ok(None);
    }
    if std::env::var_os("OXCRAWL_SIGNER_URL").is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "configure exactly one signing backend",
        ));
    }
    let mut values = [String::new(), String::new(), String::new(), String::new()];
    for (i, name) in names.iter().enumerate() {
        values[i] = std::env::var(name)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("missing {name}")))?;
    }
    let source = match (
        std::env::var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"),
        std::env::var("OXCRAWL_KMS_LOCAL_CREDENTIAL_TOKEN"),
    ) {
        (Ok(path), Err(std::env::VarError::NotPresent)) => CredentialSource::Ecs(path),
        (Err(std::env::VarError::NotPresent), Ok(token)) => CredentialSource::Local(token),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "KMS signing requires exactly one credential source",
            ));
        }
    };
    let mut config = settings(&values, source)?;
    config.endpoint = match std::env::var("OXCRAWL_KMS_VPCE_DNS") {
        Ok(host) => Some(vpce_endpoint(&config.region, &host)?),
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid KMS endpoint",
            ));
        }
    };
    Ok(Some(Arc::new(KmsSigner {
        transport,
        settings: config,
        credentials: Mutex::new(None),
    })))
}

fn vpce_endpoint(region: &str, host: &str) -> io::Result<String> {
    let suffix = format!(".kms.{region}.vpce.amazonaws.com");
    let prefix = host
        .strip_suffix(&suffix)
        .filter(|prefix| {
            prefix.starts_with("vpce-")
                && prefix.len() <= 128
                && prefix.len() > 10
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid regional KMS VPC endpoint",
            )
        })?;
    Ok(format!("https://{prefix}{suffix}/"))
}

impl KmsSigner {
    async fn credentials(&self) -> Result<Credentials, CrawlError> {
        let mut cached = self.credentials.lock().await;
        if let Some(credentials) = cached.as_ref()
            && credentials
                .expiry()
                .is_some_and(|expiry| expiry > SystemTime::now() + Duration::from_secs(60))
        {
            return Ok(credentials.clone());
        }
        let (url, headers) = match &self.settings.credential_source {
            CredentialSource::Ecs(path) => (format!("http://169.254.170.2{path}"), Vec::new()),
            CredentialSource::Local(token) => (
                "http://127.0.0.1:19674/credentials".into(),
                vec![("Authorization".into(), token.clone())],
            ),
        };
        let response = self
            .transport
            .fetch(FetchRequest {
                url,
                headers,
                timeout: Duration::from_secs(2),
                follow_redirects: false,
                ..Default::default()
            })
            .await
            .map_err(|_| failure("KMS workload credentials unavailable"))?;
        if response.status != 200 || response.truncated || response.body.len() > 16384 {
            return Err(failure("invalid KMS workload credential response"));
        }
        let role = self.settings.role.clone();
        let credentials =
            crawl4rs_core::run_cpu(move || parse_credentials(&response.body, &role)).await?;
        *cached = Some(credentials.clone());
        Ok(credentials)
    }
}
fn parse_credentials(body: &[u8], expected_role: &str) -> Result<Credentials, CrawlError> {
    let value: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| failure("invalid KMS workload credentials"))?;
    let field = |name: &str| {
        value[name]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 8192)
            .ok_or_else(|| failure("invalid KMS workload credentials"))
    };
    if field("RoleArn")? != expected_role {
        return Err(failure("unexpected KMS workload credential role"));
    }
    let expiry = time::OffsetDateTime::parse(
        field("Expiration")?,
        &time::format_description::well_known::Rfc3339,
    )
    .map_err(|_| failure("invalid ECS credential expiry"))?;
    let expiry = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(
            u64::try_from(expiry.unix_timestamp())
                .map_err(|_| failure("invalid ECS credential expiry"))?,
        ))
        .ok_or_else(|| failure("invalid ECS credential expiry"))?;
    if expiry <= SystemTime::now() + Duration::from_secs(60) {
        return Err(failure("KMS workload credentials are expiring"));
    }
    Ok(Credentials::new(
        field("AccessKeyId")?,
        field("SecretAccessKey")?,
        Some(field("Token")?.into()),
        Some(expiry),
        "ecs-task-io-uring",
    ))
}
fn kms_request(
    arn: String,
    region: String,
    credentials: Credentials,
    message: Vec<u8>,
    endpoint: Option<String>,
) -> Result<FetchRequest, CrawlError> {
    if message.len() > 4096 {
        return Err(failure(
            "KMS Ed25519 signature base exceeds 4096 bytes; request blocked",
        ));
    }
    let body=serde_json::to_vec(&serde_json::json!({"KeyId":arn,"Message":STANDARD.encode(message),"MessageType":"RAW","SigningAlgorithm":"ED25519_SHA_512"})).map_err(|_|failure("KMS request encoding failed"))?;
    let endpoint = endpoint.unwrap_or_else(|| format!("https://kms.{region}.amazonaws.com/"));
    crate::aws_http::signed_post(
        endpoint,
        &region,
        "kms",
        credentials,
        vec![
            ("content-type".into(), "application/x-amz-json-1.1".into()),
            ("x-amz-target".into(), "TrentService.Sign".into()),
        ],
        body,
    )
    .map_err(|_| failure("KMS authentication failed"))
}

// Retrying Sign with the same bytes cannot publish or reserve another
// crawler authorization. Only transient transport failures get a second attempt.
async fn send_kms_sign(
    transport: &dyn Fetcher,
    mut request: FetchRequest,
) -> Result<crawl4rs_core::FetchedPage, CrawlError> {
    let deadline = crawl4rs_async::Instant::now() + request.timeout;
    match transport.fetch(request.clone()).await {
        Err(error) if error.retry_class() == crawl4rs_core::RetryClass::Transient => {
            request.timeout = deadline.saturating_duration_since(crawl4rs_async::Instant::now());
            if request.timeout.is_zero() {
                return Err(error);
            }
            tracing::info!(
                reason = error.failure_code().as_str(),
                "retrying KMS signing transport"
            );
            transport.fetch(request).await
        }
        outcome => outcome,
    }
}

#[async_trait]
impl RequestSigner for KmsSigner {
    fn key_id(&self) -> &str {
        &self.settings.arn
    }
    fn identity(&self) -> &str {
        &self.settings.identity
    }
    fn public_key(&self) -> &[u8] {
        &self.settings.public_key
    }
    async fn sign(&self, message: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
        if message.len() > 4096 {
            return Err(failure(
                "KMS Ed25519 signature base exceeds 4096 bytes; request blocked",
            ));
        }
        let credentials = self.credentials().await?;
        let arn = self.settings.arn.clone();
        let region = self.settings.region.clone();
        let endpoint = self.settings.endpoint.clone();
        let request = crawl4rs_core::run_cpu(move || {
            kms_request(arn, region, credentials, message, endpoint)
        })
        .await?;
        let response = send_kms_sign(self.transport.as_ref(), request)
            .await
            .map_err(|error| {
                tracing::warn!(
                    reason = error.failure_code().as_str(),
                    "KMS signing transport failed"
                );
                failure("KMS signing unavailable")
            })?;
        if response.status != 200 || response.truncated || response.body.len() > 16384 {
            tracing::warn!(
                status = response.status,
                truncated = response.truncated,
                "KMS signing rejected response"
            );
            return Err(failure("KMS signing rejected request"));
        }
        let arn = self.settings.arn.clone();
        crawl4rs_core::run_cpu(move || {
            let value: serde_json::Value = serde_json::from_slice(&response.body)
                .map_err(|_| failure("invalid KMS signing response"))?;
            if value["KeyId"] != arn || value["SigningAlgorithm"] != "ED25519_SHA_512" {
                return Err(failure("unexpected KMS signing key or algorithm"));
            }
            STANDARD
                .decode(value["Signature"].as_str().unwrap_or(""))
                .ok()
                .filter(|s| s.len() == 64)
                .ok_or_else(|| failure("invalid KMS signature size"))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[compio::test]
    async fn kms_sign_retries_only_transient_transport_failures_once() {
        #[derive(Default)]
        struct Transport {
            responses:
                Mutex<std::collections::VecDeque<Result<crawl4rs_core::FetchedPage, CrawlError>>>,
            requests: Mutex<Vec<FetchRequest>>,
        }

        #[async_trait]
        impl Fetcher for Transport {
            async fn fetch(
                &self,
                request: FetchRequest,
            ) -> Result<crawl4rs_core::FetchedPage, CrawlError> {
                self.requests.lock().await.push(request);
                self.responses
                    .lock()
                    .await
                    .pop_front()
                    .expect("unexpected KMS call")
            }
        }

        let request = FetchRequest {
            method: "POST".into(),
            body: vec![1, 2, 3],
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        for terminal in [false, true] {
            let transient = || CrawlError::Io(io::ErrorKind::ConnectionReset.into());
            let first = if terminal {
                failure("fixture")
            } else {
                transient()
            };
            let transport = Transport {
                responses: Mutex::new([Err(first), Err(transient())].into()),
                ..Default::default()
            };
            assert!(send_kms_sign(&transport, request.clone()).await.is_err());
            let requests = transport.requests.lock().await;
            assert_eq!(requests.len(), if terminal { 1 } else { 2 });
            assert!(
                requests
                    .iter()
                    .all(|call| call.body == request.body && call.timeout <= request.timeout)
            );
        }

        let transport = Transport {
            responses: Mutex::new(
                [Ok(crawl4rs_core::FetchedPage {
                    status: 503,
                    ..Default::default()
                })]
                .into(),
            ),
            ..Default::default()
        };
        assert_eq!(
            send_kms_sign(&transport, request).await.unwrap().status,
            503
        );
        assert_eq!(transport.requests.lock().await.len(), 1);
    }

    fn values() -> [String; 4] {
        [
            "arn:aws:kms:ap-northeast-1:123456789012:key/01234567-0123-0123-0123-0123456789ab"
                .into(),
            "https://crawler.example/".into(),
            STANDARD.encode([7u8; 32]),
            "arn:aws:iam::123456789012:role/test".into(),
        ]
    }
    #[test]
    fn kms_configuration_rejects_credential_ssrf_and_cross_account_roles() {
        assert!(
            settings(
                &values(),
                CredentialSource::Ecs("/v2/credentials/abcdef-1234".into())
            )
            .is_ok()
        );
        for path in [
            "/v2/credentials/",
            "/v2/credentials/../secret",
            "/v2/credentials/a?b=c",
            "http://evil.example/",
        ] {
            assert!(settings(&values(), CredentialSource::Ecs(path.into())).is_err());
        }
        let mut v = values();
        v[3] = "arn:aws:iam::999999999999:role/test".into();
        assert!(settings(&v, CredentialSource::Ecs("/v2/credentials/id".into())).is_err());
        let mut v = values();
        v[0] = "arn:aws:kms:ap-northeast-1:123456789012:alias/key".into();
        assert!(settings(&v, CredentialSource::Ecs("/v2/credentials/id".into())).is_err());
    }
    #[test]
    fn native_kms_credentials_require_a_header_safe_local_token() {
        assert!(settings(&values(), CredentialSource::Local("a".repeat(64))).is_ok());
        assert!(settings(&values(), CredentialSource::Local("x".repeat(64))).is_err());
        assert!(settings(&values(), CredentialSource::Local("a\r\n".into())).is_err());
    }

    #[test]
    fn sigv4_uses_raw_ed25519_and_never_falls_back_to_prehash() {
        let credentials = Credentials::new(
            "AKIDEXAMPLE",
            "not-a-real-secret",
            Some("temporary-test-token".into()),
            None,
            "test",
        );
        let req = kms_request(
            values()[0].clone(),
            "ap-northeast-1".into(),
            credentials.clone(),
            b"signature base".to_vec(),
            None,
        )
        .unwrap();
        assert_eq!(req.url, "https://kms.ap-northeast-1.amazonaws.com/");
        assert!(!req.follow_redirects);
        assert!(req.signing.is_none());
        let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        assert_eq!(body["MessageType"], "RAW");
        assert_eq!(body["SigningAlgorithm"], "ED25519_SHA_512");
        assert_eq!(
            STANDARD.decode(body["Message"].as_str().unwrap()).unwrap(),
            b"signature base"
        );
        let auth = req
            .headers
            .iter()
            .find(|(k, _)| k == "authorization")
            .unwrap();
        assert!(auth.1.contains("/ap-northeast-1/kms/aws4_request"));
        assert!(
            req.headers
                .iter()
                .any(|(k, v)| k == "x-amz-security-token" && v == "temporary-test-token")
        );
        assert!(
            kms_request(
                values()[0].clone(),
                "ap-northeast-1".into(),
                credentials,
                vec![0; 4097],
                None,
            )
            .is_err()
        );
    }
    #[test]
    fn kms_vpce_endpoint_cannot_redirect_credentials_to_another_service() {
        assert!(
            vpce_endpoint(
                "ap-northeast-1",
                "vpce-0123456789abcdef0-abc.kms.ap-northeast-1.vpce.amazonaws.com"
            )
            .is_ok()
        );
        for host in [
            "169.254.169.254",
            "https://kms.ap-northeast-1.amazonaws.com/",
            "vpce-abcde.kms.ap-southeast-1.vpce.amazonaws.com",
            "evil.kms.ap-northeast-1.vpce.amazonaws.com",
            "vpce-0123456789/evil.kms.ap-northeast-1.vpce.amazonaws.com",
        ] {
            assert!(vpce_endpoint("ap-northeast-1", host).is_err());
        }
    }
    #[test]
    fn credential_cache_requires_pinned_role_and_future_expiry() {
        let role = values()[3].clone();
        let mut value = serde_json::json!({"RoleArn":role,"AccessKeyId":"AKIDEXAMPLE","SecretAccessKey":"fake-secret","Token":"fake-token","Expiration":"2099-01-01T00:00:00Z"});
        assert!(parse_credentials(&serde_json::to_vec(&value).unwrap(), &role).is_ok());
        assert!(parse_credentials(&serde_json::to_vec(&value).unwrap(), "different-role").is_err());
        value["Expiration"] = serde_json::json!("2000-01-01T00:00:00Z");
        assert!(parse_credentials(&serde_json::to_vec(&value).unwrap(), &role).is_err());
    }
}
