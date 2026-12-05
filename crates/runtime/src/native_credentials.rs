//! Scoped S3 credentials for Tokyo native Core. All HTTP goes through the ring.
use aws_credential_types::Credentials;
use crawl4rs_core::{CrawlError, FetchRequest, Fetcher, run_cpu};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime};

const REGION: &str = "ap-northeast-1";
const ROLE_NAME: &str = "oxcrawl-native-core-runtime";
const SESSION: &str = "native-core";
const IMDS: &str = "http://169.254.169.254/latest";
const STS: &str = "https://sts.ap-northeast-1.amazonaws.com/";
const MAX_DOCUMENT: usize = 16 * 1024;

fn invalid() -> CrawlError {
    CrawlError::fetch("invalid native S3 credential response")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstanceIdentity {
    account_id: String,
}

impl InstanceIdentity {
    fn account_id(document: &[u8]) -> Result<String, CrawlError> {
        let identity: Self = serde_json::from_slice(document).map_err(|_| invalid())?;
        let account_id = identity.account_id;
        if account_id.len() != 12 || !account_id.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(invalid());
        }
        Ok(account_id)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Fields {
    access_key_id: String,
    secret_access_key: String,
    #[serde(alias = "SessionToken")]
    token: String,
    expiration: String,
}

impl Fields {
    fn expiry(&self) -> Result<SystemTime, CrawlError> {
        if [&self.access_key_id, &self.secret_access_key, &self.token]
            .into_iter()
            .any(|field| {
                field.is_empty()
                    || field.len() > 8192
                    || !field.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
            })
        {
            return Err(invalid());
        }
        let time = time::OffsetDateTime::parse(
            &self.expiration,
            &time::format_description::well_known::Rfc3339,
        )
        .map_err(|_| invalid())?;
        SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_secs(
                u64::try_from(time.unix_timestamp()).map_err(|_| invalid())?,
            ))
            .filter(|expiry| *expiry > SystemTime::now() + Duration::from_secs(60))
            .ok_or_else(invalid)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AssumeRoleResponse {
    assume_role_result: AssumeRoleResult,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AssumeRoleResult {
    credentials: Fields,
    assumed_role_user: AssumedRoleUser,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AssumedRoleUser {
    arn: String,
}

/// Short-lived credentials for the configured S3 role.
pub struct NativeS3Credentials {
    document: Vec<u8>,
    expires: SystemTime,
}

impl std::fmt::Debug for NativeS3Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeS3Credentials")
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

impl NativeS3Credentials {
    pub fn document(&self) -> Option<&[u8]> {
        (self.remaining() > Duration::from_secs(60)).then_some(&self.document)
    }

    pub fn remaining(&self) -> Duration {
        self.expires
            .duration_since(SystemTime::now())
            .unwrap_or_default()
    }
}

async fn fetch(
    transport: &impl Fetcher,
    mut request: FetchRequest,
    limit: usize,
) -> Result<Vec<u8>, CrawlError> {
    request.follow_redirects = false;
    request.identity_body_limit = Some(limit);
    request
        .headers
        .push(("accept-encoding".into(), "identity".into()));
    let response = transport
        .fetch(request)
        .await
        .map_err(|_| CrawlError::fetch("native S3 credential upstream unavailable"))?;
    if response.status != 200 || response.truncated || response.body.len() > limit {
        return Err(invalid());
    }
    Ok(response.body)
}

async fn imds(
    transport: &impl Fetcher,
    method: &str,
    path: &str,
    header: (&str, &str),
    limit: usize,
) -> Result<Vec<u8>, CrawlError> {
    fetch(
        transport,
        FetchRequest {
            url: format!("{IMDS}{path}"),
            method: method.into(),
            headers: vec![(header.0.into(), header.1.into())],
            timeout: Duration::from_secs(2),
            ..Default::default()
        },
        limit,
    )
    .await
}

fn assume_request(instance: Vec<u8>, account_id: &str) -> Result<FetchRequest, CrawlError> {
    let fields: Fields = serde_json::from_slice(&instance).map_err(|_| invalid())?;
    let expiry = fields.expiry()?;
    let credentials = Credentials::new(
        fields.access_key_id,
        fields.secret_access_key,
        Some(fields.token),
        Some(expiry),
        "native-core-imdsv2",
    );
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Action", "AssumeRole")
        .append_pair("Version", "2011-06-15")
        .append_pair(
            "RoleArn",
            &format!("arn:aws:iam::{account_id}:role/{ROLE_NAME}"),
        )
        .append_pair("RoleSessionName", SESSION)
        .append_pair("DurationSeconds", "900")
        .finish()
        .into_bytes();
    crate::aws_http::signed_post(
        STS.into(),
        REGION,
        "sts",
        credentials,
        vec![(
            "content-type".into(),
            "application/x-www-form-urlencoded".into(),
        )],
        body,
    )
}

fn parse_assumed_role(body: &[u8], account_id: &str) -> Result<NativeS3Credentials, CrawlError> {
    let response: AssumeRoleResponse = quick_xml::de::from_reader(body).map_err(|_| invalid())?;
    let result = response.assume_role_result;
    if result.assumed_role_user.arn
        != format!("arn:aws:sts::{account_id}:assumed-role/{ROLE_NAME}/{SESSION}")
    {
        return Err(invalid());
    }
    let expires = result.credentials.expiry()?;
    let document = serde_json::to_vec(&result.credentials).map_err(|_| invalid())?;
    Ok(NativeS3Credentials { document, expires })
}

/// Use the instance profile as the source for the scoped STS role in the instance account.
pub async fn refresh_native_s3_credentials(
    transport: &impl Fetcher,
) -> Result<NativeS3Credentials, CrawlError> {
    let token = imds(
        transport,
        "PUT",
        "/api/token",
        ("x-aws-ec2-metadata-token-ttl-seconds", "60"),
        4096,
    )
    .await?;
    let token = std::str::from_utf8(&token).map_err(|_| invalid())?;
    if token.is_empty() || !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(invalid());
    }
    const ROLE_PATH: &str = "/meta-data/iam/security-credentials/";
    let header = ("x-aws-ec2-metadata-token", token);
    let role = imds(transport, "GET", ROLE_PATH, header, 128).await?;
    let role = std::str::from_utf8(&role).map_err(|_| invalid())?.trim();
    if role.is_empty()
        || role.len() > 64
        || role == "."
        || role == ".."
        || !role
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+=,.@_-".contains(&b))
    {
        return Err(invalid());
    }
    let instance_path = format!("{ROLE_PATH}{role}");
    let (instance, identity) = tokio::try_join!(
        imds(transport, "GET", &instance_path, header, MAX_DOCUMENT),
        imds(
            transport,
            "GET",
            "/dynamic/instance-identity/document",
            header,
            MAX_DOCUMENT,
        ),
    )?;
    let (request, account_id) = run_cpu(move || -> Result<_, CrawlError> {
        let account_id = InstanceIdentity::account_id(&identity)?;
        let request = assume_request(instance, &account_id)?;
        Ok((request, account_id))
    })
    .await?;
    let response = fetch(transport, request, MAX_DOCUMENT).await?;
    run_cpu(move || parse_assumed_role(&response, &account_id)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::FetchedPage;
    use std::{collections::VecDeque, sync::Mutex};

    #[test]
    fn credentials_debug_omits_the_document() {
        let credentials = NativeS3Credentials {
            document: b"fixture-secret".to_vec(),
            expires: SystemTime::UNIX_EPOCH,
        };
        let debug = format!("{credentials:?}");
        assert!(debug.contains("expires"));
        assert!(!debug.contains("document"));
        assert!(!debug.contains("fixture-secret"));
    }

    const INSTANCE: &[u8] = br#"{"Code":"Success","AccessKeyId":"SOURCE_KEY","SecretAccessKey":"source-secret","Token":"source-token","Expiration":"2099-01-01T00:00:00Z"}"#;

    const ACCOUNT: &str = "012345678901";
    const IDENTITY: &[u8] = br#"{"accountId":"012345678901","region":"ap-northeast-1"}"#;
    const SESSION_ARN: &str =
        "arn:aws:sts::012345678901:assumed-role/oxcrawl-native-core-runtime/native-core";

    fn assumed(arn: &str, expires: &str) -> Vec<u8> {
        format!(r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleResult>
    <AssumedRoleUser><Arn>{arn}</Arn><AssumedRoleId>fixture:native-core</AssumedRoleId></AssumedRoleUser>
    <Credentials><AccessKeyId>SCOPED_KEY</AccessKeyId><SecretAccessKey>scoped-secret</SecretAccessKey>
      <SessionToken>scoped-token</SessionToken><Expiration>{expires}</Expiration></Credentials>
  </AssumeRoleResult><ResponseMetadata><RequestId>fixture</RequestId></ResponseMetadata>
</AssumeRoleResponse>"#).into_bytes()
    }

    #[derive(Default)]
    struct Transport {
        responses: Mutex<VecDeque<Vec<u8>>>,
        requests: Mutex<Vec<FetchRequest>>,
    }

    #[async_trait::async_trait]
    impl Fetcher for Transport {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.requests.lock().unwrap().push(request);
            let body = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request");
            Ok(FetchedPage {
                status: 200,
                body,
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    async fn imds_v2_credentials_sign_only_the_scoped_sts_request() {
        let transport = Transport {
            responses: Mutex::new(VecDeque::from([
                b"metadata-token".to_vec(),
                b"fixture-role\n".to_vec(),
                INSTANCE.to_vec(),
                IDENTITY.to_vec(),
                assumed(SESSION_ARN, "2099-01-01T00:00:00Z"),
            ])),
            ..Default::default()
        };
        let credentials = refresh_native_s3_credentials(&transport).await.unwrap();
        let document: serde_json::Value =
            serde_json::from_slice(credentials.document().unwrap()).unwrap();
        assert_eq!(
            document,
            serde_json::json!({
                "AccessKeyId":"SCOPED_KEY", "SecretAccessKey":"scoped-secret",
                "Token":"scoped-token", "Expiration":"2099-01-01T00:00:00Z"
            })
        );
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[0].method, "PUT");
        assert_eq!(requests[0].url, format!("{IMDS}/api/token"));
        assert!(
            requests[0]
                .headers
                .iter()
                .any(|(key, value)| key == "x-aws-ec2-metadata-token-ttl-seconds" && value == "60")
        );
        assert_eq!(
            requests[2].url,
            format!("{IMDS}/meta-data/iam/security-credentials/fixture-role")
        );
        assert_eq!(
            requests[3].url,
            format!("{IMDS}/dynamic/instance-identity/document")
        );
        for request in &requests[1..4] {
            assert_eq!(request.method, "GET");
            assert!(
                request
                    .headers
                    .iter()
                    .any(|(key, value)| key == "x-aws-ec2-metadata-token"
                        && value == "metadata-token")
            );
        }
        for request in requests.iter() {
            assert!(!request.follow_redirects);
            assert!(
                request
                    .identity_body_limit
                    .is_some_and(|size| size <= MAX_DOCUMENT)
            );
        }
        let sts = &requests[4];
        assert_eq!(sts.url, STS);
        assert_eq!(sts.method, "POST");
        assert!(sts.headers.iter().any(|(key, value)| key == "authorization"
            && value.contains("Credential=SOURCE_KEY/")
            && value.contains("/ap-northeast-1/sts/aws4_request")));
        assert!(
            sts.headers
                .iter()
                .any(|(key, value)| key == "x-amz-security-token" && value == "source-token")
        );
        let params: std::collections::HashMap<_, _> =
            url::form_urlencoded::parse(&sts.body).collect();
        assert_eq!(
            params.get("RoleArn").unwrap(),
            "arn:aws:iam::012345678901:role/oxcrawl-native-core-runtime"
        );
        assert_eq!(params.get("RoleSessionName").unwrap(), "native-core");
        assert_eq!(params.get("Action").unwrap(), "AssumeRole");
        assert_eq!(params.get("DurationSeconds").unwrap(), "900");
    }

    #[tokio::test]
    async fn unexpected_metadata_role_path_never_reaches_sts() {
        let transport = Transport {
            responses: Mutex::new(VecDeque::from([b"token".to_vec(), b"../../other".to_vec()])),
            ..Default::default()
        };
        assert!(refresh_native_s3_credentials(&transport).await.is_err());
        assert_eq!(transport.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn malformed_identity_document_never_reaches_sts() {
        for document in [
            b"{}".as_slice(),
            br#"{"accountId":123456789012}"#,
            br#"{"accountId":"01234567890"}"#,
            br#"{"accountId":"01234567890x"}"#,
            br#"{"accountId":"012345678901","accountId":"123456789012"}"#,
        ] {
            let transport = Transport {
                responses: Mutex::new(VecDeque::from([
                    b"metadata-token".to_vec(),
                    b"fixture-role".to_vec(),
                    INSTANCE.to_vec(),
                    document.to_vec(),
                ])),
                ..Default::default()
            };
            assert!(refresh_native_s3_credentials(&transport).await.is_err());
            assert_eq!(transport.requests.lock().unwrap().len(), 4);
        }
    }

    #[test]
    fn expired_and_mismatched_sts_responses_are_not_served() {
        assert!(
            parse_assumed_role(&assumed(SESSION_ARN, "2000-01-01T00:00:00Z"), ACCOUNT).is_err()
        );
        for arn in [
            "arn:aws:sts::123456789012:assumed-role/oxcrawl-native-core-runtime/native-core",
            "arn:aws:sts::012345678901:assumed-role/other-role/native-core",
            "arn:aws:sts::012345678901:assumed-role/oxcrawl-native-core-runtime/other-session",
        ] {
            assert!(parse_assumed_role(&assumed(arn, "2099-01-01T00:00:00Z"), ACCOUNT).is_err());
        }
        let expired = NativeS3Credentials {
            document: b"fixture".to_vec(),
            expires: SystemTime::UNIX_EPOCH,
        };
        assert!(expired.document().is_none());
    }
}
