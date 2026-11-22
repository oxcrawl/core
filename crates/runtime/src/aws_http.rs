//! Shared CPU-only SigV4 signing for ring-transported AWS requests.
use aws_credential_types::Credentials;
use aws_sigv4::{
    http_request::{SignableBody, SignableRequest, SigningSettings, sign},
    sign::v4,
};
use crawl4rs_core::{CrawlError, FetchRequest};
use std::time::{Duration, SystemTime};

pub(crate) fn signed_post(
    endpoint: String,
    region: &str,
    service: &str,
    credentials: Credentials,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> Result<FetchRequest, CrawlError> {
    let identity = credentials.into();
    let parameters = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(SystemTime::now())
        .settings(SigningSettings::default())
        .build()
        .map_err(|_| CrawlError::fetch("AWS request authentication failed"))?
        .into();
    let request = SignableRequest::new(
        "POST",
        &endpoint,
        headers
            .iter()
            .map(|(k, v): &(String, String)| (k.as_str(), v.as_str())),
        SignableBody::Bytes(&body),
    )
    .map_err(|_| CrawlError::fetch("AWS request authentication failed"))?;
    let (instructions, _) = sign(request, &parameters)
        .map_err(|_| CrawlError::fetch("AWS request authentication failed"))?
        .into_parts();
    let mut headers = headers;
    headers.extend(instructions.headers().map(|(k, v)| (k.into(), v.into())));
    Ok(FetchRequest {
        url: endpoint,
        method: "POST".into(),
        headers,
        body,
        timeout: Duration::from_secs(5),
        follow_redirects: false,
        ..Default::default()
    })
}
