//! Web Bot Auth companion signature over the already-authorized crawl message.
use crate::{CrawlError, request_signing::verify_raw_signature};
use aws_lc_rs::digest;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignatureBundle {
    pub crawl: Vec<u8>,
    pub bot: Option<Vec<u8>>,
}
fn invalid() -> CrawlError {
    CrawlError::fetch("invalid Web Bot Auth companion")
}
pub fn thumbprint(public_key: &[u8]) -> Result<String, CrawlError> {
    if public_key.len() != 32 {
        return Err(invalid());
    }
    let canonical = format!(
        "{{\"crv\":\"Ed25519\",\"kty\":\"OKP\",\"x\":\"{}\"}}",
        URL_SAFE_NO_PAD.encode(public_key)
    );
    Ok(URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, canonical.as_bytes()).as_ref()))
}
pub(crate) fn signature_agent(identity: &str) -> Result<String, CrawlError> {
    let url = url::Url::parse(identity).map_err(|_| invalid())?;
    if url.scheme() != "https" || url.host().is_none() {
        return Err(invalid());
    }
    Ok(format!("\"{}\"", url.origin().ascii_serialization()))
}

pub fn companion(
    base: &[u8],
    identity: &str,
    public_key: &[u8],
) -> Result<(Vec<u8>, String), CrawlError> {
    let text = std::str::from_utf8(base).map_err(|_| invalid())?;
    let (fields, last) = text
        .rsplit_once("\n\"@signature-params\": ")
        .ok_or_else(invalid)?;
    let (components, params) = last.split_once(");created=").ok_or_else(invalid)?;
    let (timing, key_and_tag) = params.split_once(";keyid=\"").ok_or_else(invalid)?;
    let (_, tag) = key_and_tag
        .split_once("\";alg=\"ed25519\";tag=\"")
        .ok_or_else(invalid)?;
    if !matches!(
        tag,
        "oxcrawl-request-v1\"" | "oxcrawl-request-v2\"" | "oxcrawl-request-v3\""
    ) {
        return Err(invalid());
    }
    let keyid = thumbprint(public_key)?;
    let params = format!(
        "{components} \"@authority\" \"signature-agent\");created={timing};keyid=\"{keyid}\";alg=\"ed25519\";tag=\"web-bot-auth\""
    );
    let agent = signature_agent(identity)?;
    // @authority belongs to the target, not to the signer directory.
    let uri = text
        .lines()
        .nth(1)
        .and_then(|v| v.strip_prefix("\"@target-uri\": "))
        .ok_or_else(invalid)?;
    let target = url::Url::parse(uri).map_err(|_| invalid())?;
    let target_authority = &target[url::Position::BeforeHost..url::Position::AfterPort];
    let base = format!(
        "{fields}\n\"@authority\": {target_authority}\n\"signature-agent\": {agent}\n\"@signature-params\": {params}"
    );
    Ok((base.into_bytes(), params))
}
pub fn headers(
    base: &[u8],
    identity: &str,
    key: &[u8],
    bundle: &SignatureBundle,
) -> Result<(String, String), CrawlError> {
    verify_raw_signature(key, base, &bundle.crawl)?;
    let text = std::str::from_utf8(base).map_err(|_| invalid())?;
    let params = text
        .rsplit_once("\n\"@signature-params\": ")
        .ok_or_else(invalid)?
        .1;
    let bot = bundle.bot.as_deref().ok_or_else(invalid)?;
    let (bytes, bot_params) = companion(base, identity, key)?;
    verify_raw_signature(key, &bytes, bot)?;
    Ok((
        format!("crawl={params}, bot={bot_params}"),
        format!(
            "crawl=:{}:, bot=:{}:",
            STANDARD.encode(&bundle.crawl),
            STANDARD.encode(bot)
        ),
    ))
}
pub fn directory_body(key: &[u8]) -> Result<String, CrawlError> {
    let kid = thumbprint(key)?;
    Ok(format!(
        "{{\"keys\":[{{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"x\":\"{}\",\"kid\":\"{kid}\"}}]}}",
        URL_SAFE_NO_PAD.encode(key)
    ))
}
pub fn directory_base(
    identity: &str,
    key: &[u8],
    created: u64,
) -> Result<(String, String), CrawlError> {
    let url = url::Url::parse(identity).map_err(|_| invalid())?;
    let authority = &url[url::Position::BeforeHost..url::Position::AfterPort];
    let body = directory_body(key)?;
    let digest = STANDARD.encode(digest::digest(&digest::SHA256, body.as_bytes()).as_ref());
    let params = format!(
        "(\"@authority\";req \"content-digest\");created={created};expires={};keyid=\"{}\";alg=\"ed25519\";tag=\"http-message-signatures-directory\"",
        created.checked_add(60).ok_or_else(invalid)?,
        thumbprint(key)?
    );
    Ok((
        format!(
            "\"@authority\";req: {authority}\n\"content-digest\": sha-256=:{digest}:\n\"@signature-params\": {params}"
        ),
        params,
    ))
}
