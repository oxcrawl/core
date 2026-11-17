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
pub fn companion(
    base: &[u8],
    identity: &str,
    public_key: &[u8],
) -> Result<(Vec<u8>, String), CrawlError> {
    let text = std::str::from_utf8(base).map_err(|_| invalid())?;
    if !text.contains("\"oxcrawl-signature-version\": 3\n") {
        return Err(invalid());
    }
    let (fields, last) = text
        .rsplit_once("\n\"@signature-params\": ")
        .ok_or_else(invalid)?;
    let (components, params) = last.split_once(");created=").ok_or_else(invalid)?;
    let (_, keyrest) = params.split_once(";keyid=\"").ok_or_else(invalid)?;
    let (old_key, _) = keyrest.split_once('"').ok_or_else(invalid)?;
    let params = format!("{components} \"@authority\" \"signature-agent\");created={params}")
        .replace(
            &format!(";keyid=\"{old_key}\""),
            &format!(";keyid=\"{}\"", thumbprint(public_key)?),
        )
        .replace(";tag=\"oxcrawl-request-v3\"", ";tag=\"web-bot-auth\"");
    let origin = url::Url::parse(identity).map_err(|_| invalid())?;
    let authority = origin[url::Position::BeforeHost..url::Position::AfterPort].to_string();
    // @authority belongs to the target, not to the signer directory.
    let uri = text
        .lines()
        .nth(1)
        .and_then(|v| v.strip_prefix("\"@target-uri\": "))
        .ok_or_else(invalid)?;
    let target = url::Url::parse(uri).map_err(|_| invalid())?;
    let target_authority = &target[url::Position::BeforeHost..url::Position::AfterPort];
    if authority.is_empty() {
        return Err(invalid());
    }
    let base = format!(
        "{fields}\n\"@authority\": {target_authority}\n\"signature-agent\": \"{}\"\n\"@signature-params\": {params}",
        origin.origin().ascii_serialization()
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
    let mut input = format!("crawl={params}");
    let mut signature = format!("crawl=:{}:", STANDARD.encode(&bundle.crawl));
    if let Some(bot) = &bundle.bot {
        let (bytes, params) = companion(base, identity, key)?;
        verify_raw_signature(key, &bytes, bot)?;
        input.push_str(&format!(", bot={params}"));
        signature.push_str(&format!(", bot=:{}:", STANDARD.encode(bot)));
    } else if text.contains("\"oxcrawl-signature-version\": 3\n") {
        return Err(invalid());
    }
    Ok((input, signature))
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
