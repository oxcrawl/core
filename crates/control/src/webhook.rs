use crate::error::ControlError;
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use http_body_util::Full;
use hyper::Request;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub fn sign(secret: &str, body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    let mut out = String::from("sha256=");
    const HEX: &[u8] = b"0123456789abcdef";
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

/// POST the event body. The signature is in `x-crawl-signature`. Delivery does not block the fetch.
/// Returns the HTTP status on a 2xx response.
pub async fn deliver(url: &str, secret: Option<&str>, body: &[u8]) -> Result<u16, ControlError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    crawl4rs_core::screen_public_url(url)
        .await
        .map_err(ControlError::msg)?;
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_webpki_roots()
        .https_or_http()
        .enable_http1()
        .build();
    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build(connector);
    let mut request = Request::builder()
        .method("POST")
        .uri(url)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::copy_from_slice(body)))
        .map_err(|err| ControlError::msg(err.to_string()))?;
    if let Some(secret) = secret {
        request.headers_mut().insert(
            "x-crawl-signature",
            sign(secret, body)
                .parse()
                .map_err(|err: hyper::header::InvalidHeaderValue| {
                    ControlError::msg(err.to_string())
                })?,
        );
    }
    let response = client
        .request(request)
        .await
        .map_err(|err| ControlError::msg(err.to_string()))?;
    let status = response.status();
    if status.is_success() {
        Ok(status.as_u16())
    } else {
        Err(ControlError::msg(format!("webhook status {status}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_is_stable() {
        let first = sign("secret", b"{\"kind\":\"page\"}");
        let second = sign("secret", b"{\"kind\":\"page\"}");
        assert_eq!(first, second);
        assert!(first.starts_with("sha256="));
        assert_ne!(first, sign("other", b"{\"kind\":\"page\"}"));
    }
}
