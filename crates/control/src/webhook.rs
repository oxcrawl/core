use crate::error::ControlError;
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use http_body_util::Full;
use hyper::Request;
use hyper_util::client::legacy::Client;
use oxcrawl_async::hyper_exec::IslandExecutor;
use sha2::Sha256;
use std::{future::Future, io, time::Duration};

type HmacSha256 = Hmac<Sha256>;
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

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

/// POSTs an event and returns the HTTP status after receiving 2xx headers.
/// When supplied, the secret signs the body in `x-crawl-signature`.
///
/// # Errors
///
/// Returns an error if the URL fails public-address screening, request
/// construction or transport fails, or the response is outside the 2xx range.
/// Screening and receipt of the response headers share a 10-second timeout.
pub async fn deliver(url: &str, secret: Option<&str>, body: &[u8]) -> Result<u16, ControlError> {
    oxcrawl_async::island::initialize();
    let url = url.to_string();
    let secret = secret.map(str::to_owned);
    let body = body.to_vec();
    oxcrawl_async::island::spawn(async move {
        deliver_before_deadline(
            &url,
            secret.as_deref(),
            &body,
            oxcrawl_core::screen_public_url(&url),
        )
        .await
    })
    .await
}

async fn deliver_before_deadline(
    url: &str,
    secret: Option<&str>,
    body: &[u8],
    screen: impl Future<Output = Result<(), String>>,
) -> Result<u16, ControlError> {
    // The deadline runs on the same Tokio island as the excluded HTTP transport.
    tokio::time::timeout(DELIVERY_TIMEOUT, async {
        screen.await.map_err(ControlError::msg)?;
        post_event(url, secret, body).await
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "webhook delivery deadline exceeded",
        )
    })?
}

async fn post_event(url: &str, secret: Option<&str>, body: &[u8]) -> Result<u16, ControlError> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
        .map_err(|error| ControlError::msg(format!("webhook tls: {error}")))?
        .https_or_http()
        .enable_http1()
        .build();
    let client: Client<_, Full<Bytes>> = Client::builder(IslandExecutor).build(connector);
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
    use tokio::net::TcpListener;

    #[test]
    fn signature_is_stable() {
        let first = sign("secret", b"{\"kind\":\"page\"}");
        let second = sign("secret", b"{\"kind\":\"page\"}");
        assert_eq!(first, second);
        assert!(first.starts_with("sha256="));
        assert_ne!(first, sign("other", b"{\"kind\":\"page\"}"));
    }

    #[tokio::test(start_paused = true)]
    async fn webhook_deadline_includes_public_address_screening() {
        let started = tokio::time::Instant::now();
        let error =
            deliver_before_deadline("https://example.com/", None, b"{}", std::future::pending())
                .await
                .unwrap_err();
        assert!(
            matches!(error, ControlError::Io(error) if error.kind() == io::ErrorKind::TimedOut)
        );
        assert_eq!(started.elapsed(), DELIVERY_TIMEOUT);
    }

    #[tokio::test]
    async fn webhook_deadline_includes_waiting_for_response_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/events", listener.local_addr().unwrap());
        let mut delivery = std::pin::pin!(deliver_before_deadline(
            &url,
            None,
            b"{}",
            std::future::ready(Ok(())),
        ));
        let (connection, _) = tokio::select! {
            accepted = listener.accept() => accepted.unwrap(),
            result = &mut delivery => panic!("delivery finished before the fixture accepted: {result:?}"),
        };

        // Keep the TCP connection open while withholding HTTP headers.
        tokio::time::pause();
        tokio::time::advance(DELIVERY_TIMEOUT).await;
        let error = delivery.await.unwrap_err();
        drop(connection);
        assert!(
            matches!(error, ControlError::Io(error) if error.kind() == io::ErrorKind::TimedOut)
        );
    }
}
