//! Authenticated loopback endpoint for the S3 client's container credential provider.
use crawl4rs::{NativeS3Credentials, UringEngine, refresh_native_s3_credentials};
use crawl4rs_fetch_uring::{RingHttpIngress, RingHttpRequest, read_credential_token};
use std::{io, net::SocketAddr, path::PathBuf, time::Duration};
use subtle::ConstantTimeEq;
use crawl4rs_async::sync::watch;

fn authorize(wire: &[u8], token: &[u8; 64]) -> Result<(), &'static str> {
    let wire = std::str::from_utf8(wire).map_err(|_| "400 Bad Request")?;
    let (head, body) = wire.split_once("\r\n\r\n").ok_or("400 Bad Request")?;
    let mut lines = head.split("\r\n");
    if lines.next() != Some("GET /credentials HTTP/1.1") {
        return Err("404 Not Found");
    }
    if !body.is_empty() {
        return Err("400 Bad Request");
    }
    let mut authorization = None;
    for line in lines {
        let (name, value) = line.split_once(':').ok_or("400 Bad Request")?;
        if name.eq_ignore_ascii_case("authorization")
            && authorization.replace(value.trim()).is_some()
        {
            return Err("400 Bad Request");
        }
    }
    if !authorization.is_some_and(|value| bool::from(value.as_bytes().ct_eq(token))) {
        return Err("403 Forbidden");
    }
    Ok(())
}

fn response(status: &str, body: &[u8]) -> Vec<u8> {
    let mut wire = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len(),
    ).into_bytes();
    wire.extend_from_slice(body);
    wire
}

async fn refresh(engine: &UringEngine, cache: watch::Sender<Option<NativeS3Credentials>>) {
    loop {
        let result = crawl4rs_async::timeout(
            Duration::from_secs(10),
            refresh_native_s3_credentials(engine),
        )
        .await;
        let delay = match result {
            Ok(Ok(credentials)) => {
                let delay = credentials
                    .remaining()
                    .saturating_sub(Duration::from_secs(180));
                cache.send_replace(Some(credentials));
                delay.max(Duration::from_secs(5))
            }
            _ => {
                tracing::warn!("native S3 credential refresh failed");
                Duration::from_secs(5)
            }
        };
        crawl4rs_async::sleep(delay).await;
    }
}

pub async fn serve_native_s3_credentials() -> io::Result<()> {
    let directory = std::env::var_os("CREDENTIALS_DIRECTORY")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "CREDENTIALS_DIRECTORY required",
            )
        })?;
    let token = read_credential_token(&directory.join("core-s3-token"))?;
    let termination = crawl4rs_async::signal::unix::signal(
        crawl4rs_async::signal::unix::SignalKind::terminate(),
    );
    let engine = UringEngine::start(1, false).await?;
    let mut ingress =
        match RingHttpIngress::start_credentials(SocketAddr::from(([127, 0, 0, 1], 19673))) {
            Ok(ingress) => ingress,
            Err(error) => {
                engine.shutdown().await?;
                return Err(error);
            }
        };

    let (sender, cache) = watch::channel(None);
    let result = {
        let refreshing = refresh(&engine, sender);
        let interrupt = crawl4rs_async::signal::ctrl_c();
        crawl4rs_async::pin!(refreshing, interrupt, termination);
        loop {
            crawl4rs_async::select! {
                _ = &mut refreshing => break Err(io::Error::other("credential refresher stopped")),
                result = &mut interrupt => break result,
                _ = &mut termination => break Ok(()),
                request = ingress.requests.recv() => {
                    let Some(RingHttpRequest { wire, reply }) = request else {
                        break Err(io::Error::other("credential ingress stopped"));
                    };
                    let authorization = crawl4rs_core::run_cpu(move || authorize(&wire, &token)).await;
                    let wire = match authorization {
                        Err(status) => response(status, b"{}"),
                        Ok(()) => match cache.borrow().as_ref().and_then(NativeS3Credentials::document) {
                            Some(document) => response("200 OK", document),
                            None => response("503 Service Unavailable", b"{}"),
                        },
                    };
                    let _ = reply.try_send(wire);
                }
            }
        }
    };
    ingress.requests.close();
    while ingress.requests.try_recv().is_ok() {}
    ingress.shutdown().await;
    engine.shutdown().await?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_credential_token_file_has_a_strict_ring_read_bound() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("core-s3-token");
        std::fs::write(&path, [b'a'; 64]).unwrap();
        assert_eq!(read_credential_token(&path).unwrap(), [b'a'; 64]);
        for token in [vec![b'a'; 63], vec![b'a'; 65], vec![b'x'; 64]] {
            std::fs::write(&path, token).unwrap();
            assert!(read_credential_token(&path).is_err());
        }
        let link = directory.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(read_credential_token(&link).is_err());
    }

    #[test]
    fn authentication_rejects_missing_duplicate_and_invalid_credentials() {
        let token = [b'a'; 64];
        let good = "a".repeat(64);
        let request = |headers: &str, body: &str| {
            format!("GET /credentials HTTP/1.1\r\nHost: 127.0.0.1\r\n{headers}\r\n{body}")
        };
        let auth = format!("Authorization: {good}\r\n");
        assert!(authorize(request(&auth, "").as_bytes(), &token).is_ok());
        assert_eq!(
            authorize(request("", "").as_bytes(), &token),
            Err("403 Forbidden")
        );
        assert_eq!(
            authorize(request("Authorization: wrong\r\n", "").as_bytes(), &token),
            Err("403 Forbidden")
        );
        assert_eq!(
            authorize(request(&format!("{auth}{auth}"), "").as_bytes(), &token),
            Err("400 Bad Request")
        );
        assert_eq!(
            authorize(request(&auth, "hello").as_bytes(), &token),
            Err("400 Bad Request")
        );
    }

    #[tokio::test]
    async fn native_credential_ingress_accepts_sdk_get_without_content_length() {
        use std::io::{Read, Write};

        assert!(RingHttpIngress::start_credentials("0.0.0.0:0".parse().unwrap()).is_err());
        let address = SocketAddr::from((
            [127, 0, 0, 1],
            crawl4rs_fetch_uring::ephemeral_loopback_port().unwrap(),
        ));
        let mut ingress = RingHttpIngress::start_credentials(address).unwrap();
        let client = std::thread::spawn(move || {
            let mut socket = std::net::TcpStream::connect(address).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(4)))
                .unwrap();
            write!(
                socket,
                "GET /credentials HTTP/1.1\r\nHost: {address}\r\nAuthorization: {}\r\n\r\n",
                "a".repeat(64)
            )
            .unwrap();
            let mut bytes = String::new();
            socket.read_to_string(&mut bytes).unwrap();
            assert!(bytes.starts_with("HTTP/1.1 200 OK\r\n"));
            assert!(bytes.contains("Cache-Control: no-store\r\n"));
            assert!(bytes.ends_with(r#"{"fixture":true}"#));
        });
        let request = tokio::time::timeout(Duration::from_secs(3), ingress.requests.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(authorize(&request.wire, &[b'a'; 64]).is_ok());
        request
            .reply
            .try_send(response("200 OK", br#"{"fixture":true}"#))
            .unwrap();
        ingress.shutdown().await;
        client.join().unwrap();
    }
}
