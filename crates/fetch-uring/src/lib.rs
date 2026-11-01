//! Linux io_uring fetch engine.
//!
//! Public entry point is [`UringEngine`], which implements the core [`Fetcher`]
//! trait. Inside each shard, connections are completion-driven state machines.

mod engine;
mod h2;
mod http1;
mod ktls;

pub use engine::{default_tls_config, DnsCache, UringEngine};
pub use ktls::{probe as ktls_probe, splice_to_file};

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::{FetchRequest, Fetcher};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    fn serve(body: &'static [u8], chunked: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for _ in 0..64 {
                let Ok((mut sock, _)) = listener.accept() else { break };
                sock.set_read_timeout(Some(Duration::from_secs(2))).ok();
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf);
                if chunked {
                    let msg = format!(
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(msg.as_bytes());
                    let _ = sock.write_all(body);
                    let _ = sock.write_all(b"\r\n0\r\n\r\n");
                } else {
                    let msg = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(msg.as_bytes());
                    let _ = sock.write_all(body);
                }
            }
        });
        port
    }

    fn req(url: String) -> FetchRequest {
        FetchRequest {
            url,
            timeout: Duration::from_secs(3),
            user_agent: "crawl4rs-test".into(),
            headers: Vec::new(),
            proxy: None,
            prefetch: false,
            http2_prior_knowledge: false,
            screenshot: false,
            pdf: false,
            js_code: None,
            wait_for: None,
            session_id: None,
            cookies: Vec::new(),
            browser: crawl4rs_core::BrowserConfig::default(),
        }
    }

    #[tokio::test]
    async fn http1_content_length() {
        let port = serve(b"<html><a href=\"/next\">n</a></html>", false);
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine
            .fetch(req(format!("http://127.0.0.1:{port}/")))
            .await
            .unwrap();
        assert_eq!(page.status, 200);
        assert!(page.body.windows(6).any(|w| w == b"<html>"));
    }

    #[tokio::test]
    async fn http1_many_keep_alive_or_close() {
        let port = serve(b"<html>many</html>", false);
        let engine = UringEngine::spawn(1, false).unwrap();
        for i in 0..32 {
            let page = engine
                .fetch(req(format!("http://127.0.0.1:{port}/m{i}")))
                .await
                .unwrap_or_else(|err| panic!("request {i}: {err}"));
            assert_eq!(page.status, 200, "request {i}");
            assert!(page.body.windows(4).any(|w| w == b"html"), "request {i}");
        }
    }

    #[tokio::test]
    async fn http1_chunked() {
        let port = serve(b"chunk-body", true);
        let engine = UringEngine::spawn(1, false).unwrap();
        let page = engine
            .fetch(req(format!("http://127.0.0.1:{port}/c")))
            .await
            .unwrap();
        assert_eq!(page.status, 200);
        assert_eq!(page.body, b"chunk-body");
    }
}
