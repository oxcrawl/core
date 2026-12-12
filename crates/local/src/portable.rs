//! Portable fetch for macOS and Windows.
//!
//! HTTP GET goes through the ureq client. Socket and DNS work stay inside that
//! library. HTML becomes Markdown through `oxcrawl-html`. This path does not
//! fetch robots.txt. It is not the Linux io_uring engine.

use std::io::ErrorKind;
use std::time::{Duration, Instant};

use oxcrawl_core::{CrawlerRunConfig, FetchedPage, MAX_BODY_BYTES, PageProcessor};
use oxcrawl_html::HtmlProcessor;
use url::Url;

use crate::{LocalFetchMode, LocalPage, PageQuery};

const MAX_REDIRECTS: u32 = 5;

struct Got {
    status: u16,
    final_url: String,
    content_type: String,
    body: Vec<u8>,
}

enum GetError {
    Transport(String),
    TooLarge,
}

pub(crate) fn fetch(query: &PageQuery) -> LocalPage {
    if query.fetch_mode == LocalFetchMode::Browser {
        return LocalPage::failed(
            &query.url,
            "browser_unavailable",
            "browser",
            "fetch_mode=browser uses the Linux engine when Chromium is installed",
        );
    }
    let page_url = match Url::parse(&query.url) {
        Ok(url) if url.scheme() == "http" || url.scheme() == "https" => url,
        _ => {
            return LocalPage::failed(
                &query.url,
                "invalid_url",
                "validation",
                "url must be an http or https URL",
            );
        }
    };
    let deadline = Instant::now() + Duration::from_millis(query.page_timeout_ms);
    let ua = oxcrawl_core::default_user_agent();
    let response = match get(&page_url, &ua, deadline, MAX_BODY_BYTES) {
        Ok(response) => response,
        Err(GetError::TooLarge) => {
            return LocalPage::failed(
                &query.url,
                "incomplete_body",
                "http",
                "response exceeds the body limit",
            );
        }
        Err(GetError::Transport(error)) => {
            return LocalPage::failed(&query.url, "fetch_failed", "acquisition", error);
        }
    };
    let markdown = html_to_markdown(
        &query.url,
        &response.final_url,
        response.status,
        &response.content_type,
        &response.body,
    );
    let success = (200..300).contains(&response.status);
    LocalPage {
        url: query.url.clone(),
        final_url: response.final_url,
        success,
        status_code: Some(response.status),
        markdown,
        failure_code: (!success).then(|| "http_status".to_owned()),
        failure_stage: (!success).then(|| "http".to_owned()),
        message: if success {
            String::new()
        } else {
            format!("HTTP {}", response.status)
        },
    }
}

/// Fetches pages on a bounded set of threads. ureq is synchronous, so each
/// worker blocks in that client instead of the io_uring engine.
pub(crate) fn fetch_many(queries: &[PageQuery]) -> Vec<LocalPage> {
    if queries.is_empty() {
        return vec![LocalPage::failed(
            "",
            "invalid_options",
            "validation",
            "urls must not be empty",
        )];
    }
    let workers = queries.len().min(crate::LOCAL_IN_FLIGHT).max(1);
    std::thread::scope(|scope| {
        let queue = std::sync::Arc::new(std::sync::Mutex::new(queries.iter().enumerate()));
        let (tx, rx) = std::sync::mpsc::channel();
        for _ in 0..workers.min(queries.len()) {
            let tx = tx.clone();
            let queue = std::sync::Arc::clone(&queue);
            scope.spawn(move || {
                loop {
                    let next = queue.lock().expect("portable fetch queue").next();
                    let Some((index, query)) = next else {
                        break;
                    };
                    let page = fetch(query);
                    if tx.send((index, page)).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        let mut slots = vec![None; queries.len()];
        for (index, page) in rx {
            slots[index] = Some(page);
        }
        slots
            .into_iter()
            .map(|page| {
                page.unwrap_or_else(|| {
                    LocalPage::failed("", "fetch_failed", "acquisition", "no page")
                })
            })
            .collect()
    })
}

fn get(url: &Url, ua: &str, deadline: Instant, limit: usize) -> Result<Got, GetError> {
    let timeout = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1));
    let agent = ureq::AgentBuilder::new()
        .timeout(timeout)
        .redirects(MAX_REDIRECTS)
        .build();
    let response = match agent
        .get(url.as_str())
        .set("User-Agent", ua)
        .set(
            "Accept",
            "text/html,application/xhtml+xml,text/plain;q=0.8,*/*;q=0.5",
        )
        .call()
    {
        Ok(response) => response,
        Err(ureq::Error::Status(_, response)) => response,
        Err(error) => return Err(GetError::Transport(error.to_string())),
    };
    let status = response.status();
    let final_url = response.get_url().to_owned();
    let content_type = response.header("content-type").unwrap_or("").to_owned();
    let body = read_limited(response.into_reader(), limit).map_err(|error| {
        if error.kind() == ErrorKind::InvalidData {
            GetError::TooLarge
        } else {
            GetError::Transport(error.to_string())
        }
    })?;
    Ok(Got {
        status,
        final_url,
        content_type,
        body,
    })
}

fn read_limited(mut reader: impl std::io::Read, limit: usize) -> std::io::Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut chunk = [0u8; 8192];
    while body.len() < limit {
        let room = (limit - body.len()).min(chunk.len());
        let read = std::io::Read::read(&mut reader, &mut chunk[..room])?;
        if read == 0 {
            return Ok(body);
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let mut extra = [0u8; 1];
    if std::io::Read::read(&mut reader, &mut extra)? > 0 {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            "response exceeds the body limit",
        ));
    }
    Ok(body)
}

fn html_to_markdown(
    url: &str,
    final_url: &str,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> String {
    let page = FetchedPage {
        url: url.to_owned(),
        final_url: final_url.to_owned(),
        status,
        headers: vec![("content-type".to_owned(), content_type.to_owned())],
        body: body.to_vec(),
        ..FetchedPage::default()
    };
    HtmlProcessor
        .process(&page, &CrawlerRunConfig::default())
        .markdown
        .raw
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_mode_is_not_portable() {
        let page = fetch(&PageQuery {
            url: "https://example.com".into(),
            fetch_mode: LocalFetchMode::Browser,
            page_timeout_ms: 1_000,
        });
        assert_eq!(page.failure_code.as_deref(), Some("browser_unavailable"));
    }

    #[test]
    fn portable_fetch_returns_markdown_without_robots() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for _ in 0..8 {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                while request.len() < 8192 {
                    if std::io::Read::read(&mut stream, &mut byte).ok() != Some(1) {
                        break;
                    }
                    request.push(byte[0]);
                    if request.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let _ = String::from_utf8_lossy(&request);
                let content_type = "text/html";
                let body =
                    b"<html><body><h1>Local page</h1><p>Integration</p></body></html>".as_slice();
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut stream, header.as_bytes());
                let _ = std::io::Write::write_all(&mut stream, body);
            }
        });
        let page = fetch(&PageQuery {
            url: format!("http://127.0.0.1:{port}/"),
            fetch_mode: LocalFetchMode::Http,
            page_timeout_ms: 5_000,
        });
        assert!(page.success, "{page:?}");
        assert!(
            page.markdown.contains("Integration"),
            "markdown: {}",
            page.markdown
        );
        let blocked_path = fetch(&PageQuery {
            url: format!("http://127.0.0.1:{port}/private"),
            fetch_mode: LocalFetchMode::Http,
            page_timeout_ms: 5_000,
        });
        assert!(blocked_path.success, "{blocked_path:?}");
        assert!(blocked_path.markdown.contains("Integration"));
    }

    #[test]
    fn portable_batch_overlaps_two_requests() {
        use std::sync::{Condvar, Mutex};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = std::sync::Arc::new((Mutex::new(0usize), Condvar::new()));
        std::thread::spawn(move || {
            for _ in 0..2 {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let state = std::sync::Arc::clone(&state);
                std::thread::spawn(move || {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut request = Vec::new();
                    let mut byte = [0u8; 1];
                    while request.len() < 8192 {
                        if std::io::Read::read(&mut stream, &mut byte).ok() != Some(1) {
                            break;
                        }
                        request.push(byte[0]);
                        if request.ends_with(b"\r\n\r\n") {
                            break;
                        }
                    }
                    {
                        let (lock, cvar) = &*state;
                        let mut arrived = lock.lock().expect("arrival lock");
                        *arrived += 1;
                        if *arrived >= 2 {
                            cvar.notify_all();
                        } else {
                            let (guard, _) = cvar
                                .wait_timeout(arrived, Duration::from_secs(3))
                                .expect("arrival wait");
                            drop(guard);
                        }
                    }
                    let body = b"<html><body><h1>Local page</h1><p>Integration</p></body></html>"
                        .as_slice();
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = std::io::Write::write_all(&mut stream, header.as_bytes());
                    let _ = std::io::Write::write_all(&mut stream, body);
                });
            }
        });
        let started = Instant::now();
        let pages = fetch_many(&[
            PageQuery {
                url: format!("http://127.0.0.1:{port}/one"),
                fetch_mode: LocalFetchMode::Http,
                page_timeout_ms: 5_000,
            },
            PageQuery {
                url: format!("http://127.0.0.1:{port}/two"),
                fetch_mode: LocalFetchMode::Http,
                page_timeout_ms: 5_000,
            },
        ]);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "elapsed {:?}",
            started.elapsed()
        );
        assert_eq!(pages.len(), 2);
        assert!(pages.iter().all(|page| page.success), "{pages:?}");
        assert!(
            pages
                .iter()
                .all(|page| page.markdown.contains("Integration"))
        );
    }
}
