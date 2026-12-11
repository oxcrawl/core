//! Portable fetch for macOS and Windows.
//!
//! HTTP GET goes through the ureq client. Socket and DNS work stay inside that
//! library. robots.txt Allow and Disallow are enforced here, and HTML becomes
//! Markdown through `crawl4rs-html`. This is not the Linux io_uring engine.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::time::{Duration, Instant};

use crawl4rs_core::{CrawlerRunConfig, FetchedPage, MAX_BODY_BYTES, PageProcessor};
use crawl4rs_html::HtmlProcessor;
use url::Url;

use crate::{LocalFetchMode, LocalPage, PageQuery};

const MAX_ROBOTS_BYTES: usize = 1024 * 1024;
const MAX_REDIRECTS: u32 = 5;

struct Rule {
    allow: bool,
    path: String,
}

#[derive(Default)]
struct Group {
    agents: Vec<String>,
    rules: Vec<Rule>,
}

enum RobotsDecision {
    Denied,
    Unavailable(String),
}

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
    let ua = crawl4rs_core::default_user_agent();
    let mut robots = HashMap::new();
    if let Err(decision) = check_robots(&page_url, &ua, deadline, &mut robots) {
        return robots_failure(&query.url, decision);
    }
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
    let final_parsed = Url::parse(&response.final_url).unwrap_or_else(|_| page_url.clone());
    if robot_path(&final_parsed) != robot_path(&page_url)
        && let Err(decision) = check_robots(&final_parsed, &ua, deadline, &mut robots)
    {
        return robots_failure(&query.url, decision);
    }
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

fn robots_failure(url: &str, decision: RobotsDecision) -> LocalPage {
    match decision {
        RobotsDecision::Denied => LocalPage::failed(
            url,
            "robots_denied",
            "robots",
            "Access denied by robots.txt",
        ),
        RobotsDecision::Unavailable(message) => {
            LocalPage::failed(url, "robots_unavailable", "robots", message)
        }
    }
}

fn check_robots(
    page: &Url,
    ua: &str,
    deadline: Instant,
    cache: &mut HashMap<String, Vec<Group>>,
) -> Result<(), RobotsDecision> {
    let origin = page.origin().ascii_serialization();
    if !cache.contains_key(&origin) {
        let rules = load_robots(page, ua, deadline)?;
        cache.insert(origin.clone(), rules);
    }
    let rules = cache.get(&origin).map(Vec::as_slice).unwrap_or(&[]);
    if allowed(rules, ua, &robot_path(page)) {
        Ok(())
    } else {
        Err(RobotsDecision::Denied)
    }
}

fn load_robots(page: &Url, ua: &str, deadline: Instant) -> Result<Vec<Group>, RobotsDecision> {
    let mut robots_url = page.clone();
    robots_url.set_path("/robots.txt");
    robots_url.set_query(None);
    robots_url.set_fragment(None);
    match get(&robots_url, ua, deadline, MAX_ROBOTS_BYTES) {
        Ok(response) if (200..300).contains(&response.status) => {
            let text = String::from_utf8_lossy(&response.body);
            Ok(parse_robots(&text))
        }
        Ok(response) if matches!(response.status, 404 | 410) => Ok(Vec::new()),
        Ok(response) => Err(RobotsDecision::Unavailable(format!(
            "robots.txt verification unavailable: HTTP {}",
            response.status
        ))),
        Err(GetError::TooLarge) => Err(RobotsDecision::Unavailable(
            "robots.txt verification unavailable: policy exceeds parsing limit".into(),
        )),
        Err(GetError::Transport(error)) => Err(RobotsDecision::Unavailable(format!(
            "robots.txt verification unavailable: {error}"
        ))),
    }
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

fn robot_path(url: &Url) -> String {
    let mut path = url.path().to_owned();
    if let Some(query) = url.query() {
        path.push('?');
        path.push_str(query);
    }
    path
}

fn parse_robots(body: &str) -> Vec<Group> {
    let mut groups = Vec::new();
    let mut group = Group::default();
    let mut records = false;
    for line in body.trim_start_matches('\u{feff}').lines() {
        let line = line.split('#').next().unwrap_or("").trim();
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if key.trim().eq_ignore_ascii_case("user-agent") {
            if records {
                groups.push(std::mem::take(&mut group));
                records = false;
            }
            group.agents.push(value.to_ascii_lowercase());
        } else if !group.agents.is_empty()
            && (key.trim().eq_ignore_ascii_case("allow")
                || key.trim().eq_ignore_ascii_case("disallow"))
        {
            records = true;
            group.rules.push(Rule {
                allow: key.trim().eq_ignore_ascii_case("allow"),
                path: normalize(value),
            });
        }
    }
    if !group.agents.is_empty() {
        groups.push(group);
    }
    groups
}

fn product(ua: &str) -> String {
    ua.split('/')
        .next()
        .unwrap_or(ua)
        .trim()
        .to_ascii_lowercase()
}

fn allowed(groups: &[Group], ua: &str, path: &str) -> bool {
    let path = normalize(path);
    let token = product(ua);
    let specific: Vec<&Group> = groups
        .iter()
        .filter(|group| group.agents.iter().any(|agent| agent == &token))
        .collect();
    let selected: Vec<&Group> = if specific.is_empty() {
        groups
            .iter()
            .filter(|group| group.agents.iter().any(|agent| agent == "*"))
            .collect()
    } else {
        specific
    };
    let mut winner: Option<(usize, bool)> = None;
    for group in selected {
        for rule in &group.rules {
            if rule.path.is_empty() || !pattern_matches(&rule.path, &path) {
                continue;
            }
            let len = rule
                .path
                .bytes()
                .filter(|byte| *byte != b'*' && *byte != b'$')
                .count();
            if winner
                .is_none_or(|(best, allow)| len > best || (len == best && rule.allow && !allow))
            {
                winner = Some((len, rule.allow));
            }
        }
    }
    winner.map(|(_, allow)| allow).unwrap_or(true)
}

fn normalize(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let encoded = std::str::from_utf8(&bytes[index + 1..index + 3]).ok();
            if let Some(byte) = encoded.and_then(|text| u8::from_str_radix(text, 16).ok()) {
                if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
                    out.push(byte as char);
                } else {
                    out.push_str(&format!("%{byte:02X}"));
                }
                index += 3;
                continue;
            }
        }
        if bytes[index].is_ascii() {
            out.push(bytes[index] as char);
        } else {
            out.push_str(&format!("%{:02X}", bytes[index]));
        }
        index += 1;
    }
    out
}

fn pattern_matches(pattern: &str, text: &str) -> bool {
    let anchored = pattern.ends_with('$');
    let pattern = pattern.strip_suffix('$').unwrap_or(pattern).as_bytes();
    let text = text.as_bytes();
    let (mut pattern_index, mut text_index, mut star, mut mark) = (0, 0, None, 0);
    loop {
        if pattern_index == pattern.len() {
            if !anchored || text_index == text.len() {
                return true;
            }
        } else if pattern[pattern_index] == b'*' {
            star = Some(pattern_index);
            pattern_index += 1;
            mark = text_index;
            continue;
        } else if text_index < text.len() && pattern[pattern_index] == text[text_index] {
            pattern_index += 1;
            text_index += 1;
            continue;
        }
        if let Some(star_index) = star
            && mark < text.len()
        {
            mark += 1;
            text_index = mark;
            pattern_index = star_index + 1;
            continue;
        }
        return false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn robots_rules_use_the_longest_match() {
        let groups = parse_robots(
            "User-agent: *\nDisallow: /private\nAllow: /private/ok\nDisallow: /exact$\n",
        );
        assert!(!allowed(&groups, "oxcrawl/0.1.0", "/private"));
        assert!(!allowed(&groups, "oxcrawl/0.1.0", "/private/x"));
        assert!(allowed(&groups, "oxcrawl/0.1.0", "/private/ok"));
        assert!(!allowed(&groups, "oxcrawl/0.1.0", "/exact"));
        assert!(allowed(&groups, "oxcrawl/0.1.0", "/exact/more"));
        assert!(allowed(&groups, "oxcrawl/0.1.0", "/"));
    }

    #[test]
    fn a_specific_agent_group_overrides_star() {
        let groups = parse_robots("User-agent: *\nDisallow: /\nUser-agent: other\nAllow: /\n");
        assert!(!allowed(&groups, "oxcrawl/1", "/"));
        assert!(allowed(&groups, "other/1", "/"));
    }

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
    fn portable_fetch_honors_robots_and_returns_markdown() {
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
                let text = String::from_utf8_lossy(&request);
                let (content_type, body) = if text.contains("GET /robots.txt") {
                    (
                        "text/plain",
                        "User-agent: *\nDisallow: /private\n".as_bytes(),
                    )
                } else {
                    (
                        "text/html",
                        b"<html><body><h1>Local page</h1><p>Integration</p></body></html>"
                            .as_slice(),
                    )
                };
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
        let denied = fetch(&PageQuery {
            url: format!("http://127.0.0.1:{port}/private"),
            fetch_mode: LocalFetchMode::Http,
            page_timeout_ms: 5_000,
        });
        assert!(!denied.success);
        assert_eq!(denied.failure_code.as_deref(), Some("robots_denied"));
    }
}
