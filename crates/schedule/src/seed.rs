use crawl4rs_core::{CrawlError, CrawlerRunConfig, FailureCode, Pipeline};
use quick_xml::{Reader, events::Event};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use crawl4rs_async::{Instant, timeout_at};

const MAX_SITEMAPS: usize = 100;
const MAX_URLS: usize = 100_000;
const MAX_URL_BYTES: usize = 8192;
const MAX_DISCOVERED_URL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct SitemapQueue {
    pending: VecDeque<Arc<str>>,
    admitted: HashSet<Arc<str>>,
}

impl SitemapQueue {
    fn extend(&mut self, maps: impl IntoIterator<Item = Arc<str>>) {
        for map in maps {
            if self.admitted.len() == MAX_SITEMAPS {
                break;
            }
            if self.admitted.insert(Arc::clone(&map)) {
                self.pending.push_back(map);
            }
        }
    }
}

#[derive(Default)]
struct DiscoveredUrls {
    urls: HashSet<Arc<str>>,
    bytes: usize,
}

impl DiscoveredUrls {
    /// Returns true once the crawl-wide count or byte budget is exhausted.
    fn add_pages(&mut self, pages: Vec<Arc<str>>) -> bool {
        for page in pages {
            if self.urls.contains(&page) {
                continue;
            }
            let bytes = self.bytes + page.len();
            if bytes > MAX_DISCOVERED_URL_BYTES {
                return true;
            }
            self.urls.insert(page);
            self.bytes = bytes;
            if self.urls.len() == MAX_URLS || self.bytes == MAX_DISCOVERED_URL_BYTES {
                return true;
            }
        }
        false
    }
}

/// Discovers distinct page URLs from the origin's sitemaps in sorted order.
/// Discovery can return a partial list when a document fails or a limit is reached.
///
/// # Errors
///
/// Returns an error if discovery cannot start or if a sitemap fails and no page
/// URLs were collected.
pub async fn seed_sitemaps(
    pipeline: &Pipeline,
    origin: &str,
    config: &CrawlerRunConfig,
) -> Result<Vec<String>, CrawlError> {
    if pipeline.approved_sources.is_some() {
        return Ok(Vec::new());
    }
    crawl4rs_core::validate_network_config(pipeline, config)?;

    let deadline = Instant::now() + config.timeout();
    let user_agent = config.user_agent_or(&pipeline.default_user_agent);
    let maps = timeout_at(
        deadline,
        pipeline
            .robots
            .sitemaps(origin, user_agent, config.public_only),
    )
    .await
    .map_err(|_| sitemap_deadline())??;
    let mut maps = crawl4rs_core::run_cpu(move || {
        let mut pending = SitemapQueue::default();
        pending.extend(
            maps.into_iter()
                .filter(|map| valid_location(map))
                .map(Arc::from),
        );
        pending
    })
    .await;
    if maps.pending.is_empty() {
        let default = format!("{origin}/sitemap.xml");
        if !valid_location(&default) {
            return Err(CrawlError::InvalidUrl(
                "invalid fallback sitemap URL".into(),
            ));
        }
        maps.extend([Arc::from(default)]);
    }
    let mut urls = DiscoveredUrls::default();
    let mut first_error = None;
    while let Some(map) = maps.pending.pop_front() {
        let result = timeout_at(deadline, fetch_sitemap(pipeline, &map, config, deadline))
            .await
            .map_err(|_| sitemap_deadline())
            .and_then(|result| result);
        match result {
            Ok((Kind::Index, children)) => maps.extend(children),
            Ok((Kind::Pages, pages)) => {
                let exhausted;
                (urls, exhausted) = crawl4rs_core::run_cpu(move || {
                    let exhausted = urls.add_pages(pages);
                    (urls, exhausted)
                })
                .await;
                if exhausted {
                    break;
                }
            }
            Err(error) => {
                tracing::info!(
                    code = error.failure_code().as_str(),
                    "sitemap document unavailable"
                );
                first_error.get_or_insert(error);
            }
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    if urls.urls.is_empty()
        && let Some(error) = first_error
    {
        return Err(error);
    }
    Ok(crawl4rs_core::run_cpu(move || {
        let mut urls: Vec<_> = urls.urls.into_iter().collect();
        urls.sort_unstable();
        urls.into_iter().map(|url| url.to_string()).collect()
    })
    .await)
}

fn sitemap_deadline() -> CrawlError {
    CrawlError::fetch("sitemap discovery deadline exceeded").diagnosed(FailureCode::Deadline)
}

async fn fetch_sitemap(
    pipeline: &Pipeline,
    url: &str,
    config: &CrawlerRunConfig,
    deadline: Instant,
) -> Result<(Kind, Vec<Arc<str>>), CrawlError> {
    // Discovery is a control fetch, independent of page rendering options.
    let cfg = CrawlerRunConfig {
        public_only: config.public_only,
        user_agent: config.user_agent.clone(),
        headers: config.headers.clone(),
        cookies: config.cookies.clone(),
        proxies: config.proxies.clone(),
        host_rps: config.host_rps,
        site_policies: config.site_policies.clone(),
        content_purpose: config.content_purpose,
        page_timeout_ms: deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .max(1) as u64,
        fetch_mode: crawl4rs_core::FetchMode::Http,
        ..Default::default()
    };
    let page = pipeline.fetch_network(url, &cfg, None).await?;
    if !(200..300).contains(&page.status) {
        return Err(CrawlError::fetch(format!("sitemap HTTP {}", page.status))
            .diagnosed(FailureCode::HttpStatus));
    }
    if page.truncated || page.header("content-range").is_some() {
        return Err(sitemap_parse_error("incomplete sitemap body"));
    }
    crawl4rs_core::run_cpu(move || decode_sitemap(&page.body)).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Index,
    Pages,
}
impl Kind {
    fn from_root(name: &str) -> Option<Self> {
        match name {
            "sitemapindex" => Some(Self::Index),
            "urlset" => Some(Self::Pages),
            _ => None,
        }
    }

    fn entry(self) -> &'static str {
        match self {
            Self::Index => "sitemap",
            Self::Pages => "url",
        }
    }

    fn limit(self) -> usize {
        match self {
            // No later entry can be needed after this many distinct locations.
            Self::Index => MAX_SITEMAPS,
            Self::Pages => MAX_URLS,
        }
    }
}

#[derive(Default)]
struct DocumentLocations {
    ordered: Vec<Arc<str>>,
    seen: HashSet<Arc<str>>,
}

impl DocumentLocations {
    fn push(&mut self, url: &str, limit: usize) {
        if self.ordered.len() < limit && !self.seen.contains(url) {
            let url: Arc<str> = url.into();
            self.seen.insert(Arc::clone(&url));
            self.ordered.push(url);
        }
    }
}

fn sitemap_parse_error(reason: impl std::fmt::Display) -> CrawlError {
    CrawlError::fetch(format!("invalid sitemap: {reason}")).diagnosed(FailureCode::Parsing)
}

fn decode_sitemap(body: &[u8]) -> Result<(Kind, Vec<Arc<str>>), CrawlError> {
    let limit = crawl4rs_core::MAX_BODY_BYTES;
    if body.len() > limit {
        return Err(sitemap_parse_error("body exceeds size limit"));
    }
    let decoded;
    let bytes = if body.starts_with(&[0x1f, 0x8b]) {
        let gzip = flate2::read::MultiGzDecoder::new(body);
        let mut reader = std::io::Read::take(gzip, (limit + 1) as u64);
        let mut expanded = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut expanded).map_err(sitemap_parse_error)?;
        if expanded.len() > limit {
            return Err(sitemap_parse_error("expanded gzip exceeds size limit"));
        }
        decoded = expanded;
        &decoded
    } else {
        body
    };
    let input = std::str::from_utf8(bytes)
        .map_err(sitemap_parse_error)?
        .trim_start_matches('\u{feff}')
        .trim();
    if input.starts_with('<') {
        parse_sitemap_xml(input)
    } else {
        let mut urls = DocumentLocations::default();
        for line in input.lines().map(str::trim).filter(|line| !line.is_empty()) {
            if !valid_location(line) {
                return Err(sitemap_parse_error(
                    "expected an HTTP URL on each text line",
                ));
            }
            urls.push(line, MAX_URLS);
        }
        Ok((Kind::Pages, urls.ordered))
    }
}

fn valid_location(value: &str) -> bool {
    value.len() <= MAX_URL_BYTES
        && url::Url::parse(value).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
        })
}

fn parse_sitemap_xml(input: &str) -> Result<(Kind, Vec<Arc<str>>), CrawlError> {
    let mut reader = Reader::from_str(input);
    let mut kind = None;
    let mut depth = 0usize;
    let mut entry = false;
    let mut location = None;
    let mut urls = DocumentLocations::default();
    loop {
        match reader.read_event().map_err(sitemap_parse_error)? {
            Event::Start(tag) => {
                let name = tag.local_name();
                match depth {
                    0 => read_root(&mut kind, name.as_ref())?,
                    1 => entry = kind.is_some_and(|kind| name.as_ref() == kind.entry()),
                    2 if entry && name.as_ref() == "loc" => location = Some(String::new()),
                    3 => location = None, // A location is text, never nested markup.
                    64.. => return Err(sitemap_parse_error("XML nesting exceeds limit")),
                    _ => {}
                }
                depth += 1;
            }
            Event::Empty(tag) if depth == 0 => read_root(&mut kind, tag.local_name().as_ref())?,
            Event::Empty(_) if depth == 3 => location = None,
            Event::End(_) => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| sitemap_parse_error("unmatched closing tag"))?;
                if depth == 2
                    && let Some(value) = location.take()
                    && let Some(kind) = kind
                    && urls.ordered.len() < kind.limit()
                    && valid_location(value.trim())
                {
                    urls.push(value.trim(), kind.limit());
                }
            }
            Event::Text(text) if location.is_some() => {
                append_location(&mut location, text.as_ref());
            }
            Event::CData(text) if location.is_some() => {
                append_location(&mut location, text.as_ref());
            }
            Event::GeneralRef(reference) if location.is_some() => {
                let entity = format!("&{};", reference.as_ref());
                let decoded = quick_xml::escape::unescape(&entity).map_err(sitemap_parse_error)?;
                append_location(&mut location, &decoded);
            }
            Event::Text(text) if depth == 0 && !text.as_ref().trim().is_empty() => {
                return Err(sitemap_parse_error("unexpected text outside XML root"));
            }
            Event::DocType(_) => {
                return Err(sitemap_parse_error("XML document types are unsupported"));
            }
            Event::Eof if depth == 0 => break,
            Event::Eof => return Err(sitemap_parse_error("unclosed XML element")),
            _ => {}
        }
    }
    Ok((
        kind.ok_or_else(|| sitemap_parse_error("missing XML root"))?,
        urls.ordered,
    ))
}

fn read_root(kind: &mut Option<Kind>, name: &str) -> Result<(), CrawlError> {
    if kind.is_some() {
        return Err(sitemap_parse_error("multiple XML roots"));
    }
    *kind = Some(Kind::from_root(name).ok_or_else(|| sitemap_parse_error("unexpected XML root"))?);
    Ok(())
}

fn append_location(location: &mut Option<String>, text: &str) {
    if let Some(value) = location {
        if value.len().saturating_add(text.len()) <= MAX_URL_BYTES {
            value.push_str(text);
        } else {
            *location = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn repeated_index_locations_do_not_displace_later_sitemaps() {
        let first = "https://example.com/first.xml";
        let second = "https://example.com/second.xml";
        let repeated = format!("<sitemap><loc>{first}</loc></sitemap>").repeat(1_000);
        let xml = format!(
            "<sitemapindex>{repeated}<sitemap><loc>{second}</loc></sitemap></sitemapindex>"
        );
        let (_, children) = decode_sitemap(xml.as_bytes()).unwrap();
        assert_eq!(children, [Arc::<str>::from(first), Arc::from(second)]);

        let mut queue = SitemapQueue::default();
        queue.extend([Arc::from(first)]);
        assert_eq!(queue.pending.pop_front().as_deref(), Some(first));
        queue.extend(children);
        assert_eq!(queue.pending.pop_front().as_deref(), Some(second));
        assert!(queue.pending.is_empty());
    }

    #[test]
    fn sitemap_results_share_one_byte_budget_across_documents() {
        let mut urls = DiscoveredUrls::default();
        let max_length = |index| {
            let prefix = format!("https://example.com/{index}/");
            Arc::<str>::from(format!(
                "{prefix}{}",
                "a".repeat(MAX_URL_BYTES - prefix.len())
            ))
        };
        let count = MAX_DISCOVERED_URL_BYTES / MAX_URL_BYTES;
        assert!(!urls.add_pages((0..count - 1).map(max_length).collect()));
        assert!(!urls.add_pages(vec![max_length(0)]));
        assert!(urls.add_pages(vec![max_length(count - 1), max_length(count)]));
        assert_eq!(urls.urls.len(), count);
        assert_eq!(urls.bytes, MAX_DISCOVERED_URL_BYTES);
        assert!(!urls.urls.contains(&max_length(count)));
    }

    #[test]
    fn sitemap_xml_decodes_only_page_locations_and_preserves_query_delimiters() {
        let body = br#"<?xml version="1.0"?>
          <sm:urlset xmlns:sm="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:image="http://www.google.com/schemas/sitemap-image/1.1">
            <sm:url><sm:loc>https://example.com/a?a=1&amp;b=2&#35;section</sm:loc>
              <image:image><image:loc>https://example.com/image.png</image:loc></image:image>
            </sm:url>
            <sm:url><sm:loc><![CDATA[https://example.com/b]]></sm:loc></sm:url>
            <sm:url><sm:loc>https://example.com/nested<invalid/></sm:loc></sm:url>
          </sm:urlset>"#;
        assert_eq!(
            decode_sitemap(body).unwrap(),
            (
                Kind::Pages,
                vec![
                    "https://example.com/a?a=1&b=2#section".into(),
                    "https://example.com/b".into(),
                ]
            )
        );
        for bad in [
            "<urlset><url>",
            "<html><loc>https://example.com</loc></html>",
            "<!DOCTYPE urlset SYSTEM 'file:///local'><urlset/>",
        ] {
            assert!(decode_sitemap(bad.as_bytes()).is_err());
        }
    }

    #[test]
    fn gzip_sitemaps_validate_the_trailer_and_bound_expansion() {
        fn gzip(body: &[u8]) -> Vec<u8> {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(body).unwrap();
            encoder.finish().unwrap()
        }
        let mut body = gzip(b"https://example.com/plain\n");
        assert_eq!(
            decode_sitemap(&body).unwrap(),
            (Kind::Pages, vec!["https://example.com/plain".into()])
        );
        body.pop();
        assert!(decode_sitemap(&body).is_err());
        let oversized = gzip(&vec![b' '; crawl4rs_core::MAX_BODY_BYTES + 1]);
        assert!(
            decode_sitemap(&oversized)
                .unwrap_err()
                .to_string()
                .contains("expanded gzip exceeds size limit")
        );
    }
}
