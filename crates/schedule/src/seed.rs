use crawl4rs_core::{CrawlError, FetchRequest, Fetcher};
use memchr::memmem::find;
use std::time::Duration;

pub async fn seed_sitemaps(
    fetcher: &dyn Fetcher,
    origin: &str,
    user_agent: &str,
) -> Result<Vec<String>, CrawlError> {
    let robots = fetch_text(fetcher, &format!("{origin}/robots.txt"), user_agent)
        .await
        .unwrap_or_default();
    let mut maps = Vec::new();
    for line in robots.lines() {
        let line = line.trim();
        if let Some(rest) = line.split_once(':') {
            if rest.0.trim().eq_ignore_ascii_case("sitemap") {
                maps.push(rest.1.trim().to_string());
            }
        }
    }
    if maps.is_empty() {
        maps.push(format!("{origin}/sitemap.xml"));
    }
    let mut urls = Vec::new();
    let mut pending = maps;
    let mut seen = std::collections::HashSet::new();
    while let Some(map) = pending.pop() {
        if !seen.insert(map.clone()) {
            continue;
        }
        let body = fetch_text(fetcher, &map, user_agent)
            .await
            .unwrap_or_default();
        let locs = extract_locs(&body);
        if body.to_ascii_lowercase().contains("<sitemapindex") {
            pending.extend(locs);
        } else {
            urls.extend(locs);
        }
    }
    urls.sort();
    urls.dedup();
    Ok(urls)
}

async fn fetch_text(
    fetcher: &dyn Fetcher,
    url: &str,
    user_agent: &str,
) -> Result<String, CrawlError> {
    let page = fetcher
        .fetch(FetchRequest {
            url: url.to_string(),
            timeout: Duration::from_secs(15),
            user_agent: user_agent.to_string(),
            ..FetchRequest::default()
        })
        .await?;
    Ok(String::from_utf8_lossy(&page.body).into_owned())
}

pub fn extract_locs(xml: &str) -> Vec<String> {
    let bytes = xml.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(rel) = find(&bytes[i..], b"<loc>") {
        let start = i + rel + 5;
        if let Some(end_rel) = find(&bytes[start..], b"</loc>") {
            let text = &xml[start..start + end_rel];
            let text = text.trim();
            if text.starts_with("http://") || text.starts_with("https://") {
                out.push(text.to_string());
            }
            i = start + end_rel + 6;
        } else {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locs_from_sitemap() {
        let xml = "<urlset><url><loc>https://example.com/a</loc></url><url><loc>https://example.com/b</loc></url></urlset>";
        assert_eq!(extract_locs(xml).len(), 2);
    }
}
