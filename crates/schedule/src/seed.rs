use crawl4rs_core::{CrawlError, CrawlerRunConfig, Pipeline};
use memchr::memmem::find;

pub async fn seed_sitemaps(
    pipeline: &Pipeline,
    origin: &str,
    config: &CrawlerRunConfig,
) -> Result<Vec<String>, CrawlError> {
    tokio::time::timeout(
        config.timeout(),
        seed_sitemaps_inner(pipeline, origin, config),
    )
    .await
    .map_err(|_| CrawlError::PolicyDenied("sitemap task deadline exceeded; retry later".into()))?
}
async fn seed_sitemaps_inner(
    pipeline: &Pipeline,
    origin: &str,
    config: &CrawlerRunConfig,
) -> Result<Vec<String>, CrawlError> {
    if pipeline.approved_sources.is_some() {
        return Ok(Vec::new());
    }
    crawl4rs_core::validate_network_config(pipeline, config)?;
    pipeline.validate_approved_origin(origin)?;
    if !config.check_robots_txt {
        return Err(CrawlError::PolicyDenied(
            "check_robots_txt=false is forbidden for sitemap discovery".into(),
        ));
    }
    let user_agent = config.user_agent_or(&pipeline.default_user_agent);
    let mut maps = pipeline
        .robots
        .sitemaps(origin, user_agent, config.public_only)
        .await?;
    if maps.is_empty() {
        maps.push(format!("{origin}/sitemap.xml"));
    }
    let mut urls = Vec::new();
    let mut pending = maps;
    let mut seen = std::collections::HashSet::new();
    while let Some(map) = pending.pop() {
        if seen.len() >= 100 || pending.len() > 1000 {
            return Err(CrawlError::Other("sitemap discovery limit exceeded".into()));
        }
        if !seen.insert(map.clone()) {
            continue;
        }
        let body = fetch_text(pipeline, &map, config).await?;
        let locs = extract_locs(&body);
        if locs.len().saturating_add(urls.len()) > 100_000 {
            return Err(CrawlError::Other("sitemap URL capacity exceeded".into()));
        }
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
    pipeline: &Pipeline,
    url: &str,
    config: &CrawlerRunConfig,
) -> Result<String, CrawlError> {
    if config.user_agent_or(&pipeline.default_user_agent) != pipeline.default_user_agent {
        return Err(CrawlError::Other(
            "sitemap identity must match crawler identity".into(),
        ));
    }
    // Discovery is a control fetch, independent of page rendering options.
    let mut cfg = CrawlerRunConfig {
        public_only: config.public_only,
        user_agent: config.user_agent.clone(),
        headers: config.headers.clone(),
        cookies: config.cookies.clone(),
        proxies: config.proxies.clone(),
        host_rps: config.host_rps,
        site_policies: config.site_policies.clone(),
        content_purpose: config.content_purpose,
        page_timeout_ms: config.page_timeout_ms,
        ..Default::default()
    };
    cfg.fetch_mode = crawl4rs_core::FetchMode::Http;
    cfg.method = "GET".into();
    cfg.body = None;
    let page = pipeline.fetch_network(url, &cfg, None).await?;
    if !(200..300).contains(&page.status) {
        return Err(CrawlError::fetch(format!("sitemap HTTP {}", page.status))
            .diagnosed(crawl4rs_core::FailureCode::HttpStatus));
    }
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
