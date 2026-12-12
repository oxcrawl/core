//! HTML to Markdown for local fetch paths that do not use the io_uring crawler.

use oxcrawl_core::{CrawlerRunConfig, FetchedPage, PageProcessor};
use oxcrawl_html::HtmlProcessor;
use url::Url;

/// Markdown plus absolute http(s) links from the same HTML pass.
///
/// `/cdn-cgi/` targets are dropped here so a later same-host crawl cannot spend
/// a page on Cloudflare's decoy path. Host filtering stays with the crawler.
pub(crate) fn html_document(
    url: &str,
    final_url: &str,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> (String, Vec<String>) {
    let page = FetchedPage {
        url: url.to_owned(),
        final_url: final_url.to_owned(),
        status,
        headers: vec![("content-type".to_owned(), content_type.to_owned())],
        body: body.to_vec(),
        ..FetchedPage::default()
    };
    let processed = HtmlProcessor.process(&page, &CrawlerRunConfig::default());
    let mut links = Vec::new();
    for link in processed
        .links
        .internal
        .iter()
        .chain(processed.links.external.iter())
    {
        if crawlable_href(&link.href) {
            links.push(link.href.clone());
        }
    }
    (processed.markdown.raw, links)
}

fn crawlable_href(href: &str) -> bool {
    let Ok(url) = Url::parse(href) else {
        return false;
    };
    if url.scheme() != "http" && url.scheme() != "https" {
        return false;
    }
    let path = url.path();
    !(path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_document_keeps_same_host_and_external_links() {
        let html = b"<html><body><p>Integration</p>\
            <a href=\"/a\">A</a>\
            <a href=\"https://example.com/out\">Out</a>\
            <a href=\"/cdn-cgi/l/email-protection\">Hide</a>\
            <a href=\"javascript:void(0)\">Js</a></body></html>";
        let (markdown, links) = html_document(
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            200,
            "text/html",
            html,
        );
        assert!(markdown.contains("Integration"), "{markdown}");
        assert!(
            links.iter().any(|link| link == "http://127.0.0.1/a"),
            "{links:?}"
        );
        assert!(
            links.iter().any(|link| link == "https://example.com/out"),
            "{links:?}"
        );
        assert!(
            links.iter().all(|link| !link.contains("cdn-cgi")),
            "{links:?}"
        );
        assert!(
            links.iter().all(|link| !link.starts_with("javascript:")),
            "{links:?}"
        );
    }
}
