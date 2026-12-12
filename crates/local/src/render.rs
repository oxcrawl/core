//! HTML to Markdown for local fetch paths that do not use the io_uring crawler.

use oxcrawl_core::{CrawlerRunConfig, FetchedPage, PageProcessor};
use oxcrawl_html::HtmlProcessor;

pub(crate) fn html_markdown(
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
