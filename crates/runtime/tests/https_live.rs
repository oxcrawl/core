//! Live HTTPS crawls through the composition root.
//!
//! These hit public sites: a plain document, an HTTPS redirect, two scrape-friendly
//! catalogs, a www-to-apex redirect, a two-page batch, and a shallow catalogue crawl.

use oxcrawl::{
    CacheMode, Crawler, CrawlerRunConfig, DeepCrawlConfig, DeepStrategy, FetchMode, Options,
};
use std::time::Duration;

fn crawler(label: &str) -> (Crawler, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "oxcrawl-https-{}-{}-{}",
        label,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 4.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: false,
        request_signer: None,
        require_request_signing: false,
        sign_requests: true,
        unpaced: false,
    })
    .expect("bootstrap");
    (crawler, dir)
}

fn http_cfg(deep: Option<DeepCrawlConfig>) -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 20_000,
        word_count_threshold: 0,
        deep,
        ..CrawlerRunConfig::default()
    }
}

fn books_deep() -> DeepCrawlConfig {
    DeepCrawlConfig {
        strategy: DeepStrategy::Bfs,
        max_depth: 1,
        max_pages: 3,
        include_external: false,
        ..DeepCrawlConfig::default()
    }
}

async fn crawl(crawler: &Crawler, url: &str, cfg: CrawlerRunConfig) -> Vec<oxcrawl::CrawlResult> {
    let mut last = crawler.arun(url, cfg.clone()).await;
    if last.iter().all(|page| page.success) && !last.is_empty() {
        return last;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    last = crawler.arun(url, cfg).await;
    last
}

fn assert_https(page: &oxcrawl::CrawlResult, needle: &str) {
    assert!(page.success, "{}: {}", page.url, page.error_message);
    assert_eq!(page.status_code, Some(200), "{}", page.url);
    assert!(
        page.final_url.starts_with("https://"),
        "final url {}",
        page.final_url
    );
    assert!(
        page.markdown.raw.contains(needle),
        "missing {needle} in {}",
        page.final_url
    );
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn example_domain_over_https() {
    let (crawler, dir) = crawler("example");
    let pages = crawl(&crawler, "https://example.com/", http_cfg(None)).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "documentation examples");
    assert!(pages[0].final_url.starts_with("https://example.com"));
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn https_redirect_lands_on_example() {
    let (crawler, dir) = crawler("redirect");
    let pages = crawl(
        &crawler,
        "https://httpbin.org/redirect-to?url=https://example.com/&status_code=302",
        http_cfg(None),
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "documentation examples");
    assert!(
        pages[0].final_url.starts_with("https://example.com"),
        "final url {}",
        pages[0].final_url
    );
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn books_catalog_over_https() {
    let (crawler, dir) = crawler("books");
    let pages = crawl(&crawler, "https://books.toscrape.com/", http_cfg(None)).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "Books to Scrape");
    assert!(
        pages[0].markdown.raw.contains("Travel"),
        "category links missing"
    );
    assert!(
        pages[0].links.internal.len() > 5,
        "expected catalogue links"
    );
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn quotes_catalog_over_https() {
    let (crawler, dir) = crawler("quotes");
    let pages = crawl(&crawler, "https://quotes.toscrape.com/", http_cfg(None)).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "Albert Einstein");
    assert!(pages[0].markdown.raw.contains("Quotes to Scrape"));
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn rust_lang_www_redirects_to_apex() {
    let (crawler, dir) = crawler("rustlang");
    let pages = crawl(&crawler, "https://www.rust-lang.org/", http_cfg(None)).await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "Why Rust?");
    assert!(
        pages[0].final_url.starts_with("https://rust-lang.org/"),
        "final url {}",
        pages[0].final_url
    );
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn books_second_page_over_https() {
    let (crawler, dir) = crawler("books-batch");
    let urls = vec![
        "https://books.toscrape.com/".to_string(),
        "https://books.toscrape.com/catalogue/page-2.html".to_string(),
    ];
    let mut pages = crawler.arun_many(&urls, http_cfg(None)).await;
    if pages.iter().any(|page| !page.success) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        pages = crawler.arun_many(&urls, http_cfg(None)).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(pages.len(), 2);
    for page in &pages {
        assert_https(page, "Books to Scrape");
    }
    assert!(pages.iter().any(|page| page.final_url.contains("page-2")));
}

#[tokio::test]
#[ignore = "requires public DNS and HTTPS"]
async fn books_shallow_https_deep_crawl() {
    let (crawler, dir) = crawler("books-deep");
    let pages = crawl(
        &crawler,
        "https://books.toscrape.com/",
        http_cfg(Some(books_deep())),
    )
    .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        pages.len(),
        3,
        "pages: {:?}",
        pages.iter().map(|p| &p.final_url).collect::<Vec<_>>()
    );
    for page in &pages {
        assert_https(page, "Books to Scrape");
        assert!(
            page.final_url.starts_with("https://books.toscrape.com"),
            "{}",
            page.final_url
        );
    }
    assert!(pages.iter().any(|page| page.depth == 1));
}

#[tokio::test]
#[ignore = "requires publisher to allow this crawler in robots.txt"]
async fn authorized_9to5linux_feed_over_https() {
    let (crawler, dir) = crawler("9to5linux");
    let mut cfg = http_cfg(None);
    cfg.host_rps = Some(1.0);
    let pages = crawler.arun("https://9to5linux.com/feed", cfg).await;
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(pages.len(), 1);
    assert_https(&pages[0], "Linux");
    assert!(
        pages[0].html.contains("https://9to5linux.com/"),
        "feed article links missing"
    );
}
