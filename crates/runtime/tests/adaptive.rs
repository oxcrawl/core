use async_trait::async_trait;
use crawl4rs::{
    AdaptiveConfig, CrawlError, Crawler, CrawlerRunConfig, DeepCrawlConfig, FetchMode,
    FetchRequest, FetchedPage, Fetcher, Link, LinkSet, MarkdownBody, PageProcessor, ProcessedPage,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};

const SEED: &str = "https://seed.example.test/";
const WAIT: Duration = Duration::from_secs(5);

struct GraphFetch {
    started: mpsc::Sender<String>,
    blocked: Option<String>,
    release: Notify,
}

#[async_trait]
impl Fetcher for GraphFetch {
    async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
        self.started.send(request.url.clone()).await.unwrap();
        if self.blocked.as_deref() == Some(request.url.as_str()) {
            self.release.notified().await;
        }
        Ok(FetchedPage {
            url: request.url.clone(),
            final_url: request.url,
            status: 200,
            body: b"<html><body><p>Adaptive scheduler fixture.</p></body></html>".to_vec(),
            ..Default::default()
        })
    }
}

struct GraphProcessor(Vec<Link>);

impl PageProcessor for GraphProcessor {
    fn process(&self, page: &FetchedPage, _: &CrawlerRunConfig) -> ProcessedPage {
        ProcessedPage {
            markdown: MarkdownBody {
                raw: "Adaptive scheduler fixture.".into(),
                ..Default::default()
            },
            links: LinkSet {
                internal: if page.url == SEED {
                    self.0.clone()
                } else {
                    Vec::new()
                },
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

fn crawler(
    links: Vec<Link>,
    blocked: Option<String>,
) -> (Crawler, Arc<GraphFetch>, mpsc::Receiver<String>) {
    let (started, receiver) = mpsc::channel(32);
    let fetch = Arc::new(GraphFetch {
        started,
        blocked,
        release: Notify::new(),
    });
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = fetch.clone();
    pipeline.process = Arc::new(GraphProcessor(links));
    (Crawler::from_pipeline(pipeline), fetch, receiver)
}

fn config(max_pages: usize) -> CrawlerRunConfig {
    CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        adaptive: Some(AdaptiveConfig {
            query: "matching term".into(),
            confidence_threshold: 1.0,
            min_gain: 0.0,
            max_pages,
            top_k_links: 32,
            use_embeddings: false,
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn stream_and_collected_calls_both_use_adaptive_mode_when_configured() {
    let (crawler, _fetch, _started) = crawler(Vec::new(), None);
    let config = CrawlerRunConfig {
        deep: Some(DeepCrawlConfig {
            resume: true,
            ..Default::default()
        }),
        ..config(1)
    };
    let collected = timeout(WAIT, crawler.arun(SEED, config.clone()))
        .await
        .unwrap();
    assert!(collected[0].success);

    let (tx, mut rx) = mpsc::channel(1);
    timeout(WAIT, crawler.crawl_stream(SEED, config, tx))
        .await
        .unwrap();
    assert!(rx.recv().await.unwrap().success);
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn adaptive_spends_its_remaining_budget_on_the_highest_score() {
    let high = "https://high.example.test/";
    let low = "https://low.example.test/";
    let (crawler, _fetch, _started) = crawler(
        vec![
            Link {
                href: high.into(),
                text: "matching term".into(),
                ..Default::default()
            },
            Link {
                href: low.into(),
                text: "unrelated".into(),
                ..Default::default()
            },
        ],
        None,
    );
    let results = timeout(WAIT, crawler.arun(SEED, config(2))).await.unwrap();
    assert_eq!(
        results
            .iter()
            .map(|page| page.url.as_str())
            .collect::<Vec<_>>(),
        [SEED, high]
    );
    assert!(results.iter().all(|page| page.success));
}

#[tokio::test]
async fn visited_links_do_not_consume_the_page_link_budget() {
    let next = "https://next.example.test/";
    let (crawler, _fetch, _started) = crawler(
        vec![
            Link {
                href: format!("{SEED}#section"),
                text: "matching term".into(),
                ..Default::default()
            },
            Link {
                href: next.into(),
                text: "unrelated".into(),
                ..Default::default()
            },
        ],
        None,
    );
    let mut config = config(2);
    config.adaptive.as_mut().unwrap().top_k_links = 1;
    let results = timeout(WAIT, crawler.arun(SEED, config)).await.unwrap();
    assert_eq!(
        results
            .iter()
            .map(|page| page.url.as_str())
            .collect::<Vec<_>>(),
        [SEED, next]
    );
}

#[tokio::test]
async fn completed_pages_still_occupy_slots_behind_a_stalled_first_candidate() {
    let expected: Vec<_> = (0..12)
        .map(|index| format!("https://site{index:02}.example.test/"))
        .collect();
    let links = expected
        .iter()
        .rev()
        .map(|url| Link {
            href: url.clone(),
            text: "matching term".into(),
            ..Default::default()
        })
        .collect();
    let (crawler, fetch, mut started) = crawler(links, Some(expected[0].clone()));
    let task = tokio::spawn(async move { crawler.arun(SEED, config(13)).await });
    assert_eq!(timeout(WAIT, started.recv()).await.unwrap().unwrap(), SEED);

    let mut initial = Vec::new();
    for _ in 0..8 {
        initial.push(timeout(WAIT, started.recv()).await.unwrap().unwrap());
    }
    initial.sort_unstable();
    assert_eq!(initial, expected[..8]);
    assert!(
        timeout(Duration::from_millis(200), started.recv())
            .await
            .is_err(),
        "an out-of-order result freed a slot before it could be committed"
    );

    fetch.release.notify_one();
    let pages = timeout(WAIT, task).await.unwrap().unwrap();
    let urls: Vec<_> = pages.into_iter().map(|page| page.url).collect();
    assert_eq!(urls[0], SEED);
    assert_eq!(urls[1..], expected);
}
