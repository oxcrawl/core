use async_trait::async_trait;
use crawl4rs::{
    CrawlError, CrawlResult, Crawler, CrawlerRunConfig, FailureCode, FetchMode, FetchRequest,
    FetchedPage, Fetcher, RobotsPolicy, UrlMatcher,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(2);
const URL: &str = "https://example.test/page";

#[derive(Default)]
struct StalledFetch {
    started: Notify,
    cancelled: Notify,
}

struct NotifyOnDrop<'a>(&'a Notify);

impl Drop for NotifyOnDrop<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[async_trait]
impl Fetcher for StalledFetch {
    async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
        let _cancelled = NotifyOnDrop(&self.cancelled);
        self.started.notify_one();
        std::future::pending().await
    }
}

fn stalled_crawler() -> (Crawler, Arc<StalledFetch>) {
    let stalled = Arc::new(StalledFetch::default());
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = stalled.clone();
    (Crawler::from_pipeline(pipeline), stalled)
}

fn http_config() -> CrawlerRunConfig {
    CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 60_000,
        ..Default::default()
    }
}

#[tokio::test]
async fn batch_stream_delivers_an_available_result_before_a_stalled_earlier_input() {
    #[derive(Default)]
    struct DelayedFirst(Notify);

    #[async_trait]
    impl Fetcher for DelayedFirst {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            if request.url == URL {
                self.0.notified().await;
            }
            Err(CrawlError::fetch("fixture response unavailable"))
        }
    }

    let fetch = Arc::new(DelayedFirst::default());
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = fetch.clone();
    let crawler = Crawler::from_pipeline(pipeline);
    let urls = [URL.into(), "https://other.example.test/page".into()];
    let config = CrawlerRunConfig {
        max_retries: 0,
        ..http_config()
    };
    let mut stream = crawler.arun_many_stream(&urls, config.clone());

    let first_available = timeout(WAIT, stream.recv()).await.unwrap().unwrap();
    assert_eq!(first_available.url, urls[1]);
    fetch.0.notify_one();
    let remaining = timeout(WAIT, stream.recv()).await.unwrap().unwrap();
    assert_eq!(remaining.url, urls[0]);
    assert!(timeout(WAIT, stream.recv()).await.unwrap().is_none());

    fetch.0.notify_one();
    let ordered = timeout(WAIT, crawler.arun_many(&urls, config))
        .await
        .unwrap();
    assert_eq!(
        ordered.iter().map(|page| &page.url).collect::<Vec<_>>(),
        urls.iter().collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn a_full_batch_stream_stops_starting_pages_until_a_result_is_read() {
    struct CountFetches(mpsc::Sender<()>);

    #[async_trait]
    impl Fetcher for CountFetches {
        async fn fetch(&self, _: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.0.try_send(()).unwrap();
            Err(CrawlError::fetch("fixture fetch failure"))
        }
    }

    let urls: Vec<_> = (0..8)
        .map(|index| format!("https://page{index}.example.test/"))
        .collect();
    let (observed, mut starts) = mpsc::channel(urls.len());
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = Arc::new(CountFetches(observed));
    let config = CrawlerRunConfig {
        semaphore_count: 1,
        max_retries: 0,
        ..http_config()
    };
    let crawler = Crawler::from_pipeline(pipeline);
    let mut results = crawler.arun_many_stream(&urls, config);
    assert_eq!(results.max_capacity(), 1);

    // One fetch slot allows two worker futures so parsing can overlap fetching.
    for _ in 0..2 {
        assert_eq!(timeout(WAIT, starts.recv()).await.unwrap(), Some(()));
    }
    assert!(
        timeout(Duration::from_millis(100), starts.recv())
            .await
            .is_err()
    );

    assert!(timeout(WAIT, results.recv()).await.unwrap().is_some());
    assert_eq!(timeout(WAIT, starts.recv()).await.unwrap(), Some(()));
    for _ in 1..urls.len() {
        assert!(timeout(WAIT, results.recv()).await.unwrap().is_some());
    }
    assert!(timeout(WAIT, results.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn closing_batch_stream_cancels_the_fetch_without_waiting_for_a_result() {
    let (crawler, stalled) = stalled_crawler();
    let mut results = crawler.arun_many_stream(&[URL.into()], http_config());
    timeout(WAIT, stalled.started.notified()).await.unwrap();
    results.close();
    timeout(WAIT, stalled.cancelled.notified()).await.unwrap();
    assert!(results.recv().await.is_none());
}

#[tokio::test]
async fn closing_a_full_batch_stream_cancels_pending_pages_and_preserves_queued_results() {
    struct MixedFetch(Arc<StalledFetch>);

    #[async_trait]
    impl Fetcher for MixedFetch {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            if request.url == URL {
                self.0.fetch(request).await
            } else {
                Err(CrawlError::fetch("fixture fetch failure"))
            }
        }
    }

    let stalled = Arc::new(StalledFetch::default());
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = Arc::new(MixedFetch(stalled.clone()));
    let config = CrawlerRunConfig {
        semaphore_count: 1,
        max_retries: 0,
        ..http_config()
    };
    let urls = [URL.into(), "https://finished.example.test/page".into()];
    let mut results = Crawler::from_pipeline(pipeline).arun_many_stream(&urls, config);
    timeout(WAIT, stalled.started.notified()).await.unwrap();
    timeout(WAIT, async {
        while results.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    results.close();
    timeout(WAIT, stalled.cancelled.notified()).await.unwrap();
    let queued = results.recv().await.unwrap();
    assert_eq!(queued.url, urls[1]);
    assert!(timeout(WAIT, results.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn crawl_stream_waits_for_space_and_cancels_pending_fetch_in_all_modes() {
    for (deep, adaptive) in [
        (None, None),
        (Some(crawl4rs::DeepCrawlConfig::default()), None),
        (None, Some(crawl4rs::AdaptiveConfig::default())),
    ] {
        let (crawler, stalled) = stalled_crawler();
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(CrawlResult::failure("fixture", "queued result"))
            .await
            .unwrap();
        let config = CrawlerRunConfig {
            deep,
            adaptive,
            ..http_config()
        };
        let crawl = tokio::spawn(async move { crawler.crawl_stream(URL, config, tx).await });

        assert!(
            timeout(Duration::from_millis(100), stalled.started.notified())
                .await
                .is_err()
        );
        assert_eq!(rx.recv().await.unwrap().url, "fixture");
        timeout(WAIT, stalled.started.notified()).await.unwrap();
        drop(rx);
        timeout(WAIT, crawl).await.unwrap().unwrap();
        timeout(WAIT, stalled.cancelled.notified()).await.unwrap();
    }
}

#[tokio::test]
async fn deep_stream_pauses_sitemap_discovery_until_the_seed_is_read() {
    #[derive(Default)]
    struct Discovery {
        started: Notify,
        cancelled: Notify,
    }
    #[async_trait]
    impl RobotsPolicy for Discovery {
        async fn allowed(&self, _: &str, _: &str) -> Result<bool, CrawlError> {
            Ok(true)
        }

        async fn sitemaps(&self, _: &str, _: &str, _: bool) -> Result<Vec<String>, CrawlError> {
            let _guard = NotifyOnDrop(&self.cancelled);
            self.started.notify_one();
            std::future::pending().await
        }
    }

    let discovery = Arc::new(Discovery::default());
    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.robots = discovery.clone();
    let crawler = Crawler::from_pipeline(pipeline);
    let (tx, mut rx) = mpsc::channel(1);
    let config = CrawlerRunConfig {
        deep: Some(crawl4rs::DeepCrawlConfig {
            max_pages: 2,
            ..Default::default()
        }),
        max_retries: 0,
        ..http_config()
    };
    let crawl = tokio::spawn(async move { crawler.crawl_stream(URL, config, tx).await });

    timeout(WAIT, async {
        while rx.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_millis(100), discovery.started.notified())
            .await
            .is_err()
    );
    assert_eq!(rx.recv().await.unwrap().url, URL);
    timeout(WAIT, discovery.started.notified()).await.unwrap();

    rx.close();
    timeout(WAIT, crawl).await.unwrap().unwrap();
    timeout(WAIT, discovery.cancelled.notified()).await.unwrap();
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn invalid_batch_concurrency_returns_a_page_failure() {
    let config = CrawlerRunConfig {
        semaphore_count: usize::MAX,
        ..http_config()
    };
    let mut results = Crawler::idle().arun_many_stream(&[URL.into()], config);
    let page = timeout(WAIT, results.recv()).await.unwrap().unwrap();
    assert!(!page.success);
    assert!(page.error_message.contains("semaphore_count"));
    assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
    assert!(results.recv().await.is_none());
}

#[tokio::test]
async fn missing_match_config_returns_a_failure_for_each_input() {
    let urls = [URL.into(), "https://example.test/other".into()];
    let crawler = Crawler::idle();
    let results = crawler.pipeline().arun_matched(&urls, &[]).await;
    assert_eq!(results.len(), urls.len());
    for (result, url) in results.iter().zip(urls) {
        assert_eq!(result.url, url);
        assert!(!result.success);
        assert_eq!(result.failure_code(), Some(FailureCode::InvalidOptions));
        assert!(
            result
                .error_message
                .contains("requires a crawl configuration")
        );
    }
}

#[tokio::test]
async fn overflowing_batch_delay_returns_an_invalid_options_result() {
    let urls = [URL.into(), "https://example.test/overflow".into()];
    let config = CrawlerRunConfig {
        mean_delay_ms: u64::MAX,
        max_range_ms: 100,
        ..http_config()
    };
    let mut results = Crawler::idle().arun_many_stream(&urls, config);
    let mut rejected = Vec::new();
    while let Some(page) = timeout(WAIT, results.recv()).await.unwrap() {
        assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
        assert!(page.error_message.contains("batch delay exceeds"));
        rejected.push(page.url);
    }
    rejected.sort_unstable();
    assert_eq!(rejected, [urls[1].clone(), urls[0].clone()]);
}

#[tokio::test]
async fn invalid_options_do_not_wait_for_an_in_range_batch_delay() {
    let config = CrawlerRunConfig {
        mean_delay_ms: 300_000,
        page_timeout_ms: 0,
        ..http_config()
    };
    let mut results = Crawler::idle().arun_many_stream(&[URL.into()], config);
    let page = timeout(WAIT, results.recv()).await.unwrap().unwrap();
    assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
    assert!(page.error_message.contains("page_timeout_ms"));
}

#[tokio::test]
async fn configuration_count_limit_applies_to_streaming_and_collected_batches() {
    let crawler = Crawler::idle();
    let urls = [URL.into()];
    let config = CrawlerRunConfig {
        configs: vec![http_config(); 101],
        ..Default::default()
    };
    let collected = timeout(WAIT, crawler.arun_many(&urls, config.clone()))
        .await
        .unwrap();
    let mut stream = crawler.arun_many_stream(&urls, config);
    let streamed = timeout(WAIT, stream.recv()).await.unwrap().unwrap();
    assert!(stream.recv().await.is_none());
    for page in [&collected[0], &streamed] {
        assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
        assert!(page.error_message.contains("batch configs"));
    }
}

#[tokio::test]
async fn nested_profiles_are_rejected_through_sdk_and_pipeline_entry_points() {
    let crawler = Crawler::idle();
    let urls = [URL.into()];
    let config = CrawlerRunConfig {
        configs: vec![CrawlerRunConfig {
            configs: vec![http_config()],
            ..http_config()
        }],
        ..http_config()
    };
    let direct = crawler.pipeline().arun(URL, &config).await;
    let collected = timeout(WAIT, crawler.arun_many(&urls, config.clone()))
        .await
        .unwrap();
    let mut stream = crawler.arun_many_stream(&urls, config);
    let streamed = timeout(WAIT, stream.recv()).await.unwrap().unwrap();
    assert!(stream.recv().await.is_none());

    for page in [&direct, &collected[0], &streamed] {
        assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
        assert!(page.error_message.contains("nested configs"));
    }
}

#[tokio::test]
async fn anchored_url_matcher_selects_the_first_matching_configuration() {
    let crawler = Crawler::idle();
    let configs = [
        http_config(),
        CrawlerRunConfig {
            url_matcher: Some(UrlMatcher::One("https://example.test/*".into())),
            page_timeout_ms: 0,
            ..http_config()
        },
    ];
    let results = timeout(
        WAIT,
        crawler.pipeline().arun_matched(&[URL.into()], &configs),
    )
    .await
    .expect("selected configuration should return an error immediately");
    assert_eq!(results[0].failure_code(), Some(FailureCode::InvalidOptions));
    assert!(results[0].error_message.contains("page_timeout_ms"));
}

#[tokio::test]
async fn zero_page_timeout_is_invalid_at_every_single_page_entry_point() {
    let crawler = Crawler::idle();
    let config = CrawlerRunConfig {
        page_timeout_ms: 0,
        ..http_config()
    };
    let direct = crawler.pipeline().arun(URL, &config).await;
    let collected = crawler.arun(URL, config.clone()).await;
    let (tx, mut rx) = mpsc::channel(1);
    crawler.crawl_stream(URL, config, tx).await;
    let streamed = rx.recv().await.unwrap();

    for page in [&direct, &collected[0], &streamed] {
        assert_eq!(page.failure_code(), Some(FailureCode::InvalidOptions));
        assert!(page.error_message.contains("page_timeout_ms"));
    }
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn panicking_pages_yield_failures_and_do_not_discard_pending_inputs() {
    struct PanicsOnSelectedPages;

    #[async_trait]
    impl Fetcher for PanicsOnSelectedPages {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            assert!(!request.url.ends_with("/panic"), "injected fetch panic");
            Err(CrawlError::fetch("fixture fetch failure"))
        }
    }

    let mut pipeline = Crawler::idle().pipeline().clone();
    pipeline.http = Arc::new(PanicsOnSelectedPages);
    let urls = [
        "https://first.example.test/panic".into(),
        "https://second.example.test/panic".into(),
        "https://third.example.test/page".into(),
    ];
    let config = CrawlerRunConfig {
        semaphore_count: 1,
        max_retries: 0,
        ..http_config()
    };
    let mut stream = Crawler::from_pipeline(pipeline).arun_many_stream(&urls, config);
    let mut failures = Vec::new();
    while let Some(page) = timeout(WAIT, stream.recv()).await.unwrap() {
        let code = page.failure_code();
        failures.push((page.url, code));
    }
    failures.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        failures,
        [
            (urls[0].clone(), Some(FailureCode::NoPage)),
            (urls[1].clone(), Some(FailureCode::NoPage)),
            (urls[2].clone(), Some(FailureCode::Fetch)),
        ]
    );
}
