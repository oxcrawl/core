//! Crawl worker. `CRAWL4RS_ROLE=admit` only writes the frontier. `CRAWL4RS_ROLE=fetch`
//! claims partitions and runs pages. The public HTTP entry is crawl4rs-gateway.
//! A finished page is reported through [`PageObserver`]; quotas stay on that gateway.

#![deny(unnameable_types)]

mod audit_anchor;
mod departure_board;
mod internal;
mod local_rpc;
pub use audit_anchor::spawn_audit_anchor;
pub use departure_board::DepartureBoard;
mod lane_wake;
mod native_credentials;
pub use native_credentials::serve_native_s3_credentials;
mod service;
mod signing_broker;
pub use signing_broker::{probe_signing_ingress, serve_signing_broker};

pub use internal::{
    TenantUsage, WorkerState, probe_worker_ingress, router as worker_router, serve, serve_health,
};
pub use service::{
    AdmitOutcome, CrawlService, FetchOutcome, PageObserver, ProcessRole, WorkerRole,
    new_replica_id, process_role_from_env, worker_role_from_env,
};

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use crawl4rs::Crawler;
    use crawl4rs_core::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct EchoFetch;

    #[async_trait]
    impl Fetcher for EchoFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: vec![],
                body: b"<html><head><title>T</title></head><body><h1>Hi</h1><p>Body text here.</p></body></html>"
                    .to_vec(),
                early_links: vec![],
                screenshot: Some(b"png".to_vec()),
                pdf: Some(b"pdf".to_vec()),
                js_result: None,
                ..FetchedPage::default()
            })
        }
    }

    struct Hits(AtomicU64);

    impl PageObserver for Hits {
        fn on_page(&self, _tenant: &str, _browser: bool, _llm: bool, _artifact_bytes: u64) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[derive(Default)]
    struct LinkedSite(std::sync::Mutex<Vec<String>>);

    #[async_trait]
    impl Fetcher for LinkedSite {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            self.0.lock().unwrap().push(req.url.clone());
            let body = if req.url.ends_with("/sitemap.xml") {
                "<urlset><url><loc>https://example.com/allowed/mapped</loc></url><url><loc>https://example.com/allowed/sitemap/excluded</loc></url><url><loc>https://example.com/blocked/map</loc></url><url><loc>https://example.org/out</loc></url></urlset>"
            } else {
                "<html><body><h1>Site</h1><p>Test document.</p><a href='/allowed/linked'>Next</a><a href='/allowed/excluded'>Excluded by regex</a><a href='/blocked/page'>Excluded</a><a href='https://example.org/out'>External</a></body></html>"
            };
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                body: body.as_bytes().to_vec(),
                ..Default::default()
            })
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn batch_503_retry_publishes_one_terminal_result() {
        use crawl4rs_control::JobStore;
        use std::time::{Duration, Instant};

        struct RetrySite {
            statuses: [Option<u16>; 2],
            retry_after: &'static str,
            hits: std::sync::Mutex<Vec<Instant>>,
            host_pace: Arc<HostPace>,
        }

        #[async_trait]
        impl Fetcher for RetrySite {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let budget = self.host_pace.wire_budget(req.origin_spacing).unwrap();
                budget
                    .limiter
                    .acquire_until(
                        &origin(&req.url)?,
                        budget.min_spacing.max(Duration::from_secs(2)),
                        budget.lease,
                        Instant::now() + req.timeout,
                    )
                    .await?;
                let mut hits = self.hits.lock().unwrap();
                let status = self.statuses[hits.len()];
                hits.push(Instant::now());
                let status = status.ok_or_else(|| {
                    CrawlError::Other("fixture network deadline after dispatch".into())
                        .diagnosed(FailureCode::Deadline)
                })?;
                let body = "<html><body><article><h1>Fixture</h1><p>The test document is long enough to survive the normal extraction and Markdown conversion pipeline.</p></article></body></html>";
                Ok(FetchedPage {
                    final_url: req.url.clone(),
                    url: req.url,
                    status,
                    headers: vec![("Retry-After".into(), self.retry_after.into())],
                    body: body.as_bytes().to_vec(),
                    ..Default::default()
                })
            }
        }

        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated fixture PD");
        assert!(pd.starts_with("127.0.0.1:"));
        let store = Arc::new(crawl4rs_control::TikvStore::connect(&pd).await.unwrap());
        let rate = 1000;
        store.validate_origin_budget(rate).await.unwrap();
        for (index, (responses, retry_after, timeout, status, hits, skip_reason)) in [
            ([Some(503), Some(200)], "3", 12_000, Some(200), 2, None),
            (
                [Some(503), Some(200)],
                "30",
                8_000,
                Some(503),
                1,
                Some("wait_exceeds_deadline"),
            ),
            (
                [Some(503), Some(503)],
                "0",
                12_000,
                Some(503),
                2,
                Some("retry_budget_exhausted"),
            ),
            (
                [Some(503), Some(200)],
                "0",
                1_800,
                Some(503),
                1,
                Some("policy_wait_exceeds_deadline"),
            ),
            ([Some(429), Some(200)], "0", 12_000, Some(429), 1, None),
            ([Some(503), None], "0", 12_000, None, 2, None),
        ]
        .into_iter()
        .enumerate()
        {
            let host_pace = HostPace::new();
            let limiter = RegionalOriginLimiter::new(store.clone(), rate).unwrap();
            host_pace.set_regional_limiter(Arc::new(limiter)).unwrap();
            let site = Arc::new(RetrySite {
                statuses: responses,
                retry_after,
                hits: Default::default(),
                host_pace: host_pace.clone(),
            });
            let mut pipeline = pipeline_over(site.clone());
            pipeline.host_pace = host_pace;
            let dir = tempfile::tempdir().unwrap();
            let service = Arc::new(CrawlService::new(
                Arc::new(Crawler::from_pipeline(pipeline)),
                store.clone(),
                Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap()),
                store.clone(),
                WorkerRole::All,
                None,
            ));
            let host = format!("93.184.215.{}", 10 + index);
            let cfg = CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                page_timeout_ms: timeout,
                ..Default::default()
            };
            let outcome = service
                .batch_scrape(
                    "batch-503-fixture",
                    vec![format!("http://{host}/")],
                    cfg,
                    None,
                    None,
                )
                .await
                .unwrap();
            let crate::service::AdmitOutcome::Created { crawl_id } = outcome else {
                panic!("new batch expected");
            };
            use tracing::instrument::WithSubscriber;
            #[derive(Clone, Default)]
            struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
            impl std::io::Write for Logs {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    std::io::Write::write(&mut *self.0.lock().unwrap(), bytes)
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let logs = Logs::default();
            let writer = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_ansi(false)
                .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NONE)
                .with_writer(move || writer.clone())
                .finish();
            let partitions = [crawl4rs_control::partition_of(&host)];
            assert!(
                service
                    .drain_once(&partitions, "http")
                    .with_subscriber(subscriber)
                    .await
            );
            assert!(!service.drain_once(&partitions, "http").await);
            let rows = service.pages(&crawl_id, 0, 10).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].seq, 1);
            let document = &rows[0].body;
            assert_eq!(document["card"]["status_code"], serde_json::json!(status));
            assert_eq!(document["card"]["success"], status == Some(200));
            if status != Some(200) {
                assert_eq!(document["request_id"], crawl_id);
            }
            if status == Some(503) {
                assert_eq!(
                    document["failure"],
                    serde_json::json!({"stage":"http","code":"http_status"})
                );
            }
            if status.is_none() {
                assert_eq!(document["failure"]["code"], "deadline");
            }
            let seen = site.hits.lock().unwrap();
            assert_eq!(seen.len(), hits);
            if hits == 2 {
                let minimum = if status == Some(200) { 2900 } else { 1900 };
                assert!(seen[1].duration_since(seen[0]) >= Duration::from_millis(minimum));
            }
            let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert_eq!(output.matches("event=\"page_published\"").count(), 1);
            let skip = output
                .lines()
                .find(|line| line.contains("event=\"fetch_retry_skipped\""));
            if let Some(reason) = skip_reason {
                let event = skip.expect(&output);
                assert!(
                    event.contains(&crawl_id) && event.contains(reason),
                    "{event}"
                );
                assert!(!event.contains(&host), "{event}");
            } else {
                assert!(skip.is_none(), "{output}");
            }
            println!(
                "batch 503 fixture request_id={crawl_id} status={status:?} wire_attempts={hits} pages={} skip_reason={skip_reason:?}",
                rows.len(),
            );
        }
    }

    #[tokio::test]
    async fn operations_schedule_only_their_intended_urls() {
        for operation in [
            "scrape",
            "batch",
            "crawl",
            "crawl_cap",
            "crawl_depth_zero",
            "crawl_no_sitemap",
            "crawl_only_sitemap",
            "crawl_only_no_sitemap",
            "map",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let site = Arc::new(LinkedSite::default());
            let frontier = if operation == "scrape" {
                crawl4rs_control::MemoryFrontier::new()
            } else {
                crawl4rs_control::MemoryFrontier::cluster()
            };
            let service = Arc::new(CrawlService::new(
                Arc::new(Crawler::from_pipeline(pipeline_over(site.clone()))),
                Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await),
                Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap()),
                Arc::new(frontier),
                WorkerRole::All,
                None,
            ));
            let cfg = CrawlerRunConfig {
                include_links: true,
                deep: Some(DeepCrawlConfig {
                    max_depth: if operation == "crawl_depth_zero" {
                        0
                    } else {
                        1
                    },
                    max_pages: if operation == "crawl_cap" { 2 } else { 4 },
                    seed_sitemap: !matches!(
                        operation,
                        "crawl_no_sitemap" | "crawl_only_no_sitemap"
                    ),
                    sitemap: if matches!(operation, "crawl_only_sitemap" | "crawl_only_no_sitemap")
                    {
                        SitemapMode::Only
                    } else {
                        SitemapMode::Include
                    },
                    include_paths: vec!["/allowed.*".into()],
                    exclude_paths: vec!["/excluded$".into()],
                    ..Default::default()
                }),
                ..Default::default()
            };
            match operation {
                "scrape" => {
                    let FetchOutcome::Page(page) = service
                        .fetch_page("test", cfg, "https://example.com/")
                        .await
                        .unwrap()
                    else {
                        panic!("page expected")
                    };
                    assert_eq!(page.card.url, "https://example.com/");
                }
                "map" => {
                    let links = service
                        .map_links(
                            "test",
                            "https://example.com/",
                            None,
                            100,
                            SitemapMode::Include,
                            false,
                        )
                        .await
                        .unwrap();
                    assert!(links.contains(&"https://example.com/allowed/mapped".into()));
                    assert!(links.contains(&"https://example.com/allowed/linked".into()));
                    assert!(
                        links
                            .iter()
                            .all(|url| url.starts_with("https://example.com/"))
                    );
                }
                _ => {
                    let outcome = if operation == "batch" {
                        service
                            .batch_scrape(
                                "test",
                                vec![
                                    "https://example.com/".into(),
                                    "https://example.com/explicit".into(),
                                    "https://example.com/explicit".into(),
                                ],
                                cfg,
                                None,
                                None,
                            )
                            .await
                    } else {
                        service
                            .crawl("test", "https://example.com/".into(), cfg, None, None)
                            .await
                    }
                    .unwrap();
                    let crate::service::AdmitOutcome::Created { crawl_id } = outcome else {
                        panic!("new job expected")
                    };
                    for _ in 0..10 {
                        let parts = service.frontier.claim("test", "http").await.unwrap();
                        if !service.drain_once(&parts, "http").await {
                            break;
                        }
                    }
                    let header = service.header(&crawl_id).await.unwrap().unwrap();
                    assert_eq!(header.status, "done");
                    if let Some((depth, mode)) = match operation {
                        "crawl_no_sitemap" => Some((1, "skip")),
                        "crawl_only_no_sitemap" => Some((0, "only")),
                        _ => None,
                    } {
                        let spec: serde_json::Value =
                            serde_json::from_str(&header.payload_json).unwrap();
                        assert_eq!(spec["max_depth"], depth);
                        assert_eq!(spec["sitemap"], mode);
                    }
                    let pages = service.pages(&crawl_id, 0, 100).await.unwrap();
                    assert_eq!(
                        pages.len(),
                        match operation {
                            "batch" | "crawl_cap" | "crawl_no_sitemap" | "crawl_only_sitemap" => 2,
                            "crawl_depth_zero" | "crawl_only_no_sitemap" => 1,
                            _ => 3,
                        }
                    );
                }
            }
            let hits = site.0.lock().unwrap();
            match operation {
                "scrape" => assert_eq!(*hits, ["https://example.com/"]),
                "batch" => {
                    assert_eq!(hits.len(), 2);
                    assert!(hits.contains(&"https://example.com/explicit".into()));
                    assert!(!hits.iter().any(|url| url.ends_with("sitemap.xml")));
                }
                "crawl" => {
                    assert!(hits.contains(&"https://example.com/allowed/mapped".into()));
                    assert!(hits.contains(&"https://example.com/allowed/linked".into()));
                    assert!(!hits.iter().any(|url| url.contains("blocked")
                        || url.contains("excluded")
                        || url.contains("example.org")));
                }
                "crawl_cap" => {
                    assert_eq!(hits.len(), 3, "two documents plus the discovery sitemap");
                }
                "crawl_depth_zero" => {
                    assert_eq!(
                        *hits,
                        ["https://example.com/"],
                        "depth zero does not discover more pages"
                    );
                }
                "crawl_no_sitemap" => {
                    assert_eq!(
                        *hits,
                        ["https://example.com/", "https://example.com/allowed/linked"]
                    );
                }
                "crawl_only_sitemap" => assert_eq!(
                    *hits,
                    [
                        "https://example.com/",
                        "https://example.com/sitemap.xml",
                        "https://example.com/allowed/mapped"
                    ]
                ),
                "crawl_only_no_sitemap" => assert_eq!(*hits, ["https://example.com/"]),
                "map" => {
                    assert_eq!(
                        hits.len(),
                        2,
                        "map fetches discovery sources, not discovered pages"
                    );
                }
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn explicit_wire_operations_persist_distinct_execution_specs() {
        let dir = tempfile::tempdir().unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await),
            Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap()),
            Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
            WorkerRole::All,
            None,
        ));
        let state = WorkerState {
            service: service.clone(),
            llm: Arc::new(DisabledLlm),
            token: Some("test-token".into()),
            audit_read_token: None,
            usage: None,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client =
            crawl4rs_wire::WorkerClient::new(format!("http://{addr}"), Some("test-token".into()));
        let server = tokio::spawn(async move { axum::serve(listener, worker_router(state)).await });
        // The internal crawl route enforces its own cardinality, independently
        // of public gateway validation and the typed client's single URL.
        for urls in [
            vec![],
            vec!["https://example.com/a", "https://example.com/b"],
        ] {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let body = serde_json::json!({"tenant": "test", "urls": urls, "config": {}, "idempotency_key": null, "webhook_url": null}).to_string();
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(format!("POST /internal/crawl HTTP/1.1\r\nHost: localhost\r\nx-internal-token: test-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        }
        let created = client
            .crawl(
                "test",
                "https://example.com/".into(),
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
        let crawl4rs_wire::AdmitOutcome::Created { crawl_id } = created else {
            panic!("new job expected")
        };
        let header = service.header(&crawl_id).await.unwrap().unwrap();
        let original = header.payload_json;
        let spec: serde_json::Value = serde_json::from_str(&original).unwrap();
        assert_eq!(spec["max_depth"], 1);
        assert_eq!(spec["allow_subdomains"], true);
        assert_eq!(spec["sitemap"], "include");
        assert_eq!(
            service
                .progress(&crawl_id)
                .await
                .unwrap()
                .unwrap()
                .page_limit,
            50
        );
        let created = client
            .batch_scrape(
                "test",
                vec![
                    "https://example.com/a".into(),
                    "https://example.com/b".into(),
                ],
                CrawlerRunConfig {
                    deep: Some(DeepCrawlConfig {
                        max_pages: 101,
                        strategy: DeepStrategy::Dfs,
                        url_patterns: vec!["/docs/*".into()],
                        ..Default::default()
                    }),
                    adaptive: Some(Default::default()),
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();
        let crawl4rs_wire::AdmitOutcome::Created { crawl_id: batch_id } = created else {
            panic!("new job expected")
        };
        let header = service.header(&batch_id).await.unwrap().unwrap();
        let spec: serde_json::Value = serde_json::from_str(&header.payload_json).unwrap();
        assert_eq!(spec["batch"], true);
        assert_eq!(spec["config"]["batch_retry_503"], true);
        assert_eq!(spec["max_depth"], 0);
        assert_eq!(spec["sitemap"], "skip");
        assert!(spec["config"]["deep"].is_null());
        assert!(spec["config"]["adaptive"].is_null());
        assert_eq!(
            service
                .progress(&batch_id)
                .await
                .unwrap()
                .unwrap()
                .page_limit,
            2
        );
        assert_eq!(
            service
                .header(&crawl_id)
                .await
                .unwrap()
                .unwrap()
                .payload_json,
            original
        );
        server.abort();
        let _ = server.await;
    }

    pub(super) fn pipeline() -> Pipeline {
        pipeline_over(Arc::new(EchoFetch))
    }

    struct TestNameResolver;
    static ADMIT_TIMEOUT_LOOKUPS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
    static ADMIT_MIXED_LOOKUPS: AtomicU64 = AtomicU64::new(0);
    static ADMIT_SHORT_LOOKUPS: AtomicU64 = AtomicU64::new(0);

    #[async_trait]
    impl NameResolver for TestNameResolver {
        async fn resolve(
            &self,
            host: &str,
            port: u16,
        ) -> Result<Vec<std::net::SocketAddr>, String> {
            match host {
                "example.com" | "www.example.com" | "ads.example.com" | "example.org" => {
                    Ok(vec![std::net::SocketAddr::from(([93, 184, 216, 34], port))])
                }
                _ => Err(format!("no fixture DNS record for {host}")),
            }
        }

        async fn resolve_diagnosed(
            &self,
            host: &str,
            port: u16,
        ) -> Result<Vec<std::net::SocketAddr>, CrawlError> {
            let lookups = match host {
                "admit-timeout-a.example.org" => &ADMIT_TIMEOUT_LOOKUPS[0],
                "admit-timeout-b.example.org" => &ADMIT_TIMEOUT_LOOKUPS[1],
                "admit-mixed.example.org" => &ADMIT_MIXED_LOOKUPS,
                "admit-short.example.org" => &ADMIT_SHORT_LOOKUPS,
                _ => {
                    return self
                        .resolve(host, port)
                        .await
                        .map_err(|error| CrawlError::Other(error).diagnosed(FailureCode::Dns));
                }
            };
            let attempt = lookups.fetch_add(1, Ordering::Relaxed);
            if attempt == 0 {
                return Err(
                    CrawlError::Io(std::io::ErrorKind::TimedOut.into()).diagnosed(FailureCode::Dns)
                );
            }
            let mut addresses = vec![std::net::SocketAddr::from(([93, 184, 216, 34], port))];
            if host == "admit-mixed.example.org" {
                addresses.push(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
            }
            Ok(addresses)
        }
    }
    fn pipeline_over(fetch: Arc<dyn Fetcher>) -> Pipeline {
        install_name_resolver(Arc::new(TestNameResolver));
        Pipeline {
            approved_sources: None,
            site_policies: Arc::new(Vec::new()),
            http: fetch.clone(),
            browser: fetch,
            cache: Arc::new(NullCache),
            robots: Arc::new(AllowAllRobots),
            process: Arc::new(crawl4rs_html::HtmlProcessor),
            extract: Arc::new(crawl4rs_extract::StrategyExtractor::new(Arc::new(
                DisabledLlm,
            ))),
            limiter: Arc::new(NoLimit),
            memory: Arc::new(NoMemoryGate),
            browser_config: BrowserConfig::default(),
            default_user_agent: default_user_agent(),
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: true,
            host_pace: HostPace::new(),
        }
    }

    #[tokio::test]
    async fn sharded_frontier_finishes_and_reports_each_page() {
        let hits = Arc::new(Hits(AtomicU64::new(0)));
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        let mut service = CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(blobs),
            frontier,
            WorkerRole::All,
            None,
        );
        service.set_observer(hits.clone());
        let service = Arc::new(service);
        let timed_out = service
            .admit_scrape_diagnosed(
                "acme",
                vec!["https://admit-short.example.org/".into()],
                CrawlerRunConfig {
                    page_timeout_ms: 500,
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(timed_out.code, FailureCode::Dns);
        assert!(timed_out.crawl_id.is_none());
        assert_eq!(ADMIT_SHORT_LOOKUPS.load(Ordering::Relaxed), 1);

        let rejected = service
            .admit_scrape_diagnosed(
                "acme",
                vec!["https://admit-mixed.example.org/".into()],
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(rejected.code, FailureCode::PolicyDenied);
        assert!(rejected.crawl_id.is_none());
        assert_eq!(ADMIT_MIXED_LOOKUPS.load(Ordering::Relaxed), 2);

        let created = service
            .admit(
                "acme",
                vec![
                    "https://admit-timeout-a.example.org/".into(),
                    "https://admit-timeout-b.example.org/".into(),
                ],
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            ADMIT_TIMEOUT_LOOKUPS
                .each_ref()
                .map(|count| count.load(Ordering::Relaxed)),
            [2, 2]
        );
        let crawl_id = match created {
            crate::service::AdmitOutcome::Created { crawl_id }
            | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        for _ in 0..5 {
            let parts = service.frontier.claim("test", "http").await.unwrap();
            if !service.drain_once(&parts, "http").await {
                break;
            }
        }
        let header = service.header(&crawl_id).await.unwrap().unwrap();
        assert_eq!(header.status, "done");
        let progress = service.progress(&crawl_id).await.unwrap().unwrap();
        assert_eq!(progress.remaining, 0);
        assert_eq!(progress.enqueued, 2);
        assert_eq!(service.pages(&crawl_id, 0, 10).await.unwrap().len(), 2);
        assert_eq!(hits.0.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn one_page_waits_until_a_fetch_replica_drains_it() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(blobs),
            frontier,
            WorkerRole::Http,
            None,
        ));
        let waiting = {
            let service = Arc::clone(&service);
            tokio::spawn(async move {
                service
                    .fetch_page("acme", CrawlerRunConfig::default(), "https://example.com/a")
                    .await
            })
        };
        // Admit resolves DNS before the page is queued. Keep draining until that
        // finishes; a short loop gives up while the caller is still in DNS.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(50);
        while !waiting.is_finished() && tokio::time::Instant::now() < deadline {
            let parts = service.frontier.claim("fetch-1", "http").await.unwrap();
            if !service.drain_once(&parts, "http").await {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
        let outcome = waiting.await.unwrap().unwrap();
        match outcome {
            FetchOutcome::Page(document) => assert!(document.card.success),
            FetchOutcome::Remote { peer } => panic!("page was redirected to {peer}"),
        }
    }

    #[tokio::test]
    async fn discovered_links_are_queued_while_seed_sitemap_is_still_loading() {
        struct GatedSite {
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }
        #[async_trait]
        impl Fetcher for GatedSite {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let body = if req.url.ends_with("/sitemap.xml") {
                    self.entered.notify_one();
                    self.release.notified().await;
                    "<urlset></urlset>"
                } else {
                    "<html><body><p>Readable article body.</p><a href='/linked'>Next</a></body></html>"
                };
                Ok(FetchedPage {
                    final_url: req.url.clone(),
                    url: req.url,
                    status: 200,
                    body: body.as_bytes().to_vec(),
                    ..Default::default()
                })
            }
        }
        let site = Arc::new(GatedSite {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let dir = tempfile::tempdir().unwrap();
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline_over(site.clone()))),
            Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await),
            Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap()),
            frontier.clone(),
            WorkerRole::Http,
            None,
        ));
        let outcome = service
            .crawl(
                "tenant",
                "https://93.184.216.34/".into(),
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
        let id = match outcome {
            crate::service::AdmitOutcome::Created { crawl_id } => crawl_id,
            other => panic!("unexpected admission: {other:?}"),
        };
        let parts = service.frontier.claim("fetch", "http").await.unwrap();
        let draining = {
            let service = service.clone();
            let parts = parts.clone();
            tokio::spawn(async move { service.drain_once(&parts, "http").await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), site.entered.notified())
            .await
            .unwrap();
        let children = service.frontier.pull(&parts, "http", 8).await.unwrap();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].url, "https://93.184.216.34/linked");
        assert_eq!(
            service.header(&id).await.unwrap().unwrap().status,
            "running"
        );
        site.release.notify_one();
        assert!(draining.await.unwrap());
        assert_eq!(service.progress(&id).await.unwrap().unwrap().remaining, 1);
    }

    /// Answers at once, except `/slow`, which takes `slow` to respond.
    struct SlowOnePage {
        slow: std::time::Duration,
    }

    #[async_trait]
    impl Fetcher for SlowOnePage {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            if req.url.ends_with("/slow") {
                tokio::time::sleep(self.slow).await;
            }
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: vec![],
                body: b"<html><body><p>article text that is long enough to keep as a real page.</p></body></html>".to_vec(),
                ..FetchedPage::default()
            })
        }
    }

    #[tokio::test]
    async fn a_slow_origin_does_not_hold_back_other_origins() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await);
        let blobs = Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap());
        let fetch = Arc::new(SlowOnePage {
            slow: std::time::Duration::from_secs(8),
        });
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline_with(
                fetch.clone(),
                fetch,
                false,
            ))),
            jobs,
            blobs,
            Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
            WorkerRole::Http,
            None,
        ));
        let mut urls = vec!["https://example.com/slow".to_string()];
        urls.extend((0..40).map(|n| format!("https://example.com:{}/fast/{n}", 5000 + n)));
        let crawl_id = match service
            .admit("acme", urls, CrawlerRunConfig::default(), None, None)
            .await
            .unwrap()
        {
            crate::service::AdmitOutcome::Created { crawl_id }
            | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let drain = tokio::spawn(Arc::clone(&service).drain_frontier("http-1".into(), shutdown));
        // Five times the old batch of eight would run serially behind the slow page.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
        while service.pages(&crawl_id, 0, 100).await.unwrap().len() < 40 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "fast pages waited on the slow one"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // Recording precedes sitemap discovery and item acknowledgement.
        loop {
            let progress = service.progress(&crawl_id).await.unwrap().unwrap();
            if progress.remaining <= 1 {
                assert_eq!(progress.remaining, 1, "slow page is still in flight");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "fast origins did not finish their metadata requests"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            service
                .pages(&crawl_id, 0, 100)
                .await
                .unwrap()
                .iter()
                .all(|p| p.body["card"]["success"].as_bool() == Some(true))
        );
        stop.send(true).unwrap();
        drain.abort();
    }

    struct FixedFetch {
        body: &'static [u8],
    }

    #[async_trait]
    impl Fetcher for FixedFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            Ok(FetchedPage {
                url: req.url.clone(),
                final_url: req.url,
                status: 200,
                headers: vec![],
                body: self.body.to_vec(),
                ..FetchedPage::default()
            })
        }
    }

    fn pipeline_with(
        http: Arc<dyn Fetcher>,
        browser: Arc<dyn Fetcher>,
        local_browser: bool,
    ) -> Pipeline {
        let mut pipeline = pipeline();
        pipeline.http = http;
        pipeline.browser = browser;
        pipeline.local_browser = local_browser;
        pipeline
    }

    #[tokio::test]
    async fn http_worker_does_not_handoff_a_challenge_to_the_browser_lane() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let dir = tempfile::tempdir().unwrap();
        let jobs = Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await);
        let blobs = Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap());
        let challenge = Arc::new(FixedFetch {
            body: b"<html><body>Pardon Our Interruption</body></html>",
        });
        let http = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline_with(
                challenge,
                Arc::new(FixedFetch {
                    body: b"browser must not fetch a challenge",
                }),
                false,
            ))),
            jobs.clone(),
            blobs.clone(),
            frontier.clone(),
            WorkerRole::Http,
            None,
        ));
        let created = http
            .admit(
                "acme",
                vec!["https://example.com/blocked".into()],
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
        let crawl_id = match created {
            crate::service::AdmitOutcome::Created { crawl_id }
            | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        for _ in 0..5 {
            let parts = http.frontier.claim("http-1", "http").await.unwrap();
            if !http.drain_once(&parts, "http").await {
                break;
            }
        }
        let pages = http.pages(&crawl_id, 0, 10).await.unwrap();
        assert_eq!(pages.len(), 1);
        assert!(pages[0].body.to_string().contains("Akamai challenge"));
        let progress = http.progress(&crawl_id).await.unwrap().unwrap();
        assert_eq!(progress.remaining, 0);
        assert_eq!(
            http.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
    }

    #[tokio::test]
    async fn crawl_keeps_webhook_url_and_finishes_without_worker_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        let blobs = crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(blobs),
            Arc::new(crawl4rs_control::MemoryFrontier::new()),
            WorkerRole::All,
            None,
        ));
        let created = service
            .admit(
                "acme",
                vec!["https://example.com/a".into()],
                CrawlerRunConfig::default(),
                None,
                Some("http://1.1.1.1:9/hook".into()),
            )
            .await
            .unwrap();
        let crawl_id = match created {
            crate::service::AdmitOutcome::Created { crawl_id }
            | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        let mut status = String::new();
        for _ in 0..50 {
            status = service.header(&crawl_id).await.unwrap().unwrap().status;
            if status == "done" || status == "failed" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(status, "done");
        let header = service.header(&crawl_id).await.unwrap().unwrap();
        assert_eq!(header.webhook_url.as_deref(), Some("http://1.1.1.1:9/hook"));
        assert!(header.webhook_result.is_none());
        let events = service.events_after(&crawl_id, 0).await.unwrap();
        assert!(events.iter().any(|event| event.kind == "done"));
        let page = events
            .iter()
            .find(|event| event.kind == "page")
            .expect("page event");
        assert!(page.body.get("page_seq").is_some());
        assert!(page.body.get("card").is_none());
        assert!(page.body.get("markdown").is_none());
        assert_eq!(
            service.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
    }

    #[tokio::test]
    async fn provisional_preview_precedes_durable_page_and_is_opt_in() {
        let (service, _, _, id, item) = one_item(
            Arc::new(EchoFetch),
            Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
        )
        .await;
        let header = service.header(&id).await.unwrap().unwrap();
        let mut spec: serde_json::Value = serde_json::from_str(&header.payload_json).unwrap();
        spec["config"]["emit_preview"] = serde_json::json!(true);
        service
            .jobs
            .set_payload(&id, &spec.to_string())
            .await
            .unwrap();
        service
            .run_watched(
                &item,
                std::time::Duration::from_secs(15),
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap();
        let events = service.events_after(&id, 0).await.unwrap();
        let preview = events.iter().find(|e| e.kind == "preview").unwrap();
        let page = events.iter().find(|e| e.kind == "page").unwrap();
        assert!(preview.seq < page.seq);
        assert!(!preview.body["markdown"].as_str().unwrap().is_empty());
        assert!(preview.body.get("success").is_none());
        assert!(!CrawlerRunConfig::default().emit_preview);
    }

    #[tokio::test]
    async fn prefix_parsing_overlaps_download_but_publication_waits_for_full_policy_check() {
        struct Download {
            release: tokio::sync::Notify,
            restricted: bool,
        }
        #[async_trait]
        impl Fetcher for Download {
            async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
                let prefix = format!("<html><body><p>{}</p>", "Early readable text. ".repeat(400));
                if let Some(tx) = &req.body_prefix {
                    tx.send(BodyPrefix {
                        encoded: false,
                        page: FetchedPage {
                            url: req.url.clone(),
                            final_url: req.url.clone(),
                            status: 200,
                            headers: vec![("content-type".into(), "text/html".into())],
                            body: prefix.clone().into_bytes(),
                            ..Default::default()
                        },
                    })
                    .await
                    .unwrap();
                }
                self.release.notified().await;
                Ok(FetchedPage {
                    url: req.url.clone(),
                    final_url: req.url,
                    status: 200,
                    headers: if self.restricted {
                        vec![
                            ("content-type".into(), "text/html".into()),
                            ("content-signal".into(), "use=reference".into()),
                        ]
                    } else {
                        vec![("content-type".into(), "text/html".into())]
                    },
                    body: format!("{prefix}<p>Complete tail.</p></body></html>").into_bytes(),
                    ..Default::default()
                })
            }
        }
        struct Processor {
            parsed: Arc<tokio::sync::Notify>,
        }
        impl PageProcessor for Processor {
            fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage {
                let result = crawl4rs_html::HtmlProcessor.process(page, cfg);
                self.parsed.notify_one();
                result
            }
        }
        for restricted in [false, true] {
            let fetch = Arc::new(Download {
                release: tokio::sync::Notify::new(),
                restricted,
            });
            let parsed = Arc::new(tokio::sync::Notify::new());
            let mut pipeline = pipeline_over(fetch.clone());
            pipeline.process = Arc::new(Processor {
                parsed: parsed.clone(),
            });
            let dir = tempfile::tempdir().unwrap();
            let service = Arc::new(CrawlService::new(
                Arc::new(Crawler::from_pipeline(pipeline)),
                Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await),
                Arc::new(crawl4rs_control::DirBlob::open(dir.path().join("objects")).unwrap()),
                Arc::new(crawl4rs_control::MemoryFrontier::cluster()),
                WorkerRole::Http,
                None,
            ));
            let cfg = CrawlerRunConfig {
                emit_preview: true,
                allow_policy_downgrade: true,
                fetch_mode: FetchMode::Http,
                ..Default::default()
            };
            let id = match service
                .batch_scrape(
                    "fixture",
                    vec!["https://93.184.216.34/".into()],
                    cfg,
                    None,
                    None,
                )
                .await
                .unwrap()
            {
                crate::service::AdmitOutcome::Created { crawl_id } => crawl_id,
                _ => unreachable!(),
            };
            let parts = service
                .frontier
                .claim("preview-worker", "http")
                .await
                .unwrap();
            let draining = {
                let service = service.clone();
                tokio::spawn(async move { service.drain_once(&parts, "http").await })
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), parsed.notified())
                .await
                .unwrap();
            assert!(
                !draining.is_finished(),
                "prefix parsed while source still downloading"
            );
            assert!(
                !service
                    .events_after(&id, 0)
                    .await
                    .unwrap()
                    .iter()
                    .any(|e| e.kind == "preview")
            );
            fetch.release.notify_one();
            assert!(draining.await.unwrap());
            let events = service.events_after(&id, 0).await.unwrap();
            if restricted {
                assert!(
                    !events.iter().any(|e| e.kind == "preview"),
                    "late retention restriction must suppress parsed candidates"
                );
                let pages = service.pages(&id, 0, 1).await.unwrap();
                let text = pages[0].body["markdown"].as_str().unwrap();
                assert!(
                    text.chars().count() <= 200,
                    "reference mode permits only the existing bounded excerpt"
                );
                assert!(!text.contains("Complete tail"));
                assert_eq!(pages[0].body["policy"]["saving_mode"], "reference");
            } else {
                assert!(events.iter().filter(|e| e.kind == "preview").count() >= 2);
                assert!(
                    service.pages(&id, 0, 1).await.unwrap()[0].body["markdown"]
                        .as_str()
                        .unwrap()
                        .contains("Complete tail")
                );
            }
        }
    }

    /// Answers like [`EchoFetch`] after a delay, so a test can overlap or interrupt a page.
    struct SlowFetch(std::time::Duration);

    #[async_trait]
    impl Fetcher for SlowFetch {
        async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
            tokio::time::sleep(self.0).await;
            EchoFetch.fetch(req).await
        }
    }

    /// Counts lease renewals and acknowledgements on the wrapped frontier.
    #[derive(Default)]
    struct CountingFrontier {
        inner: crawl4rs_control::MemoryFrontier,
        renewals: AtomicU64,
        acks: AtomicU64,
        acked: tokio::sync::Notify,
        stalled_renewal: Option<Arc<tokio::sync::Notify>>,
        stalled_pull: Option<Arc<tokio::sync::Notify>>,
        resume_pull: Option<Arc<tokio::sync::Notify>>,
        stall_after_pull: bool,
        heartbeats: AtomicU64,
        assignment_changed: tokio::sync::Notify,
        stalled_epoch_reads: AtomicU64,
        epoch_stalled: tokio::sync::Notify,
        fail_claim: std::sync::atomic::AtomicBool,
        claims: AtomicU64,
        claim_rejected: tokio::sync::Notify,
        pulls: AtomicU64,
        pulled: tokio::sync::Notify,
    }

    impl CountingFrontier {
        async fn pause_pull(&self, started: &tokio::sync::Notify) {
            started.notify_one();
            if let Some(resume) = &self.resume_pull {
                resume.notified().await;
            } else {
                std::future::pending::<()>().await;
            }
        }
    }

    #[async_trait]
    impl crawl4rs_control::Frontier for CountingFrontier {
        async fn enqueue(
            &self,
            item: crawl4rs_control::FrontierItem,
        ) -> Result<(), crawl4rs_control::ControlError> {
            self.inner.enqueue(item).await
        }
        async fn pull(
            &self,
            partitions: &[u32],
            lane: &str,
            limit: usize,
        ) -> Result<Vec<crawl4rs_control::FrontierItem>, crawl4rs_control::ControlError> {
            let pull = self.pulls.fetch_add(1, Ordering::Relaxed);
            self.pulled.notify_one();
            let stall = self.stalled_pull.as_deref().filter(|_| pull == 0);
            if let Some(started) = stall.filter(|_| !self.stall_after_pull) {
                self.pause_pull(started).await;
            }
            let batch = self.inner.pull(partitions, lane, limit).await;
            if let Some(started) = stall.filter(|_| self.stall_after_pull) {
                self.pause_pull(started).await;
            }
            batch
        }
        async fn ack(&self, id: &str) -> Result<(), crawl4rs_control::ControlError> {
            self.inner.ack(id).await?;
            self.acks.fetch_add(1, Ordering::Relaxed);
            self.acked.notify_one();
            Ok(())
        }
        async fn renew(
            &self,
            _item: &crawl4rs_control::FrontierItem,
        ) -> Result<(), crawl4rs_control::ControlError> {
            self.renewals.fetch_add(1, Ordering::Relaxed);
            if let Some(started) = &self.stalled_renewal {
                started.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
        async fn heartbeat(
            &self,
            replica: &str,
            lane: &str,
        ) -> Result<(), crawl4rs_control::ControlError> {
            self.heartbeats.fetch_add(1, Ordering::Relaxed);
            self.assignment_changed.notify_one();
            self.inner.heartbeat(replica, lane).await
        }
        async fn claim(
            &self,
            replica: &str,
            lane: &str,
        ) -> Result<Vec<u32>, crawl4rs_control::ControlError> {
            self.claims.fetch_add(1, Ordering::Relaxed);
            self.assignment_changed.notify_one();
            if self.fail_claim.load(Ordering::Relaxed) {
                self.claim_rejected.notify_one();
                return Err(crawl4rs_control::ControlError::msg(
                    "injected claim failure",
                ));
            }
            self.inner.claim(replica, lane).await
        }
        async fn signal_work(&self, lane: &str) -> Result<(), crawl4rs_control::ControlError> {
            self.inner.signal_work(lane).await
        }
        async fn leave_lane(
            &self,
            replica: &str,
            lane: &str,
        ) -> Result<(), crawl4rs_control::ControlError> {
            self.inner.leave_lane(replica, lane).await
        }
        async fn wake_epoch(&self, lane: &str) -> Result<u64, crawl4rs_control::ControlError> {
            if self
                .stalled_epoch_reads
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                self.epoch_stalled.notify_one();
                std::future::pending::<()>().await;
            }
            self.inner.wake_epoch(lane).await
        }
        fn is_distributed(&self) -> bool {
            self.inner.is_distributed()
        }
    }

    /// One admitted single-page crawl and the item its frontier holds.
    async fn one_item(
        fetch: Arc<dyn Fetcher>,
        frontier: Arc<dyn crawl4rs_control::Frontier>,
    ) -> (
        Arc<CrawlService>,
        Arc<Hits>,
        Arc<crawl4rs_control::PostgresJobs>,
        String,
        crawl4rs_control::FrontierItem,
    ) {
        let hits = Arc::new(Hits(AtomicU64::new(0)));
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = Arc::new(crawl4rs_control::PostgresJobs::test_fixture().await);
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        let mut service = CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline_over(fetch))),
            jobs.clone(),
            Arc::new(blobs),
            frontier,
            WorkerRole::All,
            None,
        );
        service.set_observer(hits.clone());
        let service = Arc::new(service);
        let crawl_id = match service
            .admit(
                "acme",
                vec!["https://example.com/a".into()],
                CrawlerRunConfig::default(),
                None,
                None,
            )
            .await
            .unwrap()
        {
            crate::service::AdmitOutcome::Created { crawl_id }
            | crate::service::AdmitOutcome::Existing { crawl_id } => crawl_id,
        };
        let parts = service.frontier.claim("test", "http").await.unwrap();
        let item = service
            .frontier
            .pull(&parts, "http", 8)
            .await
            .unwrap()
            .remove(0);
        (service, hits, jobs, crawl_id, item)
    }

    const FAR: std::time::Duration = std::time::Duration::from_secs(3600);

    #[tokio::test]
    async fn an_item_run_by_two_replicas_leaves_one_page_one_event_one_usage() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let slow = Arc::new(SlowFetch(std::time::Duration::from_millis(150)));
        let (service, hits, _, crawl_id, item) = one_item(slow, frontier).await;
        // The first replica outlived its lease, so a second one runs the same item at once.
        let (first, second) = tokio::join!(
            service.run_watched(&item, FAR, FAR),
            service.run_watched(&item, FAR, FAR),
        );
        assert_eq!(first, Ok(service::DeliveryAck::Required));
        assert_eq!(second, Ok(service::DeliveryAck::Required));
        assert_eq!(service.pages(&crawl_id, 0, 10).await.unwrap().len(), 1);
        let events = service.events_after(&crawl_id, 0).await.unwrap();
        assert_eq!(events.iter().filter(|e| e.kind == "page").count(), 1);
        assert_eq!(hits.0.load(Ordering::Relaxed), 1);
        let progress = service.progress(&crawl_id).await.unwrap().unwrap();
        assert_eq!(progress.remaining, 0);
        assert_eq!(
            service.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
    }

    #[tokio::test]
    async fn an_item_redelivered_past_the_cap_fails_its_page_and_is_dropped() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let (service, _, _, crawl_id, mut item) = one_item(Arc::new(EchoFetch), frontier).await;
        item.redelivered = crawl4rs_control::MAX_REDELIVERIES + 1;
        assert_eq!(
            service.run_watched(&item, FAR, FAR).await,
            Ok(service::DeliveryAck::Required)
        );
        let pages = service.pages(&crawl_id, 0, 10).await.unwrap();
        assert_eq!(pages.len(), 1);
        assert!(pages[0].body.to_string().contains("repeated redelivery"));
        assert_eq!(pages[0].body["request_id"], crawl_id);
        assert_eq!(pages[0].body["failure"]["code"], "redelivery_exhausted");
        assert_eq!(
            service
                .progress(&crawl_id)
                .await
                .unwrap()
                .unwrap()
                .remaining,
            0
        );
        assert_eq!(
            service.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
        let pages = service.pages(&crawl_id, 0, 10).await.unwrap();
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].body["failure"]["code"], "redelivery_exhausted");
    }

    #[tokio::test]
    async fn exhausted_delivery_acks_only_after_terminal_writes_recover() {
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            ..Default::default()
        });
        let (service, hits, jobs, crawl_id, mut item) =
            one_item(Arc::new(EchoFetch), frontier.clone()).await;
        item.redelivered = crawl4rs_control::MAX_REDELIVERIES + 1;

        // Re-enqueue the same item to simulate a lease expiry and redelivery.
        for (table, expected_pages) in [("pages", 0), ("finished", 1)] {
            jobs.test_reject_item_writes(table, true).await;
            service.frontier.enqueue(item.clone()).await.unwrap();
            assert!(service.drain_once(&[item.shard], "http").await);
            assert_eq!(frontier.acks.load(Ordering::Relaxed), 0);
            assert_eq!(
                service.pages(&crawl_id, 0, 10).await.unwrap().len(),
                expected_pages
            );
            assert_eq!(
                service
                    .progress(&crawl_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .remaining,
                1
            );
            jobs.test_reject_item_writes(table, false).await;
            item.redelivered += 1;
        }

        service.frontier.enqueue(item.clone()).await.unwrap();
        assert!(service.drain_once(&[item.shard], "http").await);
        assert_eq!(frontier.acks.load(Ordering::Relaxed), 1);
        assert_eq!(hits.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            service
                .progress(&crawl_id)
                .await
                .unwrap()
                .unwrap()
                .remaining,
            0
        );
        assert_eq!(
            service.header(&crawl_id).await.unwrap().unwrap().status,
            "done"
        );
        let pages = service.pages(&crawl_id, 0, 10).await.unwrap();
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].body["failure"]["code"], "redelivery_exhausted");
    }

    #[tokio::test]
    async fn cancelling_stops_a_page_that_is_still_fetching() {
        let frontier = Arc::new(crawl4rs_control::MemoryFrontier::cluster());
        let stuck = Arc::new(SlowFetch(std::time::Duration::from_secs(60)));
        let (service, _, _, crawl_id, item) = one_item(stuck, frontier).await;
        let canceller = Arc::clone(&service);
        let id = crawl_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            canceller.cancel(&id).await.unwrap();
        });
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            service.run_watched(&item, std::time::Duration::from_millis(50), FAR),
        )
        .await
        .expect("the watcher aborts the fetch instead of waiting a minute");
        assert_eq!(outcome, Ok(service::DeliveryAck::Required));
        assert!(service.pages(&crawl_id, 0, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_long_page_keeps_renewing_its_lease() {
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            ..Default::default()
        });
        let slow = Arc::new(SlowFetch(std::time::Duration::from_millis(400)));
        let (service, _, _, crawl_id, item) = one_item(slow, frontier.clone()).await;
        let tick = std::time::Duration::from_millis(50);
        assert_eq!(
            service.run_watched(&item, tick, tick).await,
            Ok(service::DeliveryAck::Required)
        );
        assert!(frontier.renewals.load(Ordering::Relaxed) >= 2);
        assert_eq!(service.pages(&crawl_id, 0, 10).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn pending_renewal_does_not_block_page_completion() {
        struct FetchAfterRenewalStarts(Arc<tokio::sync::Notify>);

        #[async_trait]
        impl Fetcher for FetchAfterRenewalStarts {
            async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
                self.0.notified().await;
                EchoFetch.fetch(request).await
            }
        }

        let renewal_started = Arc::new(tokio::sync::Notify::new());
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_renewal: Some(renewal_started.clone()),
            ..Default::default()
        });
        let fetch = Arc::new(FetchAfterRenewalStarts(renewal_started));
        let (service, _, _, crawl_id, item) = one_item(fetch, frontier.clone()).await;
        let tick = std::time::Duration::from_millis(50);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            service.run_watched(&item, tick, tick),
        )
        .await
        .expect("page completes while renewal is pending");
        assert_eq!(outcome, Ok(service::DeliveryAck::Required));
        assert_eq!(frontier.renewals.load(Ordering::Relaxed), 1);
        assert_eq!(service.pages(&crawl_id, 0, 10).await.unwrap().len(), 1);
    }

    async fn http_worker_for_frontier(
        frontier: Arc<dyn crawl4rs_control::Frontier>,
    ) -> Arc<CrawlService> {
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(service::DelayedBlobs::default()),
            frontier,
            WorkerRole::Http,
            None,
        ))
    }

    #[tokio::test]
    async fn stalled_epoch_reads_allow_pulls_and_shutdown() {
        use crawl4rs_control::Frontier;
        use std::time::Duration;

        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_epoch_reads: AtomicU64::new(2),
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("original".into(), shutdown));
        let deadline = Duration::from_secs(1);
        tokio::time::timeout(deadline, frontier.epoch_stalled.notified())
            .await
            .unwrap();
        tokio::time::timeout(deadline, frontier.pulled.notified())
            .await
            .expect("the initial epoch probe cannot block the first pull");

        frontier.signal_work("http").await.unwrap();
        tokio::time::timeout(deadline, frontier.epoch_stalled.notified())
            .await
            .unwrap();
        tokio::time::timeout(deadline, frontier.pulled.notified())
            .await
            .expect("an idle epoch probe can recover before the poll fallback");

        frontier.stalled_epoch_reads.store(1, Ordering::Relaxed);
        tokio::time::timeout(deadline, frontier.epoch_stalled.notified())
            .await
            .unwrap();
        stop.send(true).unwrap();
        tokio::time::timeout(deadline, worker)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            frontier.claim("replacement", "http").await.unwrap().len(),
            crawl4rs_control::partitions() as usize
        );
    }

    #[tokio::test]
    async fn failed_claim_stops_pulling_until_a_bounded_retry_succeeds() {
        use crawl4rs_control::{CLAIM_REFRESH_MS, Frontier};
        use std::time::Duration;

        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("fixture".into(), shutdown));
        let retry = Duration::from_millis(CLAIM_REFRESH_MS) + Duration::from_secs(2);
        tokio::time::timeout(retry, frontier.pulled.notified())
            .await
            .unwrap();
        assert_eq!(frontier.claims.load(Ordering::Relaxed), 1);

        frontier.fail_claim.store(true, Ordering::Relaxed);
        frontier.signal_work("http").await.unwrap();
        tokio::time::timeout(retry, frontier.claim_rejected.notified())
            .await
            .unwrap();
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 1);

        // A new wake and a regular idle poll must both respect the failed claim's retry delay.
        frontier.signal_work("http").await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(3), frontier.claim_rejected.notified())
                .await
                .is_err()
        );
        assert_eq!(frontier.claims.load(Ordering::Relaxed), 2);
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 1);

        frontier.fail_claim.store(false, Ordering::Relaxed);
        tokio::time::timeout(retry, frontier.pulled.notified())
            .await
            .unwrap();
        assert_eq!(frontier.claims.load(Ordering::Relaxed), 3);
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 2);
        stop.send(true).unwrap();
        worker.await.unwrap();
    }

    #[tokio::test]
    async fn pending_pull_keeps_heartbeat_and_claim_refresh_running() {
        use crawl4rs_control::{CLAIM_REFRESH_MS, Frontier, FrontierItem};
        use std::time::Duration;

        let started = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_pull: Some(started.clone()),
            resume_pull: Some(resume.clone()),
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        // A deleted crawl's delivery can be acknowledged without running a fetch.
        frontier
            .enqueue(FrontierItem {
                id: "pending-pull-item".into(),
                crawl_id: "deleted-crawl".into(),
                tenant: "fixture".into(),
                url: "https://fixture.invalid/".into(),
                host: "fixture.invalid".into(),
                shard: 0,
                lane: "http".into(),
                logical_page_id: String::new(),
                page_execution: None,
                attempt: 0,
                depth: 0,
                redelivered: 0,
                lease_token: String::new(),
            })
            .await
            .unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("fixture".into(), shutdown));
        let deadline = Duration::from_secs(3);
        tokio::time::timeout(deadline, started.notified())
            .await
            .unwrap();
        frontier.pulled.notified().await;

        tokio::time::timeout(Duration::from_millis(CLAIM_REFRESH_MS) + deadline, async {
            while frontier.heartbeats.load(Ordering::Relaxed) < 2
                || frontier.claims.load(Ordering::Relaxed) < 2
            {
                frontier.assignment_changed.notified().await;
            }
        })
        .await
        .expect("the active heartbeat and claim refresh must run while a pull is held");
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 1);

        resume.notify_one();
        tokio::time::timeout(deadline, frontier.acked.notified())
            .await
            .unwrap();
        tokio::time::timeout(deadline, frontier.pulled.notified())
            .await
            .unwrap();
        assert!(frontier.pulls.load(Ordering::Relaxed) >= 2);
        stop.send(true).unwrap();
        worker.await.unwrap();
        assert_eq!(frontier.acks.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shutdown_collects_an_in_flight_pull_before_releasing_claims() {
        use crawl4rs_control::{Frontier, FrontierItem};
        use std::time::Duration;

        let committed = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_pull: Some(committed.clone()),
            resume_pull: Some(resume.clone()),
            stall_after_pull: true,
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        frontier
            .enqueue(FrontierItem {
                id: "shutdown-pull-item".into(),
                crawl_id: "deleted-crawl".into(),
                tenant: "fixture".into(),
                url: "https://fixture.invalid/".into(),
                host: "fixture.invalid".into(),
                shard: 0,
                lane: "http".into(),
                logical_page_id: String::new(),
                page_execution: None,
                attempt: 0,
                depth: 0,
                redelivered: 0,
                lease_token: String::new(),
            })
            .await
            .unwrap();
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("original".into(), shutdown));
        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, committed.notified())
            .await
            .expect("pull committed before shutdown");

        stop.send(true).unwrap();
        tokio::task::yield_now().await;
        resume.notify_one();

        tokio::time::timeout(timeout, worker)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frontier.acks.load(Ordering::Relaxed), 1);
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 1);
        assert_eq!(
            frontier.claim("replacement", "http").await.unwrap().len(),
            crawl4rs_control::partitions() as usize,
        );
    }

    #[tokio::test]
    async fn shutdown_does_not_scan_after_an_empty_hinted_pull() {
        use std::time::Duration;

        let started = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_pull: Some(started.clone()),
            resume_pull: Some(resume.clone()),
            stall_after_pull: true,
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        service.set_board_token(Some("fixture-token".into()));
        assert!(service.notify_page_fetcher("fixture-token", Some(("http", 0))));

        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("original".into(), shutdown));
        let timeout = Duration::from_secs(5);
        tokio::time::timeout(timeout, started.notified())
            .await
            .expect("hinted pull computed its empty result");

        stop.send(true).unwrap();
        resume.notify_one();

        tokio::time::timeout(timeout, worker)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frontier.pulls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shutdown_releases_claims_while_a_pull_is_pending() {
        use crawl4rs_control::Frontier;

        let pull_started = Arc::new(tokio::sync::Notify::new());
        let frontier = Arc::new(CountingFrontier {
            inner: crawl4rs_control::MemoryFrontier::cluster(),
            stalled_pull: Some(pull_started.clone()),
            ..Default::default()
        });
        let service = http_worker_for_frontier(frontier.clone()).await;
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(service.drain_frontier("original".into(), shutdown));
        let deadline = std::time::Duration::from_secs(5);
        tokio::time::timeout(deadline, pull_started.notified())
            .await
            .expect("worker entered the pending pull");
        let epoch = frontier.wake_epoch("http").await.unwrap();
        assert!(
            frontier
                .claim("replacement", "http")
                .await
                .unwrap()
                .is_empty()
        );

        stop.send(true).unwrap();
        tokio::time::timeout(deadline, worker)
            .await
            .expect("pending pull does not delay shutdown")
            .unwrap();
        assert!(frontier.wake_epoch("http").await.unwrap() > epoch);
        assert_eq!(
            frontier.claim("replacement", "http").await.unwrap().len(),
            crawl4rs_control::partitions() as usize,
        );
    }

    #[tokio::test]
    async fn a_restart_fails_the_crawls_it_cannot_resume() {
        let dir = tempfile::tempdir().unwrap().keep();
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        let blobs = crawl4rs_control::DirBlob::open(dir.join("objects")).unwrap();
        let service = Arc::new(CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(blobs),
            Arc::new(crawl4rs_control::MemoryFrontier::new()),
            WorkerRole::All,
            None,
        ));
        // What the old process left behind: a crawl that never reached a final status.
        let id = "left-running".to_string();
        service
            .jobs
            .insert(&crawl4rs_control::CrawlHeader {
                id: id.clone(),
                tenant: "acme".into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "null".into(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        assert_eq!(service.fail_interrupted().await, Ok(1));
        assert_eq!(service.header(&id).await.unwrap().unwrap().status, "failed");
        let events = service.events_after(&id, 0).await.unwrap();
        assert!(events.iter().any(|event| event.kind == "failed"));
    }
    #[tokio::test]
    async fn artifact_delivery_failure_is_not_reported_as_a_successful_page() {
        struct Unavailable;
        #[async_trait]
        impl crawl4rs_control::BlobStore for Unavailable {
            async fn put(&self, _: &str, _: &[u8]) -> Result<(), crawl4rs_control::ControlError> {
                Err(crawl4rs_control::ControlError::msg(
                    "object store unavailable",
                ))
            }
            async fn get(
                &self,
                _: &str,
            ) -> Result<Option<Vec<u8>>, crawl4rs_control::ControlError> {
                Ok(None)
            }
            async fn delete(&self, _: &str) -> Result<(), crawl4rs_control::ControlError> {
                Ok(())
            }
        }
        let jobs = crawl4rs_control::PostgresJobs::test_fixture().await;
        let service = CrawlService::new(
            Arc::new(Crawler::from_pipeline(pipeline())),
            Arc::new(jobs),
            Arc::new(Unavailable),
            Arc::new(crawl4rs_control::MemoryFrontier::new()),
            WorkerRole::All,
            None,
        );
        let result = service
            .fetch_page_diagnosed(
                "tenant",
                CrawlerRunConfig::default(),
                "https://example.com/page",
            )
            .await;
        let error = result.unwrap_err();
        assert!(error.message.contains("delivery failed"));
        assert_eq!(error.code, crawl4rs_core::FailureCode::ArtifactWrite);
        assert!(error.crawl_id.is_some());
    }
}

mod origin_limiter;
pub use origin_limiter::RegionalOriginLimiter;
