//! Exercises the worker library's production admission path against real TiKV.

use async_trait::async_trait;
use crawl4rs::Crawler;
use crawl4rs_control::{
    BlobStore, ClusterContract, ControlError, Frontier, JobStore, TikvStore, partition_of,
};
use crawl4rs_core::{CrawlerRunConfig, FetchMode};
use crawl4rs_server::{AdmitOutcome, CrawlService, WorkerRole};
use std::net::SocketAddrV4;
use std::sync::Arc;

struct UnusedObjects;

#[async_trait]
impl BlobStore for UnusedObjects {
    async fn put(&self, _: &str, _: &[u8]) -> Result<(), ControlError> {
        panic!("admission must not write objects");
    }

    async fn get(&self, _: &str) -> Result<Option<Vec<u8>>, ControlError> {
        panic!("admission must not read objects");
    }

    async fn delete(&self, _: &str) -> Result<(), ControlError> {
        panic!("admission must not delete objects");
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; run scripts/test-regional-tikv.sh"]
async fn concurrent_worker_admission_creates_one_crawl_and_one_set_of_seeds() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    let address: SocketAddrV4 = pd.parse().expect("numeric IPv4 fixture endpoint");
    assert!(address.ip().is_loopback());
    let contract = ClusterContract::from_env()
        .unwrap()
        .expect("fixture sets OXCRAWL_CLUSTER_REGION");
    let first = TikvStore::connect_regional(&pd, contract.clone())
        .await
        .unwrap();
    let second = TikvStore::connect_regional(&pd, contract).await.unwrap();
    let service = |store: Arc<TikvStore>| {
        CrawlService::new(
            Arc::new(Crawler::idle()),
            store.clone(),
            Arc::new(UnusedObjects),
            store,
            WorkerRole::Http,
            None,
        )
    };
    let first = service(Arc::new(first));
    let store = Arc::new(second);
    let second = service(store.clone());
    let tenant = uuid::Uuid::new_v4().to_string();
    let key = "same-request";
    // Numeric public addresses exercise URL screening without an external DNS lookup.
    let urls = ["https://1.1.1.1/first", "https://93.184.215.14/second"];
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        ..Default::default()
    };
    let (left, right) = tokio::join!(
        first.batch_scrape(
            &tenant,
            urls.map(str::to_owned).into(),
            config.clone(),
            Some(key.into()),
            None
        ),
        second.batch_scrape(
            &tenant,
            urls.map(str::to_owned).into(),
            config,
            Some(key.into()),
            None
        ),
    );
    let crawl_id = match (left.unwrap(), right.unwrap()) {
        (AdmitOutcome::Created { crawl_id }, AdmitOutcome::Existing { crawl_id: replay })
        | (AdmitOutcome::Existing { crawl_id: replay }, AdmitOutcome::Created { crawl_id }) => {
            assert_eq!(crawl_id, replay);
            crawl_id
        }
        outcomes => panic!("expected one new crawl and one replay, got {outcomes:?}"),
    };

    assert_eq!(
        store.find_idempotency(&tenant, key).await.unwrap(),
        Some(crawl_id.clone())
    );
    let listed = store.list_for_tenant(&tenant, 2).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, crawl_id);
    let progress = second.progress(&crawl_id).await.unwrap().unwrap();
    assert_eq!(
        (progress.enqueued, progress.remaining, progress.page_limit),
        (2, 2, 2)
    );
    let events = second.events_after(&crawl_id, 0).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "started");
    assert_eq!(events[0].body["pages"], 2);

    let partitions = [partition_of("1.1.1.1"), partition_of("93.184.215.14")];
    let mut seeds = store.pull(&partitions, "http", 3).await.unwrap();
    seeds.sort_unstable_by(|left, right| left.url.cmp(&right.url));
    assert_eq!(
        seeds
            .iter()
            .map(|item| item.url.as_str())
            .collect::<Vec<_>>(),
        urls
    );
    assert!(
        seeds
            .iter()
            .all(|item| item.crawl_id == crawl_id && !item.lease_token.is_empty())
    );
    store.delete_crawl(&crawl_id).await.unwrap();
}
