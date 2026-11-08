//! Live TiKV checks. Set `CRAWL4RS_TIKV_PD` (for example `127.0.0.1:2379`).
//! Without that variable the test returns immediately so CI does not need a cluster.

use crawl4rs_control::{
    CrawlHeader, Frontier, FrontierItem, JobStore, TikvStore, partition_of, partitions,
};
use std::collections::HashSet;

#[tokio::test]
async fn claim_splits_and_one_host_budget_is_shared() {
    let Ok(pd) = std::env::var("CRAWL4RS_TIKV_PD") else {
        eprintln!("skip tikv live test: CRAWL4RS_TIKV_PD is unset");
        return;
    };
    // One token, then a refill only after a second. The store reads this at connect.
    unsafe { std::env::set_var("CRAWL4RS_RPS", "1") };
    let store = TikvStore::connect(&pd).await.expect("connect pd");
    let store = std::sync::Arc::new(store);

    let stamp = uuid::Uuid::new_v4();
    let replica_a = format!("live-a-{stamp}");
    let replica_b = format!("live-b-{stamp}");
    let lane = "http";

    store
        .heartbeat(&replica_a, lane)
        .await
        .expect("first heartbeat");
    let first = store.claim(&replica_a, lane).await.expect("first claim");
    assert_eq!(
        first.len(),
        partitions() as usize,
        "one replica holds every partition"
    );

    store
        .heartbeat(&replica_b, lane)
        .await
        .expect("second heartbeat");
    let waiting = store
        .claim(&replica_b, lane)
        .await
        .expect("second presence");
    assert!(
        waiting.is_empty(),
        "a new replica waits until the owner releases"
    );

    let held_a = store
        .claim(&replica_a, lane)
        .await
        .expect("owner rebalance");
    let held_b = store
        .claim(&replica_b, lane)
        .await
        .expect("new replica takes half");
    assert_eq!(held_a.len(), (partitions() as usize) / 2, "owner keeps half");
    assert_eq!(
        held_b.len(),
        (partitions() as usize) / 2,
        "new replica takes half"
    );
    let set_a: HashSet<u32> = held_a.iter().copied().collect();
    let set_b: HashSet<u32> = held_b.iter().copied().collect();
    assert!(
        set_a.is_disjoint(&set_b),
        "replicas must not share a partition"
    );
    assert_eq!(set_a.len() + set_b.len(), partitions() as usize);

    let host = format!("{stamp}.test");
    let partition = partition_of(&host);
    let owner = if set_a.contains(&partition) {
        &held_a
    } else {
        &held_b
    };
    let other = if set_a.contains(&partition) {
        &held_b
    } else {
        &held_a
    };
    let crawl_id = format!("live-{stamp}");
    store
        .insert(&CrawlHeader {
            id: crawl_id.clone(),
            tenant: "live".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "null".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .expect("insert crawl");
    let round = store
        .get(&crawl_id)
        .await
        .expect("read crawl")
        .expect("crawl row");
    assert_eq!(round.status, "running");

    for name in ["one", "two"] {
        store
            .enqueue(FrontierItem {
                id: format!("{crawl_id}-{name}"),
                crawl_id: crawl_id.clone(),
                tenant: "live".into(),
                url: format!("https://{host}/{name}"),
                host: host.clone(),
                shard: partition,
                attempt: 0,
                depth: 0,
                lane: lane.into(),
                redelivered: 0,
            })
            .await
            .expect("enqueue");
    }

    let pulled = store.pull(owner, lane, 8).await.expect("pull owner");
    assert_eq!(
        pulled.len(),
        1,
        "shared budget allows one page from this host"
    );
    assert!(
        store
            .pull(other, lane, 8)
            .await
            .expect("pull other")
            .is_empty(),
        "the other replica does not see this partition"
    );
    assert!(
        store
            .pull(owner, lane, 8)
            .await
            .expect("pull again")
            .is_empty(),
        "the second page stays queued until the host budget refills"
    );
    store.ack(&pulled[0].id).await.expect("ack");

    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
    let again = store.pull(owner, lane, 8).await.expect("pull after refill");
    assert_eq!(again.len(), 1, "one token refills after a second");
    assert_ne!(again[0].id, pulled[0].id);
    store.ack(&again[0].id).await.expect("ack second");
    store.delete_crawl(&crawl_id).await.expect("delete crawl");
}
