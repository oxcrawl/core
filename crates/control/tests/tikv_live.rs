//! Regional integration tests run against a disposable loopback TiKV fixture.
//! Start it with `scripts/test-regional-tikv.sh`. The legacy claim test uses
//! `CRAWL4RS_TIKV_PD` and skips when that variable is unset.

use crawl4rs_control::{
    CrawlHeader, Frontier, FrontierItem, JobStore, TikvStore, partition_of, partitions,
};
use std::collections::HashSet;

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn event_cursor_reaches_rows_past_the_first_scan_window() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let crawl_id = format!("event-cursor-{}", uuid::Uuid::new_v4());
    store
        .insert(&CrawlHeader {
            id: crawl_id.clone(),
            tenant: "cursor-fixture".into(),
            status: "done".into(),
            idempotency_key: None,
            webhook_url: None,
            webhook_result: None,
            payload_json: "{}".into(),
            created_at: 0,
        })
        .await
        .unwrap();

    let mut txn = client.begin_optimistic().await.unwrap();
    let event_key = |seq: i64| format!("c4/e/{crawl_id}/{seq:020}");
    for seq in 1..=10_000 {
        txn.put(event_key(seq), br#"{"kind":"page"}"#.to_vec())
            .await
            .unwrap();
    }
    txn.put(
        event_key(10_001),
        br#"{"kind":"request_authorizing","expires_at":1}"#.to_vec(),
    )
    .await
    .unwrap();
    txn.put(event_key(10_002), br#"{"kind":"done"}"#.to_vec())
        .await
        .unwrap();
    txn.put(event_key(i64::MAX), br#"{"kind":"done"}"#.to_vec())
        .await
        .unwrap();
    txn.put(format!("c4/p/{crawl_id}/{:020}", i64::MAX), b"{}".to_vec())
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let first = store.events_after(&crawl_id, i64::MIN).await.unwrap();
    assert_eq!(first.len(), 10_000);
    assert_eq!(first[0].seq, 1);
    let after = first.last().unwrap().seq;
    let hidden = store.event_window(&crawl_id, after, 1).await.unwrap();
    assert!(hidden.events.is_empty());
    let cursor = hidden
        .next_after
        .expect("the scan crossed an expired event");
    assert_eq!(cursor, 10_001);
    let visible = store.event_window(&crawl_id, cursor, 1).await.unwrap();
    assert_eq!(visible.events[0].seq, 10_002);
    let remaining = store.events_after(&crawl_id, after).await.unwrap();
    assert_eq!(
        remaining.iter().map(|event| event.seq).collect::<Vec<_>>(),
        [10_002, i64::MAX],
    );
    assert!(remaining.iter().all(|event| event.kind == "done"));
    assert!(
        store
            .events_after(&crawl_id, i64::MAX)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.list_pages(&crawl_id, i64::MAX - 1, 1).await.unwrap()[0].seq,
        i64::MAX
    );
    assert!(
        store
            .list_pages(&crawl_id, i64::MAX, 1)
            .await
            .unwrap()
            .is_empty()
    );
    store.delete_crawl(&crawl_id).await.unwrap();
}

// Configure the refill rate before the selected test process starts. Setting
// process environment from a running harness can race native libraries.
fn run_with_rate(test_name: &str, rps: &str) -> bool {
    const CHILD: &str = "OXCRAWL_TEST_TIKV_CHILD";
    if std::env::var(CHILD).as_deref() == Ok(test_name) {
        return true;
    }
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args(["--include-ignored", "--exact", test_name]);
    // Keep the observed leader transition or restart visible in CI logs.
    if std::env::var_os("OXCRAWL_TEST_TIKV_DISRUPTION").is_some() {
        command.arg("--nocapture");
    }
    let status = command
        .env(CHILD, test_name)
        .env("OXCRAWL_RPS", rps)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "TiKV fixture process failed for {test_name}"
    );
    false
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn regional_discovery_deduplicates_query_variants_across_workers() {
    use crawl4rs_control::{ClusterContract, with_item_lease};

    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let contract = ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
    let first = TikvStore::connect_regional(&pd, contract.clone())
        .await
        .unwrap();
    let second = TikvStore::connect_regional(&pd, contract).await.unwrap();
    let id = format!("ap-northeast-1~{}", uuid::Uuid::new_v4());
    let host = format!("{}.example", uuid::Uuid::new_v4());
    let header = CrawlHeader {
        id: id.clone(),
        tenant: "discovery-fixture".into(),
        status: "running".into(),
        payload_json: r#"{"ignore_query":true,"deduplicate_similar":false,"batch":false}"#.into(),
        idempotency_key: None,
        webhook_url: None,
        created_at: 0,
        webhook_result: None,
    };
    let item = |path: &str, depth| FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: id.clone(),
        tenant: header.tenant.clone(),
        url: format!("https://{host}{path}"),
        host: host.clone(),
        shard: partition_of(&host),
        attempt: 0,
        depth,
        lane: "http".into(),
        redelivered: 0,
        lease_token: String::new(),
        logical_page_id: String::new(),
        page_execution: None,
    };
    let seed = item("/root?source=seed", 0);
    first
        .admit_queued(&header, 3, std::slice::from_ref(&seed))
        .await
        .unwrap();
    let lease = first
        .pull(&[seed.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    let left = [
        item("/root?source=variant", 1),
        item("/next?source=left", 1),
    ];
    let right = [item("/next?source=right", 1)];
    assert!(first.enqueue_discovered(&id, &left).await.is_err());
    let mut stale = lease.clone();
    stale.lease_token.push('x');
    assert!(
        with_item_lease(stale, first.enqueue_discovered(&id, &left))
            .await
            .is_err()
    );
    let (left_count, right_count) = tokio::try_join!(
        with_item_lease(lease.clone(), first.enqueue_discovered(&id, &left)),
        with_item_lease(lease.clone(), second.enqueue_discovered(&id, &right)),
    )
    .unwrap();
    assert_eq!(left_count + right_count, 1);
    let distinct = [item("/different?keep=original", 1)];
    assert_eq!(
        with_item_lease(lease, second.enqueue_discovered(&id, &distinct))
            .await
            .unwrap(),
        1
    );
    assert_eq!(first.progress(&id).await.unwrap().unwrap().enqueued, 3);

    // All three pages share one publisher, so its rate limit still governs pulls.
    let urls = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut urls = HashSet::new();
        while urls.len() < 2 {
            urls.extend(
                second
                    .pull(&[seed.shard], "http", 2)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|queued| queued.url),
            );
            if urls.len() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        urls
    })
    .await
    .expect("accepted URLs should become eligible for delivery");
    assert_eq!(urls.len(), 2);
    assert!(urls.contains(&distinct[0].url));
    assert!(urls.contains(&left[1].url) || urls.contains(&right[0].url));
    first.delete_crawl(&id).await.unwrap();

    // The isolated fixture is shared with tests of pre-contract clusters.
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.delete("c4/config/cluster".to_string()).await.unwrap();
    txn.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn retained_projection_expires_without_losing_page_sequence() {
    use crawl4rs_control::unix_ms;
    use serde_json::json;

    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let id = format!("retention-fixture-{}", uuid::Uuid::new_v4());
    store
        .insert(&CrawlHeader {
            id: id.clone(),
            tenant: "retention-fixture".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let expiry = unix_ms() / 1000 + 3;
    let body = json!({
        "policy": {"extracted_expires_at": expiry},
        "artifacts": [],
        "extracted": {"count": 12},
        "card": {"success": true}
    });
    let published = store.append_page_once(&id, "item", &body).await.unwrap();
    assert!(published.created);
    assert_eq!(
        store.list_pages(&id, 0, 1).await.unwrap()[0].body["extracted"]["count"],
        12
    );
    let another_response = json!({
        "policy": {"extracted_expires_at": expiry},
        "extracted": {"count": 25},
        "artifacts": [],
        "card": {"success": true}
    });
    let same_cutoff = store
        .append_page_once(&id, "same-cutoff-item", &another_response)
        .await
        .unwrap();
    let authorization = json!({
        "policy": {"approval_expires_at": expiry},
        "extracted": {"count": 42},
        "artifacts": [],
        "card": {"success": true}
    });
    let authorized = store
        .append_page_once(&id, "authorized-item", &authorization)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(
        (expiry * 1000).saturating_sub(unix_ms()),
    ))
    .await;
    let hidden = store.list_pages(&id, 0, 1).await.unwrap().remove(0);
    assert_eq!(hidden.seq, published.seq);
    assert!(hidden.body.get("extracted").is_none());
    let second_hidden = store
        .list_pages(&id, published.seq, 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(second_hidden.seq, same_cutoff.seq);
    assert!(second_hidden.body.get("extracted").is_none());
    let delivered = store
        .list_pages(&id, same_cutoff.seq, 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(delivered.seq, authorized.seq);
    assert_eq!(delivered.body["extracted"]["count"], 42);
    assert_eq!(store.purge_expired_projections().await.unwrap(), 2);
    assert_eq!(store.purge_expired_projections().await.unwrap(), 0);
    let duplicate = store.append_page_once(&id, "item", &body).await.unwrap();
    assert!(!duplicate.created);
    assert_eq!(duplicate.seq, published.seq);
    store.set_status(&id, "purging").await.unwrap();
    let stored = store
        .list_pages_for_purge(&id, 0, 1)
        .await
        .unwrap()
        .remove(0);
    assert!(stored.body.get("extracted").is_none());
    assert_eq!(stored.body["card"]["success"], true);
    store.delete_crawl(&id).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn purge_fences_worker_writes_and_preserves_internal_inventory() {
    use crawl4rs_control::with_item_lease;
    use serde_json::json;

    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let admin = TikvStore::connect(&pd).await.unwrap();
    let worker = TikvStore::connect(&pd).await.unwrap();
    let id = format!("purge-fixture-{}", uuid::Uuid::new_v4());
    let tenant = "purge-fixture";
    admin
        .insert(&CrawlHeader {
            id: id.clone(),
            tenant: tenant.into(),
            status: "running".into(),
            idempotency_key: Some("purge-key".into()),
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    admin
        .append_page(&id, &json!({"first": true}))
        .await
        .unwrap();
    let last = admin
        .append_page(&id, &json!({"last": true}))
        .await
        .unwrap();
    admin
        .append_event(&id, "preview", &json!({}))
        .await
        .unwrap();
    let created = crawl4rs_control::unix_ms() / 1000;
    let audit = admin
        .append_event(&id, "request_authorizing", &json!({"created": created}))
        .await
        .unwrap();
    let expiry = (created + 90 * 86400) / 60;
    let marker = format!("c4/audit/event-expiry/{expiry:012}/{id}/{:020}", audit.seq);
    let neighboring_id = format!("purge-neighbor-{}", uuid::Uuid::new_v4());
    admin
        .insert(&CrawlHeader {
            id: neighboring_id.clone(),
            tenant: "purge-neighbor".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd.clone()])
        .await
        .unwrap();
    let tenant_hash = xxhash_rust::xxh3::xxh3_64(tenant.as_bytes());
    let wrong_tenant_index = format!("c4/t/{tenant_hash:016x}/{neighboring_id}");
    let idempotency_hash = xxhash_rust::xxh3::xxh3_64(format!("{tenant}\npurge-key").as_bytes());
    let replacement_index = format!("c4/i/{idempotency_hash:016x}");
    let mut check = client.begin_optimistic().await.unwrap();
    assert!(check.get(marker.clone()).await.unwrap().is_some());
    assert_eq!(
        check
            .get(replacement_index.clone())
            .await
            .unwrap()
            .as_deref(),
        Some(id.as_bytes())
    );
    check
        .put(wrong_tenant_index, neighboring_id.as_bytes().to_vec())
        .await
        .unwrap();
    check
        .put(
            replacement_index.clone(),
            neighboring_id.as_bytes().to_vec(),
        )
        .await
        .unwrap();
    check.commit().await.unwrap();
    assert_eq!(
        admin.tenant_crawl_ids(tenant).await.unwrap(),
        vec![id.clone()]
    );
    let host = format!("{}.example", uuid::Uuid::new_v4());
    let shard = partition_of(&host);
    worker
        .enqueue(FrontierItem {
            logical_page_id: String::new(),
            page_execution: None,
            id: uuid::Uuid::new_v4().to_string(),
            crawl_id: id.clone(),
            tenant: tenant.into(),
            url: format!("https://{host}/"),
            host,
            shard,
            attempt: 0,
            depth: 0,
            lane: "http".into(),
            redelivered: 0,
            lease_token: String::new(),
        })
        .await
        .unwrap();
    let delivery = worker.pull(&[shard], "http", 1).await.unwrap().remove(0);
    admin.set_status(&id, "purging").await.unwrap();
    worker.set_status(&id, "running").await.unwrap();
    assert_eq!(worker.get(&id).await.unwrap().unwrap().status, "purging");
    assert!(worker.list_pages(&id, 0, 100).await.unwrap().is_empty());
    assert!(worker.events_after(&id, 0).await.unwrap().is_empty());

    let inventory = admin.list_pages_for_purge(&id, last - 1, 1).await.unwrap();
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].seq, last);
    assert!(
        with_item_lease(
            delivery.clone(),
            worker.append_page_once(&id, &delivery.id, &json!({"late": true})),
        )
        .await
        .is_err()
    );
    assert!(
        with_item_lease(delivery, worker.append_event(&id, "preview", &json!({})))
            .await
            .is_err()
    );
    admin.delete_crawl(&id).await.unwrap();
    assert!(worker.get(&id).await.unwrap().is_none());
    assert!(
        admin
            .list_pages_for_purge(&id, 0, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(worker.get(&neighboring_id).await.unwrap().is_some());
    let mut check = client.begin_optimistic().await.unwrap();
    assert!(check.get(marker).await.unwrap().is_none());
    assert_eq!(
        check.get(replacement_index).await.unwrap().as_deref(),
        Some(neighboring_id.as_bytes())
    );
    check.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires explicitly configured isolated TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn credit_v3_completion_is_once_and_manual_payout_retains_fractional_atoms() {
    use crawl4rs_control::{PublisherCommand, with_item_lease};
    use crawl4rs_core::{credit_billing::*, publisher_billing::*};
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV required");
    let store = TikvStore::connect(&pd).await.unwrap();
    let crawl = format!("ap-southeast-1~{}", uuid::Uuid::new_v4());
    let origin = format!("https://{}.example", uuid::Uuid::new_v4());
    let host = origin.trim_start_matches("https://").to_string();
    let budget = BillingBudget {
        reservation: uuid::Uuid::new_v4().to_string(),
        entrypoint: "crawl".into(),
        monthly: 1,
        purchased: 0,
        bonus: 0,
        prices: vec![],
        credit_contract: Some(CreditContract {
            version: 3,
            mode: BillingMode::Paid,
            operation: Operation::Crawl,
            scrape_share_bps: 7000,
            crawl_share_bps: 7000,
            agreements: vec![],
            lots: vec![CreditLot {
                id: uuid::Uuid::new_v4().to_string(),
                funding: Funding::Monthly,
                quantity: 1,
                value: CreditValue {
                    asset: "USDC".into(),
                    decimals: 6,
                    received_atoms: 59_400_000,
                    purchased_credits: 100_000,
                },
            }],
        }),
    };
    store
        .insert(&CrawlHeader {
            id: crawl.clone(),
            tenant: "v3-fixture".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: serde_json::json!({"config":{"billing":budget}}).to_string(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let item = FrontierItem {
        logical_page_id: String::new(),
        page_execution: None,
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: crawl.clone(),
        tenant: "v3-fixture".into(),
        url: format!("{origin}/page"),
        host: host.clone(),
        shard: partition_of(&host),
        attempt: 0,
        depth: 0,
        lane: "http".into(),
        redelivered: 0,
        lease_token: String::new(),
    };
    store.enqueue(item.clone()).await.unwrap();
    let delivery = store
        .pull(&[item.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    let page = with_item_lease(delivery.clone(), store.page_billing(&delivery.id))
        .await
        .unwrap()
        .unwrap();
    let body = serde_json::json!({"billing":page,"card":{"success":true,"status_code":200,"final_url":format!("{origin}/page")},"markdown":"effective content"});
    assert!(
        with_item_lease(
            delivery.clone(),
            store.append_page_once(&crawl, &delivery.id, &body)
        )
        .await
        .is_err()
    );
    let record = crawl4rs_core::request_signing::RequestAuthorization {
        request_id: "ab".repeat(32),
        origin: origin.clone(),
        method: "GET".into(),
        created: crawl4rs_control::unix_ms() / 1000,
        expires: crawl4rs_control::unix_ms() / 1000 + 60,
        key_id: "fixture".into(),
        signer: "https://crawler.example/".into(),
        signature_input: "fixture".into(),
        signature: "fixture".into(),
        signature_base_sha256: "fixture".into(),
        content_digest: "fixture".into(),
        content_type: None,
        billing: Some(
            budget
                .authorize(&page, &format!("{origin}/page"), false)
                .unwrap(),
        ),
    };
    let mut evidence = serde_json::to_value(record).unwrap();
    evidence["archive_key"] = serde_json::json!("test-only-evidence");
    with_item_lease(
        delivery.clone(),
        store.append_event(&crawl, "request_authorized", &evidence),
    )
    .await
    .unwrap();
    assert!(
        with_item_lease(
            delivery.clone(),
            store.append_page_once(&crawl, &delivery.id, &body)
        )
        .await
        .unwrap()
        .created
    );
    assert!(
        !with_item_lease(
            delivery.clone(),
            store.append_page_once(&crawl, &delivery.id, &body)
        )
        .await
        .unwrap()
        .created
    );
    let ledger = store
        .publisher_ledger(PublisherCommand::List {
            origin: origin.clone(),
            after: String::new(),
            limit: 100,
        })
        .await
        .unwrap();
    let rows = ledger["entries"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["numerator"], "415800000000");
    assert_eq!(rows[0]["denominator"], "1000000000");
    let owner = uuid::Uuid::new_v4().to_string();
    store
        .publisher_ledger(PublisherCommand::Claim {
            origin: origin.clone(),
            owner: owner.clone(),
        })
        .await
        .unwrap();
    assert!(
        store
            .publisher_ledger(PublisherCommand::Claim {
                origin: origin.clone(),
                owner: uuid::Uuid::new_v4().to_string()
            })
            .await
            .is_err()
    );
    let batch = uuid::Uuid::new_v4().to_string();
    let command = PublisherCommand::Prepare {
        origin: origin.clone(),
        owner: owner.clone(),
        id: batch.clone(),
        asset: "USDC".into(),
        entries: vec![rows[0]["cursor"].as_str().unwrap().into()],
    };
    let first = store.publisher_ledger(command.clone()).await.unwrap();
    assert_eq!(first["amount_atoms"], "415");
    assert_eq!(store.publisher_ledger(command).await.unwrap(), first);
    let confirm = PublisherCommand::Confirm {
        id: batch.clone(),
        transaction: format!("fixture{}", uuid::Uuid::new_v4().simple()),
        actor: owner,
    };
    let paid = store.publisher_ledger(confirm.clone()).await.unwrap();
    assert_eq!(paid["state"], "confirmed");
    assert_eq!(store.publisher_ledger(confirm).await.unwrap(), paid);
    assert!(
        store
            .publisher_ledger(PublisherCommand::Prepare {
                origin,
                owner: uuid::Uuid::new_v4().to_string(),
                id: uuid::Uuid::new_v4().to_string(),
                asset: "USDC".into(),
                entries: vec![rows[0]["cursor"].as_str().unwrap().into()]
            })
            .await
            .is_err()
    );
    store.ack_item(&delivery).await.unwrap();
    store.delete_crawl(&crawl).await.unwrap();
}

#[tokio::test]
async fn claim_splits_and_one_host_budget_is_shared() {
    let Ok(pd) = std::env::var("CRAWL4RS_TIKV_PD") else {
        eprintln!("skip tikv live test: CRAWL4RS_TIKV_PD is unset");
        return;
    };
    // One token, then a refill only after a second. The store reads this at connect.
    if !run_with_rate("claim_splits_and_one_host_budget_is_shared", "1") {
        return;
    }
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
    assert_eq!(
        held_a.len(),
        (partitions() as usize) / 2,
        "owner keeps half"
    );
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
                logical_page_id: String::new(),
                page_execution: None,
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
                lease_token: String::new(),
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

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn crashed_worker_lease_is_recovered_past_live_leases() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"), "test requires loopback PD");
    let live_worker = TikvStore::connect(&pd).await.unwrap();
    let crashed_worker = TikvStore::connect(&pd).await.unwrap();
    let crawl_id = format!("recovery-{}", uuid::Uuid::new_v4());
    let shard = partition_of(&format!("{crawl_id}.example"));
    let shards = [shard];
    let items: Vec<_> = (0..100_000)
        .map(|n| format!("{crawl_id}-{n}.example"))
        .filter(|host| partition_of(host) == shard)
        .take(42)
        .enumerate()
        .map(|(i, host)| FrontierItem {
            id: format!("{crawl_id}-{i:03}"),
            crawl_id: crawl_id.clone(),
            tenant: "lease-recovery-fixture".into(),
            url: format!("https://{host}/"),
            host,
            shard,
            attempt: 0,
            depth: 0,
            lane: "browser".into(),
            logical_page_id: String::new(),
            page_execution: None,
            redelivered: 0,
            lease_token: String::new(),
        })
        .collect();
    assert_eq!(items.len(), 42);
    live_worker
        .enqueue_many(items[..40].to_vec())
        .await
        .unwrap();
    let live = live_worker
        .pull_enqueued(None, &shards, "browser", 40)
        .await
        .unwrap()
        .items;
    assert_eq!(live.len(), 40);
    crashed_worker
        .enqueue_many(items[40..].to_vec())
        .await
        .unwrap();
    let crashed = crashed_worker.pull(&shards, "browser", 2).await.unwrap();
    assert_eq!(crashed.len(), 2);
    // Abrupt worker exit leaves the lease behind with no ACK or renewal.
    drop(crashed_worker);

    // Age the abandoned leases and their rate buckets as if the TTL elapsed.
    let client = tikv_client::TransactionClient::new(vec![pd.clone()])
        .await
        .unwrap();
    let mut txn = client.begin_optimistic().await.unwrap();
    for item in &crashed {
        for (key, timestamp) in [
            (format!("c4/w/{shard:010}/{}", item.id), "at_ms"),
            (format!("c4/rate/{}", item.host), "updated_ms"),
        ] {
            let bytes = txn.get(key.clone()).await.unwrap().unwrap();
            let mut row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            row[timestamp] = 0.into();
            txn.put(key, serde_json::to_vec(&row).unwrap())
                .await
                .unwrap();
        }
    }
    txn.commit().await.unwrap();

    let replacement = TikvStore::connect(&pd).await.unwrap();
    assert!(
        replacement
            .pull_enqueued(None, &shards, "browser", 1)
            .await
            .unwrap()
            .items
            .is_empty(),
        "enqueue notifications do not process expired leases"
    );
    assert!(
        replacement
            .pull(&shards, "browser", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let mut recovered_ids = HashSet::new();
    for _ in &crashed {
        let recovered = replacement.pull(&shards, "browser", 1).await.unwrap();
        assert_eq!(recovered.len(), 1);
        let item = &recovered[0];
        let previous = crashed
            .iter()
            .find(|previous| previous.id == item.id)
            .unwrap();
        assert!(recovered_ids.insert(item.id.clone()));
        assert_eq!(item.redelivered, 1);
        assert_ne!(item.lease_token, previous.lease_token);
        assert!(replacement.renew(previous).await.is_err());
        assert!(replacement.ack_item(previous).await.is_err());
        replacement.ack_item(item).await.unwrap();
    }
    for item in live {
        live_worker.ack_item(&item).await.unwrap();
    }
}

/// Run only against an isolated disposable cluster, never a production PD.
#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn stale_delivery_cannot_publish_renew_or_ack() {
    use crawl4rs_control::with_item_lease;
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"), "test requires loopback PD");
    if !run_with_rate("stale_delivery_cannot_publish_renew_or_ack", "1000") {
        return;
    }
    let store = TikvStore::connect(&pd).await.unwrap();
    let id = format!("fence-{}", uuid::Uuid::new_v4());
    store
        .insert(&CrawlHeader {
            id: id.clone(),
            tenant: "fence".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let item = FrontierItem {
        logical_page_id: String::new(),
        page_execution: None,
        id: format!("{id}-item"),
        crawl_id: id.clone(),
        tenant: "fence".into(),
        url: "https://example.com/".into(),
        host: "example.com".into(),
        shard: partition_of("example.com"),
        attempt: 0,
        depth: 0,
        lane: "http".into(),
        redelivered: 0,
        lease_token: String::new(),
    };
    store.enqueue(item.clone()).await.unwrap();
    let first = store
        .pull(&[item.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    assert!(!first.lease_token.is_empty());
    let mut retry = first.clone();
    retry.attempt += 1;
    store.enqueue(retry).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let second = store
        .pull(&[item.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    assert_ne!(first.lease_token, second.lease_token);
    let created = crawl4rs_control::unix_ms() / 1000;
    let request_id = "a".repeat(64);
    assert!(
        with_item_lease(
            first.clone(),
            store.reserve_request_signature(&request_id, created, 32)
        )
        .await
        .is_err()
    );
    let (one, two) = tokio::join!(
        with_item_lease(
            second.clone(),
            store.reserve_request_signature(&request_id, created, 32)
        ),
        with_item_lease(
            second.clone(),
            store.reserve_request_signature(&request_id, created, 32)
        ),
    );
    assert_eq!(
        usize::from(one.is_ok()) + usize::from(two.is_ok()),
        1,
        "concurrent brokers consume an identity once"
    );
    assert!(
        with_item_lease(
            second.clone(),
            store.reserve_request_signature(&request_id, created + 1, 32)
        )
        .await
        .is_err(),
        "changing the claimed time cannot reuse a live request identity"
    );
    // Restarting/reconnecting a broker cannot clear durable replay admission.
    let reconnected = TikvStore::connect(&pd).await.unwrap();
    assert!(
        with_item_lease(
            second.clone(),
            reconnected.reserve_request_signature(&request_id, created, 32)
        )
        .await
        .is_err()
    );
    assert!(
        store
            .reserve_request_signature(&"b".repeat(64), created, 32)
            .await
            .is_err(),
        "unscoped signing is forbidden"
    );
    assert!(
        with_item_lease(
            second.clone(),
            store.reserve_request_signature(&"b".repeat(64), created.saturating_sub(31), 32)
        )
        .await
        .is_err()
    );
    assert!(store.renew(&first).await.is_err());
    assert!(store.ack_item(&first).await.is_err());
    let body = serde_json::json!({"text": "current result"});
    let signature = format!("{}{}==", uuid::Uuid::new_v4().simple(), "A".repeat(54));
    let digest = {
        use sha2::{Digest, Sha256};
        Sha256::digest(signature.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let authorization = serde_json::json!({
        "request_id":"fresh-request",
        "signature_base_sha256":"commitment",
        "origin":"https://example.com",
        "created":crawl4rs_control::unix_ms()/1000,
        "signature":format!("crawl=:{signature}:"),
    });
    assert!(
        with_item_lease(
            first.clone(),
            store.append_event(&id, "request_authorized", &authorization)
        )
        .await
        .is_err()
    );
    assert!(
        store
            .public_signing_record(&digest)
            .await
            .unwrap()
            .is_none()
    );
    with_item_lease(
        second.clone(),
        store.append_event(&id, "request_authorized", &authorization),
    )
    .await
    .unwrap();
    let receipt = store.public_signing_record(&digest).await.unwrap().unwrap();
    assert_eq!(receipt.origin, "https://example.com");
    assert_eq!(
        serde_json::to_value(&receipt).unwrap()["created"],
        authorization["created"]
    );
    let events = store.events_after(&id, 0).await.unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "request_authorized")
            .count(),
        1
    );
    let origins = store.public_crawl_origins("", 100).await.unwrap();
    assert!(
        origins["origins"]
            .as_array()
            .unwrap()
            .iter()
            .any(|origin| origin == "https://example.com")
    );
    assert!(
        store
            .public_crawl_origins("invalid-cursor", 100)
            .await
            .is_err()
    );
    let records = store.public_crawl_records("", "", 100).await.unwrap();
    assert!(
        !records.to_string().contains("fresh-request"),
        "signature lookup does not enumerate request records"
    );

    assert!(
        with_item_lease(first.clone(), store.append_page_once(&id, &item.id, &body))
            .await
            .is_err()
    );
    assert!(
        with_item_lease(first, store.finish_item(&id, &item.id))
            .await
            .is_err()
    );
    let written = with_item_lease(second.clone(), store.append_page_once(&id, &item.id, &body))
        .await
        .unwrap();
    assert!(written.created);
    assert!(
        !with_item_lease(second.clone(), store.append_page_once(&id, &item.id, &body))
            .await
            .unwrap()
            .created
    );
    store.ack_item(&second).await.unwrap();
    assert!(store.renew(&second).await.is_err());
    store.delete_crawl(&id).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn regional_contract_rejects_mismatched_region_and_protocol() {
    use crawl4rs_control::ClusterContract;
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let tokyo = ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd.clone()])
        .await
        .unwrap();
    for key in ["c4/live/http/old-worker", "c4/w/legacy", "c4/f/legacy"] {
        let mut txn = client.begin_optimistic().await.unwrap();
        txn.put(key.to_string(), vec![0_u8]).await.unwrap();
        txn.commit().await.unwrap();
        let error = TikvStore::connect_regional(&pd, tokyo.clone())
            .await
            .err()
            .expect("legacy state must block contract registration");
        assert!(
            error
                .to_string()
                .contains("drain legacy workers and frontier")
        );
        TikvStore::connect(&pd).await.unwrap();
        let mut txn = client.begin_optimistic().await.unwrap();
        txn.delete(key.to_string()).await.unwrap();
        txn.commit().await.unwrap();
    }
    let store = TikvStore::connect_regional(&pd, tokyo.clone())
        .await
        .unwrap();
    store.validate_cluster().await.unwrap();
    TikvStore::connect_regional(&pd, tokyo).await.unwrap();
    let error = TikvStore::connect(&pd)
        .await
        .err()
        .expect("the legacy task definition must fail after registration");
    assert!(
        error
            .to_string()
            .contains("requires an explicit cluster contract")
    );
    let singapore = ClusterContract::new("ap-southeast-1".into(), 256).unwrap();
    assert!(TikvStore::connect_regional(&pd, singapore).await.is_err());
    // Simulate incompatible metadata appearing after startup. Readiness must
    // reject it, rather than relying solely on the initial registration.
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.put(
        "c4/config/cluster".to_string(),
        serde_json::to_vec(&serde_json::json!({
            "region": "ap-northeast-1", "partitions": 256, "protocol": 999
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert!(store.validate_cluster().await.is_err());
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.delete("c4/config/cluster".to_string()).await.unwrap();
    txn.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn audit_anchor_claims_fence_publication_and_recover_after_expiry() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let minute = crawl4rs_control::unix_ms() / 60_000 - 10;
    let claim = store.claim_audit_anchor(minute).await.unwrap().unwrap();
    assert!(store.claim_audit_anchor(minute).await.unwrap().is_none());
    let id = "a".repeat(64);
    let key = format!("request-audit-v1/links/{id}.json");
    let next = crawl4rs_control::AuditCursor {
        minute: claim.cursor.minute + 1,
        after: String::new(),
    };
    let mut wrong = claim.clone();
    wrong.token = "forged".into();
    assert!(
        store
            .finish_audit_anchor(&wrong, &next, &[(id.clone(), key.clone())])
            .await
            .is_err()
    );
    assert!(
        store
            .audit_proof_link(&id, claim.cursor.minute)
            .await
            .unwrap()
            .is_none()
    );
    // Simulate a crashed publisher's expired regional lease without a wall-clock sleep.
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let mut txn = client.begin_optimistic().await.unwrap();
    let state_key = "c4/audit/anchor-state-v1".to_string();
    let bytes = txn
        .get_for_update(state_key.clone())
        .await
        .unwrap()
        .unwrap();
    let mut state: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    state["claim"]["until_ms"] = serde_json::json!(0);
    state["next_allowed_ms"] = serde_json::json!(0);
    txn.put(state_key, serde_json::to_vec(&state).unwrap())
        .await
        .unwrap();
    txn.commit().await.unwrap();
    let current = store.claim_audit_anchor(minute).await.unwrap().unwrap();
    assert_ne!(claim.token, current.token);
    assert!(
        store
            .finish_audit_anchor(&claim, &next, &[(id.clone(), key.clone())])
            .await
            .is_err()
    );
    store
        .finish_audit_anchor(&current, &next, &[(id.clone(), key.clone())])
        .await
        .unwrap();
    assert_eq!(
        store
            .audit_proof_link(&id, current.cursor.minute)
            .await
            .unwrap(),
        Some(key)
    );
    assert!(
        store
            .finish_audit_anchor(&current, &next, &[])
            .await
            .is_err()
    );
}

/// Billing allocation and completion must share the same fencing guarantees as pages.
#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn publisher_billing_survives_handoff_and_fences_completion() {
    if !run_with_rate(
        "publisher_billing_survives_handoff_and_fences_completion",
        "1000",
    ) {
        return;
    }
    use crawl4rs_control::with_item_lease;
    use crawl4rs_core::publisher_billing::*;
    use crawl4rs_core::request_signing::RequestAuthorization;
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let crawl = format!("ap-southeast-1~{}", uuid::Uuid::new_v4());
    let budget = BillingBudget {
        credit_contract: None,
        reservation: uuid::Uuid::new_v4().to_string(),
        entrypoint: "crawl".into(),
        monthly: 1,
        purchased: 0,
        bonus: 1,
        prices: vec![PublisherPrice {
            origin: "https://billing-fixture.example".into(),
            agreement: "fixture".into(),
            version: "v1".into(),
            currency: "USD".into(),
            amount: 5,
        }],
    };
    store
        .insert(&CrawlHeader {
            id: crawl.clone(),
            tenant: "billing-fixture".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: serde_json::json!({"config":{"billing":budget}}).to_string(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let item = FrontierItem {
        logical_page_id: String::new(),
        page_execution: None,
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: crawl.clone(),
        tenant: "billing-fixture".into(),
        url: "https://billing-fixture.example/".into(),
        host: "billing-fixture.example".into(),
        shard: partition_of("billing-fixture.example"),
        attempt: 0,
        depth: 0,
        lane: "http".into(),
        redelivered: 0,
        lease_token: String::new(),
    };
    store.enqueue(item.clone()).await.unwrap();
    let first = store
        .pull(&[item.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    let page = with_item_lease(first.clone(), store.page_billing(&first.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.funding, Funding::Monthly);
    assert_eq!(
        Some(page.clone()),
        with_item_lease(first.clone(), store.page_billing(&first.id))
            .await
            .unwrap()
    );
    let mut changed = budget.clone();
    changed.prices[0].amount = 99;
    assert!(
        store
            .set_payload(
                &crawl,
                &serde_json::json!({"config":{"billing":changed}}).to_string()
            )
            .await
            .is_err()
    );
    let mut handoff = first.clone();
    handoff.logical_page_id = first.id.clone();
    handoff.id = uuid::Uuid::new_v4().to_string();
    handoff.lane = "browser".into();
    let mut stale_source = first.clone();
    stale_source.lease_token = uuid::Uuid::new_v4().to_string();
    assert!(store.handoff(&stale_source, handoff.clone()).await.is_err());
    assert!(
        store
            .pull(&[item.shard], "browser", 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.handoff(&first, handoff.clone()).await.unwrap());
    assert!(store.item_finished(&crawl, &first.id).await.unwrap());
    assert!(store.handoff(&first, handoff.clone()).await.unwrap());
    let committed_browser_id = handoff.id.clone();
    handoff.id = uuid::Uuid::new_v4().to_string();
    assert!(store.handoff(&first, handoff).await.unwrap());
    let browser = store
        .pull(&[item.shard], "browser", 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(browser.id, committed_browser_id);
    assert!(
        store
            .pull(&[item.shard], "browser", 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        Some(page.clone()),
        with_item_lease(browser.clone(), store.page_billing(&first.id))
            .await
            .unwrap()
    );
    let mut record = RequestAuthorization {
        request_id: "a".repeat(64),
        origin: "https://billing-fixture.example".into(),
        method: "GET".into(),
        created: crawl4rs_control::unix_ms() / 1000,
        expires: crawl4rs_control::unix_ms() / 1000 + 60,
        key_id: "fixture".into(),
        signer: "https://crawler.example/".into(),
        signature_input: "fixture".into(),
        signature: "fixture".into(),
        signature_base_sha256: "fixture".into(),
        content_digest: "fixture".into(),
        content_type: None,
        billing: Some(budget.authorize(&page, &item.url, false).unwrap()),
    };
    with_item_lease(browser.clone(), store.validate_billing(&record))
        .await
        .unwrap();
    record
        .billing
        .as_mut()
        .unwrap()
        .price
        .as_mut()
        .unwrap()
        .amount = 99;
    assert!(
        with_item_lease(browser.clone(), store.validate_billing(&record))
            .await
            .is_err()
    );
    record.billing = Some(budget.authorize(&page, &item.url, false).unwrap());
    let body = serde_json::json!({"billing":page,"card":{"status_code":200,"final_url":item.url}});
    // Even a successful-looking page is insufficient without a committed main authorization.
    assert!(
        with_item_lease(
            browser.clone(),
            store.append_page_once(&crawl, &browser.id, &body)
        )
        .await
        .is_err()
    );
    with_item_lease(
        browser.clone(),
        store.append_event(
            &crawl,
            "request_authorized",
            &serde_json::to_value(&record).unwrap(),
        ),
    )
    .await
    .unwrap();
    let by_id = store
        .public_crawl_records(&record.request_id, "", 100)
        .await
        .unwrap();
    assert!(by_id["records"].as_array().unwrap().is_empty());
    assert!(
        with_item_lease(
            browser.clone(),
            store.append_page_once(&crawl, &browser.id, &body)
        )
        .await
        .unwrap()
        .created
    );
    assert!(
        !with_item_lease(
            browser.clone(),
            store.append_page_once(&crawl, &browser.id, &body)
        )
        .await
        .unwrap()
        .created
    );
    assert_eq!(
        store
            .events_after(&crawl, 0)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.kind == "page_billing_completed")
            .count(),
        1
    );
    let retired = with_item_lease(
        first.clone(),
        store.append_page_once(&crawl, &first.id, &body),
    )
    .await
    .unwrap_err();
    assert!(
        retired
            .to_string()
            .contains("execution item already retired")
    );
    let mut stale = browser.clone();
    stale.lease_token = uuid::Uuid::new_v4().to_string();
    assert!(
        with_item_lease(stale, store.append_page_once(&crawl, &browser.id, &body))
            .await
            .is_err()
    );
    let mut free = first.clone();
    free.id = uuid::Uuid::new_v4().to_string();
    free.logical_page_id.clear();
    free.host = "free-fixture.example".into();
    free.shard = partition_of(&free.host);
    store.enqueue(free.clone()).await.unwrap();
    let free = store
        .pull(&[free.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    let bonus = with_item_lease(free.clone(), store.page_billing(&free.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bonus.funding, Funding::Bonus);
    assert!(
        budget
            .authorize(&bonus, "https://no-agreement.example", false)
            .unwrap()
            .price
            .is_none()
    );
    let reconnected = TikvStore::connect(&pd).await.unwrap();
    assert_eq!(
        Some(page),
        with_item_lease(browser.clone(), reconnected.page_billing(&first.id))
            .await
            .unwrap()
    );
    store.delete_crawl(&crawl).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn regional_wire_budget_shares_burst_cooldown_and_fences_stale_workers() {
    use crawl4rs_control::with_item_lease;
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").unwrap();
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let other = TikvStore::connect(&pd).await.unwrap();
    store.validate_origin_budget(1000).await.unwrap();
    assert!(other.validate_origin_budget(500).await.is_err());
    let id = format!("budget-{}", uuid::Uuid::new_v4());
    store
        .insert(&CrawlHeader {
            id: id.clone(),
            tenant: "budget-fixture".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "{}".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
    let host = format!("{}.test", uuid::Uuid::new_v4());
    let origin = format!("https://{host}");
    let queued = FrontierItem {
        logical_page_id: String::new(),
        page_execution: None,
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: id.clone(),
        tenant: "budget-fixture".into(),
        url: origin.clone(),
        host: host.clone(),
        shard: partition_of(&host),
        attempt: 0,
        depth: 0,
        lane: "http".into(),
        redelivered: 0,
        lease_token: String::new(),
    };
    store.enqueue(queued.clone()).await.unwrap();
    let leased = store
        .pull(&[queued.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    store.verify_relay_lease(&leased, 40).await.unwrap();
    assert!(store.verify_relay_lease(&leased, u64::MAX).await.is_err());
    assert_eq!(
        with_item_lease(
            leased.clone(),
            store.reserve_origin_budget(&origin, 1000, 0)
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        with_item_lease(
            leased.clone(),
            other.reserve_origin_budget(&origin, 1000, 0)
        )
        .await
        .unwrap(),
        0
    );
    assert!(
        with_item_lease(
            leased.clone(),
            store.reserve_origin_budget(&origin, 1000, 0)
        )
        .await
        .unwrap()
            > 0
    );
    with_item_lease(leased.clone(), other.defer_origin_budget(&origin, 5000))
        .await
        .unwrap();
    assert!(
        with_item_lease(
            leased.clone(),
            store.reserve_origin_budget(&origin, 1000, 0)
        )
        .await
        .unwrap()
            > 4000
    );
    let mut stale = leased.clone();
    stale.lease_token = uuid::Uuid::new_v4().to_string();
    assert!(other.verify_relay_lease(&stale, 40).await.is_err());
    assert!(
        with_item_lease(stale.clone(), other.reserve_origin_budget(&origin, 1000, 0))
            .await
            .is_err()
    );
    assert!(
        with_item_lease(stale, other.defer_origin_budget(&origin, 60_000))
            .await
            .is_err()
    );
    store.ack_item(&leased).await.unwrap();
    assert!(store.verify_relay_lease(&leased, 40).await.is_err());
    store.delete_crawl(&id).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn atomic_admission_and_publication_survive_replica_replacement() {
    use crawl4rs_control::{ClusterContract, ControlError, PageUsage, with_item_lease};
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let contract = ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
    let first = TikvStore::connect_regional(&pd, contract.clone())
        .await
        .unwrap();
    let second = TikvStore::connect_regional(&pd, contract).await.unwrap();
    let id = format!("ap-northeast-1~{}", uuid::Uuid::new_v4());
    let other_id = format!("ap-northeast-1~{}", uuid::Uuid::new_v4());
    let tenant = format!("atomic-{}", uuid::Uuid::new_v4());
    let host = format!("{}.example", uuid::Uuid::new_v4());
    let header = CrawlHeader {
        id: id.clone(),
        tenant: tenant.clone(),
        idempotency_key: Some("duplicate".into()),
        status: "running".into(),
        payload_json: serde_json::json!({
            "approved_policy_fingerprint": "a".repeat(64),
            "operation": {"PolicyBound": {"operation": null}}
        })
        .to_string(),
        webhook_url: None,
        created_at: 0,
        webhook_result: None,
    };
    let item = FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: id.clone(),
        tenant: tenant.clone(),
        host: host.clone(),
        shard: partition_of(&host),
        url: format!("https://{host}/"),
        lane: "http".into(),
        logical_page_id: String::new(),
        page_execution: None,
        lease_token: String::new(),
        attempt: 0,
        depth: 0,
        redelivered: 0,
    };
    let other_header = CrawlHeader {
        id: other_id.clone(),
        ..header.clone()
    };
    let other_item = FrontierItem {
        crawl_id: other_id.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        ..item.clone()
    };
    let (left, right) = tokio::join!(
        first.admit_queued(&header, 2, std::slice::from_ref(&item)),
        second.admit_queued(&other_header, 2, std::slice::from_ref(&other_item)),
    );
    let (winner, loser) = match (left.unwrap(), right.unwrap()) {
        (None, Some(existing)) if existing == id => (&id, &other_id),
        (Some(existing), None) if existing == other_id => (&other_id, &id),
        outcome => panic!("unexpected admission outcome {outcome:?}"),
    };
    drop(first);
    let replay = CrawlHeader {
        payload_json: serde_json::json!({
            "approved_policy_fingerprint": "b".repeat(64),
            "operation": {"PolicyBound": {"operation": null}}
        })
        .to_string(),
        ..other_header.clone()
    };
    assert!(
        second
            .admit_queued(&replay, 2, std::slice::from_ref(&other_item))
            .await
            .unwrap_err()
            .to_string()
            .contains("different approved source policy")
    );
    assert!(second.set_payload(winner, "{}").await.is_err());
    let stripped_envelope = serde_json::json!({"approved_policy_fingerprint": "a".repeat(64)});
    assert!(
        second
            .set_payload(winner, &stripped_envelope.to_string())
            .await
            .is_err()
    );
    assert_eq!(
        second.get(winner).await.unwrap().unwrap().payload_json,
        header.payload_json
    );
    assert!(second.get(loser).await.unwrap().is_none());
    use crawl4rs_control::CrawlListingScope;
    let listed = second
        .list_for_tenant_scoped(&tenant, 1, CrawlListingScope::Policy(Some("a".repeat(64))))
        .await
        .unwrap();
    assert_eq!(&listed[0].id, winner);
    for fingerprint in [None, Some("b".repeat(64))] {
        assert!(
            second
                .list_for_tenant_scoped(&tenant, 1, CrawlListingScope::Policy(fingerprint))
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert_eq!(second.progress(winner).await.unwrap().unwrap().remaining, 1);
    let lease = second
        .pull(&[item.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(&lease.crawl_id, winner);
    assert!(second.ack(&lease.id).await.is_err());
    let child_host = format!("child-{host}");
    let child = FrontierItem {
        crawl_id: winner.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        url: format!("https://{child_host}/child"),
        shard: partition_of(&child_host),
        host: child_host,
        depth: 1,
        ..item.clone()
    };
    assert!(
        second
            .enqueue_discovered(winner, std::slice::from_ref(&child))
            .await
            .is_err()
    );
    for expected in [1, 0] {
        assert_eq!(
            with_item_lease(
                lease.clone(),
                second.enqueue_discovered(winner, std::slice::from_ref(&child)),
            )
            .await
            .unwrap(),
            expected
        );
    }
    let usage = PageUsage {
        browser: false,
        llm: false,
        artifact_bytes: 13,
    };
    let body = serde_json::json!({
        "card": {"url": lease.url, "success": true},
        "policy": {"approval_expires_at": 1},
        "extracted": {"count": 73}
    });
    assert!(
        second
            .publish_page(winner, &lease.id, &body, usage)
            .await
            .is_err()
    );
    for expected in [true, false] {
        assert_eq!(
            with_item_lease(
                lease.clone(),
                second.publish_page(winner, &lease.id, &body, usage),
            )
            .await
            .unwrap()
            .created,
            expected
        );
    }
    assert!(
        with_item_lease(lease.clone(), second.finish_item(winner, &lease.id))
            .await
            .unwrap()
            .applied
    );
    second.ack_item(&lease).await.unwrap();
    assert_eq!(second.progress(winner).await.unwrap().unwrap().remaining, 1);
    let events = second.events_after(winner, 0).await.unwrap();
    assert_eq!(
        events
            .iter()
            .map(|event| event.kind.as_str())
            .collect::<Vec<_>>(),
        ["started", "page"]
    );
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let mut txn = client.begin_optimistic().await.unwrap();
    let page_key = format!("c4/p/{winner}/{:020}", 1);
    let stored: serde_json::Value =
        serde_json::from_slice(&txn.get(page_key).await.unwrap().unwrap()).unwrap();
    assert!(stored.get("extracted").is_none());
    assert_eq!(stored["card"]["success"], true);
    let usage_prefix = format!(
        "c4/u/{:016x}/",
        xxhash_rust::xxh3::xxh3_64(tenant.as_bytes())
    );
    let usage_rows = txn
        .scan(usage_prefix.clone()..format!("{usage_prefix}~"), 2)
        .await
        .unwrap()
        .collect::<Vec<_>>();
    assert_eq!(usage_rows.len(), 1);
    let stored_usage: serde_json::Value = serde_json::from_slice(usage_rows[0].value()).unwrap();
    assert_eq!(stored_usage["pages"], 1);
    assert_eq!(stored_usage["artifact_bytes"], 13);
    let usage_key: Vec<u8> = usage_rows[0].key().clone().into();
    let usage_key = std::str::from_utf8(&usage_key).unwrap();
    let day = usage_key
        .strip_prefix(&usage_prefix)
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let usage_day_key = format!("{usage_prefix}{day}");
    let expected_key = if std::env::var("OXCRAWL_TIKV_SHARD_PAGE_USAGE").as_deref() == Ok("1") {
        let shard = xxhash_rust::xxh3::xxh3_64(winner.as_bytes()) % 64;
        format!("{usage_day_key}/s{shard:02x}")
    } else {
        usage_day_key
    };
    assert_eq!(usage_key, expected_key);
    txn.rollback().await.unwrap();
    use crawl4rs_control::UsageLedger;
    second.add(&tenant, 2, 1, 7, 1).await.unwrap();
    assert_eq!(
        second.daily_usage(&tenant, day).await.unwrap(),
        crawl4rs_control::DailyUsage {
            pages: 3,
            browser_pages: 1,
            artifact_bytes: 20,
            llm_calls: 1,
        }
    );
    let pending = second
        .pull(&[child.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(pending.id, child.id);
    second.set_status(winner, "cancelled").await.unwrap();
    let browser = FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        logical_page_id: pending.id.clone(),
        lane: "browser".into(),
        ..pending.clone()
    };
    let before_rejection = second.wake_epoch("browser").await.unwrap();
    assert!(matches!(
        second.handoff(&pending, browser.clone()).await,
        Err(ControlError::CrawlTerminal)
    ));
    assert_eq!(
        second.wake_epoch("browser").await.unwrap(),
        before_rejection
    );
    assert!(!second.item_finished(winner, &pending.id).await.unwrap());
    let mut txn = client.begin_optimistic().await.unwrap();
    assert!(
        txn.get(format!("c4/x/{winner}/{}", browser.id))
            .await
            .unwrap()
            .is_none()
    );
    txn.rollback().await.unwrap();
    assert!(
        with_item_lease(
            pending.clone(),
            second.publish_page(winner, &pending.id, &body, usage),
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("crawl is terminal")
    );
    let stopped = with_item_lease(pending.clone(), second.finish_item(winner, &pending.id))
        .await
        .unwrap();
    assert!(stopped.applied);
    assert!(!stopped.done);
    assert_eq!(stopped.remaining, 0);
    second.ack_item(&pending).await.unwrap();
    assert!(
        second
            .pull(&[child.shard], "http", 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        second.get(winner).await.unwrap().unwrap().status,
        "cancelled"
    );
    assert_eq!(second.list_pages(winner, 0, 2).await.unwrap().len(), 1);

    // A committed browser handoff remains replayable if the crawl is cancelled before the retry.
    let replay_header = CrawlHeader {
        id: loser.clone(),
        idempotency_key: None,
        ..other_header
    };
    let handoff_host = format!("handoff-{host}");
    let seed = FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: replay_header.id.clone(),
        shard: partition_of(&handoff_host),
        url: format!("https://{handoff_host}/"),
        host: handoff_host,
        ..other_item
    };
    second
        .admit_queued(&replay_header, 1, std::slice::from_ref(&seed))
        .await
        .unwrap();
    let source = second
        .pull(&[seed.shard], "http", 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(source.id, seed.id);
    let destination = FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        lane: "browser".into(),
        logical_page_id: source.id.clone(),
        ..source.clone()
    };
    // The source may stop immediately after handoff returns, before any separate notification.
    let browser_epoch = second.wake_epoch("browser").await.unwrap();
    let http_epoch = second.wake_epoch("http").await.unwrap();
    assert!(second.handoff(&source, destination.clone()).await.unwrap());
    let committed_epoch = second.wake_epoch("browser").await.unwrap();
    assert!(committed_epoch > browser_epoch);
    assert_eq!(second.wake_epoch("http").await.unwrap(), http_epoch);
    second
        .set_status(&source.crawl_id, "cancelled")
        .await
        .unwrap();
    assert!(second.handoff(&source, destination.clone()).await.unwrap());
    assert_eq!(second.wake_epoch("browser").await.unwrap(), committed_epoch);
    let mut txn = client.begin_optimistic().await.unwrap();
    assert!(
        txn.get(format!("c4/x/{}/{}", destination.crawl_id, destination.id))
            .await
            .unwrap()
            .is_some()
    );
    txn.rollback().await.unwrap();
    second.delete_crawl(&source.crawl_id).await.unwrap();

    second.delete_crawl(winner).await.unwrap();
    second.delete_tenant(&tenant).await.unwrap();
    assert_eq!(
        second.daily_usage(&tenant, day).await.unwrap(),
        crawl4rs_control::DailyUsage::default()
    );
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.delete("c4/config/cluster".to_string()).await.unwrap();
    txn.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated local TiKV; uses OXCRAWL_TEST_TIKV_PD"]
async fn signing_reservations_share_each_workspaces_budget_only() {
    use crawl4rs_control::{unix_ms, with_item_lease};

    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated PD endpoint");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let mut leases = Vec::new();
    for (index, tenant) in [
        format!("{nonce}-a"),
        format!("{nonce}-a"),
        format!("{nonce}-b"),
    ]
    .into_iter()
    .enumerate()
    {
        let crawl_id = format!("signing-workspace-{nonce}-{index}");
        store
            .insert(&CrawlHeader {
                id: crawl_id.clone(),
                tenant: tenant.clone(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: "{}".into(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let host = format!("workspace-{nonce}-{index}.test");
        let shard = partition_of(&host);
        store
            .enqueue(FrontierItem {
                logical_page_id: String::new(),
                page_execution: None,
                id: crawl_id.clone(),
                crawl_id,
                tenant,
                url: format!("https://{host}/"),
                host,
                shard,
                lane: "http".into(),
                attempt: 0,
                depth: 0,
                redelivered: 0,
                lease_token: String::new(),
            })
            .await
            .unwrap();
        leases.push(store.pull(&[shard], "http", 1).await.unwrap().remove(0));
    }

    let clock = unix_ms();
    tokio::time::sleep(std::time::Duration::from_millis(1000 - clock % 1000 + 30)).await;
    let created = unix_ms() / 1000;
    let ids: Vec<_> = (0..3).map(|index| format!("{nonce}{index:032x}")).collect();
    let (a, b, c) = tokio::join!(
        with_item_lease(
            leases[0].clone(),
            store.reserve_request_signature(&ids[0], created, 1)
        ),
        with_item_lease(
            leases[1].clone(),
            store.reserve_request_signature(&ids[1], created, 1)
        ),
        with_item_lease(
            leases[2].clone(),
            store.reserve_request_signature(&ids[2], created, 1)
        ),
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    c.expect("the other workspace has its own budget");
    store.prune_expired_request_signatures().await.unwrap();
    let error = with_item_lease(
        leases[2].clone(),
        store.reserve_request_signature(&ids[2], created, 1),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("already consumed"), "{error}");
    for lease in leases {
        store.ack_item(&lease).await.unwrap();
        store.delete_crawl(&lease.crawl_id).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn expired_heartbeats_cannot_hide_a_replacement_replica() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let lane = format!("presence-fixture-{}", uuid::Uuid::new_v4());
    let incumbent = "first";
    let replacement = "z-replacement";
    store.heartbeat(incumbent, &lane).await.unwrap();
    let original = store.claim(incumbent, &lane).await.unwrap();
    assert_eq!(original.len(), partitions() as usize);
    store.heartbeat(replacement, &lane).await.unwrap();

    let expired_key = |index: usize| format!("c4/live/{lane}/old-{index:04}");
    let mut txn = client.begin_optimistic().await.unwrap();
    for index in 0..1025 {
        txn.put(expired_key(index), "0".to_owned()).await.unwrap();
    }
    txn.commit().await.unwrap();

    // The existing owner keeps its partitions while the first scan compacts
    // the prefix. A replacement's live key sorts after the expired entries.
    assert_eq!(store.claim(incumbent, &lane).await.unwrap(), original);
    let incumbent = store.claim(incumbent, &lane).await.unwrap();
    let replacement_claims = store.claim(replacement, &lane).await.unwrap();
    let half = (partitions() as usize).div_ceil(2);
    assert_eq!(incumbent.len(), half);
    assert_eq!(replacement_claims.len(), partitions() as usize - half);
    assert!(
        replacement_claims
            .iter()
            .all(|part| !incumbent.contains(part))
    );

    let mut txn = client.begin_optimistic().await.unwrap();
    for index in [0, 1024] {
        assert!(txn.get(expired_key(index)).await.unwrap().is_none());
    }
    txn.commit().await.unwrap();
    store.leave_lane("first", &lane).await.unwrap();
    store.leave_lane(replacement, &lane).await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn graceful_lane_exit_releases_only_the_departing_replica() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    store.heartbeat("departing", "http").await.unwrap();
    store.claim("departing", "http").await.unwrap();
    store.heartbeat("departing", "browser").await.unwrap();
    assert!(
        !store
            .claim("departing", "browser")
            .await
            .unwrap()
            .is_empty()
    );
    store.heartbeat("remaining", "http").await.unwrap();
    store.claim("departing", "http").await.unwrap();
    let remaining = store.claim("remaining", "http").await.unwrap();
    assert!(!remaining.is_empty());
    let epoch = store.wake_epoch("http").await.unwrap();

    store.leave_lane("departing", "http").await.unwrap();

    assert!(store.wake_epoch("http").await.unwrap() > epoch);
    assert!(
        store
            .owns_partition("remaining", "http", remaining[0])
            .await
            .unwrap()
    );
    assert_eq!(
        store.claim("remaining", "http").await.unwrap().len(),
        partitions() as usize
    );
    assert!(
        store
            .claim("replacement", "browser")
            .await
            .unwrap()
            .is_empty()
    );

    // Later tests register a regional contract, which requires no legacy workers.
    store.leave_lane("remaining", "http").await.unwrap();
    store.leave_lane("departing", "browser").await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn claim_refresh_requires_a_current_heartbeat() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let lane = format!("claim-refresh-{}", uuid::Uuid::new_v4());
    let replica = "original";
    assert!(store.claim_live(replica, &lane).await.unwrap().is_empty());

    store.heartbeat(replica, &lane).await.unwrap();
    let owned = store.claim_live(replica, &lane).await.unwrap();
    assert_eq!(owned.len(), partitions() as usize);

    let key = format!("c4/live/{lane}/{replica}");
    let expired = crawl4rs_control::unix_ms().saturating_sub(60_000);
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.put(key, expired.to_string().into_bytes())
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert!(store.claim_live(replica, &lane).await.unwrap().is_empty());

    store.leave_lane(replica, &lane).await.unwrap();
    // A queued refresh that runs after leave cannot recreate assignments.
    assert!(store.claim_live(replica, &lane).await.unwrap().is_empty());
    store.heartbeat("replacement", &lane).await.unwrap();
    assert_eq!(
        store.claim_live("replacement", &lane).await.unwrap().len(),
        partitions() as usize
    );
    store.leave_lane("replacement", &lane).await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn stale_partition_assignment_cannot_issue_delivery_leases() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let host = "000-claim-transfer-fixture.invalid";
    let partition = partition_of(host);
    let crawl_id = format!("claim-transfer-{}", uuid::Uuid::new_v4());
    let item = FrontierItem {
        id: format!("{crawl_id}-item"),
        crawl_id,
        tenant: "claim-transfer-fixture".into(),
        host: host.into(),
        url: format!("https://{host}/"),
        shard: partition,
        lane: "http".into(),
        logical_page_id: String::new(),
        page_execution: None,
        attempt: 0,
        depth: 0,
        redelivered: 0,
        lease_token: String::new(),
    };
    store.heartbeat("original", "http").await.unwrap();
    assert!(
        store
            .claim("original", "http")
            .await
            .unwrap()
            .contains(&partition)
    );
    store.enqueue(item.clone()).await.unwrap();
    store.leave_lane("original", "http").await.unwrap();
    store.heartbeat("replacement", "http").await.unwrap();
    assert!(
        store
            .claim("replacement", "http")
            .await
            .unwrap()
            .contains(&partition)
    );

    let stale = store
        .pull_claimed("original", &[partition], "http", 1)
        .await
        .unwrap();
    assert!(stale.items.is_empty());
    let batch = store
        .pull_claimed("replacement", &[partition], "http", 1)
        .await
        .unwrap();
    let [delivery] = batch.items.as_slice() else {
        panic!("replacement must obtain the queued delivery");
    };
    assert_eq!(delivery.id, item.id);
    assert_eq!(delivery.redelivered, 0);
    assert!(!delivery.lease_token.is_empty());
    store.ack_item(delivery).await.unwrap();
    store.leave_lane("replacement", "http").await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn a_failed_partition_does_not_hide_work_in_the_next_wave() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let crawl_id = format!("partial-pull-{}", uuid::Uuid::new_v4());
    let lane = "http";
    let replica = "fixture-worker";
    let item_for = |host: String| FrontierItem {
        id: uuid::Uuid::new_v4().to_string(),
        crawl_id: crawl_id.clone(),
        tenant: "partial-pull-fixture".into(),
        url: format!("https://{host}/"),
        shard: partition_of(&host),
        host,
        lane: lane.into(),
        logical_page_id: String::new(),
        page_execution: None,
        attempt: 0,
        depth: 0,
        redelivered: 0,
        lease_token: String::new(),
    };
    let blocked = item_for(format!("{crawl_id}.example"));
    let healthy = (0..256)
        .map(|index| item_for(format!("{crawl_id}-{index}.example")))
        .find(|item| item.shard != blocked.shard)
        .unwrap();
    store.heartbeat(replica, lane).await.unwrap();
    let owned = store.claim_live(replica, lane).await.unwrap();
    assert!(owned.contains(&blocked.shard) && owned.contains(&healthy.shard));
    store.enqueue(blocked.clone()).await.unwrap();
    store.enqueue(healthy.clone()).await.unwrap();

    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let claim_key = format!("c4/claim/{lane}/{:010}", blocked.shard);
    let mut txn = client.begin_optimistic().await.unwrap();
    let original_claim = txn.get(claim_key.clone()).await.unwrap().unwrap();
    txn.put(claim_key.clone(), b"invalid claim".to_vec())
        .await
        .unwrap();
    txn.commit().await.unwrap();

    // With one free slot, the blocked and healthy partitions use separate waves.
    let mut batch = store
        .pull_claimed(replica, &[blocked.shard, healthy.shard], lane, 1)
        .await
        .unwrap();
    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].id, healthy.id);
    store.ack_item(&batch.items.remove(0)).await.unwrap();
    assert!(matches!(
        store.pull_claimed(replica, &[blocked.shard], lane, 1).await,
        Err(crawl4rs_control::ControlError::Message(_))
    ));

    let mut txn = client.begin_optimistic().await.unwrap();
    txn.put(claim_key, original_claim).await.unwrap();
    txn.commit().await.unwrap();
    let mut batch = store
        .pull_claimed(replica, &[blocked.shard], lane, 1)
        .await
        .unwrap();
    assert_eq!(batch.items.len(), 1);
    assert_eq!(batch.items[0].id, blocked.id);
    assert_eq!(batch.items[0].redelivered, 0);
    store.ack_item(&batch.items.remove(0)).await.unwrap();
    assert_eq!(
        store.partition_pull_metrics(lane).unwrap(),
        crawl4rs_control::PartitionPullMetrics {
            succeeded: 2,
            failed: 2
        },
    );
    assert_eq!(
        store.partition_pull_metrics("browser"),
        Some(Default::default())
    );
    store.leave_lane(replica, lane).await.unwrap();
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn work_and_handoff_signals_both_advance_a_lane_epoch() {
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let store = TikvStore::connect(&pd).await.unwrap();
    let peer = TikvStore::connect(&pd).await.unwrap();
    let client = tikv_client::TransactionClient::new(vec![pd]).await.unwrap();
    let lane = format!("wake-fixture-{}", uuid::Uuid::new_v4());
    let key = format!("c4/wake/{lane}");
    let future_epoch = crawl4rs_control::unix_ms() + 60_000;
    let mut txn = client.begin_optimistic().await.unwrap();
    txn.put(key.clone(), future_epoch.to_string())
        .await
        .unwrap();
    txn.commit().await.unwrap();

    tokio::try_join!(
        store.leave_lane("departing", &lane),
        peer.signal_work(&lane),
    )
    .unwrap();
    assert_eq!(store.wake_epoch(&lane).await.unwrap(), future_epoch + 2);

    let mut txn = client.begin_optimistic().await.unwrap();
    txn.delete(key).await.unwrap();
    txn.commit().await.unwrap();
}

async fn disrupt_tikv_fixture_if_requested(
    pd: &str,
    contract: &crawl4rs_control::ClusterContract,
    replacement: TikvStore,
    lease_key: &str,
) -> TikvStore {
    let Some(helper) = std::env::var_os("OXCRAWL_TEST_TIKV_DISRUPTION") else {
        return replacement;
    };
    let mode = std::env::var("OXCRAWL_TEST_TIKV_DISRUPTION_MODE").expect("fixture disruption mode");
    assert!(matches!(
        mode.as_str(),
        "restart" | "failover" | "pd-failover"
    ));
    let mut command = std::process::Command::new("timeout");
    command
        .args(["--kill-after=2s", "80s", "python3"])
        .arg(helper)
        .arg(&mode);
    if mode == "failover" {
        let encoded = tikv_client::Key::from(lease_key.to_owned()).to_encoded();
        let key = <&[u8]>::from(&encoded)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        command.arg(key);
    }
    let result = command
        .output()
        .expect("operate on the disposable TiKV fixture");
    assert!(
        result.status.success(),
        "TiKV fixture {mode} failed: {}",
        String::from_utf8_lossy(&result.stderr),
    );
    print!("{}", String::from_utf8_lossy(&result.stdout));

    // A healthy fixture endpoint does not establish that Core can read the
    // regional contract. Keep the client recovery check and its errors separate.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut last_error = None;
    loop {
        match tokio::time::timeout_at(deadline, TikvStore::connect_regional(pd, contract.clone()))
            .await
        {
            Ok(Ok(store)) => return store,
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => panic!(
                "TiKV fixture {mode} completed, but Core could not reopen the regional store. Last completed error: {last_error:?}"
            ),
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
async fn direct_admission_leases_atomically_and_recovers_after_expiry() {
    use crawl4rs_control::{ClusterContract, ControlError, PageUsage, with_item_lease};

    if !run_with_rate(
        "direct_admission_leases_atomically_and_recovers_after_expiry",
        "0.1",
    ) {
        return;
    }
    let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated TiKV fixture");
    assert!(pd.starts_with("127.0.0.1:"));
    let contract = ClusterContract::new("ap-northeast-1".into(), 256).unwrap();
    let store = TikvStore::connect_regional(&pd, contract.clone())
        .await
        .unwrap();
    let replacement = TikvStore::connect_regional(&pd, contract.clone())
        .await
        .unwrap();
    let host = format!("{}.example", uuid::Uuid::new_v4());
    let candidate = || {
        let header = CrawlHeader {
            id: format!("ap-northeast-1~{}", uuid::Uuid::new_v4()),
            tenant: "direct-admission-fixture".into(),
            status: "running".into(),
            payload_json: "{}".into(),
            idempotency_key: None,
            webhook_url: None,
            created_at: 0,
            webhook_result: None,
        };
        let item = FrontierItem {
            id: uuid::Uuid::new_v4().to_string(),
            crawl_id: header.id.clone(),
            tenant: header.tenant.clone(),
            url: format!("https://{host}/"),
            host: host.clone(),
            shard: partition_of(&host),
            lane: "http".into(),
            logical_page_id: String::new(),
            page_execution: None,
            attempt: 0,
            depth: 0,
            redelivered: 0,
            lease_token: String::new(),
        };
        (header, item)
    };
    let (header, item) = candidate();
    let (other_header, other_item) = candidate();
    let (first, second) = tokio::join!(
        store.admit_direct(&header, &item),
        replacement.admit_direct(&other_header, &other_item)
    );
    let (delivery, declined) = match (first.unwrap(), second.unwrap()) {
        (Some(delivery), None) => (delivery, other_header),
        (None, Some(delivery)) => (delivery, header),
        outcomes => panic!("shared host budget admitted unexpected deliveries: {outcomes:?}"),
    };
    assert!(!delivery.lease_token.is_empty());
    let lease_key = format!("c4/w/{:010}/{}", delivery.shard, delivery.id);
    let replacement =
        disrupt_tikv_fixture_if_requested(&pd, &contract, replacement, &lease_key).await;
    assert!(replacement.get(&declined.id).await.unwrap().is_none());
    assert!(replacement.get(&delivery.crawl_id).await.unwrap().is_some());
    assert!(
        store.get(&delivery.crawl_id).await.unwrap().is_some(),
        "existing client rejoined"
    );
    store
        .renew(&delivery)
        .await
        .expect("the original client can still renew the live lease after recovery");
    assert_eq!(
        replacement
            .events_after(&delivery.crawl_id, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    replacement
        .heartbeat("direct-replacement", "http")
        .await
        .unwrap();
    replacement
        .claim_live("direct-replacement", "http")
        .await
        .unwrap();
    let partitions = [delivery.shard];
    assert!(
        replacement
            .pull_claimed("direct-replacement", &partitions, "http", 1)
            .await
            .unwrap()
            .items
            .is_empty()
    );

    let endpoints = pd.split(',').map(str::to_owned).collect();
    let client = tikv_client::TransactionClient::new(endpoints)
        .await
        .unwrap();
    let mut txn = client.begin_optimistic().await.unwrap();
    let mut lease: serde_json::Value =
        serde_json::from_slice(&txn.get(lease_key.clone()).await.unwrap().unwrap()).unwrap();
    lease["at_ms"] = serde_json::json!(0);
    txn.put(lease_key, serde_json::to_vec(&lease).unwrap())
        .await
        .unwrap();
    let rate_key = format!("c4/rate/{host}");
    txn.delete(rate_key).await.unwrap();
    txn.commit().await.unwrap();

    // Expiration fences the original token even before a replacement takes ownership.
    assert!(matches!(
        store.renew(&delivery).await,
        Err(ControlError::LeaseSuperseded)
    ));
    assert!(matches!(
        store.ack_item(&delivery).await,
        Err(ControlError::LeaseSuperseded)
    ));

    let replacement_delivery = replacement
        .pull_claimed("direct-replacement", &partitions, "http", 1)
        .await
        .unwrap()
        .items
        .pop()
        .expect("expired direct lease is recoverable");
    assert_eq!(replacement_delivery.id, delivery.id);
    assert_eq!(replacement_delivery.redelivered, 1);
    assert_ne!(replacement_delivery.lease_token, delivery.lease_token);
    assert!(matches!(
        store.ack_item(&delivery).await,
        Err(ControlError::LeaseSuperseded)
    ));
    let crawl_id = &delivery.crawl_id;
    let item_id = &delivery.id;
    assert!(matches!(
        with_item_lease(
            delivery.clone(),
            store.append_event(crawl_id, "stale", &serde_json::json!({})),
        )
        .await,
        Err(ControlError::LeaseSuperseded)
    ));
    let body =
        serde_json::json!({"card": {"url": delivery.url, "title": "replacement", "success": true}});
    let stale_body =
        serde_json::json!({"card": {"url": delivery.url, "title": "stale", "success": false}});
    let usage = PageUsage {
        browser: false,
        llm: false,
        artifact_bytes: 0,
    };
    let (stale, current) = tokio::join!(
        with_item_lease(
            delivery.clone(),
            store.publish_page(crawl_id, item_id, &stale_body, usage)
        ),
        with_item_lease(
            replacement_delivery.clone(),
            replacement.publish_page(crawl_id, item_id, &body, usage)
        ),
    );
    assert!(matches!(stale, Err(ControlError::LeaseSuperseded)));
    let written = current.unwrap();
    assert!(written.created);
    let replayed = with_item_lease(
        replacement_delivery.clone(),
        replacement.publish_page(crawl_id, item_id, &body, usage),
    )
    .await
    .unwrap();
    assert_eq!(replayed.seq, written.seq);
    assert!(!replayed.created);
    assert!(matches!(
        with_item_lease(delivery.clone(), store.finish_item(crawl_id, item_id)).await,
        Err(ControlError::LeaseSuperseded)
    ));
    let finished = with_item_lease(
        replacement_delivery.clone(),
        replacement.finish_item(crawl_id, item_id),
    )
    .await
    .unwrap();
    assert!(finished.applied && finished.done);
    assert_eq!(finished.remaining, 0);
    replacement.ack_item(&replacement_delivery).await.unwrap();
    assert!(matches!(
        replacement.renew(&replacement_delivery).await,
        Err(ControlError::LeaseMissing)
    ));
    let pages = store.list_pages(crawl_id, 0, 10).await.unwrap();
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].seq, written.seq);
    assert_eq!(pages[0].body, body);
    let events = store.events_after(crawl_id, 0).await.unwrap();
    assert_eq!(
        events
            .iter()
            .map(|event| event.kind.as_str())
            .collect::<Vec<_>>(),
        ["started", "page", "done"]
    );
    assert_eq!(store.get(crawl_id).await.unwrap().unwrap().status, "done");
    replacement
        .leave_lane("direct-replacement", "http")
        .await
        .unwrap();
    store.delete_crawl(&delivery.crawl_id).await.unwrap();

    let (browser_header, mut browser_item) = candidate();
    browser_item.host = format!("{}.example", uuid::Uuid::new_v4());
    browser_item.url = format!("https://{}/", browser_item.host);
    browser_item.shard = partition_of(&browser_item.host);
    browser_item.lane = "browser".into();
    let delivery = store
        .admit_direct(&browser_header, &browser_item)
        .await
        .unwrap()
        .expect("browser lane receives a direct lease");
    assert_eq!(delivery.lane, "browser");
    assert!(!delivery.lease_token.is_empty());
    store.ack_item(&delivery).await.unwrap();
    store.delete_crawl(&browser_header.id).await.unwrap();

    let (offered_header, mut offered_item) = candidate();
    offered_item.host = format!("{}.example", uuid::Uuid::new_v4());
    offered_item.url = format!("https://{}/", offered_item.host);
    offered_item.shard = partition_of(&offered_item.host);
    store
        .admit_queued(&offered_header, 1, std::slice::from_ref(&offered_item))
        .await
        .unwrap();
    assert!(
        store
            .lease_offered_page(&offered_header.id, &offered_item.id, "browser")
            .await
            .unwrap()
            .is_none()
    );
    let offered_partitions = [offered_item.shard];
    let (offered, queued) = tokio::join!(
        store.lease_offered_page(&offered_header.id, &offered_item.id, "http"),
        replacement.pull(&offered_partitions, "http", 1)
    );
    let mut leased = queued.unwrap();
    leased.extend(offered.unwrap());
    assert_eq!(leased.len(), 1);
    assert_eq!(leased[0].id, offered_item.id);
    assert!(
        store
            .lease_offered_page(&offered_header.id, &offered_item.id, "http")
            .await
            .unwrap()
            .is_none()
    );
    store.ack_item(&leased[0]).await.unwrap();
    store.delete_crawl(&offered_header.id).await.unwrap();
}
