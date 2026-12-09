use std::time::Duration;

use crawl4rs_async::{JoinError, sleep, spawn};

#[crawl4rs_async::test]
async fn bridged_tasks_report_panic_and_running_state() {
    // The bridge is process-wide. Keep both cases on the same live runtime.
    crawl4rs_async::orchestrator::bind();
    assert_bridged_panic().await;
    assert_bridged_running_state().await;
}

async fn assert_bridged_panic() {
    let (tx, rx) = crawl4rs_async::sync::oneshot::channel();
    std::thread::spawn(move || {
        // No current compio runtime: spawn must cross the process bridge.
        let handle = spawn(async {
            panic!("bridged boom");
        });
        let _ = tx.send(handle);
    });

    let handle = rx.await.expect("bridge thread installs a join handle");
    for _ in 0..200 {
        if handle.is_finished() {
            break;
        }
        sleep(Duration::from_millis(1)).await;
    }
    assert!(
        handle.is_finished(),
        "bridged join handle should become finished after the remote task ends"
    );
    match handle.await {
        Err(JoinError::Panicked(_)) => {}
        other => panic!("expected bridged panic, got {other:?}"),
    }
}

async fn assert_bridged_running_state() {
    let (tx, rx) = crawl4rs_async::sync::oneshot::channel();
    let (started_tx, started_rx) = crawl4rs_async::sync::oneshot::channel();
    std::thread::spawn(move || {
        let handle = spawn(async {
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        let _ = tx.send(handle);
    });

    let handle = rx.await.expect("bridge thread installs a join handle");
    crawl4rs_async::timeout(Duration::from_secs(2), started_rx)
        .await
        .expect("bridged task must start")
        .expect("bridged task must report it started");
    assert!(!handle.is_finished(), "the bridged task is still pending");
    handle.abort();
}
