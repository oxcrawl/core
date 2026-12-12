use std::time::Duration;

use oxcrawl_async::{JoinError, sleep, spawn};

#[oxcrawl_async::test]
async fn bridged_tasks_report_running_panic_and_finished() {
    // The process-wide bridge can bind to only one test runtime.
    oxcrawl_async::orchestrator::bind();
    assert_bridged_task_reports_running().await;

    let (tx, rx) = oxcrawl_async::sync::oneshot::channel();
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

async fn assert_bridged_task_reports_running() {
    let (tx, rx) = oxcrawl_async::sync::oneshot::channel();
    let (started_tx, started_rx) = oxcrawl_async::sync::oneshot::channel();
    let (release_tx, release_rx) = oxcrawl_async::sync::oneshot::channel();
    std::thread::spawn(move || {
        let handle = spawn(async {
            started_tx.send(()).expect("test awaits task startup");
            release_rx.await.expect("test releases the bridged task");
            1u8
        });
        let _ = tx.send(handle);
    });

    let handle = rx.await.expect("bridge thread installs a join handle");
    oxcrawl_async::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("bridged task starts")
        .expect("bridged task signals startup");
    assert!(!handle.is_finished());
    release_tx.send(()).expect("bridged task awaits release");
    assert_eq!(handle.await.unwrap(), 1);
}
