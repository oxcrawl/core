use std::time::Duration;

use crawl4rs_async::{JoinError, sleep, spawn};

#[crawl4rs_async::test]
async fn bridged_tasks_report_panic_and_finished() {
    crawl4rs_async::orchestrator::bind();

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

#[crawl4rs_async::test]
async fn bridged_is_finished_stays_false_while_running() {
    crawl4rs_async::orchestrator::bind();

    let (tx, rx) = crawl4rs_async::sync::oneshot::channel();
    std::thread::spawn(move || {
        let handle = spawn(async {
            sleep(Duration::from_secs(60)).await;
            1u8
        });
        let _ = tx.send(handle);
    });

    let handle = rx.await.expect("bridge thread installs a join handle");
    // Allow the bridge drain to install Running before asserting.
    sleep(Duration::from_millis(5)).await;
    assert!(
        !handle.is_finished(),
        "bridged join handle must report not finished while the remote task is still sleeping"
    );
    handle.abort();
}
