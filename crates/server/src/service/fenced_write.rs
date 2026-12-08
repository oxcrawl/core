//! Bounded retries for operations with durable delivery deduplication.

use crawl4rs_control::{ControlError, FrontierItem};
use std::future::Future;
use std::time::Duration;

use super::lease_rejected;

const WRITE_ATTEMPTS: u32 = 5;

/// Keeps the browser delivery identity stable if a committed handoff loses its reply.
pub(super) async fn handoff<Fut>(
    next: FrontierItem,
    mut enqueue: impl FnMut(FrontierItem) -> Fut,
) -> Result<bool, ControlError>
where
    Fut: Future<Output = Result<bool, ControlError>>,
{
    retry_fenced_write("browser handoff", || enqueue(next.clone())).await
}

/// Replays a fenced write that deduplicates by delivery identity.
pub(super) async fn retry_fenced_write<T, Fut>(
    what: &str,
    mut op: impl FnMut() -> Fut,
) -> Result<T, ControlError>
where
    Fut: Future<Output = Result<T, ControlError>>,
{
    let mut delay = Duration::from_millis(50);
    let mut attempt = 1;
    loop {
        let err = match op().await {
            Ok(value) => return Ok(value),
            Err(err) => err,
        };
        let will_retry = attempt < WRITE_ATTEMPTS && err.is_fenced_write_retryable();
        tracing::warn!(
            what,
            attempt,
            error_class = err.diagnostic_code(),
            will_retry,
            outcome = if lease_rejected(&err) || matches!(err, ControlError::CrawlTerminal) {
                "rejected"
            } else {
                "unknown"
            },
            "store write failed"
        );
        if !will_retry {
            return Err(err);
        }
        crawl4rs_async::sleep(delay).await;
        delay *= 2;
        attempt += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_async::Instant;
    use std::future::ready;

    fn assert_elapsed_about(elapsed: Duration, expected: Duration) {
        let slack = Duration::from_millis(40).max(expected / 5);
        assert!(
            elapsed >= expected.saturating_sub(Duration::from_millis(5)),
            "elapsed {elapsed:?} shorter than expected {expected:?}"
        );
        assert!(
            elapsed <= expected + slack,
            "elapsed {elapsed:?} longer than expected {expected:?} + {slack:?}"
        );
    }

    #[tokio::test]
    async fn browser_handoff_retries_an_unknown_commit_with_the_same_destination() {
        let next = FrontierItem {
            id: "browser-delivery".into(),
            logical_page_id: "source-page".into(),
            crawl_id: "fixture-crawl".into(),
            tenant: "fixture".into(),
            url: "https://example.com/".into(),
            host: "example.com".into(),
            lane: "browser".into(),
            shard: 7,
            attempt: 1,
            depth: 0,
            redelivered: 0,
            lease_token: String::new(),
            page_execution: None,
        };
        let mut sent = Vec::new();
        let started = Instant::now();
        let committed = handoff(next.clone(), |item| {
            sent.push(item);
            ready(if sent.len() == 1 {
                Err(ControlError::TiKvCommitUnknown)
            } else {
                Ok(true)
            })
        })
        .await
        .unwrap();
        assert!(committed);
        assert_eq!(sent, [next.clone(), next]);
        assert_elapsed_about(started.elapsed(), Duration::from_millis(50));
    }

    #[tokio::test]
    async fn fenced_write_retries_transient_failures_with_bounded_backoff() {
        let start = Instant::now();
        let mut replies = [
            Err(ControlError::TiKvRetryableConflict),
            Err(ControlError::TiKvCommitUnknown),
            Ok(7),
        ]
        .into_iter();
        let value = retry_fenced_write("publish page", || {
            std::future::ready(replies.next().unwrap())
        })
        .await;
        assert_eq!(value.unwrap(), 7);
        assert_elapsed_about(start.elapsed(), Duration::from_millis(150));

        let start = Instant::now();
        let mut calls = 0;
        let failed: Result<(), ControlError> =
            retry_fenced_write("finish stopped delivery", || {
                calls += 1;
                let category = if calls == WRITE_ATTEMPTS {
                    "tikv_transport_error"
                } else {
                    "tikv_txn_not_found"
                };
                std::future::ready(Err(ControlError::TiKvFailure(category)))
            })
            .await;
        assert_eq!(calls, WRITE_ATTEMPTS);
        assert_elapsed_about(start.elapsed(), Duration::from_millis(750));
        assert!(matches!(
            failed,
            Err(ControlError::TiKvFailure("tikv_transport_error"))
        ));
    }

    #[tokio::test]
    async fn fenced_write_stops_on_rejection_even_after_an_unknown_commit() {
        let start = Instant::now();
        let mut replies = [
            Err::<(), _>(ControlError::TiKvCommitUnknown),
            Err(ControlError::LeaseSuperseded),
        ]
        .into_iter();
        let result = retry_fenced_write("publish page", || {
            std::future::ready(replies.next().unwrap())
        })
        .await;
        assert!(matches!(result, Err(ControlError::LeaseSuperseded)));
        assert_elapsed_about(start.elapsed(), Duration::from_millis(50));

        let start = Instant::now();
        for error in [
            ControlError::LeaseMissing,
            ControlError::CrawlTerminal,
            ControlError::TiKvFailure("tikv_assertion_failed"),
        ] {
            let mut reply = Some(Err::<(), _>(error));
            assert!(
                retry_fenced_write("publish page", || std::future::ready(reply.take().unwrap()))
                    .await
                    .is_err()
            );
        }
        assert!(start.elapsed() < Duration::from_millis(40));
    }
}
