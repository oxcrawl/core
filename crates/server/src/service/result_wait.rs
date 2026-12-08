//! Wait for a page and confirm terminal crawls with a final result probe.

use crawl4rs_async::{Instant, sleep, timeout};
use crawl4rs_control::StoredPage;
use crawl4rs_core::{FailureCode, PageDocument};
use std::future::Future;
use std::time::Duration;

use super::{CrawlService, RequestFailure};

const READ_ATTEMPTS: u32 = 5;

#[derive(Default)]
struct ReadStats {
    reads: u64,
    completed_us: u64,
}

impl CrawlService {
    pub(crate) async fn wait_page(
        &self,
        crawl_id: &str,
        wait_timeout: Duration,
        include_html: bool,
    ) -> Result<PageDocument, RequestFailure> {
        let started = Instant::now();
        let mut stats = ReadStats::default();
        let outcome = wait_for_page(
            crawl_id,
            wait_timeout,
            &mut stats,
            || async move {
                self.header(crawl_id)
                    .await
                    .map(|header| header.map(|header| header.status))
            },
            || async move {
                self.load_page_bodies(crawl_id, 0, 1, include_html)
                    .await
                    .map(|pages| pages.into_iter().next())
            },
        )
        .await;
        let failure = outcome.as_ref().err().map(|error| error.code);
        tracing::info!(%crawl_id, event = "result_read_completed", stage = "result_read",
            reads = stats.reads, completed_read_us = stats.completed_us, include_html,
            reason = failure.map(FailureCode::as_str),
            elapsed_ms = started.elapsed().as_millis() as u64, success = outcome.is_ok(),
            "synchronous page result reads");
        outcome
    }
}

async fn wait_for_page<StatusRead, PageRead>(
    crawl_id: &str,
    wait_timeout: Duration,
    stats: &mut ReadStats,
    mut read_status: impl FnMut() -> StatusRead + Send,
    mut read_page: impl FnMut() -> PageRead + Send,
) -> Result<PageDocument, RequestFailure>
where
    StatusRead: Future<Output = Result<Option<String>, String>> + Send,
    PageRead: Future<Output = Result<Option<StoredPage>, String>> + Send,
{
    let started = Instant::now();
    let read_failed =
        |message| RequestFailure::for_crawl(FailureCode::ResultRead, message, crawl_id);
    let waiting = async {
        if read_status().await.map_err(read_failed)?.is_none() {
            return Err(RequestFailure::for_crawl(
                FailureCode::ResultMissing,
                "crawl unavailable in this pool",
                crawl_id,
            ));
        }
        let mut next_status = Instant::now();
        let mut terminal_status = None;
        let mut read_failures = 0;
        loop {
            // Fast page probes avoid a job-header lookup on every empty response.
            let long_wait = started.elapsed() >= Duration::from_secs(2);
            let probe = Duration::from_millis(if long_wait { 250 } else { 50 });
            let status_probe = Duration::from_millis(if long_wait { 1_000 } else { 500 });
            let read_started = Instant::now();
            let page = read_page().await;
            stats.completed_us = stats
                .completed_us
                .saturating_add(read_started.elapsed().as_micros() as u64);
            stats.reads += 1;
            match page {
                Ok(Some(page)) => {
                    return serde_json::from_value(page.body)
                        .map_err(|err| read_failed(err.to_string()));
                }
                Ok(None) => {
                    if let Some(status) = &terminal_status {
                        return Err(RequestFailure::for_crawl(
                            FailureCode::ResultMissing,
                            format!("crawl {status} produced no page"),
                            crawl_id,
                        ));
                    }
                    read_failures = 0;
                }
                Err(error) => {
                    read_failures += 1;
                    if read_failures >= READ_ATTEMPTS {
                        return Err(read_failed(error));
                    }
                    sleep(probe).await;
                    continue;
                }
            }
            if Instant::now() >= next_status {
                if let Some(status) = read_status().await.map_err(read_failed)?
                    && status != "running"
                {
                    // A publication can become visible between the reads. Confirm immediately,
                    // using the same page-read budget if storage is temporarily unavailable.
                    terminal_status = Some(status);
                    continue;
                }
                next_status = Instant::now() + status_probe;
            }
            sleep(probe).await;
        }
    };

    timeout(wait_timeout, waiting).await.unwrap_or_else(|_| {
        Err(RequestFailure::for_crawl(
            FailureCode::ResultTimeout,
            "timed out waiting for a fetch replica",
            crawl_id,
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::CrawlResult;
    use std::future::ready;

    fn stored_page() -> StoredPage {
        let mut result = CrawlResult::failure("https://example.com/", "");
        result.markdown.raw = "complete result".into();
        StoredPage {
            seq: 1,
            body: serde_json::to_value(PageDocument::from_result(&result, Vec::new())).unwrap(),
        }
    }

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
    async fn temporary_read_error_after_terminal_status_is_retried() {
        let mut states = ["running", "done"].into_iter();
        let mut pages = [
            Ok(None),
            Err("body temporarily unavailable".into()),
            Ok(Some(stored_page())),
        ]
        .into_iter();
        let mut stats = ReadStats::default();
        let result = wait_for_page(
            "crawl",
            Duration::from_secs(1),
            &mut stats,
            || ready(Ok(Some(states.next().unwrap().into()))),
            || ready(pages.next().unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(result.markdown, "complete result");
        assert_eq!(stats.reads, 3);
    }

    #[tokio::test]
    async fn terminal_status_requires_a_successful_empty_read_before_reporting_missing() {
        let mut states = ["running", "cancelled"].into_iter();
        let mut pages = [Ok(None), Ok(None)].into_iter();
        let mut stats = ReadStats::default();
        let started = Instant::now();
        let error = wait_for_page(
            "crawl",
            Duration::from_secs(1),
            &mut stats,
            || ready(Ok(Some(states.next().unwrap().into()))),
            || ready(pages.next().unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, FailureCode::ResultMissing);
        assert_eq!(error.message, "crawl cancelled produced no page");
        assert_eq!(stats.reads, 2);
        assert!(started.elapsed() < Duration::from_millis(40));
    }

    #[tokio::test]
    async fn terminal_read_failures_respect_both_attempt_limit_and_original_timeout() {
        for (wait_timeout, code, reads, expected) in [
            (
                Duration::from_secs(1),
                FailureCode::ResultRead,
                6,
                Duration::from_millis(200),
            ),
            (
                Duration::from_millis(70),
                FailureCode::ResultTimeout,
                3,
                Duration::from_millis(70),
            ),
        ] {
            let mut states = ["running", "done"].into_iter();
            let mut first_read = true;
            let mut stats = ReadStats::default();
            let started = Instant::now();
            let error = wait_for_page(
                "crawl",
                wait_timeout,
                &mut stats,
                || ready(Ok(Some(states.next().unwrap().into()))),
                || {
                    ready(if std::mem::take(&mut first_read) {
                        Ok(None)
                    } else {
                        Err("body unavailable".into())
                    })
                },
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.crawl_id.as_deref(), Some("crawl"));
            assert_eq!(stats.reads, reads);
            assert_elapsed_about(started.elapsed(), expected);
        }
    }
}
