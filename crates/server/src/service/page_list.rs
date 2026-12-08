//! Encode a page list without retaining hydrated bodies from earlier rows.

use super::{BoundedOutput, CrawlService, StoredPage, page_bodies, response_bytes};
use axum::body::Bytes;
use crawl4rs_async::sync::SemaphorePermit;

pub(super) const PAGE_LIST_TOO_LARGE: &str =
    "page list exceeds its response size limit. Retry with a smaller limit.";

struct PageListBuffer {
    output: BoundedOutput,
    permit: SemaphorePermit<'static>,
}

impl PageListBuffer {
    fn write_page(&mut self, index: usize, page: &StoredPage) -> Result<(), String> {
        if index != 0 {
            std::io::Write::write_all(&mut self.output, b",").map_err(|_| PAGE_LIST_TOO_LARGE)?;
        }
        serde_json::to_writer(&mut self.output, page).map_err(|error| {
            if error.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) {
                PAGE_LIST_TOO_LARGE.to_owned()
            } else {
                error.to_string()
            }
        })
    }

    fn into_bytes(self) -> Bytes {
        response_bytes(self.output.into_bytes(), self.permit)
    }
}

impl CrawlService {
    pub(crate) async fn encode_page_list(
        &self,
        id: &str,
        after: i64,
        limit: i64,
        include_html: bool,
        response_limit: usize,
        permit: SemaphorePermit<'static>,
    ) -> Result<Bytes, String> {
        const PREFIX: &[u8] = b"{\"pages\":[";
        const SUFFIX: &[u8] = b"]}";
        let pages = if self.header(id).await?.is_some() {
            self.read_page_rows(id, after, limit).await?
        } else {
            Vec::new()
        };
        let declared = pages
            .iter()
            .map(|page| page_bodies::declared_bytes(&page.body, include_html))
            .fold(0u64, u64::saturating_add);
        if declared > response_limit.saturating_sub(PREFIX.len() + SUFFIX.len()) as u64 {
            return Err(PAGE_LIST_TOO_LARGE.into());
        }

        let mut buffer = PageListBuffer {
            output: BoundedOutput::new(response_limit),
            permit,
        };
        std::io::Write::write_all(&mut buffer.output, PREFIX).map_err(|_| PAGE_LIST_TOO_LARGE)?;
        for (index, mut page) in pages.into_iter().enumerate() {
            self.hydrate_listed_page(id, &mut page, include_html)
                .await?;
            // The active CPU job owns the buffer and its permit if the request is cancelled.
            buffer = crawl4rs_core::run_cpu(move || {
                let written = buffer.write_page(index, &page);
                drop(page);
                written.map(|()| buffer)
            })
            .await?;
        }
        std::io::Write::write_all(&mut buffer.output, SUFFIX).map_err(|_| PAGE_LIST_TOO_LARGE)?;
        Ok(buffer.into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, HttpBody};
    use axum::response::IntoResponse;
    use std::io::Write;
    use std::{future::poll_fn, pin::Pin, time::Duration};
    use tokio::sync::{Semaphore, oneshot};

    #[tokio::test]
    async fn page_list_slot_follows_http_body_frame_and_slices() {
        static SLOTS: Semaphore = Semaphore::const_new(1);
        let mut buffer = PageListBuffer {
            output: BoundedOutput::new(12),
            permit: SLOTS.try_acquire().unwrap(),
        };
        buffer.output.write_all(br#"{"pages":[]}"#).unwrap();
        let mut body: Body = buffer.into_bytes().into_response().into_body();
        assert!(SLOTS.try_acquire().is_err());

        let frame = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let slice = frame.slice(9..11);
        drop(body);
        drop(frame);
        assert_eq!(slice, b"[]".as_slice());
        assert!(SLOTS.try_acquire().is_err());
        drop(slice);
        assert!(SLOTS.try_acquire().is_ok());
    }

    #[tokio::test]
    async fn page_list_slot_stays_with_cpu_buffer_after_request_cancellation() {
        static SLOTS: Semaphore = Semaphore::const_new(1);
        let mut buffer = PageListBuffer {
            output: BoundedOutput::new(12),
            permit: SLOTS.try_acquire().unwrap(),
        };
        buffer.output.write_all(br#"{"pages":[]}"#).unwrap();
        let (started, running) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        // Tokio test runtime: abort-then-await matches `tokio::task::JoinHandle`.
        let request = tokio::spawn(crawl4rs_core::run_cpu(move || {
            started.send(()).unwrap();
            paused.recv().unwrap();
            buffer
        }));
        let timeout = Duration::from_secs(5);
        crawl4rs_async::timeout(timeout, running)
            .await
            .unwrap()
            .unwrap();
        request.abort();
        assert!(matches!(request.await, Err(error) if error.is_cancelled()));
        assert!(SLOTS.try_acquire().is_err());
        resume.send(()).unwrap();
        let _permit = crawl4rs_async::timeout(timeout, SLOTS.acquire())
            .await
            .unwrap()
            .unwrap();
    }
}
