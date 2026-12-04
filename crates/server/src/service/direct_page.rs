//! Request-driven execution for synchronous single-page HTTP crawls.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use crawl4rs_control::{CrawlHeader, FrontierItem};
use crawl4rs_core::{
    CrawlError, CrawlerRunConfig, FailureCode, FetchRequest, Fetcher, PageDocument,
};
use crawl4rs_wire::PageRequest;
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, watch};

use super::{AdmissionKind, AdmitOutcome, CrawlService, RequestFailure, WorkerRole};

pub(crate) const MAX_DIRECT_REQUEST: usize = 16 * 1024;
pub(crate) const DIRECT_PAGE_PATH: &str = "/internal/direct-page";

#[derive(Deserialize, Serialize)]
pub(crate) struct DirectPageRequest {
    pub(crate) crawl_id: String,
    pub(crate) page: PageRequest,
}

#[derive(Clone, Default)]
pub(super) struct DirectPages {
    peer: Option<Arc<DirectPeer>>,
    worker: Option<Arc<DirectWorker>>,
}

struct DirectPeer {
    address: SocketAddr,
    token: String,
    transport: Arc<dyn Fetcher>,
    slots: Semaphore,
}

struct DirectWorker {
    capacity: usize,
    slots: Semaphore,
    active: AtomicBool,
    shutdown: watch::Receiver<bool>,
}

impl CrawlService {
    /// Configure the local fetch peer used by synchronous page requests.
    pub fn set_direct_fetch_peer(
        &mut self,
        address: &str,
        token: &str,
        transport: Arc<dyn Fetcher>,
    ) -> Result<(), &'static str> {
        let address = address
            .parse::<SocketAddr>()
            .map_err(|_| "invalid direct fetch address")?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err("direct fetch requires a loopback peer");
        }
        if token.is_empty() || axum::http::HeaderValue::from_str(token).is_err() {
            return Err("direct fetch requires a valid internal token");
        }
        if self.approved_source_mode() {
            return Err("direct fetch is unavailable in approved-source mode");
        }
        self.direct_pages.peer = Some(Arc::new(DirectPeer {
            address,
            token: token.into(),
            transport,
            slots: Semaphore::new(4),
        }));
        Ok(())
    }

    /// Reserve independent, bounded execution capacity on an HTTP fetch worker.
    pub fn set_direct_fetch_slots(
        &mut self,
        capacity: usize,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), &'static str> {
        if self.role != WorkerRole::Http
            || self.approved_source_mode()
            || !(1..=4).contains(&capacity)
            || capacity >= super::lane_concurrency("http")
        {
            return Err("direct fetch requires an HTTP fetch worker and 1..=4 slots");
        }
        self.direct_pages.worker = Some(Arc::new(DirectWorker {
            capacity,
            slots: Semaphore::new(capacity),
            active: AtomicBool::new(false),
            shutdown,
        }));
        Ok(())
    }

    pub(super) fn activate_direct_pages(&self) {
        if let Some(worker) = &self.direct_pages.worker {
            worker.active.store(true, Ordering::Release);
        }
    }

    pub(super) fn direct_page_capacity(&self, lane: &str) -> usize {
        self.direct_pages
            .worker
            .as_ref()
            .filter(|_| lane == "http")
            .map_or(0, |worker| worker.capacity)
    }

    pub(super) async fn dispatch_direct_page(
        &self,
        tenant: &str,
        url: &str,
        config: &CrawlerRunConfig,
        timeout: Duration,
    ) -> Result<Option<String>, RequestFailure> {
        let Some(peer) = self
            .direct_pages
            .peer
            .as_ref()
            .filter(|_| !crawl4rs_core::wants_browser(config))
        else {
            return Ok(None);
        };
        let Ok(_slot) = peer.slots.try_acquire() else {
            return Ok(None);
        };
        let started = Instant::now();
        let crawl_id = crawl4rs_control::regional_crawl_id();
        let request = DirectPageRequest {
            crawl_id: crawl_id.clone(),
            page: PageRequest {
                tenant: tenant.into(),
                url: url.into(),
                config: config.clone(),
            },
        };
        let body = crawl4rs_core::run_cpu(move || {
            let mut body = super::BoundedOutput::new(MAX_DIRECT_REQUEST);
            serde_json::to_writer(&mut body, &request).map(|()| body.into_bytes())
        })
        .await;
        let body = match body {
            Ok(body) => body,
            Err(error) if error.io_error_kind() == Some(std::io::ErrorKind::FileTooLarge) => {
                return Ok(None);
            }
            Err(error) => {
                return Err(RequestFailure::new(
                    FailureCode::InvalidOptions,
                    error.to_string(),
                ));
            }
        };
        let reply = peer
            .transport
            .fetch(FetchRequest {
                url: format!("http://{}{DIRECT_PAGE_PATH}", peer.address),
                method: "POST".into(),
                headers: vec![
                    ("x-internal-token".into(), peer.token.clone()),
                    ("content-type".into(), "application/json".into()),
                ],
                body,
                timeout,
                follow_redirects: false,
                ..Default::default()
            })
            .await;
        let reply = match reply {
            Ok(reply) => reply,
            // The ring explicitly labels failures in its connect phase. A
            // reset on an existing connection may follow a successful commit.
            Err(CrawlError::Diagnosed {
                code: FailureCode::Connect,
                ..
            }) => return Ok(None),
            Err(error) => {
                // A request whose reply was lost may already have committed its lease.
                let probe = timeout
                    .saturating_sub(started.elapsed())
                    .min(Duration::from_millis(100));
                if !probe.is_zero()
                    && matches!(
                        tokio::time::timeout(probe, self.header(&crawl_id)).await,
                        Ok(Ok(Some(_)))
                    )
                {
                    return Ok(Some(crawl_id));
                }
                return Err(RequestFailure::for_crawl(
                    error.failure_code(),
                    "direct fetch outcome unavailable",
                    &crawl_id,
                ));
            }
        };
        let code = reply
            .header("x-oxcrawl-failure-code")
            .and_then(FailureCode::from_code);
        match (reply.status, code) {
            (204, _) => Ok(Some(crawl_id)),
            (429, Some(FailureCode::AdmissionCapacity)) => Ok(None),
            // A previous worker release can still be serving this slot.
            (404, None) => Ok(None),
            (_, code) => Err(RequestFailure::for_crawl(
                code.unwrap_or(FailureCode::Admission),
                if code.is_some() {
                    String::from_utf8_lossy(&reply.body).into_owned()
                } else {
                    format!("direct fetch returned HTTP {}", reply.status)
                },
                &crawl_id,
            )),
        }
    }

    pub(crate) async fn accept_direct_page(
        &self,
        request: DirectPageRequest,
    ) -> Result<(), RequestFailure> {
        let unavailable = || {
            RequestFailure::new(
                FailureCode::AdmissionCapacity,
                "direct fetch has no available slots",
            )
        };
        let worker = self.direct_pages.worker.as_ref().ok_or_else(unavailable)?;
        let _slot = worker.slots.try_acquire().map_err(|_| unavailable())?;
        if !worker.active.load(Ordering::Acquire) || *worker.shutdown.borrow() {
            return Err(unavailable());
        }

        let DirectPageRequest { crawl_id, page } = request;
        let mut config = page.config;
        super::single_page_config(&mut config);
        if crawl4rs_core::wants_browser(&config) || !self.frontier.is_distributed() {
            return Err(RequestFailure::new(
                FailureCode::InvalidOptions,
                "direct fetch requires a regional HTTP crawl",
            ));
        }
        config
            .validate()
            .map_err(|error| RequestFailure::new(FailureCode::InvalidOptions, error))?;
        let timeout = Duration::from_millis(config.page_timeout_ms.saturating_add(15_000));
        tokio::time::timeout(
            timeout,
            self.admit_operation(
                &page.tenant,
                vec![page.url],
                config,
                None,
                None,
                AdmissionKind::Direct(crawl_id.clone()),
            ),
        )
        .await
        .map_err(|_| {
            RequestFailure::for_crawl(
                FailureCode::ResultTimeout,
                "direct fetch deadline exceeded",
                &crawl_id,
            )
        })??;
        Ok(())
    }

    pub(super) async fn execute_direct_page(
        &self,
        header: &CrawlHeader,
        item: &FrontierItem,
    ) -> Result<AdmitOutcome, RequestFailure> {
        let crawl_id = &header.id;
        let leased = self
            .jobs
            .admit_direct(header, item)
            .await
            .map_err(|error| {
                RequestFailure::for_crawl(FailureCode::Admission, error.to_string(), crawl_id)
            })?;
        let Some(leased) = leased else {
            return Err(RequestFailure::new(
                FailureCode::AdmissionCapacity,
                "site budget unavailable for direct fetch",
            ));
        };
        tracing::info!(%crawl_id, item_id = %leased.id,
            event = "direct_lease_committed", at_ms = crawl4rs_control::unix_ms(),
            "direct page lease committed");
        self.deliver_item(&leased).await;
        Ok(AdmitOutcome::Created {
            crawl_id: crawl_id.clone(),
        })
    }

    pub(super) async fn read_direct_page(
        &self,
        crawl_id: &str,
        timeout: Duration,
        include_html: bool,
    ) -> Result<PageDocument, RequestFailure> {
        // The worker has finished its attempt. Read the committed page immediately.
        // Auto mode may have handed the lease off to the Browser lane.
        tokio::time::timeout(timeout, async {
            let page = self.load_page_bodies(crawl_id, 0, 1, include_html).await;
            if let Ok(Some(page)) = page.map(|pages| pages.into_iter().next()) {
                return crawl4rs_core::run_cpu(move || serde_json::from_value(page.body))
                    .await
                    .map_err(|error| {
                        RequestFailure::for_crawl(
                            FailureCode::ResultRead,
                            error.to_string(),
                            crawl_id,
                        )
                    });
            }
            self.wait_page(crawl_id, timeout, include_html).await
        })
        .await
        .map_err(|_| {
            RequestFailure::for_crawl(
                FailureCode::ResultTimeout,
                "timed out reading direct fetch result",
                crawl_id,
            )
        })?
    }
}
