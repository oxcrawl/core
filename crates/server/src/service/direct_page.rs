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
use crawl4rs_async::sync::{Semaphore, watch};

use super::{AdmissionKind, AdmitOutcome, CrawlService, RequestFailure, WorkerRole};

pub(crate) const MAX_DIRECT_REQUEST: usize = 16 * 1024;
pub(crate) const DIRECT_OFFER_PATH: &str = "/internal/direct-offer";
pub(crate) const DIRECT_PAGE_PATH: &str = "/internal/direct-page";

#[derive(Deserialize, Serialize)]
pub(crate) struct DirectPageRequest {
    pub(crate) crawl_id: String,
    pub(crate) page: PageRequest,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct DirectOffer {
    pub(crate) crawl_id: String,
    pub(crate) item_id: String,
}

#[derive(Clone, Default)]
pub(super) struct DirectPages {
    peer: Option<Arc<DirectPeer>>,
    browser_peer: Option<Arc<DirectPeer>>,
    offers: bool,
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
    slots: Arc<Semaphore>,
    active: AtomicBool,
    shutdown: watch::Receiver<bool>,
}

impl CrawlService {
    /// Enable direct offers for durable frontier items on this process.
    pub fn enable_direct_offers(&mut self) {
        self.direct_pages.offers = true;
    }

    pub(super) fn direct_offers_enabled(&self) -> bool {
        self.direct_pages.offers && !self.approved_source_mode()
    }

    pub(super) async fn offer_page(&self, crawl_id: &str, item_id: &str, lane: &str) -> bool {
        if !self.direct_pages.offers {
            return false;
        }
        let peer = if lane == "browser" {
            &self.direct_pages.browser_peer
        } else {
            &self.direct_pages.peer
        };
        let Some(peer) = peer else { return false };
        let Ok(_permit) = peer.slots.try_acquire() else {
            return false;
        };
        let offer = DirectOffer {
            crawl_id: crawl_id.to_owned(),
            item_id: item_id.to_owned(),
        };
        let Ok(body) = serde_json::to_vec(&offer) else {
            return false;
        };
        let limit = Duration::from_millis(50);
        matches!(crawl4rs_async::timeout(limit, peer.transport.fetch(FetchRequest {
            url: format!("http://{}{DIRECT_OFFER_PATH}", peer.address),
            method: "POST".into(),
            headers: vec![
                ("x-internal-token".into(), peer.token.clone()),
                ("content-type".into(), "application/json".into()),
            ],
            body,
            timeout: limit,
            follow_redirects: false,
            ..Default::default()
        })).await, Ok(Ok(reply)) if reply.status == 202)
    }

    pub(super) async fn offer_durable_pages(&self, items: &[FrontierItem]) -> usize {
        if !self.direct_pages.offers {
            return 0;
        }
        let mut offers = Vec::with_capacity(4);
        for item in items.iter().take(4) {
            offers.push(self.offer_page(&item.crawl_id, &item.id, &item.lane));
        }
        futures_util::future::join_all(offers)
            .await
            .into_iter()
            .filter(|accepted| *accepted)
            .count()
    }

    pub(crate) async fn accept_direct_offer(
        self: Arc<Self>,
        offer: DirectOffer,
    ) -> Result<bool, RequestFailure> {
        let Some(worker) = self.direct_pages.worker.as_ref() else {
            return Ok(false);
        };
        if !self.direct_pages.offers
            || !worker.active.load(Ordering::Acquire)
            || *worker.shutdown.borrow()
        {
            return Ok(false);
        }
        let Ok(slot) = worker.slots.clone().try_acquire_owned() else {
            return Ok(false);
        };
        let mut shutdown = worker.shutdown.clone();
        let lane = self.role.lanes()[0];
        let (reply, response) = crawl4rs_async::sync::oneshot::channel();
        crawl4rs_async::spawn_detached(async move {
            let _slot = slot;
            let item = self
                .frontier
                .lease_offered_page(&offer.crawl_id, &offer.item_id, lane)
                .await;
            let item = match item {
                Ok(Some(item)) => item,
                Ok(None) => {
                    let _ = reply.send(Ok(false));
                    return;
                }
                Err(error) => {
                    let _ = reply.send(Err(RequestFailure::for_crawl(
                        FailureCode::Admission,
                        error.to_string(),
                        &offer.crawl_id,
                    )));
                    return;
                }
            };
            tracing::info!(crawl_id = %item.crawl_id, item_id = %item.id, lane = %item.lane,
                at_ms = crawl4rs_control::unix_ms(), event = "direct_offer_accepted");
            // The worker owns the lease even if the Admit RPC has timed out.
            let _ = reply.send(Ok(true));
            let work = self.deliver_item(&item);
            crawl4rs_async::pin!(work);
            crawl4rs_async::select! {
                _ = &mut work => {}
                _ = async { let _ = shutdown.wait_for(|stopped| *stopped).await; } => {
                    let _ = crawl4rs_async::timeout(super::DRAIN_GRACE, work).await;
                }
            }
        });
        response.await.map_err(|_| {
            RequestFailure::new(
                FailureCode::Admission,
                "direct offer execution stopped before acknowledgement",
            )
        })?
    }

    pub(super) async fn drain_direct_offers(&self) {
        if let Some(worker) = &self.direct_pages.worker {
            let _ = crawl4rs_async::timeout(
                super::DRAIN_GRACE,
                worker.slots.acquire_many(worker.capacity as u32),
            )
            .await;
        }
    }

    /// Configure the local fetch peer used by synchronous page requests.
    pub fn set_direct_fetch_peer(
        &mut self,
        address: &str,
        token: &str,
        transport: Arc<dyn Fetcher>,
    ) -> Result<(), &'static str> {
        self.set_direct_peer(address, token, transport, false)
    }

    /// Configure the local Browser peer used by synchronous page requests.
    pub fn set_direct_browser_peer(
        &mut self,
        address: &str,
        token: &str,
        transport: Arc<dyn Fetcher>,
    ) -> Result<(), &'static str> {
        self.set_direct_peer(address, token, transport, true)
    }

    fn set_direct_peer(
        &mut self,
        address: &str,
        token: &str,
        transport: Arc<dyn Fetcher>,
        browser: bool,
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
        let peer = Some(Arc::new(DirectPeer {
            address,
            token: token.into(),
            transport,
            slots: Semaphore::new(4),
        }));
        if browser {
            self.direct_pages.browser_peer = peer;
        } else {
            self.direct_pages.peer = peer;
        }
        Ok(())
    }

    /// Reserve independent, bounded execution capacity on a single-lane fetch worker.
    pub fn set_direct_fetch_slots(
        &mut self,
        capacity: usize,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), &'static str> {
        if self.role == WorkerRole::All
            || self.approved_source_mode()
            || !(1..=4).contains(&capacity)
            || capacity >= super::lane_concurrency(self.role.lanes()[0])
        {
            return Err("direct fetch requires a single-lane fetch worker and 1..=4 slots");
        }
        self.direct_pages.worker = Some(Arc::new(DirectWorker {
            capacity,
            slots: Arc::new(Semaphore::new(capacity)),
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
            .filter(|_| self.role.lanes().contains(&lane))
            .map_or(0, |worker| worker.capacity)
    }

    pub(super) async fn dispatch_direct_page(
        &self,
        tenant: &str,
        url: &str,
        config: &CrawlerRunConfig,
        timeout: Duration,
    ) -> Result<Option<String>, RequestFailure> {
        let peer = if crawl4rs_core::wants_browser(config) {
            &self.direct_pages.browser_peer
        } else {
            &self.direct_pages.peer
        };
        let Some(peer) = peer else {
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
                        crawl4rs_async::timeout(probe, self.header(&crawl_id)).await,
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
        if !self.frontier.is_distributed() || !self.role.lanes().contains(&super::lane_of(&config))
        {
            return Err(RequestFailure::new(
                FailureCode::InvalidOptions,
                "direct fetch requires a regional crawl assigned to this worker lane",
            ));
        }
        config
            .validate()
            .map_err(|error| RequestFailure::new(FailureCode::InvalidOptions, error))?;
        let timeout = Duration::from_millis(config.page_timeout_ms.saturating_add(15_000));
        crawl4rs_async::timeout(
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
        crawl4rs_async::timeout(timeout, async {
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
