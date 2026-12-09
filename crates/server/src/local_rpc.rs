//! Local Admit RPC. OXRP v1 uses a binary frame header and JSON payloads.
use crate::internal::WorkerState;
use crate::service::{AdmitOutcome, BoundedOutput, FetchOutcome, RequestFailure};
use crawl4rs_async::{
    JoinSet, sleep,
    sync::{Semaphore, watch},
    timeout,
};
use crawl4rs_fetch_uring::{RingStreamConnection, RingStreamIngress};
use crawl4rs_wire::{AdmitRequest, EventPoll, PageRequest, PageResponse};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{io, io::Write, path::Path, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncReadExt, AsyncWriteExt, WriteHalf};

const MAGIC: [u8; 4] = *b"OXRP";
const REQUEST_MAX: usize = 256 * 1024;
const RESPONSE_MAX: usize = 64 * 1024 * 1024;
const HANDSHAKE: Duration = Duration::from_secs(5);
const CONNECTIONS: usize = 32;

#[derive(Deserialize)]
struct Request<T> {
    token: String,
    source_policy: Option<String>,
    body: T,
}

#[derive(Deserialize)]
struct Subscribe {
    id: String,
    after: i64,
}

#[derive(Deserialize)]
struct Wait {
    id: String,
    wait_ms: u64,
    include_html: bool,
    early_result: bool,
}

#[derive(Deserialize)]
struct Submit {
    admission: AdmitRequest,
    early_result: bool,
    probe_id: Option<uuid::Uuid>,
}

pub(crate) async fn serve(
    path: &Path,
    state: Arc<WorkerState>,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    if state.token.as_deref().is_none_or(str::is_empty) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "local RPC requires a worker token",
        ));
    }
    let mut ingress = RingStreamIngress::start_unix(path)?;
    let mut tasks = JoinSet::new();
    let reads = Arc::new(Semaphore::new(8));
    while !*shutdown.borrow() {
        crawl4rs_async::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            next = ingress.accept(), if tasks.len() < CONNECTIONS => {
                let Some(connection) = next else { break };
                let state = state.clone();
                let reads = reads.clone();
                tasks.spawn(async move { let _ = handle(connection, state, reads).await; });
            }
        }
    }
    ingress.stop_accepting();
    if timeout(Duration::from_secs(15), async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.shutdown().await;
    }
    ingress.cancel();
    ingress.join().await
}

async fn handle(
    connection: RingStreamConnection,
    state: Arc<WorkerState>,
    reads: Arc<Semaphore>,
) -> io::Result<()> {
    let (mut reader, mut writer) = tokio::io::split(connection.io);
    let (op, body) = timeout(HANDSHAKE, async {
        let mut header = [0; 10];
        reader.read_exact(&mut header).await?;
        let size = u32::from_be_bytes(header[6..10].try_into().unwrap()) as usize;
        if header[..4] != MAGIC || header[4] != 1 || size == 0 || size > REQUEST_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid RPC request frame",
            ));
        }
        let mut body = vec![0; size];
        reader.read_exact(&mut body).await?;
        Ok((header[5], body))
    })
    .await??;
    let mut unexpected = [0];
    crawl4rs_async::select! {
        _ = connection.closed => Ok(()),
        _ = reader.read(&mut unexpected) => Ok(()),
        result = dispatch(&state, &reads, op, body, &mut writer) => result,
    }
}

async fn request<T: DeserializeOwned + Send + 'static>(
    state: &WorkerState,
    bytes: Vec<u8>,
    admission: bool,
) -> Result<T, &'static str> {
    let request = crawl4rs_core::run_cpu(move || serde_json::from_slice::<Request<T>>(&bytes))
        .await
        .map_err(|_| "invalid RPC request")?;
    if !state
        .token
        .as_deref()
        .is_some_and(|expected| bool::from(expected.as_bytes().ct_eq(request.token.as_bytes())))
    {
        return Err("unauthorized");
    }
    if admission
        && match request.source_policy {
            Some(policy) => !state.service.matches_source_policy(&policy),
            None => state.service.approved_source_mode(),
        }
    {
        return Err("approved-source policy mismatch");
    }
    Ok(request.body)
}

type Writer = WriteHalf<tokio::io::DuplexStream>;

async fn frame<T: Serialize + Send + 'static>(
    writer: &mut Writer,
    kind: u8,
    value: T,
) -> io::Result<()> {
    let wire = crawl4rs_core::run_cpu(move || {
        let mut output = BoundedOutput::new(RESPONSE_MAX + 10);
        let mut header = *b"OXRP\x01\x00\x00\x00\x00\x00";
        header[5] = kind;
        output.write_all(&header)?;
        serde_json::to_writer(&mut output, &value).map_err(io::Error::other)?;
        let mut wire = output.into_bytes();
        let size = (wire.len() - header.len()) as u32;
        wire[6..10].copy_from_slice(&size.to_be_bytes());
        Ok::<_, io::Error>(wire)
    })
    .await?;
    timeout(Duration::from_secs(10), writer.write_all(&wire)).await?
}

async fn failure(writer: &mut Writer, error: RequestFailure) -> io::Result<()> {
    frame(writer, 2, serde_json::json!({
        "message":error.message,"code":error.code.as_str(),"stage":error.code.stage(),"crawl_id":error.crawl_id
    })).await
}

async fn reject(writer: &mut Writer, message: &'static str) -> io::Result<()> {
    frame(writer, 2, serde_json::json!({"message":message})).await
}

fn local_crawl(id: &str) -> bool {
    id.len() <= 128
        && !id.is_empty()
        && crawl4rs_control::crawl_owner(id)
            .is_none_or(|owner| crawl4rs_control::configured_region().as_deref() == Some(owner))
}

async fn dispatch(
    state: &WorkerState,
    reads: &Semaphore,
    op: u8,
    bytes: Vec<u8>,
    writer: &mut Writer,
) -> io::Result<()> {
    macro_rules! decode {
        ($ty:ty, $admission:expr) => {
            match request::<$ty>(state, bytes, $admission).await {
                Ok(body) => body,
                Err(error) => return reject(writer, error).await,
            }
        };
    }
    match op {
        1 => {
            let body = decode!(PageRequest, true);
            match state
                .service
                .fetch_page_diagnosed(&body.tenant, body.config, &body.url)
                .await
            {
                Ok(FetchOutcome::Page(document)) => {
                    frame(writer, 1, PageResponse::Page { document }).await
                }
                Ok(FetchOutcome::Remote { .. }) => {
                    reject(writer, "local Admit rejected admission").await
                }
                Err(error) => failure(writer, error).await,
            }
        }
        2 => {
            let body = decode!(Submit, true);
            let AdmitRequest {
                tenant,
                urls,
                mut config,
                idempotency_key,
                webhook_url,
            } = body.admission;
            if urls.len() != 1 || webhook_url.is_some() {
                return reject(writer, "local page admission requires exactly one URL").await;
            }
            config.batch_retry_503 = config.batch;
            let result = if !state.service.approved_source_mode()
                && (body.early_result || body.probe_id.is_some())
            {
                state
                    .service
                    .admit_trial_diagnosed(
                        &tenant,
                        urls,
                        config,
                        idempotency_key,
                        body.early_result,
                        body.probe_id,
                    )
                    .await
            } else {
                state
                    .service
                    .admit_scrape_diagnosed(&tenant, urls, config, idempotency_key, webhook_url)
                    .await
            };
            match result {
                Ok(AdmitOutcome::Created { crawl_id }) => {
                    frame(writer, 1, crawl4rs_wire::AdmitOutcome::Created { crawl_id }).await
                }
                Ok(AdmitOutcome::Existing { crawl_id }) => {
                    frame(
                        writer,
                        1,
                        crawl4rs_wire::AdmitOutcome::Existing { crawl_id },
                    )
                    .await
                }
                Err(error) => failure(writer, error).await,
            }
        }
        3 => {
            let body = decode!(Wait, false);
            if !local_crawl(&body.id) {
                return reject(writer, "wrong crawl region").await;
            }
            let early =
                body.early_result && !body.include_html && !state.service.approved_source_mode();
            let (result, early) = state
                .service
                .wait_page_with_notification(
                    &body.id,
                    Duration::from_millis(body.wait_ms.clamp(1, 315_000)),
                    body.include_html,
                    early,
                    early,
                )
                .await;
            match result {
                Ok(document) => frame(writer, 1, (document, early)).await,
                Err(error) => failure(writer, error).await,
            }
        }
        4 => {
            let body = decode!(Subscribe, false);
            if !local_crawl(&body.id) {
                return reject(writer, "wrong crawl region").await;
            }
            let Ok(_permit) = reads.try_acquire() else {
                return reject(writer, "event subscription capacity exhausted").await;
            };
            subscribe(state, writer, body).await
        }
        5 => {
            let id = decode!(String, false);
            if !local_crawl(&id) {
                return reject(writer, "wrong crawl region").await;
            }
            match state.service.header(&id).await {
                Ok(header) => {
                    frame(
                        writer,
                        1,
                        header.map(|header| serde_json::json!({"header": header})),
                    )
                    .await
                }
                Err(_) => reject(writer, "crawl status unavailable").await,
            }
        }
        6 => {
            let id = decode!(String, false);
            if !local_crawl(&id) {
                return reject(writer, "wrong crawl region").await;
            }
            match state.service.load_page_bodies(&id, 0, 1, false).await {
                Ok(pages) => frame(writer, 1, pages.into_iter().next().map(|page| page.body)).await,
                Err(_) => reject(writer, "crawl page unavailable").await,
            }
        }
        7 => {
            #[derive(Deserialize)]
            struct Preflight {
                urls: Vec<String>,
                content_purpose: crawl4rs_core::ContentPurpose,
            }
            let body = decode!(Preflight, true);
            let pipeline = state.service.crawler.pipeline();
            if body.urls.is_empty() || body.urls.len() > crate::service::MAX_CRAWL_PAGES {
                return reject(writer, "invalid approved-source preflight request").await;
            }
            if body.urls.iter().any(|url| {
                pipeline
                    .validate_approved_source(url, body.content_purpose)
                    .is_err()
            }) {
                return reject(
                    writer,
                    "source or purpose denied by the approved-source policy",
                )
                .await;
            }
            frame(writer, 1, true).await
        }
        8 => {
            #[derive(Deserialize)]
            struct Robots {
                url: String,
                probe_id: uuid::Uuid,
                browser: bool,
            }
            let body = decode!(Robots, false);
            state
                .service
                .forward_trial_robots(&body.url, body.probe_id, body.browser)
                .await;
            frame(writer, 1, ()).await
        }
        _ => reject(writer, "unknown RPC operation").await,
    }
}

async fn subscribe(state: &WorkerState, writer: &mut Writer, body: Subscribe) -> io::Result<()> {
    let mut after = body.after.max(0);
    // Finite subscriptions allow a blue/green client to resume at its last cursor.
    let deadline = crawl4rs_async::Instant::now() + Duration::from_secs(60);
    loop {
        let terminal = match state.service.header(&body.id).await {
            Ok(Some(header)) => header.status != "running",
            Ok(None) => return reject(writer, "crawl not found").await,
            Err(_) => return reject(writer, "crawl status unavailable").await,
        };
        let events = match state.service.events_after(&body.id, after).await {
            Ok(events) => events,
            Err(_) => return reject(writer, "crawl events unavailable").await,
        };
        if let Some(last) = events.last() {
            if last.seq <= after {
                return reject(writer, "crawl event cursor did not advance").await;
            }
            after = last.seq;
            frame(
                writer,
                1,
                EventPoll {
                    events,
                    terminal: false,
                },
            )
            .await?;
        } else if terminal {
            return frame(
                writer,
                1,
                EventPoll {
                    events,
                    terminal: true,
                },
            )
            .await;
        } else {
            if crawl4rs_async::Instant::now() >= deadline {
                return frame(writer, 3, ()).await;
            }
            sleep(Duration::from_millis(250)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_control::{CrawlHeader, DirBlob, JobStore, MemoryFrontier, PostgresJobs};
    use serde_json::{Value, json};
    use tokio::net::UnixStream;

    #[tokio::test]
    async fn reads_durable_page_and_replays_events_over_uds() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("admit-blue.sock");
        let jobs = Arc::new(PostgresJobs::test_fixture().await);
        let id = uuid::Uuid::new_v4().to_string();
        jobs.insert(&CrawlHeader {
            id: id.clone(),
            tenant: "local-rpc-test".into(),
            status: "running".into(),
            idempotency_key: None,
            webhook_url: None,
            payload_json: "null".into(),
            created_at: 0,
            webhook_result: None,
        })
        .await
        .unwrap();
        let page = crawl4rs_core::PageDocument::from_result(
            &crawl4rs_core::CrawlResult::failure("https://example.com", "fixture"),
            Vec::new(),
        );
        jobs.append_page(&id, &serde_json::to_value(page).unwrap())
            .await
            .unwrap();
        let cursor = jobs.append_event(&id, "started", &json!({})).await.unwrap();
        let done = jobs.append_event(&id, "done", &json!({})).await.unwrap();
        jobs.set_status(&id, "done").await.unwrap();
        let state = Arc::new(WorkerState {
            service: Arc::new(crate::service::CrawlService::new(
                Arc::new(crawl4rs::Crawler::from_pipeline(crate::tests::pipeline())),
                jobs.clone(),
                Arc::new(DirBlob::open(directory.path().join("blobs")).unwrap()),
                Arc::new(MemoryFrontier::cluster()),
                crate::service::WorkerRole::Http,
                None,
            )),
            llm: Arc::new(crawl4rs_core::DisabledLlm),
            token: Some("fixture-token".into()),
            audit_read_token: None,
            usage: None,
        });
        let (stop, shutdown) = watch::channel(false);
        let listen = socket.clone();
        let blue = tokio::spawn({
            let state = state.clone();
            let shutdown = shutdown.clone();
            async move { serve(&listen, state, shutdown).await }
        });
        let green_socket = directory.path().join("admit-green.sock");
        let green = tokio::spawn({
            let listen = green_socket.clone();
            async move { serve(&listen, state, shutdown).await }
        });
        timeout(Duration::from_secs(15), async {
            while !socket.exists() || !green_socket.exists() {
                sleep(Duration::from_millis(5)).await;
            }
            for (slot, path) in [("blue", &socket), ("green", &green_socket)] {
                let mut submit = connect(
                    path,
                    2,
                    "fixture-token",
                    json!({
                        "admission": {
                            "tenant": "local-rpc-test",
                            "urls": ["https://example.com/"],
                            "config": crawl4rs_core::CrawlerRunConfig::default(),
                            "idempotency_key": slot,
                        },
                        "early_result": false,
                    }),
                )
                .await;
                let (tag, payload) = read(&mut submit).await;
                assert_eq!(tag, 1, "{payload}");
                assert_eq!(payload["kind"], "created");
                let submitted_id = payload["crawl_id"].as_str().unwrap();
                assert!(jobs.get(submitted_id).await.unwrap().is_some());
            }
            let mut rejected = connect(&socket, 5, "wrong-token", json!(id)).await;
            assert_eq!(read(&mut rejected).await.0, 2);
            let mut page = connect(
                &socket,
                3,
                "fixture-token",
                json!({
                    "id":id,"wait_ms":500,"include_html":false,"early_result":false
                }),
            )
            .await;
            let (tag, payload) = read(&mut page).await;
            assert_eq!(tag, 1, "{payload}");
            assert_eq!(payload[1], false);
            let mut stream =
                connect(&socket, 4, "fixture-token", json!({"id":id,"after":cursor.seq})).await;
            let (tag, payload) = read(&mut stream).await;
            assert_eq!(tag, 1, "{payload}");
            assert_eq!(payload["events"][0]["seq"], done.seq);
            assert_eq!(read(&mut stream).await.1["terminal"], true);
            if let Some(gateway) = std::env::var_os("OXCRAWL_TEST_RPC_GATEWAY_BIN") {
                let dir = directory.path().to_owned();
                let id = id.clone();
                let status = tokio::task::spawn_blocking(move || {
                    let selector = dir.join("admit-slot");
                    let blue = dir.join("admit-blue.sock");
                    let offline_blue = dir.join("admit-blue.offline");
                    for slot in ["blue", "green", "blue"] {
                        if slot == "green" {
                            // A client ignoring the selector must fail this leg.
                            std::fs::rename(&blue, &offline_blue).unwrap();
                        }
                        std::fs::write(&selector, format!("{slot}\n")).unwrap();
                        let status = std::process::Command::new(&gateway)
                            .args(["--ignored", "--exact", "worker::local_rpc::admit_fixture::gateway_reads_admit_page_and_replays_events"])
                            .env("OXCRAWL_TEST_RPC_DIRECTORY", &dir)
                            .env("OXCRAWL_TEST_RPC_CRAWL_ID", &id)
                            .env("OXCRAWL_TEST_RPC_AFTER", cursor.seq.to_string())
                            .status()
                            .unwrap();
                        if slot == "green" {
                            std::fs::rename(&offline_blue, &blue).unwrap();
                        }
                        assert!(status.success(), "{slot} fixture failed");
                    }
                }).await;
                status.unwrap();
            }
        })
        .await
        .unwrap();
        stop.send(true).unwrap();
        blue.await.unwrap().unwrap();
        green.await.unwrap().unwrap();
    }

    async fn connect(path: &Path, op: u8, token: &str, body: Value) -> UnixStream {
        let mut socket = UnixStream::connect(path).await.unwrap();
        let body = serde_json::to_vec(&json!({"token":token,"body":body})).unwrap();
        let mut header = *b"OXRP\x01\x00\x00\x00\x00\x00";
        header[5] = op;
        header[6..].copy_from_slice(&(body.len() as u32).to_be_bytes());
        socket.write_all(&header).await.unwrap();
        socket.write_all(&body).await.unwrap();
        socket
    }

    async fn read(socket: &mut UnixStream) -> (u8, Value) {
        let mut header = [0; 10];
        socket.read_exact(&mut header).await.unwrap();
        assert_eq!(&header[..5], b"OXRP\x01");
        let mut body = vec![0; u32::from_be_bytes(header[6..].try_into().unwrap()) as usize];
        socket.read_exact(&mut body).await.unwrap();
        (header[5], serde_json::from_slice(&body).unwrap())
    }
}
