//! Private signing service. Run on dedicated EC2 capacity, never beside Chromium/workers.
use crate::service::ExecutionRequestAudit;
use base64::{Engine, engine::general_purpose::STANDARD};
use crawl4rs_control::{BlobStore, FrontierItem, JobStore, Plane, crawl_owner, with_item_lease};
use crawl4rs_core::request_signing::{RequestSigner, SigningLease, inspect_signature_base};
use crawl4rs_fetch_uring::{RingHttpIngress, RingHttpRequest};
use serde::Deserialize;
use std::{
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{sync::Mutex, task::JoinSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    signature_base: String,
    lease: Option<SigningLease>,
}

/// Probe ingress opcodes without opening regional state or signing any message.
pub async fn probe_signing_ingress() -> io::Result<()> {
    RingHttpIngress::start("127.0.0.1:0".parse().unwrap())?
        .shutdown()
        .await;
    Ok(())
}

struct Broker {
    signer: Arc<dyn RequestSigner>,
    jobs: Arc<dyn JobStore>,
    blobs: Arc<dyn BlobStore>,
    token: String,
    region: String,
    migration: bool,
    workspace_rps: u32,
    probes: Mutex<(Instant, u32)>,
    directories: Mutex<(Instant, u32)>,
}

fn response(status: u16, body: &[u8]) -> Vec<u8> {
    let mut wire = format!("HTTP/1.1 {status} {}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\nCache-Control: no-store\r\n\r\n",
        match status { 200 => "OK", 400 => "Bad Request", 401 => "Unauthorized", 404 => "Not Found", 429 => "Too Many Requests", _ => "Service Unavailable" }, body.len()).into_bytes();
    wire.extend_from_slice(body);
    wire
}

enum Input {
    Health,
    Sign(Envelope),
    Probe(Envelope),
    Bundle(Envelope),
    Directory(Envelope),
}

/// Payload and credential errors are deliberately indistinguishable in public logs/responses.
fn decode(wire: &[u8], token: &str, key_id: &str) -> Result<Input, u16> {
    let end = wire
        .windows(4)
        .position(|v| v == b"\r\n\r\n")
        .ok_or(400u16)?;
    let head = std::str::from_utf8(&wire[..end]).map_err(|_| 400u16)?;
    let mut lines = head.split("\r\n");
    let route = lines.next().ok_or(400u16)?;
    if route == "GET /health HTTP/1.1" && wire.len() == end + 4 {
        return Ok(Input::Health);
    }
    if !matches!(
        route,
        "POST /v1/sign HTTP/1.1"
            | "POST /v1/probe HTTP/1.1"
            | "POST /v1/sign-v3 HTTP/1.1"
            | "POST /v1/directory HTTP/1.1"
    ) {
        return Err(404);
    }
    let mut authorization = None;
    let mut key = None;
    let mut content_type = None;
    for line in lines {
        let (name, value) = line.split_once(':').ok_or(400u16)?;
        let slot = if name.eq_ignore_ascii_case("authorization") {
            &mut authorization
        } else if name.eq_ignore_ascii_case("oxcrawl-signing-key") {
            &mut key
        } else if name.eq_ignore_ascii_case("content-type") {
            &mut content_type
        } else {
            continue;
        };
        if slot.replace(value.trim()).is_some() {
            return Err(400);
        }
    }
    let candidate = authorization
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(401u16)?;
    if !bool::from(candidate.as_bytes().ct_eq(token.as_bytes())) {
        return Err(401);
    }
    if key != Some(key_id) || content_type != Some("application/json") {
        return Err(400);
    }
    let envelope: Envelope = serde_json::from_slice(&wire[end + 4..]).map_err(|_| 400u16)?;
    if envelope.signature_base.len() > 5464 {
        return Err(400);
    }
    Ok(match route {
        "POST /v1/sign HTTP/1.1" => Input::Sign(envelope),
        "POST /v1/sign-v3 HTTP/1.1" => Input::Bundle(envelope),
        "POST /v1/directory HTTP/1.1" => Input::Directory(envelope),
        _ => Input::Probe(envelope),
    })
}

fn lease_item(lease: SigningLease, region: &str, migration: bool) -> Result<FrontierItem, u16> {
    if lease.partition >= 256
        || uuid::Uuid::parse_str(&lease.item_id).is_err()
        || uuid::Uuid::parse_str(&lease.token).is_err()
        || !(crawl_owner(&lease.crawl_id) == Some(region)
            || (migration && uuid::Uuid::parse_str(&lease.crawl_id).is_ok()))
    {
        return Err(400);
    }
    Ok(FrontierItem {
        logical_page_id: String::new(),
        id: lease.item_id,
        crawl_id: lease.crawl_id,
        shard: lease.partition,
        lease_token: lease.token,
        tenant: String::new(),
        url: String::new(),
        host: String::new(),
        lane: String::new(),
        attempt: 0,
        redelivered: 0,
        depth: 0,
        page_execution: None,
    })
}

impl Broker {
    async fn handle(&self, wire: Vec<u8>) -> Result<Vec<u8>, u16> {
        let (token, key_id) = (self.token.clone(), self.signer.key_id().to_string());
        let input = crawl4rs_core::run_cpu(move || decode(&wire, &token, &key_id)).await?;
        let (envelope, probe, bundled, directory) = match input {
            Input::Health => return Ok(b"ok".to_vec()),
            Input::Sign(e) => (e, false, false, false),
            Input::Probe(e) => (e, true, false, false),
            Input::Bundle(e) => (e, false, true, false),
            Input::Directory(e) => (e, false, false, true),
        };
        let bytes = crawl4rs_core::run_cpu(move || {
            STANDARD
                .decode(envelope.signature_base)
                .map(|b| (b, envelope.lease))
        })
        .await
        .map_err(|_| 400u16)?;
        let (bytes, lease) = bytes;
        if directory {
            let text = std::str::from_utf8(&bytes).map_err(|_| 400u16)?;
            let created = text
                .rsplit_once(";created=")
                .and_then(|(_, s)| s.split_once(';'))
                .and_then(|(s, _)| s.parse::<u64>().ok())
                .ok_or(400u16)?;
            let now = crawl4rs_control::unix_ms() / 1000;
            let (expected, _) = crawl4rs_core::web_bot_auth::directory_base(
                self.signer.identity(),
                self.signer.public_key(),
                created,
            )
            .map_err(|_| 400u16)?;
            if lease.is_some()
                || created > now.saturating_add(5)
                || now.saturating_sub(created) > 30
                || expected.as_bytes() != bytes
            {
                return Err(400);
            }
            let mut budget = self.directories.lock().await;
            if budget.0.elapsed() >= Duration::from_secs(60) {
                *budget = (Instant::now(), 0);
            }
            if budget.1 >= 4 {
                return Err(429);
            }
            budget.1 += 1;
            drop(budget);
            return self.signer.sign(bytes).await.map_err(|_| 503);
        }
        if probe {
            if lease.is_some()
                || bytes.len() != b"oxcrawl-key-probe-v1\0".len() + 32
                || !bytes.starts_with(b"oxcrawl-key-probe-v1\0")
            {
                return Err(400);
            }
            let mut budget = self.probes.lock().await;
            if budget.0.elapsed() >= Duration::from_secs(60) {
                *budget = (Instant::now(), 0);
            }
            if budget.1 >= 4 {
                return Err(429);
            }
            budget.1 += 1;
            drop(budget);
            return self.signer.sign(bytes).await.map_err(|_| 503);
        }
        let started = Instant::now();
        let item = lease_item(lease.ok_or(400u16)?, &self.region, self.migration)?;
        let crawl_id = item.crawl_id.clone();
        let item_id = item.id.clone();
        let unavailable = |stage: &'static str| {
            tracing::warn!(
                %crawl_id,
                %item_id,
                stage,
                event = "signing_authorization_failed",
                "regional signer could not authorize request"
            );
            503u16
        };
        let (identity, key_id, copy) = (
            self.signer.identity().to_string(),
            self.signer.key_id().to_string(),
            bytes.clone(),
        );
        let now = crawl4rs_control::unix_ms() / 1000;
        let mut record =
            crawl4rs_core::run_cpu(move || inspect_signature_base(&copy, &identity, &key_id, now))
                .await
                .map_err(|_| 400u16)?;
        // Both billed profiles can use the bundle RPC. Keep the legacy v2
        // single-signature RPC, and require billing on every regional request.
        let billing = record.billing.as_ref().ok_or(403u16)?;
        if billing.revenue.is_some() && !bundled {
            return Err(403);
        }
        let parsed = Instant::now();
        with_item_lease(
            item.clone(),
            self.jobs
                .reserve_billed_request_signature(&record, self.workspace_rps),
        )
        .await
        .map_err(|error| match error {
            crawl4rs_control::ControlError::SigningBillingRejected => 403,
            crawl4rs_control::ControlError::LeaseMissing
            | crawl4rs_control::ControlError::LeaseSuperseded => unavailable("delivery_lease"),
            _ => unavailable("regional_reservation"),
        })?;
        let reserved = Instant::now();
        let sign_crawl = async {
            self.signer
                .sign(bytes.clone())
                .await
                .map_err(|_| unavailable("kms_crawl_signature"))
        };
        let sign_bot = async {
            if !bundled {
                return Ok(None);
            }
            let (copy, identity, key) = (
                bytes.clone(),
                self.signer.identity().to_string(),
                self.signer.public_key().to_vec(),
            );
            let (base, _) = crawl4rs_core::run_cpu(move || {
                crawl4rs_core::web_bot_auth::companion(&copy, &identity, &key)
            })
            .await
            .map_err(|_| 400u16)?;
            self.signer
                .sign(base)
                .await
                .map(Some)
                .map_err(|_| unavailable("kms_bot_signature"))
        };
        let audit = ExecutionRequestAudit {
            jobs: self.jobs.clone(),
            blobs: self.blobs.clone(),
            item,
            board: None,
            page_billing: tokio::sync::OnceCell::new(),
        };
        let signing = async {
            let signatures = tokio::try_join!(sign_crawl, sign_bot);
            (signatures, Instant::now())
        };
        // Both operations follow the durable signing reservation. Finish the
        // lease-fenced write even if KMS fails. Only a verified signature can
        // reach the archive and publish the final authorization.
        let ((signatures, signed), preparation) = tokio::join!(signing, audit.begin(&record));
        let (signature, bot) = signatures?;
        let preparation = preparation.map_err(|_| unavailable("authorization_audit"))?;
        let prepared = Instant::now();
        let mut headers = vec![
            ("signature-input".into(), record.signature_input.clone()),
            (
                "signature".into(),
                format!("crawl=:{}:", STANDARD.encode(&signature)),
            ),
        ];
        crawl4rs_core::request_signing::check_send_window(&headers)
            .map_err(|_| unavailable("signature_send_window"))?;
        // Verify the pinned public key before persisting or exposing a KMS response.
        let (public, sig) = (self.signer.public_key().to_vec(), signature.clone());
        let verification_base = bytes.clone();
        crawl4rs_core::run_cpu(move || {
            crawl4rs_core::request_signing::verify_raw_signature(&public, &verification_base, &sig)
        })
        .await
        .map_err(|_| unavailable("signature_verification"))?;
        let bundle = crawl4rs_core::web_bot_auth::SignatureBundle {
            crawl: signature.clone(),
            bot,
        };
        if bundled {
            let (copy, identity, key, sigs) = (
                bytes.clone(),
                self.signer.identity().to_string(),
                self.signer.public_key().to_vec(),
                bundle.clone(),
            );
            let (input, sig) = crawl4rs_core::run_cpu(move || {
                crawl4rs_core::web_bot_auth::headers(&copy, &identity, &key, &sigs)
            })
            .await
            .map_err(|_| unavailable("signature_headers"))?;
            record.signature_input = input;
            record.signature = sig;
        } else {
            record.signature = headers.pop().unwrap().1;
        }

        let verified = Instant::now();
        audit
            .archive(record, preparation)
            .await
            .map_err(|_| unavailable("authorization_audit"))?;
        let audited = Instant::now();
        tracing::info!(
            %crawl_id,
            %item_id,
            event = "regional_signing_latency",
            request_parse_us = parsed.duration_since(started).as_micros() as u64,
            billing_reservation_us = reserved.duration_since(parsed).as_micros() as u64,
            kms_us = signed.duration_since(reserved).as_micros() as u64,
            signing_and_fence_us = prepared.duration_since(reserved).as_micros() as u64,
            verification_us = verified.duration_since(prepared).as_micros() as u64,
            audit_us = audited.duration_since(verified).as_micros() as u64,
            "regional signing latency"
        );
        if bundled {
            serde_json::to_vec(&bundle).map_err(|_| unavailable("response_encoding"))
        } else {
            Ok(signature)
        }
    }
}

/// Private authenticated TLS termination is required. No public listener or URL-controlled backend.
pub async fn serve_signing_broker(bind: SocketAddr) -> io::Result<()> {
    let required = |name| {
        std::env::var(name).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "missing signing broker configuration",
            )
        })
    };
    let token = required("OXCRAWL_SIGNING_BROKER_TOKEN")?;
    let region = required("OXCRAWL_SIGNING_REGION")?;
    let migration = required("OXCRAWL_IO_POLICY")? == "migration";
    if !(43..=4096).contains(&token.len())
        || !token.bytes().all(|b| (0x21..=0x7e).contains(&b))
        || !matches!(region.as_str(), "ap-northeast-1" | "ap-southeast-1")
        || !["OXCRAWL_TIKV_PD", "CRAWL4RS_TIKV_PD"]
            .iter()
            .any(|n| std::env::var(n).is_ok_and(|v| !v.is_empty()))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid signing broker configuration",
        ));
    }
    let workspace_rps = std::env::var("OXCRAWL_SIGNING_WORKSPACE_RPS")
        .or_else(|error| match error {
            std::env::VarError::NotPresent => std::env::var("OXCRAWL_SIGNING_RPS"),
            _ => Err(error),
        })
        .or_else(|error| match error {
            std::env::VarError::NotPresent => Ok("32".into()),
            _ => Err(error),
        })
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid signing budget"))?
        .parse::<u32>()
        .ok()
        .filter(|v| (1..=128).contains(v))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid signing budget"))?;
    let engine = Arc::new(crawl4rs::UringEngine::start(1, false).await?);
    let signer = crawl4rs::configured_kms_signer(engine.clone())?;
    if !signer
        .key_id()
        .starts_with(&format!("arn:aws:kms:{region}:"))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "signer key region mismatch",
        ));
    }
    crawl4rs_core::request_signing::verify_signer_key(signer.clone())
        .await
        .map_err(|_| io::Error::other("signer startup key probe failed"))?;
    let contract =
        crawl4rs_control::ClusterContract::required_from_env().map_err(io::Error::other)?;
    if contract.region != region {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "broker cluster region mismatch",
        ));
    }
    let plane = Plane::open_regional(contract).await?;
    let broker = Arc::new(Broker {
        signer,
        jobs: plane.jobs,
        blobs: plane.blobs,
        token,
        region,
        migration,
        workspace_rps,
        probes: Mutex::new((Instant::now(), 0)),
        directories: Mutex::new((Instant::now(), 0)),
    });
    let mut ingress = RingHttpIngress::start(bind)?;
    let cleanup_jobs = broker.jobs.clone();
    let cleanup = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let operation = cleanup_jobs.prune_expired_request_signatures();
            if !matches!(
                tokio::time::timeout(Duration::from_secs(5), operation).await,
                Ok(Ok(()))
            ) {
                tracing::warn!("expired signing identity cleanup will retry");
            }
        }
    });
    let mut handlers = JoinSet::new();
    let mut termination =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    loop {
        tokio::select! {
            _ = &mut interrupt => break,
            _ = termination.recv() => break,
            Some(_) = handlers.join_next(), if !handlers.is_empty() => {},
            Some(RingHttpRequest { wire, reply }) = ingress.requests.recv(), if handlers.len() < 8 => {
                let broker = broker.clone();
                handlers.spawn(async move {
                    let result = tokio::time::timeout(Duration::from_secs(8), broker.handle(wire)).await;
                    let wire = match result {
                        Ok(Ok(body)) => response(200, &body),
                        Ok(Err(status)) => response(status, b"request rejected"),
                        Err(_) => {
                            tracing::warn!(
                                event = "signing_authorization_failed",
                                stage = "deadline",
                                "regional signing request timed out"
                            );
                            response(503, b"request rejected")
                        }
                    };
                    let _ = reply.try_send(wire);
                });
            }
        }
    }
    ingress.requests.close();
    // Finite request deadlines drain work; dropping a caller never frees ring-visible memory.
    while handlers.join_next().await.is_some() {}
    cleanup.abort();
    if let Err(error) = cleanup.await
        && !error.is_cancelled()
    {
        tracing::warn!(%error, "signing identity cleanup task stopped");
    }
    ingress.shutdown().await;
    drop(broker);
    Arc::try_unwrap(engine)
        .map_err(|_| io::Error::other("signer engine still referenced"))?
        .shutdown()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authentication_and_routes_fail_closed() {
        let token = "a".repeat(43);
        let request = |extra: &str, body: &str| {
            format!("POST /v1/sign HTTP/1.1\r\nHost: signer\r\nAuthorization: Bearer {token}\r\noxcrawl-signing-key: key\r\nContent-Type: application/json\r\n{extra}\r\n{body}").into_bytes()
        };
        let body = r#"{"signature_base":"AA==","lease":null}"#;
        assert!(decode(&request("", body), &token, "key").is_ok());
        assert!(matches!(
            decode(&request("", body), "wrong", "key"),
            Err(401)
        ));
        assert!(matches!(
            decode(&request("", body), &token, "other"),
            Err(400)
        ));
        assert!(matches!(
            decode(
                &request("Authorization: Bearer other\r\n", body),
                &token,
                "key"
            ),
            Err(400)
        ));
        assert!(matches!(
            decode(
                &request("", r#"{"signature_base":"AA==","extra":true}"#),
                &token,
                "key"
            ),
            Err(400)
        ));
        assert!(matches!(
            decode(b"GET /internal/signing HTTP/1.1\r\n\r\n", &token, "key"),
            Err(404)
        ));
    }
    #[test]
    fn lease_identity_preserves_region_and_partition() {
        let make = |region: &str| SigningLease {
            crawl_id: format!("{region}~{}", uuid::Uuid::new_v4()),
            item_id: uuid::Uuid::new_v4().to_string(),
            token: uuid::Uuid::new_v4().to_string(),
            partition: 255,
        };
        assert!(lease_item(make("ap-northeast-1"), "ap-northeast-1", false).is_ok());
        assert!(lease_item(make("ap-southeast-1"), "ap-northeast-1", true).is_err());
        let mut lease = make("ap-northeast-1");
        lease.partition = 256;
        assert!(lease_item(lease, "ap-northeast-1", true).is_err());
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn broker_persists_before_release_and_fences_stale_and_failed_archives() {
        broker_archive_fixture(false).await;
    }

    #[tokio::test]
    #[ignore = "requires disposable loopback TiKV; OXCRAWL_TEST_TIKV_PD"]
    async fn approved_source_audits_are_absent_from_the_public_origin_index_and_proof_api() {
        broker_archive_fixture(true).await;
    }

    async fn broker_archive_fixture(approved: bool) {
        use crawl4rs_control::{ControlError, CrawlHeader, Frontier, TikvStore};
        use crawl4rs_core::{CrawlError, FetchRequest, request_signing::*};
        use std::sync::{
            Mutex as StdMutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        };
        struct Signer {
            key: Ed25519Signer,
            bases: StdMutex<Vec<Vec<u8>>>,
            calls: AtomicUsize,
            fail: AtomicBool,
        }
        #[async_trait::async_trait]
        impl RequestSigner for Signer {
            fn key_id(&self) -> &str {
                self.key.key_id()
            }
            fn identity(&self) -> &str {
                self.key.identity()
            }
            fn public_key(&self) -> &[u8] {
                self.key.public_key()
            }
            async fn sign(&self, bytes: Vec<u8>) -> Result<Vec<u8>, CrawlError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.fail.load(Ordering::SeqCst) {
                    return Err(CrawlError::fetch("fixture signer unavailable"));
                }
                self.bases.lock().unwrap().push(bytes.clone());
                self.key.sign(bytes).await
            }
        }
        struct NoAudit(
            crawl4rs_core::publisher_billing::BillingBudget,
            crawl4rs_core::publisher_billing::PageBilling,
        );
        #[async_trait::async_trait]
        impl RequestAudit for NoAudit {
            async fn billing_for(
                &self,
                url: &str,
                resource: bool,
            ) -> Result<Option<crawl4rs_core::publisher_billing::BillingAuthorization>, CrawlError>
            {
                self.0.authorize(&self.1, url, resource).map(Some)
            }
            async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        #[derive(Default)]
        struct Blobs {
            fail: AtomicBool,
            pause: AtomicBool,
            reached: tokio::sync::Notify,
            resume: tokio::sync::Notify,
            records: StdMutex<Vec<(String, Vec<u8>)>>,
        }
        #[async_trait::async_trait]
        impl BlobStore for Blobs {
            async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), ControlError> {
                if self.fail.load(Ordering::SeqCst) {
                    return Err(ControlError::msg("fixture archive failure"));
                }
                if self.pause.load(Ordering::SeqCst) {
                    self.reached.notify_one();
                    self.resume.notified().await;
                }
                self.records
                    .lock()
                    .unwrap()
                    .push((key.into(), bytes.to_vec()));
                Ok(())
            }
            async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, ControlError> {
                Ok(self
                    .records
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(stored_key, _)| stored_key == key)
                    .map(|(_, bytes)| bytes.clone()))
            }
            async fn delete(&self, _: &str) -> Result<(), ControlError> {
                unreachable!()
            }
            async fn list_after(
                &self,
                prefix: &str,
                after: &str,
                limit: usize,
            ) -> Result<Vec<String>, ControlError> {
                let mut keys: Vec<_> = self
                    .records
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(key, _)| key)
                    .filter(|key| key.starts_with(prefix) && key.as_str() > after)
                    .cloned()
                    .collect();
                keys.sort_unstable();
                keys.truncate(limit);
                Ok(keys)
            }
        }
        let pd = std::env::var("OXCRAWL_TEST_TIKV_PD").expect("isolated fixture PD");
        assert!(pd.starts_with("127.0.0.1:"));
        let store = Arc::new(TikvStore::connect(&pd).await.unwrap());
        let crawl_id = format!("ap-northeast-1~{}", uuid::Uuid::new_v4());
        let budget = crawl4rs_core::publisher_billing::BillingBudget {
            credit_contract: None,
            reservation: uuid::Uuid::new_v4().to_string(),
            entrypoint: "fetch".into(),
            monthly: 0,
            purchased: 0,
            bonus: 1,
            prices: vec![],
        };
        let mut payload = serde_json::json!({"config":{"billing":budget}});
        if approved {
            payload["approved_policy_fingerprint"] = serde_json::json!("a".repeat(64));
            payload["operation"] = serde_json::json!({"PolicyBound":{"operation":null}});
        }
        store
            .insert(&CrawlHeader {
                id: crawl_id.clone(),
                tenant: "broker-test".into(),
                status: "running".into(),
                idempotency_key: None,
                webhook_url: None,
                payload_json: payload.to_string(),
                created_at: 0,
                webhook_result: None,
            })
            .await
            .unwrap();
        let host = format!("{}.example", uuid::Uuid::new_v4());
        let origin = format!("https://{host}");
        let item = FrontierItem {
            logical_page_id: String::new(),
            id: uuid::Uuid::new_v4().to_string(),
            crawl_id: crawl_id.clone(),
            shard: crawl4rs_control::partition_of(&host),
            host,
            url: format!("{origin}/"),
            tenant: "broker-test".into(),
            lease_token: String::new(),
            attempt: 0,
            depth: 0,
            redelivered: 0,
            lane: "http".into(),
            page_execution: None,
        };
        store.enqueue(item.clone()).await.unwrap();
        let first = store
            .pull(&[item.shard], "http", 1)
            .await
            .unwrap()
            .remove(0);
        let signer = Arc::new(Signer {
            key: Ed25519Signer::from_seed(
                &[37; 32],
                "broker-fixture-key".into(),
                "https://crawler.example/".into(),
            )
            .unwrap(),
            bases: StdMutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        });
        let blobs = Arc::new(Blobs::default());
        let broker = Broker {
            signer: signer.clone(),
            jobs: store.clone(),
            blobs: blobs.clone(),
            token: "t".repeat(43),
            region: "ap-northeast-1".into(),
            migration: true,
            workspace_rps: 32,
            probes: Mutex::new((Instant::now(), 0)),
            directories: Mutex::new((Instant::now(), 0)),
        };
        let context = SigningContext {
            signer: signer.clone(),
            audit: Arc::new(NoAudit(
                budget,
                crawl4rs_control::with_item_lease(first.clone(), store.page_billing(&first.id))
                    .await
                    .unwrap()
                    .unwrap(),
            )),
        };
        let target = if approved {
            "/must-not-persist"
        } else {
            "/private?token=must-not-persist"
        };
        let request = FetchRequest {
            url: format!("{origin}{target}"),
            ..Default::default()
        };
        let wire_on = |profile: &str, bytes: Vec<u8>, item: &FrontierItem| {
            let payload = serde_json::to_vec(&serde_json::json!({"signature_base":STANDARD.encode(bytes), "lease":SigningLease {
                crawl_id:item.crawl_id.clone(), item_id:item.id.clone(), partition:item.shard, token:item.lease_token.clone(),
            }})).unwrap();
            let mut wire = format!("POST /v1/{profile} HTTP/1.1\r\nHost: broker\r\nContent-Type: application/json\r\nAuthorization: Bearer {}\r\noxcrawl-signing-key: {}\r\nContent-Length: {}\r\n\r\n",broker.token,signer.key_id(),payload.len()).into_bytes();
            wire.extend(payload);
            wire
        };
        let wire = |bytes, item: &FrontierItem| wire_on("sign-v3", bytes, item);
        let last_crawl_base = || {
            let bases = signer.bases.lock().unwrap();
            bases[bases.len() - 2].clone()
        };
        let prepared = context.prepare(request.clone()).await.unwrap();
        let bytes = last_crawl_base();
        let mut forged = inspect_signature_base(
            &bytes,
            signer.identity(),
            signer.key_id(),
            crawl4rs_control::unix_ms() / 1000,
        )
        .unwrap();
        forged.billing.as_mut().unwrap().page.page_id = "wrong-page".into();
        assert!(matches!(
            with_item_lease(
                first.clone(),
                store.reserve_billed_request_signature(&forged, 32),
            )
            .await,
            Err(ControlError::SigningBillingRejected)
        ));
        // Rejecting billing must leave the identity available for the real request.
        let before = signer.calls.load(Ordering::SeqCst);
        let response = broker.handle(wire(bytes.clone(), &first)).await.unwrap();
        assert_eq!(signer.calls.load(Ordering::SeqCst), before + 2);
        let bundle = serde_json::from_slice(&response).unwrap();
        let (input, signature) = crawl4rs_core::web_bot_auth::headers(
            &bytes,
            signer.identity(),
            signer.public_key(),
            &bundle,
        )
        .unwrap();
        assert!(
            prepared
                .headers
                .contains(&("signature-input".into(), input.clone()))
        );
        assert!(
            prepared
                .headers
                .contains(&("signature".into(), signature.clone()))
        );
        let evidence: serde_json::Value = {
            let stored = blobs.records.lock().unwrap();
            assert_eq!(stored.len(), 1);
            assert!(!String::from_utf8_lossy(&stored[0].1).contains("must-not-persist"));
            serde_json::from_slice(&stored[0].1).unwrap()
        };
        assert_eq!(evidence["authorization"]["signature_input"], input);
        assert_eq!(evidence["authorization"]["signature"], signature);
        let profile = if approved {
            PRIVATE_AUDIT_PROFILE
        } else {
            "oxcrawl-audit-v1"
        };
        assert_eq!(evidence["profile"], profile);
        let registry = store.public_crawl_origins("", 100).await.unwrap();
        let public_origins = registry["origins"].as_array().unwrap();
        assert_eq!(
            public_origins.iter().any(|value| value == &origin),
            !approved
        );
        let proof = crate::audit_anchor::public_request_proof(
            store.as_ref(),
            blobs.as_ref(),
            evidence["authorization"]["request_id"].as_str().unwrap(),
            evidence["authorization"]["created"].as_u64().unwrap(),
        )
        .await;
        assert_eq!(proof.is_ok(), !approved);
        let created = evidence["authorization"]["created"].as_u64().unwrap();
        for include_private in [false, true] {
            let search = crate::audit_anchor::search_audits(
                blobs.as_ref(),
                request.url.clone(),
                created,
                created,
                String::new(),
                include_private,
            )
            .await
            .unwrap();
            assert_eq!(
                search["matches"].as_array().unwrap().len(),
                usize::from(!approved || include_private)
            );
        }
        struct IdentityOnly;
        #[async_trait::async_trait]
        impl RequestAudit for IdentityOnly {
            async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        SigningContext {
            signer: signer.clone(),
            audit: Arc::new(IdentityOnly),
        }
        .prepare(request.clone())
        .await
        .unwrap();
        let old_base = last_crawl_base();
        let old_calls = signer.calls.load(Ordering::SeqCst);
        assert_eq!(
            broker.handle(wire(old_base, &first)).await.unwrap_err(),
            403
        );
        assert_eq!(
            signer.calls.load(Ordering::SeqCst),
            old_calls,
            "v1 identity evidence cannot issue a new authorization"
        );
        let before = signer.calls.load(Ordering::SeqCst);
        assert!(broker.handle(wire(bytes.clone(), &first)).await.is_err());
        assert_eq!(
            signer.calls.load(Ordering::SeqCst),
            before,
            "replay rejected before KMS"
        );
        let mut retry = first.clone();
        retry.attempt += 1;
        store.enqueue(retry).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let second = store
            .pull(&[item.shard], "http", 1)
            .await
            .unwrap()
            .remove(0);
        context.prepare(request.clone()).await.unwrap();
        let bytes = last_crawl_base();
        let before = signer.calls.load(Ordering::SeqCst);
        assert!(broker.handle(wire(bytes.clone(), &first)).await.is_err());
        assert_eq!(
            signer.calls.load(Ordering::SeqCst),
            before,
            "stale token rejected before KMS"
        );
        signer.fail.store(true, Ordering::SeqCst);
        assert!(matches!(
            broker.handle(wire(bytes, &second)).await,
            Err(503)
        ));
        assert_eq!(blobs.records.lock().unwrap().len(), 1);
        signer.fail.store(false, Ordering::SeqCst);
        context.prepare(request.clone()).await.unwrap();
        let bytes = last_crawl_base();
        blobs.fail.store(true, Ordering::SeqCst);
        assert!(
            broker.handle(wire(bytes, &second)).await.is_err(),
            "archive failure must not return signature"
        );
        let events = store.events_after(&crawl_id, 0).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| e.kind == "request_authorized")
                .count(),
            1
        );
        // Lose ownership after KMS and during archive upload: no signature or event escapes.
        blobs.fail.store(false, Ordering::SeqCst);
        blobs.pause.store(true, Ordering::SeqCst);
        context.prepare(request.clone()).await.unwrap();
        let bytes = last_crawl_base();
        let issuing = broker.handle(wire(bytes, &second));
        let replace_delivery = async {
            blobs.reached.notified().await;
            let mut retry = second.clone();
            retry.attempt += 1;
            store.enqueue(retry).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1100)).await;
            let third = store
                .pull(&[item.shard], "http", 1)
                .await
                .unwrap()
                .remove(0);
            blobs.resume.notify_one();
            third
        };
        let (result, third) = tokio::join!(issuing, replace_delivery);
        assert!(
            result.is_err(),
            "lease lost during archive must block signature release"
        );
        let events = store.events_after(&crawl_id, 0).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|e| e.kind == "request_authorized")
                .count(),
            1
        );
        blobs.pause.store(false, Ordering::SeqCst);
        context.prepare(request).await.unwrap();
        let bytes = last_crawl_base();
        let legacy = broker
            .handle(wire_on("sign", bytes.clone(), &third))
            .await
            .unwrap();
        verify_raw_signature(signer.public_key(), &bytes, &legacy).unwrap();
        store.ack_item(&third).await.unwrap();
        store.delete_crawl(&crawl_id).await.unwrap();
    }
}
