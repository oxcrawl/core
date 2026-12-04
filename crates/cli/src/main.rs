//! One image, two roles. `OXCRAWL_ROLE=admit` writes the frontier.
//! `OXCRAWL_ROLE=fetch` claims partitions and runs pages. Callers use the gateway.

use clap::{Parser, Subcommand};
use crawl4rs::{Crawler, Options, llm_from_env};
use crawl4rs_control::Plane;
use crawl4rs_server::{
    CrawlService, ProcessRole, TenantUsage, WorkerRole, WorkerState, new_replica_id,
    process_role_from_env, serve, serve_health, worker_role_from_env,
};
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "oxcrawl-worker",
    about = "Crawl worker. Public calls go to crawl4rs-gateway."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve scoped S3 credentials on Tokyo native Core loopback.
    NativeS3Credentials,
    /// Probe the isolated broker ingress opcodes without credentials, KMS or regional state.
    ProbeSigningIo,
    /// Private isolated KMS broker; run only on dedicated signer capacity behind TLS.
    SigningBroker {
        #[arg(long, default_value = "0.0.0.0:8090")]
        bind: std::net::SocketAddr,
    },
    /// Test KMS signing and public-key pinning without crawling or opening the frontier.
    ProbeSigning,
    /// Probe mandatory ring capabilities inside this container without starting a worker.
    ProbeIo {
        #[arg(long)]
        sqpoll: bool,
    },
    /// Check the worker readiness endpoint using an io_uring HTTP request.
    Health {
        #[arg(long, default_value = "http://127.0.0.1:8081/ready")]
        url: String,
    },
    /// Read the active approved-source fingerprint on this worker's loopback interface.
    ProbeSourcePolicy {
        #[arg(long, default_value = "127.0.0.1:8081")]
        address: std::net::SocketAddr,
        /// Compare with the policy fingerprint from the reviewed release record.
        #[arg(long)]
        expected: Option<String>,
    },
    /// Compute the approved-source fingerprint from reviewed environment configuration.
    SourcePolicyFingerprint,
    /// Admit replicas serve the internal API. Fetch replicas only drain the frontier.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8081")]
        bind: String,
    },
}

struct ForgetUsage(Arc<dyn crawl4rs_control::UsageLedger>);

#[async_trait::async_trait]
impl TenantUsage for ForgetUsage {
    async fn forget(&self, tenant: &str) -> Result<(), String> {
        self.0
            .delete_tenant(tenant)
            .await
            .map_err(|err| err.to_string())
    }
}

#[tokio::main]
async fn main() {
    let command = Cli::parse().cmd;
    if matches!(command, Cmd::SourcePolicyFingerprint) {
        let result = Crawler::idle_for_admission()
            .map_err(|_| "Invalid approved-source policy configuration")
            .and_then(|crawler| {
                crawler
                    .pipeline()
                    .approved_policy_fingerprint()
                    .ok_or("Source policy fingerprint requires OXCRAWL_APPROVED_SOURCES")
            });
        match result {
            Ok(fingerprint) => println!("{fingerprint}"),
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(1);
            }
        }
        return;
    }
    if let Cmd::ProbeSigningIo = &command {
        match crawl4rs_server::probe_signing_ingress().await {
            Ok(()) => println!(
                "{}",
                serde_json::json!({"scope":"signing ingress io_uring capabilities only", "verified":true, "third_party_io_certified":false})
            ),
            Err(error) => {
                eprintln!("signing ingress mandatory capability failure: {error}");
                std::process::exit(1);
            }
        }
        return;
    }
    if let Cmd::ProbeIo { sqpoll } = &command {
        crawl4rs::initialize_memory_monitor()
            .await
            .expect("memory sampler io_uring probe");
        let engine = crawl4rs::UringEngine::start(1, *sqpoll)
            .await
            .expect("io_uring probe");
        let role = process_role_from_env().expect("worker process role");
        let browser_startup_probed =
            role != ProcessRole::Admit && configured_worker_role(role) != WorkerRole::Http;
        if browser_startup_probed {
            crawl4rs::probe_browser_startup().expect("Chromium startup io_uring probe");
        }
        crawl4rs_server::probe_worker_ingress(&engine)
            .await
            .expect("worker HTTP ingress io_uring probe");
        let capabilities = engine.capabilities().to_vec();
        engine.shutdown().await.expect("ring shutdown");
        println!(
            "{}",
            serde_json::json!({"scope": "ring capability probe only", "memory_sampler_ready": true, "memory_sampling_backend": "io_uring", "worker_ingress_roundtrip": true, "browser_startup_probed": browser_startup_probed, "io_policy_scope": "core_owned_io", "third_party_io_certified": false, "capabilities": capabilities, "strict_process_ready": crawl4rs::validate_io_policy("strict").is_ok()})
        );
        return;
    }
    if let Cmd::ProbeSigning = &command {
        let engine = Arc::new(
            crawl4rs::UringEngine::start(1, false)
                .await
                .expect("signer probe ring"),
        );
        let result = crawl4rs::probe_configured_signer(engine.clone()).await;
        Arc::try_unwrap(engine)
            .ok()
            .expect("probe released transport")
            .shutdown()
            .await
            .expect("signer probe shutdown");
        match result {
            Ok(report) => println!("{report}"),
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(1);
            }
        }
        return;
    }
    let io_policy = std::env::var("OXCRAWL_IO_POLICY").unwrap_or_else(|_| "strict".into());
    if let Err(error) = crawl4rs::validate_io_policy(&io_policy) {
        eprintln!("{error}");
        std::process::exit(2);
    }
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,crawl4rs_server=info,crawl4rs_core=info".into()),
        )
        .init();
    if let Cmd::NativeS3Credentials = command {
        let result = match crawl4rs::initialize_cpu() {
            Ok(()) => crawl4rs_server::serve_native_s3_credentials().await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            eprintln!("native S3 credentials service: {error}");
            std::process::exit(1);
        }
        return;
    }
    if let Cmd::SigningBroker { bind } = command {
        crawl4rs::initialize_cpu().expect("signer CPU executor startup");
        if let Err(error) = crawl4rs_server::serve_signing_broker(bind).await {
            eprintln!("signing broker startup/service failure: {error}");
            std::process::exit(1);
        }
        return;
    }
    let bind = match command {
        Cmd::Serve { bind } => bind,
        Cmd::Health { url } => {
            use crawl4rs::Fetcher;
            let engine = crawl4rs::UringEngine::start(1, false)
                .await
                .expect("health ring");
            let result = engine
                .fetch(crawl4rs::FetchRequest {
                    url,
                    follow_redirects: false,
                    timeout: std::time::Duration::from_secs(2),
                    ..Default::default()
                })
                .await;
            engine.shutdown().await.expect("health ring shutdown");
            std::process::exit(if result.is_ok_and(|page| page.status == 200) {
                0
            } else {
                1
            });
        }
        Cmd::ProbeSourcePolicy { address, expected } => {
            match probe_source_policy(address, expected.as_deref()).await {
                Ok(fingerprint) => println!(
                    "{}",
                    serde_json::json!({"mode": "approved_sources", "fingerprint": fingerprint})
                ),
                Err(error) => {
                    eprintln!("{error}");
                    std::process::exit(1);
                }
            }
            return;
        }
        Cmd::ProbeIo { .. }
        | Cmd::ProbeSigning
        | Cmd::NativeS3Credentials
        | Cmd::SigningBroker { .. }
        | Cmd::SourcePolicyFingerprint
        | Cmd::ProbeSigningIo => unreachable!(),
    };
    crawl4rs::initialize_cpu().expect("worker CPU executor startup");
    let token = env("INTERNAL_TOKEN").ok().filter(|value| !value.is_empty());
    if token.is_none() && !is_loopback(&bind) {
        eprintln!("set OXCRAWL_INTERNAL_TOKEN before binding the worker outside localhost");
        std::process::exit(1);
    }
    let role = process_role_from_env().expect("worker process role");
    let worker_role = configured_worker_role(role);
    let standby_variable = match role {
        ProcessRole::Admit => "OXCRAWL_ADMIT_STANDBY",
        ProcessRole::Fetch => "OXCRAWL_FETCH_STANDBY",
    };
    let activation = match std::env::var(standby_variable).as_deref() {
        Ok("1") => Some(
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined2())
                .expect("standby activation signal registration"),
        ),
        Ok("0") | Err(std::env::VarError::NotPresent) => None,
        _ => {
            eprintln!("{standby_variable} must be 0 or 1");
            std::process::exit(2);
        }
    };
    let expected_source_policy = match std::env::var("OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT") {
        Ok(value) if valid_policy_fingerprint(&value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        _ => {
            eprintln!(
                "OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT requires a lowercase SHA-256 hex digest"
            );
            std::process::exit(1);
        }
    };
    let contract =
        crawl4rs_control::ClusterContract::required_from_env().expect("regional contract");
    let region = contract.region.clone();
    let origin_rate = if role == ProcessRole::Fetch {
        if env("ORIGIN_BURST").is_ok_and(|burst| burst != "2") {
            panic!("regional fetch requires shared origin admission (OXCRAWL_ORIGIN_BURST=2)");
        }
        let rate: u32 = env("ORIGIN_RPS_MILLI")
            .expect("explicit regional origin allocation required")
            .parse()
            .expect("origin milli-rps integer");
        let ceiling = Options::default().per_host_rps.min(1.0);
        if !ceiling.is_finite() || rate == 0 || f64::from(rate) > ceiling * 1000.0 {
            panic!("invalid regional origin allocation");
        }
        Some(rate)
    } else {
        None
    };
    let (crawler, admission_transport) = if role == ProcessRole::Admit {
        let transport = crawl4rs::UringEngine::start(1, false)
            .await
            .expect("admission ring capabilities");
        (
            Crawler::idle_for_admission().expect("admission source policy"),
            Some(Arc::new(transport)),
        )
    } else {
        let mut opts = Options::default();
        opts.require_request_signing = true;
        opts.local_browser = worker_role == WorkerRole::Browser;
        (
            Crawler::bootstrap_async(opts).await.expect("bootstrap"),
            None,
        )
    };
    if let Some(expected) = expected_source_policy.as_deref()
        && crawler.pipeline().approved_policy_fingerprint().as_deref() != Some(expected)
    {
        eprintln!("Worker approved-source policy does not match the reviewed fingerprint");
        std::process::exit(1);
    }
    let plane = Plane::open_regional(contract)
        .await
        .expect("regional control plane");
    if let Some(rate) = origin_rate {
        plane
            .jobs
            .validate_origin_budget(rate)
            .await
            .expect("regional origin allocation");
        let limiter = crawl4rs_server::RegionalOriginLimiter::new(plane.jobs.clone(), rate)
            .expect("origin allocation bound");
        crawler
            .pipeline()
            .host_pace
            .set_regional_limiter(Arc::new(limiter))
            .expect("origin limiter installation");
    }
    if worker_role == WorkerRole::Browser && role != ProcessRole::Admit {
        if let Err(err) = crawler.warm_browser().await {
            eprintln!("browser warmup failed: {err}");
            std::process::exit(1);
        }
    }
    let request_archive = match env("REQUEST_AUDIT_BUCKET") {
        Ok(bucket) => Some(Arc::new(
            crawl4rs_control::S3Blob::from_regional_audit_env(&bucket, &region)
                .expect("regional request audit archive"),
        ) as Arc<dyn crawl4rs_control::BlobStore>),
        Err(_) if crawler.signing_key_document().is_some() => {
            panic!("signed workers require OXCRAWL_REQUEST_AUDIT_BUCKET")
        }
        Err(_) => None,
    };
    let auxiliary: Arc<dyn crawl4rs::Fetcher> = match admission_transport {
        Some(transport) => transport,
        None => crawler.auxiliary_fetcher(),
    };
    let llm: Arc<dyn crawl4rs::LlmClient> = if crawler.pipeline().approved_sources.is_some() {
        Arc::new(crawl4rs::DisabledLlm)
    } else {
        llm_from_env(auxiliary.clone())
    };
    let frontier = Arc::clone(&plane.frontier);
    let mut service = CrawlService::new(
        Arc::new(crawler),
        plane.jobs,
        plane.blobs,
        Arc::clone(&frontier),
        worker_role,
        env("WEBHOOK_SECRET").ok(),
    );
    if let Some(archive) = &request_archive {
        service.set_request_archive(archive.clone());
    }
    let usage = Arc::new(ForgetUsage(plane.ledger));
    service.set_max_age(crawl_max_age());
    service.set_board_token(token.clone());
    let service = Arc::new(service);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(watch_shutdown(shutdown_tx.clone()));
    let anchor_archive = match env("AUDIT_ANCHOR").as_deref() {
        Ok("1") => Some(request_archive.expect("audit anchor requires regional request archive")),
        Ok("0") | Err(std::env::VarError::NotPresent) => None,
        _ => panic!("OXCRAWL_AUDIT_ANCHOR must be 0 or 1"),
    };
    let background = {
        let service = Arc::clone(&service);
        let mut shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Some(mut activation) = activation {
                if !wait_for_activation(activation.recv(), &mut shutdown).await {
                    return;
                }
            }
            let anchor = anchor_archive.map(|archive| {
                crawl4rs_server::spawn_audit_anchor(
                    service.jobs.clone(),
                    archive,
                    auxiliary,
                    shutdown.clone(),
                )
            });
            match role {
                ProcessRole::Admit => service.expire_projections(shutdown).await,
                ProcessRole::Fetch => service.drain_frontier(new_replica_id(), shutdown).await,
            }
            if let Some(anchor) = anchor {
                if let Err(error) = anchor.await {
                    eprintln!("Audit anchor task failed: {error}");
                }
            }
        })
    };
    let served = if role == ProcessRole::Fetch {
        let _token = token;
        serve_health(&bind, service, shutdown_rx).await
    } else {
        let state = WorkerState {
            service,
            llm,
            token,
            audit_read_token: env("AUDIT_READ_TOKEN").ok(),
            usage: Some(usage),
        };
        serve(&bind, state, shutdown_rx).await
    };
    let _ = shutdown_tx.send(true);
    if let Err(error) = background.await {
        eprintln!("Worker background task failed: {error}");
    }
    served.expect(if role == ProcessRole::Fetch {
        "fetch health"
    } else {
        "worker"
    });
}

fn valid_policy_fingerprint(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

async fn probe_source_policy(
    address: std::net::SocketAddr,
    expected: Option<&str>,
) -> Result<String, &'static str> {
    use crawl4rs::Fetcher;

    if !address.ip().is_loopback() {
        return Err("Source policy probe requires a loopback address");
    }
    if expected.is_some_and(|value| !valid_policy_fingerprint(value)) {
        return Err("Expected source policy fingerprint must be a lowercase SHA-256 hex digest");
    }
    let token = env("INTERNAL_TOKEN")
        .ok()
        .filter(|token| !token.is_empty())
        .ok_or("Source policy probe requires OXCRAWL_INTERNAL_TOKEN")?;
    let engine = crawl4rs::UringEngine::start(1, false)
        .await
        .map_err(|_| "Source policy probe could not start its io_uring transport")?;
    let result = engine
        .fetch(crawl4rs::FetchRequest {
            url: format!("http://{address}/internal/source-policy"),
            headers: vec![
                ("x-internal-token".into(), token),
                ("accept-encoding".into(), "identity".into()),
            ],
            follow_redirects: false,
            timeout: std::time::Duration::from_secs(2),
            identity_body_limit: Some(4096),
            ..Default::default()
        })
        .await;
    engine
        .shutdown()
        .await
        .map_err(|_| "Source policy probe could not shut down its io_uring transport")?;
    let page = result.map_err(|_| "Source policy probe could not reach the worker")?;
    if page.status != 200
        || page.truncated
        || !page.header("cache-control").is_some_and(|value| {
            value
                .split(',')
                .any(|directive| directive.trim().eq_ignore_ascii_case("no-store"))
        })
    {
        return Err("Source policy probe did not receive a protected policy report");
    }
    let report: serde_json::Value = serde_json::from_slice(&page.body)
        .map_err(|_| "Source policy probe received an invalid report")?;
    if report["mode"].as_str() != Some("approved_sources") {
        return Err("Worker is not running in approved-source mode");
    }
    let fingerprint = report["fingerprint"]
        .as_str()
        .filter(|value| valid_policy_fingerprint(value))
        .ok_or("Worker did not report an approved-source policy fingerprint")?;
    if expected.is_some_and(|value| value != fingerprint) {
        return Err("Worker approved-source fingerprint differs from the reviewed release");
    }
    Ok(fingerprint.to_owned())
}

/// `OXCRAWL_CRAWL_MAX_AGE_SECS`: a crawl still running after this long is failed. Defaults to
/// a day; 0 turns the limit off.
fn crawl_max_age() -> std::time::Duration {
    let secs = env("CRAWL_MAX_AGE_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(86_400);
    std::time::Duration::from_secs(secs)
}

/// OXCRAWL_* is canonical. The legacy name keeps rolling upgrades and existing
/// deployments working until operators migrate their environment configuration.
fn env(suffix: &str) -> Result<String, std::env::VarError> {
    std::env::var(format!("OXCRAWL_{suffix}"))
        .or_else(|_| std::env::var(format!("CRAWL4RS_{suffix}")))
}

// A pending shutdown takes precedence over a concurrently delivered activation.
async fn wait_for_activation(
    activation: impl std::future::Future<Output = Option<()>>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        biased;
        _ = shutdown.changed() => false,
        signal = activation => {
            if signal.is_none() {
                eprintln!("Standby activation signal stream closed");
            }
            signal.is_some()
        }
    }
}

async fn watch_shutdown(tx: tokio::sync::watch::Sender<bool>) {
    let term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    match term {
        Ok(mut term) => {
            tokio::select! {
                _ = term.recv() => {}
                _ = &mut ctrl_c => {}
            }
        }
        Err(_) => {
            let _ = ctrl_c.await;
        }
    }
    let _ = tx.send(true);
}

fn configured_worker_role(role: ProcessRole) -> WorkerRole {
    match role {
        ProcessRole::Admit => WorkerRole::Http,
        ProcessRole::Fetch => worker_role_from_env().expect("fetch lane"),
    }
}

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

#[cfg(test)]
mod standby_tests {
    use super::wait_for_activation;
    use std::future::{pending, ready};
    use tokio::sync::{oneshot, watch};

    #[tokio::test]
    async fn standby_only_activates_after_signal() {
        let (_stop, mut shutdown) = watch::channel(false);
        let (activate, signal) = oneshot::channel();
        let mut waiting = std::pin::pin!(wait_for_activation(
            async { signal.await.ok() },
            &mut shutdown,
        ));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("Worker activated without a signal"),
            _ = ready(()) => {}
        }
        activate.send(()).unwrap();
        assert!(waiting.await);
    }

    #[tokio::test]
    async fn shutdown_prevents_activation_even_if_signal_is_ready() {
        let (stop, mut shutdown) = watch::channel(false);
        stop.send(true).unwrap();
        assert!(!wait_for_activation(ready(Some(())), &mut shutdown).await);
        shutdown.borrow_and_update();
        assert!(!wait_for_activation(pending(), &mut shutdown).await);
    }
}
