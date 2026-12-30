//! One image, two roles. `OXCRAWL_ROLE=admit` writes the frontier.
//! `OXCRAWL_ROLE=fetch` claims partitions and runs pages. Callers use the gateway.

use clap::{Parser, Subcommand};
use oxcrawl::{Crawler, Options, llm_from_env};
use oxcrawl_control::Plane;
use oxcrawl_server::{
    CrawlService, ProcessRole, TenantUsage, WorkerRole, WorkerState, new_replica_id,
    process_role_from_env, serve, serve_health, worker_role_from_env,
};
use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "oxcrawl-worker",
    about = "Regional crawl worker. Local and LAN installs use oxcrawl-local."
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

struct ForgetUsage(Arc<dyn oxcrawl_control::UsageLedger>);

#[async_trait::async_trait]
impl TenantUsage for ForgetUsage {
    async fn forget(&self, tenant: &str) -> Result<(), String> {
        self.0
            .delete_tenant(tenant)
            .await
            .map_err(|err| err.to_string())
    }
}

#[derive(Debug, thiserror::Error)]
enum CommandError {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Usage(String),
    #[error("{stage}: {source}")]
    Failed {
        stage: &'static str,
        source: Box<dyn Error + Send + Sync>,
    },
}

fn failure<E>(stage: &'static str) -> impl FnOnce(E) -> CommandError
where
    E: Into<Box<dyn Error + Send + Sync>>,
{
    move |source| CommandError::Failed {
        stage,
        source: source.into(),
    }
}

fn join_failure(stage: &'static str, error: oxcrawl_async::JoinError) -> CommandError {
    CommandError::Failed {
        stage,
        source: std::io::Error::other(error.to_string()).into(),
    }
}

#[compio::main]
async fn main() -> ExitCode {
    match run(Cli::parse().cmd).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            match error {
                CommandError::Usage(_) => ExitCode::from(2),
                _ => ExitCode::FAILURE,
            }
        }
    }
}

async fn run(command: Cmd) -> Result<(), CommandError> {
    if matches!(
        command,
        Cmd::Serve { .. }
            | Cmd::Health { .. }
            | Cmd::ProbeSourcePolicy { .. }
            | Cmd::NativeS3Credentials
            | Cmd::SigningBroker { .. }
    ) {
        let policy = match std::env::var("OXCRAWL_IO_POLICY") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => "strict".into(),
            Err(_) => {
                return Err(CommandError::Usage(
                    "OXCRAWL_IO_POLICY must be strict or migration".into(),
                ));
            }
        };
        oxcrawl::validate_io_policy(&policy)
            .map_err(|error| CommandError::Usage(error.to_string()))?;
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "warn,oxcrawl_server=info,oxcrawl_core=info".into()),
            )
            .init();
    }

    match command {
        Cmd::SourcePolicyFingerprint => {
            let crawler = Crawler::idle_for_admission().map_err(|_| {
                CommandError::Invalid("Invalid approved-source policy configuration".into())
            })?;
            let fingerprint = crawler
                .pipeline()
                .approved_policy_fingerprint()
                .ok_or_else(|| {
                    CommandError::Invalid(
                        "Source policy fingerprint requires OXCRAWL_APPROVED_SOURCES".into(),
                    )
                })?;
            println!("{fingerprint}");
        }
        Cmd::ProbeSigningIo => {
            oxcrawl_server::probe_signing_ingress()
                .await
                .map_err(failure("signing ingress mandatory capability failure"))?;
            println!(
                "{}",
                serde_json::json!({"scope":"signing ingress io_uring capabilities only", "verified":true, "third_party_io_certified":false})
            );
        }
        Cmd::ProbeIo { sqpoll } => {
            let report = probe_io(sqpoll)
                .await
                .map_err(failure("I/O capability probe failed"))?;
            println!("{report}");
        }
        Cmd::ProbeSigning => {
            let engine = Arc::new(
                oxcrawl::UringEngine::start(1, false)
                    .await
                    .map_err(failure("signer probe ring"))?,
            );
            let result = oxcrawl::probe_configured_signer(engine.clone()).await;
            Arc::try_unwrap(engine)
                .map_err(|_| {
                    CommandError::Invalid("signer probe still holds its transport".into())
                })?
                .shutdown()
                .await
                .map_err(failure("signer probe shutdown"))?;
            let report = result.map_err(|error| CommandError::Invalid(error.to_string()))?;
            println!("{report}");
        }
        Cmd::NativeS3Credentials => {
            oxcrawl::initialize_cpu()
                .map_err(failure("native S3 credentials CPU executor startup"))?;
            oxcrawl_server::serve_native_s3_credentials()
                .await
                .map_err(failure("native S3 credentials service"))?;
        }
        Cmd::SigningBroker { bind } => {
            oxcrawl::initialize_cpu().map_err(failure("signer CPU executor startup"))?;
            oxcrawl_server::serve_signing_broker(bind)
                .await
                .map_err(failure("signing broker startup/service failure"))?;
        }
        Cmd::Health { url } => check_health(url).await?,
        Cmd::ProbeSourcePolicy { address, expected } => {
            let fingerprint = probe_source_policy(address, expected.as_deref())
                .await
                .map_err(|error| CommandError::Invalid(error.into()))?;
            println!(
                "{}",
                serde_json::json!({"mode": "approved_sources", "fingerprint": fingerprint})
            );
        }
        Cmd::Serve { bind } => {
            oxcrawl_async::island::initialize();
            run_worker(bind).await?;
        }
    }
    Ok(())
}

async fn check_health(url: String) -> Result<(), CommandError> {
    use oxcrawl::Fetcher;

    let engine = oxcrawl::UringEngine::start(1, false)
        .await
        .map_err(failure("health ring"))?;
    let result = engine
        .fetch(oxcrawl::FetchRequest {
            url,
            follow_redirects: false,
            timeout: std::time::Duration::from_secs(2),
            ..Default::default()
        })
        .await;
    engine
        .shutdown()
        .await
        .map_err(failure("health ring shutdown"))?;
    let page = result.map_err(|error| {
        CommandError::Invalid(format!(
            "health request failed ({})",
            error.failure_code().as_str()
        ))
    })?;
    if page.status != 200 {
        return Err(CommandError::Invalid(format!(
            "health endpoint returned HTTP {}",
            page.status
        )));
    }
    Ok(())
}

async fn run_worker(bind: String) -> Result<(), CommandError> {
    // Bind the orchestration bridge and start the Tokio island before any
    // OXCRAWL_PIN_CORES affinity change so worker pools inherit the full mask.
    oxcrawl_async::orchestrator::bind();
    oxcrawl_async::island::initialize();
    let token = env("INTERNAL_TOKEN").ok().filter(|value| !value.is_empty());
    if token.is_none() && !is_loopback(&bind) {
        return Err(CommandError::Invalid(
            "set OXCRAWL_INTERNAL_TOKEN before binding the worker outside localhost".into(),
        ));
    }
    let role = process_role_from_env().map_err(failure("worker process role"))?;
    let worker_role = match role {
        ProcessRole::Admit => WorkerRole::Http,
        ProcessRole::Fetch => worker_role_from_env().map_err(failure("fetch lane"))?,
    };
    let standby_variable = match role {
        ProcessRole::Admit => "OXCRAWL_ADMIT_STANDBY",
        ProcessRole::Fetch => "OXCRAWL_FETCH_STANDBY",
    };
    let activation = match std::env::var(standby_variable).as_deref() {
        Ok("1") => Some(oxcrawl_async::signal::unix::signal(
            oxcrawl_async::signal::unix::SignalKind::user_defined2(),
        )), // registers immediately via Signal::watch
        Ok("0") | Err(std::env::VarError::NotPresent) => None,
        _ => {
            return Err(CommandError::Usage(format!(
                "{standby_variable} must be 0 or 1"
            )));
        }
    };
    let expected_source_policy = match std::env::var("OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT") {
        Ok(value) if valid_policy_fingerprint(&value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        _ => {
            return Err(CommandError::Invalid(
                "OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT requires a lowercase SHA-256 hex digest".into(),
            ));
        }
    };
    let contract = oxcrawl_control::ClusterContract::required_from_env()
        .map_err(failure("regional contract"))?;
    let region = contract.region.clone();
    let allow_unsigned_robots = match env("UNSIGNED_ROBOTS").as_deref() {
        Ok("1") | Err(std::env::VarError::NotPresent) => true,
        Ok("0") => false,
        _ => {
            return Err(CommandError::Invalid(
                "OXCRAWL_UNSIGNED_ROBOTS must be 0 or 1".into(),
            ));
        }
    };
    let unsigned_robots =
        allow_unsigned_robots && role == ProcessRole::Fetch && expected_source_policy.is_none();
    let options = Options {
        require_request_signing: true,
        local_browser: worker_role == WorkerRole::Browser,
        ..Default::default()
    };
    let origin_rate = if role == ProcessRole::Fetch {
        match env("ORIGIN_BURST").as_deref() {
            Ok("2") | Err(std::env::VarError::NotPresent) => {}
            _ => {
                return Err(CommandError::Invalid(
                    "regional fetch requires shared origin admission (OXCRAWL_ORIGIN_BURST=2)"
                        .into(),
                ));
            }
        }
        let rate: u32 = env("ORIGIN_RPS_MILLI")
            .map_err(failure("explicit regional origin allocation required"))?
            .parse()
            .map_err(failure("origin milli-rps integer"))?;
        let ceiling = options.per_host_rps.min(1.0);
        if !options.per_host_rps.is_finite() || rate == 0 || f64::from(rate) > ceiling * 1000.0 {
            return Err(CommandError::Invalid(
                "invalid regional origin allocation".into(),
            ));
        }
        Some(rate)
    } else {
        None
    };
    let anchor_enabled = match env("AUDIT_ANCHOR").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => {
            return Err(CommandError::Usage(
                "OXCRAWL_AUDIT_ANCHOR must be 0 or 1".into(),
            ));
        }
    };
    oxcrawl::initialize_cpu().map_err(failure("worker CPU executor startup"))?;
    let (crawler, admission_transport) = if role == ProcessRole::Admit {
        let crawler = Crawler::idle_for_admission().map_err(|_| {
            CommandError::Invalid("Invalid admission source policy configuration".into())
        })?;
        let transport = oxcrawl::UringEngine::start(1, false)
            .await
            .map_err(failure("admission ring capabilities"))?;
        (crawler, Some(Arc::new(transport)))
    } else {
        (
            Crawler::bootstrap_async_with_unsigned_robots(options, unsigned_robots)
                .await
                .map_err(failure("worker bootstrap"))?,
            None,
        )
    };
    // Pin after island/CPU/ring threads exist so they keep the full cpuset.
    oxcrawl_async::affinity::pin_orchestrator();
    if let Some(expected) = expected_source_policy.as_deref()
        && crawler.pipeline().approved_policy_fingerprint().as_deref() != Some(expected)
    {
        return Err(CommandError::Invalid(
            "Worker approved-source policy does not match the reviewed fingerprint".into(),
        ));
    }
    let plane = Plane::open_regional(contract)
        .await
        .map_err(failure("regional control plane"))?;
    if let Some(rate) = origin_rate {
        plane
            .jobs
            .validate_origin_budget(rate)
            .await
            .map_err(failure("regional origin allocation"))?;
        let limiter = oxcrawl_server::RegionalOriginLimiter::new(plane.jobs.clone(), rate)
            .map_err(failure("origin allocation bound"))?;
        crawler
            .pipeline()
            .host_pace
            .set_regional_limiter(Arc::new(limiter))
            .map_err(failure("origin limiter installation"))?;
        if unsigned_robots && crawler.pipeline().approved_sources.is_none() {
            let limiter =
                oxcrawl_server::RegionalOriginLimiter::for_robots(plane.jobs.clone(), rate)
                    .map_err(failure("robots origin allocation bound"))?;
            crawler
                .pipeline()
                .host_pace
                .set_robots_regional_limiter(Arc::new(limiter))
                .map_err(failure("robots origin limiter installation"))?;
        }
    }
    if worker_role == WorkerRole::Browser {
        crawler
            .warm_browser()
            .await
            .map_err(failure("browser warmup failed"))?;
    }
    let request_archive = match env("REQUEST_AUDIT_BUCKET") {
        Ok(bucket) => Some(Arc::new(
            oxcrawl_control::S3Blob::from_regional_env(&bucket, &region)
                .map_err(failure("regional request audit archive"))?,
        ) as Arc<dyn oxcrawl_control::BlobStore>),
        Err(_) if crawler.signing_key_document().is_some() => {
            return Err(CommandError::Invalid(
                "signed workers require OXCRAWL_REQUEST_AUDIT_BUCKET".into(),
            ));
        }
        Err(_) => None,
    };
    let anchor_archive = if anchor_enabled {
        Some(request_archive.clone().ok_or_else(|| {
            CommandError::Invalid("audit anchor requires regional request archive".into())
        })?)
    } else {
        None
    };
    let auxiliary: Arc<dyn oxcrawl::Fetcher> = match admission_transport {
        Some(transport) => transport,
        None => crawler.auxiliary_fetcher(),
    };
    let llm: Arc<dyn oxcrawl::LlmClient> = if crawler.pipeline().approved_sources.is_some() {
        Arc::new(oxcrawl::DisabledLlm)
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
    let (trial_peers_env, result_peers) = match role {
        ProcessRole::Admit => ("TRIAL_FETCH_WAKE_PEERS", false),
        ProcessRole::Fetch => ("TRIAL_ADMIT_RESULT_PEERS", true),
    };
    if let Ok(addresses) = env(trial_peers_env) {
        service
            .set_trial_peers(
                &addresses,
                token.as_deref().unwrap_or_default(),
                auxiliary.clone(),
                result_peers,
            )
            .map_err(failure("trial peer configuration"))?;
    }
    let replica = new_replica_id();
    if unsigned_robots {
        service.enable_trial_robots(replica.clone());
    }
    let usage = Arc::new(ForgetUsage(plane.ledger));
    service.set_max_age(crawl_max_age());
    service.set_board_token(token.clone());
    let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
    let direct_offers = env("DIRECT_OFFERS").as_deref() == Ok("1");
    if direct_offers {
        service.enable_direct_offers();
    }
    if role == ProcessRole::Admit || direct_offers {
        if let Ok(address) = env("DIRECT_FETCH_PEER") {
            service
                .set_direct_fetch_peer(
                    &address,
                    token.as_deref().unwrap_or_default(),
                    auxiliary.clone(),
                )
                .map_err(failure("direct fetch peer configuration"))?;
        }
        if let Ok(address) = env("DIRECT_BROWSER_PEER") {
            service
                .set_direct_browser_peer(
                    &address,
                    token.as_deref().unwrap_or_default(),
                    auxiliary.clone(),
                )
                .map_err(failure("direct browser peer configuration"))?;
        }
    }
    if role == ProcessRole::Fetch
        && let Ok(capacity) = env("DIRECT_FETCH_SLOTS")
    {
        if !is_loopback(&bind) || token.is_none() {
            return Err(CommandError::Invalid(
                "direct fetch slots require a loopback listener and internal token".into(),
            ));
        }
        let capacity = capacity
            .parse()
            .map_err(failure("direct fetch slots integer"))?;
        service
            .set_direct_fetch_slots(capacity, shutdown_rx.clone())
            .map_err(failure("direct fetch slots configuration"))?;
    }
    let service = Arc::new(service);
    let signal_watcher = oxcrawl_async::spawn(watch_shutdown(shutdown_tx.clone()));
    let background = {
        let service = Arc::clone(&service);
        let mut shutdown = shutdown_rx.clone();
        oxcrawl_async::spawn(async move {
            if let Some(activation) = activation
                && !activate_standby(activation, &mut shutdown, SlotSelector::from_process()).await
            {
                return;
            }
            let anchor = anchor_archive.map(|archive| {
                oxcrawl_server::spawn_audit_anchor(
                    service.jobs.clone(),
                    archive,
                    auxiliary,
                    shutdown.clone(),
                )
            });
            match role {
                ProcessRole::Admit => service.expire_projections(shutdown).await,
                ProcessRole::Fetch => service.drain_frontier(replica, shutdown).await,
            }
            if let Some(anchor) = anchor
                && let Err(error) = anchor.await
            {
                eprintln!("Audit anchor task failed: {error}");
            }
        })
    };
    let ingress = async {
        if role == ProcessRole::Fetch {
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
        }
    };
    let result = supervise_worker(ingress, background, &shutdown_tx, role).await;
    // Compio cancels on drop; there is no JoinHandle::abort.
    drop(signal_watcher);
    result
}

async fn supervise_worker(
    ingress: impl std::future::Future<Output = std::io::Result<()>>,
    mut background: oxcrawl_async::JoinHandle<()>,
    shutdown: &oxcrawl_async::sync::watch::Sender<bool>,
    role: ProcessRole,
) -> Result<(), CommandError> {
    oxcrawl_async::pin!(ingress);
    let (served, background) = oxcrawl_async::select! {
        served = &mut ingress => {
            shutdown.send_replace(true);
            let background = background
                .await
                .map_err(|error| join_failure("worker background task", error));
            (served, background)
        }
        joined = &mut background => {
            // A worker with no frontier drain or projection expiry must not
            // continue reporting readiness after its background loop exits.
            let stopping = shutdown.send_replace(true);
            let background = joined
                .map_err(|error| join_failure("worker background task", error))
                .and_then(|()| {
                    if stopping {
                        Ok(())
                    } else {
                        Err(CommandError::Invalid(
                            "worker background task stopped before shutdown".into(),
                        ))
                    }
                });
            (ingress.await, background)
        }
    };
    let stage = match role {
        ProcessRole::Admit => "worker",
        ProcessRole::Fetch => "fetch health",
    };
    served.map_err(failure(stage))?;
    background
}

async fn probe_io(sqpoll: bool) -> Result<serde_json::Value, String> {
    let role = process_role_from_env()?;
    let browser_startup_probed =
        role == ProcessRole::Fetch && worker_role_from_env()? != WorkerRole::Http;
    if browser_startup_probed {
        oxcrawl::probe_browser_startup().map_err(|error| format!("Chromium startup: {error}"))?;
    }
    oxcrawl::initialize_memory_monitor()
        .await
        .map_err(|error| format!("memory sampler: {error}"))?;
    let engine = oxcrawl::UringEngine::start(1, sqpoll)
        .await
        .map_err(|error| format!("fetch ring: {error}"))?;
    let ingress = oxcrawl_server::probe_worker_ingress(&engine).await;
    let capabilities = engine.capabilities().to_vec();
    let shutdown = engine.shutdown().await;
    ingress.map_err(|error| format!("worker HTTP ingress: {error}"))?;
    shutdown.map_err(|error| format!("fetch ring shutdown: {error}"))?;
    Ok(serde_json::json!({
        "scope": "startup capability probe",
        "memory_sampler_ready": true,
        "memory_sampling_backend": "io_uring",
        "worker_ingress_roundtrip": true,
        "browser_startup_probed": browser_startup_probed,
        "io_policy_scope": "core_owned_io",
        "third_party_io_certified": false,
        "capabilities": capabilities,
        "strict_process_ready": oxcrawl::validate_io_policy("strict").is_ok(),
    }))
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
    use oxcrawl::Fetcher;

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
    let engine = oxcrawl::UringEngine::start(1, false)
        .await
        .map_err(|_| "Source policy probe could not start its io_uring transport")?;
    let result = engine
        .fetch(oxcrawl::FetchRequest {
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
    match std::env::var(format!("OXCRAWL_{suffix}")) {
        Err(std::env::VarError::NotPresent) => std::env::var(format!("OXCRAWL_{suffix}")),
        value => value,
    }
}

/// Admit selector. The color named here is the slot that may claim work.
const DEFAULT_ADMIT_SLOT_FILE: &str = "/var/lib/oxcrawl-routing/admit-slot";

struct SlotSelector {
    instance: Option<String>,
    path: std::path::PathBuf,
    warned: std::sync::atomic::AtomicBool,
}

impl SlotSelector {
    fn from_process() -> Self {
        let instance = std::env::var("OXCRAWL_SLOT_INSTANCE")
            .ok()
            .filter(|value| instance_slot(value).is_some())
            .or_else(slot_instance_from_argv);
        let path = std::env::var("OXCRAWL_ADMIT_SLOT_FILE")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| std::path::PathBuf::from(DEFAULT_ADMIT_SLOT_FILE));
        Self {
            instance,
            path,
            warned: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// True when the selector file names this process's color.
    async fn is_selected(&self) -> bool {
        let Some(color) = self
            .instance
            .as_deref()
            .and_then(instance_slot)
            .map(str::to_string)
        else {
            return false;
        };
        let path = self.path.clone();
        let read = compio::runtime::spawn(async move { compio::fs::read(&path).await }).await;
        match read {
            Ok(Ok(bytes)) => {
                let contents = String::from_utf8_lossy(&bytes);
                selector_color(&contents) == Some(color.as_str())
            }
            Ok(Err(_)) | Err(_) => {
                if !self.warned.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    eprintln!(
                        "Standby slot file {} is not readable; waiting for SIGUSR2",
                        self.path.display()
                    );
                }
                false
            }
        }
    }
}

fn instance_slot(instance: &str) -> Option<&str> {
    let color = instance.rsplit('-').next().unwrap_or(instance);
    matches!(color, "blue" | "green").then_some(color)
}

fn selector_color(contents: &str) -> Option<&str> {
    let color = contents.trim();
    matches!(color, "blue" | "green").then_some(color)
}

fn slot_instance_from_argv() -> Option<String> {
    let arg0 = std::env::args_os().next()?;
    let parent = std::path::Path::new(&arg0)
        .parent()?
        .file_name()?
        .to_str()?
        .to_string();
    instance_slot(&parent)?;
    Some(parent)
}

// A pending shutdown takes precedence over the selector and over SIGUSR2.
// The SIGUSR2 listener stays registered after activation: the release path
// signals every ensured slot, and the default disposition would terminate it.
async fn activate_standby(
    signal: oxcrawl_async::signal::unix::Signal,
    shutdown: &mut oxcrawl_async::sync::watch::Receiver<bool>,
    slot: SlotSelector,
) -> bool {
    let decision = poll_standby(signal, shutdown, || slot.is_selected()).await;
    match decision {
        StandbyDecision::Selected(signal) => {
            eprintln!(
                "Standby slot {} is selected; activating",
                slot.instance.as_deref().unwrap_or("unknown")
            );
            oxcrawl_async::spawn_detached(hold_activation_signal(signal, shutdown.clone()));
            true
        }
        StandbyDecision::Signaled => {
            eprintln!("Standby activated by SIGUSR2");
            oxcrawl_async::spawn_detached(hold_activation_signal(
                oxcrawl_async::signal::unix::signal(
                    oxcrawl_async::signal::unix::SignalKind::user_defined2(),
                ),
                shutdown.clone(),
            ));
            true
        }
        StandbyDecision::Shutdown => false,
        StandbyDecision::SignalFailed(error) => {
            eprintln!("Standby activation signal failed: {error}");
            false
        }
    }
}

enum StandbyDecision<S> {
    Selected(S),
    Signaled,
    Shutdown,
    SignalFailed(std::io::Error),
}

async fn poll_standby<S, F>(
    mut signal: S,
    shutdown: &mut oxcrawl_async::sync::watch::Receiver<bool>,
    mut selected: impl FnMut() -> F,
) -> StandbyDecision<S>
where
    S: std::future::Future<Output = std::io::Result<()>> + Unpin,
    F: std::future::Future<Output = bool>,
{
    loop {
        if *shutdown.borrow() {
            return StandbyDecision::Shutdown;
        }
        if selected().await {
            return StandbyDecision::Selected(signal);
        }
        oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => return StandbyDecision::Shutdown,
            _ = oxcrawl_async::sleep(std::time::Duration::from_millis(200)) => {}
            result = &mut signal => {
                return match result {
                    Ok(()) => StandbyDecision::Signaled,
                    Err(error) => StandbyDecision::SignalFailed(error),
                };
            }
        }
    }
}

async fn hold_activation_signal(
    first: oxcrawl_async::signal::unix::Signal,
    mut shutdown: oxcrawl_async::sync::watch::Receiver<bool>,
) {
    let mut pending = Some(first);
    loop {
        if *shutdown.borrow() {
            return;
        }
        let wait = match pending.take() {
            Some(wait) => wait,
            None => oxcrawl_async::signal::unix::signal(
                oxcrawl_async::signal::unix::SignalKind::user_defined2(),
            ),
        };
        oxcrawl_async::select! {
            biased;
            _ = shutdown.changed() => return,
            result = wait => {
                if let Err(error) = result {
                    eprintln!("Standby activation signal failed: {error}");
                    return;
                }
            }
        }
    }
}

async fn watch_shutdown(tx: oxcrawl_async::sync::watch::Sender<bool>) {
    let term =
        oxcrawl_async::signal::unix::signal(oxcrawl_async::signal::unix::SignalKind::terminate());
    let ctrl_c = oxcrawl_async::signal::ctrl_c();
    oxcrawl_async::pin!(ctrl_c);
    oxcrawl_async::select! {
        result = term => {
            if let Err(error) = result {
                eprintln!("Shutdown SIGTERM listener failed: {error}");
                return;
            }
        }
        result = &mut ctrl_c => {
            if let Err(error) = result {
                eprintln!("Shutdown ctrl_c listener failed: {error}");
                return;
            }
        }
    }
    let _ = tx.send(true);
}

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

#[cfg(test)]
mod supervision_tests {
    use super::*;
    use oxcrawl_async::sync::watch;

    #[compio::test]
    async fn unexpected_background_exit_drains_ingress_and_fails_worker() {
        let (shutdown, mut stopped) = watch::channel(false);
        let ingress = async {
            stopped.wait_for(|value| *value).await.unwrap();
            Ok(())
        };
        let background = oxcrawl_async::spawn(async {});

        let error = supervise_worker(ingress, background, &shutdown, ProcessRole::Fetch)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("stopped before shutdown"));
        assert!(*shutdown.borrow());
    }

    #[compio::test]
    async fn ingress_failure_stops_and_joins_the_background_task() {
        let (shutdown, mut stopped) = watch::channel(false);
        let background = oxcrawl_async::spawn(async move {
            stopped.wait_for(|value| *value).await.unwrap();
        });
        let ingress = async { Err(std::io::Error::from(std::io::ErrorKind::AddrInUse)) };

        let error = supervise_worker(ingress, background, &shutdown, ProcessRole::Admit)
            .await
            .unwrap_err();
        let source = error.source().unwrap().downcast_ref::<std::io::Error>();
        assert_eq!(source.unwrap().kind(), std::io::ErrorKind::AddrInUse);
        assert!(*shutdown.borrow());
    }
}

#[cfg(test)]
mod standby_tests {
    use super::{SlotSelector, StandbyDecision, instance_slot, poll_standby, selector_color};
    use oxcrawl_async::sync::{oneshot, watch};
    use std::future::{pending, ready};
    use std::pin::pin;

    #[compio::test]
    async fn standby_only_activates_after_signal() {
        let (_stop, mut shutdown) = watch::channel(false);
        let (activate, mut signal) = oneshot::channel();
        let mut waiting = pin!(poll_standby(
            std::future::poll_fn(move |_| {
                match signal.try_recv() {
                    Ok(()) => std::task::Poll::Ready(Ok(())),
                    Err(oneshot::error::TryRecvError::Empty) => std::task::Poll::Pending,
                    Err(oneshot::error::TryRecvError::Closed) => std::task::Poll::Ready(Err(
                        std::io::Error::other("activation channel closed"),
                    )),
                }
            }),
            &mut shutdown,
            || ready(false),
        ));
        oxcrawl_async::select! {
            biased;
            _ = &mut waiting => panic!("Worker activated without a signal"),
            _ = ready(()) => {}
        }
        activate.send(()).unwrap();
        assert!(matches!(waiting.await, StandbyDecision::Signaled));
    }

    #[compio::test]
    async fn shutdown_prevents_activation_even_if_signal_is_ready() {
        let (stop, mut shutdown) = watch::channel(false);
        stop.send(true).unwrap();
        assert!(matches!(
            poll_standby(ready(Ok(())), &mut shutdown, || ready(true)).await,
            StandbyDecision::Shutdown
        ));
        shutdown.borrow_and_update();
        assert!(matches!(
            poll_standby(pending::<std::io::Result<()>>(), &mut shutdown, || {
                ready(true)
            })
            .await,
            StandbyDecision::Shutdown
        ));
    }

    #[compio::test]
    async fn selected_slot_activates_without_a_signal() {
        let (_stop, mut shutdown) = watch::channel(false);
        assert!(matches!(
            poll_standby(pending::<std::io::Result<()>>(), &mut shutdown, || {
                ready(true)
            })
            .await,
            StandbyDecision::Selected(_)
        ));
    }

    #[compio::test]
    async fn only_the_selector_color_matches_a_slot_instance() {
        assert_eq!(instance_slot("fetch-0-blue"), Some("blue"));
        assert_eq!(instance_slot("browser-green"), Some("green"));
        assert_eq!(instance_slot("admit-ab-direct"), None);
        assert_eq!(selector_color("blue\n"), Some("blue"));
        assert_eq!(selector_color("ecs\n"), None);
        let selected = SlotSelector {
            instance: Some("fetch-1-blue".into()),
            path: std::env::temp_dir().join(format!(
                "oxcrawl-slot-{}-{}",
                std::process::id(),
                "selected"
            )),
            warned: std::sync::atomic::AtomicBool::new(false),
        };
        std::fs::write(&selected.path, "green\n").unwrap();
        assert!(!selected.is_selected().await);
        std::fs::write(&selected.path, "blue\n").unwrap();
        assert!(selected.is_selected().await);
        let _ = std::fs::remove_file(&selected.path);
    }
}
