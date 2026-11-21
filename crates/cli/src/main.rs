//! One image, two roles. `OXCRAWL_ROLE=admit` writes the frontier.
//! `OXCRAWL_ROLE=fetch` claims partitions and runs pages. Callers use the gateway.

use clap::{Parser, Subcommand};
use crawl4rs::{Crawler, Options, llm_from_env};
use crawl4rs_billing::UsageReporter;
use crawl4rs_control::Plane;
use crawl4rs_server::{
    CrawlService, PageObserver, ProcessRole, TenantUsage, WorkerRole, WorkerState,
    process_role_from_env, replica_id_from_env, serve, serve_health, worker_role_from_env,
};
use std::path::PathBuf;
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
    /// Admit replicas serve the internal API. Fetch replicas only drain the frontier.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8081")]
        bind: String,
    },
}

struct LedgerObserver(UsageReporter);

impl PageObserver for LedgerObserver {
    fn on_page(&self, tenant: &str, browser: bool, llm: bool, artifact_bytes: u64) {
        self.0.record(tenant, browser, llm, artifact_bytes);
    }
}

struct ForgetUsage(UsageReporter);

#[async_trait::async_trait]
impl TenantUsage for ForgetUsage {
    async fn forget(&self, tenant: &str) -> Result<(), String> {
        self.0.forget(tenant).await
    }
}

#[tokio::main]
async fn main() {
    let command = Cli::parse().cmd;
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
        let role = process_role_from_env();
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
        Cmd::ProbeIo { .. }
        | Cmd::ProbeSigning
        | Cmd::SigningBroker { .. }
        | Cmd::ProbeSigningIo => unreachable!(),
    };
    crawl4rs::initialize_cpu().expect("worker CPU executor startup");
    let token = env("INTERNAL_TOKEN").ok().filter(|value| !value.is_empty());
    if token.is_none() && !is_loopback(&bind) {
        eprintln!("set OXCRAWL_INTERNAL_TOKEN before binding the worker outside localhost");
        std::process::exit(1);
    }
    let regional_contract =
        crawl4rs_control::ClusterContract::from_env().expect("regional contract");
    if io_policy == "strict" && regional_contract.is_none() {
        eprintln!("strict mode requires OXCRAWL_CLUSTER_REGION");
        std::process::exit(2);
    }
    let role = process_role_from_env();
    let data = env("DATA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
    let plane = Plane::open(&data).await.expect("control plane");
    let distributed = plane.frontier.is_distributed();
    // A role split only works when every replica sees the same durable
    // frontier. Require a shared frontier before starting an admit-only or fetch-only pod.
    if role != ProcessRole::All && !distributed {
        eprintln!("OXCRAWL_ROLE={role:?} requires OXCRAWL_TIKV_PD so replicas share the frontier");
        std::process::exit(2);
    }
    let worker_role = configured_worker_role(role);
    let crawler = if role == ProcessRole::Admit && distributed {
        // Admission validates names through the same mandatory DNS ring authority.
        let probe = crawl4rs::UringEngine::start(1, false)
            .await
            .expect("admission DNS ring capabilities");
        probe.shutdown().await.expect("admission probe shutdown");
        Crawler::idle()
    } else {
        let mut opts = Options::default();
        opts.require_request_signing = distributed;
        opts.local_browser = worker_role != WorkerRole::Http;
        Crawler::bootstrap_async(opts).await.expect("bootstrap")
    };
    match env("ORIGIN_BURST").as_deref() {
        Ok("2") if role != ProcessRole::Admit => {
            if !distributed || crawler.signing_key_document().is_none() {
                panic!("regional origin burst requires distributed signed execution");
            }
            let rate: u32 = env("ORIGIN_RPS_MILLI")
                .expect("explicit regional origin allocation required")
                .parse()
                .expect("origin milli-rps integer");
            let ceiling = Options::default().per_host_rps.min(1.0);
            if !ceiling.is_finite() || ceiling <= 0.0 || f64::from(rate) > ceiling * 1000.0 {
                panic!("regional origin allocation exceeds operator rate");
            }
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
        Ok("0" | "2") | Err(std::env::VarError::NotPresent) => {}
        _ => panic!("OXCRAWL_ORIGIN_BURST must be 0 or 2"),
    }
    if worker_role == WorkerRole::Browser && role != ProcessRole::Admit {
        if let Err(err) = crawler.warm_browser().await {
            eprintln!("browser warmup failed: {err}");
            std::process::exit(1);
        }
    }
    let request_archive = match env("REQUEST_AUDIT_BUCKET") {
        Ok(bucket) => Some(Arc::new(
            crawl4rs_control::S3Blob::from_env(&bucket).expect("regional request audit archive"),
        ) as Arc<dyn crawl4rs_control::BlobStore>),
        Err(_) if crawler.signing_key_document().is_some() => {
            panic!("signed workers require OXCRAWL_REQUEST_AUDIT_BUCKET")
        }
        Err(_) => None,
    };
    let llm = llm_from_env(crawler.auxiliary_fetcher());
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
    let usage = UsageReporter::new(plane.ledger);
    let usage_flusher = usage.spawn_flusher(std::time::Duration::from_secs(5));
    let usage_final = usage.clone();
    service.set_observer(Arc::new(LedgerObserver(usage.clone())));
    service.set_max_age(crawl_max_age());
    service.set_board_token(token.clone());
    let service = Arc::new(service);
    if !distributed {
        // The frontier is in memory, so a crawl the last process left running cannot resume.
        match service.fail_interrupted().await {
            Ok(0) => {}
            Ok(count) => eprintln!("marked {count} interrupted crawl(s) failed"),
            Err(err) => eprintln!("could not mark interrupted crawls: {err}"),
        }
    }
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(watch_shutdown(shutdown_tx.clone()));
    let anchor = match env("AUDIT_ANCHOR").as_deref() {
        Ok("1") => Some(crawl4rs_server::spawn_audit_anchor(
            service.jobs.clone(),
            request_archive.expect("audit anchor requires regional request archive"),
            service.crawler.auxiliary_fetcher(),
            shutdown_rx.clone(),
        )),
        Ok("0") | Err(std::env::VarError::NotPresent) => None,
        _ => panic!("OXCRAWL_AUDIT_ANCHOR must be 0 or 1"),
    };
    let drain = if role != ProcessRole::Admit && distributed {
        let replica = replica_id_from_env();
        let worker = Arc::clone(&service);
        let shutdown = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            worker.drain_frontier(replica, shutdown).await;
        }))
    } else {
        None
    };
    let served = if role == ProcessRole::Fetch {
        let _token = token;
        let _usage = usage;
        serve_health(&bind, service, shutdown_rx).await
    } else {
        let state = WorkerState {
            service,
            llm,
            token,
            usage: Some(Arc::new(ForgetUsage(usage))),
        };
        serve(&bind, state, shutdown_rx).await
    };
    let _ = shutdown_tx.send(true);
    if let Some(drain) = drain {
        let _ = drain.await;
    }
    if let Some(anchor) = anchor {
        let _ = anchor.await;
    }
    usage_flusher.abort();
    usage_final.flush().await;
    served.expect(if role == ProcessRole::Fetch {
        "fetch health"
    } else {
        "worker"
    });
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
    if role == ProcessRole::Fetch
        && env("WORKER_ROLE")
            .ok()
            .filter(|value| !value.is_empty())
            .is_none()
    {
        WorkerRole::Http
    } else {
        worker_role_from_env()
    }
}

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}
