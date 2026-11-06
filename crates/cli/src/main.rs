//! Crawl worker process. Callers use the gateway, which talks to this process.

use clap::{Parser, Subcommand};
use crawl4rs::{Crawler, Options, llm_from_env};
use crawl4rs_billing::UsageReporter;
use crawl4rs_control::Plane;
use crawl4rs_server::{
    CrawlService, PageObserver, TenantUsage, WorkerState, director_from_env, serve, worker_role_from_env,
};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "crawl4rs-worker",
    about = "Crawl worker. Public calls go to crawl4rs-gateway."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the internal crawl API and drain the frontier.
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
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let Cmd::Serve { bind } = Cli::parse().cmd;
    let token = std::env::var("CRAWL4RS_INTERNAL_TOKEN")
        .ok()
        .filter(|value| !value.is_empty());
    if token.is_none() && !is_loopback(&bind) {
        eprintln!("set CRAWL4RS_INTERNAL_TOKEN before binding the worker outside localhost");
        std::process::exit(1);
    }
    let crawler = Crawler::bootstrap(Options::default()).expect("bootstrap");
    let data = std::env::var("CRAWL4RS_DATA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
    let plane = Plane::open(&data).await.expect("control plane");
    let frontier = Arc::clone(&plane.frontier);
    let mut service = CrawlService::new(
        Arc::new(crawler),
        plane.jobs,
        plane.blobs,
        Arc::clone(&frontier),
        worker_role_from_env(),
        director_from_env(),
        std::env::var("CRAWL4RS_WEBHOOK_SECRET").ok(),
    );
    let usage = UsageReporter::new(plane.ledger);
    service.set_observer(Arc::new(LedgerObserver(usage.clone())));
    let service = Arc::new(service);
    if frontier.is_distributed() {
        let shard = std::env::var("CRAWL4RS_SHARD")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let worker = Arc::clone(&service);
        tokio::spawn(async move { worker.drain_frontier(shard).await });
    }
    let state = WorkerState {
        service,
        llm: llm_from_env(),
        token,
        usage: Some(Arc::new(ForgetUsage(usage))),
    };
    serve(&bind, state).await.expect("worker");
}

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}
