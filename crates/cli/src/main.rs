//! Closed server process. Callers use the separate crawl4rs client against `/v1`.

use clap::{Parser, Subcommand};
use crawl4rs::{Crawler, Options, llm_from_env};
use crawl4rs_control::Plane;
use crawl4rs_server::{
    director_from_env, serve, serve_mcp_http, serve_stdio, worker_role_from_env, ApiKey, AppState,
    Billing, CrawlService,
};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "crawl4rs-server", about = "Closed crawl4rs server")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the HTTP API.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: String,
        /// Expose only `/health`, `/metrics`, and `/v1`.
        #[arg(long)]
        public: bool,
    },
    /// Serve MCP tools. Stdio by default; `--http` binds Streamable HTTP.
    Mcp {
        #[arg(long)]
        http: Option<String>,
    },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let crawler = Crawler::bootstrap(Options::default()).expect("bootstrap");
    match cli.cmd {
        Cmd::Serve { bind, public } => {
            let public = public || std::env::var("CRAWL4RS_PUBLIC").ok().as_deref() == Some("1");
            let token = std::env::var("CRAWL4AI_API_TOKEN").ok().filter(|value| !value.is_empty());
            let mut keys = parse_api_keys(&std::env::var("CRAWL4RS_API_KEYS").unwrap_or_default());
            if let Some(token) = &token {
                if !keys.iter().any(|key| key.secret == *token) {
                    keys.push(ApiKey {
                        secret: token.clone(),
                        tenant: "default".into(),
                    });
                }
            }
            if public && keys.is_empty() {
                eprintln!("set CRAWL4RS_API_KEYS or CRAWL4AI_API_TOKEN before serving the public API");
                std::process::exit(1);
            }
            if !public && token.is_none() && keys.is_empty() && !is_loopback(&bind) {
                eprintln!("set CRAWL4AI_API_TOKEN before binding outside localhost");
                std::process::exit(1);
            }
            let data = std::env::var("CRAWL4RS_DATA")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
            let plane = Plane::open(&data).await.expect("control plane");
            let billing = Billing::from_env(plane.ledger);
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
            billing.attach(&mut service);
            let service = Arc::new(service);
            if frontier.is_distributed() {
                let shard = std::env::var("CRAWL4RS_SHARD")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0);
                let worker = Arc::clone(&service);
                tokio::spawn(async move { worker.drain_frontier(shard).await });
            }
            let state = AppState {
                service,
                llm: llm_from_env(),
                token,
                keys,
                public,
                billing,
            };
            serve(&bind, state).await.expect("server");
        }
        Cmd::Mcp { http } => {
            let data = std::env::var("CRAWL4RS_DATA")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
            let plane = Plane::open(&data).await.expect("control plane");
            let billing = Billing::from_env(plane.ledger);
            let mut service = CrawlService::new(
                Arc::new(crawler),
                plane.jobs,
                plane.blobs,
                plane.frontier,
                worker_role_from_env(),
                director_from_env(),
                std::env::var("CRAWL4RS_WEBHOOK_SECRET").ok(),
            );
            billing.attach(&mut service);
            let service = Arc::new(service);
            if let Some(bind) = http {
                let token = std::env::var("CRAWL4AI_API_TOKEN")
                    .ok()
                    .filter(|value| !value.is_empty());
                if token.is_none() && !is_loopback(&bind) {
                    eprintln!("set CRAWL4AI_API_TOKEN before binding outside localhost");
                    std::process::exit(1);
                }
                serve_mcp_http(&bind, service, token).await.expect("mcp");
            } else {
                serve_stdio(service).await.expect("mcp");
            }
        }
    }
}

fn parse_api_keys(raw: &str) -> Vec<ApiKey> {
    raw.split(',')
        .filter_map(|item| {
            let item = item.trim();
            let (secret, tenant) = item.split_once(':')?;
            let secret = secret.trim();
            let tenant = tenant.trim();
            if secret.is_empty() || tenant.is_empty() {
                return None;
            }
            Some(ApiKey {
                secret: secret.to_string(),
                tenant: tenant.to_string(),
            })
        })
        .collect()
}

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}
