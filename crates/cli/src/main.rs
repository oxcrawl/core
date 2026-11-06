use clap::{Parser, Subcommand};
use crawl4rs::{llm_from_env, Crawler, CrawlerRunConfig, DeepCrawlConfig, FetchMode, Options};
use crawl4rs_control::Plane;
use crawl4rs_fetch_browser::find_browser;
use crawl4rs_server::{
    director_from_env, serve, serve_mcp_http, serve_stdio, worker_role_from_env, AppState,
    CrawlService,
};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "crawl4rs", about = "High-performance Crawl4AI-style crawler")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Fetch one URL and print markdown.
    Fetch {
        url: String,
        #[arg(long)]
        http: bool,
        #[arg(long)]
        browser: bool,
        #[arg(long)]
        auto: bool,
        /// Keep only this CSS region.
        #[arg(long)]
        css: Option<String>,
        /// Deep-crawl this many levels past the first page.
        #[arg(long)]
        deep: Option<u32>,
        /// Print the crawl result as JSON.
        #[arg(long)]
        json: bool,
        /// JSON file of a CrawlerRunConfig.
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Serve the HTTP API.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: String,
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
        Cmd::Fetch {
            url,
            http,
            browser,
            auto,
            css,
            deep,
            json,
            config,
        } => {
            let mut cfg = if let Some(path) = config {
                let text = std::fs::read_to_string(path).expect("config file");
                serde_json::from_str::<CrawlerRunConfig>(&text).expect("config json")
            } else {
                CrawlerRunConfig::default()
            };
            cfg.cache_mode = crawl4rs::CacheMode::Bypass;
            cfg.fetch_mode = if http {
                FetchMode::Http
            } else if auto {
                FetchMode::Auto
            } else if browser {
                FetchMode::Browser
            } else if find_browser().is_some() {
                FetchMode::Browser
            } else {
                FetchMode::Http
            };
            if let Some(css) = css {
                cfg.css_selector = Some(css);
            }
            if let Some(depth) = deep {
                cfg.deep = Some(DeepCrawlConfig {
                    max_depth: depth,
                    ..DeepCrawlConfig::default()
                });
            }
            let results = crawler.arun(&url, cfg).await;
            if json {
                println!("{}", serde_json::to_string_pretty(&results).unwrap_or_else(|_| "[]".into()));
                return;
            }
            for result in results {
                if result.success {
                    println!("{}", result.markdown);
                } else {
                    eprintln!("{}: {}", result.url, result.error_message);
                }
            }
        }
        Cmd::Serve { bind } => {
            let token = std::env::var("CRAWL4AI_API_TOKEN").ok().filter(|value| !value.is_empty());
            if token.is_none() && !is_loopback(&bind) {
                eprintln!("set CRAWL4AI_API_TOKEN before binding outside localhost");
                std::process::exit(1);
            }
            let data = std::env::var("CRAWL4RS_DATA")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
            let plane = Plane::open(&data).await.expect("control plane");
            let frontier = Arc::clone(&plane.frontier);
            let service = Arc::new(CrawlService::new(
                Arc::new(crawler),
                plane.jobs,
                plane.blobs,
                Arc::clone(&frontier),
                worker_role_from_env(),
                director_from_env(),
                std::env::var("CRAWL4RS_WEBHOOK_SECRET").ok(),
            ));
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
            };
            serve(&bind, state).await.expect("server");
        }
        Cmd::Mcp { http } => {
            let data = std::env::var("CRAWL4RS_DATA")
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from(".crawl4rs"));
            let plane = Plane::open(&data).await.expect("control plane");
            let service = Arc::new(CrawlService::new(
                Arc::new(crawler),
                plane.jobs,
                plane.blobs,
                plane.frontier,
                worker_role_from_env(),
                director_from_env(),
                std::env::var("CRAWL4RS_WEBHOOK_SECRET").ok(),
            ));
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

fn is_loopback(bind: &str) -> bool {
    let host = bind.rsplit_once(':').map(|(host, _)| host).unwrap_or(bind);
    let host = host.trim_matches(['[', ']']);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}
