use clap::{Parser, Subcommand};
use crawl4rs::{Crawler, CrawlerRunConfig, FetchMode, Options};
use crawl4rs_server::{serve, AppState, FnLlm};
use std::sync::Arc;
use tokio::sync::RwLock;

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
    },
    /// Serve the HTTP API.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: String,
    },
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let crawler = Crawler::bootstrap(Options::default()).expect("bootstrap");
    match cli.cmd {
        Cmd::Fetch { url, http, browser, auto } => {
            let mut cfg = CrawlerRunConfig::default();
            cfg.cache_mode = crawl4rs::CacheMode::Bypass;
            cfg.fetch_mode = if http {
                FetchMode::Http
            } else if auto {
                FetchMode::Auto
            } else if browser {
                FetchMode::Browser
            } else {
                FetchMode::Http
            };
            let results = crawler.arun(&url, cfg).await;
            for result in results {
                if result.success {
                    println!("{}", result.markdown.raw);
                } else {
                    eprintln!("{}: {}", result.url, result.error_message);
                }
            }
        }
        Cmd::Serve { bind } => {
            let state = AppState {
                crawler: Arc::new(crawler),
                llm: Arc::new(FnLlm(|_| Err(crawl4rs::CrawlError::Other("configure an llm client".into())))),
                jobs: Arc::new(RwLock::new(std::collections::HashMap::new())),
            };
            serve(&bind, state).await.expect("server");
        }
    }
}
