//! Local oxcrawl. `fetch` prints Markdown. No arguments serve MCP on stdio.

use std::net::SocketAddr;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use oxcrawl_local::{
    LocalMcp, PageQuery, bootstrap, fetch_page, listen_secret, page_timeout_ms, parse_fetch_mode,
    serve_mcp_http, serve_stdio,
};

#[derive(Parser)]
#[command(
    name = "oxcrawl-local",
    version,
    about = "Turn one public page into Markdown on this machine. Cloud API access stays on the Gateway."
)]
struct Cli {
    /// Streamable HTTP MCP address. A loopback address does not require a token.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Shared secret required for a non-loopback listen address.
    /// Falls back to OXCRAWL_LOCAL_TOKEN when omitted.
    #[arg(long)]
    token: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Fetch one URL and print its Markdown.
    Fetch {
        url: String,
        /// `http` or `browser`.
        #[arg(long, default_value = "http")]
        fetch_mode: String,
        /// Page budget in milliseconds, from 1000 to 90000.
        #[arg(long)]
        page_timeout_ms: Option<u64>,
    },
}

#[cfg(target_os = "linux")]
fn validate_policy(policy: &str) -> Result<(), String> {
    crawl4rs::validate_io_policy(policy).map_err(|error| error.to_string())
}

#[cfg(not(target_os = "linux"))]
fn validate_policy(policy: &str) -> Result<(), String> {
    match policy {
        "strict" | "migration" => Ok(()),
        _ => Err("OXCRAWL_IO_POLICY must be strict or migration".into()),
    }
}

fn main() -> ExitCode {
    prepare_local_environment();
    let cli = Cli::parse();
    let runtime = match compio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("oxcrawl-local runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

/// The default robots cache points at local Redis. Leave it unused unless the
/// caller already chose a Redis URL.
fn prepare_local_environment() {
    if std::env::var_os("OXCRAWL_ROBOTS_REDIS_URL").is_none()
        && std::env::var_os("OXCRAWL_REDIS_URL").is_none()
    {
        // SAFETY: main has not started the runtime, ring workers, or the Tokio
        // island, so no other thread can read the environment yet.
        unsafe {
            std::env::set_var("OXCRAWL_ROBOTS_REDIS_URL", "");
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode, String> {
    if cli.command.is_some() && cli.listen.is_some() {
        return Err("pass either fetch or --listen".into());
    }
    let policy = match std::env::var("OXCRAWL_IO_POLICY") {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => "strict".into(),
        Err(_) => return Err("OXCRAWL_IO_POLICY must be strict or migration".into()),
    };
    validate_policy(&policy)?;
    let token = cli.token.clone().or_else(|| {
        std::env::var("OXCRAWL_LOCAL_TOKEN")
            .ok()
            .filter(|value| !value.is_empty())
    });
    if let (None, Some(addr)) = (&cli.command, cli.listen) {
        listen_secret(addr, token.as_deref())?;
    }
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    crawl4rs_async::orchestrator::bind();
    let engine = bootstrap().await.map_err(|error| error.to_string())?;

    match cli.command {
        Some(Command::Fetch {
            url,
            fetch_mode,
            page_timeout_ms: timeout,
        }) => {
            let query = PageQuery {
                url,
                fetch_mode: parse_fetch_mode(&fetch_mode)?,
                page_timeout_ms: page_timeout_ms(timeout)?,
            };
            let page = fetch_page(&engine, query).await;
            if page.success {
                println!("{}", page.markdown);
                Ok(ExitCode::SUCCESS)
            } else {
                let code = page.failure_code.unwrap_or_else(|| "fetch_failed".into());
                eprintln!("{}: {code}: {}", page.url, page.message);
                Ok(ExitCode::from(1))
            }
        }
        None => {
            let server = LocalMcp::new(engine);
            if let Some(addr) = cli.listen {
                let token = listen_secret(addr, token.as_deref())?;
                let (shutdown_tx, shutdown_rx) = crawl4rs_async::sync::watch::channel(false);
                let signal = crawl4rs_async::spawn(async move {
                    if crawl4rs_async::signal::ctrl_c().await.is_ok() {
                        let _ = shutdown_tx.send(true);
                    }
                });
                let _bound = serve_mcp_http(addr, token, server, shutdown_rx)
                    .await
                    .map_err(|error| error.to_string())?;
                signal.abort();
                Ok(ExitCode::SUCCESS)
            } else {
                serve_stdio(server)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(ExitCode::SUCCESS)
            }
        }
    }
}
