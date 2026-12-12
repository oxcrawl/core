//! Local oxcrawl. `fetch` prints Markdown. `fetch --json` and several URLs print JSON.
//! No arguments serve MCP on stdio.

use std::net::SocketAddr;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use oxcrawl_local::{
    LocalMcp, LocalPage, PageQuery, bootstrap, listen_secret, page_timeout_ms, parse_fetch_mode,
    serve_mcp_http, serve_stdio,
};
#[cfg(not(target_os = "linux"))]
use oxcrawl_local::{fetch_page, fetch_pages};
#[cfg(target_os = "linux")]
use oxcrawl_local::{
    fetch_resident, fetch_resident_many, resident_status, serve_resident, stop_resident,
};

#[derive(Parser)]
#[command(
    name = "oxcrawl-local",
    version,
    about = "Turn public pages into Markdown on this machine. Cloud API access stays on the Gateway."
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
    /// Fetch one or more URLs.
    ///
    /// One URL prints Markdown. Several URLs run together and print a JSON array.
    /// On Linux the crawler stays running and later fetches reuse it.
    Fetch {
        /// Public http or https URLs.
        #[arg(required = true, num_args = 1..)]
        urls: Vec<String>,
        /// `http` or `browser`.
        #[arg(long, default_value = "http")]
        fetch_mode: String,
        /// Page budget in milliseconds, from 1000 to 90000.
        #[arg(long)]
        page_timeout_ms: Option<u64>,
        /// Print a JSON array of page results, including a single URL.
        #[arg(long)]
        json: bool,
    },
    /// Show whether the local crawler is running.
    Status,
    /// Stop the local crawler.
    Stop,
    /// Holds the local crawler for later fetch commands.
    #[command(hide = true)]
    Resident {
        /// Absolute socket path chosen by the fetch client.
        socket: Option<std::path::PathBuf>,
    },
}

#[cfg(target_os = "linux")]
fn validate_policy(policy: &str) -> Result<(), String> {
    oxcrawl::validate_io_policy(policy).map_err(|error| error.to_string())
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
        return Err("pass either a subcommand or --listen".into());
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

    match cli.command {
        Some(Command::Fetch {
            urls,
            fetch_mode,
            page_timeout_ms: timeout,
            json,
        }) => {
            let fetch_mode = parse_fetch_mode(&fetch_mode)?;
            let page_timeout_ms = page_timeout_ms(timeout)?;
            let queries: Vec<PageQuery> = urls
                .into_iter()
                .map(|url| PageQuery {
                    url,
                    fetch_mode,
                    page_timeout_ms,
                })
                .collect();
            if queries.len() == 1 {
                let query = queries.into_iter().next().expect("one url");
                #[cfg(target_os = "linux")]
                let page = fetch_resident(query).await?;
                #[cfg(not(target_os = "linux"))]
                let page = {
                    oxcrawl_async::orchestrator::bind();
                    let engine = bootstrap().await.map_err(|error| error.to_string())?;
                    fetch_page(&engine, query).await
                };
                if json {
                    return Ok(finish_pages(vec![page]));
                }
                return Ok(finish_page(page));
            }
            #[cfg(target_os = "linux")]
            let pages = fetch_resident_many(queries).await?;
            #[cfg(not(target_os = "linux"))]
            let pages = {
                oxcrawl_async::orchestrator::bind();
                let engine = bootstrap().await.map_err(|error| error.to_string())?;
                fetch_pages(&engine, queries).await
            };
            Ok(finish_pages(pages))
        }
        Some(Command::Status) => Ok(print_status()),
        Some(Command::Stop) => stop_local().await,
        Some(Command::Resident { socket }) => {
            #[cfg(target_os = "linux")]
            {
                oxcrawl_async::orchestrator::bind();
                serve_resident(socket)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(ExitCode::SUCCESS)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = socket;
                Err("the resident crawler is only available on Linux".into())
            }
        }
        None => {
            oxcrawl_async::orchestrator::bind();
            let engine = bootstrap().await.map_err(|error| error.to_string())?;
            let server = LocalMcp::new(engine);
            if let Some(addr) = cli.listen {
                let token = listen_secret(addr, token.as_deref())?;
                let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
                let signal = oxcrawl_async::spawn(async move {
                    if oxcrawl_async::signal::ctrl_c().await.is_ok() {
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

fn finish_pages(pages: Vec<LocalPage>) -> ExitCode {
    match serde_json::to_string(&pages) {
        Ok(json) => println!("{json}"),
        Err(error) => {
            eprintln!("oxcrawl-local: {error}");
            return ExitCode::FAILURE;
        }
    }
    if pages.iter().all(|page| page.success) {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    }
}

fn print_status() -> ExitCode {
    println!("version: {}", env!("CARGO_PKG_VERSION"));
    #[cfg(target_os = "linux")]
    {
        match resident_status() {
            Ok(status) => {
                println!("socket: {}", status.socket.display());
                if status.running {
                    println!("resident: running");
                    if let Some(pid) = status.pid {
                        println!("pid: {pid}");
                    }
                } else {
                    println!("resident: stopped");
                }
                println!("io: {}", status.backend);
                println!("chromium: {}", if status.chromium { "yes" } else { "no" });
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("oxcrawl-local: {error}");
                ExitCode::FAILURE
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        println!("resident: unavailable");
        println!("io: portable");
        println!("the resident crawler is only available on Linux");
        ExitCode::SUCCESS
    }
}

async fn stop_local() -> Result<ExitCode, String> {
    #[cfg(target_os = "linux")]
    {
        stop_resident().await.map_err(|error| error.to_string())?;
        println!("resident: stopped");
        Ok(ExitCode::SUCCESS)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err("the resident crawler is only available on Linux".into())
    }
}

fn finish_page(page: LocalPage) -> ExitCode {
    if page.success {
        println!("{}", page.markdown);
        ExitCode::SUCCESS
    } else {
        let code = page.failure_code.unwrap_or_else(|| "fetch_failed".into());
        eprintln!("{}: {code}: {}", page.url, page.message);
        ExitCode::from(1)
    }
}
