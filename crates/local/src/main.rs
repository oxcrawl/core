//! Local oxcrawl. `fetch` prints Markdown. `fetch --json` and several URLs print JSON.
//! No arguments serve MCP on stdio.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand};
#[cfg(not(unix))]
use oxcrawl_local::crawl_collect;
use oxcrawl_local::{
    CrawlQuery, LocalFetchMode, LocalMcp, LocalPage, LocalPolicy, Overrides, PageQuery, bootstrap,
    bootstrap_with_data_dir, browser_requirement, browser_status, crawl_limits, driver_label,
    fetch_page, listen_secret, page_timeout_ms, parse_allowed_hosts, parse_crawl_fetch_mode,
    parse_fetch_mode, resolve_data_dir, serve_mcp_http, serve_stdio, visible_text,
};
#[cfg(unix)]
use oxcrawl_local::{
    crawl_resident, fetch_resident, fetch_resident_many, resident_status, serve_resident,
    stop_resident,
};

#[derive(Parser)]
#[command(
    name = "oxcrawl-local",
    version,
    about = "Turn public pages into Markdown on this machine. No account is required."
)]
struct Cli {
    /// Streamable HTTP MCP address. A loopback address does not require a token.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Shared secret required for a non-loopback listen address.
    /// Falls back to OXCRAWL_LOCAL_TOKEN when omitted.
    #[arg(long)]
    token: Option<String>,
    /// Additional Host header values allowed for Streamable HTTP MCP (for LAN or
    /// Ingress hostnames). Repeat or separate with commas. Falls back to
    /// OXCRAWL_LOCAL_ALLOWED_HOSTS when omitted. Loopback hosts stay allowed.
    #[arg(long = "allow-host")]
    allow_hosts: Vec<String>,
    /// Directory for persistent runtime state (such as stats.json).
    /// Falls back to OXCRAWL_LOCAL_DATA_DIR or the platform state directory.
    #[arg(long = "data-dir")]
    data_dir: Option<std::path::PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Fetch one or more URLs.
    ///
    /// One URL prints Markdown. Several URLs run together and print a JSON array.
    /// On Unix the crawler stays running and later fetches reuse it.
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
        /// `oxcrawl_local`, `chrome`, `firefox`, or a raw User-Agent.
        #[arg(long)]
        user_agent: Option<String>,
    },
    /// Follow same-host links and sitemap.xml from one URL.
    ///
    /// Each finished page is one JSON object on stdout.
    Crawl {
        /// Public http or https URL to start from.
        url: String,
        /// `auto`, `http`, or `browser`.
        #[arg(long, default_value = "auto")]
        fetch_mode: String,
        /// Page budget in milliseconds, from 1000 to 90000.
        #[arg(long)]
        page_timeout_ms: Option<u64>,
        /// `oxcrawl_local`, `chrome`, `firefox`, or a raw User-Agent.
        #[arg(long)]
        user_agent: Option<String>,
        /// Link depth. Defaults to 2. Maximum is 32.
        #[arg(long)]
        max_depth: Option<u32>,
        /// Pages to fetch. Defaults to 100. Maximum is 500.
        #[arg(long)]
        max_pages: Option<u64>,
        /// Whole-crawl budget in milliseconds. Defaults to 120000. Maximum is 600000.
        #[arg(long)]
        deadline_ms: Option<u64>,
        /// Path prefix to keep. Repeat for more than one.
        #[arg(long = "include-path")]
        include_paths: Vec<String>,
        /// Path prefix to skip. Repeat for more than one.
        #[arg(long = "exclude-path")]
        exclude_paths: Vec<String>,
    },
    /// Compare parallel Markdown fetch with sequential visible-text GET.
    Bench {
        /// Public http or https URLs. Defaults to a short public list.
        urls: Vec<String>,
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
    oxcrawl_core::validate_io_policy(policy).map_err(|error| error.to_string())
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
    let raw_allowed_hosts = if !cli.allow_hosts.is_empty() {
        cli.allow_hosts.clone()
    } else if let Ok(value) = std::env::var("OXCRAWL_LOCAL_ALLOWED_HOSTS") {
        vec![value]
    } else {
        Vec::new()
    };
    let allowed_hosts = parse_allowed_hosts(&raw_allowed_hosts)?;
    if let (None, Some(addr)) = (&cli.command, cli.listen) {
        listen_secret(addr, token.as_deref())?;
    }
    let default_log = if cli.listen.is_some() {
        "oxcrawl_local=info,warn"
    } else {
        "warn"
    };
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| default_log.into()),
        )
        .init();

    match cli.command {
        Some(Command::Fetch {
            urls,
            fetch_mode,
            page_timeout_ms: timeout,
            json,
            user_agent,
        }) => {
            let fetch_mode = parse_fetch_mode(&fetch_mode)?;
            let page_timeout_ms = page_timeout_ms(timeout)?;
            let settings = LocalPolicy::load(Overrides { user_agent })?;
            let queries: Vec<PageQuery> = urls
                .into_iter()
                .map(|url| PageQuery::from_policy(url, fetch_mode, page_timeout_ms, &settings))
                .collect();
            let pages = fetch_queries(queries).await?;
            if pages.len() == 1 && !json {
                return Ok(finish_page(pages.into_iter().next().expect("one page")));
            }
            Ok(finish_pages(pages))
        }
        Some(Command::Crawl {
            url,
            fetch_mode,
            page_timeout_ms: timeout,
            user_agent,
            max_depth,
            max_pages,
            deadline_ms,
            include_paths,
            exclude_paths,
        }) => {
            let fetch_mode = parse_crawl_fetch_mode(&fetch_mode)?;
            let page_timeout_ms = page_timeout_ms(timeout)?;
            let (max_depth, max_pages, deadline_ms) =
                crawl_limits(max_depth, max_pages, deadline_ms)?;
            let settings = LocalPolicy::load(Overrides { user_agent })?;
            let query = CrawlQuery::new(
                url,
                fetch_mode,
                page_timeout_ms,
                settings.user_agent,
                max_depth,
                max_pages,
                deadline_ms,
                include_paths,
                exclude_paths,
            )?;
            let on_page = |page: LocalPage| match serde_json::to_string(&page) {
                Ok(line) => println!("{line}"),
                Err(error) => eprintln!("oxcrawl-local: {error}"),
            };
            #[cfg(unix)]
            let finished = crawl_resident(query, on_page).await?;
            #[cfg(not(unix))]
            let finished = {
                oxcrawl_async::orchestrator::bind();
                let engine = bootstrap().await.map_err(|error| error.to_string())?;
                crawl_collect(&engine, query, on_page).await
            };
            eprintln!("stop_reason: {}", finished.stop_reason);
            match serde_json::to_string(&finished.pending_urls) {
                Ok(pending) => eprintln!("pending_urls: {pending}"),
                Err(error) => eprintln!("oxcrawl-local: {error}"),
            }
            Ok(if finished.seed_success {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            })
        }
        Some(Command::Bench { urls }) => run_bench(urls).await,
        Some(Command::Status) => Ok(print_status()),
        Some(Command::Stop) => stop_local().await,
        Some(Command::Resident { socket }) => {
            #[cfg(unix)]
            {
                oxcrawl_async::orchestrator::bind();
                serve_resident(socket)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok(ExitCode::SUCCESS)
            }
            #[cfg(not(unix))]
            {
                let _ = socket;
                Err("the resident crawler is only available on Unix".into())
            }
        }
        None => {
            oxcrawl_async::orchestrator::bind();
            let data_dir = resolve_data_dir(cli.data_dir.as_deref());
            let engine = bootstrap_with_data_dir(data_dir)
                .await
                .map_err(|error| error.to_string())?;
            let server = LocalMcp::new(engine.clone());
            if let Some(addr) = cli.listen {
                let token = listen_secret(addr, token.as_deref())?;
                let (shutdown_tx, shutdown_rx) = oxcrawl_async::sync::watch::channel(false);
                let signal = oxcrawl_async::spawn(async move {
                    wait_for_shutdown_signal().await;
                    let _ = shutdown_tx.send(true);
                });
                let _bound = serve_mcp_http(addr, token, allowed_hosts, server, shutdown_rx)
                    .await
                    .map_err(|error| error.to_string())?;
                signal.abort();
                Ok(ExitCode::SUCCESS)
            } else {
                let result = serve_stdio(server).await.map_err(|error| error.to_string());
                if let Err(error) = engine.flush_stats().await {
                    tracing::warn!(%error, "failed to flush runtime stats on shutdown");
                }
                result?;
                Ok(ExitCode::SUCCESS)
            }
        }
    }
}

async fn fetch_queries(queries: Vec<PageQuery>) -> Result<Vec<LocalPage>, String> {
    if queries.len() == 1 {
        let query = queries.into_iter().next().expect("one url");
        #[cfg(unix)]
        {
            return Ok(vec![fetch_resident(query).await?]);
        }
        #[cfg(not(unix))]
        {
            oxcrawl_async::orchestrator::bind();
            let engine = bootstrap().await.map_err(|error| error.to_string())?;
            return Ok(vec![fetch_page(&engine, query).await]);
        }
    }
    #[cfg(unix)]
    {
        fetch_resident_many(queries).await
    }
    #[cfg(not(unix))]
    {
        oxcrawl_async::orchestrator::bind();
        let engine = bootstrap().await.map_err(|error| error.to_string())?;
        Ok(fetch_pages_local(&engine, queries).await)
    }
}

#[cfg(not(unix))]
async fn fetch_pages_local(
    engine: &oxcrawl_local::LocalEngine,
    queries: Vec<PageQuery>,
) -> Vec<LocalPage> {
    oxcrawl_local::fetch_pages(engine, queries).await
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
    match LocalPolicy::load(Overrides::default()) {
        Ok(policy) => {
            println!("user_agent: {}", policy.user_agent);
        }
        Err(error) => {
            eprintln!("oxcrawl-local: {error}");
            return ExitCode::FAILURE;
        }
    }
    let browser = browser_status();
    println!("browser: {browser}");
    if browser == "none" {
        println!("{}", browser_requirement());
    }
    #[cfg(unix)]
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
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("oxcrawl-local: {error}");
                ExitCode::FAILURE
            }
        }
    }
    #[cfg(not(unix))]
    {
        println!("resident: unavailable");
        println!("io: {}", driver_label());
        ExitCode::SUCCESS
    }
}

async fn stop_local() -> Result<ExitCode, String> {
    #[cfg(unix)]
    {
        stop_resident().await.map_err(|error| error.to_string())?;
        println!("resident: stopped");
        Ok(ExitCode::SUCCESS)
    }
    #[cfg(not(unix))]
    {
        Err("the resident crawler is only available on Unix".into())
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

async fn run_bench(urls: Vec<String>) -> Result<ExitCode, String> {
    oxcrawl_async::orchestrator::bind();
    let engine = bootstrap().await.map_err(|error| error.to_string())?;
    let settings = LocalPolicy::load(Overrides::default())?;
    let urls = if urls.is_empty() {
        vec![
            "https://example.com/".to_owned(),
            "https://example.org/".to_owned(),
            "https://httpbin.org/html".to_owned(),
        ]
    } else {
        urls
    };
    let queries: Vec<PageQuery> = urls
        .iter()
        .cloned()
        .map(|url| PageQuery::from_policy(url, LocalFetchMode::Http, 30_000, &settings))
        .collect();
    let mut sequential = Vec::with_capacity(queries.len());
    let sequential_started = Instant::now();
    for query in &queries {
        let started = Instant::now();
        visible_text(query)
            .await
            .map_err(|error| format!("{}: {error}", query.url))?;
        sequential.push(millis(started.elapsed()));
    }
    let sequential_wall = millis(sequential_started.elapsed());

    let mut parallel = Vec::with_capacity(queries.len());
    let parallel_started = Instant::now();
    let mut tasks = Vec::new();
    for query in queries {
        let engine = engine.clone();
        tasks.push(compio::runtime::spawn(async move {
            let started = Instant::now();
            let page = fetch_page(&engine, query).await;
            (millis(started.elapsed()), page.success)
        }));
    }
    for task in tasks {
        let (elapsed, success) = task.await.map_err(|error| format!("bench task: {error}"))?;
        if !success {
            return Err("bench page failed".into());
        }
        parallel.push(elapsed);
    }
    let parallel_wall = millis(parallel_started.elapsed());
    let report = serde_json::json!({
        "measured_at": "2026-12-12",
        "system": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "driver": driver_label(),
        "urls": urls,
        "oxcrawl": latency_report(parallel_wall, &parallel),
        "web_fetch_shaped": latency_report(sequential_wall, &sequential),
        "note": "web_fetch_shaped is one GET at a time with tags removed, on this machine. A built-in web_fetch call also waits on the model provider, which this measurement does not include."
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|error| error.to_string())?
    );
    Ok(ExitCode::SUCCESS)
}

fn latency_report(wall_ms: f64, samples: &[f64]) -> serde_json::Value {
    serde_json::json!({
        "wall_ms": round_ms(wall_ms),
        "median_ms": round_ms(percentile(samples, 0.50)),
        "p95_ms": round_ms(percentile(samples, 0.95)),
    })
}

fn percentile(samples: &[f64], fraction: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|left, right| left.total_cmp(right));
    let index = ((sorted.len() - 1) as f64 * fraction).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn millis(duration: std::time::Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn round_ms(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let terminate = oxcrawl_async::signal::unix::signal(
            oxcrawl_async::signal::unix::SignalKind::terminate(),
        );
        oxcrawl_async::select! {
            _ = oxcrawl_async::signal::ctrl_c() => {}
            _ = terminate => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = oxcrawl_async::signal::ctrl_c().await;
    }
}
