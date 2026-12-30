//! Local oxcrawl. `fetch` prints Markdown. `fetch --json` and several URLs print JSON.
//! No arguments serve MCP on stdio.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};
use oxcrawl_local::{
    CrawlQuery, LocalFetchMode, LocalMcp, LocalPage, LocalPolicy, Overrides, PageQuery,
    bootstrap_with_options, browser_requirement, browser_status, clear_caches, crawl_limits,
    driver_label, fetch_page, init_logging, listen_secret, page_timeout_ms, parse_allowed_hosts,
    parse_crawl_fetch_mode, parse_fetch_mode, parse_wait_for_selector, parse_wait_ms,
    read_persisted_counters, resolve_data_dir, resolve_log_format, serve_mcp_http,
    serve_metrics_http, serve_stdio, visible_text,
};
#[cfg(not(unix))]
use oxcrawl_local::{bootstrap, crawl_collect};
#[cfg(unix)]
use oxcrawl_local::{
    crawl_resident, fetch_resident, fetch_resident_many, resident_stats, resident_status,
    serve_resident, stop_resident,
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
    /// Optional dedicated read-only address for unauthenticated /metrics, /healthz,
    /// and /readyz scraping (for internal LAN or Kubernetes Prometheus).
    /// Falls back to OXCRAWL_LOCAL_METRICS_LISTEN when omitted.
    #[arg(long = "metrics-listen")]
    metrics_listen: Option<SocketAddr>,
    /// Log output format: `text` (default) or `json` (NDJSON).
    /// Falls back to OXCRAWL_LOCAL_LOG_FORMAT when omitted.
    #[arg(long = "log-format")]
    log_format: Option<String>,
    /// Allow fetching loopback, private, and link-local IP addresses (opt-in for
    /// local development/testing; blocked by default to prevent SSRF).
    /// Falls back to OXCRAWL_LOCAL_ALLOW_PRIVATE_IPS when omitted.
    #[arg(long = "allow-private-ips", global = true)]
    allow_private_ips: bool,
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
        /// Extra milliseconds to wait after load in browser mode (0..=30000).
        #[arg(long = "wait-ms")]
        wait_ms: Option<u64>,
        /// CSS selector to wait for in browser mode before extracting HTML.
        #[arg(long = "wait-for-selector")]
        wait_for_selector: Option<String>,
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
        /// Extra milliseconds to wait after load in browser mode (0..=30000).
        #[arg(long = "wait-ms")]
        wait_ms: Option<u64>,
        /// CSS selector to wait for in browser mode before extracting HTML.
        #[arg(long = "wait-for-selector")]
        wait_for_selector: Option<String>,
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
    /// Show whether the local crawler is running and print runtime metrics.
    Status {
        /// Print status and runtime metrics as JSON.
        #[arg(long)]
        json: bool,
    },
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
    let code = match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    };
    oxcrawl_local::shutdown_shared_browser();
    code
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
    let metrics_listen = match cli.metrics_listen {
        Some(addr) => Some(addr),
        None => match std::env::var("OXCRAWL_LOCAL_METRICS_LISTEN") {
            Ok(value) if !value.trim().is_empty() => Some(
                value
                    .trim()
                    .parse::<SocketAddr>()
                    .map_err(|error| format!("invalid OXCRAWL_LOCAL_METRICS_LISTEN: {error}"))?,
            ),
            _ => None,
        },
    };
    if metrics_listen.is_some() && cli.listen.is_none() {
        return Err("--metrics-listen requires --listen".into());
    }
    let log_format = resolve_log_format(cli.log_format.as_deref())?;
    let default_log =
        if cli.listen.is_some() || matches!(cli.command, Some(Command::Resident { .. })) {
            "oxcrawl_local=info,warn"
        } else {
            "warn"
        };
    init_logging(log_format, default_log);

    let allow_private_override = cli.allow_private_ips.then_some(true);

    match cli.command {
        Some(Command::Fetch {
            urls,
            fetch_mode,
            page_timeout_ms: timeout,
            json,
            user_agent,
            wait_ms,
            wait_for_selector,
        }) => {
            let fetch_mode = parse_fetch_mode(&fetch_mode)?;
            let page_timeout_ms = page_timeout_ms(timeout)?;
            let wait_ms = parse_wait_ms(wait_ms)?;
            let wait_for_selector = parse_wait_for_selector(wait_for_selector)?;
            let settings = LocalPolicy::load(Overrides {
                user_agent,
                allow_private_ips: allow_private_override,
            })
            .await?;
            let queries: Vec<PageQuery> = urls
                .into_iter()
                .map(|url| {
                    PageQuery::from_policy(url, fetch_mode, page_timeout_ms, &settings)
                        .with_wait(wait_ms, wait_for_selector.clone())
                })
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
            wait_ms,
            wait_for_selector,
            max_depth,
            max_pages,
            deadline_ms,
            include_paths,
            exclude_paths,
        }) => {
            let fetch_mode = parse_crawl_fetch_mode(&fetch_mode)?;
            let page_timeout_ms = page_timeout_ms(timeout)?;
            let wait_ms = parse_wait_ms(wait_ms)?;
            let wait_for_selector = parse_wait_for_selector(wait_for_selector)?;
            let (max_depth, max_pages, deadline_ms) =
                crawl_limits(max_depth, max_pages, deadline_ms)?;
            let settings = LocalPolicy::load(Overrides {
                user_agent,
                allow_private_ips: allow_private_override,
            })
            .await?;
            let query = CrawlQuery::new(
                url,
                fetch_mode,
                page_timeout_ms,
                settings.user_agent.clone(),
                max_depth,
                max_pages,
                deadline_ms,
                include_paths,
                exclude_paths,
            )?
            .with_policy(&settings)
            .with_wait(wait_ms, wait_for_selector);
            let broken_pipe = std::cell::Cell::new(false);
            let on_page = |page: LocalPage| {
                if broken_pipe.get() {
                    return;
                }
                match serde_json::to_string(&page) {
                    Ok(line) => {
                        if !write_stdout_line(&line) {
                            broken_pipe.set(true);
                        }
                    }
                    Err(error) => eprintln!("oxcrawl-local: {error}"),
                }
            };
            #[cfg(unix)]
            let finished = crawl_resident(query, on_page).await?;
            #[cfg(not(unix))]
            let finished = {
                oxcrawl_async::orchestrator::bind();
                let engine = bootstrap_with_options(
                    None,
                    Overrides {
                        user_agent: None,
                        allow_private_ips: allow_private_override,
                    },
                )
                .await
                .map_err(|error| error.to_string())?;
                crawl_collect(&engine, query, on_page).await
            };
            eprintln!("stop_reason: {}", finished.stop_reason);
            match serde_json::to_string(&finished.pending_urls) {
                Ok(pending) => eprintln!("pending_urls: {pending}"),
                Err(error) => eprintln!("oxcrawl-local: {error}"),
            }
            Ok(if finished.seed_success || broken_pipe.get() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            })
        }
        Some(Command::Bench { urls }) => run_bench(urls, allow_private_override).await,
        Some(Command::Status { json }) => Ok(print_status(json, cli.data_dir.as_deref()).await),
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
            let engine = bootstrap_with_options(
                data_dir,
                Overrides {
                    user_agent: None,
                    allow_private_ips: allow_private_override,
                },
            )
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
                let metrics_task = metrics_listen.map(|metrics_addr| {
                    let metrics_engine = engine.clone();
                    let metrics_shutdown = shutdown_rx.clone();
                    compio::runtime::spawn(async move {
                        serve_metrics_http(metrics_addr, metrics_engine, metrics_shutdown).await
                    })
                });
                let main_result =
                    serve_mcp_http(addr, token, allowed_hosts, server, shutdown_rx).await;
                signal.abort();
                if let Some(task) = metrics_task {
                    match task.await {
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => {
                            tracing::warn!(%error, "metrics listener exited with error");
                        }
                        Err(error) => {
                            tracing::warn!(?error, "metrics listener task failed");
                        }
                    }
                }
                let _bound = main_result.map_err(|error| error.to_string())?;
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

fn write_stdout_line(line: &str) -> bool {
    let mut out = std::io::stdout().lock();
    match std::io::Write::write_all(&mut out, line.as_bytes())
        .and_then(|()| std::io::Write::write_all(&mut out, b"\n"))
    {
        Ok(()) => true,
        Err(error) if error.kind() == ErrorKind::BrokenPipe => false,
        Err(error) => {
            eprintln!("oxcrawl-local stdout: {error}");
            false
        }
    }
}

fn finish_pages(pages: Vec<LocalPage>) -> ExitCode {
    match serde_json::to_string(&pages) {
        Ok(json) => {
            if !write_stdout_line(&json) {
                return ExitCode::SUCCESS;
            }
        }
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

async fn print_status(as_json: bool, explicit_data_dir: Option<&std::path::Path>) -> ExitCode {
    let policy = match LocalPolicy::load(Overrides::default()).await {
        Ok(policy) => policy,
        Err(error) => {
            eprintln!("oxcrawl-local: {error}");
            return ExitCode::FAILURE;
        }
    };
    let browser = browser_status();
    let data_dir = resolve_data_dir(explicit_data_dir);

    #[cfg(unix)]
    let (resident_info, live_stats) = match resident_status() {
        Ok(status) => {
            let live = if status.running {
                resident_stats().await.ok().flatten()
            } else {
                None
            };
            (Some(status), live)
        }
        Err(error) => {
            eprintln!("oxcrawl-local: {error}");
            return ExitCode::FAILURE;
        }
    };
    #[cfg(not(unix))]
    let live_stats: Option<oxcrawl_local::StatsSnapshot> = None;

    let persisted = if live_stats.is_none()
        && let Some(dir) = data_dir.as_deref()
    {
        read_persisted_counters(dir).await
    } else {
        None
    };

    if as_json {
        #[cfg(unix)]
        let resident_json = resident_info.as_ref().map(|status| {
            serde_json::json!({
                "running": status.running,
                "pid": status.pid,
                "socket": status.socket.display().to_string(),
                "log_file": status.log_file.display().to_string(),
                "io": status.backend,
            })
        });
        #[cfg(not(unix))]
        let resident_json = serde_json::json!({
            "running": false,
            "available": false,
            "io": driver_label(),
        });
        let report = serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "user_agent": policy.user_agent,
            "browser": browser,
            "browser_available": browser != "none",
            "data_dir": data_dir.as_ref().map(|p| p.display().to_string()),
            "resident": resident_json,
            "stats": live_stats,
            "persisted_stats": persisted,
        });
        match serde_json::to_string_pretty(&report) {
            Ok(encoded) => {
                let _ = write_stdout_line(&encoded);
                return ExitCode::SUCCESS;
            }
            Err(error) => {
                eprintln!("oxcrawl-local: {error}");
                return ExitCode::FAILURE;
            }
        }
    }

    let mut lines = vec![
        format!("version: {}", env!("CARGO_PKG_VERSION")),
        format!("user_agent: {}", policy.user_agent),
        format!("browser: {browser}"),
    ];
    if browser == "none" {
        lines.push(browser_requirement());
    }
    if let Some(dir) = &data_dir {
        lines.push(format!("data_dir: {}", dir.display()));
    }
    #[cfg(unix)]
    if let Some(status) = resident_info {
        lines.push(format!("socket: {}", status.socket.display()));
        lines.push(format!("log_file: {}", status.log_file.display()));
        if status.running {
            lines.push("resident: running".to_owned());
            if let Some(pid) = status.pid {
                lines.push(format!("pid: {pid}"));
            }
        } else {
            lines.push("resident: stopped".to_owned());
        }
        lines.push(format!("io: {}", status.backend));
    }
    #[cfg(not(unix))]
    {
        lines.push("resident: unavailable".to_owned());
        lines.push(format!("io: {}", driver_label()));
    }
    if let Some(stats) = live_stats {
        lines.push(format!("uptime_secs: {}", stats.uptime_secs));
        lines.push(format!("in_flight_fetches: {}", stats.in_flight_fetches));
        lines.push(format!(
            "fetches: total={} (http={} browser={} success={} error={})",
            stats.fetch_total,
            stats.fetch_http_total,
            stats.fetch_browser_total,
            stats.fetch_success_total,
            stats.fetch_error_total
        ));
        lines.push(format!(
            "fetch_latency_ms: avg={} http_p50={} http_p95={} browser_p95={}",
            stats.fetch_avg_duration_ms,
            stats.fetch_http_latency.p50_ms,
            stats.fetch_http_latency.p95_ms,
            stats.fetch_browser_latency.p95_ms
        ));
        lines.push(format!(
            "crawls: total={} active={} pages={}",
            stats.crawl_total, stats.active_crawls, stats.crawl_pages_total
        ));
    } else if let Some(counters) = persisted {
        lines.push(format!(
            "persisted_fetches: total={} (http={} browser={} success={} error={})",
            counters.fetch_total,
            counters.fetch_http_total,
            counters.fetch_browser_total,
            counters.fetch_success_total,
            counters.fetch_error_total
        ));
        lines.push(format!(
            "persisted_crawls: total={} pages={}",
            counters.crawl_total, counters.crawl_pages_total
        ));
    }
    for line in lines {
        if !write_stdout_line(&line) {
            break;
        }
    }
    ExitCode::SUCCESS
}

async fn stop_local() -> Result<ExitCode, String> {
    #[cfg(unix)]
    {
        stop_resident().await.map_err(|error| error.to_string())?;
        let _ = write_stdout_line("resident: stopped");
        Ok(ExitCode::SUCCESS)
    }
    #[cfg(not(unix))]
    {
        Err("the resident crawler is only available on Unix".into())
    }
}

fn finish_page(page: LocalPage) -> ExitCode {
    if page.success {
        let _ = write_stdout_line(&page.markdown);
        ExitCode::SUCCESS
    } else {
        let code = page.failure_code.unwrap_or_else(|| "fetch_failed".into());
        eprintln!("{}: {code}: {}", page.url, page.message);
        ExitCode::from(1)
    }
}

fn current_utc_date() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format_utc_date_from_days((secs / 86_400) as i64)
}

fn format_utc_date_from_days(days_since_epoch: i64) -> String {
    // Howard Hinnant's civil-from-days algorithm (UTC, proleptic Gregorian).
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}")
}

async fn run_bench(
    urls: Vec<String>,
    allow_private_override: Option<bool>,
) -> Result<ExitCode, String> {
    oxcrawl_async::orchestrator::bind();
    let engine = bootstrap_with_options(
        None,
        Overrides {
            user_agent: None,
            allow_private_ips: allow_private_override,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    let settings = engine.policy().clone();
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

    // Clear DNS and connection caches before each group so both measure cold-start fairly.
    clear_caches();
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

    clear_caches();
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
        "measured_at": current_utc_date(),
        "system": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "driver": driver_label(),
        "urls": urls,
        "oxcrawl": latency_report(parallel_wall, &parallel),
        "web_fetch_shaped": latency_report(sequential_wall, &sequential),
        "note": "Both groups run with cleared DNS and connection caches. web_fetch_shaped is one GET at a time with tags removed, on this machine. A built-in web_fetch call also waits on the model provider, which this measurement does not include."
    });
    let encoded = serde_json::to_string_pretty(&report).map_err(|error| error.to_string())?;
    let _ = write_stdout_line(&encoded);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_utc_date_from_days_matches_calendar() {
        assert_eq!(format_utc_date_from_days(0), "1970-01-01");
        assert_eq!(format_utc_date_from_days(20_817), "2026-12-30");
    }
}
