//! Local browser rendering through a browser already installed on this machine.
//!
//! Chrome, Edge, and Chromium speak the DevTools protocol. The debugging
//! socket stays on compio. Frame parsing runs on the Tokio island. Firefox and
//! Safari are detected so the error can name them; they are not launched.
//! The regional worker keeps its own Chromium lookup and does not call this.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use tokio_tungstenite::tungstenite::Message;
use url::Url;

use crate::polling::{http_get, http_put, validate_public_url};
use crate::timing::{PageTiming, ProgressTx, elapsed_ms, emit_stage};
use crate::{LocalPage, PageQuery};

const INSTALL: &str = "Browser rendering needs Google Chrome, Microsoft Edge, or Chromium installed on this computer. Install one of them, then retry fetch_mode=browser.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledBrowser {
    pub name: &'static str,
    pub path: PathBuf,
}

/// First usable browser in the order Chrome, Edge, Chromium.
///
/// The result is cached for the lifetime of the process so periodic `/healthz`
/// and `/readyz` probes do not repeatedly scan `$PATH`.
pub fn find_browser() -> Option<InstalledBrowser> {
    static DETECTED: OnceLock<Option<InstalledBrowser>> = OnceLock::new();
    DETECTED
        .get_or_init(|| {
            choose(&installed_candidates()).map(|browser| InstalledBrowser {
                name: browser.name,
                path: browser.path.clone(),
            })
        })
        .clone()
}

pub fn status_line() -> String {
    match find_browser() {
        Some(browser) => format!("{} {}", browser.name, browser.path.display()),
        None => "none".to_owned(),
    }
}

pub fn requirement_message() -> String {
    if other_browser_installed() {
        format!("Found Firefox or Safari. {INSTALL}")
    } else {
        INSTALL.to_owned()
    }
}

pub fn browser_available() -> bool {
    find_browser().is_some()
}

#[derive(Default)]
struct BrowserTimingParts {
    browser_launch_ms: Option<f64>,
    target_create_ms: Option<f64>,
    page_load_ms: Option<f64>,
    dom_eval_ms: Option<f64>,
}

pub(crate) async fn render_document_with_progress(
    query: &PageQuery,
    progress: Option<&ProgressTx>,
) -> crate::polling::PageDocument {
    let overall_started = Instant::now();
    let parsed_url = match Url::parse(&query.url) {
        Ok(url) if url.scheme() == "http" || url.scheme() == "https" => url,
        _ => {
            return crate::polling::PageDocument {
                page: LocalPage::failed(
                    &query.url,
                    "invalid_url",
                    "validation",
                    "url must be an http or https URL",
                ),
                links: Vec::new(),
            };
        }
    };
    if let Err(error) = validate_public_url(&parsed_url, query.allow_private_ips).await {
        let mut page = LocalPage::failed(&query.url, "ssrf_blocked", "validation", error);
        page.timing = Some(PageTiming {
            mode: "browser".to_owned(),
            total_ms: elapsed_ms(overall_started),
            ..PageTiming::default()
        });
        return crate::polling::PageDocument {
            page,
            links: Vec::new(),
        };
    }
    let Some(browser) = find_browser() else {
        let mut page = LocalPage::failed(
            &query.url,
            "browser_unavailable",
            "browser",
            requirement_message(),
        );
        page.timing = Some(PageTiming {
            mode: "browser".to_owned(),
            total_ms: elapsed_ms(overall_started),
            ..PageTiming::default()
        });
        return crate::polling::PageDocument {
            page,
            links: Vec::new(),
        };
    };
    let mut parts = BrowserTimingParts::default();
    match render_html(&browser, query, overall_started, progress, &mut parts).await {
        Ok((final_url, html)) => {
            let response_bytes = html.len();
            let parse_started = Instant::now();
            let (markdown, links) = crate::render::html_document(
                &query.url,
                &final_url,
                200,
                "text/html",
                html.as_bytes(),
            );
            let html_parse_ms = elapsed_ms(parse_started);
            emit_stage(
                progress,
                &final_url,
                "html_parse",
                overall_started,
                html_parse_ms,
                Some(format!(
                    "{} bytes markdown, {} links",
                    markdown.len(),
                    links.len()
                )),
            );
            let timing = PageTiming {
                mode: "browser".to_owned(),
                total_ms: elapsed_ms(overall_started),
                browser_launch_ms: parts.browser_launch_ms,
                target_create_ms: parts.target_create_ms,
                page_load_ms: parts.page_load_ms,
                dom_eval_ms: parts.dom_eval_ms,
                html_parse_ms: Some(html_parse_ms),
                response_bytes,
                markdown_bytes: markdown.len(),
                links_found: links.len(),
                ..PageTiming::default()
            };
            crate::polling::PageDocument {
                page: LocalPage {
                    url: query.url.clone(),
                    final_url,
                    success: true,
                    status_code: Some(200),
                    markdown,
                    failure_code: None,
                    failure_stage: None,
                    message: String::new(),
                    timing: Some(timing),
                },
                links,
            }
        }
        Err(error) => {
            let mut page = LocalPage::failed(&query.url, "fetch_failed", "browser", error);
            page.timing = Some(PageTiming {
                mode: "browser".to_owned(),
                total_ms: elapsed_ms(overall_started),
                browser_launch_ms: parts.browser_launch_ms,
                target_create_ms: parts.target_create_ms,
                page_load_ms: parts.page_load_ms,
                dom_eval_ms: parts.dom_eval_ms,
                ..PageTiming::default()
            });
            crate::polling::PageDocument {
                page,
                links: Vec::new(),
            }
        }
    }
}

struct Found {
    name: &'static str,
    path: PathBuf,
}

fn choose(found: &[Found]) -> Option<&Found> {
    for name in ["chrome", "edge", "chromium"] {
        if let Some(browser) = found.iter().find(|browser| browser.name == name) {
            return Some(browser);
        }
    }
    None
}

fn installed_candidates() -> Vec<Found> {
    let mut found = Vec::new();
    for (name, path) in search_paths() {
        if executable(&path) {
            found.push(Found { name, path });
        }
    }
    found
}

fn other_browser_installed() -> bool {
    search_paths_other().iter().any(|path| executable(path))
}

fn executable(path: &Path) -> bool {
    path.is_file()
}

fn search_paths() -> Vec<(&'static str, PathBuf)> {
    let mut paths = Vec::new();
    #[cfg(windows)]
    {
        for root in program_roots() {
            paths.push((
                "chrome",
                root.join("Google")
                    .join("Chrome")
                    .join("Application")
                    .join("chrome.exe"),
            ));
            paths.push((
                "edge",
                root.join("Microsoft")
                    .join("Edge")
                    .join("Application")
                    .join("msedge.exe"),
            ));
            paths.push((
                "chromium",
                root.join("Chromium").join("Application").join("chrome.exe"),
            ));
        }
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            let local = PathBuf::from(local);
            paths.push((
                "chrome",
                local
                    .join("Google")
                    .join("Chrome")
                    .join("Application")
                    .join("chrome.exe"),
            ));
            paths.push((
                "chromium",
                local
                    .join("Chromium")
                    .join("Application")
                    .join("chrome.exe"),
            ));
        }
    }
    #[cfg(target_os = "macos")]
    {
        for root in [PathBuf::from("/Applications"), home_applications()] {
            paths.push((
                "chrome",
                root.join("Google Chrome.app/Contents/MacOS/Google Chrome"),
            ));
            paths.push((
                "edge",
                root.join("Microsoft Edge.app/Contents/MacOS/Microsoft Edge"),
            ));
            paths.push((
                "chromium",
                root.join("Chromium.app/Contents/MacOS/Chromium"),
            ));
        }
    }
    #[cfg(unix)]
    {
        for name in [
            ("chrome", "google-chrome"),
            ("chrome", "google-chrome-stable"),
            ("edge", "microsoft-edge"),
            ("edge", "microsoft-edge-stable"),
            ("chromium", "chromium"),
            ("chromium", "chromium-browser"),
        ] {
            if let Some(path) = which(name.1) {
                paths.push((name.0, path));
            }
        }
    }
    paths
}

fn search_paths_other() -> Vec<PathBuf> {
    let mut paths = Vec::new();
    #[cfg(windows)]
    {
        for root in program_roots() {
            paths.push(root.join("Mozilla Firefox").join("firefox.exe"));
        }
    }
    #[cfg(target_os = "macos")]
    {
        for root in [PathBuf::from("/Applications"), home_applications()] {
            paths.push(root.join("Firefox.app/Contents/MacOS/firefox"));
            paths.push(root.join("Safari.app/Contents/MacOS/Safari"));
        }
    }
    #[cfg(unix)]
    {
        if let Some(path) = which("firefox") {
            paths.push(path);
        }
    }
    paths
}

#[cfg(windows)]
fn program_roots() -> Vec<PathBuf> {
    ["ProgramFiles", "ProgramFiles(x86)"]
        .into_iter()
        .filter_map(|key| std::env::var_os(key).map(PathBuf::from))
        .collect()
}

#[cfg(target_os = "macos")]
fn home_applications() -> PathBuf {
    std::env::var_os("HOME")
        .map(|home| PathBuf::from(home).join("Applications"))
        .unwrap_or_else(|| PathBuf::from("/Applications"))
}

#[cfg(unix)]
fn which(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    for directory in std::env::split_paths(&path) {
        let candidate = directory.join(name);
        if executable(&candidate) {
            return Some(candidate);
        }
    }
    None
}

const BROWSER_ENV_WHITELIST: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "TEMP",
    "TMP",
    "LANG",
    "USER",
    "SYSTEMROOT",
    "WINDIR",
    "LOCALAPPDATA",
    "PROGRAMFILES",
    "ProgramFiles(x86)",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

const NETWORK_IDLE_QUIET: Duration = Duration::from_millis(400);
const NETWORK_IDLE_CAP: Duration = Duration::from_millis(5_000);
const SELECTOR_POLL_INTERVAL: Duration = Duration::from_millis(100);

fn should_override_user_agent(user_agent: &str, explicit: bool) -> bool {
    explicit || (user_agent != "oxcrawl_local" && !user_agent.trim().is_empty())
}

pub(crate) const MAX_BROWSER_CONCURRENCY: usize = 8;

struct Launched {
    child: Child,
}

impl Drop for Launched {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct SharedBrowser {
    port: u16,
    launched: Launched,
}

fn shared_browser_slot() -> &'static tokio::sync::Mutex<Option<SharedBrowser>> {
    static SLOT: OnceLock<tokio::sync::Mutex<Option<SharedBrowser>>> = OnceLock::new();
    SLOT.get_or_init(|| tokio::sync::Mutex::new(None))
}

fn browser_permits() -> &'static tokio::sync::Semaphore {
    static PERMITS: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    PERMITS.get_or_init(|| tokio::sync::Semaphore::new(MAX_BROWSER_CONCURRENCY))
}

/// Stops the shared headless browser process, if running.
pub fn shutdown_shared_browser() {
    if let Ok(mut guard) = shared_browser_slot().try_lock() {
        let _ = guard.take();
    }
}

fn allocate_debug_port() -> Result<u16, String> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")
        .map_err(|error| format!("debug port: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| format!("debug port: {error}"))?
        .port();
    drop(listener);
    Ok(port)
}

fn spawn_browser_process(browser: &InstalledBrowser, port: u16) -> Result<Launched, String> {
    // Chromium owns and removes the implicit headless profile on exit.
    let mut command = Command::new(&browser.path);
    command
        .env_clear()
        .args([
            "--headless=new",
            "--disable-gpu",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-dev-shm-usage",
            "--disable-background-networking",
            "--disable-sync",
            "--disable-extensions",
            "--disable-default-apps",
            "--mute-audio",
            "--disable-background-timer-throttling",
            "--disable-renderer-backgrounding",
            &format!("--remote-debugging-port={port}"),
        ])
        .arg("about:blank")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        // SAFETY: geteuid reads the effective user id without mutating process state.
        if unsafe { libc::geteuid() } == 0 {
            command.args(["--no-sandbox", "--disable-setuid-sandbox"]);
        }
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: prctl(PR_SET_PDEATHSIG, SIGTERM) is async-signal-safe and ensures
        // the headless browser exits if oxcrawl-local terminates unexpectedly.
        unsafe {
            command.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
                Ok(())
            });
        }
    }
    for key in BROWSER_ENV_WHITELIST {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    let child = command
        .spawn()
        .map_err(|error| format!("start {}: {error}", browser.path.display()))?;
    Ok(Launched { child })
}

async fn ensure_shared_browser(
    browser: &InstalledBrowser,
    budget: Duration,
) -> Result<(u16, bool), String> {
    let mut guard = shared_browser_slot().lock().await;
    if let Some(existing) = guard.as_mut() {
        let alive = matches!(existing.launched.child.try_wait(), Ok(None));
        if alive {
            return Ok((existing.port, true));
        }
        *guard = None;
    }
    let port = allocate_debug_port()?;
    let mut launched = spawn_browser_process(browser, port)?;
    let version_url = format!("http://127.0.0.1:{port}/json/version");
    let started = Instant::now();
    loop {
        if let Ok(Some(status)) = launched.child.try_wait() {
            return Err(format!(
                "{} exited before opening a debugging port ({status})",
                browser.name
            ));
        }
        if started.elapsed() > budget {
            return Err(format!("{} did not open a debugging port", browser.name));
        }
        if http_get(&version_url).await.is_ok() {
            break;
        }
        oxcrawl_async::time::sleep(Duration::from_millis(15)).await;
    }
    *guard = Some(SharedBrowser { port, launched });
    Ok((port, false))
}

async fn invalidate_shared_browser(port: u16) {
    let mut guard = shared_browser_slot().lock().await;
    if guard.as_ref().is_some_and(|browser| browser.port == port) {
        *guard = None;
    }
}

async fn render_html(
    browser: &InstalledBrowser,
    query: &PageQuery,
    overall_started: Instant,
    progress: Option<&ProgressTx>,
    parts: &mut BrowserTimingParts,
) -> Result<(String, String), String> {
    let budget = Duration::from_millis(query.page_timeout_ms);
    let _permit = oxcrawl_async::timeout(budget, browser_permits().acquire())
        .await
        .map_err(|_| "browser concurrency queue timed out".to_owned())?
        .map_err(|_| "browser pool closed".to_owned())?;

    let launch_started = Instant::now();
    let remaining = budget.saturating_sub(overall_started.elapsed());
    if remaining.is_zero() {
        return Err("browser page timed out".into());
    }
    let (mut port, reused) = match ensure_shared_browser(browser, remaining).await {
        Ok(res) => res,
        Err(error) => {
            parts.browser_launch_ms = Some(elapsed_ms(launch_started));
            return Err(error);
        }
    };
    let launch_ms = if reused {
        0.0
    } else {
        elapsed_ms(launch_started)
    };
    parts.browser_launch_ms = Some(launch_ms);
    emit_stage(
        progress,
        &query.url,
        "browser_launch",
        overall_started,
        launch_ms,
        Some(if reused {
            format!("{} (reused)", browser.name)
        } else {
            browser.name.to_owned()
        }),
    );

    let target_started = Instant::now();
    let created = match http_put(&format!("http://127.0.0.1:{port}/json/new?about:blank")).await {
        Ok(body) => body,
        Err(_) if reused => {
            invalidate_shared_browser(port).await;
            let remaining = budget.saturating_sub(overall_started.elapsed());
            if remaining.is_zero() {
                return Err("browser page timed out".into());
            }
            let (new_port, _) = ensure_shared_browser(browser, remaining).await?;
            port = new_port;
            http_put(&format!("http://127.0.0.1:{port}/json/new?about:blank")).await?
        }
        Err(error) => return Err(error),
    };
    let (target_id, socket) = target_info(&created)?;
    let remaining = budget.saturating_sub(overall_started.elapsed());
    if remaining.is_zero() {
        close_target(port, &target_id).await;
        return Err("browser page timed out".into());
    }
    let result = cdp_html(
        port,
        &socket,
        query,
        remaining,
        target_started,
        overall_started,
        progress.cloned(),
    )
    .await;
    close_target(port, &target_id).await;
    let (final_url, html, target_ms, load_ms, eval_ms) = result?;
    parts.target_create_ms = Some(target_ms);
    parts.page_load_ms = Some(load_ms);
    parts.dom_eval_ms = Some(eval_ms);
    Ok((final_url, html))
}

async fn close_target(port: u16, target_id: &str) {
    if target_id.is_empty() {
        return;
    }
    let close_url = format!("http://127.0.0.1:{port}/json/close/{target_id}");
    let _ = oxcrawl_async::timeout(Duration::from_secs(2), http_get(&close_url)).await;
}

fn target_info(body: &str) -> Result<(String, String), String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|error| format!("browser target: {error}"))?;
    let id = value
        .get("id")
        .and_then(|item| item.as_str())
        .unwrap_or("")
        .to_owned();
    let url = value
        .get("webSocketDebuggerUrl")
        .and_then(|item| item.as_str())
        .ok_or_else(|| "browser target has no debugging socket".to_owned())?;
    let parsed = Url::parse(url).map_err(|error| format!("browser socket: {error}"))?;
    let path = parsed.path();
    if path.is_empty() {
        return Err("browser socket has no path".into());
    }
    Ok((id, path.to_owned()))
}

struct CdpOptions {
    page_url: String,
    user_agent_override: Option<String>,
    allow_private_ips: bool,
    wait_ms: Option<u64>,
    wait_for_selector: Option<String>,
    deadline: Instant,
}

type UrlCheckTx = tokio::sync::mpsc::Sender<(Url, tokio::sync::oneshot::Sender<bool>)>;

#[allow(clippy::too_many_arguments)]
async fn cdp_html(
    port: u16,
    socket_path: &str,
    query: &PageQuery,
    budget: Duration,
    target_started: Instant,
    overall_started: Instant,
    progress: Option<ProgressTx>,
) -> Result<(String, String, f64, f64, f64), String> {
    let stream = oxcrawl_async::timeout(
        budget,
        compio::net::TcpStream::connect(("127.0.0.1".to_owned(), port)),
    )
    .await
    .map_err(|_| "browser debugging port timed out".to_owned())?
    .map_err(|error| format!("browser debugging port: {error}"))?;
    let (duplex, pump_io) = tokio::io::duplex(256 * 1024);
    let pump = crate::bridge::pump_tcp(stream, pump_io);
    let path = socket_path.to_owned();
    let user_agent_override =
        should_override_user_agent(&query.user_agent, query.user_agent_explicit)
            .then(|| query.user_agent.clone());
    let options = CdpOptions {
        page_url: query.url.clone(),
        user_agent_override,
        allow_private_ips: query.allow_private_ips,
        wait_ms: query.wait_ms,
        wait_for_selector: query.wait_for_selector.clone(),
        deadline: Instant::now() + budget,
    };
    let (url_check_tx, mut url_check_rx) =
        tokio::sync::mpsc::channel::<(Url, tokio::sync::oneshot::Sender<bool>)>(64);
    let allow_private = query.allow_private_ips;
    let checker = compio::runtime::spawn(async move {
        while let Some((url, reply)) = url_check_rx.recv().await {
            let allowed = validate_public_url(&url, allow_private).await.is_ok();
            let _ = reply.send(allowed);
        }
    });
    let talk = oxcrawl_async::hyper_exec::serve_on_island(async move {
        read_html(
            duplex,
            port,
            &path,
            options,
            url_check_tx,
            target_started,
            overall_started,
            progress.as_ref(),
        )
        .await
    });
    oxcrawl_async::pin!(pump, talk);
    let outcome = oxcrawl_async::timeout(budget, async {
        oxcrawl_async::select! {
            result = &mut talk => result,
            pump_result = &mut pump => {
                // `read_html` drops `duplex` right before returning `Ok(html)`,
                // which can let `pump` return `Ok(())` first. Wait for `talk`
                // so a completed document is not mistaken for an early close.
                match talk.await {
                    Ok(html) => Ok(html),
                    Err(talk_error) => match pump_result {
                        Err(pump_error) => Err(pump_error.to_string()),
                        Ok(()) => Err(talk_error),
                    },
                }
            }
        }
    })
    .await
    .map_err(|_| "browser page timed out".to_owned())?;
    checker.detach();
    let (final_url, html, target_ms, load_ms, eval_ms) = outcome?;
    if html.is_empty() {
        return Err("browser closed before the page was read".into());
    }
    Ok((final_url, html, target_ms, load_ms, eval_ms))
}

#[derive(PartialEq, Eq)]
enum CdpPhase {
    Loading,
    NetworkIdle,
    WaitSelector,
    WaitExtra,
    Evaluating,
}

#[allow(clippy::too_many_arguments)]
async fn read_html(
    stream: tokio::io::DuplexStream,
    port: u16,
    socket_path: &str,
    options: CdpOptions,
    url_check_tx: UrlCheckTx,
    target_started: Instant,
    overall_started: Instant,
    progress: Option<&ProgressTx>,
) -> Result<(String, String, f64, f64, f64), String> {
    use futures_util::{SinkExt, StreamExt};
    let request = format!("ws://127.0.0.1:{port}{socket_path}");
    let (mut socket, _) = tokio_tungstenite::client_async(&request, stream)
        .await
        .map_err(|error| format!("browser socket: {error}"))?;
    let target_ms = elapsed_ms(target_started);
    emit_stage(
        progress,
        &options.page_url,
        "target_create",
        overall_started,
        target_ms,
        None,
    );
    let mut next_id = 1u64;
    let mut alloc_id = || {
        let id = next_id;
        next_id += 1;
        id
    };

    let load_started = Instant::now();
    let page_enable_id = alloc_id();
    socket
        .send(Message::Text(
            serde_json::json!({"id": page_enable_id, "method": "Page.enable"})
                .to_string()
                .into(),
        ))
        .await
        .map_err(|error| format!("browser command: {error}"))?;

    let net_enable_id = alloc_id();
    socket
        .send(Message::Text(
            serde_json::json!({"id": net_enable_id, "method": "Network.enable"})
                .to_string()
                .into(),
        ))
        .await
        .map_err(|error| format!("browser network enable: {error}"))?;

    if !options.allow_private_ips {
        let fetch_enable_id = alloc_id();
        socket
            .send(Message::Text(
                serde_json::json!({
                    "id": fetch_enable_id,
                    "method": "Fetch.enable",
                    "params": {"patterns": [{"urlPattern": "*"}]}
                })
                .to_string()
                .into(),
            ))
            .await
            .map_err(|error| format!("browser fetch enable: {error}"))?;
    }

    if let Some(ua) = &options.user_agent_override {
        let ua_id = alloc_id();
        let set_ua = serde_json::json!({
            "id": ua_id,
            "method": "Emulation.setUserAgentOverride",
            "params": {"userAgent": ua}
        });
        socket
            .send(Message::Text(set_ua.to_string().into()))
            .await
            .map_err(|error| format!("browser user-agent: {error}"))?;
    }

    let navigate_id = alloc_id();
    let navigate = serde_json::json!({
        "id": navigate_id,
        "method": "Page.navigate",
        "params": {"url": options.page_url}
    });
    socket
        .send(Message::Text(navigate.to_string().into()))
        .await
        .map_err(|error| format!("browser navigate: {error}"))?;

    let mut phase = CdpPhase::Loading;
    let mut in_flight: HashSet<String> = HashSet::new();
    let mut load_ms = 0.0;
    let mut idle_cap_at = Instant::now();
    let mut quiet_since: Option<Instant> = None;
    let mut extra_wait_until = Instant::now();
    let mut selector_eval_id: Option<u64> = None;
    let mut last_selector_poll = Instant::now();
    let mut final_eval_id: Option<u64> = None;
    let mut eval_started = Instant::now();
    let selector_expr = options.wait_for_selector.as_ref().map(|selector| {
        let escaped = serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".to_owned());
        format!("Boolean(document.querySelector({escaped}))")
    });

    loop {
        let tick = match phase {
            CdpPhase::Loading | CdpPhase::Evaluating => Duration::from_millis(250),
            CdpPhase::NetworkIdle => Duration::from_millis(50),
            CdpPhase::WaitSelector => SELECTOR_POLL_INTERVAL,
            CdpPhase::WaitExtra => extra_wait_until
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100))
                .max(Duration::from_millis(10)),
        };

        let incoming = tokio::time::timeout(tick, socket.next()).await;
        if let Ok(Some(message)) = incoming {
            let message = message.map_err(|error| format!("browser frame: {error}"))?;
            if let Message::Text(text) = message
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
            {
                let msg_id = value.get("id").and_then(|item| item.as_u64());
                let method = value.get("method").and_then(|item| item.as_str());

                if msg_id == Some(navigate_id) {
                    if let Some(error_text) = value
                        .pointer("/result/errorText")
                        .and_then(|item| item.as_str())
                        .filter(|text| !text.is_empty())
                    {
                        return Err(format!("browser navigation failed: {error_text}"));
                    }
                    if let Some(error_msg) = value
                        .pointer("/error/message")
                        .and_then(|item| item.as_str())
                    {
                        return Err(format!("browser navigation failed: {error_msg}"));
                    }
                }

                if method == Some("Fetch.requestPaused")
                    && let Some(req_id) = value
                        .pointer("/params/requestId")
                        .and_then(|item| item.as_str())
                {
                    let req_url = value
                        .pointer("/params/request/url")
                        .and_then(|item| item.as_str())
                        .unwrap_or("");
                    let allowed = if options.allow_private_ips {
                        true
                    } else if let Ok(parsed) = Url::parse(req_url) {
                        if matches!(parsed.scheme(), "http" | "https") {
                            let (tx, rx) = tokio::sync::oneshot::channel();
                            if url_check_tx.send((parsed, tx)).await.is_ok() {
                                rx.await.unwrap_or(false)
                            } else {
                                false
                            }
                        } else {
                            true
                        }
                    } else {
                        true
                    };
                    let cmd_id = alloc_id();
                    let cmd = if allowed {
                        serde_json::json!({
                            "id": cmd_id,
                            "method": "Fetch.continueRequest",
                            "params": {"requestId": req_id}
                        })
                    } else {
                        serde_json::json!({
                            "id": cmd_id,
                            "method": "Fetch.failRequest",
                            "params": {"requestId": req_id, "errorReason": "BlockedByClient"}
                        })
                    };
                    socket
                        .send(Message::Text(cmd.to_string().into()))
                        .await
                        .map_err(|error| format!("browser fetch reply: {error}"))?;
                }

                if method == Some("Network.requestWillBeSent") {
                    let kind = value
                        .pointer("/params/type")
                        .and_then(|item| item.as_str())
                        .unwrap_or("");
                    if matches!(kind, "XHR" | "Fetch" | "Document" | "Script")
                        && let Some(req_id) = value
                            .pointer("/params/requestId")
                            .and_then(|item| item.as_str())
                    {
                        in_flight.insert(req_id.to_owned());
                        quiet_since = None;
                    }
                } else if matches!(
                    method,
                    Some("Network.loadingFinished" | "Network.loadingFailed")
                ) && let Some(req_id) = value
                    .pointer("/params/requestId")
                    .and_then(|item| item.as_str())
                {
                    in_flight.remove(req_id);
                }

                if method == Some("Page.loadEventFired") && phase == CdpPhase::Loading {
                    load_ms = elapsed_ms(load_started);
                    emit_stage(
                        progress,
                        &options.page_url,
                        "page_load",
                        overall_started,
                        load_ms,
                        None,
                    );
                    let remaining = options.deadline.saturating_duration_since(Instant::now());
                    idle_cap_at = Instant::now() + remaining.min(NETWORK_IDLE_CAP);
                    quiet_since = in_flight.is_empty().then(Instant::now);
                    phase = CdpPhase::NetworkIdle;
                }

                if selector_eval_id.is_some() && msg_id == selector_eval_id {
                    selector_eval_id = None;
                    let matched = value
                        .pointer("/result/result/value")
                        .and_then(|item| item.as_bool())
                        .unwrap_or(false);
                    if matched {
                        phase = advance_after_selector(
                            options.wait_ms,
                            options.deadline,
                            &mut extra_wait_until,
                        );
                    }
                }

                if final_eval_id.is_some() && msg_id == final_eval_id {
                    let eval_ms = elapsed_ms(eval_started);
                    emit_stage(
                        progress,
                        &options.page_url,
                        "dom_eval",
                        overall_started,
                        eval_ms,
                        None,
                    );
                    let raw = value
                        .pointer("/result/result/value")
                        .and_then(|item| item.as_str())
                        .unwrap_or("");
                    let parsed: serde_json::Value = serde_json::from_str(raw).unwrap_or_default();
                    let final_url = parsed
                        .get("url")
                        .and_then(|item| item.as_str())
                        .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
                        .unwrap_or(&options.page_url)
                        .to_owned();
                    let html = parsed
                        .get("html")
                        .and_then(|item| item.as_str())
                        .unwrap_or("")
                        .to_owned();
                    if html.is_empty() {
                        return Err("browser returned an empty document".into());
                    }
                    return Ok((final_url, html, target_ms, load_ms, eval_ms));
                }
            }
        } else if matches!(incoming, Ok(None)) {
            break;
        }

        let now = Instant::now();
        match phase {
            CdpPhase::NetworkIdle => {
                if in_flight.is_empty() {
                    let since = *quiet_since.get_or_insert(now);
                    if now.duration_since(since) >= NETWORK_IDLE_QUIET || now >= idle_cap_at {
                        phase = if selector_expr.is_some() {
                            last_selector_poll =
                                now.checked_sub(SELECTOR_POLL_INTERVAL).unwrap_or(now);
                            CdpPhase::WaitSelector
                        } else {
                            advance_after_selector(
                                options.wait_ms,
                                options.deadline,
                                &mut extra_wait_until,
                            )
                        };
                    }
                } else if now >= idle_cap_at {
                    phase = if selector_expr.is_some() {
                        last_selector_poll = now.checked_sub(SELECTOR_POLL_INTERVAL).unwrap_or(now);
                        CdpPhase::WaitSelector
                    } else {
                        advance_after_selector(
                            options.wait_ms,
                            options.deadline,
                            &mut extra_wait_until,
                        )
                    };
                }
            }
            CdpPhase::WaitSelector => {
                if options.deadline.saturating_duration_since(now) <= Duration::from_millis(500) {
                    phase = advance_after_selector(
                        options.wait_ms,
                        options.deadline,
                        &mut extra_wait_until,
                    );
                } else if selector_eval_id.is_none()
                    && now.duration_since(last_selector_poll) >= SELECTOR_POLL_INTERVAL
                    && let Some(expr) = &selector_expr
                {
                    let id = alloc_id();
                    selector_eval_id = Some(id);
                    last_selector_poll = now;
                    let cmd = serde_json::json!({
                        "id": id,
                        "method": "Runtime.evaluate",
                        "params": {"expression": expr, "returnByValue": true}
                    });
                    socket
                        .send(Message::Text(cmd.to_string().into()))
                        .await
                        .map_err(|error| format!("browser selector wait: {error}"))?;
                }
            }
            CdpPhase::WaitExtra => {
                if now >= extra_wait_until {
                    phase = CdpPhase::Evaluating;
                }
            }
            CdpPhase::Loading | CdpPhase::Evaluating => {}
        }

        if phase == CdpPhase::Evaluating && final_eval_id.is_none() {
            let id = alloc_id();
            final_eval_id = Some(id);
            eval_started = Instant::now();
            let evaluate = serde_json::json!({
                "id": id,
                "method": "Runtime.evaluate",
                "params": {
                    "expression": "JSON.stringify({url:location.href,html:document.documentElement?document.documentElement.outerHTML:''})",
                    "returnByValue": true
                }
            });
            socket
                .send(Message::Text(evaluate.to_string().into()))
                .await
                .map_err(|error| format!("browser evaluate: {error}"))?;
        }
    }
    Err("browser closed before the document was read".into())
}

fn advance_after_selector(
    wait_ms: Option<u64>,
    deadline: Instant,
    extra_wait_until: &mut Instant,
) -> CdpPhase {
    if let Some(ms) = wait_ms.filter(|ms| *ms > 0) {
        let now = Instant::now();
        let remaining = deadline
            .saturating_duration_since(now)
            .saturating_sub(Duration::from_millis(500));
        let wait = Duration::from_millis(ms).min(remaining);
        if !wait.is_zero() {
            *extra_wait_until = now + wait;
            return CdpPhase::WaitExtra;
        }
    }
    CdpPhase::Evaluating
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chrome_is_preferred_over_edge_and_chromium() {
        let found = vec![
            Found {
                name: "chromium",
                path: PathBuf::from("/chromium"),
            },
            Found {
                name: "edge",
                path: PathBuf::from("/edge"),
            },
            Found {
                name: "chrome",
                path: PathBuf::from("/chrome"),
            },
        ];
        assert_eq!(choose(&found).unwrap().name, "chrome");
        let edge = &found[..2];
        assert_eq!(choose(edge).unwrap().name, "edge");
        assert!(choose(&[]).is_none());
    }

    #[test]
    fn missing_browser_tells_the_user_what_to_install() {
        let message = requirement_message();
        assert!(message.contains("Google Chrome"));
        assert!(message.contains("Microsoft Edge"));
        assert!(message.contains("Chromium"));
    }

    #[test]
    fn browser_ua_override_is_opt_in_and_proxy_envs_are_preserved() {
        assert!(!should_override_user_agent("oxcrawl_local", false));
        assert!(should_override_user_agent("oxcrawl_local", true));
        assert!(should_override_user_agent("CustomAgent/1.0", false));
        assert!(BROWSER_ENV_WHITELIST.contains(&"HTTP_PROXY"));
        assert!(BROWSER_ENV_WHITELIST.contains(&"HTTPS_PROXY"));
        assert!(BROWSER_ENV_WHITELIST.contains(&"NO_PROXY"));
        assert!(BROWSER_ENV_WHITELIST.contains(&"http_proxy"));
        assert!(BROWSER_ENV_WHITELIST.contains(&"https_proxy"));
        assert!(BROWSER_ENV_WHITELIST.contains(&"no_proxy"));
    }

    #[test]
    fn browser_mode_blocks_ssrf_before_launch() {
        let mut query = PageQuery::plain();
        query.url = "http://127.0.0.1:9090/metrics".to_owned();
        query.fetch_mode = crate::LocalFetchMode::Browser;
        query.allow_private_ips = false;
        let doc = compio::runtime::Runtime::new()
            .unwrap()
            .block_on(render_document_with_progress(&query, None));
        assert!(!doc.page.success);
        assert_eq!(doc.page.failure_code.as_deref(), Some("ssrf_blocked"));
    }
}
