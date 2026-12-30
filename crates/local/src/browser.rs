//! Local browser rendering through a browser already installed on this machine.
//!
//! Chrome, Edge, and Chromium speak the DevTools protocol. The debugging
//! socket stays on compio. Frame parsing runs on the Tokio island. Firefox and
//! Safari are detected so the error can name them; they are not launched.
//! The regional worker keeps its own Chromium lookup and does not call this.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use tokio_tungstenite::tungstenite::Message;
use url::Url;

use crate::polling::{http_get, http_put};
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
    for key in [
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
    ] {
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
        &query.url,
        &query.user_agent,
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

#[allow(clippy::too_many_arguments)]
async fn cdp_html(
    port: u16,
    socket_path: &str,
    page_url: &str,
    user_agent: &str,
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
    let page_url = page_url.to_owned();
    let user_agent = user_agent.to_owned();
    let talk = oxcrawl_async::hyper_exec::serve_on_island(async move {
        read_html(
            duplex,
            port,
            &path,
            &page_url,
            &user_agent,
            target_started,
            overall_started,
            progress.as_ref(),
        )
        .await
    });
    oxcrawl_async::pin!(pump, talk);
    let (final_url, html, target_ms, load_ms, eval_ms) = oxcrawl_async::timeout(budget, async {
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
    .map_err(|_| "browser page timed out".to_owned())??;
    if html.is_empty() {
        return Err("browser closed before the page was read".into());
    }
    Ok((final_url, html, target_ms, load_ms, eval_ms))
}

#[allow(clippy::too_many_arguments)]
async fn read_html(
    stream: tokio::io::DuplexStream,
    port: u16,
    socket_path: &str,
    page_url: &str,
    user_agent: &str,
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
        page_url,
        "target_create",
        overall_started,
        target_ms,
        None,
    );
    let load_started = Instant::now();
    socket
        .send(Message::Text(r#"{"id":1,"method":"Page.enable"}"#.into()))
        .await
        .map_err(|error| format!("browser command: {error}"))?;
    let set_ua = serde_json::json!({
        "id": 2,
        "method": "Emulation.setUserAgentOverride",
        "params": {"userAgent": user_agent}
    });
    socket
        .send(Message::Text(set_ua.to_string().into()))
        .await
        .map_err(|error| format!("browser user-agent: {error}"))?;
    let navigate = serde_json::json!({
        "id": 3,
        "method": "Page.navigate",
        "params": {"url": page_url}
    });
    socket
        .send(Message::Text(navigate.to_string().into()))
        .await
        .map_err(|error| format!("browser navigate: {error}"))?;
    let evaluate = r#"{"id":4,"method":"Runtime.evaluate","params":{"expression":"JSON.stringify({url:location.href,html:document.documentElement?document.documentElement.outerHTML:''})","returnByValue":true}}"#;
    let mut sent_evaluate = false;
    let mut load_ms = 0.0;
    let mut eval_started = Instant::now();
    while let Some(message) = socket.next().await {
        let message = message.map_err(|error| format!("browser frame: {error}"))?;
        let Message::Text(text) = message else {
            continue;
        };
        let value: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(_) => continue,
        };
        if value.get("id").and_then(|item| item.as_u64()) == Some(3) {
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
        if value.get("method").and_then(|item| item.as_str()) == Some("Page.loadEventFired")
            && !sent_evaluate
        {
            load_ms = elapsed_ms(load_started);
            emit_stage(
                progress,
                page_url,
                "page_load",
                overall_started,
                load_ms,
                None,
            );
            eval_started = Instant::now();
            socket
                .send(Message::Text(evaluate.into()))
                .await
                .map_err(|error| format!("browser evaluate: {error}"))?;
            sent_evaluate = true;
        }
        if value.get("id").and_then(|item| item.as_u64()) == Some(4) {
            let eval_ms = elapsed_ms(eval_started);
            emit_stage(
                progress,
                page_url,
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
                .unwrap_or(page_url)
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
    Err("browser closed before the document was read".into())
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
}
