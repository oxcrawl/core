//! Minimal CDP client: launch Chromium, open a tab, navigate, read HTML.
//! Screenshot and PDF use `Page.captureScreenshot` and `Page.printToPDF`.

use crate::pool::{BrowserFactory, BrowserSession};
use async_trait::async_trait;
use base64::Engine;
use crawl4rs_core::latency::Phase;
use crawl4rs_core::{
    BrowserConfig, BrowserKind, CrawlError, FetchRequest, FetchedPage, VirtualScrollConfig,
};
use crawl4rs_core::{NetworkLease, SharedNetworkPolicy};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::sync::{Notify, Semaphore, SemaphorePermit, mpsc};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::{Error as WebSocketError, Message};

const BLOCK_STREAMING_TRANSPORTS: &str = "for (const key of ['WebSocket','WebTransport','RTCPeerConnection','EventSource']) { Object.defineProperty(globalThis,key,{value:class { constructor() { throw new Error('Streaming transports are disabled by crawler policy'); } },writable:false,configurable:false}); }";

// Persistent or nested workers cannot inherit a separately verified Fetch guard.
const BLOCK_PERSISTENT_WORKERS: &str = "for(const key of ['SharedWorker']){Object.defineProperty(globalThis,key,{value:class{constructor(){throw new Error('Persistent workers disabled by crawler policy')}},writable:false,configurable:false});} if(typeof ServiceWorkerContainer!=='undefined'){Object.defineProperty(ServiceWorkerContainer.prototype,'register',{value:function(){return Promise.reject(new Error('Service workers disabled by crawler policy'))},writable:false,configurable:false});}";
const BLOCK_NESTED_WORKERS: &str = "Object.defineProperty(globalThis,'Worker',{value:class{constructor(){throw new Error('Nested workers disabled by crawler policy')}},writable:false,configurable:false});";

static BROWSER_SHUTDOWNS: Semaphore = Semaphore::const_new(4);

pub fn find_browser() -> Option<PathBuf> {
    crawl4rs_fetch_uring::find_chromium_on_path().ok().flatten()
}

pub struct CdpFactory;

#[async_trait]
impl BrowserFactory for CdpFactory {
    async fn launch(&self, cfg: &BrowserConfig) -> Result<Box<dyn BrowserSession>, CrawlError> {
        if cfg.browser_type != BrowserKind::Chromium {
            return Err(CrawlError::fetch(
                "only browser_type=chromium is available; firefox and webkit are not bundled",
            ));
        }
        if cfg.signed_transport
            && (cfg.ignore_https_errors
                || !cfg.extra_args.is_empty()
                || cfg.user_data_dir.is_some())
        {
            return Err(CrawlError::fetch(
                "signed browser transport forbids TLS bypass and custom browser flags",
            ));
        }
        let binary = crawl4rs_fetch_uring::find_chromium_on_path()?
            .ok_or_else(|| CrawlError::fetch("chromium not found on PATH; use fetch_mode=http"))?;
        let port = crawl4rs_fetch_uring::ephemeral_loopback_port().map_err(CrawlError::Io)?;
        // Chromium owns and removes the implicit headless profile on Browser.close.
        // Preserve explicitly configured profiles and the existing headed path.
        let profile = cfg.user_data_dir.as_ref().map(PathBuf::from).or_else(|| {
            (!cfg.headless).then(|| std::env::temp_dir().join(format!("crawl4rs-chrome-{port}")))
        });
        let (stderr, child_stderr) = std::io::pipe()?;
        let mut cmd = Command::new(&binary);
        if let Some(profile) = profile {
            crawl4rs_fetch_uring::create_browser_profile(profile.clone())
                .await
                .map_err(|err| CrawlError::fetch(format!("chrome profile: {err}")))?;
            cmd.arg(format!("--user-data-dir={}", profile.display()));
        }
        // Chromium executes untrusted website content. Never inherit AWS credentials,
        // signer bearer tokens, database credentials, or loader/proxy overrides.
        cmd.env_clear()
            .envs(browser_environment(std::env::vars_os()));
        cmd.arg(format!("--remote-debugging-port={port}"))
            .arg("--remote-allow-origins=*")
            .arg("--disable-gpu")
            .arg("--disable-dev-shm-usage")
            .arg("--disable-extensions")
            .arg("--disable-background-networking")
            .arg("--disable-component-update")
            .arg("--disable-sync")
            .arg("--no-pings")
            .arg("--block-new-web-contents")
            .arg("--disk-cache-size=0")
            .arg("--incognito")
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg(format!(
                "--window-size={},{}",
                cfg.viewport_width, cfg.viewport_height
            ))
            .arg(format!("--user-agent={}", cfg.user_agent))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(child_stderr))
            .kill_on_drop(true);
        // Select the same HTTP/1 transport before navigation for every guarded
        // browser. This is never a per-site fallback after an access decision.
        cmd.arg("--disable-http2").arg("--disable-quic");
        if cfg.signed_transport {
            cmd.arg("--no-proxy-server");
        }
        if cfg.headless {
            cmd.arg("--headless=new");
        }
        if std::env::var("OXCRAWL_CHROME_NO_SANDBOX")
            .or_else(|_| std::env::var("CRAWL4RS_CHROME_NO_SANDBOX"))
            .ok()
            .as_deref()
            == Some("1")
        {
            cmd.arg("--no-sandbox");
            cmd.arg("--disable-setuid-sandbox");
        }
        if cfg.ignore_https_errors {
            cmd.arg("--ignore-certificate-errors");
        }
        if let Some(proxy) = &cfg.proxy {
            cmd.arg(format!("--proxy-server={}", proxy_server(proxy)));
        }
        for arg in &cfg.extra_args {
            cmd.arg(arg);
        }
        let child = cmd
            .spawn()
            .map_err(|err| CrawlError::fetch(format!("spawn chromium: {err}")))?;
        // The Command retains its configured stderr descriptor for future spawns.
        drop(cmd);
        let (advertised, stderr) =
            crawl4rs_fetch_uring::browser_devtools_advertisement(stderr.into()).await?;
        let endpoint = devtools_endpoint(&advertised, port)?.to_string();
        let control = connect_devtools(endpoint.clone()).await?;
        Ok(Box::new(ClosingSession(Some(ChromeProcess {
            signed_transport: cfg.signed_transport,
            child,
            _stderr: stderr,
            endpoint,
            control,
            next_control_id: 1,
            active: None,
            context_disposed: false,
        }))))
    }
}

async fn connect_devtools(browser_ws: String) -> Result<PolicySocket, CrawlError> {
    let (wire, _) = connect_async(&browser_ws)
        .await
        .map_err(|err| CrawlError::fetch(format!("cdp websocket: {err}")))?;
    Ok(PolicySocket::new(wire))
}

fn browser_environment(
    variables: impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    const ALLOWED: &[&str] = &[
        "PATH",
        "HOME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "DISPLAY",
        "XAUTHORITY",
        "XDG_RUNTIME_DIR",
        "FONTCONFIG_PATH",
        "FONTCONFIG_FILE",
    ];
    variables
        .filter(|(name, _)| ALLOWED.iter().any(|allowed| name == allowed))
        .collect()
}

/// Only main-session document events establish navigation readiness. Child-frame
/// completion must not release a page whose deferred scripts are still loading.
#[derive(Default)]
struct NavigationReadiness {
    dom: bool,
    load: bool,
    loader: Option<String>,
    network_idle: bool,
    saw_data_request: bool,
    pending_content_requests: HashSet<String>,
}

impl NavigationReadiness {
    fn note_recovery_request(
        &mut self,
        method: &str,
        params: &Value,
        main_frame: Option<&str>,
        page_url: &str,
    ) {
        let Some(id) = params["requestId"].as_str() else {
            return;
        };
        match method {
            "Network.loadingFinished" | "Network.loadingFailed" => {
                self.pending_content_requests.remove(id);
            }
            "Network.requestWillBeSent" => {
                // A redirect reuses the network ID. Reclassify each hop.
                self.pending_content_requests.remove(id);
                let kind = params["type"].as_str();
                let data = matches!(kind, Some("Fetch" | "XHR"));
                let renderer = self.saw_data_request && kind == Some("Script");
                if main_frame.is_some()
                    && params["frameId"].as_str() == main_frame
                    && self.loader.is_some()
                    && params["loaderId"].as_str() == self.loader.as_deref()
                    && (data || renderer)
                    && self.pending_content_requests.len() < 128
                    && let Some(url) = params["request"]["url"].as_str()
                    && crawl4rs_core::origin(url)
                        .ok()
                        .zip(crawl4rs_core::origin(page_url).ok())
                        .is_some_and(|(resource, document)| resource == document)
                {
                    self.saw_data_request |= data;
                    self.pending_content_requests.insert(id.to_owned());
                }
            }
            _ => {}
        }
    }

    fn ready(&self, until: crawl4rs_core::WaitUntil) -> bool {
        match until {
            crawl4rs_core::WaitUntil::DomContentLoaded => self.dom,
            crawl4rs_core::WaitUntil::Default | crawl4rs_core::WaitUntil::Load => self.load,
            crawl4rs_core::WaitUntil::NetworkIdle => self.network_idle,
        }
    }

    fn note(&mut self, method: &str, params: &Value, main_frame: Option<&str>) {
        if self.loader.is_none() || main_frame.is_none() {
            return;
        }
        match method {
            "Page.frameNavigated" if params["frame"]["id"].as_str() == main_frame => {
                let frame = &params["frame"];
                if frame["url"].as_str() == Some("about:blank") {
                    return;
                }
                if let Some(loader) = frame["loaderId"].as_str().filter(|id| !id.is_empty())
                    && self.loader.as_deref() != Some(loader)
                {
                    *self = Self {
                        loader: Some(loader.into()),
                        ..Default::default()
                    };
                }
            }
            "Page.lifecycleEvent"
                if params["frameId"].as_str() == main_frame
                    && params["loaderId"].as_str() == self.loader.as_deref() =>
            {
                match params["name"].as_str() {
                    Some("DOMContentLoaded") => self.dom = true,
                    Some("load") => {
                        self.dom = true;
                        self.load = true;
                    }
                    Some("networkIdle") => self.network_idle = true,
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

struct CdpSession {
    main_frame: Option<String>,
    socket: PolicySocket,
    next_id: i64,
    session_id: String,
    events: VecDeque<Value>,
    readiness: NavigationReadiness,
    status: u16,
    final_url: String,
    headers: Vec<(String, String)>,
    last_js: Option<String>,
    network: Vec<Value>,
    console: Vec<Value>,
    action_returns: Vec<Value>,
    action_shot: Option<Vec<u8>>,
    action_pdf: Option<Vec<u8>>,
}

struct ChromeProcess {
    child: Child,
    _stderr: crawl4rs_fetch_uring::BrowserStderr,
    endpoint: String,
    signed_transport: bool,
    control: PolicySocket,
    next_control_id: i64,
    active: Option<CdpSession>,
    context_disposed: bool,
}

struct ClosingSession(Option<ChromeProcess>);

#[async_trait]
impl BrowserSession for ClosingSession {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        let process = self.0.as_mut().expect("active Chromium process");
        process.context_disposed = false;
        if process.active.is_some() {
            return Err(CrawlError::fetch(
                "previous Chromium context was not disposed",
            ));
        }
        if req.signing.is_some() && !process.signed_transport {
            return Err(CrawlError::fetch(
                "signed request requires a hardened browser session",
            ));
        }
        if req.network_policy.is_none() {
            return Err(CrawlError::Other("browser requires network policy".into()));
        }
        let deadline = tokio::time::Instant::now() + req.timeout;
        let context_setup = Phase::start("browser_context_setup");
        // Each crawl gets its own DevTools connection, event queue, policy tasks
        // and incognito context. The control connection never handles page events.
        let socket = connect_devtools(process.endpoint.clone()).await?;
        let session = process.active.insert(CdpSession::new(socket));
        session.socket.page_deadline = Some(deadline);
        let context = session.open_context().await?;
        context_setup.complete(true);
        let mut request = req.clone();
        request.timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
        let page = session.go(&request).await;
        for task in &session.socket.tasks {
            task.abort();
        }

        let cleanup_budget = deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .saturating_sub(Duration::from_millis(5))
            .min(Duration::from_millis(250));
        let cleanup = Phase::start("browser_context_dispose");
        let disposed = !cleanup_budget.is_zero()
            && timeout(cleanup_budget, async {
                cdp_call(
                    &mut process.control,
                    &mut process.next_control_id,
                    &mut VecDeque::new(),
                    None,
                    "Target.disposeBrowserContext",
                    json!({"browserContextId": context}),
                )
                .await?;
                for task in session.socket.tasks.drain(..) {
                    let _ = task.await;
                }
                Ok::<_, CrawlError>(())
            })
            .await
            .is_ok_and(|result| result.is_ok());
        cleanup.complete(disposed);
        if disposed {
            process.active = None;
            process.context_disposed = true;
        }
        page
    }

    fn guarded_context_disposed(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|process| process.context_disposed)
    }

    fn is_running(&mut self) -> bool {
        self.0
            .as_mut()
            .is_some_and(|process| matches!(process.child.try_wait(), Ok(None)))
    }
}

impl Drop for ClosingSession {
    fn drop(&mut self) {
        let Some(mut process) = self.0.take() else {
            return;
        };
        if let Some(session) = &process.active {
            for task in &session.socket.tasks {
                task.abort();
            }
        }
        let (Ok(handle), Ok(permit)) = (
            tokio::runtime::Handle::try_current(),
            BROWSER_SHUTDOWNS.try_acquire(),
        ) else {
            // The child has kill_on_drop set.
            return;
        };
        handle.spawn(async move {
            // Do not service additional policy requests. Keep existing
            // network leases in the socket until Chromium has stopped.
            let _ = timeout(Duration::from_secs(1), async {
                let close = json!({"id": process.next_control_id, "method": "Browser.close"});
                if process
                    .control
                    .wire
                    .send(Message::Text(close.to_string().into()))
                    .await
                    .is_ok()
                {
                    let _ = process.child.wait().await;
                }
            })
            .await;
            drop(process);
            drop(permit);
        });
    }
}

const CAPTURE_PROJECTED_DOM: &str = r#"((flattenShadow, inlineFrames) => {
    const root = document.documentElement;
    if (!root) return '';
    // Import into an inert document so custom elements and resources cannot run again.
    const output = document.implementation.createHTMLDocument();
    let visited = 0;
    const project = (source, depth, base) => {
        if (++visited > 50000 || depth > 128) throw new Error('DOM snapshot capacity');
        if (source.nodeType !== Node.ELEMENT_NODE) return output.importNode(source, false);
        // Keep document metadata even though the head itself is not displayed.
        if (source.localName === 'head') return output.importNode(source, true);
        const style = source.ownerDocument.defaultView.getComputedStyle(source);
        if (style.display === 'none' || style.contentVisibility === 'hidden') {
            return output.createDocumentFragment();
        }
        const textVisible = style.visibility !== 'hidden' && style.visibility !== 'collapse';
        if (textVisible && inlineFrames && source.localName === 'iframe') {
            const frame = source.contentDocument;
            if (frame?.body && (frame.URL !== 'about:blank' || !source.hasAttribute('src')
                || frame.body.firstChild)) {
                const wrapper = output.createElement('div');
                wrapper.setAttribute('data-crawl4rs-iframe', source.src || '');
                for (const attr of ['id', 'class', 'title', 'role', 'hidden', 'aria-hidden']) {
                    if (source.hasAttribute(attr)) wrapper.setAttribute(attr, source.getAttribute(attr));
                }
                const body = project(frame.body, depth + 1, frame.baseURI);
                while (body.firstChild) wrapper.appendChild(body.firstChild);
                return wrapper;
            }
        }
        if (base && source.localName === 'base') return output.createDocumentFragment();
        if (flattenShadow && source.localName === 'slot' && source.getRootNode().host) {
            const fragment = output.createDocumentFragment();
            const assigned = source.assignedNodes({flatten: true});
            for (const child of assigned.length ? assigned : source.childNodes) {
                if (textVisible || child.nodeType !== Node.TEXT_NODE) {
                    fragment.appendChild(project(child, depth + 1, base));
                }
            }
            return fragment;
        }
        const clone = output.importNode(source, false);
        if (base) {
            for (const attr of ['href', 'src', 'poster', 'data-src', 'data-original', 'data-lazy-src']) {
                const value = source.getAttribute(attr);
                if (!value?.trim()) continue;
                try {
                    const url = new URL(value, base);
                    if (url.protocol === 'https:' || url.protocol === 'http:') {
                        clone.setAttribute(attr, url.href);
                    }
                } catch (_) {}
            }
        }
        const shadow = flattenShadow ? source.shadowRoot : null;
        let container = clone;
        if (shadow) {
            container = output.createElement('div');
            container.setAttribute('data-crawl4rs-shadow', source.localName);
            clone.appendChild(container);
        }
        for (const child of (shadow || source).childNodes) {
            if (textVisible || child.nodeType !== Node.TEXT_NODE) {
                container.appendChild(project(child, depth + 1, base));
            }
        }
        // A descendant can override inherited visibility. Keep such descendants,
        // but drop the hidden element's own attributes, links and media.
        if (!textVisible) {
            const fragment = output.createDocumentFragment();
            while (container.firstChild) fragment.appendChild(container.firstChild);
            return fragment;
        }
        return clone;
    };
    return project(root, 0, null).outerHTML || '';
})"#;

const REMOVE_OVERLAYS: &str = r#"(() => {
  const selectors = [
    '#onetrust-consent-sdk', '.ot-sdk-container', '#CybotCookiebotDialog',
    '#truste-consent-track', '.qc-cmp2-container', '#didomi-host',
    '.sp_choice_type_11', '.fc-consent-root', '[class*="cookie"]', '[id*="consent"]'
  ];
  selectors.forEach((sel) => document.querySelectorAll(sel).forEach((el) => el.remove()));
})()"#;

const RECOVERY_CONTENT_READY: &str = r#"(() => {
    const main = document.querySelectorAll('main, [role="main" i]');
    const landmarks = main.length ? main : document.querySelectorAll('article');
    const regions = landmarks.length ? landmarks : [document.body];
    const skip = 'nav, footer, button, [role="navigation"], [role="contentinfo"], ' +
        '[role="toolbar"], [role="button"], [role="progressbar"], [hidden], ' +
        '[aria-hidden="true" i], script, style, template, noscript';
    let count = 0;
    let visited = 0;
    const visit = (node, parent, depth) => {
        if (++visited > 2048 || depth > 128) return;
        if (node.nodeType === Node.TEXT_NODE) {
            if (parent.checkVisibility?.({checkOpacity: true, checkVisibilityCSS: true}) !== false) {
                count += node.data.trim().length;
            }
        } else if (node.nodeType === Node.ELEMENT_NODE && !node.matches(skip)) {
            const assigned = node instanceof HTMLSlotElement && node.getRootNode() instanceof ShadowRoot
                ? node.assignedNodes({flatten: true}) : [];
            const children = assigned.length ? assigned : (node.shadowRoot || node).childNodes;
            for (const child of children) {
                visit(child, node, depth + 1);
                if (count >= 80 || visited >= 2048) break;
            }
        }
    };
    for (let index = 0; index < Math.min(32, regions.length) && visited < 2048; index++) {
        const root = regions[index];
        if (!root || root.closest(skip) || getComputedStyle(root).display === 'none') continue;
        if (main.length) {
            // A documentation shell can render its index and heading before filling
            // the single article. Wait for text inside that visible mount first.
            const articles = root.querySelectorAll('article, [role="article" i]');
            const article = articles.length === 1 ? articles[0] : null;
            if (article && !article.closest(skip)
                && article.checkVisibility?.({checkOpacity: true, checkVisibilityCSS: true}) !== false) {
                count = 0;
                visit(article, article, 0);
                if (count >= 80) return true;
                if (count === 0) continue;
            }
        }
        count = 0;
        visit(root, root, 0);
        if (count >= 80) return true;
    }
    return false;
})()"#;

const RECOVERY_FRAME_READY: &str = r#"(() => {
    const frames = document.querySelectorAll('main iframe[title], article iframe[title], [role="main" i] iframe[title]');
    for (let i = 0; i < Math.min(frames.length, 32); i++) {
        const frame = frames[i];
        if (!frame.checkVisibility({checkOpacity: true, checkVisibilityCSS: true})) continue;
        const doc = frame.contentDocument;
        const root = doc?.querySelector('main, article, [role="main" i]') || doc?.body;
        if (root?.innerText?.trim().length || root?.querySelector('img[src], video[src], audio[src]')) {
            return true;
        }
    }
    return false;
})()"#;

fn recovery_content_ready(selector: &str) -> String {
    let selector = serde_json::to_string(selector).expect("CSS selector string");
    format!(
        r#"(() => {{
            try {{
                const media = 'img[src], img[srcset], video[src], audio[src], video source[src], audio source[src]';
                const hidden = '[hidden], [aria-hidden="true" i]';
                const skipText = `script, style, template, noscript, ${{hidden}}`;
                let textBudget = 2048;
                const hasEarlyText = (target) => {{
                    if (document.readyState !== 'interactive' || textBudget <= 0) return false;
                    // Chromium can leave innerText empty while a deferred script holds DOMContentLoaded.
                    const walker = document.createTreeWalker(target, NodeFilter.SHOW_TEXT);
                    while (textBudget > 0) {{
                        const node = walker.nextNode();
                        if (!node) break;
                        textBudget--;
                        const parent = node.parentElement;
                        if (parent && !parent.closest(skipText) && node.data.slice(0, 2048).trim() &&
                            parent.checkVisibility({{checkOpacity: true, checkVisibilityCSS: true}})) {{
                            return true;
                        }}
                    }}
                    return false;
                }};
                const ready = (target) => !!target && !target.closest(hidden) &&
                    getComputedStyle(target).display !== 'none' && (!!target.innerText?.trim() ||
                    hasEarlyText(target) || target.matches(media) || !!target.querySelector(media));
                if (ready(document.querySelector({selector}))) return true;
                const roots = [document];
                let visited = 0;
                while (roots.length && visited < 2048) {{
                    const walker = document.createTreeWalker(roots.pop(), NodeFilter.SHOW_ELEMENT);
                    for (let el; visited < 2048 && (el = walker.nextNode()); visited++) {{
                        if (el.matches({selector}) && ready(el)) return true;
                        if (el.shadowRoot && !el.closest(hidden)) {{
                            if (ready(el.shadowRoot.querySelector({selector}))) return true;
                            roots.push(el.shadowRoot);
                        }}
                    }}
                }}
                return false;
            }} catch (_) {{ return false; }}
        }})()"#
    )
}

impl CdpSession {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        self.socket.policy = Some(
            req.network_policy
                .clone()
                .ok_or_else(|| CrawlError::Other("browser requires network policy".into()))?,
        );
        self.socket.identity = req.user_agent.clone();
        self.socket.primary_session = Some(self.session_id.clone());
        self.socket.text_mode = req.text_mode;
        self.socket.prioritize_content = req.recovery_wait_for_text;
        self.socket.page_deadline = Some(tokio::time::Instant::now() + req.timeout);
        self.socket.signing = req.signing.clone();
        self.socket.fatal = None;
        self.socket.denied.clear();
        self.socket.frame_denials.clear();
        self.socket.billing_child_frames.clear();
        self.socket.signals = Default::default();
        self.readiness = NavigationReadiness::default();
        self.status = 0;
        self.final_url.clear();
        self.headers.clear();
        self.events.clear();
        self.action_returns.clear();
        self.action_shot = None;
        self.action_pdf = None;
        self.call("Page.enable", json!({})).await?;
        self.call("Page.setLifecycleEventsEnabled", json!({"enabled": true}))
            .await?;
        let tree = self.call("Page.getFrameTree", json!({})).await?;
        self.main_frame = Some(
            tree["result"]["frameTree"]["frame"]["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| CrawlError::fetch("missing main browser frame"))?
                .to_owned(),
        );
        self.call("Runtime.enable", json!({})).await?;
        self.call("Network.enable", json!({})).await?;
        self.call("Page.setDownloadBehavior", json!({"behavior":"deny"}))
            .await?;
        self.call("Network.setCacheDisabled", json!({"cacheDisabled":true}))
            .await?;
        self.call("Network.setBypassServiceWorker", json!({"bypass":true}))
            .await?;
        self.call(
            "Network.setUserAgentOverride",
            json!({"userAgent":req.user_agent}),
        )
        .await?;
        self.call("Fetch.enable",json!({"patterns":[{"urlPattern":"*","requestStage":"Request"},{"urlPattern":"*","requestStage":"Response"}]})).await?;
        self.call(
            "Page.addScriptToEvaluateOnNewDocument",
            json!({"source":BLOCK_STREAMING_TRANSPORTS}),
        )
        .await?;
        if req.signing.is_some() {
            self.call(
                "Page.addScriptToEvaluateOnNewDocument",
                json!({"source":BLOCK_PERSISTENT_WORKERS}),
            )
            .await?;
            self.call(
                "Network.setBlockedURLs",
                json!({"urls":["ws://*","wss://*"]}),
            )
            .await?;
        }
        self.call(
            "Target.setAutoAttach",
            json!({"autoAttach":true,"waitForDebuggerOnStart":true,"flatten":true}),
        )
        .await?;
        if !req.headers.is_empty() {
            let mut map = serde_json::Map::new();
            for (name, value) in &req.headers {
                map.insert(name.clone(), json!(value));
            }
            let _ = self
                .call("Network.setExtraHTTPHeaders", json!({"headers": map}))
                .await;
        }
        if req.text_mode {
            let _ = self
                .call(
                    "Network.setBlockedURLs",
                    json!({"urls": ["*.png", "*.jpg", "*.jpeg", "*.gif", "*.webp", "*.svg", "*.avif", "*.mp4", "*.webm", "ws://*", "wss://*"]}),
                )
                .await;
        }
        self.apply_identity(req).await;
        for cookie in &req.cookies {
            let mut params = json!({
                "name": cookie.name,
                "value": cookie.value,
                "url": cookie.url.clone().unwrap_or_else(|| req.url.clone()),
            });
            if let Some(domain) = &cookie.domain {
                params["domain"] = json!(domain);
            }
            if let Some(path) = &cookie.path {
                params["path"] = json!(path);
            }
            let _ = self.call("Network.setCookie", params).await;
        }
        self.run_hook(req, "before").await?;
        if req.js_only {
            return Err(CrawlError::fetch(
                "js_only conflicts with mandatory fresh navigation",
            ));
        }
        let main_navigation = Phase::start("browser_main_navigation");
        let navigation = self.call("Page.navigate", json!({"url": req.url})).await?;
        if let Some(error) = navigation["result"]["errorText"]
            .as_str()
            .filter(|s| !s.is_empty())
        {
            if error == "net::ERR_BLOCKED_BY_CLIENT"
                && let Some(frame) = navigation["result"]["frameId"].as_str()
                && let Some(denial) = self.socket.pending_document_denial(&self.session_id, frame)
            {
                return Err(CrawlError::fetch(format!(
                    "browser navigation failed: {error}; document request blocked: {denial}"
                )));
            }
            return Err(CrawlError::fetch(format!(
                "browser navigation failed: {}",
                error.chars().take(256).collect::<String>()
            )));
        }
        if self.readiness.loader.is_none() {
            return Err(CrawlError::fetch(
                "browser navigation returned no document loader",
            ));
        }
        let target_ready = req
            .recovery_content_selector
            .as_deref()
            .map(recovery_content_ready);
        let loading_ready = req.recovery_loading_mount.then(|| {
            format!(
                r#"(() => {{
                    const markers = document.querySelectorAll("{marker}");
                    for (let i = 0; i < Math.min(markers.length, 32); i++) {{
                        const loader = markers[i];
                        if (loader.closest("{chrome}")) continue;
                        const mount = loader.previousElementSibling;
                        if (mount.childElementCount === 0 && !mount.textContent.trim()) return false;
                    }}
                    return {RECOVERY_CONTENT_READY};
                }})()"#,
                marker = crawl4rs_core::LOADING_MOUNT_MARKER,
                chrome = crawl4rs_core::LOADING_MOUNT_CHROME,
            )
        });
        let ready_expression = target_ready
            .as_deref()
            .or(loading_ready.as_deref())
            .unwrap_or(if req.process_iframes {
                RECOVERY_FRAME_READY
            } else {
                RECOVERY_CONTENT_READY
            });
        let stable = self.wait_until(req, ready_expression).await?;
        main_navigation.complete(true);
        self.run_hook(req, "after").await?;
        self.run_js(&req.js_code_before_wait).await?;
        let content_ready = Phase::start("browser_content_ready");
        if !stable && req.recovery_scroll && !req.scan_full_page {
            self.scroll_limited().await;
        }
        if let Some(selector) = &req.wait_for {
            self.wait_for_condition(selector, req.timeout).await?;
        } else if !stable && req.recovery_wait_for_text {
            self.wait_for_recovery_content(ready_expression, req.recovery_loading_mount)
                .await?;
        }
        content_ready.complete(true);
        if !req.delay_before_return_html.is_zero() {
            self.wait_delay(req.delay_before_return_html).await?;
        }
        if req.scan_full_page {
            self.scroll_document(req.scroll_delay).await;
        }
        if let Some(scroll) = &req.virtual_scroll {
            self.virtual_scroll(scroll).await;
        }
        if req.remove_overlay_elements {
            let _ = self.eval(REMOVE_OVERLAYS, false).await;
        }
        self.run_js(&req.js_code).await?;
        self.run_actions(req).await?;
        let mut js_result = self.last_js.clone();
        self.run_hook(req, "retrieve").await?;
        let flatten_shadow = req.flatten_shadow_dom || req.recovery_wait_for_text;
        let capture = format!(
            "{CAPTURE_PROJECTED_DOM}({flatten_shadow}, {})",
            req.process_iframes
        );
        let serialization = Phase::start("browser_dom_serialization");
        let eval = self
            .call(
                "Runtime.evaluate",
                json!({"expression": capture, "returnByValue": true}),
            )
            .await?;
        let mut html = eval["result"]["result"]["value"]
            .as_str()
            .ok_or_else(|| {
                CrawlError::fetch("could not capture rendered document within DOM limits")
            })?
            .to_owned();
        serialization.complete(true);
        if let Some(hooks) = &req.hooks {
            html = hooks.0.before_return_html(&req.url, &html).await;
        }
        let _ = &mut js_result;
        let mut screenshot = if req.screenshot {
            let shot = self
                .call("Page.captureScreenshot", json!({"format": "png"}))
                .await?;
            Some(
                decode_data(&shot)
                    .ok_or_else(|| CrawlError::fetch("missing screenshot artifact"))?,
            )
        } else {
            None
        };
        if let Some(bytes) = self.action_shot.take() {
            screenshot = Some(bytes);
        }
        let mut pdf = if req.pdf {
            let doc = self.call("Page.printToPDF", json!({})).await?;
            Some(decode_data(&doc).ok_or_else(|| CrawlError::fetch("missing PDF artifact"))?)
        } else {
            None
        };
        if let Some(bytes) = self.action_pdf.take() {
            pdf = Some(bytes);
        }
        let mhtml = if req.capture_mhtml {
            Some(
                self.call("Page.captureSnapshot", json!({"format": "mhtml"}))
                    .await?["result"]["data"]
                    .as_str()
                    .ok_or_else(|| CrawlError::fetch("missing MHTML artifact"))?
                    .to_owned(),
            )
        } else {
            None
        };
        if html.len() > 16 * 1024 * 1024
            || mhtml
                .as_ref()
                .is_some_and(|data| data.len() > 16 * 1024 * 1024)
            || screenshot
                .as_ref()
                .is_some_and(|data| data.len() > 16 * 1024 * 1024)
            || pdf
                .as_ref()
                .is_some_and(|data| data.len() > 16 * 1024 * 1024)
        {
            return Err(CrawlError::fetch("browser artifact exceeds 16MB limit"));
        }
        let status = if self.status == 0 { 200 } else { self.status };
        let final_url = if self.final_url.is_empty() {
            req.url.clone()
        } else {
            self.final_url.clone()
        };
        let mut headers = if self.headers.is_empty() {
            vec![("content-type".into(), "text/html".into())]
        } else {
            self.headers.clone()
        };
        headers.push(("content-signal".into(), self.socket.signals.header()));
        self.network.append(&mut self.socket.denied);
        Ok(FetchedPage {
            url: req.url.clone(),
            final_url,
            status,
            headers,
            body: html.into_bytes(),
            early_links: Vec::new(),
            screenshot,
            pdf,
            js_result,
            mhtml,
            network_requests: std::mem::take(&mut self.network),
            console_messages: std::mem::take(&mut self.console),
            action_returns: std::mem::take(&mut self.action_returns),
            ..FetchedPage::default()
        })
    }
}

impl CdpSession {
    fn new(socket: PolicySocket) -> Self {
        Self {
            main_frame: None,
            socket,
            next_id: 1,
            session_id: String::new(),
            events: VecDeque::new(),
            readiness: NavigationReadiness::default(),
            status: 0,
            final_url: String::new(),
            headers: Vec::new(),
            last_js: None,
            network: Vec::new(),
            console: Vec::new(),
            action_returns: Vec::new(),
            action_shot: None,
            action_pdf: None,
        }
    }

    async fn open_context(&mut self) -> Result<String, CrawlError> {
        let context = self
            .root_call(
                "Target.createBrowserContext",
                json!({"disposeOnDetach": true}),
            )
            .await?;
        let context_id = context["result"]["browserContextId"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("cdp createBrowserContext missing browserContextId"))?
            .to_string();
        let created = self
            .root_call(
                "Target.createTarget",
                json!({"url":"about:blank","browserContextId":context_id}),
            )
            .await?;
        let target_id = created["result"]["targetId"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("cdp createTarget missing targetId"))?;
        let attached = self
            .root_call(
                "Target.attachToTarget",
                json!({"targetId":target_id,"flatten":true}),
            )
            .await?;
        self.session_id = attached["result"]["sessionId"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("cdp attachToTarget missing sessionId"))?
            .to_string();
        Ok(context_id)
    }

    async fn root_call(&mut self, method: &str, params: Value) -> Result<Value, CrawlError> {
        cdp_call(
            &mut self.socket,
            &mut self.next_id,
            &mut self.events,
            None,
            method,
            params,
        )
        .await
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, CrawlError> {
        let session = self.session_id.clone();
        let value = cdp_call(
            &mut self.socket,
            &mut self.next_id,
            &mut self.events,
            Some(session.as_str()),
            method,
            params,
        )
        .await?;
        if method == "Page.navigate" {
            if let Some(frame) = value["result"]["frameId"]
                .as_str()
                .filter(|frame| !frame.is_empty())
            {
                self.main_frame = Some(frame.to_owned());
            }
            self.readiness.loader = value["result"]["loaderId"]
                .as_str()
                .filter(|loader| !loader.is_empty())
                .map(str::to_owned);
        }
        self.drain_notes();
        Ok(value)
    }

    fn drain_notes(&mut self) {
        while let Some(value) = self.events.pop_front() {
            self.note(&value);
        }
    }

    fn note(&mut self, value: &Value) {
        let method = value.get("method").and_then(|m| m.as_str()).unwrap_or("");
        if value.get("sessionId").and_then(Value::as_str) == Some(self.session_id.as_str()) {
            self.readiness
                .note(method, &value["params"], self.main_frame.as_deref());
            if self.socket.prioritize_content {
                self.readiness.note_recovery_request(
                    method,
                    &value["params"],
                    self.main_frame.as_deref(),
                    &self.final_url,
                );
            }
        }
        if (method == "Network.requestWillBeSent"
            || method == "Network.responseReceived"
            || method == "Network.loadingFailed")
            && self.network.len() < 2048
        {
            self.network.push(value.clone());
        }
        if method == "Runtime.consoleAPICalled" && self.console.len() < 2048 {
            self.console.push(value.clone());
        }
        if method == "Network.responseReceived" {
            let params = &value["params"];
            let kind = params["type"].as_str().unwrap_or("");
            if kind == "Document"
                && main_document_response(value, &self.session_id, self.main_frame.as_deref())
            {
                if let Some(status) = params["response"]["status"].as_u64() {
                    self.status = status as u16;
                }
                if let Some(url) = params["response"]["url"].as_str()
                    && !url.is_empty()
                    && url != "about:blank"
                {
                    self.final_url = url.to_string();
                }
                if let Some(map) = params["response"]["headers"].as_object() {
                    self.headers = map
                        .iter()
                        .map(|(k, v)| {
                            (k.to_ascii_lowercase(), v.as_str().unwrap_or("").to_string())
                        })
                        .collect();
                }
            }
        }
    }

    async fn wait_delay(&mut self, delay: Duration) -> Result<(), CrawlError> {
        let deadline = tokio::time::Instant::now() + delay;
        loop {
            let value = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => return Ok(()),
                value = read_cdp(&mut self.socket) => value?,
            };
            if value["sessionId"]
                .as_str()
                .is_none_or(|id| id == self.session_id)
            {
                self.note(&value);
            }
        }
    }

    async fn wait_load(
        &mut self,
        budget: Duration,
        until: crawl4rs_core::WaitUntil,
    ) -> Result<(), CrawlError> {
        self.drain_notes();
        if self.readiness.ready(until) {
            return Ok(());
        }
        let session = self.session_id.clone();
        timeout(budget, async {
            loop {
                let value = read_cdp(&mut self.socket).await?;
                if value.get("id").is_some() {
                    continue;
                }
                if let Some(sid) = value.get("sessionId").and_then(|v| v.as_str())
                    && sid != session
                {
                    continue;
                }
                self.note(&value);
                if self.readiness.ready(until) {
                    return Ok(());
                }
            }
        })
        .await
        .map_err(|_| CrawlError::fetch("load timeout"))?
    }

    async fn apply_identity(&mut self, req: &FetchRequest) {
        if !req.mobile {
            // --window-size includes browser chrome; it does not establish
            // the CSS viewport promised by BrowserConfig.
            let _ = self
                .call(
                    "Emulation.setDeviceMetricsOverride",
                    json!({
                        "width":req.browser.viewport_width,
                        "height":req.browser.viewport_height,
                        "deviceScaleFactor":1,
                        "mobile":false,
                    }),
                )
                .await;
        }
        if req.mobile {
            let _ = self
                .call(
                    "Emulation.setDeviceMetricsOverride",
                    json!({
                        "width": 390,
                        "height": 844,
                        "deviceScaleFactor": 2,
                        "mobile": true,
                    }),
                )
                .await;
            let _ = self
                .call(
                    "Emulation.setUserAgentOverride",
                    json!({"userAgent": req.user_agent, "platform": "iPhone"}),
                )
                .await;
        }
        if let Some(locale) = &req.locale {
            let _ = self
                .call("Emulation.setLocaleOverride", json!({"locale": locale}))
                .await;
        }
        if let Some(zone) = &req.timezone_id {
            let _ = self
                .call("Emulation.setTimezoneOverride", json!({"timezoneId": zone}))
                .await;
        }
        if let Some(geo) = &req.geolocation {
            let _ = self
                .call(
                    "Emulation.setGeolocationOverride",
                    json!({
                        "latitude": geo.latitude,
                        "longitude": geo.longitude,
                        "accuracy": geo.accuracy,
                    }),
                )
                .await;
        }
    }

    async fn run_hook(&mut self, req: &FetchRequest, which: &str) -> Result<(), CrawlError> {
        let Some(hooks) = &req.hooks else {
            return Ok(());
        };
        let action = match which {
            "before" => hooks.0.before_goto(&req.url).await,
            "after" => hooks.0.after_goto(&req.url).await,
            _ => hooks.0.before_retrieve_html(&req.url).await,
        };
        if !action.headers.is_empty() {
            let mut map = serde_json::Map::new();
            for (name, value) in action.headers {
                map.insert(name, json!(value));
            }
            let _ = self
                .call("Network.setExtraHTTPHeaders", json!({"headers": map}))
                .await;
        }
        self.run_js(&action.js).await
    }

    async fn wait_until(
        &mut self,
        req: &FetchRequest,
        expression: &str,
    ) -> Result<bool, CrawlError> {
        if req.recovery_early_capture
            && req.wait_for.is_none()
            && matches!(req.wait_until, crawl4rs_core::WaitUntil::DomContentLoaded)
        {
            return self.wait_for_recovery_navigation(req, expression).await;
        }
        let remaining = self
            .socket
            .page_deadline
            .map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
            .unwrap_or(req.timeout);
        self.wait_load(remaining, req.wait_until)
            .await
            .map(|()| false)
    }

    async fn wait_for_recovery_navigation(
        &mut self,
        req: &FetchRequest,
        expression: &str,
    ) -> Result<bool, CrawlError> {
        let deadline = self
            .socket
            .page_deadline
            .unwrap_or_else(|| tokio::time::Instant::now() + req.timeout);
        // Interactive means the document parser has finished, even when a
        // deferred script still holds the DOMContentLoaded event.
        let selector = serde_json::to_string(
            req.recovery_content_selector
                .as_deref()
                .unwrap_or("main, [role=main], article"),
        )
        .expect("CSS selector string");
        let sample = format!(
            r#"(() => {{
            if (document.readyState === 'loading' || !({expression})) return null;
            const landmarks = document.querySelectorAll({selector});
            const roots = landmarks.length ? landmarks : [document.body];
            const skip = 'script, style, nav, footer, [hidden], [aria-hidden="true" i]';
            let hash = 2166136261, chars = 0, visited = 0;
            for (let i = 0; i < Math.min(roots.length, 32) && visited < 256 && chars < 2048; i++) {{
                const root = roots[i];
                if (!root || root.closest(skip) || root.checkVisibility?.() === false) continue;
                const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
                while (visited++ < 256 && chars < 2048) {{
                    const node = walker.nextNode();
                    if (!node) break;
                    if (node.parentElement?.closest(skip)) continue;
                    for (const char of node.data.slice(0, 2048 - chars)) {{
                        hash = Math.imul(hash ^ char.codePointAt(0), 16777619);
                        chars++;
                    }}
                }}
            }}
            return chars ? hash >>> 0 : null;
        }})()"#
        );
        let mut stable = None;
        loop {
            self.drain_notes();
            if self.readiness.ready(req.wait_until) {
                return Ok(false);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(CrawlError::fetch("browser recovery navigation timed out")
                    .diagnosed(crawl4rs_core::FailureCode::BrowserDeadline));
            }
            if (200..300).contains(&self.status)
                && self.readiness.pending_content_requests.is_empty()
            {
                let value = self.eval(&sample, true).await?;
                self.drain_notes();
                if self.readiness.ready(req.wait_until) {
                    return Ok(false);
                }
                if let Some(hash) = value["result"]["result"]["value"].as_u64()
                    && self.readiness.pending_content_requests.is_empty()
                {
                    match stable {
                        Some((previous, since)) if previous == hash => {
                            if tokio::time::Instant::now().duration_since(since)
                                >= Duration::from_millis(200)
                            {
                                return Ok(true);
                            }
                        }
                        _ => stable = Some((hash, tokio::time::Instant::now())),
                    }
                } else {
                    stable = None;
                }
            } else {
                stable = None;
            }
            self.wait_delay(remaining.min(Duration::from_millis(50)))
                .await?;
        }
    }

    async fn wait_for_recovery_content(
        &mut self,
        expression: &str,
        loading_mount: bool,
    ) -> Result<(), CrawlError> {
        let now = tokio::time::Instant::now();
        // Leave time to serialize the DOM even if the last request never finishes.
        let available = self
            .socket
            .page_deadline
            .map(|deadline| deadline.saturating_duration_since(now))
            .unwrap_or_default()
            .saturating_sub(Duration::from_millis(500));
        let end = now + available.min(Duration::from_secs(if loading_mount { 12 } else { 6 }));
        let content_end = now + available.min(Duration::from_secs(18));
        // Hydration can be scheduled by a local timer after the last network
        // request completed. Give the DOM a short grace period before using
        // network activity to decide whether to keep waiting.
        if self
            .wait_for_expression(expression, available.min(Duration::from_secs(3)))
            .await?
        {
            return Ok(());
        }
        let mut extended = false;
        loop {
            let now = tokio::time::Instant::now();
            let content_active = !self.readiness.pending_content_requests.is_empty();
            let deadline = if now >= end && (content_active || extended) {
                // Same-origin data and scripts it triggers can be queued by the
                // publisher's request spacing. Poll the DOM after they complete.
                extended = true;
                content_end
            } else {
                end
            };
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                break;
            }
            // Includes requests paused for origin admission and authorized requests on the wire.
            let busy = !self.socket.rx.is_empty()
                || self.socket.tasks.iter().any(|task| !task.is_finished())
                || !self.socket.leases.is_empty();
            let ready = self
                .wait_for_expression(expression, remaining.min(Duration::from_millis(400)))
                .await?;
            if ready || (!content_active && (!busy || extended)) {
                break;
            }
        }
        Ok(())
    }

    async fn run_actions(&mut self, req: &FetchRequest) -> Result<(), CrawlError> {
        for action in &req.actions {
            match action {
                crawl4rs_core::PageAction::Wait { milliseconds, selector } => {
                    if let Some(ms) = milliseconds {
                        self.wait_delay(Duration::from_millis(*ms)).await?;
                    } else if let Some(selector) = selector {
                        self.wait_for_condition(selector, Duration::from_secs(30)).await?;
                    }
                }
                crawl4rs_core::PageAction::Click { selector, all } => {
                    let sel = serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".into());
                    let script = format!(
                        "(() => {{ const nodes = [...document.querySelectorAll({sel})]; if (!nodes.length) return {{ok:false, error:'missing'}}; const list = {all} ? nodes : nodes.slice(0, 1); list.forEach((el) => el.click()); return {{ok:true, count:list.length}}; }})()"
                    );
                    self.record_eval(&script).await?;
                }
                crawl4rs_core::PageAction::Write { text } => {
                    let text = serde_json::to_string(text).unwrap_or_else(|_| "\"\"".into());
                    let script = format!(
                        "(() => {{ const el = document.activeElement; if (!el) return {{ok:false}}; el.focus(); if ('value' in el) el.value = {text}; el.dispatchEvent(new InputEvent('input', {{bubbles:true}})); return {{ok:true}}; }})()"
                    );
                    self.record_eval(&script).await?;
                }
                crawl4rs_core::PageAction::Press { key } => {
                    let key = serde_json::to_string(key).unwrap_or_else(|_| "\"\"".into());
                    let script = format!(
                        "(() => {{ const el = document.activeElement || document.body; const init = {{key: {key}, bubbles:true}}; el.dispatchEvent(new KeyboardEvent('keydown', init)); el.dispatchEvent(new KeyboardEvent('keyup', init)); return {{ok:true}}; }})()"
                    );
                    self.record_eval(&script).await?;
                }
                crawl4rs_core::PageAction::Scroll { direction, selector } => {
                    let down = direction.as_deref().unwrap_or("down") != "up";
                    let dy = if down { 600 } else { -600 };
                    let script = if let Some(selector) = selector {
                        let sel = serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".into());
                        format!(
                            "(() => {{ const el = document.querySelector({sel}); if (!el) return {{ok:false}}; el.scrollBy(0, {dy}); return {{ok:true}}; }})()"
                        )
                    } else {
                        format!("(() => {{ window.scrollBy(0, {dy}); return {{ok:true}}; }})()")
                    };
                    self.record_eval(&script).await?;
                }
                crawl4rs_core::PageAction::Screenshot { .. } => {
                    if let Ok(shot) = self.call("Page.captureScreenshot", json!({"format": "png"})).await
                        && let Some(bytes) = decode_data(&shot) {
                            self.action_returns.push(json!({"type": "screenshot", "bytes": bytes.len()}));
                            self.action_shot = Some(bytes);
                        }
                }
                crawl4rs_core::PageAction::Scrape => {
                    if let Ok(eval) = self
                        .call(
                            "Runtime.evaluate",
                            json!({"expression": "document.documentElement ? document.documentElement.outerHTML : ''", "returnByValue": true}),
                        )
                        .await
                    {
                        let html = eval["result"]["result"]["value"].as_str().unwrap_or("").to_string();
                        let chars = html.chars().count();
                        let clipped: String = html.chars().take(100_000).collect();
                        self.action_returns.push(json!({"type": "scrape", "html": clipped, "chars": chars}));
                    }
                }
                crawl4rs_core::PageAction::ExecuteJavascript { script } => {
                    self.record_eval(script).await?;
                }
                crawl4rs_core::PageAction::Pdf { format, landscape } => {
                    let paper = format.as_deref().unwrap_or("Letter");
                    if let Ok(doc) = self
                        .call(
                            "Page.printToPDF",
                            json!({"paperFormat": paper, "landscape": landscape}),
                        )
                        .await
                        && let Some(bytes) = decode_data(&doc) {
                            self.action_returns.push(json!({"type": "pdf", "bytes": bytes.len()}));
                            self.action_pdf = Some(bytes);
                        }
                }
            }
        }
        Ok(())
    }

    async fn record_eval(&mut self, script: &str) -> Result<(), CrawlError> {
        let value = self.eval(script, true).await?;
        let returned = value["result"]["result"]["value"].clone();
        self.action_returns.push(returned.clone());
        self.last_js = Some(returned.to_string());
        if returned["ok"] == false {
            return Err(CrawlError::fetch(format!(
                "browser action failed: {returned}"
            )));
        }
        Ok(())
    }

    async fn run_js(&mut self, scripts: &[String]) -> Result<(), CrawlError> {
        for code in scripts {
            let value = self.eval(code, true).await?;
            self.last_js = Some(value.to_string());
        }
        Ok(())
    }

    async fn eval(&mut self, expression: &str, value: bool) -> Result<Value, CrawlError> {
        let response = self
            .call(
                "Runtime.evaluate",
                json!({"expression": expression, "returnByValue": value, "awaitPromise": true}),
            )
            .await?;
        if !response["result"]["exceptionDetails"].is_null() {
            return Err(CrawlError::fetch("browser JavaScript evaluation failed"));
        }
        Ok(response)
    }

    async fn scroll_limited(&mut self) {
        let expr = r#"(async () => {
            const step = window.innerHeight || 800;
            for (let i = 1; i <= 2; i++) {
                window.scrollTo(0, step * i);
                await new Promise((resolve) => setTimeout(resolve, 50));
            }
        })()"#;
        let _ = self.eval(expr, false).await;
    }

    async fn scroll_document(&mut self, delay: Duration) {
        let ms = delay.as_millis();
        let expr = format!(
            r#"(async () => {{
                const step = window.innerHeight || 800;
                const height = Math.max(document.body.scrollHeight, document.documentElement.scrollHeight);
                for (let y = 0, count = 0; y < height && count < 100; y += step, count++) {{
                    window.scrollTo(0, y);
                    await new Promise((resolve) => setTimeout(resolve, {ms}));
                }}
            }})()"#
        );
        let _ = self.eval(&expr, false).await;
    }

    async fn virtual_scroll(&mut self, scroll: &VirtualScrollConfig) {
        let by = if scroll.scroll_by == "page_height" {
            "window.innerHeight".to_string()
        } else if scroll.scroll_by == "container_height" {
            "el.clientHeight".to_string()
        } else {
            scroll.scroll_by.clone()
        };
        let expr = format!(
            r#"(async () => {{
                const el = document.querySelector({});
                if (!el) return;
                for (let i = 0; i < {}; i++) {{
                    el.scrollBy(0, {by});
                    await new Promise((resolve) => setTimeout(resolve, {}));
                }}
            }})()"#,
            serde_json::to_string(&scroll.container_selector).unwrap_or_else(|_| "\"\"".into()),
            scroll.scroll_count,
            scroll.wait_after_scroll_ms,
        );
        let _ = self.eval(&expr, false).await;
    }

    async fn wait_for_condition(&mut self, spec: &str, budget: Duration) -> Result<(), CrawlError> {
        let expr = if let Some(js) = spec.strip_prefix("js:") {
            let js = js.trim();
            let start = js.trim_start_matches('(').trim_start();
            let arrow = start.split_once("=>").is_some_and(|(args, _)| {
                let args = args.trim().strip_prefix("async").unwrap_or(args);
                args.chars()
                    .all(|ch| matches!(ch, '(' | ')') || ch.is_whitespace())
            });
            if arrow
                || ["function(", "function ", "async function"]
                    .iter()
                    .any(|prefix| start.starts_with(prefix))
            {
                let predicate = js.trim_end_matches(';');
                format!(
                    "(() => {{ const condition = ({predicate}\n); return typeof condition === 'function' ? condition() : condition; }})()"
                )
            } else {
                js.to_owned()
            }
        } else {
            let selector = spec.strip_prefix("css:").unwrap_or(spec);
            format!(
                "document.querySelector({}) !== null",
                serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".into())
            )
        };
        if self.wait_for_expression(&expr, budget).await? {
            Ok(())
        } else {
            Err(CrawlError::fetch(format!("wait_for timed out: {spec}")))
        }
    }

    async fn wait_for_expression(
        &mut self,
        expression: &str,
        budget: Duration,
    ) -> Result<bool, CrawlError> {
        let deadline = tokio::time::Instant::now() + budget;
        while tokio::time::Instant::now() < deadline {
            if self.expression_is_ready(expression).await? {
                return Ok(true);
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            self.wait_delay(remaining.min(Duration::from_millis(50)))
                .await?;
        }
        Ok(false)
    }
    async fn expression_is_ready(&mut self, expression: &str) -> Result<bool, CrawlError> {
        let value = self.eval(expression, true).await?;
        Ok(value["result"]["result"]["value"].as_bool() == Some(true))
    }
}

async fn cdp_call(
    socket: &mut PolicySocket,
    next_id: &mut i64,
    events: &mut VecDeque<Value>,
    session_id: Option<&str>,
    method: &str,
    params: Value,
) -> Result<Value, CrawlError> {
    let id = *next_id;
    *next_id += 1;
    let mut payload = json!({"id": id, "method": method, "params": params});
    if let Some(session_id) = session_id {
        payload["sessionId"] = json!(session_id);
    }
    socket
        .wire
        .send(Message::Text(payload.to_string().into()))
        .await
        .map_err(|err| CrawlError::fetch(err.to_string()))?;
    let cap = Duration::from_secs(20);
    let deadline = socket
        .page_deadline
        .map(|end| {
            end.saturating_duration_since(tokio::time::Instant::now())
                .min(cap)
        })
        .unwrap_or(Duration::from_secs(20));
    timeout(deadline, async {
        loop {
            let value = read_cdp(socket).await?;
            if value.get("id").and_then(|v| v.as_i64()) == Some(id) {
                if let Some(error) = value.get("error") {
                    return Err(CrawlError::fetch(error.to_string()));
                }
                return Ok(value);
            }
            if value.get("method").is_some() {
                if events.len() >= 4096 { return Err(CrawlError::fetch("browser event queue capacity exhausted")); }
                events.push_back(value);
            }
        }
    })
    .await
    .map_err(|_| {
        let network = events.iter().rev().find(|event| event["method"].as_str()
            .is_some_and(|name| name.starts_with("Network.")));
        let last_event = network.and_then(|e| e["method"].as_str()).unwrap_or("none");
        let last_error: String = network.and_then(|e| e["params"]["errorText"].as_str())
            .unwrap_or("").chars().take(256).collect();
        CrawlError::fetch(format!(
            "cdp command {method} timed out (remaining command budget={}ms, last_network_event={last_event}, network_error={last_error})",
            deadline.as_millis()
        ))
    })?
}

fn main_document_response(value: &Value, session: &str, frame: Option<&str>) -> bool {
    frame.is_some()
        && value["sessionId"].as_str() == Some(session)
        && value["params"]["type"].as_str() == Some("Document")
        && value["params"]["frameId"].as_str() == frame
}

struct SignedBrowserRequest {
    headers: Vec<(String, String)>,
    body: Option<String>,
}
struct AuthorizedRequest {
    session: String,
    request: String,
    network: String,
    url: String,
    subresource: bool,
    document_frame: Option<String>,
    result: Result<(NetworkLease, Option<SignedBrowserRequest>), CrawlError>,
}
struct PausedDocument {
    require_complete: bool,
    session: String,
    request: String,
    url: String,
    status: u16,
    headers: Vec<(String, String)>,
}
trait CdpWire:
    Stream<Item = Result<Message, WebSocketError>>
    + Sink<Message, Error = WebSocketError>
    + Send
    + Unpin
{
}

impl<T> CdpWire for T where
    T: Stream<Item = Result<Message, WebSocketError>>
        + Sink<Message, Error = WebSocketError>
        + Send
        + Unpin
{
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ResourcePriority {
    Normal,
    High,
    Urgent,
    VeryHigh,
}

struct ResourceGate {
    permit: Semaphore,
    waiting: [AtomicUsize; ResourcePriority::VeryHigh as usize + 1],
    changed: Notify,
}

impl ResourceGate {
    fn new() -> Self {
        Self {
            permit: Semaphore::new(1),
            waiting: Default::default(),
            changed: Notify::new(),
        }
    }

    fn prioritize(self: &Arc<Self>, priority: ResourcePriority) -> ResourcePriorityTicket {
        self.waiting[priority as usize].fetch_add(1, Ordering::AcqRel);
        ResourcePriorityTicket(self.clone(), priority)
    }

    fn higher_priority_waiting(&self, priority: ResourcePriority) -> bool {
        self.waiting[priority as usize + 1..]
            .iter()
            .any(|waiting| waiting.load(Ordering::Acquire) > 0)
    }

    async fn acquire(&self, priority: ResourcePriority) -> SemaphorePermit<'_> {
        loop {
            let permit = self
                .permit
                .acquire()
                .await
                .expect("resource gate is never closed");
            if !self.higher_priority_waiting(priority) {
                return permit;
            }
            drop(permit);
            let changed = self.changed.notified();
            if self.higher_priority_waiting(priority) {
                changed.await;
            }
        }
    }
}

struct ResourcePriorityTicket(Arc<ResourceGate>, ResourcePriority);

impl Drop for ResourcePriorityTicket {
    fn drop(&mut self) {
        if self.0.waiting[self.1 as usize].fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.changed.notify_waiters();
        }
    }
}

struct PolicySocket {
    primary_session: Option<String>,
    text_mode: bool,
    browser_manifests: VecDeque<(String, String)>,
    prioritize_content: bool,
    page_deadline: Option<tokio::time::Instant>,
    signing: Option<crawl4rs_core::request_signing::SigningContext>,
    signals: crawl4rs_core::ContentSignals,
    bodies: HashMap<i64, PausedDocument>,
    wire: Box<dyn CdpWire>,
    policy: Option<SharedNetworkPolicy>,
    identity: String,
    tx: mpsc::Sender<AuthorizedRequest>,
    rx: mpsc::Receiver<AuthorizedRequest>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    resource_gates: HashMap<String, Weak<ResourceGate>>,
    leases: HashMap<String, NetworkLease>,
    next_policy_id: i64,
    recent_policy_commands: VecDeque<(i64, &'static str, bool)>,
    fatal: Option<CrawlError>,
    denied: Vec<Value>,
    frame_denials: HashMap<i64, (String, String, String, CrawlError)>,
    billing_child_frames: std::collections::HashSet<String>,
    guard_installs: HashMap<i64, String>,
    auxiliary_pending: HashMap<String, usize>,
    guard_methods: HashMap<i64, &'static str>,
    session_parents: HashMap<String, String>,
}
impl PolicySocket {
    fn pending_document_denial(&self, session: &str, frame: &str) -> Option<&CrawlError> {
        let mut matching = self
            .frame_denials
            .values()
            .filter(|(s, f, _, _)| s == session && f == frame);
        let (_, _, _, reason) = matching.next()?;
        matching.next().is_none().then_some(reason)
    }

    /// The caller has already blocked the request. Only a known subresource or
    /// a document proven to be a child may leave the allowed parent usable.
    async fn defer_optional_denial(
        &mut self,
        session: &str,
        url: String,
        resource_type: Option<&str>,
        frame: Option<String>,
        error: CrawlError,
    ) -> Result<bool, CrawlError> {
        if resource_type.is_some_and(optional_resource) {
            if self.denied.len() < 128 {
                self.denied.push(json!({"type":"policy_denied_subresource","url":url,"reason":error.to_string()}));
            }
            return Ok(true);
        }
        if resource_type == Some("Document")
            && let Some(frame) = frame
        {
            if self.frame_denials.len() >= 128 {
                return Err(CrawlError::fetch(
                    "browser frame verification capacity exhausted",
                ));
            }
            let id = self
                .command_id(session, "Page.getFrameTree", json!({}))
                .await?;
            self.frame_denials
                .insert(id, (session.to_owned(), frame, url, error));
            return Ok(true);
        }
        Ok(false)
    }
    fn new(wire: impl CdpWire + 'static) -> Self {
        let (tx, rx) = mpsc::channel(128);
        Self {
            primary_session: None,
            text_mode: false,
            browser_manifests: VecDeque::new(),
            prioritize_content: false,
            page_deadline: None,
            signing: None,
            signals: Default::default(),
            bodies: HashMap::new(),
            wire: Box::new(wire),
            policy: None,
            identity: String::new(),
            tx,
            rx,
            tasks: Vec::new(),
            resource_gates: HashMap::new(),
            leases: HashMap::new(),
            next_policy_id: -1,
            recent_policy_commands: VecDeque::new(),
            fatal: None,
            denied: Vec::new(),
            frame_denials: HashMap::new(),
            billing_child_frames: Default::default(),
            guard_installs: HashMap::new(),
            auxiliary_pending: HashMap::new(),
            guard_methods: HashMap::new(),
            session_parents: HashMap::new(),
        }
    }
    fn resource_gate(&mut self, url: &str) -> Option<Arc<ResourceGate>> {
        let origin = crawl4rs_core::origin(url).ok()?;
        if let Some(gate) = self.resource_gates.get(&origin).and_then(Weak::upgrade) {
            return Some(gate);
        }
        self.resource_gates
            .retain(|_, gate| gate.strong_count() > 0);
        let gate = Arc::new(ResourceGate::new());
        self.resource_gates.insert(origin, Arc::downgrade(&gate));
        Some(gate)
    }

    async fn command(
        &mut self,
        session: &str,
        method: &'static str,
        params: Value,
    ) -> Result<(), CrawlError> {
        let id = self.command_id(session, method, params).await?;
        self.remember_policy_command(id, method, false);
        Ok(())
    }
    fn remember_policy_command(&mut self, id: i64, method: &'static str, optional: bool) {
        if self.recent_policy_commands.len() == 64 {
            self.recent_policy_commands.pop_front();
        }
        self.recent_policy_commands
            .push_back((id, method, optional));
    }
    async fn command_id(
        &mut self,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<i64, CrawlError> {
        let id = self.next_policy_id;
        self.next_policy_id -= 1;
        self.wire
            .send(Message::Text(
                json!({"id":id,"sessionId":session,"method":method,"params":params})
                    .to_string()
                    .into(),
            ))
            .await
            .map_err(|e| CrawlError::fetch(e.to_string()))?;
        Ok(id)
    }
}
impl Drop for PolicySocket {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
async fn read_cdp(socket: &mut PolicySocket) -> Result<Value, CrawlError> {
    loop {
        if let Some(reason) = socket.fatal.take() {
            return Err(reason);
        }
        let message = tokio::select! {
            Some(authorized)=socket.rx.recv()=> {
                match authorized.result {
                    Ok((lease, headers))=> {
                        socket.signals.merge(&lease.signals);
                        socket.leases.insert(format!("{}:{}",authorized.session,authorized.network),lease);
                        let mut params = json!({"requestId":authorized.request});
                        if let Some(signed) = headers {
                            let headers = signed.headers;
                            if let Err(error) = crawl4rs_core::request_signing::check_send_window(&headers) {
                                socket.command(&authorized.session,"Fetch.failRequest",json!({"requestId":authorized.request,"errorReason":"BlockedByClient"})).await?;
                                return Err(error);
                            }
                            params["headers"] = json!(headers.into_iter().map(|(name,value)| json!({"name":name,"value":value})).collect::<Vec<_>>());
                            if let Some(body) = signed.body { params["postData"] = json!(body); }
                        }
                        let id = socket.command_id(&authorized.session, "Fetch.continueRequest", params).await?;
                        socket.remember_policy_command(id, "Fetch.continueRequest", authorized.subresource);
                    }
                    Err(e)=> {
                        socket.command(&authorized.session,"Fetch.failRequest",json!({"requestId":authorized.request,"errorReason":"BlockedByClient"})).await?;
                        // A disallowed optional API/image must remain blocked,
                        // but does not invalidate an allowed parent document.
                        // Main/unknown document denials still fail closed.
                        let resource_denied = matches!(
                            e,
                            CrawlError::RobotsDenied(_)
                                | CrawlError::RobotsUnavailable(_)
                                | CrawlError::AccessRestricted(_)
                                | CrawlError::Signing(_)
                                | CrawlError::SignerUnavailable
                                | CrawlError::OriginBudgetUnavailable
                                | CrawlError::OriginWaitDeadline(_)
                        );
                        let code = e.failure_code();
                        if authorized.subresource
                            && (resource_denied
                                || matches!(e, CrawlError::DnsNoRecords)
                                || code == crawl4rs_core::FailureCode::Dns)
                        {
                            if socket.denied.len() < 128 {
                                socket.denied.push(json!({"type":"policy_denied_subresource","url":authorized.url,"reason":e.to_string(),"error_code":code.as_str()}));
                            }
                        } else if resource_denied && authorized.document_frame.is_some() {
                            // Fetch/frame lifecycle events can race. The request is
                            // already blocked; confirm its role from CDP's frame
                            // tree before deciding whether to discard the parent.
                            if socket.frame_denials.len() >= 128 {
                                return Err(CrawlError::fetch("browser frame verification capacity exhausted"));
                            }
                            let id = socket.command_id(&authorized.session,"Page.getFrameTree",json!({})).await?;
                            socket.frame_denials.insert(id,(authorized.session,authorized.document_frame.unwrap(),authorized.url,e));
                        } else {
                            let resource = format!("browser resource URL: {}", authorized.url);
                            socket.fatal=Some(match e {
                                CrawlError::RobotsDenied(reason) => CrawlError::RobotsDenied(format!("{reason}; {resource}")),
                                CrawlError::RobotsUnavailable(reason) => CrawlError::RobotsUnavailable(format!("{reason}; {resource}")),
                                CrawlError::PolicyDenied(reason) => CrawlError::PolicyDenied(format!("{reason}; {resource}")),
                                typed @ (CrawlError::OriginWaitDeadline(_) | CrawlError::SignerUnavailable) => typed,
                                other @ (CrawlError::Diagnosed { .. } | CrawlError::DnsNoRecords | CrawlError::OriginBudgetUnavailable) => {
                                    CrawlError::Other(format!("{other}; {resource}")).diagnosed(other.failure_code())
                                }
                                other => CrawlError::Other(format!("{other}; {resource}")),
                            });
                            socket.leases.clear();
                        }
                    }
                }
                continue
            }
            message=socket.wire.next()=>message,
        };
        let Some(message) = message else {
            return Err(CrawlError::fetch("cdp socket closed"));
        };
        let text = match message.map_err(|e| CrawlError::fetch(e.to_string()))? {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            _ => continue,
        };
        let mut value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let method = value["method"].as_str().unwrap_or("");
        let session = value["sessionId"].as_str().unwrap_or("").to_string();
        let p = &value["params"];
        if socket.text_mode
            && method == "Network.requestWillBeSent"
            && p["type"].as_str() == Some("Manifest")
            && let Some(id) = p["requestId"].as_str()
        {
            if socket.browser_manifests.len() == 32 {
                socket.browser_manifests.pop_front();
            }
            socket
                .browser_manifests
                .push_back((session.clone(), id.to_owned()));
        }
        if method == "Page.frameAttached" {
            if let Some(frame) = p["frameId"].as_str() {
                if socket.billing_child_frames.len() >= 128 {
                    return Err(CrawlError::fetch("browser frame capacity exhausted"));
                }
                socket.billing_child_frames.insert(frame.to_string());
            }
        } else if method == "Page.frameDetached" {
            if let Some(frame) = p["frameId"].as_str() {
                socket.billing_child_frames.remove(frame);
            }
        } else if method == "Page.frameNavigated"
            && let Some(frame) = p["frame"]["id"].as_str()
        {
            if p["frame"]["parentId"].as_str().is_some() {
                if socket.billing_child_frames.len() >= 128 {
                    return Err(CrawlError::fetch("browser frame capacity exhausted"));
                }
                socket.billing_child_frames.insert(frame.to_string());
            } else {
                socket.billing_child_frames.remove(frame);
            }
        }
        if method == "Target.attachedToTarget" {
            // New workers/frames stay paused until the same request guard is installed.
            let child = p["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| CrawlError::fetch("missing auxiliary target session"))?;
            if socket.signing.is_some() || p["targetInfo"]["type"].as_str() == Some("worker") {
                if socket.auxiliary_pending.len() >= 16
                    || socket.guard_installs.len() >= 256
                    || socket.auxiliary_pending.contains_key(child)
                {
                    return Err(CrawlError::fetch(
                        "signed browser auxiliary guard capacity exhausted",
                    ));
                }
                let kind = p["targetInfo"]["type"]
                    .as_str()
                    .ok_or_else(|| CrawlError::fetch("missing signed auxiliary target type"))?;
                if !matches!(kind, "page" | "iframe" | "worker") {
                    return Err(CrawlError::fetch("unsupported signed auxiliary target"));
                }
                if socket.session_parents.len() >= 128 {
                    return Err(CrawlError::fetch(
                        "signed browser target capacity exhausted",
                    ));
                }
                socket
                    .session_parents
                    .insert(child.to_string(), session.clone());
                let mut commands = vec![
                    ("Network.enable", json!({})),
                    ("Network.setCacheDisabled", json!({"cacheDisabled":true})),
                    ("Network.setBypassServiceWorker", json!({"bypass":true})),
                    (
                        "Network.setUserAgentOverride",
                        json!({"userAgent":socket.identity}),
                    ),
                    (
                        "Network.setBlockedURLs",
                        json!({"urls":["ws://*","wss://*"]}),
                    ),
                    ("Runtime.enable", json!({})),
                ];
                if matches!(kind, "page" | "iframe") {
                    commands.push(("Page.enable", json!({})));
                    commands.push((
                        "Target.setAutoAttach",
                        json!({"autoAttach":true,"waitForDebuggerOnStart":true,"flatten":true}),
                    ));
                    commands.push((
                        "Page.addScriptToEvaluateOnNewDocument",
                        json!({"source":BLOCK_PERSISTENT_WORKERS,"runImmediately":true}),
                    ));
                    commands.push((
                        "Page.addScriptToEvaluateOnNewDocument",
                        json!({"source":BLOCK_STREAMING_TRANSPORTS,"runImmediately":true}),
                    ));
                    commands.push(("Fetch.enable",json!({"patterns":[{"urlPattern":"*","requestStage":"Request"},{"urlPattern":"*","requestStage":"Response"}]})));
                } else {
                    // A paused worker already has a runtime. A newly attached
                    // frame may only gain one when its first document starts.
                    commands.push((
                        "Runtime.evaluate",
                        json!({"expression":BLOCK_STREAMING_TRANSPORTS}),
                    ));
                    commands.push((
                        "Runtime.evaluate",
                        json!({"expression":BLOCK_PERSISTENT_WORKERS}),
                    ));
                    commands.push((
                        "Runtime.evaluate",
                        json!({"expression":BLOCK_NESTED_WORKERS}),
                    ));
                }
                socket
                    .auxiliary_pending
                    .insert(child.to_string(), commands.len());
                for (method, params) in commands {
                    let id = socket.command_id(child, method, params).await?;
                    socket.guard_installs.insert(id, child.to_string());
                    socket.guard_methods.insert(id, method);
                }
                continue;
            }
            if socket.guard_installs.len() >= 128 {
                return Err(CrawlError::fetch("browser target guard capacity exhausted"));
            }
            socket.command(child, "Network.enable", json!({})).await?;
            socket
                .command(
                    child,
                    "Network.setCacheDisabled",
                    json!({"cacheDisabled":true}),
                )
                .await?;
            socket
                .command(
                    child,
                    "Network.setBypassServiceWorker",
                    json!({"bypass":true}),
                )
                .await?;
            socket
                .command(
                    child,
                    "Network.setUserAgentOverride",
                    json!({"userAgent":socket.identity}),
                )
                .await?;
            let guard = socket.command_id(child,"Fetch.enable",json!({"patterns":[{"urlPattern":"*","requestStage":"Request"},{"urlPattern":"*","requestStage":"Response"}]})).await?;
            socket.guard_installs.insert(guard, child.to_string());
            // Keep auxiliary targets paused until their request guard is acknowledged.
            continue;
        }
        if method == "Fetch.requestPaused" {
            let request = p["requestId"].as_str().unwrap_or("").to_string();
            let network = p["networkId"].as_str().unwrap_or(&request).to_string();
            let url = p["request"]["url"].as_str().unwrap_or("").to_string();
            let resource_type = p["resourceType"].as_str();
            if socket.text_mode
                && p.get("responseStatusCode").is_none()
                && p.get("responseErrorReason").is_none()
            {
                // Chromium sometimes reports a browser-managed manifest as Other in Fetch.
                let manifest = if resource_type == Some("Other")
                    && let Some(id) = p["networkId"].as_str()
                    && let Some(index) = socket
                        .browser_manifests
                        .iter()
                        .position(|(owner, request)| owner == &session && request == id)
                {
                    socket.browser_manifests.remove(index);
                    true
                } else {
                    resource_type == Some("Manifest")
                };
                if manifest || omitted_text_resource(resource_type, &url) {
                    socket
                        .command(
                            &session,
                            "Fetch.failRequest",
                            json!({"requestId":request,"errorReason":"BlockedByClient"}),
                        )
                        .await?;
                    if socket.denied.len() < 128 {
                        let kind = if manifest {
                            "manifest_not_requested"
                        } else {
                            "media_not_requested"
                        };
                        socket.denied.push(json!({"type":kind,"url":url}));
                    }
                    continue;
                }
            }
            let Some(policy) = socket.policy.clone() else {
                return Err(CrawlError::Other("unguarded browser request".into()));
            };
            if p.get("responseErrorReason").is_some() {
                // This is a failed response notification, not another send attempt. Release
                // its host lease before failing the paused request, otherwise a later worker
                // request waits forever behind the failed round trip.
                socket.leases.remove(&format!("{session}:{network}"));
                socket
                    .command(
                        &session,
                        "Fetch.failRequest",
                        json!({"requestId":request,"errorReason":"Failed"}),
                    )
                    .await?;
                continue;
            }
            if let Some(status) = p["responseStatusCode"].as_u64() {
                let headers: Vec<(String, String)> = p["responseHeaders"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .map(|h| {
                                (
                                    h["name"].as_str().unwrap_or("").into(),
                                    h["value"].as_str().unwrap_or("").into(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                for (k, v) in &headers {
                    if k.eq_ignore_ascii_case("content-signal") {
                        socket
                            .signals
                            .merge(&crawl4rs_core::ContentSignals::parse(v));
                    }
                }
                policy
                    .0
                    .after_network(&url, status as u16, &headers, &[])
                    .await?;
                let access_denied =
                    crawl4rs_core::access_restriction_reason(status as u16, &headers, &[])
                        .is_some();
                let content_allowed = policy.0.response_allowed(&headers);
                if access_denied || !content_allowed {
                    socket
                        .command(
                            &session,
                            "Fetch.failRequest",
                            json!({"requestId":request,"errorReason":"BlockedByClient"}),
                        )
                        .await?;
                    socket.leases.remove(&format!("{session}:{network}"));
                    if access_denied
                        && content_allowed
                        && socket
                            .defer_optional_denial(
                                &session,
                                url.clone(),
                                p["resourceType"].as_str(),
                                p["frameId"].as_str().map(str::to_string),
                                CrawlError::AccessRestricted(format!(
                                    "browser response denied (HTTP {status})"
                                )),
                            )
                            .await?
                    {
                        continue;
                    }
                    socket.leases.clear();
                    if !content_allowed {
                        return Err(CrawlError::PolicyDenied(
                            "browser response denied by content policy".into(),
                        ));
                    }
                    return Err(CrawlError::Other(
                        "browser access challenge or denial".into(),
                    ));
                }
                let resource_type = p["resourceType"].as_str();
                let require_complete = policy.0.requires_complete_document_inspection()
                    && matches!(resource_type, Some("Document" | "Fetch" | "XHR"));
                if require_complete
                    && (matches!(status, 206 | 304)
                        || headers
                            .iter()
                            .any(|(name, _)| name.eq_ignore_ascii_case("content-range")))
                {
                    socket
                        .command(
                            &session,
                            "Fetch.failRequest",
                            json!({"requestId":request,"errorReason":"BlockedByClient"}),
                        )
                        .await?;
                    socket.leases.clear();
                    return Err(CrawlError::PolicyDenied(
                        "incomplete browser response prevents TDM metadata verification".into(),
                    ));
                }
                let has_body = status >= 200
                    && !matches!(status, 204 | 205 | 304)
                    && p["request"]["method"].as_str() != Some("HEAD")
                    && !(matches!(status, 301 | 302 | 303 | 307 | 308)
                        && headers
                            .iter()
                            .any(|(name, _)| name.eq_ignore_ascii_case("location")));
                if has_body
                    && (require_complete
                        || (resource_type == Some("Document") && (200..300).contains(&status)))
                {
                    if socket.bodies.len() >= 128 {
                        return Err(CrawlError::fetch("browser response capacity exhausted"));
                    }
                    let id = socket
                        .command_id(
                            &session,
                            "Fetch.getResponseBody",
                            json!({"requestId":request}),
                        )
                        .await?;
                    socket.bodies.insert(
                        id,
                        PausedDocument {
                            require_complete,
                            session,
                            request,
                            url,
                            status: status as u16,
                            headers,
                        },
                    );
                    continue;
                }
                // A redirect ends one round trip; its next hop must obtain a new lease.
                if (300..400).contains(&status) {
                    socket.leases.remove(&format!("{session}:{network}"));
                }
                socket
                    .command(
                        &session,
                        "Fetch.continueResponse",
                        json!({"requestId":request}),
                    )
                    .await?;
            } else if url.starts_with("http://") || url.starts_with("https://") {
                let document_frame = (p["resourceType"].as_str() == Some("Document"))
                    .then(|| {
                        p["frameId"]
                            .as_str()
                            .filter(|f| !f.is_empty())
                            .map(str::to_string)
                    })
                    .flatten();
                let subresource = resource_type.is_some_and(optional_resource);
                let billing_resource = subresource
                    || socket.session_parents.contains_key(&session)
                    || p["frameId"]
                        .as_str()
                        .is_some_and(|frame| socket.billing_child_frames.contains(frame));
                socket.tasks.retain(|task| !task.is_finished());
                if socket.tasks.len() + socket.leases.len() >= 128 {
                    return Err(CrawlError::fetch(
                        "browser authorization capacity exhausted",
                    ));
                }
                let tx = socket.tx.clone();
                let resource_gate = subresource.then(|| socket.resource_gate(&url)).flatten();
                let signing = socket.signing.clone();
                let wire_request = p["request"].clone();
                let priority = if socket.prioritize_content {
                    content_resource_priority(
                        resource_type,
                        wire_request["initialPriority"].as_str(),
                    )
                } else {
                    ResourcePriority::Normal
                };
                let ticket = if priority != ResourcePriority::Normal {
                    // Register before spawning so an already queued request can yield.
                    resource_gate.as_ref().map(|gate| gate.prioritize(priority))
                } else {
                    None
                };
                let signing_retry_deadline = if document_frame.is_some()
                    && !billing_resource
                    && wire_request["method"].as_str() == Some("GET")
                {
                    socket.page_deadline
                } else {
                    None
                };
                socket
                    .tasks
                    .push(crawl4rs_async::island::handle().spawn(async move {
                        let result = async {
                            // One session may wait on the shared origin policy with
                            // only one optional request at a time. Document requests
                            // enter the shared policy directly.
                            let _slot = if let Some(gate) = &resource_gate {
                                Some(gate.acquire(priority).await)
                            } else {
                                None
                            };
                            drop(ticket);
                            let lease = policy.0.before(&url).await?;
                            let headers = if let Some(signing) = signing {
                                let has_body = wire_request["hasPostData"].as_bool() == Some(true)
                                    || wire_request.get("postDataEntries").is_some();
                                let wire_url = url.clone();
                                let mut request = crawl4rs_core::run_cpu(move || {
                                    browser_signing_request(&wire_url, &wire_request)
                                })
                                .await?;
                                request.signing_resource = billing_resource;
                                if billing_resource {
                                    policy.0.acquire_origin_for_lease(&url, &lease).await?;
                                } else {
                                    policy
                                        .0
                                        .acquire_document_origin_for_lease(&url, &lease)
                                        .await?;
                                }
                                let retry = signing_retry_deadline
                                    .filter(|_| !has_body)
                                    .map(|deadline| (deadline, request.clone()));
                                let prepared = match (signing.prepare(request).await, retry) {
                                    (
                                        Err(CrawlError::SignerUnavailable),
                                        Some((deadline, request)),
                                    ) => {
                                        let next =
                                            tokio::time::Instant::now() + Duration::from_secs(1);
                                        if next >= deadline {
                                            return Err(CrawlError::SignerUnavailable);
                                        }
                                        // The browser is paused. Recheck policy and origin
                                        // pacing before trying a fresh signature.
                                        tokio::time::sleep_until(next).await;
                                        policy.0.before_submit(&url)?;
                                        policy.0.acquire_origin_for_lease(&url, &lease).await?;
                                        policy.0.before_submit(&url)?;
                                        signing.prepare(request).await?
                                    }
                                    (result, _) => result?,
                                };
                                let body = if has_body {
                                    Some(
                                        crawl4rs_core::run_cpu(move || {
                                            base64::engine::general_purpose::STANDARD
                                                .encode(prepared.body)
                                        })
                                        .await,
                                    )
                                } else {
                                    None
                                };
                                Some(SignedBrowserRequest {
                                    headers: prepared.headers,
                                    body,
                                })
                            } else {
                                policy.0.acquire_origin_for_lease(&url, &lease).await?;
                                None
                            };
                            Ok((lease, headers))
                        }
                        .await;
                        let _ = tx
                            .send(AuthorizedRequest {
                                session,
                                request,
                                network,
                                url,
                                subresource,
                                document_frame,
                                result,
                            })
                            .await;
                    }));
            } else if url.starts_with("data:") || url == "about:blank" || url.starts_with("blob:") {
                socket
                    .command(
                        &session,
                        "Fetch.continueRequest",
                        json!({"requestId":request}),
                    )
                    .await?;
            } else {
                socket
                    .command(
                        &session,
                        "Fetch.failRequest",
                        json!({"requestId":request,"errorReason":"BlockedByClient"}),
                    )
                    .await?;
            }
            continue;
        }
        if method == "Network.loadingFinished" || method == "Network.loadingFailed" {
            let id = p["requestId"].as_str().unwrap_or("");
            // Chromium reports worker requests through the ancestor Fetch domain,
            // but completes them on the worker Network session. Release only the
            // matching request along that explicit target ancestry.
            let mut owner = session.as_str();
            for _ in 0..=128 {
                socket.leases.remove(&format!("{owner}:{id}"));
                match socket.session_parents.get(owner) {
                    Some(parent) if !parent.is_empty() => owner = parent,
                    _ => break,
                }
            }
        }
        if let Some(child) = value["id"]
            .as_i64()
            .and_then(|id| socket.guard_installs.remove(&id))
        {
            let guard_method = value["id"]
                .as_i64()
                .and_then(|id| socket.guard_methods.remove(&id))
                .unwrap_or("Fetch.enable");
            if value.get("error").is_some() || value["result"].get("exceptionDetails").is_some() {
                let reason = value["error"]["message"]
                    .as_str()
                    .or_else(|| value["result"]["exceptionDetails"]["text"].as_str())
                    .unwrap_or("guard rejected")
                    .chars()
                    .filter(|c| !c.is_control())
                    .take(128)
                    .collect::<String>();
                return Err(CrawlError::fetch(format!(
                    "cannot install auxiliary target request guard ({guard_method}): {reason}"
                )));
            }
            if let Some(pending) = socket.auxiliary_pending.get_mut(&child) {
                *pending = pending.saturating_sub(1);
                if *pending > 0 {
                    continue;
                }
                socket.auxiliary_pending.remove(&child);
            }
            socket
                .command(&child, "Runtime.runIfWaitingForDebugger", json!({}))
                .await?;
            continue;
        }
        if let Some((_, frame, url, error)) = value["id"]
            .as_i64()
            .and_then(|id| socket.frame_denials.remove(&id))
        {
            if value.get("error").is_none()
                && frame_tree_has_child(&value["result"]["frameTree"], &frame)
            {
                if socket.denied.len() < 128 {
                    socket.denied.push(json!({"type":"policy_denied_subresource","url":url,"reason":error.to_string()}));
                }
            } else {
                socket.leases.clear();
                return Err(match error {
                    CrawlError::AccessRestricted(reason) => {
                        let main = value["sessionId"].as_str() == socket.primary_session.as_deref()
                            && socket.primary_session.is_some()
                            && value["result"]["frameTree"]["frame"]["id"].as_str()
                                == Some(frame.as_str())
                            && value["result"]["frameTree"]["frame"]
                                .get("parentId")
                                .is_none();
                        if main {
                            CrawlError::AccessRestricted(format!(
                                "main browser document denied; {reason}; URL: {url}"
                            ))
                        } else {
                            CrawlError::PolicyDenied(format!(
                                "browser document denied with unverified frame role; URL: {url}"
                            ))
                        }
                    }
                    CrawlError::RobotsDenied(reason) => {
                        CrawlError::RobotsDenied(format!("{reason}; browser resource URL: {url}"))
                    }
                    CrawlError::RobotsUnavailable(reason) => CrawlError::RobotsUnavailable(
                        format!("{reason}; browser resource URL: {url}"),
                    ),
                    other => other,
                });
            }
            continue;
        }
        if let Some(document) = value["id"]
            .as_i64()
            .and_then(|id| socket.bodies.remove(&id))
        {
            if value.get("error").is_some() {
                return Err(CrawlError::Other(
                    "cannot inspect browser document before execution".into(),
                ));
            }
            let encoded = value["result"]["base64Encoded"].as_bool() == Some(true);
            let Value::String(body) = value["result"]["body"].take() else {
                return Err(CrawlError::Other(
                    "cannot inspect missing browser document body".into(),
                ));
            };
            if document.require_complete {
                let max_body = crawl4rs_core::MAX_BODY_BYTES;
                let max_message_body = if encoded {
                    max_body.div_ceil(3) * 4
                } else {
                    max_body
                };
                if body.len() > max_message_body {
                    return Err(CrawlError::PolicyDenied(
                        "browser response exceeds TDM inspection size limit".into(),
                    ));
                }
            }
            let bytes = if encoded {
                crawl4rs_core::run_cpu(move || {
                    base64::engine::general_purpose::STANDARD.decode(body)
                })
                .await
                .map_err(|_| CrawlError::Other("invalid browser document encoding".into()))?
            } else {
                body.into_bytes()
            };
            if document.require_complete && bytes.len() > crawl4rs_core::MAX_BODY_BYTES {
                return Err(CrawlError::PolicyDenied(
                    "browser response exceeds TDM inspection size limit".into(),
                ));
            }
            if let Some(policy) = &socket.policy {
                policy
                    .0
                    .after_network(&document.url, document.status, &document.headers, &bytes)
                    .await?;
            }
            if crawl4rs_core::access_restriction_reason(document.status, &document.headers, &bytes)
                .is_some()
            {
                socket
                    .command(
                        &document.session,
                        "Fetch.failRequest",
                        json!({"requestId":document.request,"errorReason":"BlockedByClient"}),
                    )
                    .await?;
                socket.leases.clear();
                return Err(CrawlError::Other(
                    "browser challenge blocked before script execution".into(),
                ));
            }
            if let Some(policy) = &socket.policy
                && let Err(error) = policy
                    .0
                    .check_document(
                        FetchedPage {
                            final_url: document.url,
                            status: document.status,
                            headers: document.headers,
                            body: bytes,
                            ..Default::default()
                        },
                        !encoded,
                    )
                    .await
            {
                socket
                    .command(
                        &document.session,
                        "Fetch.failRequest",
                        json!({"requestId":document.request,"errorReason":"BlockedByClient"}),
                    )
                    .await?;
                socket.leases.clear();
                return Err(error);
            }
            socket
                .command(
                    &document.session,
                    "Fetch.continueResponse",
                    json!({"requestId":document.request}),
                )
                .await?;
            continue;
        }
        if let Some(id) = value["id"].as_i64().filter(|id| *id < 0) {
            if value.get("error").is_some() {
                if let Some((_, method, optional)) = socket
                    .recent_policy_commands
                    .iter()
                    .find(|(key, _, _)| *key == id)
                {
                    // Chromium has already discarded this optional request.
                    // Never reissue it or send it without interception.
                    if *optional
                        && *method == "Fetch.continueRequest"
                        && value["error"]["code"].as_i64() == Some(-32602)
                        && value["error"]["message"].as_str() == Some("Invalid InterceptionId.")
                    {
                        continue;
                    }
                    return Err(CrawlError::Other(format!(
                        "browser policy command rejected ({method})"
                    )));
                }
                return Err(CrawlError::Other("browser policy command rejected".into()));
            }
            continue;
        }
        return Ok(value);
    }
}

fn omitted_text_resource(kind: Option<&str>, address: &str) -> bool {
    if matches!(kind, Some("Image" | "Media" | "Font" | "Manifest")) {
        return true;
    }
    if !matches!(kind, Some("Fetch" | "XHR" | "Other")) || address.len() > 8192 {
        return false;
    }
    url::Url::parse(address).ok().is_some_and(|url| {
        url.query_pairs().any(|(key, value)| {
            let value = value.to_ascii_lowercase();
            key.eq_ignore_ascii_case("mime")
                && ["video/", "audio/", "image/"]
                    .iter()
                    .any(|prefix| value.starts_with(prefix))
        })
    })
}

fn content_resource_priority(
    kind: Option<&str>,
    initial_priority: Option<&str>,
) -> ResourcePriority {
    match initial_priority {
        Some("VeryHigh") => ResourcePriority::VeryHigh,
        Some("Low" | "VeryLow") => ResourcePriority::Normal,
        _ if matches!(kind, Some("XHR" | "Fetch")) => ResourcePriority::Urgent,
        Some("High") => ResourcePriority::High,
        _ if matches!(kind, Some("Script" | "Stylesheet")) => ResourcePriority::High,
        _ => ResourcePriority::Normal,
    }
}

fn optional_resource(kind: &str) -> bool {
    matches!(
        kind,
        "Stylesheet"
            | "Image"
            | "Media"
            | "Font"
            | "Script"
            | "TextTrack"
            | "XHR"
            | "Fetch"
            | "Manifest"
            | "Ping"
            | "Other"
    )
}

fn frame_tree_has_child(tree: &Value, frame: &str) -> bool {
    let mut pending = Vec::new();
    if let Some(children) = tree["childFrames"].as_array() {
        if children.len() > 128 {
            return false;
        }
        pending.extend(children);
    }
    let mut visited = 0;
    while let Some(child) = pending.pop() {
        visited += 1;
        if visited > 128 {
            return false;
        }
        if child["frame"]["id"].as_str() == Some(frame) {
            return true;
        }
        if let Some(children) = child["childFrames"].as_array() {
            if visited + pending.len() + children.len() > 128 {
                return false;
            }
            pending.extend(children);
        }
    }
    false
}

fn proxy_server(proxy: &crawl4rs_core::ProxyConfig) -> String {
    match (&proxy.username, &proxy.password) {
        (Some(user), Some(pass)) => {
            if let Some((scheme, rest)) = proxy.server.split_once("://") {
                format!("{scheme}://{user}:{pass}@{rest}")
            } else {
                format!("http://{user}:{pass}@{}", proxy.server)
            }
        }
        _ => proxy.server.clone(),
    }
}

fn decode_data(value: &Value) -> Option<Vec<u8>> {
    let data = value["result"]["data"].as_str()?;
    base64::engine::general_purpose::STANDARD.decode(data).ok()
}

fn devtools_endpoint(advertised: &str, port: u16) -> Result<url::Url, CrawlError> {
    let endpoint = url::Url::parse(advertised)
        .map_err(|err| CrawlError::fetch(format!("invalid Chromium DevTools endpoint: {err}")))?;
    if endpoint.scheme() != "ws"
        || endpoint.host_str() != Some("127.0.0.1")
        || endpoint.port() != Some(port)
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || endpoint
            .path()
            .strip_prefix("/devtools/browser/")
            .is_none_or(str::is_empty)
    {
        return Err(CrawlError::fetch("unexpected Chromium DevTools endpoint"));
    }
    Ok(endpoint)
}

#[cfg(test)]
mod tests {
    #[test]
    fn chromium_inherits_only_noncredential_environment() {
        let names = [
            "PATH",
            "HOME",
            "LANG",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "OXCRAWL_SIGNER_TOKEN",
            "OXCRAWL_INTERNAL_TOKEN",
            "DATABASE_URL",
            "LD_PRELOAD",
            "HTTPS_PROXY",
            "UNRECOGNIZED_SECRET",
        ];
        let output = super::browser_environment(
            names
                .into_iter()
                .map(|name| (name.into(), "fixture".into())),
        );
        let output: Vec<_> = output
            .iter()
            .map(|(name, _)| name.to_str().unwrap())
            .collect();
        assert_eq!(output, ["PATH", "HOME", "LANG"]);
    }
    use super::*;
    use crate::pool::BrowserPool;
    use std::sync::Arc;

    #[test]
    fn recovery_tracks_same_origin_data_from_the_active_main_document() {
        let mut state = NavigationReadiness {
            loader: Some("current".into()),
            ..Default::default()
        };
        let page = "https://example.com/report";
        let event = |frame, loader, kind, url| {
            json!({
                "requestId": "one", "frameId": frame, "loaderId": loader,
                "type": kind, "request": {"url": url}
            })
        };
        for request in [
            event("child", "current", "Fetch", page),
            event("main", "old", "Fetch", page),
            event("main", "current", "Script", page),
            event("main", "current", "XHR", "https://other.example/api"),
        ] {
            state.note_recovery_request("Network.requestWillBeSent", &request, Some("main"), page);
            assert!(state.pending_content_requests.is_empty());
        }
        let request = event("main", "current", "Fetch", "https://example.com/api");
        state.note_recovery_request("Network.requestWillBeSent", &request, Some("main"), page);
        assert_eq!(state.pending_content_requests.len(), 1);
        state.note_recovery_request("Network.loadingFinished", &request, Some("main"), page);
        assert!(state.pending_content_requests.is_empty());
        let script = event("main", "current", "Script", "https://example.com/render.js");
        state.note_recovery_request("Network.requestWillBeSent", &script, Some("main"), page);
        assert_eq!(state.pending_content_requests.len(), 1);
        state.note_recovery_request("Network.loadingFailed", &script, Some("main"), page);
        assert!(state.pending_content_requests.is_empty());
    }

    #[test]
    fn document_readiness_distinguishes_dom_load_and_frame_events() {
        use crawl4rs_core::WaitUntil;
        let mut state = NavigationReadiness {
            loader: Some("main-loader".into()),
            ..Default::default()
        };
        let lifecycle =
            |frame, loader, name| json!({"name":name,"frameId":frame,"loaderId":loader});
        state.note("Page.domContentEventFired", &Value::Null, Some("main"));
        assert!(!state.ready(WaitUntil::DomContentLoaded));
        for (frame, loader) in [("child", "main-loader"), ("main", "old-loader")] {
            for name in ["DOMContentLoaded", "load", "networkIdle"] {
                state.note(
                    "Page.lifecycleEvent",
                    &lifecycle(frame, loader, name),
                    Some("main"),
                );
            }
            assert!(!state.ready(WaitUntil::DomContentLoaded));
            assert!(!state.ready(WaitUntil::Load));
            assert!(!state.ready(WaitUntil::NetworkIdle));
        }
        state.note(
            "Page.lifecycleEvent",
            &lifecycle("main", "main-loader", "DOMContentLoaded"),
            Some("main"),
        );
        assert!(state.ready(WaitUntil::DomContentLoaded));
        assert!(!state.ready(WaitUntil::Load));
        assert!(!state.ready(WaitUntil::NetworkIdle));
        state.note(
            "Page.lifecycleEvent",
            &lifecycle("main", "main-loader", "load"),
            Some("main"),
        );
        assert!(state.ready(WaitUntil::Load));
        assert!(!state.ready(WaitUntil::NetworkIdle));
        state.note(
            "Page.lifecycleEvent",
            &json!({"name":"networkIdle","frameId":"main","loaderId":"main-loader"}),
            Some("main"),
        );
        assert!(state.ready(WaitUntil::NetworkIdle));
        state.note("Page.frameNavigated", &json!({"frame":{"id":"main","url":"https://example.com/next","loaderId":"next-loader"}}), Some("main"));
        assert!(!state.ready(WaitUntil::NetworkIdle));
        assert!(!state.ready(WaitUntil::DomContentLoaded));
        state.note(
            "Page.lifecycleEvent",
            &lifecycle("main", "main-loader", "load"),
            Some("main"),
        );
        assert!(!state.ready(WaitUntil::Load));
        state.note(
            "Page.lifecycleEvent",
            &lifecycle("main", "next-loader", "load"),
            Some("main"),
        );
        assert!(state.ready(WaitUntil::Load));
    }

    #[test]
    fn child_document_responses_cannot_replace_main_status_url_or_headers() {
        let mut event = json!({"sessionId":"main","params":{"type":"Document","frameId":"root"}});
        assert!(main_document_response(&event, "main", Some("root")));
        event["params"]["frameId"] = json!("child");
        assert!(!main_document_response(&event, "main", Some("root")));
        event["params"]["frameId"] = json!("root");
        event["sessionId"] = json!("other");
        assert!(!main_document_response(&event, "main", Some("root")));
        assert!(!main_document_response(&event, "main", None));
    }

    #[tokio::test]
    #[ignore = "requires installed Chromium and an isolated TMPDIR"]
    async fn chromium_reclaims_its_headless_profile_after_session_drop() {
        let temp = std::env::temp_dir();
        let profiles = || {
            std::fs::read_dir(&temp)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.is_dir())
                .collect::<std::collections::HashSet<_>>()
        };
        let before = profiles();
        let mut sessions = Vec::new();
        for _ in 0..4 {
            sessions.push(CdpFactory.launch(&BrowserConfig::default()).await.unwrap());
        }
        let created: Vec<_> = profiles().difference(&before).cloned().collect();
        assert!(
            created.len() >= sessions.len(),
            "Chromium did not create its temporary profiles"
        );
        drop(sessions);
        timeout(Duration::from_secs(4), async {
            while created.iter().any(|path| path.exists()) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Chromium did not remove its temporary profile");
    }

    struct FixturePolicy {
        origin: String,
        gate: Arc<tokio::sync::Mutex<std::time::Instant>>,
    }

    #[async_trait]
    impl crawl4rs_core::NetworkPolicy for FixturePolicy {
        async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
            if crawl4rs_core::origin(url)? != self.origin {
                return Err(CrawlError::RobotsDenied(url.into()));
            }
            Ok(NetworkLease::new(self.gate.clone().lock_owned().await))
        }
        fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
    }

    fn request(url: &str) -> FetchRequest {
        FetchRequest {
            url: url.to_string(),
            timeout: Duration::from_secs(25),
            user_agent: crawl4rs_core::default_user_agent(),
            network_policy: Some(SharedNetworkPolicy(Arc::new(FixturePolicy {
                origin: crawl4rs_core::origin(url).unwrap(),
                gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
            }))),
            ..FetchRequest::default()
        }
    }

    #[tokio::test]
    #[ignore = "requires an installed Chromium binary"]
    async fn automatic_recovery_captures_text_added_after_dom_ready() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        assert!(find_browser().is_some(), "Chromium is required");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let body = r#"<!doctype html><main id="app"></main>
                <script>
                    document.addEventListener('DOMContentLoaded', () => {
                        setTimeout(() => {
                            document.getElementById('app').textContent =
                                'Recovered hydration content. This sentence is long enough to represent actual visible article text.';
                        }, 650);
                    });
                </script>"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 2048];
                if matches!(
                    timeout(Duration::from_secs(1), stream.read(&mut request)).await,
                    Ok(Ok(1..))
                ) {
                    let _ = stream.write_all(response.as_bytes()).await;
                }
            }
        });

        let pool = BrowserPool::new(Arc::new(CdpFactory));
        let mut request = request(&format!("http://{address}/hydration"));
        request.wait_until = crawl4rs_core::WaitUntil::DomContentLoaded;
        request.recovery_wait_for_text = true;
        let response = pool.run(&request).await;
        server.abort();
        let body = response.expect("render the delayed fixture").body;
        let html = String::from_utf8_lossy(&body);
        assert!(html.contains("<main id=\"app\">Recovered hydration content."));
    }

    #[tokio::test]
    #[ignore = "requires an installed Chromium binary"]
    async fn guarded_navigation_reuses_process_but_never_request_state() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct CountingFactory(AtomicUsize);
        #[async_trait]
        impl BrowserFactory for CountingFactory {
            async fn launch(
                &self,
                cfg: &BrowserConfig,
            ) -> Result<Box<dyn BrowserSession>, CrawlError> {
                self.0.fetch_add(1, Ordering::Relaxed);
                CdpFactory.launch(cfg).await
            }
        }

        assert!(find_browser().is_some(), "Chromium is required");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let navigation_started = Arc::new(Notify::new());
        let fixture_started = navigation_started.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let Ok(Ok(size)) = timeout(Duration::from_secs(1), stream.read(&mut request)).await
                else {
                    continue;
                };
                if request[..size].starts_with(b"GET /hang ") {
                    fixture_started.notify_one();
                    let _ = timeout(Duration::from_secs(2), stream.read(&mut request)).await;
                    continue;
                }
                let seed = request[..size].starts_with(b"GET /seed ");
                let body = if seed {
                    r#"<!doctype html><p id="result"></p><script>
                        document.cookie = 'guarded_fixture=first; Path=/';
                        localStorage.setItem('guarded_fixture', 'first');
                        sessionStorage.setItem('guarded_fixture', 'first');
                        document.getElementById('result').textContent =
                            document.cookie.includes('guarded_fixture=first') &&
                            localStorage.getItem('guarded_fixture') === 'first' &&
                            sessionStorage.getItem('guarded_fixture') === 'first'
                            ? 'state-seeded' : 'seed-failed';
                        </script>"#
                } else {
                    r#"<!doctype html><p id="result"></p><script>
                        document.getElementById('result').textContent =
                            document.cookie.includes('guarded_fixture=') ||
                            localStorage.getItem('guarded_fixture') !== null ||
                            sessionStorage.getItem('guarded_fixture') !== null
                            ? 'state-leaked' : 'context-clean';
                        </script>"#
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let factory = Arc::new(CountingFactory(AtomicUsize::new(0)));
        let pool = BrowserPool::new(factory.clone());
        let mut elapsed = Vec::new();
        for index in 0..6 {
            let (path, expected) = if index == 0 {
                ("seed", "<p id=\"result\">state-seeded</p>")
            } else {
                ("read", "<p id=\"result\">context-clean</p>")
            };
            let mut req = request(&format!("http://{address}/{path}"));
            req.browser.signed_transport = true;
            let start = std::time::Instant::now();
            let page = pool.run(&req).await.expect("guarded navigation");
            elapsed.push(start.elapsed());
            assert_eq!(page.status, 200);
            assert_eq!(page.final_url, req.url);
            let html = String::from_utf8_lossy(&page.body);
            assert!(html.contains(expected), "{html}");
            assert_eq!(pool.len().await, 1, "one idle Chromium after cleanup");
        }
        assert_eq!(factory.0.load(Ordering::Relaxed), 1);

        let mut req = request(&format!("http://{address}/hang"));
        req.browser.signed_transport = true;
        let mut cancelled = Box::pin(pool.run(&req));
        tokio::select! {
            signal = timeout(Duration::from_secs(5), navigation_started.notified()) => {
                signal.expect("request reached Chromium navigation");
            }
            result = &mut cancelled => panic!("blocked navigation unexpectedly returned: {result:?}"),
        }
        drop(cancelled);
        assert_eq!(
            pool.len().await,
            0,
            "cancelled Chromium cannot return to the pool"
        );
        req.url = format!("http://{address}/read");
        let recovered = pool.run(&req).await.expect("launch after cancellation");
        assert!(
            String::from_utf8_lossy(&recovered.body).contains("<p id=\"result\">context-clean</p>")
        );
        assert_eq!(factory.0.load(Ordering::Relaxed), 2);
        server.abort();
        elapsed[1..].sort_unstable();
        eprintln!(
            "Chromium cold {:?}, warm median {:?}",
            elapsed[0], elapsed[3]
        );
    }
}

#[cfg(test)]
mod policy_tests {
    use super::*;
    use crawl4rs_core::NetworkPolicy;
    use std::sync::Arc;
    use tokio::net::TcpStream;
    use tokio_tungstenite::WebSocketStream;
    struct Policy {
        denied: bool,
        unavailable: bool,
        gate: Arc<tokio::sync::Mutex<std::time::Instant>>,
    }
    #[async_trait]
    impl NetworkPolicy for Policy {
        async fn before(&self, _url: &str) -> Result<NetworkLease, CrawlError> {
            if self.unavailable {
                return Err(CrawlError::RobotsUnavailable("fixture".into()));
            }
            if self.denied {
                return Err(CrawlError::RobotsDenied("fixture".into()));
            }
            Ok(NetworkLease::new(self.gate.clone().lock_owned().await))
        }
        fn after(&self, _url: &str, _status: u16, _headers: &[(String, String)], _body: &[u8]) {}
    }
    async fn fixture(denied: bool) -> (PolicySocket, WebSocketStream<TcpStream>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(connect_async(format!("ws://{address}")), async {
            let (stream, _) = listener.accept().await.unwrap();
            tokio_tungstenite::accept_async(stream).await.unwrap()
        });
        let mut socket = PolicySocket::new(client.unwrap().0);
        socket.primary_session = Some("main".into());
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Policy {
            denied,
            unavailable: false,
            gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
        })));
        (socket, server)
    }

    #[tokio::test]
    async fn rejected_policy_command_reports_only_matching_method() {
        let (mut socket, mut server) = fixture(false).await;
        socket
            .command(
                "main",
                "Fetch.continueRequest",
                json!({"requestId":"private-request"}),
            )
            .await
            .unwrap();
        let first = command(&mut server).await;
        socket
            .command("main", "Network.enable", json!({}))
            .await
            .unwrap();
        let _second = command(&mut server).await;
        server
            .send(Message::Text(
                json!({"id":first["id"],"error":{"message":"private response detail"}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let error = read_cdp(&mut socket).await.unwrap_err();
        assert!(
            matches!(error, CrawlError::Other(message) if message == "browser policy command rejected (Fetch.continueRequest)")
        );
    }

    #[tokio::test]
    async fn navigation_reply_before_frame_tree_keeps_only_a_unique_matching_denial() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move {
            let reply = cdp_call(
                &mut socket,
                &mut 1,
                &mut VecDeque::new(),
                Some("main"),
                "Page.navigate",
                json!({"url":"https://example.test/"}),
            )
            .await
            .unwrap();
            let frame = reply["result"]["frameId"].as_str().unwrap();
            assert!(
                socket
                    .pending_document_denial("main", frame)
                    .unwrap()
                    .to_string()
                    .contains("HTTP 403")
            );
            assert!(socket.pending_document_denial("other", frame).is_none());
            assert!(socket.pending_document_denial("main", "child").is_none());
            socket.frame_denials.insert(
                -1,
                (
                    "main".into(),
                    frame.into(),
                    String::new(),
                    CrawlError::fetch("ambiguous"),
                ),
            );
            assert!(socket.pending_document_denial("main", frame).is_none());
        });
        let nav = command(&mut server).await;
        let mut event = paused("blocked-main");
        event["params"]["resourceType"] = json!("Document");
        event["params"]["frameId"] = json!("root");
        event["params"]["responseStatusCode"] = json!(403);
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert_eq!(command(&mut server).await["method"], "Page.getFrameTree");
        server.send(Message::Text(json!({"id":nav["id"],"sessionId":"main","result":{"frameId":"root","errorText":"net::ERR_BLOCKED_BY_CLIENT"}}).to_string().into())).await.unwrap();
        read.await.unwrap();
    }

    #[tokio::test]
    async fn vanished_interception_for_an_optional_request_does_not_fail_other_requests() {
        for (optional, message, fatal) in [
            (true, "Invalid InterceptionId.", false),
            (false, "Invalid InterceptionId.", true),
            (true, "Invalid headers.", true),
        ] {
            let (mut socket, mut server) = fixture(false).await;
            socket.remember_policy_command(-1, "Fetch.continueRequest", optional);
            let read = tokio::spawn(async move { read_cdp(&mut socket).await });
            for reply in [
                json!({"id":-1,"error":{"code":-32602,"message":message}}),
                json!({"method":"done"}),
            ] {
                server
                    .send(Message::Text(reply.to_string().into()))
                    .await
                    .unwrap();
            }
            let result = read.await.unwrap();
            if fatal {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap()["method"], "done");
            }
        }
    }

    #[tokio::test]
    async fn navigation_command_respects_the_remaining_page_deadline() {
        let (mut socket, _server) = fixture(false).await;
        socket.page_deadline = Some(tokio::time::Instant::now() + Duration::from_millis(20));
        let result = timeout(
            Duration::from_secs(1),
            cdp_call(
                &mut socket,
                &mut 1,
                &mut VecDeque::new(),
                Some("main"),
                "Page.navigate",
                json!({"url":"https://example.com/"}),
            ),
        )
        .await
        .unwrap();
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("cdp command Page.navigate timed out")
        );
    }

    #[tokio::test]
    async fn signed_frame_installs_document_guards_before_resuming_without_a_context() {
        use crawl4rs_core::request_signing::*;
        struct Audit;
        #[async_trait]
        impl RequestAudit for Audit {
            async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        let (mut socket, mut server) = fixture(false).await;
        socket.signing = Some(SigningContext {
            signer: Arc::new(
                Ed25519Signer::from_seed(
                    &[7; 32],
                    "browser-key".into(),
                    "https://crawler.example/".into(),
                )
                .unwrap(),
            ),
            audit: Arc::new(Audit),
        });
        let read = tokio::spawn(async move {
            loop {
                if read_cdp(&mut socket).await?["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        server
            .send(Message::Text(
                json!({"method":"Target.attachedToTarget","sessionId":"main",
                    "params":{"sessionId":"child","waitingForDebugger":true,
                              "targetInfo":{"type":"iframe","targetId":"frame"}}})
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        for expected in [
            "Network.enable",
            "Network.setCacheDisabled",
            "Network.setBypassServiceWorker",
            "Network.setUserAgentOverride",
            "Network.setBlockedURLs",
            "Runtime.enable",
            "Page.enable",
            "Target.setAutoAttach",
            "Page.addScriptToEvaluateOnNewDocument",
            "Page.addScriptToEvaluateOnNewDocument",
        ] {
            let setup = command(&mut server).await;
            assert_eq!(setup["sessionId"], "child");
            assert_eq!(setup["method"], expected);
            if expected == "Page.addScriptToEvaluateOnNewDocument" {
                assert_eq!(setup["params"]["runImmediately"], true);
            }
            server
                .send(Message::Text(
                    json!({"id":setup["id"],"result":{}}).to_string().into(),
                ))
                .await
                .unwrap();
        }
        let fetch = command(&mut server).await;
        assert_eq!(fetch["method"], "Fetch.enable");
        assert!(
            timeout(Duration::from_millis(20), server.next())
                .await
                .is_err()
        );
        server
            .send(Message::Text(
                json!({"id":fetch["id"],"result":{}}).to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(
            command(&mut server).await["method"],
            "Runtime.runIfWaitingForDebugger"
        );
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        read.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn unsigned_worker_inherits_parent_fetch_guard_and_waits_for_all_setup_acks() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        server.send(Message::Text(json!({"method":"Target.attachedToTarget","sessionId":"main",
            "params":{"sessionId":"worker","targetInfo":{"type":"worker","targetId":"worker-target"}}}).to_string().into())).await.unwrap();
        let mut ids = Vec::new();
        for _ in 0..9 {
            let message = command(&mut server).await;
            assert_ne!(message["method"], "Fetch.enable");
            assert_ne!(message["method"], "Runtime.runIfWaitingForDebugger");
            assert_eq!(message["sessionId"], "worker");
            ids.push(message["id"].as_i64().unwrap());
        }
        for id in &ids[..8] {
            server
                .send(Message::Text(
                    json!({"id":id,"result":{}}).to_string().into(),
                ))
                .await
                .unwrap();
        }
        assert!(
            timeout(Duration::from_millis(20), server.next())
                .await
                .is_err()
        );
        server
            .send(Message::Text(
                json!({"id":ids[8],"result":{}}).to_string().into(),
            ))
            .await
            .unwrap();
        assert_eq!(
            command(&mut server).await["method"],
            "Runtime.runIfWaitingForDebugger"
        );
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        read.await.unwrap().unwrap();
    }

    #[test]
    fn text_mode_omits_browser_manifests_but_not_application_manifest_fetches() {
        assert!(omitted_text_resource(
            Some("Manifest"),
            "https://example.test/app.webmanifest"
        ));
        assert!(!omitted_text_resource(
            Some("Fetch"),
            "https://example.test/app.webmanifest"
        ));
    }

    #[test]
    fn text_mode_identifies_explicit_media_fetches_only() {
        assert!(omitted_text_resource(
            Some("Fetch"),
            "https://example.test/v?mime=video%2Fmp4"
        ));
        assert!(omitted_text_resource(
            Some("XHR"),
            "https://example.test/v?MIME=Audio%2Fwebm"
        ));
        assert!(!omitted_text_resource(
            Some("Script"),
            "https://example.test/v?mime=video%2Fmp4"
        ));
        assert!(!omitted_text_resource(
            Some("Document"),
            "https://example.test/v?mime=image%2Fpng"
        ));
        assert!(!omitted_text_resource(
            Some("Fetch"),
            "https://example.test/v?mime=application%2Fjson"
        ));
        assert!(!omitted_text_resource(
            Some("XHR"),
            "https://example.test/video"
        ));
    }

    #[tokio::test]
    async fn text_mode_blocks_media_and_manifests_before_policy_authorization() {
        let (mut socket, mut server) = fixture(false).await;
        socket.text_mode = true;
        let read = tokio::spawn(async move {
            assert_eq!(
                read_cdp(&mut socket).await?["method"],
                "Network.requestWillBeSent"
            );
            let value = read_cdp(&mut socket).await?;
            Ok::<_, CrawlError>((
                value,
                socket.leases.len(),
                socket.tasks.len(),
                std::mem::take(&mut socket.denied),
            ))
        });
        server
            .send(Message::Text(
                json!({
                    "method":"Network.requestWillBeSent","sessionId":"main",
                    "params":{"type":"Manifest","requestId":"browser-manifest"}
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        for (kind, url) in [
            ("Image", "https://example.test/cover.png"),
            ("Manifest", "https://example.test/app.webmanifest"),
            ("Other", "https://example.test/second.webmanifest"),
            ("Fetch", "https://example.test/v?mime=video%2Fmp4"),
            ("XHR", "https://example.test/v?mime=video%2Fmp4"),
        ] {
            let mut event = paused(kind);
            event["params"]["resourceType"] = json!(kind);
            event["params"]["request"]["url"] = json!(url);
            if kind == "Other" {
                event["params"]["networkId"] = json!("browser-manifest");
            }
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        }
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        let (event, leases, tasks, omitted) = read.await.unwrap().unwrap();
        assert_eq!(event["method"], "done");
        assert_eq!((leases, tasks), (0, 0));
        assert_eq!(omitted[1]["type"], "manifest_not_requested");
        assert_eq!(omitted[2]["type"], "manifest_not_requested");
    }

    #[tokio::test]
    async fn access_denied_response_blocks_optional_resource_but_not_parent() {
        for kind in ["Image", "Document"] {
            let (mut socket, mut server) = fixture(false).await;
            let read = tokio::spawn(async move {
                let event = read_cdp(&mut socket).await?;
                Ok::<_, CrawlError>((event, socket.denied.len()))
            });
            let mut event = paused("denied");
            event["params"]["resourceType"] = json!(kind);
            event["params"]["responseStatusCode"] = json!(403);
            if kind == "Document" {
                event["params"]["frameId"] = json!("child");
            }
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
            if kind == "Document" {
                let tree = command(&mut server).await;
                assert_eq!(tree["method"], "Page.getFrameTree");
                server.send(Message::Text(json!({"id":tree["id"],"result":{"frameTree":{"frame":{"id":"main"},"childFrames":[{"frame":{"id":"child","parentId":"main"}}]}}}).to_string().into())).await.unwrap();
            }
            server
                .send(Message::Text(json!({"method":"done"}).to_string().into()))
                .await
                .unwrap();
            let (event, denied) = read.await.unwrap().unwrap();
            assert_eq!(event["method"], "done");
            assert_eq!(denied, 1);
        }
    }

    #[tokio::test]
    async fn stale_policy_denial_remains_fatal_even_for_an_optional_resource() {
        struct Stale;
        #[async_trait]
        impl NetworkPolicy for Stale {
            async fn before(&self, _: &str) -> Result<NetworkLease, CrawlError> {
                Err(CrawlError::PolicyDenied("stale delivery".into()))
            }
            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
        }
        let (mut socket, mut server) = fixture(false).await;
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Stale)));
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("stale");
        event["params"]["resourceType"] = json!("Image");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert!(matches!(
            read.await.unwrap().unwrap_err(),
            CrawlError::PolicyDenied(_)
        ));
    }

    #[tokio::test]
    async fn denied_main_unknown_or_detached_document_response_still_fails_closed() {
        for frame in [None, Some("main"), Some("detached")] {
            let (mut socket, mut server) = fixture(false).await;
            let read = tokio::spawn(async move { read_cdp(&mut socket).await });
            let mut event = paused("blocked");
            event["params"]["resourceType"] = json!("Document");
            event["params"]["responseStatusCode"] = json!(403);
            if let Some(frame) = frame {
                event["params"]["frameId"] = json!(frame);
            }
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
            if frame.is_some() {
                let tree = command(&mut server).await;
                assert_eq!(tree["method"], "Page.getFrameTree");
                server
                    .send(Message::Text(
                        json!({"id":tree["id"],"result":{"frameTree":{"frame":{"id":"main"}}}})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
            }
            assert!(read.await.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn content_use_denial_is_fatal_even_for_optional_media() {
        struct Restricted;
        #[async_trait]
        impl NetworkPolicy for Restricted {
            async fn before(&self, _: &str) -> Result<NetworkLease, CrawlError> {
                unreachable!()
            }
            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
            fn response_allowed(&self, _: &[(String, String)]) -> bool {
                false
            }
        }
        let (mut socket, mut server) = fixture(false).await;
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Restricted)));
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("restricted");
        event["params"]["resourceType"] = json!("Image");
        event["params"]["responseStatusCode"] = json!(200);
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert!(read.await.unwrap().is_err());
    }
    async fn command(server: &mut WebSocketStream<TcpStream>) -> Value {
        let frame = timeout(Duration::from_secs(2), server.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    }
    fn paused(id: &str) -> Value {
        json!({"sessionId":"main","method":"Fetch.requestPaused","params":{"requestId":id,"networkId":id,"request":{"url":"https://example.com/blocked"}}})
    }

    #[tokio::test]
    async fn unsigned_browser_request_cannot_skip_regional_origin_admission() {
        struct DeniedBudget(Policy);
        #[async_trait]
        impl NetworkPolicy for DeniedBudget {
            async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
                self.0.before(url).await
            }
            async fn acquire_origin(&self, _: &str) -> Result<(), CrawlError> {
                Err(crawl4rs_core::origin_budget_deadline())
            }
            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
        }
        let (mut socket, mut server) = fixture(false).await;
        socket.policy = Some(SharedNetworkPolicy(Arc::new(DeniedBudget(Policy {
            denied: false,
            unavailable: false,
            gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
        }))));
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        server
            .send(Message::Text(paused("budget").to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert_eq!(
            read.await.unwrap().unwrap_err().failure_code(),
            crawl4rs_core::FailureCode::OriginWaitDeadline,
        );
    }

    #[tokio::test]
    async fn main_browser_get_retries_signer_503_before_dispatch() {
        use crawl4rs_core::request_signing::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Audit(AtomicUsize);
        #[async_trait]
        impl RequestAudit for Audit {
            async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(CrawlError::SignerUnavailable)
                } else {
                    Ok(())
                }
            }
        }

        let (mut socket, mut server) = fixture(false).await;
        socket.page_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(5));
        let audit = Arc::new(Audit::default());
        socket.signing = Some(SigningContext {
            signer: Arc::new(
                Ed25519Signer::from_seed(
                    &[7; 32],
                    "browser-key".into(),
                    "https://crawler.example/".into(),
                )
                .unwrap(),
            ),
            audit: audit.clone(),
        });
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("retry");
        event["params"]["resourceType"] = json!("Document");
        event["params"]["frameId"] = json!("root");
        event["params"]["request"]["method"] = json!("GET");
        event["params"]["request"]["headers"] = json!({"Accept":"text/html"});
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();

        let continued = command(&mut server).await;
        assert_eq!(continued["method"], "Fetch.continueRequest");
        assert_eq!(audit.0.load(Ordering::SeqCst), 2);
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        assert_eq!(read.await.unwrap().unwrap()["method"], "done");
    }

    #[tokio::test]
    async fn signed_browser_requests_replace_old_headers_and_body_requests_fail_closed() {
        use crawl4rs_core::request_signing::*;
        struct Audit;
        #[async_trait]
        impl RequestAudit for Audit {
            async fn authorize(&self, _: RequestAuthorization) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        for with_body in [false, true] {
            let key = Arc::new(
                Ed25519Signer::from_seed(
                    &[7; 32],
                    "browser-key".into(),
                    "https://crawler.example/".into(),
                )
                .unwrap(),
            );
            let (mut socket, mut server) = fixture(false).await;
            socket.signing = Some(SigningContext {
                signer: key.clone(),
                audit: Arc::new(Audit),
            });
            let read = tokio::spawn(async move {
                loop {
                    let value = read_cdp(&mut socket).await?;
                    if value["method"] == "done" {
                        return Ok::<_, CrawlError>(());
                    }
                }
            });
            let mut event = paused("signed");
            event["params"]["request"]["method"] = json!(if with_body { "POST" } else { "GET" });
            event["params"]["request"]["headers"] = json!({"Accept":"text/html","Signature":"old-signature","oxcrawl-request-id":"old-id"});
            if with_body {
                event["params"]["request"]["hasPostData"] = json!(true);
            }
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            let message = command(&mut server).await;
            if with_body {
                assert_eq!(message["method"], "Fetch.failRequest");
                assert!(
                    read.await
                        .unwrap()
                        .unwrap_err()
                        .to_string()
                        .contains("byte-exact")
                );
            } else {
                assert_eq!(message["method"], "Fetch.continueRequest");
                let headers = message["params"]["headers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|h| {
                        (
                            h["name"].as_str().unwrap().to_string(),
                            h["value"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect::<Vec<_>>();
                let verified = verify_request(
                    "GET",
                    "https://example.com/blocked",
                    &headers,
                    &[],
                    key.identity(),
                    key.key_id(),
                    key.public_key(),
                    None,
                )
                .unwrap();
                assert_ne!(verified.request_id, "old-id");
                server
                    .send(Message::Text(json!({"method":"done"}).to_string().into()))
                    .await
                    .unwrap();
                read.await.unwrap().unwrap();
            }
        }
    }
    #[tokio::test]
    async fn denied_browser_request_is_failed_without_continuation() {
        let (mut socket, mut server) = fixture(true).await;
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        server
            .send(Message::Text(paused("one").to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        let error = read.await.unwrap().unwrap_err();
        assert!(matches!(error, CrawlError::RobotsDenied(_)));
        assert!(error.to_string().contains("https://example.com/blocked"));
    }
    #[tokio::test]
    async fn unavailable_optional_resources_do_not_discard_the_document() {
        let failures: [fn() -> CrawlError; 6] = [
            || CrawlError::Signing("regional signer returned HTTP 403".into()),
            || CrawlError::OriginBudgetUnavailable,
            crawl4rs_core::origin_budget_deadline,
            || {
                CrawlError::Other("fixture DNS outage".into())
                    .diagnosed(crawl4rs_core::FailureCode::Dns)
            },
            || {
                CrawlError::Other("fixture DNS returned no public address".into())
                    .diagnosed(crawl4rs_core::FailureCode::DnsNoPublicAddress)
            },
            || CrawlError::DnsNoRecords,
        ];
        for failure in failures {
            for subresource in [true, false] {
                let (mut socket, mut server) = fixture(false).await;
                let reason = failure();
                let detail = reason.to_string();
                let code = reason.failure_code();
                let wait_deadline = matches!(reason, CrawlError::OriginWaitDeadline(_));
                let blocked_address = code == crawl4rs_core::FailureCode::DnsNoPublicAddress
                    && !matches!(reason, CrawlError::DnsNoRecords);
                socket
                    .tx
                    .send(AuthorizedRequest {
                        session: "main".into(),
                        request: "denied".into(),
                        network: "denied".into(),
                        url: "https://example.com/asset".into(),
                        subresource,
                        document_frame: None,
                        result: Err(reason),
                    })
                    .await
                    .unwrap();
                let read = tokio::spawn(async move { read_cdp(&mut socket).await });
                assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
                if subresource && !blocked_address {
                    server
                        .send(Message::Text(json!({"method":"done"}).to_string().into()))
                        .await
                        .unwrap();
                    assert_eq!(read.await.unwrap().unwrap()["method"], "done");
                } else {
                    let error = read.await.unwrap().unwrap_err();
                    assert!(error.to_string().contains(&detail));
                    assert_eq!(error.failure_code(), code);
                    if wait_deadline {
                        assert!(matches!(error, CrawlError::OriginWaitDeadline(_)));
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn robots_denied_subresource_does_not_discard_allowed_document() {
        let (mut socket, mut server) = fixture(true).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        let mut event = paused("optional-api");
        event["params"]["resourceType"] = json!("XHR");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        assert!(read.await.unwrap().is_ok());
    }
    #[tokio::test]
    async fn auxiliary_target_resumes_only_after_guard_acknowledgement() {
        for denied in [false, true] {
            let (mut socket, mut server) = fixture(false).await;
            let read = tokio::spawn(async move {
                loop {
                    let value = read_cdp(&mut socket).await?;
                    if value["method"] == "done" {
                        return Ok::<_, CrawlError>(());
                    }
                }
            });
            server.send(Message::Text(json!({"method":"Target.attachedToTarget","params":{"sessionId":"child","waitingForDebugger":true}}).to_string().into())).await.unwrap();
            for expected in [
                "Network.enable",
                "Network.setCacheDisabled",
                "Network.setBypassServiceWorker",
                "Network.setUserAgentOverride",
            ] {
                assert_eq!(command(&mut server).await["method"], expected);
            }
            let guard = command(&mut server).await;
            assert_eq!(guard["method"], "Fetch.enable");
            assert!(
                timeout(Duration::from_millis(30), server.next())
                    .await
                    .is_err()
            );
            let reply = if denied {
                json!({"id":guard["id"],"error":{"message":"guard failed"}})
            } else {
                json!({"id":guard["id"],"result":{}})
            };
            server
                .send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
            if denied {
                assert!(read.await.unwrap().is_err());
            } else {
                let resume = command(&mut server).await;
                assert_eq!(resume["method"], "Runtime.runIfWaitingForDebugger");
                assert_eq!(resume["sessionId"], "child");
                server
                    .send(Message::Text(json!({"method":"done"}).to_string().into()))
                    .await
                    .unwrap();
                assert!(read.await.unwrap().is_ok());
            }
        }
    }
    #[tokio::test]
    async fn robots_denied_child_document_remains_blocked_without_discarding_parent() {
        let (mut socket, mut server) = fixture(true).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(std::mem::take(&mut socket.denied));
                }
            }
        });
        server.send(Message::Text(json!({"sessionId":"main","method":"Page.frameAttached","params":{"frameId":"ad-frame","parentFrameId":"article-frame"}}).to_string().into())).await.unwrap();
        let mut event = paused("ad-document");
        event["params"]["resourceType"] = json!("Document");
        event["params"]["frameId"] = json!("ad-frame");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        let query = command(&mut server).await;
        assert_eq!(query["method"], "Page.getFrameTree");
        server.send(Message::Text(json!({"id":query["id"],"result":{"frameTree":{"frame":{"id":"article-frame"},"childFrames":[{"frame":{"id":"ad-frame"}}]}}}).to_string().into())).await.unwrap();
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        let denied = read
            .await
            .unwrap()
            .expect("blocked child must not discard allowed parent");
        assert_eq!(denied.len(), 1);
    }
    #[tokio::test]
    async fn main_unknown_detached_and_other_session_documents_still_fail_closed() {
        for case in ["main", "unknown", "detached", "other-session", "promoted"] {
            let (mut socket, mut server) = fixture(true).await;
            let read = tokio::spawn(async move {
                loop {
                    read_cdp(&mut socket).await?;
                }
                #[allow(unreachable_code)]
                Ok::<(), CrawlError>(())
            });
            server.send(Message::Text(json!({"sessionId":"main","method":"Page.frameAttached","params":{"frameId":"child","parentFrameId":"root"}}).to_string().into())).await.unwrap();
            if case == "detached" {
                server.send(Message::Text(json!({"sessionId":"main","method":"Page.frameDetached","params":{"frameId":"child"}}).to_string().into())).await.unwrap();
            }
            if case == "promoted" {
                server.send(Message::Text(json!({"sessionId":"main","method":"Page.frameNavigated","params":{"frame":{"id":"child"}}}).to_string().into())).await.unwrap();
            }
            let mut event = paused("document");
            event["params"]["resourceType"] = json!("Document");
            event["params"]["frameId"] = json!(match case {
                "main" => "root",
                "unknown" => "unknown",
                _ => "child",
            });
            if case == "other-session" {
                event["sessionId"] = json!("other");
            }
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
            let query = command(&mut server).await;
            assert_eq!(query["method"], "Page.getFrameTree");
            server.send(Message::Text(json!({"id":query["id"],"result":{"frameTree":{"frame":{"id":if case == "promoted" {"child"} else {"root"}}}}}).to_string().into())).await.unwrap();
            let result = timeout(Duration::from_secs(2), read)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(result, Err(CrawlError::RobotsDenied(_))), "{case}");
        }
    }
    #[tokio::test]
    async fn late_child_frame_evidence_is_verified_after_request_is_blocked() {
        let (mut socket, mut server) = fixture(true).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(socket.denied.len());
                }
            }
        });
        let mut event = paused("child-document");
        event["params"]["resourceType"] = json!("Document");
        event["params"]["frameId"] = json!("late-child");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        let query = command(&mut server).await;
        assert_eq!(query["method"], "Page.getFrameTree");
        server.send(Message::Text(json!({"id":query["id"],"result":{"frameTree":{"frame":{"id":"root"},"childFrames":[{"frame":{"id":"late-child","parentId":"root"}}]}}}).to_string().into())).await.unwrap();
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        assert_eq!(read.await.unwrap().unwrap(), 1);
    }
    #[tokio::test]
    async fn robots_unavailable_subresource_remains_blocked_without_discarding_document() {
        let (mut socket, mut server) = fixture(false).await;
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Policy {
            denied: false,
            unavailable: true,
            gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
        })));
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        let mut event = paused("optional-api");
        event["params"]["resourceType"] = json!("XHR");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        assert!(read.await.unwrap().is_ok());
    }
    #[tokio::test]
    async fn challenged_response_is_never_released_to_page_scripts() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("one");
        event["params"]["responseStatusCode"] = json!(200);
        event["params"]["responseHeaders"] = json!([{"name":"cf-mitigated","value":"challenge"}]);
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert!(read.await.unwrap().is_err());
    }
    #[tokio::test]
    async fn captcha_document_is_inspected_before_execution() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("one");
        event["params"]["responseStatusCode"] = json!(200);
        event["params"]["resourceType"] = json!("Document");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        let inspect = command(&mut server).await;
        assert_eq!(inspect["method"], "Fetch.getResponseBody");
        server.send(Message::Text(json!({"id":inspect["id"],"result":{"body":"<html><title>Just a moment...</title><body>Checking your browser</body></html>","base64Encoded":false}}).to_string().into())).await.unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert!(read.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn reserved_tdm_document_is_blocked_before_browser_execution() {
        struct Mining;
        #[async_trait]
        impl NetworkPolicy for Mining {
            async fn before(&self, _: &str) -> Result<NetworkLease, CrawlError> {
                unreachable!("fixture starts with a paused response")
            }
            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
            async fn check_document(
                &self,
                page: FetchedPage,
                already_utf8: bool,
            ) -> Result<(), CrawlError> {
                crawl4rs_core::ContentPurpose::AiInput
                    .check_tdm_document(page, already_utf8)
                    .await
                    .map(drop)
            }
        }
        let (mut socket, mut server) = fixture(false).await;
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Mining)));
        let read = tokio::spawn(async move { read_cdp(&mut socket).await });
        let mut event = paused("reserved");
        event["params"]["responseStatusCode"] = json!(200);
        event["params"]["resourceType"] = json!("Document");
        server
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
        let inspect = command(&mut server).await;
        assert_eq!(inspect["method"], "Fetch.getResponseBody");
        let reply = json!({
            "id": inspect["id"],
            "result": {"body": "<html><head><meta name='tdm-reservation' content='1'></head></html>"}
        });
        server
            .send(Message::Text(reply.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        assert!(matches!(
            read.await.unwrap(),
            Err(CrawlError::PolicyDenied(_))
        ));
    }
    #[tokio::test]
    async fn failed_response_releases_host_lease_without_authorizing_a_second_send() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        server
            .send(Message::Text(paused("first").to_string().into()))
            .await
            .unwrap();
        assert_eq!(
            command(&mut server).await["method"],
            "Fetch.continueRequest"
        );
        server
            .send(Message::Text(paused("second").to_string().into()))
            .await
            .unwrap();
        let mut failure = paused("first");
        failure["params"]["responseErrorReason"] = json!("ConnectionClosed");
        server
            .send(Message::Text(failure.to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        let next = command(&mut server).await;
        assert_eq!(next["method"], "Fetch.continueRequest");
        assert_eq!(next["params"]["requestId"], "second");
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        read.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn queued_authorization_does_not_block_response_events() {
        let (mut socket, mut server) = fixture(false).await;
        let read = tokio::spawn(async move {
            loop {
                let event = read_cdp(&mut socket).await?;
                if event["method"] == "done" {
                    return Ok::<_, CrawlError>(());
                }
            }
        });
        server
            .send(Message::Text(paused("one").to_string().into()))
            .await
            .unwrap();
        assert_eq!(command(&mut server).await["params"]["requestId"], "one");
        server
            .send(Message::Text(paused("two").to_string().into()))
            .await
            .unwrap();
        server.send(Message::Text(json!({"method":"Network.loadingFinished","sessionId":"main","params":{"requestId":"one"}}).to_string().into())).await.unwrap();
        let second = command(&mut server).await;
        assert_eq!(second["method"], "Fetch.continueRequest");
        assert_eq!(second["params"]["requestId"], "two");
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        assert!(read.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn content_recovery_prefers_chromium_priority_within_an_origin() {
        let (mut socket, mut server) = fixture(false).await;
        socket.prioritize_content = true;
        let gate = socket.resource_gate("https://example.com/blocked").unwrap();
        let held = gate.acquire(ResourcePriority::Normal).await;
        let (queued, ready) = tokio::sync::oneshot::channel();
        let read = tokio::spawn(async move {
            assert_eq!(read_cdp(&mut socket).await.unwrap()["method"], "queued");
            queued.send(()).unwrap();
            loop {
                if read_cdp(&mut socket).await.unwrap()["method"] == "done" {
                    break;
                }
            }
        });
        for (id, kind, priority) in [
            ("preload", "Script", "Low"),
            ("render", "Script", "High"),
            ("style", "Stylesheet", "VeryHigh"),
            ("data", "Fetch", "High"),
        ] {
            let mut event = paused(id);
            event["params"]["resourceType"] = json!(kind);
            event["params"]["request"]["initialPriority"] = json!(priority);
            server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
        server
            .send(Message::Text(json!({"method":"queued"}).to_string().into()))
            .await
            .unwrap();
        ready.await.unwrap();
        drop(held);
        for id in ["style", "data", "render", "preload"] {
            assert_eq!(command(&mut server).await["params"]["requestId"], id);
            server.send(Message::Text(json!({"method":"Network.loadingFinished","sessionId":"main","params":{"requestId":id}}).to_string().into())).await.unwrap();
        }
        server
            .send(Message::Text(json!({"method":"done"}).to_string().into()))
            .await
            .unwrap();
        read.await.unwrap();
    }

    #[tokio::test]
    async fn one_page_cannot_queue_a_burst_of_subresources_ahead_of_another_document() {
        struct ObservedPolicy {
            gate: Arc<tokio::sync::Mutex<std::time::Instant>>,
            entered: mpsc::UnboundedSender<String>,
        }
        #[async_trait]
        impl NetworkPolicy for ObservedPolicy {
            async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
                self.entered.send(url.to_owned()).unwrap();
                Ok(NetworkLease::new(self.gate.clone().lock_owned().await))
            }

            fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
        }
        let (mut busy, mut busy_server) = fixture(false).await;
        let (mut next, mut next_server) = fixture(false).await;
        busy.prioritize_content = true;
        let (entered, mut arrivals) = mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Mutex::new(std::time::Instant::now()));
        let held = gate.clone().lock_owned().await;
        let policy = SharedNetworkPolicy(Arc::new(ObservedPolicy { gate, entered }));
        busy.policy = Some(policy.clone());
        next.policy = Some(policy);
        let busy_read = tokio::spawn(async move { read_cdp(&mut busy).await });
        let next_read = tokio::spawn(async move { read_cdp(&mut next).await });
        for id in ["script-a", "script-b", "script-c", "script-d"] {
            let mut event = paused(id);
            event["params"]["resourceType"] = json!("Script");
            busy_server
                .send(Message::Text(event.to_string().into()))
                .await
                .unwrap();
        }
        assert_eq!(
            timeout(Duration::from_secs(2), arrivals.recv())
                .await
                .unwrap()
                .as_deref(),
            Some("https://example.com/blocked")
        );
        assert!(
            timeout(Duration::from_millis(100), arrivals.recv())
                .await
                .is_err()
        );

        let mut root = paused("next-document");
        root["params"]["resourceType"] = json!("Document");
        root["params"]["frameId"] = json!("root");
        root["params"]["request"]["url"] = json!("https://example.com/next");
        next_server
            .send(Message::Text(root.to_string().into()))
            .await
            .unwrap();
        assert_eq!(
            timeout(Duration::from_secs(2), arrivals.recv())
                .await
                .unwrap()
                .as_deref(),
            Some("https://example.com/next")
        );
        drop(held);
        let script = command(&mut busy_server).await;
        busy_server
            .send(Message::Text(
                json!({
                    "method":"Network.loadingFinished","sessionId":"main",
                    "params":{"requestId":script["params"]["requestId"]}
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        assert_eq!(
            command(&mut next_server).await["params"]["requestId"],
            "next-document"
        );
        busy_read.abort();
        next_read.abort();
    }
}

/// Only complete byte entries are accepted; override the actual payload with the signed bytes.
fn browser_signing_request(url: &str, request: &Value) -> Result<FetchRequest, CrawlError> {
    let has_body = request["hasPostData"].as_bool() == Some(true)
        || request.get("postData").is_some()
        || request.get("postDataEntries").is_some();
    let mut body = Vec::new();
    if has_body {
        let entries = request["postDataEntries"]
            .as_array()
            .filter(|e| !e.is_empty())
            .ok_or_else(|| {
                CrawlError::fetch(
                    "signed browser bodies require byte-exact entries; request blocked",
                )
            })?;
        if entries.len() > 128 {
            return Err(CrawlError::fetch("too many browser body entries"));
        }
        for entry in entries {
            let encoded = entry["bytes"]
                .as_str()
                .filter(|s| s.len() <= 1_400_000)
                .ok_or_else(|| {
                    CrawlError::fetch("signed browser upload omitted file bytes; request blocked")
                })?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|_| CrawlError::fetch("invalid browser body bytes"))?;
            if body.len() + bytes.len() > 1_048_576 {
                return Err(CrawlError::fetch("signed browser body exceeds 1 MiB"));
            }
            body.extend_from_slice(&bytes);
        }
    }
    let headers = request["headers"]
        .as_object()
        .ok_or_else(|| CrawlError::fetch("missing browser request headers"))?;
    if headers.len() > 120 {
        return Err(CrawlError::fetch("too many browser request headers"));
    }
    let mut headers = headers
        .iter()
        .filter(|(name, _)| {
            !crawl4rs_core::request_signing::reserved_header(name)
                && !name.eq_ignore_ascii_case("content-length")
                && !name.eq_ignore_ascii_case("connection")
                && !name.eq_ignore_ascii_case("host")
                && !name.eq_ignore_ascii_case("transfer-encoding")
        })
        .map(|(name, value)| {
            let value = value
                .as_str()
                .ok_or_else(|| CrawlError::fetch("invalid browser request header"))?;
            if name.len() + value.len() > 8192 || value.contains(['\r', '\n']) {
                return Err(CrawlError::fetch("invalid browser request header"));
            }
            Ok((name.clone(), value.to_string()))
        })
        .collect::<Result<Vec<_>, CrawlError>>()?;
    if url::Url::parse(url).is_ok_and(|url| url.scheme() == "http") {
        // The continuation replaces Chrome's headers with this public subset.
        headers.retain(|(name, value)| {
            crawl4rs_core::request_signing::public_http_header(name, value)
        });
    }
    headers.push(("connection".into(), "close".into()));
    Ok(FetchRequest {
        url: url.into(),
        method: request["method"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("missing browser request method"))?
            .into(),
        headers,
        body,
        ..Default::default()
    })
}
