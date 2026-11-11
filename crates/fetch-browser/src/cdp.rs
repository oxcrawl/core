//! Minimal CDP client: launch Chromium, open a tab, navigate, read HTML.
//! Screenshot and PDF use `Page.captureScreenshot` and `Page.printToPDF`.

use crate::pool::{BrowserFactory, BrowserSession};
use async_trait::async_trait;
use base64::Engine;
use crawl4rs_core::{
    BrowserConfig, BrowserKind, CrawlError, FetchRequest, FetchedPage, VirtualScrollConfig,
};
use crawl4rs_core::{NetworkLease, SharedNetworkPolicy};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

pub fn find_browser() -> Option<PathBuf> {
    let names = [
        "chromium",
        "chromium-browser",
        "google-chrome",
        "google-chrome-stable",
    ];
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        for name in names {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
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
        let binary = find_browser()
            .ok_or_else(|| CrawlError::fetch("chromium not found on PATH; use fetch_mode=http"))?;
        let port = free_port().await?;
        let profile = cfg
            .user_data_dir
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join(format!("crawl4rs-chrome-{port}")));
        let profile_dir = profile.clone();
        tokio::task::spawn_blocking(move || std::fs::create_dir_all(profile_dir))
            .await
            .map_err(|err| CrawlError::fetch(format!("chrome profile: {err}")))?
            .map_err(|err| CrawlError::fetch(format!("chrome profile: {err}")))?;
        let mut cmd = Command::new(&binary);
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
            .arg(format!("--user-data-dir={}", profile.display()))
            .arg(format!(
                "--window-size={},{}",
                cfg.viewport_width, cfg.viewport_height
            ))
            .arg(format!("--user-agent={}", cfg.user_agent))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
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
        let mut child = cmd
            .spawn()
            .map_err(|err| CrawlError::fetch(format!("spawn chromium: {err}")))?;
        let stderr = child.stderr.take();
        wait_devtools(stderr, port).await?;
        let browser_ws = browser_websocket(port).await?;
        let (wire, _) = connect_async(&browser_ws)
            .await
            .map_err(|err| CrawlError::fetch(format!("cdp websocket: {err}")))?;
        let mut socket = PolicySocket::new(wire);
        let mut next_id = 1i64;
        let mut events = VecDeque::new();
        let created = cdp_call(
            &mut socket,
            &mut next_id,
            &mut events,
            None,
            "Target.createTarget",
            json!({"url": "about:blank"}),
        )
        .await?;
        let target_id = created["result"]["targetId"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("cdp createTarget missing targetId"))?
            .to_string();
        let attached = cdp_call(
            &mut socket,
            &mut next_id,
            &mut events,
            None,
            "Target.attachToTarget",
            json!({"targetId": target_id, "flatten": true}),
        )
        .await?;
        let session_id = attached["result"]["sessionId"]
            .as_str()
            .ok_or_else(|| CrawlError::fetch("cdp attachToTarget missing sessionId"))?
            .to_string();
        Ok(Box::new(CdpSession {
            child,
            socket,
            next_id,
            session_id,
            events,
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
        }))
    }
}

/// Only main-session document events establish navigation readiness. Child-frame
/// completion must not release a page whose deferred scripts are still loading.
#[derive(Default)]
struct NavigationReadiness {
    dom: bool,
    load: bool,
}

impl NavigationReadiness {
    fn note(&mut self, method: &str) {
        match method {
            "Page.domContentEventFired" => self.dom = true,
            "Page.loadEventFired" => {
                self.dom = true;
                self.load = true;
            }
            _ => {}
        }
    }

    fn ready(&self, until: crawl4rs_core::WaitUntil) -> bool {
        match until {
            crawl4rs_core::WaitUntil::DomContentLoaded => self.dom,
            crawl4rs_core::WaitUntil::Load | crawl4rs_core::WaitUntil::NetworkIdle => self.load,
        }
    }
}

struct CdpSession {
    child: Child,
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

const FLATTEN_SHADOW: &str = r#"(() => {
  const visit = (root) => {
    root.querySelectorAll('*').forEach((el) => {
      if (el.shadowRoot) {
        const wrap = document.createElement('div');
        wrap.setAttribute('data-crawl4rs-shadow', el.tagName.toLowerCase());
        wrap.innerHTML = el.shadowRoot.innerHTML;
        el.appendChild(wrap);
        visit(el.shadowRoot);
      }
    });
  };
  visit(document);
})()"#;

const INLINE_IFRAMES: &str = r#"(() => {
  document.querySelectorAll('iframe').forEach((frame) => {
    try {
      const body = frame.contentDocument && frame.contentDocument.body;
      if (!body) return;
      const wrap = document.createElement('div');
      wrap.setAttribute('data-crawl4rs-iframe', frame.src || '');
      wrap.innerHTML = body.innerHTML;
      frame.replaceWith(wrap);
    } catch (err) {}
  });
})()"#;

const REMOVE_OVERLAYS: &str = r#"(() => {
  const selectors = [
    '#onetrust-consent-sdk', '.ot-sdk-container', '#CybotCookiebotDialog',
    '#truste-consent-track', '.qc-cmp2-container', '#didomi-host',
    '.sp_choice_type_11', '.fc-consent-root', '[class*="cookie"]', '[id*="consent"]'
  ];
  selectors.forEach((sel) => document.querySelectorAll(sel).forEach((el) => el.remove()));
})()"#;

impl Drop for CdpSession {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[async_trait]
impl BrowserSession for CdpSession {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        self.socket.policy = Some(
            req.network_policy
                .clone()
                .ok_or_else(|| CrawlError::Other("browser requires network policy".into()))?,
        );
        self.socket.identity = req.user_agent.clone();
        self.socket.fatal = None;
        self.socket.denied.clear();
        self.socket.frame_denials.clear();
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
        self.call("Page.addScriptToEvaluateOnNewDocument",json!({"source":"for (const key of ['WebSocket','WebTransport','RTCPeerConnection','EventSource']) { Object.defineProperty(globalThis,key,{value:class { constructor() { throw new Error('Streaming transports are disabled by crawler policy'); } },writable:false,configurable:false}); }"})).await?;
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
                    json!({"urls": ["*.png", "*.jpg", "*.jpeg", "*.gif", "*.webp", "*.svg", "*.avif", "*.mp4", "*.webm"]}),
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
        self.call("Page.navigate", json!({"url": req.url})).await?;
        self.wait_until(req).await?;
        self.run_hook(req, "after").await?;
        self.run_js(&req.js_code_before_wait).await?;
        if let Some(selector) = &req.wait_for {
            self.wait_for_condition(selector, req.timeout).await?;
        }
        if !req.delay_before_return_html.is_zero() {
            self.wait_delay(req.delay_before_return_html).await?;
        }
        if req.scan_full_page {
            self.scroll_document(req.scroll_delay).await;
        } else if req.recovery_scroll {
            self.scroll_limited().await;
        }
        if let Some(scroll) = &req.virtual_scroll {
            self.virtual_scroll(scroll).await;
        }
        if req.flatten_shadow_dom {
            let _ = self.eval(FLATTEN_SHADOW, false).await;
        }
        if req.process_iframes {
            let _ = self.eval(INLINE_IFRAMES, false).await;
        }
        if req.remove_overlay_elements {
            let _ = self.eval(REMOVE_OVERLAYS, false).await;
        }
        self.run_js(&req.js_code).await?;
        if let Err(err) = self.run_actions(req).await {
            return Err(err);
        }
        let mut js_result = self.last_js.clone();
        self.run_hook(req, "retrieve").await?;
        let eval = self
            .call(
                "Runtime.evaluate",
                json!({"expression": "document.documentElement ? document.documentElement.outerHTML : ''", "returnByValue": true}),
            )
            .await?;
        let mut html = eval["result"]["result"]["value"]
            .as_str()
            .unwrap_or("")
            .to_string();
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
        self.drain_notes();
        Ok(value)
    }

    fn drain_notes(&mut self) {
        let pending: Vec<Value> = self.events.iter().cloned().collect();
        for value in pending {
            self.note(&value);
        }
    }

    fn note(&mut self, value: &Value) {
        let method = value.get("method").and_then(|m| m.as_str()).unwrap_or("");
        if value.get("sessionId").and_then(Value::as_str) == Some(self.session_id.as_str()) {
            self.readiness.note(method);
        }
        if method == "Network.requestWillBeSent"
            || method == "Network.responseReceived"
            || method == "Network.loadingFailed"
        {
            if self.network.len() < 2048 {
                self.network.push(value.clone());
            }
        }
        if method == "Runtime.consoleAPICalled" {
            if self.console.len() < 2048 {
                self.console.push(value.clone());
            }
        }
        if method == "Network.responseReceived" {
            let params = &value["params"];
            let kind = params["type"].as_str().unwrap_or("");
            if kind == "Document" {
                if let Some(status) = params["response"]["status"].as_u64() {
                    self.status = status as u16;
                }
                if let Some(url) = params["response"]["url"].as_str() {
                    if !url.is_empty() && url != "about:blank" {
                        self.final_url = url.to_string();
                    }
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
                if let Some(value) = self.events.pop_front() {
                    self.note(&value);
                    if self.readiness.ready(until) {
                        return Ok(());
                    }
                    continue;
                }
                let value = read_cdp(&mut self.socket).await?;
                if value.get("id").is_some() {
                    continue;
                }
                if let Some(sid) = value.get("sessionId").and_then(|v| v.as_str()) {
                    if sid != session {
                        continue;
                    }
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

    async fn wait_until(&mut self, req: &FetchRequest) -> Result<(), CrawlError> {
        self.wait_load(req.timeout, req.wait_until).await?;
        if matches!(req.wait_until, crawl4rs_core::WaitUntil::NetworkIdle) {
            self.wait_delay(Duration::from_millis(500)).await?;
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
                    if let Ok(shot) = self.call("Page.captureScreenshot", json!({"format": "png"})).await {
                        if let Some(bytes) = decode_data(&shot) {
                            self.action_returns.push(json!({"type": "screenshot", "bytes": bytes.len()}));
                            self.action_shot = Some(bytes);
                        }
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
                    {
                        if let Some(bytes) = decode_data(&doc) {
                            self.action_returns.push(json!({"type": "pdf", "bytes": bytes.len()}));
                            self.action_pdf = Some(bytes);
                        }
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
            js.to_string()
        } else {
            let selector = spec.strip_prefix("css:").unwrap_or(spec);
            format!(
                "document.querySelector({}) !== null",
                serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".into())
            )
        };
        let start = std::time::Instant::now();
        while start.elapsed() < budget {
            let value = self.eval(&expr, true).await?;
            if value["result"]["result"]["value"].as_bool() == Some(true) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(CrawlError::fetch(format!("wait_for timed out: {spec}")))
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
    let deadline = Duration::from_secs(20);
    timeout(deadline, async {
        let mut held = VecDeque::new();
        while let Some(value) = events.pop_front() {
            if value.get("id").and_then(|v| v.as_i64()) == Some(id) {
                while let Some(item) = held.pop_back() {
                    events.push_front(item);
                }
                if let Some(error) = value.get("error") {
                    return Err(CrawlError::fetch(error.to_string()));
                }
                return Ok(value);
            }
            held.push_back(value);
        }
        while let Some(item) = held.pop_back() {
            events.push_front(item);
        }
        loop {
            let value = read_cdp(socket).await?;
            if value.get("id").and_then(|v| v.as_i64()) == Some(id) {
                if let Some(error) = value.get("error") {
                    return Err(CrawlError::fetch(error.to_string()));
                }
                return Ok(value);
            }
            if value.get("method").is_some() {
                events.push_back(value);
            }
        }
    })
    .await
    .map_err(|_| CrawlError::fetch("cdp timeout"))?
}

struct AuthorizedRequest {
    session: String,
    request: String,
    network: String,
    url: String,
    subresource: bool,
    document_frame: Option<String>,
    result: Result<NetworkLease, CrawlError>,
}
struct PausedDocument {
    session: String,
    request: String,
    url: String,
    status: u16,
    headers: Vec<(String, String)>,
}
struct PolicySocket {
    signals: crawl4rs_core::ContentSignals,
    bodies: HashMap<i64, PausedDocument>,
    wire: WebSocketStream<MaybeTlsStream<TcpStream>>,
    policy: Option<SharedNetworkPolicy>,
    identity: String,
    tx: mpsc::Sender<AuthorizedRequest>,
    rx: mpsc::Receiver<AuthorizedRequest>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    leases: HashMap<String, NetworkLease>,
    next_policy_id: i64,
    fatal: Option<CrawlError>,
    denied: Vec<Value>,
    frame_denials: HashMap<i64, (String, String, CrawlError)>,
    guard_installs: HashMap<i64, String>,
}
impl PolicySocket {
    fn new(wire: WebSocketStream<MaybeTlsStream<TcpStream>>) -> Self {
        let (tx, rx) = mpsc::channel(128);
        Self {
            signals: Default::default(),
            bodies: HashMap::new(),
            wire,
            policy: None,
            identity: String::new(),
            tx,
            rx,
            tasks: Vec::new(),
            leases: HashMap::new(),
            next_policy_id: -1,
            fatal: None,
            denied: Vec::new(),
            frame_denials: HashMap::new(),
            guard_installs: HashMap::new(),
        }
    }
    async fn command(
        &mut self,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<(), CrawlError> {
        self.command_id(session, method, params).await.map(|_| ())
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
                    Ok(lease)=> {
                        socket.signals.merge(&lease.signals);
                        socket.leases.insert(format!("{}:{}",authorized.session,authorized.network),lease);
                        socket.command(&authorized.session,"Fetch.continueRequest",json!({"requestId":authorized.request})).await?;
                    }
                    Err(e)=> {
                        socket.command(&authorized.session,"Fetch.failRequest",json!({"requestId":authorized.request,"errorReason":"BlockedByClient"})).await?;
                        // A disallowed optional API/image must remain blocked,
                        // but does not invalidate an allowed parent document.
                        // Main/unknown document denials still fail closed.
                        let robots_error = matches!(e, CrawlError::RobotsDenied(_) | CrawlError::RobotsUnavailable(_));
                        if authorized.subresource && robots_error {
                            if socket.denied.len() < 128 {
                                socket.denied.push(json!({"type":"policy_denied_subresource","url":authorized.url,"reason":e.to_string()}));
                            }
                        } else if robots_error && authorized.document_frame.is_some() {
                            // Fetch/frame lifecycle events can race. The request is
                            // already blocked; confirm its role from CDP's frame
                            // tree before deciding whether to discard the parent.
                            if socket.frame_denials.len() >= 128 {
                                return Err(CrawlError::fetch("browser frame verification capacity exhausted"));
                            }
                            let id = socket.command_id(&authorized.session,"Page.getFrameTree",json!({})).await?;
                            socket.frame_denials.insert(id,(authorized.document_frame.unwrap(),authorized.url,e));
                        } else {
                            let resource = format!("browser resource URL: {}", authorized.url);
                            socket.fatal=Some(match e {
                                CrawlError::RobotsDenied(reason) => CrawlError::RobotsDenied(format!("{reason}; {resource}")),
                                CrawlError::RobotsUnavailable(reason) => CrawlError::RobotsUnavailable(format!("{reason}; {resource}")),
                                CrawlError::PolicyDenied(reason) => CrawlError::PolicyDenied(format!("{reason}; {resource}")),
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
        let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let method = value["method"].as_str().unwrap_or("");
        let session = value["sessionId"].as_str().unwrap_or("").to_string();
        let p = &value["params"];
        if method == "Target.attachedToTarget" {
            // New workers/frames stay paused until the same request guard is installed.
            let child = p["sessionId"].as_str().filter(|id| !id.is_empty())
                .ok_or_else(|| CrawlError::fetch("missing auxiliary target session"))?;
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
            let Some(policy) = socket.policy.clone() else {
                return Err(CrawlError::Other("unguarded browser request".into()));
            };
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
                policy.0.after(&url, status as u16, &headers, &[]);
                if crawl4rs_core::access_restriction_reason(status as u16, &headers, &[]).is_some()
                    || !policy.0.response_allowed(&headers)
                {
                    socket
                        .command(
                            &session,
                            "Fetch.failRequest",
                            json!({"requestId":request,"errorReason":"BlockedByClient"}),
                        )
                        .await?;
                    socket.leases.clear();
                    return Err(CrawlError::Other(
                        "browser access challenge or denial".into(),
                    ));
                }
                if p["resourceType"].as_str() == Some("Document") && (200..300).contains(&status) {
                    let id = socket
                        .command_id(
                            &session,
                            "Fetch.getResponseBody",
                            json!({"requestId":request}),
                        )
                        .await?;
                    if socket.bodies.len() >= 128 {
                        return Err(CrawlError::fetch("browser response capacity exhausted"));
                    }
                    socket.bodies.insert(
                        id,
                        PausedDocument {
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
                    .then(|| p["frameId"].as_str().filter(|f| !f.is_empty()).map(str::to_string)).flatten();
                let subresource = p["resourceType"].as_str().is_some_and(|kind| {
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
                });
                socket.tasks.retain(|task| !task.is_finished());
                if socket.tasks.len() + socket.leases.len() >= 128 {
                    return Err(CrawlError::fetch(
                        "browser authorization capacity exhausted",
                    ));
                }
                let tx = socket.tx.clone();
                socket.tasks.push(tokio::spawn(async move {
                    let result = policy.0.before(&url).await;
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
            socket.leases.remove(&format!("{session}:{id}"));
        }
        if let Some(child) = value["id"].as_i64().and_then(|id| socket.guard_installs.remove(&id)) {
            if value.get("error").is_some() {
                return Err(CrawlError::fetch("cannot install auxiliary target request guard"));
            }
            socket.command(&child, "Runtime.runIfWaitingForDebugger", json!({})).await?;
            continue;
        }
        if let Some((frame,url,error)) = value["id"].as_i64().and_then(|id|socket.frame_denials.remove(&id)) {
            if value.get("error").is_none() && frame_tree_has_child(&value["result"]["frameTree"],&frame) {
                if socket.denied.len() < 128 {
                    socket.denied.push(json!({"type":"policy_denied_subresource","url":url,"reason":error.to_string()}));
                }
            } else {
                socket.leases.clear();
                return Err(match error {
                    CrawlError::RobotsDenied(reason) => CrawlError::RobotsDenied(format!("{reason}; browser resource URL: {url}")),
                    CrawlError::RobotsUnavailable(reason) => CrawlError::RobotsUnavailable(format!("{reason}; browser resource URL: {url}")),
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
            let body = value["result"]["body"].as_str().unwrap_or("");
            let bytes = if value["result"]["base64Encoded"].as_bool() == Some(true) {
                base64::engine::general_purpose::STANDARD
                    .decode(body)
                    .map_err(|_| CrawlError::Other("invalid browser document encoding".into()))?
            } else {
                body.as_bytes().to_vec()
            };
            if let Some(policy) = &socket.policy {
                policy
                    .0
                    .after(&document.url, document.status, &document.headers, &bytes);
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
            socket
                .command(
                    &document.session,
                    "Fetch.continueResponse",
                    json!({"requestId":document.request}),
                )
                .await?;
            continue;
        }
        if value["id"].as_i64().is_some_and(|id| id < 0) {
            if value.get("error").is_some() {
                return Err(CrawlError::Other("browser policy command rejected".into()));
            }
            continue;
        }
        return Ok(value);
    }
}

fn frame_tree_has_child(tree: &Value, frame: &str) -> bool {
    let mut pending = Vec::new();
    if let Some(children) = tree["childFrames"].as_array() {
        if children.len() > 128 { return false; }
        pending.extend(children);
    }
    let mut visited = 0;
    while let Some(child) = pending.pop() {
        visited += 1;
        if visited > 128 { return false; }
        if child["frame"]["id"].as_str() == Some(frame) { return true; }
        if let Some(children) = child["childFrames"].as_array() {
            if visited + pending.len() + children.len() > 128 { return false; }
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

async fn free_port() -> Result<u16, CrawlError> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|err| CrawlError::Io(err))?;
    let port = listener
        .local_addr()
        .map_err(|err| CrawlError::Io(err))?
        .port();
    drop(listener);
    Ok(port)
}

async fn wait_devtools(
    stderr: Option<tokio::process::ChildStderr>,
    port: u16,
) -> Result<(), CrawlError> {
    let Some(stderr) = stderr else {
        tokio::time::sleep(Duration::from_millis(200)).await;
        return Ok(());
    };
    let mut lines = BufReader::new(stderr).lines();
    let result = timeout(Duration::from_secs(8), async {
        while let Ok(Some(line)) = lines.next_line().await {
            if line.contains("DevTools listening") {
                return Ok(());
            }
        }
        Err(CrawlError::fetch("chromium exited before DevTools"))
    })
    .await;
    match result {
        Ok(inner) => inner,
        Err(_) => {
            let _ = port;
            Ok(())
        }
    }
}

async fn browser_websocket(port: u16) -> Result<String, CrawlError> {
    let text = devtools_get(port, "/json/version").await?;
    let json_start = text
        .find('{')
        .ok_or_else(|| CrawlError::fetch(format!("devtools version: {text}")))?;
    let value: Value = serde_json::from_str(&text[json_start..])
        .map_err(|err| CrawlError::fetch(format!("devtools json: {err}")))?;
    value["webSocketDebuggerUrl"]
        .as_str()
        .map(|s| s.to_string())
        .ok_or_else(|| CrawlError::fetch("missing browser webSocketDebuggerUrl"))
}

async fn devtools_get(port: u16, path: &str) -> Result<String, CrawlError> {
    let mut last = CrawlError::fetch("devtools http closed");
    for _ in 0..25 {
        match read_devtools(port, path).await {
            Ok(body) => return Ok(body),
            Err(err) => {
                last = err;
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
    }
    Err(last)
}

/// Chrome answers `/json/version` with `Content-Length` and then leaves the
/// socket open. Reading until EOF never returns.
async fn read_devtools(port: u16, path: &str) -> Result<String, CrawlError> {
    let mut stream = timeout(
        Duration::from_secs(2),
        TcpStream::connect(format!("127.0.0.1:{port}")),
    )
    .await
    .map_err(|_| CrawlError::fetch("devtools http timeout"))?
    .map_err(|err| CrawlError::fetch(format!("devtools http: {err}")))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|err| CrawlError::Io(err))?;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let split = loop {
        let n = timeout(Duration::from_secs(2), stream.read(&mut tmp))
            .await
            .map_err(|_| CrawlError::fetch("devtools http timeout"))?
            .map_err(|err| CrawlError::Io(err))?;
        if n == 0 {
            return Err(CrawlError::fetch("devtools http closed"));
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > 64 * 1024 {
            return Err(CrawlError::fetch("devtools http header too large"));
        }
    };
    let head = String::from_utf8_lossy(&buf[..split]);
    let status_ok = head
        .lines()
        .next()
        .is_some_and(|line| line.contains(" 200 "));
    if !status_ok {
        return Err(CrawlError::fetch(format!("devtools http: {head}")));
    }
    let length = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if name.eq_ignore_ascii_case("content-length") {
            value.trim().parse::<usize>().ok()
        } else {
            None
        }
    });
    let mut body = buf[split + 4..].to_vec();
    if let Some(length) = length {
        while body.len() < length {
            let n = timeout(Duration::from_secs(2), stream.read(&mut tmp))
                .await
                .map_err(|_| CrawlError::fetch("devtools http timeout"))?
                .map_err(|err| CrawlError::Io(err))?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(length);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pool::BrowserPool;
    use std::sync::Arc;

    #[test]
    fn document_readiness_distinguishes_dom_load_and_frame_events() {
        use crawl4rs_core::WaitUntil;
        let mut state = NavigationReadiness::default();
        state.note("Page.frameStoppedLoading");
        assert!(!state.ready(WaitUntil::DomContentLoaded));
        state.note("Page.domContentEventFired");
        assert!(state.ready(WaitUntil::DomContentLoaded));
        assert!(!state.ready(WaitUntil::Load));
        assert!(!state.ready(WaitUntil::NetworkIdle));
        state.note("Page.loadEventFired");
        assert!(state.ready(WaitUntil::Load));
        assert!(state.ready(WaitUntil::NetworkIdle));
    }

    struct ExamplePolicy(Arc<tokio::sync::Mutex<std::time::Instant>>);
    #[async_trait]
    impl crawl4rs_core::NetworkPolicy for ExamplePolicy {
        async fn before(&self, url: &str) -> Result<NetworkLease, CrawlError> {
            if !url.starts_with("https://example.com/") {
                return Err(CrawlError::RobotsDenied(url.into()));
            }
            Ok(NetworkLease::new(self.0.clone().lock_owned().await))
        }
        fn after(&self, _: &str, _: u16, _: &[(String, String)], _: &[u8]) {}
    }

    fn request(url: &str) -> FetchRequest {
        FetchRequest {
            url: url.to_string(),
            timeout: Duration::from_secs(25),
            user_agent: crawl4rs_core::default_user_agent(),
            network_policy: Some(SharedNetworkPolicy(Arc::new(ExamplePolicy(Arc::new(
                tokio::sync::Mutex::new(std::time::Instant::now()),
            ))))),
            ..FetchRequest::default()
        }
    }

    #[tokio::test]
    #[ignore]
    async fn guarded_navigation_leaves_about_blank_and_disposes_sessions() {
        if find_browser().is_none() {
            return;
        }
        let pool = BrowserPool::new(Arc::new(CdpFactory));
        let first = pool
            .run(&request("https://example.com/"))
            .await
            .expect("first navigation");
        let html = String::from_utf8_lossy(&first.body);
        assert!(html.contains("Example Domain"), "{html}");
        assert!(
            !first.final_url.starts_with("about:"),
            "{}",
            first.final_url
        );
        assert_eq!(first.status, 200);
        let second = pool
            .run(&request("https://example.com/"))
            .await
            .expect("second navigation");
        assert!(String::from_utf8_lossy(&second.body).contains("Example Domain"));
        assert_eq!(pool.len().await, 0, "guarded sessions are disposable");
    }
}

#[cfg(test)]
mod policy_tests {
    use super::*;
    use crawl4rs_core::NetworkPolicy;
    use std::sync::Arc;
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
        socket.policy = Some(SharedNetworkPolicy(Arc::new(Policy {
            denied,
            unavailable: false,
            gate: Arc::new(tokio::sync::Mutex::new(std::time::Instant::now())),
        })));
        (socket, server)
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
                    if value["method"] == "done" { return Ok::<_, CrawlError>(()); }
                }
            });
            server.send(Message::Text(json!({"method":"Target.attachedToTarget","params":{"sessionId":"child","waitingForDebugger":true}}).to_string().into())).await.unwrap();
            for expected in ["Network.enable", "Network.setCacheDisabled", "Network.setBypassServiceWorker", "Network.setUserAgentOverride"] {
                assert_eq!(command(&mut server).await["method"], expected);
            }
            let guard = command(&mut server).await;
            assert_eq!(guard["method"], "Fetch.enable");
            assert!(timeout(Duration::from_millis(30), server.next()).await.is_err());
            let reply = if denied {
                json!({"id":guard["id"],"error":{"message":"guard failed"}})
            } else {
                json!({"id":guard["id"],"result":{}})
            };
            server.send(Message::Text(reply.to_string().into())).await.unwrap();
            if denied {
                assert!(read.await.unwrap().is_err());
            } else {
                let resume = command(&mut server).await;
                assert_eq!(resume["method"], "Runtime.runIfWaitingForDebugger");
                assert_eq!(resume["sessionId"], "child");
                server.send(Message::Text(json!({"method":"done"}).to_string().into())).await.unwrap();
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
                if event["method"] == "done" { return Ok::<_,CrawlError>(socket.denied.len()); }
            }
        });
        let mut event = paused("child-document");
        event["params"]["resourceType"] = json!("Document");
        event["params"]["frameId"] = json!("late-child");
        server.send(Message::Text(event.to_string().into())).await.unwrap();
        assert_eq!(command(&mut server).await["method"], "Fetch.failRequest");
        let query = command(&mut server).await;
        assert_eq!(query["method"], "Page.getFrameTree");
        server.send(Message::Text(json!({"id":query["id"],"result":{"frameTree":{"frame":{"id":"root"},"childFrames":[{"frame":{"id":"late-child","parentId":"root"}}]}}}).to_string().into())).await.unwrap();
        server.send(Message::Text(json!({"method":"done"}).to_string().into())).await.unwrap();
        assert_eq!(read.await.unwrap().unwrap(),1);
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
}
