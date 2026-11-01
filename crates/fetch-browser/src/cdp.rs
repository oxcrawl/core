//! Minimal CDP client: launch Chromium, open a tab, navigate, read HTML.
//! Screenshot and PDF use `Page.captureScreenshot` and `Page.printToPDF`.

use crate::pool::{BrowserFactory, BrowserSession};
use async_trait::async_trait;
use base64::Engine;
use crawl4rs_core::{BrowserConfig, CrawlError, FetchRequest, FetchedPage};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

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
        let binary = find_browser().ok_or_else(|| {
            CrawlError::fetch("chromium not found on PATH; use fetch_mode=http")
        })?;
        let port = free_port().await?;
        let mut cmd = Command::new(binary);
        cmd.arg(format!("--remote-debugging-port={port}"))
            .arg("--headless=new")
            .arg("--disable-gpu")
            .arg("--disable-dev-shm-usage")
            .arg(format!("--window-size={},{}", cfg.viewport_width, cfg.viewport_height))
            .arg(format!("--user-agent={}", cfg.user_agent))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if !cfg.headless {
            cmd.arg("--headless=new");
        }
        let mut child = cmd
            .spawn()
            .map_err(|err| CrawlError::fetch(format!("spawn chromium: {err}")))?;
        let stderr = child.stderr.take();
        wait_devtools(stderr, port).await?;
        let ws = tab_websocket(port).await?;
        let (socket, _) = connect_async(&ws)
            .await
            .map_err(|err| CrawlError::fetch(format!("cdp websocket: {err}")))?;
        Ok(Box::new(CdpSession {
            child,
            socket,
            next_id: 1,
        }))
    }
}

struct CdpSession {
    child: Child,
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    next_id: i64,
}

impl Drop for CdpSession {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[async_trait]
impl BrowserSession for CdpSession {
    async fn go(&mut self, req: &FetchRequest) -> Result<FetchedPage, CrawlError> {
        self.call("Page.enable", json!({})).await?;
        self.call("Runtime.enable", json!({})).await?;
        for (name, value) in &req.cookies {
            let _ = self
                .call(
                    "Network.setCookie",
                    json!({"name": name, "value": value, "url": req.url}),
                )
                .await;
        }
        self.call("Page.navigate", json!({"url": req.url})).await?;
        self.wait_load(req.timeout).await?;
        if let Some(selector) = &req.wait_for {
            self.wait_selector(selector, req.timeout).await?;
        }
        let mut js_result = None;
        if let Some(code) = &req.js_code {
            let value = self
                .call(
                    "Runtime.evaluate",
                    json!({"expression": code, "returnByValue": true}),
                )
                .await?;
            js_result = Some(value.to_string());
        }
        let eval = self
            .call(
                "Runtime.evaluate",
                json!({"expression": "document.documentElement ? document.documentElement.outerHTML : ''", "returnByValue": true}),
            )
            .await?;
        let html = eval["result"]["result"]["value"]
            .as_str()
            .unwrap_or("")
            .to_string();
        let screenshot = if req.screenshot {
            let shot = self
                .call("Page.captureScreenshot", json!({"format": "png"}))
                .await?;
            decode_data(&shot)
        } else {
            None
        };
        let pdf = if req.pdf {
            let doc = self.call("Page.printToPDF", json!({})).await?;
            decode_data(&doc)
        } else {
            None
        };
        Ok(FetchedPage {
            url: req.url.clone(),
            final_url: req.url.clone(),
            status: 200,
            headers: vec![("content-type".into(), "text/html".into())],
            body: html.into_bytes(),
            early_links: Vec::new(),
            screenshot,
            pdf,
            js_result,
        })
    }
}

impl CdpSession {
    async fn call(&mut self, method: &str, params: Value) -> Result<Value, CrawlError> {
        let id = self.next_id;
        self.next_id += 1;
        let payload = json!({"id": id, "method": method, "params": params});
        self.socket
            .send(Message::Text(payload.to_string().into()))
            .await
            .map_err(|err| CrawlError::fetch(err.to_string()))?;
        let deadline = Duration::from_secs(20);
        timeout(deadline, async {
            while let Some(message) = self.socket.next().await {
                let message = message.map_err(|err| CrawlError::fetch(err.to_string()))?;
                let text = match message {
                    Message::Text(text) => text.to_string(),
                    Message::Binary(bin) => String::from_utf8_lossy(&bin).into_owned(),
                    _ => continue,
                };
                let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                if value.get("id").and_then(|v| v.as_i64()) == Some(id) {
                    if let Some(error) = value.get("error") {
                        return Err(CrawlError::fetch(error.to_string()));
                    }
                    return Ok(value);
                }
            }
            Err(CrawlError::fetch("cdp socket closed"))
        })
        .await
        .map_err(|_| CrawlError::fetch("cdp timeout"))?
    }

    async fn wait_load(&mut self, budget: Duration) -> Result<(), CrawlError> {
        timeout(budget, async {
            while let Some(message) = self.socket.next().await {
                let message = message.map_err(|err| CrawlError::fetch(err.to_string()))?;
                let Message::Text(text) = message else { continue };
                if text.contains("Page.loadEventFired") || text.contains("Page.frameStoppedLoading") {
                    return Ok(());
                }
            }
            Err(CrawlError::fetch("cdp closed before load"))
        })
        .await
        .map_err(|_| CrawlError::fetch("load timeout"))?
    }

    async fn wait_selector(&mut self, selector: &str, budget: Duration) -> Result<(), CrawlError> {
        let expr = format!("document.querySelector({}) !== null", serde_json::to_string(selector).unwrap_or_else(|_| "\"\"".into()));
        let start = std::time::Instant::now();
        while start.elapsed() < budget {
            let value = self
                .call("Runtime.evaluate", json!({"expression": expr, "returnByValue": true}))
                .await?;
            if value["result"]["result"]["value"].as_bool() == Some(true) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(CrawlError::fetch(format!("wait_for timed out: {selector}")))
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

async fn wait_devtools(stderr: Option<tokio::process::ChildStderr>, port: u16) -> Result<(), CrawlError> {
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
            // The port may still be open even if the banner was missed.
            let _ = port;
            Ok(())
        }
    }
}

async fn tab_websocket(port: u16) -> Result<String, CrawlError> {
    let url = format!("http://127.0.0.1:{port}/json/new");
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .map_err(|err| CrawlError::fetch(format!("devtools http: {err}")))?;
    let req = format!("PUT /json/new HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|err| CrawlError::Io(err))?;
    let mut buf = Vec::new();
    stream
        .read_to_end(&mut buf)
        .await
        .map_err(|err| CrawlError::Io(err))?;
    let text = String::from_utf8_lossy(&buf);
    let json_start = text.find('{').ok_or_else(|| CrawlError::fetch(format!("devtools list: {text}")))?;
    let value: Value = serde_json::from_str(&text[json_start..])
        .map_err(|err| CrawlError::fetch(format!("devtools json: {err}")))?;
    value["webSocketDebuggerUrl"]
        .as_str()
        .map(|s| s.to_string())
        .ok_or_else(|| CrawlError::fetch("missing webSocketDebuggerUrl"))
        .or_else(|_| {
            let _ = url;
            Err(CrawlError::fetch("missing webSocketDebuggerUrl"))
        })
}
