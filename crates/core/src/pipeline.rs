use crate::config::{CacheMode, CrawlerRunConfig, FetchMode, FetchRequest};
use crate::error::CrawlError;
use crate::model::{
    CacheStatus, CrawlResult, FetchedPage, block_reason, header_value, html_redirect_location,
    looks_like_shell, meta_charset, response_set_cookies,
};
use crate::traits::Pipeline;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::debug;
use url::Url;

const RETRY_BACKOFF: Duration = Duration::from_millis(200);

impl Pipeline {
    /// Single page. Deep crawl and adaptive crawl sit above this.
    pub async fn arun(&self, url: &str, cfg: &CrawlerRunConfig) -> CrawlResult {
        let started = Instant::now();
        if cfg.public_only {
            if let Err(reason) = crate::public::screen_public_url(url).await {
                return CrawlResult::failure(url, reason);
            }
        }
        if cfg.c4a_script.is_some() {
            return CrawlResult::failure(url, "c4a_script is not supported; pass js_code");
        }
        if let Some(rest) = url.strip_prefix("file://") {
            let path = file_path(rest);
            let body = tokio::task::spawn_blocking(move || std::fs::read(path))
                .await
                .ok()
                .and_then(|read| read.ok());
            let Some(body) = body else {
                return CrawlResult::failure(url, "file read failed");
            };
            let page = FetchedPage {
                url: url.to_string(),
                final_url: url.to_string(),
                status: 200,
                headers: vec![("content-type".into(), "text/html; charset=utf-8".into())],
                body,
                ..FetchedPage::default()
            };
            return self
                .finish(url, cfg, page, started, CacheStatus::Bypassed)
                .await;
        }
        if let Some(page) = inline_page(url) {
            return self
                .finish(url, cfg, page, started, CacheStatus::Bypassed)
                .await;
        }
        let parsed = match Url::parse(url) {
            Ok(u) => u,
            Err(err) => return CrawlResult::failure(url, format!("invalid url: {err}")),
        };
        let ua = cfg.user_agent_or(&self.default_user_agent);

        let cache_key = crate::public::cache_key(&cfg.cache_scope, url);
        if cfg.cache_mode.reads() {
            if let Some(mut hit) = self.cache.lookup(&cache_key).await {
                if !cfg.cache_scope.is_empty() {
                    hit.result.url = url.to_string();
                }
                if cfg.screenshot && hit.result.screenshot.is_none() {
                    debug!(url, "cache miss because screenshot was requested");
                } else if cfg.pdf && hit.result.pdf.is_none() {
                    debug!(url, "cache miss because pdf was requested");
                } else if cfg.check_cache_freshness {
                    match self.revalidate(url, cfg, &hit).await {
                        Revalidate::Fresh(mut result) => {
                            result.cache_status = CacheStatus::HitValidated;
                            result.fetch_us = started.elapsed().as_micros();
                            return result;
                        }
                        Revalidate::Stale(page) => {
                            return self
                                .finish(url, cfg, page, started, CacheStatus::Miss)
                                .await;
                        }
                    }
                } else {
                    let mut result = hit.result;
                    result.cache_status = CacheStatus::Hit;
                    result.fetch_us = started.elapsed().as_micros();
                    return result;
                }
            }
        } else if matches!(cfg.cache_mode, CacheMode::Bypass | CacheMode::Disabled) {
            // Fresh network read. Nothing is written unless the mode says so.
        }

        if cfg.check_robots_txt && parsed.scheme().starts_with("http") {
            let delay = self.robots.pace(url, ua).await;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            match self.robots.allowed(url, ua).await {
                Ok(false) => {
                    let mut result = CrawlResult::failure(url, "Access denied by robots.txt");
                    result.status_code = Some(403);
                    result.cache_status = CacheStatus::Bypassed;
                    return result;
                }
                Err(err) => debug!(%err, "robots check failed open"),
                Ok(true) => {}
            }
        }

        let host = parsed.host_str().unwrap_or("").to_string();
        // Politeness waits on the host queue. It must not hold a global
        // in-flight permit, or a slow host stalls every other origin.
        self.limiter.acquire(&host).await;
        self.memory.enter().await;
        let permit = MemoryPermit(Arc::clone(&self.memory));
        let fetched = self.fetch_with_retries(url, cfg).await;
        let fetched = match fetched {
            Ok(page) if self.local_browser => self.recover_unusable(url, cfg, page).await,
            Ok(page) if escalate_without_local_browser(cfg, &page) => {
                drop(permit);
                return browser_handoff(url, page, started);
            }
            other => other,
        };
        drop(permit);

        match fetched {
            Ok(page) => {
                self.finish(url, cfg, page, started, CacheStatus::Miss)
                    .await
            }
            Err(err) => {
                let mut result = CrawlResult::failure(url, err.to_string());
                result.fetch_us = started.elapsed().as_micros();
                result
            }
        }
    }

    pub async fn arun_many(&self, urls: &[String], cfg: &CrawlerRunConfig) -> Vec<CrawlResult> {
        let configs = if cfg.configs.is_empty() {
            vec![cfg.clone()]
        } else {
            cfg.configs.clone()
        };
        self.arun_matched(urls, &configs).await
    }

    pub async fn arun_matched(
        &self,
        urls: &[String],
        configs: &[CrawlerRunConfig],
    ) -> Vec<CrawlResult> {
        let mut rx = self.spawn_matched(urls, configs);
        let mut slotted = vec![None; urls.len()];
        while let Some((idx, result)) = rx.recv().await {
            if idx < slotted.len() {
                slotted[idx] = Some(result);
            }
        }
        let mut out = Vec::with_capacity(urls.len());
        for (idx, item) in slotted.into_iter().enumerate() {
            if let Some(result) = item {
                out.push(result);
            } else {
                let url = urls.get(idx).map(String::as_str).unwrap_or("");
                out.push(CrawlResult::failure(url, "crawl task panicked"));
            }
        }
        out
    }

    /// Fixed worker count. The receiver is bounded, so a slow consumer stalls
    /// fetch instead of storing every result.
    pub fn spawn_matched(
        &self,
        urls: &[String],
        configs: &[CrawlerRunConfig],
    ) -> mpsc::Receiver<(usize, CrawlResult)> {
        let requested = configs
            .first()
            .map(|cfg| cfg.semaphore_count.max(1))
            .unwrap_or(1);
        let slots = requested.min(self.memory.limit().max(1)).max(1);
        // Parsing runs after the memory permit is dropped. Extra workers sit
        // on that gate so the next dial starts while the previous page is
        // still being turned into markdown.
        let workers = if urls.is_empty() {
            0
        } else {
            slots.saturating_mul(2).min(urls.len())
        };
        let (out_tx, out_rx) = mpsc::channel(workers.saturating_mul(2).max(1));
        let jobs: Vec<(usize, String)> = urls.iter().cloned().enumerate().collect();
        let configs = configs.to_vec();
        let pipeline = self.clone();
        tokio::spawn(async move {
            if workers == 0 {
                return;
            }
            let queue = Arc::new(tokio::sync::Mutex::new(jobs.into_iter()));
            let mut set = tokio::task::JoinSet::new();
            for _ in 0..workers {
                let queue = Arc::clone(&queue);
                let pipeline = pipeline.clone();
                let configs = configs.clone();
                let out_tx = out_tx.clone();
                set.spawn(async move {
                    loop {
                        let next = queue.lock().await.next();
                        let Some((idx, url)) = next else {
                            break;
                        };
                        let cfg = crate::config::match_config(&url, &configs).clone();
                        if cfg.mean_delay_ms > 0 {
                            let jitter = if cfg.max_range_ms == 0 {
                                0
                            } else {
                                (idx as u64).wrapping_mul(17) % cfg.max_range_ms
                            };
                            tokio::time::sleep(std::time::Duration::from_millis(
                                cfg.mean_delay_ms + jitter,
                            ))
                            .await;
                        }
                        let result = pipeline.arun(&url, &cfg).await;
                        if out_tx.send((idx, result)).await.is_err() {
                            break;
                        }
                    }
                });
            }
            drop(out_tx);
            while set.join_next().await.is_some() {}
        });
        out_rx
    }

    async fn revalidate(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        hit: &crate::model::CachedPage,
    ) -> Revalidate {
        let mut cfg = cfg.clone();
        cfg.check_cache_freshness = false;
        cfg.cache_mode = CacheMode::Bypass;
        if let Some(etag) = &hit.etag {
            cfg.headers.push(("If-None-Match".into(), etag.clone()));
        }
        if let Some(lm) = &hit.last_modified {
            cfg.headers.push(("If-Modified-Since".into(), lm.clone()));
        }
        match self.fetch_with_retries(url, &cfg).await {
            Ok(page) if page.status == 304 => {
                self.cache
                    .touch(
                        url,
                        hit.etag.clone(),
                        hit.last_modified.clone(),
                        hit.head_fingerprint,
                    )
                    .await;
                Revalidate::Fresh(hit.result.clone())
            }
            Ok(page) => Revalidate::Stale(page),
            Err(_) => Revalidate::Fresh(hit.result.clone()),
        }
    }

    async fn fetch_with_retries(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
    ) -> Result<FetchedPage, CrawlError> {
        let mut proxies = cfg.proxies.clone();
        if proxies.is_empty() {
            if let Some(proxy) = &self.browser_config.proxy {
                proxies.push(proxy.clone());
            }
        }
        let attempts =
            usize::try_from(cfg.max_retries.saturating_add(1).max(1)).unwrap_or(usize::MAX);
        let cap = attempts.saturating_add(1);
        let mut last_err = CrawlError::fetch("no attempt");
        let mut bonus_transport = true;
        let mut bonus_status = true;
        let start = if proxies.is_empty() {
            0
        } else {
            self.proxy_cursor.fetch_add(1, Ordering::Relaxed)
        };
        let mut attempt = 0usize;
        loop {
            if attempt >= cap {
                break;
            }
            let proxy = if proxies.is_empty() {
                None
            } else {
                proxies.get((start + attempt) % proxies.len()).cloned()
            };
            match self.fetch_once(url, cfg, proxy).await {
                Ok(page) => {
                    let blocked = block_reason(page.status, &page.body);
                    let configured = attempt + 1 < attempts
                        && blocked.is_some_and(|reason| reason != "Near-empty content");
                    let status_retry = bonus_status && matches!(page.status, 429 | 503);
                    if (configured || status_retry) && attempt + 1 < cap {
                        if status_retry {
                            bonus_status = false;
                        }
                        if matches!(page.status, 429 | 503) {
                            tokio::time::sleep(RETRY_BACKOFF).await;
                        }
                        last_err = CrawlError::fetch(format!("blocked status {}", page.status));
                        attempt += 1;
                        continue;
                    }
                    return Ok(page);
                }
                Err(err) => {
                    last_err = err;
                    let configured = attempt + 1 < attempts;
                    if (configured || bonus_transport) && attempt + 1 < cap {
                        if !configured {
                            bonus_transport = false;
                        }
                        tokio::time::sleep(RETRY_BACKOFF).await;
                        attempt += 1;
                        continue;
                    }
                    break;
                }
            }
        }
        Err(last_err)
    }

    async fn fetch_once(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        proxy: Option<crate::config::ProxyConfig>,
    ) -> Result<FetchedPage, CrawlError> {
        let mut req = FetchRequest::from_run(url, cfg, &self.browser_config);
        req.proxy = proxy.or(req.proxy);
        req.hooks = Some(crate::config::SharedHooks(self.hooks.clone()));
        let mut current = req.url.clone();
        for _hop in 0..5 {
            req.url = current.clone();
            let page = self.dispatch(&req, cfg.fetch_mode).await?;
            let next = crate::model::redirect_location(page.status, &page.headers, &current)
                .or_else(|| html_redirect_location(page.status, &page.body, &current));
            if let Some(next) = next {
                if cfg.public_only {
                    if let Err(reason) = crate::public::screen_public_url(&next).await {
                        return Err(CrawlError::fetch(reason));
                    }
                }
                let cookies = response_set_cookies(&page.headers);
                req.carry_same_host_cookies(&current, &next, &cookies);
                current = next;
                continue;
            }
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects"))
    }

    /// HTTP that only captured a challenge or an empty shell gets one browser try.
    /// Browser mode already rendered, so it is not fetched again.
    async fn recover_unusable(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        page: FetchedPage,
    ) -> Result<FetchedPage, CrawlError> {
        let recover = matches!(cfg.fetch_mode, FetchMode::Auto);
        let shell = looks_like_shell(&page.body);
        let empty_or_challenge =
            page.status != 429 && block_reason(page.status, &page.body).is_some();
        if recover && page.pdf.is_none() && (shell || empty_or_challenge) {
            let mut rendered = FetchRequest::from_run(url, cfg, &self.browser_config);
            rendered.url = page.final_url.clone();
            if let Ok(next) = self.browser.fetch(rendered).await {
                let usable = next.pdf.as_ref().is_some_and(|bytes| !bytes.is_empty())
                    || block_reason(next.status, &next.body).is_none();
                if usable {
                    return Ok(next);
                }
            }
        }
        Ok(page)
    }

    async fn dispatch(
        &self,
        req: &FetchRequest,
        mode: FetchMode,
    ) -> Result<FetchedPage, CrawlError> {
        match mode {
            FetchMode::Http => self.http.fetch(req.clone()).await,
            FetchMode::Browser => self.browser.fetch(req.clone()).await,
            FetchMode::Auto => self.http.fetch(req.clone()).await,
        }
    }

    async fn finish(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        page: FetchedPage,
        started: Instant,
        cache_status: CacheStatus,
    ) -> CrawlResult {
        let fetch_us = started.elapsed().as_micros();
        let process_started = Instant::now();
        let process = Arc::clone(&self.process);
        let cfg_cpu = cfg.clone();
        let (html, processed, page) = crate::run_cpu(move || {
            let html = decode_body(&page);
            let processed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                process.process(&page_with_text(&page, &html), &cfg_cpu)
            }));
            (html, processed, page)
        })
        .await;
        let mut page = page;
        if page.truncated {
            page.headers
                .push(("x-crawl4rs-truncated".into(), "1".into()));
        }
        let processed = match processed {
            Ok(processed) => processed,
            Err(_) => {
                tracing::error!("html processing panicked for {url}");
                let mut result = CrawlResult::failure(url, "html processing panicked");
                result.fetch_us = fetch_us;
                result.status_code = Some(page.status);
                result.final_url = page.final_url.clone();
                result.html = html;
                result.response_headers = page.headers.clone();
                return result;
            }
        };
        let extracted = match self.extract.extract(&processed, &html, cfg).await {
            Ok(value) => value,
            Err(err) => Some(serde_json::json!({"error": err.to_string()})),
        };
        let process_us = process_started.elapsed().as_micros();
        let etag = page.header("etag").map(|s| s.to_string());
        let last_modified = page.header("last-modified").map(|s| s.to_string());
        let fingerprint = header_fingerprint(html.as_bytes());
        let has_pdf = page.pdf.as_ref().is_some_and(|bytes| !bytes.is_empty());
        let blocked = if has_pdf {
            None
        } else {
            block_reason(page.status, html.as_bytes())
        };
        let mut result = CrawlResult {
            url: url.to_string(),
            final_url: page.final_url,
            html,
            cleaned_html: processed.cleaned_html,
            fit_html: processed.fit_html,
            markdown: processed.markdown,
            links: processed.links,
            media: processed.media,
            metadata: processed.metadata,
            tables: processed.tables,
            extracted,
            success: has_pdf || blocked.is_none(),
            status_code: Some(page.status),
            error_message: blocked
                .map(|r| format!("Blocked by anti-bot protection: {r}"))
                .unwrap_or_default(),
            response_headers: page.headers,
            cache_status,
            screenshot: page.screenshot,
            pdf: page.pdf,
            head_fingerprint: fingerprint,
            etag,
            last_modified,
            depth: 0,
            score: 0.0,
            early_links: page.early_links,
            js_result: page.js_result,
            fetch_us,
            process_us,
            mhtml: page.mhtml,
            network_requests: page.network_requests,
            console_messages: page.console_messages,
            session_id: cfg.session_id.clone(),
            set_cookies: page.set_cookies,
            needs_browser: false,
        };
        if !result.success && result.error_message.is_empty() && page.status >= 400 {
            result.error_message = format!("http status {}", page.status);
        }
        let _ = header_value(&result.response_headers, "content-type");
        if cfg.cache_mode.writes() && result.success {
            if cfg.cache_scope.is_empty() {
                self.cache.store(&result).await;
            } else {
                let mut keyed = result.clone();
                keyed.url = crate::public::cache_key(&cfg.cache_scope, &result.url);
                self.cache.store(&keyed).await;
            }
        }
        result
    }
}

enum Revalidate {
    Fresh(CrawlResult),
    Stale(FetchedPage),
}

/// HTTP workers have no Chromium. A challenge or script shell is queued for the
/// browser deployment instead of rendered here. Rate limits stay on HTTP.
fn escalate_without_local_browser(cfg: &CrawlerRunConfig, page: &FetchedPage) -> bool {
    if !matches!(cfg.fetch_mode, FetchMode::Auto) || page.status == 429 {
        return false;
    }
    if page.pdf.as_ref().is_some_and(|bytes| !bytes.is_empty()) {
        return false;
    }
    looks_like_shell(&page.body) || block_reason(page.status, &page.body).is_some()
}

fn browser_handoff(url: &str, page: FetchedPage, started: Instant) -> CrawlResult {
    let reason = block_reason(page.status, &page.body).unwrap_or("JavaScript shell");
    let mut result = CrawlResult::failure(url, format!("Blocked by anti-bot protection: {reason}"));
    result.needs_browser = true;
    result.status_code = Some(page.status);
    result.final_url = page.final_url;
    result.html = String::from_utf8_lossy(&page.body).into_owned();
    result.response_headers = page.headers;
    result.fetch_us = started.elapsed().as_micros();
    result
}

fn inline_page(url: &str) -> Option<FetchedPage> {
    if let Some(rest) = url.strip_prefix("raw://") {
        let html = percent_decode(rest);
        return Some(FetchedPage {
            url: url.to_string(),
            final_url: url.to_string(),
            status: 200,
            headers: vec![("content-type".into(), "text/html; charset=utf-8".into())],
            body: html.into_bytes(),
            ..FetchedPage::default()
        });
    }
    None
}

struct MemoryPermit(Arc<dyn crate::MemoryGate>);

impl Drop for MemoryPermit {
    fn drop(&mut self) {
        self.0.exit();
    }
}

fn file_path(rest: &str) -> String {
    let rest = rest.strip_prefix("localhost").unwrap_or(rest);
    if rest.starts_with('/') {
        rest.to_string()
    } else {
        format!("/{rest}")
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(value) =
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
            {
                out.push(value);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn page_with_text(page: &FetchedPage, html: &str) -> FetchedPage {
    let mut cloned = page.clone();
    cloned.body = html.as_bytes().to_vec();
    cloned
}

fn decode_body(page: &FetchedPage) -> String {
    let charset = page
        .header("content-type")
        .and_then(charset_from_content_type)
        .map(|s| s.to_string())
        .or_else(|| meta_charset(&page.body));
    decode_bytes(&page.body, charset.as_deref())
}

pub fn decode_bytes(body: &[u8], charset: Option<&str>) -> String {
    if let Some(label) = charset {
        if !label.eq_ignore_ascii_case("utf-8") && !label.eq_ignore_ascii_case("utf8") {
            if let Some(enc) = encoding_rs::Encoding::for_label(label.as_bytes()) {
                let (text, _, _) = enc.decode(body);
                return text.into_owned();
            }
        }
    }
    match std::str::from_utf8(body) {
        Ok(text) => text.to_string(),
        Err(_) => String::from_utf8_lossy(body).into_owned(),
    }
}

fn charset_from_content_type(value: &str) -> Option<&str> {
    value.split(';').find_map(|part| {
        let part = part.trim();
        let (k, v) = part.split_once('=')?;
        if k.trim().eq_ignore_ascii_case("charset") {
            Some(v.trim().trim_matches('"'))
        } else {
            None
        }
    })
}

pub fn header_fingerprint(html: &[u8]) -> u64 {
    let lower_end = find_head_end(html);
    let slice = &html[..lower_end];
    xxhash_fallback(slice)
}

fn find_head_end(html: &[u8]) -> usize {
    let mut i = 0;
    while i + 7 <= html.len() {
        if html[i] == b'<' {
            let window = &html[i..html.len().min(i + 16)];
            if window.len() >= 7 && window[..7].eq_ignore_ascii_case(b"</head>") {
                return i + 7;
            }
        }
        i += 1;
    }
    html.len().min(8 * 1024)
}

fn xxhash_fallback(data: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(data)
}
