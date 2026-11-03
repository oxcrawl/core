use crate::config::{CacheMode, CrawlerRunConfig, FetchMode, FetchRequest};
use crate::error::CrawlError;
use crate::model::{
    block_reason, header_value, looks_like_shell, meta_charset, CacheStatus, CrawlResult, FetchedPage,
};
use crate::traits::Pipeline;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tracing::debug;
use url::Url;

impl Pipeline {
    /// Single page. Deep crawl and adaptive crawl sit above this.
    pub async fn arun(&self, url: &str, cfg: &CrawlerRunConfig) -> CrawlResult {
        let started = Instant::now();
        if cfg.c4a_script.is_some() {
            return CrawlResult::failure(url, "c4a_script is not supported; pass js_code");
        }
        if let Some(page) = inline_page(url) {
            return self.finish(url, cfg, page, started, CacheStatus::Bypassed).await;
        }
        let parsed = match Url::parse(url) {
            Ok(u) => u,
            Err(err) => return CrawlResult::failure(url, format!("invalid url: {err}")),
        };
        let ua = cfg.user_agent_or(&self.default_user_agent);

        if cfg.cache_mode.reads() {
            if let Some(hit) = self.cache.lookup(url).await {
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
                        Revalidate::Miss => {}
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
        self.memory.enter().await;
        self.limiter.acquire(&host).await;
        let fetched = self.fetch_with_retries(url, cfg).await;
        self.memory.exit();
        let fetched = match fetched {
            Ok(page) => self.recover_unusable(url, cfg, page).await,
            Err(err) => Err(err),
        };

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

    pub async fn arun_matched(&self, urls: &[String], configs: &[CrawlerRunConfig]) -> Vec<CrawlResult> {
        let mut out = Vec::with_capacity(urls.len());
        let limit = configs.first().map(|cfg| cfg.semaphore_count.max(1)).unwrap_or(1);
        let gate = Arc::new(tokio::sync::Semaphore::new(limit));
        let mut set = tokio::task::JoinSet::new();
        for (idx, url) in urls.iter().cloned().enumerate() {
            let pipeline = self.clone();
            let configs = configs.to_vec();
            let gate = gate.clone();
            set.spawn(async move {
                let _permit = gate.acquire_owned().await.ok();
                let cfg = crate::config::match_config(&url, &configs).clone();
                if cfg.mean_delay_ms > 0 {
                    let jitter = if cfg.max_range_ms == 0 {
                        0
                    } else {
                        (idx as u64).wrapping_mul(17) % cfg.max_range_ms
                    };
                    tokio::time::sleep(std::time::Duration::from_millis(cfg.mean_delay_ms + jitter)).await;
                }
                let result = pipeline.arun(&url, &cfg).await;
                (idx, result)
            });
        }
        let mut slotted = vec![None; urls.len()];
        while let Some(joined) = set.join_next().await {
            if let Ok((idx, result)) = joined {
                slotted[idx] = Some(result);
            }
        }
        for item in slotted {
            if let Some(result) = item {
                out.push(result);
            }
        }
        out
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
            cfg.headers
                .push(("If-None-Match".into(), etag.clone()));
        }
        if let Some(lm) = &hit.last_modified {
            cfg.headers
                .push(("If-Modified-Since".into(), lm.clone()));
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
        let attempts = cfg.max_retries.saturating_add(1).max(1);
        let mut last_err = CrawlError::fetch("no attempt");
        let start = if proxies.is_empty() {
            0
        } else {
            self.proxy_cursor.fetch_add(1, Ordering::Relaxed)
        };
        for attempt in 0..attempts {
            let proxy = if proxies.is_empty() {
                None
            } else {
                proxies.get((start + attempt as usize) % proxies.len()).cloned()
            };
            match self.fetch_once(url, cfg, proxy).await {
                Ok(page) => {
                    let blocked = block_reason(page.status, &page.body);
                    let retry = blocked.is_some_and(|reason| reason != "Near-empty content");
                    if retry && attempt + 1 < attempts {
                        last_err = CrawlError::fetch(format!(
                            "blocked status {}",
                            page.status
                        ));
                        continue;
                    }
                    return Ok(page);
                }
                Err(err) => {
                    last_err = err;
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
            if let Some(next) = crate::model::redirect_location(page.status, &page.headers, &current)
            {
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
        let http_mode = matches!(cfg.fetch_mode, FetchMode::Http | FetchMode::Auto);
        let shell = matches!(cfg.fetch_mode, FetchMode::Auto) && looks_like_shell(&page.body);
        let empty_or_challenge = page.status != 429 && block_reason(page.status, &page.body).is_some();
        if http_mode && page.pdf.is_none() && (shell || empty_or_challenge) {
            let mut rendered = FetchRequest::from_run(url, cfg, &self.browser_config);
            rendered.url = page.final_url.clone();
            if let Ok(next) = self.browser.fetch(rendered).await {
                return Ok(next);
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
        let html = decode_body(&page);
        let processed = self.process.process(&page_with_text(&page, &html), cfg);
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
        };
        if !result.success && result.error_message.is_empty() && page.status >= 400 {
            result.error_message = format!("http status {}", page.status);
        }
        let _ = header_value(&result.response_headers, "content-type");
        if cfg.cache_mode.writes() && result.success {
            self.cache.store(&result).await;
        }
        result
    }
}

enum Revalidate {
    Fresh(CrawlResult),
    Stale(FetchedPage),
    Miss,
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
    if let Some(rest) = url.strip_prefix("file://") {
        let path = file_path(rest);
        let body = std::fs::read(&path).ok()?;
        return Some(FetchedPage {
            url: url.to_string(),
            final_url: url.to_string(),
            status: 200,
            headers: vec![("content-type".into(), "text/html; charset=utf-8".into())],
            body,
            ..FetchedPage::default()
        });
    }
    None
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
            if let Ok(value) = u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16) {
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
