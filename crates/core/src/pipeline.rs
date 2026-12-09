use crate::config::{
    CrawlerRunConfig, FetchMode, FetchRequest, MAX_BATCH_CONCURRENCY, MAX_PAGE_REDIRECTS,
};
use crate::error::{CrawlError, FailureCode};
use crate::latency::Phase;
use crate::model::{
    BrowserUpgrade, CacheStatus, CrawlResult, FetchedPage, access_restriction_reason, block_reason,
    header_value, html_browser_upgrade, html_redirect_location, meta_charset, response_set_cookies,
};
use crate::traits::{BuiltinDocumentParser, DocumentParser, HostDelay, HostPace, Pipeline};
use crawl4rs_async::JoinSet;
use crawl4rs_async::sync::mpsc;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use url::Url;

const RETRY_BACKOFF: Duration = Duration::from_millis(200);
const MAX_BATCH_DELAY_MS: u64 = 300_000;

fn batch_profiles(config: &CrawlerRunConfig) -> &[CrawlerRunConfig] {
    if config.configs.is_empty() {
        std::slice::from_ref(config)
    } else {
        &config.configs
    }
}

struct RedirectRetry {
    request: FetchRequest,
    signals: crate::ContentSignals,
    approval_expires_at: u64,
    redirects: usize,
}

struct PreviewCandidate {
    url: String,
    markdown: String,
    title: String,
    prefix: Vec<u8>,
}

#[derive(Default)]
struct PageEnrichment {
    preview: Option<PreviewCandidate>,
    video_summary: Option<String>,
}

fn log_batch_retry_skipped(reason: &'static str, wait: Option<Duration>, remaining: Duration) {
    tracing::info!(
        event = "fetch_retry_skipped",
        stage = "http",
        status = 503,
        reason,
        wait_ms = wait.map(|value| value.as_millis().min(u64::MAX as u128) as u64),
        remaining_ms = remaining.as_millis() as u64,
        "batch page fetch retry skipped"
    );
}

fn record_failure(cfg: &CrawlerRunConfig, code: FailureCode) {
    if let Some(context) = &cfg.execution {
        context.report.lock().unwrap().set_failure(code);
    }
}

fn browser_error(error: CrawlError) -> CrawlError {
    match error.failure_code() {
        FailureCode::Fetch | FailureCode::TransientFetch | FailureCode::Connect => {
            error.diagnosed(FailureCode::Browser)
        }
        _ => error,
    }
}

fn record_attempt(
    cfg: &CrawlerRunConfig,
    index: usize,
    mode: FetchMode,
    started: Instant,
    result: &Result<FetchedPage, CrawlError>,
) {
    cfg.end_attempt(index, result);
    let failure = result.as_ref().err().map(CrawlError::failure_code);
    tracing::info!(
        event = "fetch_attempt_completed",
        fetch_attempt = index + 1,
        mode = if mode == FetchMode::Browser {
            "browser"
        } else {
            "http"
        },
        status = result.as_ref().ok().map(|page| page.status),
        stage = failure.map(FailureCode::stage),
        reason = failure.map(FailureCode::as_str),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "page fetch attempt"
    );
}

fn deadline_reason(context: &crate::ExecutionContext, budget_ms: u64) -> String {
    let report = context.report.lock().unwrap();
    let stage = if report.extraction == "running" {
        "extraction"
    } else if report.parsing == "running" {
        "parsing"
    } else if report.attempts.is_empty() {
        "validation_or_policy"
    } else {
        "acquisition"
    };
    let mut reason = format!(
        "page deadline expired (budget={budget_ms}ms, stage={stage}, mode={}, attempts={})",
        report.requested_mode,
        report.attempts.len()
    );
    if let Some(attempt) = report.attempts.last() {
        reason.push_str(&format!("; last attempt: {} {}", attempt.mode, attempt.url));
        if let Some(status) = attempt.status {
            reason.push_str(&format!("; HTTP {status}"));
        }
    }
    if let Some(error) = report
        .attempts
        .iter()
        .rev()
        .find_map(|a| a.error.as_deref())
    {
        reason.push_str("; last completed error: ");
        reason.extend(error.chars().take(512));
    } else {
        reason.push_str("; no completed transport error was recorded before cancellation");
    }
    reason
}

fn batch_delay(cfg: &CrawlerRunConfig, index: usize) -> Option<Duration> {
    if cfg.mean_delay_ms == 0 {
        return Some(Duration::ZERO);
    }
    let jitter = (index as u64)
        .wrapping_mul(17)
        .checked_rem(cfg.max_range_ms)
        .unwrap_or(0);
    cfg.mean_delay_ms
        .checked_add(jitter)
        .filter(|&delay| delay <= MAX_BATCH_DELAY_MS)
        .map(Duration::from_millis)
}

async fn run_batch_page(
    pipeline: Arc<Pipeline>,
    configs: Arc<[CrawlerRunConfig]>,
    index: usize,
    url: Arc<str>,
) -> CrawlResult {
    let cfg = crate::config::match_config(&url, &configs);
    let Some(delay) = batch_delay(cfg, index) else {
        return CrawlResult::failure_with_code(
            url.as_ref(),
            FailureCode::InvalidOptions,
            format!("batch delay exceeds {MAX_BATCH_DELAY_MS} milliseconds"),
        );
    };
    pipeline.arun_with_delay(&url, cfg, delay).await
}

impl Pipeline {
    /// Single page. Deep crawl and adaptive crawl sit above this.
    pub async fn arun(&self, url: &str, cfg: &CrawlerRunConfig) -> CrawlResult {
        self.arun_with_delay(url, cfg, Duration::ZERO).await
    }

    async fn arun_with_delay(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        delay: Duration,
    ) -> CrawlResult {
        if let Err(error) = self.validate_approved_source(url, cfg.content_purpose) {
            return CrawlResult::failure_with_code("", error.failure_code(), error.to_string());
        }
        let now_ms = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .min(u64::MAX as u128) as u64
        };
        let entered_at_ms = now_ms();
        let validation = cfg.validate();
        let started_at_ms = if !delay.is_zero() && validation.is_ok() {
            crawl4rs_async::sleep(delay).await;
            // Approval may have expired while the batch item was waiting.
            if let Err(error) = self.validate_approved_source(url, cfg.content_purpose) {
                return CrawlResult::failure_with_code("", error.failure_code(), error.to_string());
            }
            now_ms()
        } else {
            entered_at_ms
        };
        let context = cfg
            .execution
            .clone()
            .unwrap_or_else(|| Arc::new(crate::ExecutionContext::default()));
        {
            let mut report = context.report.lock().unwrap();
            if report.started_at_ms == 0 {
                report.requested_mode = format!("{:?}", cfg.fetch_mode).to_ascii_lowercase();
                report.started_at_ms = started_at_ms;
                report.acquisition = "not_started".into();
                report.parsing = "not_started".into();
                report.extraction = "not_started".into();
                report.delivery = "not_started".into();
            }
        }
        let attempt = if let Err(reason) = validation {
            context
                .report
                .lock()
                .unwrap()
                .set_failure(FailureCode::InvalidOptions);
            Some(CrawlResult::failure(url, reason))
        } else {
            let mut cfg = cfg.clone();
            if self.approved_sources.is_some() || cfg.content_purpose.checks_tdm() {
                cfg.emit_preview = false;
                cfg.body_prefix = None;
            }
            cfg.execution = Some(Arc::clone(&context));
            let started_at_ms = context.report.lock().unwrap().started_at_ms;
            let remaining = cfg
                .page_timeout_ms
                .saturating_sub(now_ms().saturating_sub(started_at_ms));
            if remaining == 0 {
                None
            } else {
                crawl4rs_async::timeout(
                    Duration::from_millis(remaining),
                    // Keep the acquisition future out of its callers' poll frames.
                    Box::pin(self.arun_inner(url, &cfg)),
                )
                .await
                .ok()
            }
        };
        let mut result = attempt.unwrap_or_else(|| {
            let mut result =
                CrawlResult::failure(url, deadline_reason(&context, cfg.page_timeout_ms));
            {
                let mut report = context.report.lock().unwrap();
                // A known skipped retry can leave very little time to process the 503 body.
                if cfg.batch_retry_503
                    && report.error_code.as_deref() == Some(FailureCode::HttpStatus.as_str())
                    && report
                        .attempts
                        .iter()
                        .rev()
                        .find_map(|attempt| attempt.status)
                        == Some(503)
                {
                    result.status_code = Some(503);
                    result.error_message = "target returned HTTP 503".into();
                    return result;
                }
                let code = if report.extraction == "running" {
                    FailureCode::ExtractionDeadline
                } else if report.parsing == "running" {
                    FailureCode::ParsingDeadline
                } else if report.actual_mode.as_deref() == Some("browser") {
                    FailureCode::BrowserDeadline
                } else if report.acquisition == "not_started" {
                    FailureCode::ValidationDeadline
                } else {
                    FailureCode::Deadline
                };
                report.set_failure(code);
            }
            result.error_message = deadline_reason(&context, cfg.page_timeout_ms);
            result
        });
        if self.approved_sources.is_some() {
            if result.success
                && let Err(error) = self
                    .validate_approved_source(url, cfg.content_purpose)
                    .and_then(|_| {
                        self.validate_approved_source(&result.final_url, cfg.content_purpose)
                    })
                    .and_then(|_| {
                        let cutoff = result
                            .policy
                            .as_ref()
                            .and_then(|policy| policy.approval_expires_at)
                            .unwrap_or(u64::MAX);
                        crate::compliance::verify_approval_expiry(cutoff)
                    })
            {
                context
                    .report
                    .lock()
                    .unwrap()
                    .set_failure(error.failure_code());
                result = CrawlResult::failure(url, error.to_string());
            }
            result.response_headers.clear();
            result.set_cookies.clear();
            if result
                .policy
                .as_ref()
                .and_then(|policy| policy.extracted_expires_at)
                .is_some_and(|expires| {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()
                        .is_none_or(|now| now.as_secs() >= expires)
                })
            {
                result.extracted = None;
            }
        }
        if result.policy.is_none() {
            result.policy = Some(crate::PolicyDecision {
                allowed: result.success,
                reason: if result.error_message.is_empty() {
                    "local content".into()
                } else {
                    result.error_message.clone()
                },
                sources: vec![url.into()],
                checked_at: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                purpose: cfg.content_purpose,
                saving_mode: cfg.saving_mode,
                signals: crate::ContentSignals::default(),
                extracted_expires_at: None,
                approval_expires_at: None,
            });
        }
        {
            let mut report = context.report.lock().unwrap();
            report.finished_at_ms = now_ms();
            if !result.success && report.error_code.is_none() && !result.needs_browser {
                let code = if report.parsing == "running" || report.parsing == "failed" {
                    FailureCode::Parsing
                } else if report.attempts.is_empty() && report.acquisition == "not_started" {
                    FailureCode::InvalidOptions
                } else {
                    FailureCode::Fetch
                };
                report.set_failure(code);
            }
            if !result.success && report.acquisition == "running" {
                report.acquisition = "failed".into();
            }
            result.execution = Some(report.clone());
        }
        result
    }
    async fn arun_inner(&self, url: &str, cfg: &CrawlerRunConfig) -> CrawlResult {
        let started = Instant::now();
        let validation_phase = Phase::start("validation_and_robots");
        if url.len() > 8192 {
            record_failure(cfg, FailureCode::InvalidUrl);
            return CrawlResult::failure(url, "URL exceeds 8192 bytes");
        }
        if cfg.c4a_script.is_some() {
            return CrawlResult::failure(url, "c4a_script is not supported; pass js_code");
        }
        if url.starts_with("file://") {
            record_failure(cfg, FailureCode::InvalidUrl);
            return CrawlResult::failure(
                url,
                "file:// is not a network crawl; submit document bytes to parse instead",
            );
        }
        if !cfg.public_only
            && let Some(page) = inline_page(url)
        {
            let page = match cfg.content_purpose.check_tdm_document(page, false).await {
                Ok(page) => page,
                Err(error) => {
                    record_failure(cfg, error.failure_code());
                    return CrawlResult::failure(url, error.to_string());
                }
            };
            return self
                .finish(
                    url,
                    cfg,
                    page,
                    started,
                    CacheStatus::Bypassed,
                    PageEnrichment::default(),
                )
                .await;
        }
        let cache_key = crate::public::cache_key(&cfg.cache_scope, url);
        let parsed = match Url::parse(url) {
            Ok(u) => u,
            Err(err) => {
                record_failure(cfg, FailureCode::InvalidUrl);
                return CrawlResult::failure(url, format!("invalid url: {err}"));
            }
        };
        if let Err(e) = crate::compliance::validate_network_policy(self, cfg) {
            record_failure(cfg, e.failure_code());
            return CrawlResult::failure(url, e.to_string());
        }
        if cfg.public_only {
            let phase = Phase::start("public_dns_validation");
            let screened = screen_initial_public_url(url, cfg).await;
            phase.complete(screened.is_ok());
            if let Err(error) = screened {
                record_failure(cfg, error.failure_code());
                return CrawlResult::failure(url, error.to_string());
            }
        }
        for site in self.site_policies.iter().chain(cfg.site_policies.iter()) {
            if site.prohibited && crate::prefix_matches(&site.url_prefix, url) {
                record_failure(cfg, FailureCode::PolicyDenied);
                return CrawlResult::failure(url, "site policy prohibits automated collection");
            }
        }
        if !cfg.lockdown {
            match self
                .robots
                .allowed_public(url, &self.default_user_agent, cfg.public_only)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    self.cache.remove(&cache_key).await;
                    record_failure(cfg, FailureCode::RobotsDenied);
                    let mut r = CrawlResult::failure(url, "Access denied by robots.txt");
                    r.status_code = Some(403);
                    return r;
                }
                Err(e) if e.failure_code() == FailureCode::SignerUnavailable => {
                    record_failure(cfg, FailureCode::SignerUnavailable);
                    return CrawlResult::failure(url, e.to_string());
                }
                Err(e) => {
                    record_failure(cfg, FailureCode::RobotsUnavailable);
                    let mut r = CrawlResult::failure(
                        url,
                        format!("robots.txt verification unavailable: {e}"),
                    );
                    r.status_code = Some(503);
                    return r;
                }
            }
        }
        if let Err(e) = self.content_decision(url, cfg, &[]).await {
            record_failure(cfg, e.failure_code());
            return CrawlResult::failure(url, e.to_string());
        }

        let host = parsed.origin().ascii_serialization();
        if let Some(remaining) = self.host_pace.restriction_wait(&host) {
            record_failure(cfg, FailureCode::AccessRestricted);
            let mut result = CrawlResult::failure(
                url,
                format!(
                    "host is in a Cloudflare/access-restriction cooldown ({}s remaining)",
                    remaining.as_secs().max(1)
                ),
            );
            result.status_code = Some(403);
            result.cache_status = CacheStatus::Bypassed;
            return result;
        }

        // Every actual attempt is authorized and paced in dispatch, including redirects.
        validation_phase.complete(true);
        let admission_phase = Phase::start("memory_admission");
        self.memory.enter().await;
        admission_phase.complete(true);
        let permit = MemoryPermit(Arc::clone(&self.memory));
        if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().acquisition = "running".into();
        }
        let (fetched, candidate) = if self.approved_sources.is_none()
            && cfg.emit_preview
            && cfg.effective_fetch_mode() == FetchMode::Http
            && !cfg.redact_pii
            && !cfg.check_prompt_injection
            && !cfg.zero_data_retention
        {
            let (tx, mut rx) = mpsc::channel(1);
            let mut options = cfg.clone();
            options.body_prefix = Some(tx);
            let fetch = self.fetch_with_retries(url, &options);
            crawl4rs_async::pin!(fetch);
            crawl4rs_async::select! {
                result = &mut fetch => (result, None),
                prefix = rx.recv() => {
                    let processor = self.process.clone();
                    let config = cfg.clone();
                    let parse = async move {
                        let prefix = prefix?;
                        let policy = self.content_decision(&prefix.page.final_url,cfg,&prefix.page.headers).await.ok()?;
                        if policy.saving_mode != crate::SavingMode::Full {return None;}
                        crate::try_run_cpu(move || {
                            let mut page = prefix.page;
                            if prefix.encoded {
                                page.body = crate::content::decode_body_prefix(&page.body,page.header("content-encoding").unwrap_or(""))?;
                            }
                            let prefix = page;
                            let url = prefix.final_url.clone();
                            let prefix_bytes = prefix.body.clone();
                            let (html, _) = decode_page(&prefix);
                            let processed = processor.process(&page_with_text(&prefix, &html), &config);
                            let markdown: String = processed.markdown.raw.chars().take(8000).collect();
                            let title: String = processed.metadata.get("title").cloned().unwrap_or_default().chars().take(1024).collect();
                            (!markdown.trim().is_empty()).then_some(PreviewCandidate {
                                url,
                                markdown,
                                title,
                                prefix: prefix_bytes,
                            })
                        }).await.flatten()
                    };
                    let (result, preview) = tokio::join!(&mut fetch, parse);
                    (result,preview)
                }
            }
        } else {
            (self.fetch_with_retries(url, cfg).await, None)
        };
        let mut video_summary = None;
        let fetched = match fetched {
            Ok(page) => {
                let (page, upgrade, summary) = self.browser_upgrade(cfg, page).await;
                video_summary = summary;
                if let Some(upgrade) = upgrade {
                    if let Some(context) = &cfg.execution {
                        context.report.lock().unwrap().upgrade_reason =
                            Some(upgrade.as_str().into());
                    }
                    if self.local_browser {
                        self.recover_unusable(cfg, page).await
                    } else {
                        drop(permit);
                        let decision = match self
                            .content_decision(&page.final_url, cfg, &page.headers)
                            .await
                        {
                            Ok(d) => d,
                            Err(e) => {
                                record_failure(cfg, e.failure_code());
                                return CrawlResult::failure(url, e.to_string());
                            }
                        };
                        let mut result = browser_handoff(url, page, upgrade, started);
                        crate::restrict_result(&mut result, decision);
                        return result;
                    }
                } else {
                    Ok(page)
                }
            }
            other => other,
        };
        // Keep the admitted response accounted for while the bounded JSON parser owns it.
        let _projection_permit = if self.approved_sources.is_some() {
            Some(permit)
        } else {
            drop(permit);
            None
        };
        match fetched {
            Ok(page) => {
                self.finish(
                    url,
                    cfg,
                    page,
                    started,
                    CacheStatus::Miss,
                    PageEnrichment {
                        preview: candidate,
                        video_summary,
                    },
                )
                .await
            }
            Err(err) => {
                record_failure(cfg, err.failure_code());
                let mut result = CrawlResult::failure(url, err.to_string());
                if err.failure_code() == FailureCode::HttpStatus {
                    result.status_code = cfg.execution.as_ref().and_then(|context| {
                        context
                            .report
                            .lock()
                            .unwrap()
                            .attempts
                            .last()
                            .and_then(|attempt| attempt.status)
                    });
                }
                result.fetch_us = started.elapsed().as_micros();
                result
            }
        }
    }

    /// Returns single-page results in input order, using the per-URL
    /// configurations in `cfg.configs` when present.
    ///
    /// # Panics
    ///
    /// Panics if polled outside a Tokio runtime.
    pub async fn arun_many(&self, urls: &[String], cfg: &CrawlerRunConfig) -> Vec<CrawlResult> {
        self.arun_matched(urls, batch_profiles(cfg)).await
    }

    /// Returns results from [`Self::spawn_matched`] reordered by input index.
    ///
    /// # Panics
    ///
    /// Panics if polled outside a Tokio runtime.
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
        slotted
            .into_iter()
            .zip(urls)
            .map(|(result, url)| {
                result.unwrap_or_else(|| {
                    CrawlResult::failure_with_code(
                        url,
                        FailureCode::NoPage,
                        "crawl task returned no page",
                    )
                })
            })
            .collect()
    }

    /// Starts a bounded batch of single-page crawls and returns indexed results
    /// in completion order. A slow receiver applies backpressure. Closing it
    /// cancels pending crawl futures and discards unscheduled URLs.
    ///
    /// A configuration list must have 1 to 100 entries with no nested lists. Each input with a
    /// configured delay over 300 seconds receives an `InvalidOptions` result.
    /// If a page task panics, its input receives a `NoPage` failure and the
    /// remaining inputs continue.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn_matched(
        &self,
        urls: &[String],
        configs: &[CrawlerRunConfig],
    ) -> mpsc::Receiver<(usize, CrawlResult)> {
        self.spawn_batch_results(urls, configs, None, |index, result| (index, result))
    }

    /// Streams single-page results in completion order, using the same profiles
    /// as [`Self::arun_many`]. When the result channel fills, the scheduler
    /// stops starting pages. Closing the channel cancels unfinished page futures.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn_many(
        &self,
        urls: &[String],
        cfg: &CrawlerRunConfig,
    ) -> mpsc::Receiver<CrawlResult> {
        let configs = batch_profiles(cfg);
        let buffer_limit = configs[0].semaphore_count.max(1);
        self.spawn_batch_results(urls, configs, Some(buffer_limit), |_, result| result)
    }

    fn spawn_batch_results<T: Send + 'static>(
        &self,
        urls: &[String],
        configs: &[CrawlerRunConfig],
        buffer_limit: Option<usize>,
        map_result: fn(usize, CrawlResult) -> T,
    ) -> mpsc::Receiver<T> {
        let config_error = if configs.is_empty() {
            Some("batch requires a crawl configuration")
        } else {
            CrawlerRunConfig::validate_batch_profiles(configs).err()
        };
        let requested = configs
            .first()
            .map(|cfg| cfg.semaphore_count.clamp(1, MAX_BATCH_CONCURRENCY))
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
        let result_buffer = if config_error.is_some() {
            1
        } else {
            workers.saturating_mul(2).max(1)
        };
        let (out_tx, out_rx) = mpsc::channel(result_buffer.min(buffer_limit.unwrap_or(usize::MAX)));
        let jobs: Vec<_> = urls
            .iter()
            .map(|url| Arc::<str>::from(url.as_str()))
            .collect();
        let configs: Arc<[CrawlerRunConfig]> = if config_error.is_some() {
            Arc::from([])
        } else {
            configs.into()
        };
        let pipeline = Arc::new(self.clone());
        let audit = crate::request_signing::current_request_audit();
        crawl4rs_async::spawn_detached(async move {
            if workers == 0 || out_tx.is_closed() {
                return;
            }
            if let Some(message) = config_error {
                for (idx, url) in jobs.into_iter().enumerate() {
                    let result = CrawlResult::failure_with_code(
                        url.as_ref(),
                        FailureCode::InvalidOptions,
                        message,
                    );
                    if out_tx.send(map_result(idx, result)).await.is_err() {
                        break;
                    }
                }
                return;
            }
            let mut jobs = jobs.into_iter().enumerate().peekable();
            let mut set = JoinSet::new();
            let mut started = HashMap::with_capacity(workers);
            while !set.is_empty() || jobs.peek().is_some() {
                // Backpressure reaches admission before another URL can start.
                let Ok(output) = out_tx.reserve().await else {
                    break;
                };
                while set.len() < workers && !out_tx.is_closed() {
                    let Some((idx, url)) = jobs.next() else {
                        break;
                    };
                    let task = set.spawn(crate::request_signing::inherit_request_audit(
                        audit.clone(),
                        run_batch_page(
                            Arc::clone(&pipeline),
                            Arc::clone(&configs),
                            idx,
                            Arc::clone(&url),
                        ),
                    ));
                    started.insert(task.id(), (idx, url));
                }
                let joined = crawl4rs_async::select! {
                    biased;
                    _ = out_tx.closed() => break,
                    joined = set.join_next_with_id() => joined,
                };
                let Some(joined) = joined else {
                    break;
                };
                let (id, result) = match joined {
                    Ok((id, result)) => (id, Ok(result)),
                    Err(error) => (error.id(), Err(error)),
                };
                let (idx, url) = started.remove(&id).expect("tracked batch page");
                let result = result.unwrap_or_else(|error| {
                    tracing::warn!(%id, panicked = error.is_panic(), "batch crawl task failed");
                    CrawlResult::failure_with_code(
                        url.as_ref(),
                        FailureCode::NoPage,
                        "crawl task failed",
                    )
                });
                output.send(map_result(idx, result));
            }
            set.shutdown().await;
        });
        out_rx
    }

    fn acquisition_deadline(cfg: &CrawlerRunConfig) -> crawl4rs_async::Instant {
        // Keep time for parsing a returned body within the same page deadline.
        let reserve = (cfg.timeout() / 10).min(Duration::from_secs(2));
        crawl4rs_async::Instant::now() + cfg.remaining_timeout().saturating_sub(reserve)
    }

    async fn fetch_with_retries(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
    ) -> Result<FetchedPage, CrawlError> {
        // A proxy can be configured for ordinary network routing, but retrying
        // through a rotating proxy pool would evade a publisher's access
        // decision. Every attempt keeps the same route.
        let proxy = cfg
            .proxies
            .first()
            .cloned()
            .or_else(|| self.browser_config.proxy.clone());
        let retries_used = cfg
            .execution
            .as_ref()
            .map_or(0, |context| context.report.lock().unwrap().retries_used);
        let remaining_retries = cfg.max_retries.saturating_sub(retries_used);
        let mut last_err = CrawlError::fetch("no attempt");
        let deadline = Self::acquisition_deadline(cfg);
        let mut attempt = 0;
        let mut last_response: Option<FetchedPage> = None;
        let mut redirect_retry: Option<RedirectRetry> = None;
        loop {
            let host = host_of(
                redirect_retry
                    .as_ref()
                    .map_or(url, |retry| &retry.request.url),
            );
            let wait = match &last_response {
                Some(page) => self.status_retry_wait(&host, page).await,
                None => self.host_pace.request_wait(&host)?,
            };
            let remaining = deadline.saturating_duration_since(crawl4rs_async::Instant::now());
            if wait >= remaining {
                if let Some(page) = last_response {
                    if cfg.batch_retry_503 && page.status == 503 {
                        record_failure(cfg, FailureCode::HttpStatus);
                        log_batch_retry_skipped("wait_exceeds_deadline", Some(wait), remaining);
                    }
                    return Ok(page);
                }
                if attempt > 0 {
                    return Err(last_err);
                }
                return Err(if remaining.is_zero() {
                    network_timeout_error(url, cfg)
                } else {
                    CrawlError::OriginWaitDeadline("policy wait exceeds task timeout; retry later")
                });
            }
            if attempt > 0 {
                if let Some(context) = &cfg.execution {
                    let mut report = context.report.lock().unwrap();
                    report.retries_used = report.retries_used.saturating_add(1);
                }
                tracing::info!(
                    mode = ?cfg.fetch_mode,
                    retry_in_lane = attempt,
                    previous_status = last_response.as_ref().map(|page: &FetchedPage| page.status),
                    reason = if last_response.is_some() { "transient_status" } else { "transient_fetch" },
                    remaining_ms = remaining.as_millis() as u64,
                    "page fetch retry started"
                );
            }
            match self
                .fetch_page_network(url, cfg, proxy.clone(), deadline, &mut redirect_retry)
                .await
            {
                Ok(page) => {
                    let batch_503 = cfg.batch_retry_503 && page.status == 503;
                    let transient = retryable_http_status(page.status);
                    let limited = matches!(page.status, 429 | 503)
                        || (transient
                            && retry_after_delay(&page.headers, std::time::SystemTime::now())
                                .is_some());
                    let restricted =
                        access_restriction_reason(page.status, &page.headers, &page.body).is_some();
                    if restricted {
                        if batch_503 {
                            log_batch_retry_skipped(
                                "access_restricted",
                                None,
                                deadline.saturating_duration_since(crawl4rs_async::Instant::now()),
                            );
                        }
                        return Ok(page);
                    }
                    if batch_503 {
                        if retries_used > 0 || attempt > 0 {
                            log_batch_retry_skipped(
                                "retry_budget_exhausted",
                                None,
                                deadline.saturating_duration_since(crawl4rs_async::Instant::now()),
                            );
                            return Ok(page);
                        }
                        last_response = Some(page);
                        attempt += 1;
                        continue;
                    }
                    if transient
                        && attempt < remaining_retries
                        && (limited
                            || RETRY_BACKOFF
                                < deadline
                                    .saturating_duration_since(crawl4rs_async::Instant::now()))
                    {
                        if !limited {
                            crawl4rs_async::sleep(RETRY_BACKOFF).await;
                        }
                        last_response = Some(page);
                        attempt += 1;
                        continue;
                    }
                    if !limited {
                        self.host_pace.ease(&host_of(&page.final_url));
                    }
                    return Ok(page);
                }
                Err(err) => {
                    if err.failure_code() == FailureCode::OriginWaitDeadline
                        && let Some(page) = last_response.take()
                    {
                        record_failure(cfg, FailureCode::HttpStatus);
                        if cfg.batch_retry_503 && page.status == 503 {
                            log_batch_retry_skipped(
                                "policy_wait_exceeds_deadline",
                                None,
                                cfg.remaining_timeout(),
                            );
                        }
                        return Ok(page);
                    }
                    if err.retry_class() == crate::RetryClass::Terminal {
                        return Err(err);
                    }
                    last_response = None;
                    last_err = err;
                    let retry_backoff = if last_err.failure_code() == FailureCode::Dns {
                        crate::DNS_FAILURE_CACHE_TTL
                    } else {
                        RETRY_BACKOFF
                    };
                    let retry_origin = host_of(
                        redirect_retry
                            .as_ref()
                            .map_or(url, |retry| &retry.request.url),
                    );
                    if attempt < remaining_retries
                        && retry_backoff.max(self.host_pace.remaining(&retry_origin))
                            < deadline.saturating_duration_since(crawl4rs_async::Instant::now())
                    {
                        crawl4rs_async::sleep(retry_backoff).await;
                        attempt += 1;
                        continue;
                    }
                    break;
                }
            }
        }
        Err(last_err)
    }

    async fn status_retry_wait(&self, host: &str, response: &FetchedPage) -> Duration {
        let response_host = host_of(&response.final_url);
        self.host_pace.scheduled_wait([host, &response_host]).await
    }

    pub async fn fetch_network(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        proxy: Option<crate::config::ProxyConfig>,
    ) -> Result<FetchedPage, CrawlError> {
        if self.approved_sources.is_some() {
            return Err(CrawlError::PolicyDenied(
                "approved source mode permits only projected page output".into(),
            ));
        }
        crate::validate_network_config(self, cfg)?;
        let deadline = crawl4rs_async::Instant::now() + cfg.remaining_timeout();
        self.fetch_page_network(url, cfg, proxy, deadline, &mut None)
            .await
    }

    async fn fetch_page_network(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        proxy: Option<crate::config::ProxyConfig>,
        deadline: crawl4rs_async::Instant,
        redirect_retry: &mut Option<RedirectRetry>,
    ) -> Result<FetchedPage, CrawlError> {
        // The caller checked static options. Source approval can expire between attempts.
        self.validate_approved_source(url, cfg.content_purpose)?;
        if self.approved_sources.is_some() && proxy.is_some() {
            return Err(CrawlError::PolicyDenied(
                "approved source mode forbids proxies".into(),
            ));
        }
        if deadline <= crawl4rs_async::Instant::now() {
            return Err(network_timeout_error(url, cfg));
        }
        crawl4rs_async::timeout_at(
            deadline,
            self.fetch_network_inner(url, cfg, proxy, deadline, redirect_retry),
        )
        .await
        .map_err(|_| network_timeout_error(url, cfg))?
    }
    async fn fetch_network_inner(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        proxy: Option<crate::config::ProxyConfig>,
        deadline: crawl4rs_async::Instant,
        redirect_retry: &mut Option<RedirectRetry>,
    ) -> Result<FetchedPage, CrawlError> {
        let (mut req, mut signals, mut approval_expires_at, first_hop) =
            if let Some(retry) = redirect_retry.take() {
                (
                    retry.request,
                    retry.signals,
                    retry.approval_expires_at,
                    retry.redirects,
                )
            } else {
                let mut req = FetchRequest::from_run(url, cfg, &self.browser_config);
                req.timeout = deadline.saturating_duration_since(crawl4rs_async::Instant::now());
                req.proxy = proxy.or(req.proxy);
                req.follow_redirects = false;
                req.allow_large_pdf = self.approved_sources.is_none() && cfg.parses("pdf");
                req.hooks = Some(crate::config::SharedHooks(self.hooks.clone()));
                req.network_policy = Some(self.network_policy(cfg));
                if cfg.effective_fetch_mode() == FetchMode::Browser
                    && let Some(upgrade) = recorded_browser_upgrade(cfg)
                {
                    configure_browser_recovery(&mut req, cfg.wait_until);
                    req.recovery_content_selector = match upgrade {
                        BrowserUpgrade::JavascriptShell => None,
                        BrowserUpgrade::LoadingContent => {
                            req.recovery_loading_mount = true;
                            None
                        }
                        BrowserUpgrade::EmbeddedDocument => {
                            req.process_iframes = true;
                            None
                        }
                        BrowserUpgrade::MissingContentSelector => cfg.css_selector.clone(),
                        BrowserUpgrade::MissingTargetElements => {
                            let targets = cfg.target_elements.clone();
                            crate::run_cpu(move || crate::model::recovery_target_selector(&targets))
                                .await
                        }
                    };
                }
                if self.approved_sources.is_some() {
                    req.identity_body_limit = Some(crate::compliance::APPROVED_JSON_BODY_LIMIT);
                    req.body_prefix = None;
                    req.prefetch = false;
                    req.headers
                        .push(("accept-encoding".into(), "identity".into()));
                }
                (req, crate::ContentSignals::default(), u64::MAX, 0)
            };
        let mut current = req.url.clone();
        for redirects in first_hop..=MAX_PAGE_REDIRECTS {
            approval_expires_at = approval_expires_at.min(
                self.approved_source_expiry(&current, cfg.content_purpose)?
                    .unwrap_or(u64::MAX),
            );
            crate::compliance::verify_approval_expiry(approval_expires_at)?;
            if approval_expires_at != u64::MAX {
                req.approval_expires_at = Some(approval_expires_at);
                req.network_policy = Some(self.network_policy_until(cfg, approval_expires_at));
            }
            req.url = current.clone();
            req.timeout = deadline.saturating_duration_since(crawl4rs_async::Instant::now());
            if req.timeout.is_zero() {
                return Err(network_timeout_error(&current, cfg));
            }
            let mode = cfg.effective_fetch_mode();
            let index = cfg.begin_attempt(&current, mode)?;
            let started = Instant::now();
            let response = self.dispatch(&req, mode).await;
            let response_at = crawl4rs_async::Instant::now();
            record_attempt(cfg, index, mode, started, &response);
            let mut page = match response {
                Ok(page) => page,
                Err(error) => {
                    if redirects > 0
                        && mode != FetchMode::Browser
                        && req.method.eq_ignore_ascii_case("GET")
                        && req.body.is_empty()
                        && error.retry_class() == crate::RetryClass::Transient
                    {
                        *redirect_retry = Some(RedirectRetry {
                            request: req,
                            signals,
                            approval_expires_at,
                            redirects,
                        });
                    }
                    return Err(error);
                }
            };
            let redirect_delay = if (300..400).contains(&page.status) {
                retry_after_delay(&page.headers, std::time::SystemTime::now())
            } else {
                None
            };
            if page.status == 304 || page.status == 206 {
                return Err(CrawlError::fetch(format!(
                    "fresh complete response required; received HTTP {}",
                    page.status
                ))
                .diagnosed(FailureCode::HttpStatus));
            }
            if access_restriction_reason(page.status, &page.headers, &page.body).is_some() {
                return Ok(page);
            }
            if req.identity_body_limit.is_some_and(|limit| {
                page.truncated
                    || page.body.len() > limit
                    || !crate::identity_content_encoding(&page.headers)
            }) {
                return Err(CrawlError::PolicyDenied(
                    "approved content requires a complete identity-encoded body within the size limit"
                        .into(),
                ));
            }
            let decision = self.content_decision(&current, cfg, &page.headers).await?;
            if mode != FetchMode::Browser {
                page = cfg.content_purpose.check_tdm_document(page, false).await?;
            }
            signals.merge(&decision.signals);
            if !signals.permits(cfg.content_purpose) {
                return Err(CrawlError::PolicyDenied(
                    "redirect content purpose denied".into(),
                ));
            }
            page.headers
                .push(("content-signal".into(), signals.header()));
            let next = crate::model::redirect_location(page.status, &page.headers, &current)
                .or_else(|| {
                    if self.approved_sources.is_some() {
                        return None;
                    }
                    html_redirect_location(page.status, &page.body, &current)
                });
            if let Some(next) = next {
                if redirects == MAX_PAGE_REDIRECTS {
                    break;
                }
                self.validate_approved_source(&next, cfg.content_purpose)?;
                if let Some(delay) = redirect_delay {
                    if delay >= deadline.saturating_duration_since(response_at) {
                        return Err(CrawlError::OriginWaitDeadline(
                            "redirect Retry-After exceeds page deadline",
                        )
                        .diagnosed(FailureCode::HttpStatus));
                    }
                    crawl4rs_async::sleep_until(response_at + delay).await;
                }
                // HTTP dispatch validates each destination before invoking the
                // fetcher and preserves typed DNS errors for the retry loop.
                if cfg.public_only
                    && mode == FetchMode::Browser
                    && let Err(error) = crate::public::screen_public_url_diagnosed(&next).await
                {
                    return Err(
                        CrawlError::fetch(error.to_string()).diagnosed(error.failure_code())
                    );
                }
                if self.approved_sources.is_none() {
                    let cookies = response_set_cookies(&page.headers);
                    req.carry_same_host_cookies(&current, &next, &cookies);
                }
                current = next;
                continue;
            }
            page.approval_expires_at =
                (approval_expires_at != u64::MAX).then_some(approval_expires_at);
            return Ok(page);
        }
        Err(CrawlError::fetch("too many redirects").diagnosed(FailureCode::Redirect))
    }

    /// Both local recovery and distributed handoff use the same CPU-bound decision.
    async fn browser_upgrade(
        &self,
        cfg: &CrawlerRunConfig,
        page: FetchedPage,
    ) -> (FetchedPage, Option<BrowserUpgrade>, Option<String>) {
        if cfg.effective_fetch_mode() != FetchMode::Auto
            || !cfg.method.eq_ignore_ascii_case("GET")
            || cfg.body.as_ref().is_some_and(|body| !body.is_empty())
        {
            return (page, None, None);
        }
        let css_selector = cfg.css_selector.clone();
        let targets = cfg.target_elements.clone();
        let allow_video_summary = self.approved_sources.is_none()
            && css_selector.is_none()
            && cfg.excluded_selector.is_none()
            && cfg.excluded_tags.is_empty()
            && cfg.target_elements.is_empty()
            && matches!(cfg.extraction, crate::ExtractionMode::None)
            && !cfg.uses_model_input();
        let phase = Phase::start("browser_classification");
        let result = crate::run_cpu(move || {
            let content_type = page.header("content-type").unwrap_or("");
            let mime = content_type.split(';').next().unwrap_or("").trim();
            let kind = crate::content::sniff_document(&page.body, content_type, &page.final_url);
            let eligible = (200..300).contains(&page.status)
                && kind == "html"
                && (mime.is_empty()
                    || mime.eq_ignore_ascii_case("text/html")
                    || mime.eq_ignore_ascii_case("application/xhtml+xml"))
                && !page.truncated
                && page.pdf.is_none()
                && !text_response(&page)
                && access_restriction_reason(page.status, &page.headers, &page.body).is_none();
            if !eligible {
                return (page, None, None);
            }
            let html = decode_page(&page).0;
            let upgrade = html_browser_upgrade(
                html.as_bytes(),
                css_selector.as_deref(),
                &targets,
                Some(&page.final_url),
            );
            if allow_video_summary
                && matches!(upgrade, Some(BrowserUpgrade::JavascriptShell))
                && let Some(summary) = crate::video::published_summary(&html, &page.final_url)
            {
                return (page, None, Some(summary));
            }
            (page, upgrade, None)
        })
        .await;
        phase.complete(true);
        result
    }

    /// The local upgrade uses the same deadline and retry allowance as a worker handoff.
    async fn recover_unusable(
        &self,
        cfg: &CrawlerRunConfig,
        page: FetchedPage,
    ) -> Result<FetchedPage, CrawlError> {
        let mut cfg = cfg.clone();
        cfg.fetch_mode = FetchMode::Browser;
        cfg.remove_overlay_elements = true;
        crate::validate_network_config(self, &cfg)?;
        let mut rendered = self
            .fetch_with_retries(&page.final_url, &cfg)
            .await
            .map_err(|error| {
                CrawlError::fetch(format!(
                    "browser upgrade failed after HTTP {} at {}: {error}",
                    page.status, page.final_url
                ))
                .diagnosed(error.failure_code())
            })?;
        rendered.headers.extend(
            page.headers
                .into_iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("content-signal")),
        );
        Ok(rendered)
    }

    async fn dispatch(
        &self,
        req: &FetchRequest,
        mode: FetchMode,
    ) -> Result<FetchedPage, CrawlError> {
        if matches!(mode, FetchMode::Browser) {
            let phase = Phase::start("browser_fetch");
            let response = self.browser.fetch(req.clone()).await.map_err(browser_error);
            phase.complete(response.is_ok());
            return response;
        }
        let policy = req
            .network_policy
            .as_ref()
            .ok_or_else(|| CrawlError::Other("network policy missing".into()))?;
        let policy_started = Instant::now();
        let phase = Phase::start("policy_admission");
        let lease = policy.0.before(&req.url).await;
        phase.complete(lease.is_ok());
        let lease = lease?;
        let mut request = req.clone();
        request.timeout = request.timeout.saturating_sub(policy_started.elapsed());
        if request.timeout.is_zero() {
            return Err(CrawlError::PolicyDenied(
                "page deadline exhausted during policy admission".into(),
            ));
        }
        request.origin_spacing = lease.min_spacing;
        request.origin_budget = self.host_pace.wire_budget(lease.min_spacing);
        let phase = Phase::start("http_fetch");
        let result = self.http.fetch(request).await;
        phase.complete(result.is_ok());
        if let Ok(page) = &result {
            policy
                .0
                .after_network(&req.url, page.status, &page.headers, &page.body)
                .await?;
        }
        if self.approved_sources.is_some() {
            return result.map_err(|error| {
                // Transport diagnostics can quote network input. Keep the
                // diagnostic code and retry behavior in the retained result.
                let code = error.failure_code();
                let message = format!("HTTP request failed ({})", code.as_str());
                match error.retry_class() {
                    crate::RetryClass::Transient => CrawlError::Transient(message),
                    crate::RetryClass::Terminal => CrawlError::Other(message),
                }
                .diagnosed(code)
            });
        }
        result
    }

    async fn finish(
        &self,
        url: &str,
        cfg: &CrawlerRunConfig,
        page: FetchedPage,
        started: Instant,
        cache_status: CacheStatus,
        enrichment: PageEnrichment,
    ) -> CrawlResult {
        if let Some(reason) = access_restriction_reason(page.status, &page.headers, &page.body) {
            record_failure(cfg, FailureCode::AccessRestricted);
            tracing::info!(
                event = "access_restriction_detected",
                status = page.status,
                reason,
                "page response classified as access restricted"
            );
            let mut result = CrawlResult::failure(
                url,
                format!(
                    "access restricted: {reason}; HTTP {}; final URL {}; response bytes={}",
                    page.status,
                    page.final_url,
                    page.body.len()
                ),
            );
            result.status_code = Some(page.status);
            result.final_url = page.final_url;
            result.response_headers = page.headers;
            result.fetch_us = started.elapsed().as_micros();
            return result;
        }
        let mut decision = match self
            .content_decision(&page.final_url, cfg, &page.headers)
            .await
        {
            Ok(d) => d,
            Err(e) => {
                record_failure(cfg, e.failure_code());
                return CrawlResult::failure(url, e.to_string());
            }
        };
        if self.approved_sources.is_some() {
            decision.approval_expires_at = page.approval_expires_at;
            let mut result = CrawlResult::failure(url, "");
            result.status_code = Some(page.status);
            result.final_url = page.final_url.clone();
            result.fetch_us = started.elapsed().as_micros();
            result.cache_status = cache_status;
            if !(200..300).contains(&page.status) {
                result.policy = Some(decision);
                record_failure(cfg, FailureCode::HttpStatus);
                result.error_message = format!("http status {}", page.status);
                return result;
            }
            if let Some(context) = &cfg.execution {
                let mut report = context.report.lock().unwrap();
                report.acquisition = "succeeded".into();
                report.parsing = "running".into();
            }
            match self.project_approved_page(page, &mut decision).await {
                Ok(fields) => {
                    result.success = true;
                    result.extracted = fields;
                    if let Some(context) = &cfg.execution {
                        context.report.lock().unwrap().parsing = "succeeded".into();
                    }
                }
                Err(error) => {
                    record_failure(cfg, error.failure_code());
                    if let Some(context) = &cfg.execution {
                        context.report.lock().unwrap().parsing = "failed".into();
                    }
                    result.error_message = error.to_string();
                }
            }
            result.policy = Some(decision);
            return result;
        }
        if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().acquisition = "succeeded".into();
        }
        let fetch_us = started.elapsed().as_micros();
        let mut page = page;
        let document_kind = crate::content::sniff_document(
            &page.body,
            page.header("content-type").unwrap_or(""),
            &page.final_url,
        );
        let is_json = matches!(document_kind, "json" | "ndjson");
        let is_document = !matches!(document_kind, "html" | "text") && !is_json;
        let http_error = !(200..300).contains(&page.status);
        let ranged = page.header("content-range").is_some();
        let mut recovered_records = false;
        if !http_error && !ranged && page.truncated && document_kind == "ndjson" {
            let mut bytes = std::mem::take(&mut page.body);
            (page.body, recovered_records) = crate::run_cpu(move || {
                let end = crate::content::ndjson_prefix_len(&bytes);
                if let Some(end) = end {
                    bytes.truncate(end);
                }
                (bytes, end.is_some())
            })
            .await;
        }
        let incomplete_document =
            ranged || (page.truncated && document_kind != "csv" && !recovered_records);
        if (is_document || is_json) && (http_error || incomplete_document) {
            let (code, message) = if http_error {
                (
                    FailureCode::HttpStatus,
                    format!(
                        "http status {}; final URL {}; decoded response bytes={}; truncated={}",
                        page.status,
                        page.final_url,
                        page.body.len(),
                        page.truncated
                    ),
                )
            } else {
                (
                    FailureCode::IncompleteBody,
                    format!(
                        "incomplete {document_kind} response; HTTP {}; received {} decoded bytes",
                        page.status,
                        page.body.len()
                    ),
                )
            };
            record_failure(cfg, code);
            let mut result = CrawlResult::failure(url, message);
            if !http_error {
                result.content_quality = Some(crate::ContentQuality {
                    input_format: document_kind.into(),
                    truncated: true,
                    warnings: vec!["incomplete_body".into()],
                    ..Default::default()
                });
            }
            result.status_code = Some(page.status);
            result.final_url = page.final_url;
            result.response_headers = page.headers;
            result.fetch_us = fetch_us;
            result.cache_status = cache_status;
            crate::restrict_result(&mut result, decision);
            return result;
        }
        if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().parsing = "running".into();
        }
        let process_started = Instant::now();
        let parsing_phase = Phase::start("parsing");
        if is_document {
            if !cfg.parses(document_kind) {
                return CrawlResult::failure(
                    url,
                    format!("parsers: {document_kind} parsing is disabled"),
                );
            }
            let content_type = page.header("content-type").unwrap_or("").to_owned();
            let name = page.final_url.clone();
            let bytes = std::mem::take(&mut page.body);
            let parsed = if page.truncated {
                crate::run_cpu(move || crate::content::csv_markdown(&bytes, true))
                    .await
                    .map_err(CrawlError::Other)
            } else if decision.saving_mode != crate::SavingMode::Full {
                BuiltinDocumentParser.parse(bytes, content_type, name).await
            } else {
                self.extract.parse_document(bytes, content_type, name).await
            };
            match parsed {
                Ok(text) => {
                    page.body =
                        format!("<html><body>{}</body></html>", crate::markdown_html(&text))
                            .into_bytes();
                    page.headers.retain(|(name, _)| {
                        !name.eq_ignore_ascii_case("content-type")
                            && !name.eq_ignore_ascii_case("content-encoding")
                    });
                    page.headers
                        .push(("content-type".into(), "text/html; charset=utf-8".into()));
                }
                Err(error) => {
                    let mut result = CrawlResult::failure(url, error.to_string());
                    result.status_code = Some(page.status);
                    result.final_url = page.final_url;
                    if decision.saving_mode != crate::SavingMode::Full {
                        result.error_message =
                            "restricted document could not be processed locally".into();
                        crate::restrict_result(&mut result, decision);
                    } else {
                        result.policy = Some(decision);
                    }
                    if let Some(context) = &cfg.execution {
                        let mut report = context.report.lock().unwrap();
                        report.parsing = "failed".into();
                        report.set_failure(if page.truncated {
                            FailureCode::IncompleteBody
                        } else {
                            FailureCode::Parsing
                        });
                    }
                    return result;
                }
            }
        }
        let (decoded_html, mut quality) = decode_page(&page);
        if is_document {
            quality.input_format = document_kind.into();
        }
        let content_type = header_value(&page.headers, "content-type").unwrap_or("");
        let feed = if text_response(&page) {
            Ok(None)
        } else {
            crate::feed::render_if_feed(&decoded_html, content_type)
        };
        let html = match feed {
            Ok(Some(feed_html)) => {
                quality.input_format = "feed".into();
                feed_html
            }
            Ok(None) => decoded_html,
            Err(error) => {
                let mut result = CrawlResult::failure(url, error.to_string());
                result.fetch_us = fetch_us;
                result.status_code = Some(page.status);
                result.final_url = page.final_url.clone();
                result.response_headers = page.headers.clone();
                if decision.saving_mode != crate::SavingMode::Full {
                    result.error_message = "restricted document could not be processed".into();
                    crate::restrict_result(&mut result, decision);
                }
                return result;
            }
        };
        if decision.saving_mode == crate::SavingMode::Full
            && (200..300).contains(&page.status)
            && block_reason(page.status, html.as_bytes()).is_none()
            && access_restriction_reason(page.status, &page.headers, html.as_bytes()).is_none()
            && let Some(preview) = enrichment.preview
            && preview.url == page.final_url
            && page.body.starts_with(&preview.prefix)
            && let Some(audit) = crate::request_signing::current_request_audit()
            && audit
                .preview(preview.markdown, preview.title)
                .await
                .is_err()
        {
            record_failure(cfg, FailureCode::Publication);
            return CrawlResult::failure(url, "preview publication failed");
        }
        let process = Arc::clone(&self.process);
        let cfg_cpu = cfg.clone();
        let video_summary = enrichment
            .video_summary
            .filter(|_| decision.saving_mode == crate::SavingMode::Full);
        let has_video_summary = video_summary.is_some();
        let upgrade = recorded_browser_upgrade(cfg);
        let decoding_errors = quality.decoding_errors;
        let (html, processed, page, missing_frame_content, loading_content, invalid_json) =
            crate::run_cpu(move || {
                let invalid_json = is_json
                    && (decoding_errors
                        || !crate::content::valid_json_payload(document_kind, &html));
                let missing_frame_content =
                    matches!(upgrade, Some(BrowserUpgrade::EmbeddedDocument))
                        && !crate::model::projected_main_frame_has_content(&html);
                let loading_content = matches!(upgrade, Some(BrowserUpgrade::LoadingContent))
                    && crate::model::still_loading_content(&html);
                let processed = if invalid_json {
                    crate::ProcessedPage::default()
                } else {
                    let mut processed = process.process(&page_with_text(&page, &html), &cfg_cpu);
                    if let Some(summary) = video_summary {
                        let summary = process.process(&page_with_text(&page, &summary), &cfg_cpu);
                        processed.markdown = summary.markdown;
                        processed.plain_text = summary.plain_text;
                        processed.cleaned_html = summary.cleaned_html;
                        processed.fit_html = summary.fit_html;
                    }
                    processed
                };
                (
                    html,
                    processed,
                    page,
                    missing_frame_content,
                    loading_content,
                    invalid_json,
                )
            })
            .await;
        let mut page = page;
        if page.truncated {
            page.headers
                .push(("x-crawl4rs-truncated".into(), "1".into()));
        }
        if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().parsing =
                if invalid_json { "failed" } else { "succeeded" }.into();
        }
        parsing_phase.complete(!invalid_json);
        let has_pdf = page.pdf.as_ref().is_some_and(|bytes| !bytes.is_empty());
        let rendered_html = document_kind == "html"
            && (cfg.effective_fetch_mode() == FetchMode::Browser || upgrade.is_some());
        let rendered_error = rendered_html
            .then(|| rendered_error_notice(&processed.plain_text))
            .flatten();
        let blocked = if has_pdf {
            None
        } else {
            access_restriction_reason(page.status, &page.headers, html.as_bytes()).or_else(|| {
                if invalid_json {
                    Some(if document_kind == "ndjson" {
                        "Invalid NDJSON record"
                    } else {
                        "Invalid JSON document"
                    })
                } else if text_response(&page) {
                    response_block_reason(&page)
                } else if loading_content {
                    Some("content region was still loading after browser rendering")
                } else if rendered_error.is_some() {
                    rendered_error
                } else {
                    block_reason(page.status, html.as_bytes()).filter(|reason| match *reason {
                        crate::model::STRUCTURAL_NO_BODY => {
                            processed.plain_text.trim().is_empty()
                                || processed.markdown.raw.trim().is_empty()
                        }
                        "Near-empty content" => {
                            !has_video_summary || processed.markdown.raw.trim().is_empty()
                        }
                        _ => true,
                    })
                }
            })
        };
        quality.truncated = page.truncated;
        if has_video_summary {
            quality.warnings.push("structured_video_description".into());
        }
        if let Some(warnings) = processed.metadata.get("content_quality.warnings") {
            quality
                .warnings
                .extend(warnings.split(',').map(str::to_owned));
            quality.truncated |= warnings.contains("truncated");
        }
        if quality.input_format != "feed"
            && !is_document
            && let Some(format) = processed.metadata.get("content_quality.input_format")
        {
            quality.input_format = format.clone();
        }
        let requested_region_missing = missing_frame_content
            || (rendered_html
                && (cfg.css_selector.is_some()
                    && quality
                        .warnings
                        .iter()
                        .any(|warning| warning == crate::ContentQuality::CSS_SELECTOR_NO_MATCH)
                    || !cfg.target_elements.is_empty()
                        && quality.warnings.iter().any(|warning| {
                            warning == crate::ContentQuality::TARGET_ELEMENTS_NO_MATCH
                                || warning == crate::ContentQuality::TARGET_ELEMENTS_EMPTY
                        })));
        if requested_region_missing
            && (missing_frame_content || decision.saving_mode == crate::SavingMode::Full)
            && (200..300).contains(&page.status)
            && blocked.is_none()
        {
            record_failure(cfg, FailureCode::ContentRejected);
            let mut result = CrawlResult::failure(
                url,
                if missing_frame_content {
                    "embedded document did not contain usable content after browser rendering"
                } else {
                    "requested selector did not contain usable content after browser rendering"
                },
            );
            result.status_code = Some(page.status);
            result.final_url = page.final_url;
            result.response_headers = page.headers;
            result.fetch_us = fetch_us;
            result.process_us = process_started.elapsed().as_micros();
            result.content_quality = Some(quality);
            crate::restrict_result(&mut result, decision);
            return result;
        }
        if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().extraction = "running".into();
        }
        let mut extraction_error = None;
        let extraction_phase = Phase::start("extraction");
        // Model input uses the complete Markdown. Fit HTML can reach its
        // independent output cap even when the fetched source is intact.
        let model_input_truncated = page.truncated
            || quality.warnings.iter().any(|warning| {
                warning != crate::ContentQuality::FIT_HTML_TRUNCATED
                    && warning.contains("truncated")
            });
        let extracted = if decision.saving_mode != crate::SavingMode::Full || invalid_json {
            None
        } else if cfg.uses_model_input()
            && (!(200..300).contains(&page.status) || blocked.is_some() || model_input_truncated)
        {
            extraction_error = Some("model input requires successful, complete content".into());
            None
        } else {
            match self.extract.extract(&processed, &html, cfg).await {
                Ok(value) => value,
                Err(err) => {
                    extraction_error = Some(err.to_string());
                    None
                }
            }
        };
        extraction_phase.complete(extraction_error.is_none());
        let empty_rendered_content = rendered_html
            && (200..300).contains(&page.status)
            && decision.saving_mode == crate::SavingMode::Full
            && processed.markdown.raw.trim().is_empty()
            && extracted.is_none()
            && page.screenshot.is_none()
            && !has_pdf
            && page.mhtml.is_none()
            && page.js_result.is_none()
            && cfg.actions.is_empty();
        let process_us = process_started.elapsed().as_micros();
        let etag = page.header("etag").map(|s| s.to_string());
        let last_modified = page.header("last-modified").map(|s| s.to_string());
        let fingerprint = header_fingerprint(html.as_bytes());
        if !(200..300).contains(&page.status) {
            record_failure(cfg, FailureCode::HttpStatus);
        } else if blocked.is_some() || empty_rendered_content {
            record_failure(cfg, FailureCode::ContentRejected);
        }
        let content_error = if empty_rendered_content
            && matches!(
                blocked,
                None | Some("Near-empty content" | crate::model::STRUCTURAL_NO_BODY)
            ) {
            // The public Gateway recognizes this reason and gives callers a
            // specific message while preserving the origin status on the page.
            "automatic browser rendering produced no extracted content".into()
        } else if let Some(reason) = blocked {
            format!(
                "response content rejected: {reason}; HTTP {}; final URL {}; decoded response bytes={}",
                page.status,
                page.final_url,
                html.len()
            )
        } else if !(200..300).contains(&page.status) {
            format!(
                "http status {}; final URL {}; decoded response bytes={}; truncated={}",
                page.status,
                page.final_url,
                html.len(),
                page.truncated
            )
        } else {
            String::new()
        };
        let mut result = CrawlResult {
            execution: None,
            policy: Some(decision.clone()),
            content_quality: Some(quality),
            url: url.to_string(),
            final_url: page.final_url,
            html,
            cleaned_html: processed.cleaned_html,
            fit_html: processed.fit_html,
            markdown: if rendered_error.is_some() && blocked.is_some() {
                crate::MarkdownBody::default()
            } else {
                processed.markdown
            },
            links: processed.links,
            media: processed.media,
            metadata: processed.metadata,
            tables: processed.tables,
            extracted,
            success: (200..300).contains(&page.status)
                && (has_pdf || blocked.is_none())
                && !empty_rendered_content,
            status_code: Some(page.status),
            error_message: content_error,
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
            attributes: Vec::new(),
            branding: None,
            product: None,
            summary: None,
            answer: None,
            highlights: Vec::new(),
            javascript_returns: page.action_returns,
            change: None,
            include_raw_html: false,
            include_links: false,
            include_images: false,
        };
        if let Some(error) = extraction_error {
            result.success = false;
            if !result.error_message.is_empty() {
                result.error_message.push_str("; ");
            }
            result
                .error_message
                .push_str(&format!("extraction failed: {error}"));
            if let Some(context) = &cfg.execution {
                let mut report = context.report.lock().unwrap();
                report.extraction = "failed".into();
                if report.error_code.is_none() {
                    report.set_failure(FailureCode::Extraction);
                }
            }
        } else if let Some(context) = &cfg.execution {
            context.report.lock().unwrap().extraction = "succeeded".into();
        }
        if decision.saving_mode != crate::SavingMode::Full {
            self.cache
                .remove(&crate::public::cache_key(&cfg.cache_scope, url))
                .await;
            crate::restrict_result(&mut result, decision);
            return result;
        }
        let source_html = result.html.clone();
        crate::content::decorate_result(&mut result, cfg, &source_html);
        crate::content::lift_llm(&mut result);
        if cfg.zero_data_retention {
            result.html.clear();
            result.cleaned_html.clear();
            result.fit_html.clear();
            result.screenshot = None;
            result.pdf = None;
            result.mhtml = None;
        }
        result
    }
}

async fn screen_initial_public_url(url: &str, cfg: &CrawlerRunConfig) -> Result<(), CrawlError> {
    use crate::public::{DNS_FAILURE_CACHE_TTL, screen_public_url_diagnosed};
    let Err(error) = screen_public_url_diagnosed(url).await else {
        return Ok(());
    };
    if error.failure_code() != FailureCode::Dns
        || error.retry_class() != crate::RetryClass::Transient
        || cfg.remaining_timeout() <= DNS_FAILURE_CACHE_TTL
    {
        return Err(error);
    }
    let Some(context) = &cfg.execution else {
        return Err(error);
    };
    {
        let mut report = context.report.lock().unwrap();
        if report.retries_used >= cfg.max_retries {
            return Err(error);
        }
        report.retries_used += 1;
    }
    // The resolver coalesces callers behind the recently failed lookup.
    crawl4rs_async::sleep(DNS_FAILURE_CACHE_TTL).await;
    screen_public_url_diagnosed(url).await
}

fn configure_browser_recovery(request: &mut FetchRequest, wait_until: crate::WaitUntil) {
    request.recovery_wait_for_text = request.wait_for.is_none();
    request.recovery_scroll = request.recovery_wait_for_text && !request.scan_full_page;
    // The automatic JS-shell recovery needs a loaded DOM. Waiting for all
    // subresources can spend the whole page budget on an already usable page.
    if matches!(wait_until, crate::WaitUntil::Default) {
        request.wait_until = crate::WaitUntil::DomContentLoaded;
        request.recovery_early_capture = request.recovery_wait_for_text
            && request.text_mode
            && request.delay_before_return_html.is_zero();
    }
}

fn recorded_browser_upgrade(cfg: &CrawlerRunConfig) -> Option<BrowserUpgrade> {
    let report = cfg.execution.as_ref()?.report.lock().unwrap();
    match report.upgrade_reason.as_deref()? {
        "javascript_shell" => Some(BrowserUpgrade::JavascriptShell),
        "loading_content" => Some(BrowserUpgrade::LoadingContent),
        "embedded_document" => Some(BrowserUpgrade::EmbeddedDocument),
        "missing_content_selector" => Some(BrowserUpgrade::MissingContentSelector),
        "missing_target_elements" => Some(BrowserUpgrade::MissingTargetElements),
        _ => None,
    }
}

fn network_timeout_error(url: &str, cfg: &CrawlerRunConfig) -> CrawlError {
    let code = if cfg.effective_fetch_mode() == FetchMode::Browser {
        FailureCode::BrowserDeadline
    } else {
        FailureCode::Deadline
    };
    CrawlError::Other(cfg.execution.as_ref().map_or_else(
        || {
            format!(
                "network task deadline exceeded (budget={}ms, URL={url})",
                cfg.page_timeout_ms
            )
        },
        |context| deadline_reason(context, cfg.page_timeout_ms),
    ))
    .diagnosed(code)
}

fn browser_handoff(
    url: &str,
    page: FetchedPage,
    upgrade: BrowserUpgrade,
    started: Instant,
) -> CrawlResult {
    let reason = match upgrade {
        BrowserUpgrade::JavascriptShell => "JavaScript shell requires browser rendering",
        BrowserUpgrade::LoadingContent => "loading content region requires browser rendering",
        BrowserUpgrade::EmbeddedDocument => "embedded document requires browser rendering",
        BrowserUpgrade::MissingContentSelector => {
            "requested content selector requires browser rendering"
        }
        BrowserUpgrade::MissingTargetElements => {
            "requested target elements require browser rendering"
        }
    };
    let mut result = CrawlResult::failure(url, reason);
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

fn host_of(url: &str) -> String {
    Url::parse(url)
        .ok()
        .map(|parsed| parsed.origin().ascii_serialization())
        .unwrap_or_default()
}

const MAX_STATUS_BACKOFF: Duration = Duration::from_secs(8);
const BASE_STATUS_BACKOFF: Duration = Duration::from_millis(200);
const ACCESS_RESTRICTION_COOLDOWN: Duration = Duration::from_secs(30 * 60);

impl HostPace {
    /// Policy probes for robots.txt and the origin's TDM reservation document.
    /// It shares the same origin slot, cooldown and minimum interval as content.
    pub async fn robots_slot(
        &self,
        url: &str,
    ) -> Result<crawl4rs_async::sync::OwnedMutexGuard<Instant>, CrawlError> {
        let key = crate::origin(url)?;
        let gate = self.origin_gate(&key).await?;
        let mut guard = gate.lock_owned().await;
        if self.restriction_wait(&key).is_some() {
            return Err(CrawlError::Other(
                "origin access restriction cooldown".into(),
            ));
        }
        let wait = guard
            .saturating_duration_since(Instant::now())
            .max(self.remaining(&key));
        if wait > Duration::from_secs(10) {
            return Err(CrawlError::OriginWaitDeadline(
                "origin policy wait exceeds robots lookup deadline",
            ));
        }
        crawl4rs_async::sleep(wait).await;
        *guard = if self.regional.get().is_some() {
            Instant::now()
        } else {
            Instant::now() + Duration::from_secs(1)
        };
        Ok(guard)
    }
    pub fn robots_response(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) {
        if let Ok(origin) = crate::origin(url) {
            self.observe_response(&origin, status, headers, body);
        }
    }

    /// Records a policy probe response and publishes its origin-specific cooldown.
    pub async fn robots_response_and_defer(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<(), CrawlError> {
        if let Some(limiter) = self.robots_regional.get()
            && let Ok(origin) = crate::origin(url)
            && crate::page_probe_for_origin(&origin).is_some()
        {
            let remaining = self.observe_response(&origin, status, headers, body);
            if !remaining.is_zero() {
                limiter.defer(&origin, remaining, None).await?;
            }
            return Ok(());
        }
        let lease =
            crate::request_signing::current_request_audit().and_then(|audit| audit.signing_lease());
        self.observe_response_and_defer(url, status, headers, body, lease)
            .await
    }

    pub(crate) async fn observe_response_and_defer(
        &self,
        url: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
        lease: Option<crate::request_signing::SigningLease>,
    ) -> Result<(), CrawlError> {
        let origin = crate::origin(url)?;
        let remaining = self.observe_response(&origin, status, headers, body);
        self.defer_observed(&origin, remaining, lease).await
    }

    fn observe_response(
        &self,
        origin: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Duration {
        if access_restriction_reason(status, headers, body).is_some() {
            self.restrict(origin)
        } else {
            self.observe_retry_status(origin, status, headers)
        }
    }

    pub(crate) fn remaining(&self, host: &str) -> Duration {
        self.cooldown(host).0
    }

    /// Read the wait and its cause from the same origin state.
    pub(crate) fn request_wait(&self, host: &str) -> Result<Duration, CrawlError> {
        let (remaining, restricted) = self.cooldown(host);
        if restricted {
            return Err(CrawlError::AccessRestricted(
                "origin access restriction cooldown".into(),
            ));
        }
        Ok(remaining)
    }

    fn cooldown(&self, host: &str) -> (Duration, bool) {
        let mut guard = self.inner.lock().expect("host pace lock poisoned");
        let now = Instant::now();
        if guard
            .origins
            .get(host)
            .is_some_and(|pace| pace.restricted && pace.until <= now)
        {
            guard.origins.remove(host);
        }
        guard
            .active(host, now)
            .map_or((Duration::ZERO, false), |pace| {
                (pace.until.saturating_duration_since(now), pace.restricted)
            })
    }

    pub(crate) fn same_origin_remaining(&self, origin: &str) -> Duration {
        let guard = self.inner.lock().expect("host pace lock poisoned");
        let now = Instant::now();
        guard.origins.get(origin).map_or(Duration::ZERO, |pace| {
            pace.until.saturating_duration_since(now)
        })
    }

    pub(crate) fn observe_retry_status(
        &self,
        host: &str,
        status: u16,
        headers: &[(String, String)],
    ) -> Duration {
        if retryable_http_status(status) {
            let delay = retry_after_delay(headers, std::time::SystemTime::now());
            if matches!(status, 429 | 503) || delay.is_some() {
                return self.press(host, delay);
            }
        }
        self.same_origin_remaining(host)
    }

    fn press(&self, host: &str, explicit_delay: Option<Duration>) -> Duration {
        if host.is_empty() {
            return Duration::ZERO;
        }
        let mut guard = self.inner.lock().expect("host pace lock poisoned");
        let now = Instant::now();
        guard
            .update(host, now, |previous| {
                let delay = explicit_delay.unwrap_or_else(|| {
                    let previous = previous.filter(|pace| !pace.restricted || pace.until > now);
                    status_backoff(previous.map_or(Duration::ZERO, |pace| pace.delay))
                });
                let until = now
                    .checked_add(delay)
                    .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 86400));
                if let Some(pace) = previous.filter(|pace| pace.until > now && pace.until >= until)
                {
                    return pace;
                }
                HostDelay {
                    delay,
                    until,
                    restricted: previous.is_some_and(|pace| pace.until > now && pace.restricted),
                }
            })
            .saturating_duration_since(now)
    }

    /// A challenge or access-denial is a publisher decision, not a transient error.
    pub(crate) fn restrict(&self, host: &str) -> Duration {
        if host.is_empty() {
            return Duration::ZERO;
        }
        let mut guard = self.inner.lock().expect("host pace lock poisoned");
        let now = Instant::now();
        guard
            .update(host, now, |previous| {
                let until = now + ACCESS_RESTRICTION_COOLDOWN;
                HostDelay {
                    delay: ACCESS_RESTRICTION_COOLDOWN,
                    until: previous.map_or(until, |pace| until.max(pace.until)),
                    restricted: true,
                }
            })
            .saturating_duration_since(now)
    }

    /// Returns the remaining cooldown without sleeping so the caller can stop
    /// the crawl immediately and avoid any additional request to that host.
    pub(crate) fn restriction_wait(&self, host: &str) -> Option<Duration> {
        let (remaining, restricted) = self.cooldown(host);
        restricted.then_some(remaining)
    }

    pub(crate) fn ease(&self, host: &str) {
        if host.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().expect("host pace lock poisoned");
        let Some(pace) = guard.origins.get_mut(host) else {
            return;
        };
        if pace.until > Instant::now() {
            return;
        }
        let delay = eased(pace.delay);
        if delay.is_zero() {
            guard.origins.remove(host);
        } else {
            pace.delay = delay;
            pace.until = Instant::now();
        }
    }
}

fn retryable_http_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

fn status_backoff(previous: Duration) -> Duration {
    let base = if previous.is_zero() {
        BASE_STATUS_BACKOFF
    } else {
        previous.saturating_mul(2)
    };
    jitter(base).clamp(Duration::from_millis(50), MAX_STATUS_BACKOFF)
}

fn eased(previous: Duration) -> Duration {
    let next = previous.mul_f64(0.75);
    if next < Duration::from_millis(50) {
        Duration::ZERO
    } else {
        next
    }
}

fn jitter(base: Duration) -> Duration {
    let nanos = base.as_nanos();
    if nanos == 0 {
        return Duration::ZERO;
    }
    let span = nanos / 4;
    let tick = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() as u128)
        .unwrap_or(0);
    let delta = if span == 0 { 0 } else { tick % (span * 2) };
    let low = nanos.saturating_sub(span);
    Duration::from_nanos(u64::try_from(low + delta).unwrap_or(u64::MAX)).min(MAX_STATUS_BACKOFF)
}

fn retry_after_delay(headers: &[(String, String)], now: std::time::SystemTime) -> Option<Duration> {
    let value = header_value(headers, "retry-after")?.trim();
    if value.is_empty() {
        return None;
    }
    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let when = http_date(value)?;
    Some(when.duration_since(now).unwrap_or(Duration::ZERO))
}

/// IMF-fixdate, the form `Retry-After` uses for an absolute time.
fn http_date(value: &str) -> Option<std::time::SystemTime> {
    let rest = value.split_once(',')?.1.trim();
    let mut parts = rest.split_whitespace();
    let day: u32 = parts.next()?.parse().ok()?;
    let month = month_index(parts.next()?)?;
    let year: i32 = parts.next()?.parse().ok()?;
    let time = parts.next()?;
    let zone = parts.next()?;
    if !zone.eq_ignore_ascii_case("GMT") && !zone.eq_ignore_ascii_case("UTC") {
        return None;
    }
    let mut clock = time.split(':');
    let hour: u32 = clock.next()?.parse().ok()?;
    let minute: u32 = clock.next()?.parse().ok()?;
    let second: u32 = clock.next()?.parse().ok()?;
    if hour > 23 || minute > 59 || second > 60 || day == 0 || day > 31 {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let secs = days * 86_400 + i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second);
    if secs < 0 {
        return None;
    }
    Some(std::time::UNIX_EPOCH + Duration::from_secs(secs as u64))
}

fn month_index(name: &str) -> Option<u32> {
    Some(match name.to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    })
}

/// Howard Hinnant's `days_from_civil`, days since 1970-01-01.
fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) {
        return None;
    }
    let y = year as i64 - i64::from(month <= 2);
    let m = month as i64;
    let d = day as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(value) =
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
        {
            out.push(value);
            i += 3;
            continue;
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

/// Decode once at the pipeline boundary. BOM overrides conflicting declarations.
pub fn decode_page(page: &FetchedPage) -> (String, crate::ContentQuality) {
    let content_type = page.header("content-type").unwrap_or("");
    let json_format = crate::json_media_format(content_type);
    let json = json_format.is_some();
    let http = (!json)
        .then(|| charset_from_content_type(content_type))
        .flatten();
    let meta = (!json).then(|| meta_charset(&page.body)).flatten();
    let (encoding, source) = if let Some((enc, _)) = encoding_rs::Encoding::for_bom(&page.body) {
        (enc, "bom")
    } else if let Some(enc) = http.and_then(|v| encoding_rs::Encoding::for_label(v.as_bytes())) {
        (enc, "http")
    } else if let Some(enc) = meta
        .as_deref()
        .and_then(|v| encoding_rs::Encoding::for_label(v.as_bytes()))
    {
        (enc, "meta")
    } else if json || std::str::from_utf8(&page.body).is_ok() {
        (encoding_rs::UTF_8, "utf8")
    } else {
        let mut detector = chardetng::EncodingDetector::new(chardetng::Iso2022JpDetection::Deny);
        detector.feed(&page.body, true);
        (
            detector.guess(None, chardetng::Utf8Detection::Allow),
            "detected",
        )
    };
    let (text, _, errors) = encoding.decode(&page.body);
    let mut warnings = Vec::new();
    if http.is_some_and(|v| encoding_rs::Encoding::for_label(v.as_bytes()).is_none()) {
        warnings.push("unknown_http_charset".into());
    }
    if errors {
        warnings.push("decoding_replacement".into());
    }
    let quality = crate::ContentQuality {
        input_format: json_format.unwrap_or("html").into(),
        encoding: encoding.name().into(),
        encoding_source: source.into(),
        decoding_errors: errors,
        replacement_characters: text.chars().filter(|c| *c == '\u{fffd}').count(),
        warnings,
        ..Default::default()
    };
    (text.into_owned(), quality)
}

pub fn decode_bytes(body: &[u8], charset: Option<&str>) -> String {
    let mut page = FetchedPage {
        body: body.to_vec(),
        ..Default::default()
    };
    if let Some(charset) = charset {
        page.headers.push((
            "content-type".into(),
            format!("text/html; charset={charset}"),
        ));
    }
    decode_page(&page).0
}

fn charset_from_content_type(value: &str) -> Option<&str> {
    value.split(';').find_map(|part| {
        let part = part.trim();
        let (k, v) = part.split_once('=')?;
        if k.trim().eq_ignore_ascii_case("charset") {
            Some(v.trim().trim_matches(['"', '\'']))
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[tokio::test]
    async fn cooldown_saturation_preserves_local_waits_and_defers_only_the_responding_origin() {
        use crate::traits::{MAX_ORIGIN_COOLDOWNS, OriginCooldowns};

        #[derive(Default)]
        struct Budget(std::sync::Mutex<Vec<(String, Duration)>>);

        #[async_trait::async_trait]
        impl crate::OriginLimiter for Budget {
            async fn acquire(
                &self,
                _: &str,
                _: Duration,
                _: Option<crate::request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                Ok(())
            }
            async fn defer(
                &self,
                origin: &str,
                delay: Duration,
                _: Option<crate::request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                self.0.lock().unwrap().push((origin.into(), delay));
                Ok(())
            }
        }

        let pace = HostPace::new();
        let budget = Arc::new(Budget::default());
        pace.set_regional_limiter(budget.clone()).unwrap();
        let resident_until = Instant::now() + Duration::from_secs(60);
        {
            let mut store = pace.inner.lock().unwrap();
            for index in 0..MAX_ORIGIN_COOLDOWNS {
                store.origins.insert(
                    format!("https://resident{index}.test"),
                    HostDelay {
                        delay: Duration::from_secs(60),
                        until: resident_until,
                        restricted: false,
                    },
                );
            }
        }

        let spill = "https://spill.test";
        let bucket = OriginCooldowns::overflow_bucket(spill);
        let related = (0..)
            .map(|index| format!("https://candidate{index}.test"))
            .find(|host| OriginCooldowns::overflow_bucket(host) == bucket)
            .unwrap();
        pace.robots_response_and_defer(spill, 503, &[("Retry-After".into(), "3600".into())], b"")
            .await
            .unwrap();
        assert!(pace.remaining(&related) > Duration::from_secs(3_590));
        assert!(pace.remaining("https://resident0.test") <= Duration::from_secs(60));
        pace.robots_response_and_defer(&related, 200, &[], b"")
            .await
            .unwrap();
        pace.robots_response_and_defer(&related, 503, &[("Retry-After".into(), "2".into())], b"")
            .await
            .unwrap();
        assert!(pace.remaining(&related) > Duration::from_secs(3_590));
        assert_eq!(
            budget.0.lock().unwrap().as_slice(),
            &[
                (spill.into(), Duration::from_secs(3600)),
                (related.clone(), Duration::from_secs(2))
            ]
        );

        pace.restrict(&related);
        assert!(pace.restriction_wait(spill).unwrap() > Duration::from_secs(3_590));
        pace.inner
            .lock()
            .unwrap()
            .origins
            .get_mut("https://resident0.test")
            .unwrap()
            .until = Instant::now();
        let newcomer = (0..)
            .map(|index| format!("https://fresh{index}.test"))
            .find(|host| OriginCooldowns::overflow_bucket(host) != bucket)
            .unwrap();
        pace.observe_retry_status(&newcomer, 503, &[("Retry-After".into(), "4".into())]);
        let store = pace.inner.lock().unwrap();
        assert_eq!(store.origins.len(), MAX_ORIGIN_COOLDOWNS);
        assert!(store.origins.contains_key(&newcomer));
        assert!(!store.origins.contains_key(&related));
    }

    #[tokio::test]
    async fn origin_gate_capacity_reclaims_only_idle_slots_with_no_wait() {
        let pace = HostPace::new();
        let paced_until = Instant::now() + Duration::from_secs(60);
        for index in 0..crate::traits::MAX_ORIGIN_GATES - 1 {
            let origin = format!("https://origin{index}.test");
            *pace.origin_gate(&origin).await.unwrap().lock().await = paced_until;
        }
        let key = "https://active.test";
        let gate = pace.origin_gate(key).await.unwrap();
        let held = Arc::clone(&gate).lock_owned().await;
        drop(gate);
        let error = pace.robots_slot("https://unseen.test/").await.unwrap_err();
        assert_eq!(error.failure_code(), FailureCode::OriginBudgetUnavailable);

        let waiting = pace.origin_gate(key).await.unwrap();
        assert!(waiting.try_lock().is_err());
        assert!(matches!(
            pace.origin_gate("https://unseen.test").await,
            Err(CrawlError::OriginBudgetUnavailable)
        ));
        drop(held);
        assert!(matches!(
            pace.origin_gate("https://unseen.test").await,
            Err(CrawlError::OriginBudgetUnavailable)
        ));
        drop(waiting);

        assert!(pace.origin_gate("https://unseen.test").await.is_ok());
        assert_eq!(
            *pace
                .origin_gate("https://origin0.test")
                .await
                .unwrap()
                .lock()
                .await,
            paced_until
        );
    }

    #[tokio::test]
    async fn regional_mode_removes_only_the_legacy_fixed_gap() {
        struct Budget;
        #[async_trait::async_trait]
        impl crate::OriginLimiter for Budget {
            async fn acquire(
                &self,
                _: &str,
                _: Duration,
                _: Option<crate::request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                Ok(())
            }
            async fn defer(
                &self,
                _: &str,
                _: Duration,
                _: Option<crate::request_signing::SigningLease>,
            ) -> Result<(), CrawlError> {
                Ok(())
            }
        }
        let legacy = HostPace::new();
        drop(legacy.robots_slot("https://example.test/").await.unwrap());
        let before = crawl4rs_async::Instant::now();
        drop(legacy.robots_slot("https://example.test/").await.unwrap());
        assert!(before.elapsed() >= Duration::from_secs(1));
        let regional = HostPace::new();
        regional.set_regional_limiter(Arc::new(Budget)).unwrap();
        let before = crawl4rs_async::Instant::now();
        drop(regional.robots_slot("https://example.test/").await.unwrap());
        drop(regional.robots_slot("https://example.test/").await.unwrap());
        // Orchestration Instant is wall-clock (std); regional mode must not sleep.
        assert!(before.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn retry_after_seconds_and_http_date_are_not_shortened() {
        let seconds = vec![("Retry-After".into(), "2".into())];
        assert_eq!(
            retry_after_delay(&seconds, UNIX_EPOCH),
            Some(Duration::from_secs(2))
        );
        let huge = vec![("Retry-After".into(), "120".into())];
        assert_eq!(
            retry_after_delay(&huge, UNIX_EPOCH),
            Some(Duration::from_secs(120))
        );
        assert_eq!(
            retry_after_delay(&[("Retry-After".into(), "172800".into())], UNIX_EPOCH),
            Some(Duration::from_secs(172800))
        );
        assert_eq!(
            retry_after_delay(
                &[("Retry-After".into(), "18446744073709551616".into())],
                UNIX_EPOCH
            ),
            Some(Duration::from_secs(u64::MAX))
        );
        let date = vec![("Retry-After".into(), "Sun, 06 Nov 1994 08:49:37 GMT".into())];
        let stamp = http_date("Sun, 06 Nov 1994 08:49:37 GMT").unwrap();
        assert_eq!(
            stamp.duration_since(UNIX_EPOCH).unwrap(),
            Duration::from_secs(784_111_777)
        );
        assert_eq!(retry_after_delay(&date, stamp), Some(Duration::ZERO));
        let earlier = stamp - Duration::from_secs(3);
        assert_eq!(
            retry_after_delay(&date, earlier),
            Some(Duration::from_secs(3))
        );
    }

    #[test]
    fn late_responses_preserve_active_publisher_cooldowns() {
        let pace = HostPace::new();
        let host = "https://example.test";
        pace.observe_retry_status(host, 503, &[("Retry-After".into(), "3600".into())]);
        pace.observe_retry_status(host, 502, &[("Retry-After".into(), "0".into())]);
        pace.ease(host);
        assert!(pace.remaining(host) > Duration::from_secs(3590));
        pace.restrict(host);
        pace.observe_retry_status(host, 503, &[]);
        pace.ease(host);
        assert!(pace.restriction_wait(host).unwrap() > Duration::from_secs(3590));
    }

    #[test]
    fn backoff_grows_then_eases_without_a_base_delay() {
        let first = status_backoff(Duration::ZERO);
        assert!(first >= Duration::from_millis(150), "{first:?}");
        assert!(first <= Duration::from_millis(250), "{first:?}");
        let grown = status_backoff(Duration::from_secs(5));
        assert!(grown <= Duration::from_secs(8), "{grown:?}");
        assert!(grown >= Duration::from_secs(5), "{grown:?}");
        assert!(eased(Duration::from_millis(200)) < Duration::from_millis(200));
        assert_eq!(eased(Duration::from_millis(40)), Duration::ZERO);
    }

    #[test]
    fn unlabeled_legacy_bytes_are_decoded() {
        let (bytes, _, _) = encoding_rs::GBK.encode("你好世界");
        assert!(std::str::from_utf8(&bytes).is_err());
        assert_eq!(decode_bytes(&bytes, None), "你好世界");
        assert_eq!(decode_bytes("你好世界".as_bytes(), None), "你好世界");
        let labeled = decode_bytes(&bytes, Some("gbk"));
        assert_eq!(labeled, "你好世界");
    }

    #[test]
    fn missing_document_headers_are_filled() {
        let added = crate::document_request_headers(&[]);
        assert_eq!(added.len(), 3);
        let custom =
            crate::document_request_headers(&[("Accept".into(), "application/json".into())]);
        assert!(custom.iter().all(|(name, _)| *name != "accept"));
        assert!(custom.iter().any(|(name, _)| *name == "accept-language"));
    }
}

#[cfg(test)]
mod quality_tests {
    use super::*;
    #[test]
    fn encodings_and_precedence() {
        for (encoding, text) in [
            (encoding_rs::GB18030, "中文测试"),
            (encoding_rs::BIG5, "繁體中文"),
            (encoding_rs::SHIFT_JIS, "日本語テスト"),
        ] {
            let (bytes, _, errors) = encoding.encode(text);
            assert!(!errors);
            let page = FetchedPage {
                body: bytes.into_owned(),
                headers: vec![(
                    "content-type".into(),
                    format!("text/html; charset={}", encoding.name()),
                )],
                ..Default::default()
            };
            let (decoded, quality) = decode_page(&page);
            assert_eq!(decoded, text);
            assert_eq!(quality.encoding_source, "http");
            assert!(!quality.decoding_errors);
        }
        let text = "中文 e\u{301} 👨‍👩‍👧 مرحبا";
        let mut bytes = vec![0xff, 0xfe];
        for unit in text.encode_utf16() {
            bytes.extend_from_slice(&unit.to_le_bytes());
        }
        let (decoded, q) = decode_page(&FetchedPage {
            body: bytes,
            headers: vec![("content-type".into(), "text/html; charset=gbk".into())],
            ..Default::default()
        });
        assert_eq!(decoded, text);
        assert_eq!(q.encoding_source, "bom");
        let (decoded, q) = decode_page(&FetchedPage {
            body: vec![b'a', 0xff],
            headers: vec![("content-type".into(), "text/html; charset=utf-8".into())],
            ..Default::default()
        });
        assert_eq!(decoded, "a�");
        assert!(q.decoding_errors);
        assert_eq!(q.replacement_characters, 1);
        assert_eq!(
            meta_charset(b"<script>charset=gbk</script><meta charset = 'UTF-8'>").as_deref(),
            Some("UTF-8")
        );
    }
    #[test]
    fn old_cache_and_public_document_compatibility() {
        let mut value =
            serde_json::to_value(CrawlResult::failure("https://e.test", "error")).unwrap();
        value.as_object_mut().unwrap().remove("content_quality");
        let mut result: CrawlResult = serde_json::from_value(value).unwrap();
        assert!(result.content_quality.is_none());
        result.content_quality = Some(crate::ContentQuality {
            encoding: "UTF-8".into(),
            ..Default::default()
        });
        let doc = crate::PageDocument::from_result(&result, vec![]);
        assert_eq!(
            serde_json::to_value(doc).unwrap()["content_quality"]["encoding"],
            "UTF-8"
        );
    }
}

// Recognize short, error-led documents with recovery instructions. An isolated
// phrase elsewhere on a normal page is insufficient evidence.
fn rendered_error_notice(text: &str) -> Option<&'static str> {
    let text = text.trim();
    if text.len() > 1024 {
        return None;
    }
    let text = text.to_ascii_lowercase().replace('’', "'");
    if (text.starts_with("your browser is not supported")
        || text.starts_with("your browser isn't supported")
        || text.starts_with("your current browser isn't compatible")
        || text.starts_with("your current browser is not compatible"))
        && (text.contains("download") || text.contains("switch to") || text.contains("upgrade"))
    {
        return Some("browser compatibility notice remained after rendering");
    }
    let lead = text
        .strip_prefix("sorry!")
        .or_else(|| text.strip_prefix("sorry,"))
        .unwrap_or(&text)
        .trim_start();
    ((lead.starts_with("something went wrong")
        || lead.starts_with("the page failed to load")
        || lead.starts_with("this page could not load"))
        && (text.contains("try again")
            || text.contains("reload")
            || (text.contains("network connection") && text.contains("browser"))))
    .then_some("page load error remained after browser rendering")
}

/// Text documents have no HTML shell; explicit restrictions still take precedence.
fn text_response(page: &FetchedPage) -> bool {
    let content_type = page.header("content-type").unwrap_or("");
    crate::json_media_format(content_type).is_some()
        || content_type
            .split(';')
            .next()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/plain"))
        || crate::is_markdown_input(
            content_type,
            &page.final_url,
            &String::from_utf8_lossy(&page.body),
        )
}
fn response_block_reason(page: &FetchedPage) -> Option<&'static str> {
    if let Some(reason) = access_restriction_reason(page.status, &page.headers, &page.body) {
        return Some(reason);
    }
    if text_response(page) {
        if !(200..400).contains(&page.status) {
            return Some("HTTP error response");
        }
        if page.body.iter().all(u8::is_ascii_whitespace) {
            return Some("Near-empty content");
        }
        return None;
    }
    block_reason(page.status, &page.body)
}
