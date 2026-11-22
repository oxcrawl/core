//! Composition root. Policy-controlled HTTP uses single-round-trip io_uring requests.
//! Browser fetches use the Chromium pool. `arun` on the pipeline stays single-page;
//! deep and adaptive crawls live in the scheduler.

use async_trait::async_trait;
use crawl4rs_extract::StrategyExtractor;
use crawl4rs_fetch_browser::{BrowserFetcher, BrowserPool, CdpFactory};
pub use crawl4rs_fetch_uring::{UringEngine, probe_browser_startup};
use crawl4rs_html::HtmlProcessor;
use crawl4rs_observe::AdaptiveMemory;
use crawl4rs_schedule::{RobotsCache, TokenLimiter, adaptive_crawl, deep_crawl};

mod aws_http;
mod document;
mod native_credentials;
pub use native_credentials::{NativeS3Credentials, refresh_native_s3_credentials};
mod kms_signing;
mod llm;
#[cfg(test)]
#[path = "../tests/support/signed_wire.rs"]
mod signed_wire_tests;
mod signing;
pub use llm::{LlmSettings, OpenAiLlm, llm_from_env};
/// Dedicated broker entrypoint. Credentials and KMS transport remain owned by the ring engine.
pub fn configured_kms_signer(
    engine: Arc<UringEngine>,
) -> std::io::Result<Arc<dyn request_signing::RequestSigner>> {
    kms_signing::from_env(engine)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "broker requires KMS signing configuration",
        )
    })
}
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc::{self, Sender};

pub use crawl4rs_core::*;
pub use crawl4rs_observe::{initialize_memory_monitor, memory_pressure, try_load_probe};
pub use crawl4rs_schedule::seed_sitemaps;

pub struct Options {
    /// Trusted signer provider; signed requests additionally require a durable audit scope.
    pub request_signer: Option<Arc<dyn request_signing::RequestSigner>>,
    /// Production regional workers require signing; local library users can opt out.
    pub require_request_signing: bool,
    pub shards: usize,
    pub sqpoll: bool,
    /// Compatibility field; production does not use local page caching.
    pub cache_dir: PathBuf,
    pub per_host_rps: f64,
    pub max_in_flight: usize,
    pub browser: BrowserConfig,
    /// HTTP workers leave this false so JavaScript shells are queued, not rendered here.
    pub local_browser: bool,
}

impl Default for Options {
    fn default() -> Self {
        let shards = std::thread::available_parallelism()
            .map(|n| n.get().min(8))
            .unwrap_or(2);
        Self {
            request_signer: None,
            require_request_signing: false,
            shards,
            sqpoll: std::env::var("CRAWL4RS_SQPOLL").ok().as_deref() == Some("1"),
            cache_dir: PathBuf::from(".crawl4rs"),
            per_host_rps: std::env::var("OXCRAWL_RPS")
                .or_else(|_| std::env::var("CRAWL4RS_RPS"))
                .ok()
                .and_then(|value| value.parse().ok())
                // A single request per second is a conservative default for
                // unsolicited crawling. Publisher directives can slow this
                // down further, but never speed it up.
                .unwrap_or(1.0),
            max_in_flight: std::env::var("CRAWL4RS_MAX_IN_FLIGHT")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|n| *n >= 1)
                .unwrap_or(64),
            browser: BrowserConfig::default(),
            local_browser: true,
        }
    }
}

pub struct Crawler {
    request_signer: Option<Arc<dyn request_signing::RequestSigner>>,
    pipeline: Pipeline,
    io: Option<Arc<UringEngine>>,
    browser_pool: Option<Arc<BrowserPool>>,
}

impl Crawler {
    pub fn from_pipeline(pipeline: Pipeline) -> Self {
        Self {
            request_signer: None,
            pipeline,
            browser_pool: None,
            io: None,
        }
    }

    /// Admit replicas do not open sockets or browsers. Calling `arun` fails the page.
    pub fn idle() -> Self {
        let fetch: Arc<dyn Fetcher> = Arc::new(IdleFetch);
        Self {
            request_signer: None,
            pipeline: Pipeline {
                approved_sources: None,
                site_policies: Arc::new(Vec::new()),
                http: fetch.clone(),
                browser: fetch,
                cache: Arc::new(NullCache),
                robots: Arc::new(AllowAllRobots),
                process: Arc::new(IdleProcess),
                extract: Arc::new(StrategyExtractor::new(Arc::new(DisabledLlm))),
                limiter: Arc::new(NoLimit),
                memory: Arc::new(NoMemoryGate),
                browser_config: BrowserConfig::default(),
                default_user_agent: default_user_agent(),
                hooks: Arc::new(NoHooks),
                proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                local_browser: false,
                host_pace: HostPace::new(),
            },
            browser_pool: None,
            io: None,
        }
    }

    pub fn idle_for_admission() -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        let mut crawler = Self::idle();
        crawler.pipeline.approved_sources = approved_sources;
        if crawler.pipeline.approved_sources.is_some() {
            crawler.pipeline.site_policies = Arc::new(site_policies_from_env()?);
        }
        Ok(crawler)
    }

    pub fn bootstrap(opts: Options) -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        let mut engine = UringEngine::spawn(opts.shards, opts.sqpoll)?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine), approved_sources)
    }

    pub async fn bootstrap_async(opts: Options) -> std::io::Result<Self> {
        let approved_sources = approved_sources_from_env()?;
        initialize_memory_monitor().await?;
        let mut engine = UringEngine::start(opts.shards, opts.sqpoll).await?;
        engine.set_capacity(opts.max_in_flight)?;
        Self::compose(opts, Arc::new(engine), approved_sources)
    }

    fn compose(
        mut opts: Options,
        engine: Arc<UringEngine>,
        approved_sources: Option<Arc<ApprovedSources>>,
    ) -> std::io::Result<Self> {
        crawl4rs_core::initialize_cpu()?;
        crawl4rs_observe::start_memory_monitor()?;
        if opts.request_signer.is_none() {
            opts.request_signer = kms_signing::from_env(engine.clone())?;
            if opts.request_signer.is_none() {
                opts.request_signer = signing::from_env(engine.clone())?;
            }
        }
        let signing_required = match std::env::var("OXCRAWL_REQUEST_SIGNING_REQUIRED") {
            Ok(value) if value == "1" => true,
            Ok(value) if value == "0" => false,
            Err(std::env::VarError::NotPresent) => false,
            _ => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "OXCRAWL_REQUEST_SIGNING_REQUIRED must be 0 or 1",
                ));
            }
        };
        if (signing_required || opts.require_request_signing) && opts.request_signer.is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "request signing is required but no trusted signer provider was configured",
            ));
        }
        opts.browser.signed_transport = opts.request_signer.is_some();
        let internal_http: Arc<dyn Fetcher> = engine.clone();
        let host_pace = HostPace::new();
        let http: Arc<dyn Fetcher> = match &opts.request_signer {
            Some(signer) => Arc::new(SigningFetch {
                host_pace: host_pace.clone(),
                inner: engine.clone(),
                signer: signer.clone(),
            }),
            None => engine.clone(),
        };
        let (browser, browser_pool): (Arc<dyn Fetcher>, Option<Arc<BrowserPool>>) =
            if opts.local_browser {
                crawl4rs_fetch_uring::probe_browser_startup()?;
                let pool = BrowserPool::new(Arc::new(CdpFactory));
                (Arc::new(BrowserFetcher::new(Arc::clone(&pool))), Some(pool))
            } else {
                (Arc::new(IdleFetch), None)
            };
        let browser: Arc<dyn Fetcher> = match &opts.request_signer {
            Some(signer) => Arc::new(SigningFetch {
                host_pace: host_pace.clone(),
                inner: browser,
                signer: signer.clone(),
            }),
            None => browser,
        };
        let cache = NullCache;
        for name in [
            "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES",
            "CRAWL4RS_ROBOTS_AUTHORIZED_URL_PREFIXES",
        ] {
            if std::env::var_os(name).is_some() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "{name} is no longer supported; ask the publisher to update robots.txt or provide an authorized API"
                    ),
                ));
            }
        }
        let site_policies = site_policies_from_env()?;
        let robots = RobotsCache::new(http.clone(), opts.browser.user_agent.clone())
            .with_coordinator(host_pace.clone())
            .with_approved_sources(approved_sources.clone());
        let extract = if approved_sources.is_some() {
            StrategyExtractor::new(Arc::new(DisabledLlm))
        } else {
            let llm = llm_from_env(internal_http.clone());
            StrategyExtractor::new(llm)
                .with_document_parser(document::parser_from_env(internal_http)?)
        };
        let pipeline = Pipeline {
            approved_sources,
            site_policies: Arc::new(site_policies),
            http,
            browser,
            cache: Arc::new(cache),
            robots: Arc::new(robots),
            process: Arc::new(HtmlProcessor),
            extract: Arc::new(extract),
            limiter: Arc::new(TokenLimiter::new(
                opts.per_host_rps,
                opts.per_host_rps.max(1.0),
            )),
            memory: AdaptiveMemory::new(1, opts.max_in_flight),
            browser_config: opts.browser.clone(),
            default_user_agent: opts.browser.user_agent,
            hooks: Arc::new(NoHooks),
            proxy_cursor: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            local_browser: opts.local_browser,
            host_pace,
        };
        Ok(Self {
            request_signer: opts.request_signer,
            pipeline,
            browser_pool,
            io: Some(engine),
        })
    }

    /// Launch the resident Chromium before the browser worker takes work.
    pub async fn warm_browser(&self) -> Result<(), CrawlError> {
        let Some(pool) = &self.browser_pool else {
            return Err(CrawlError::fetch("browser pool is not configured"));
        };
        pool.warm(&self.pipeline.browser_config).await
    }

    pub fn io_ready(&self) -> bool {
        self.io.as_ref().is_none_or(|engine| engine.load().running)
    }

    pub fn io_report(&self) -> serde_json::Value {
        match &self.io {
            Some(engine) => {
                serde_json::json!({"scope": "fetch transport", "capabilities": engine.capabilities(), "load": engine.load(), "request_signing": self.signing_key_document()})
            }
            None => serde_json::json!({"scope": "fetch transport", "configured": false}),
        }
    }

    /// Current public key only. Operators must retain historical versions independently.
    pub fn signing_key_document(&self) -> Option<serde_json::Value> {
        use base64::Engine;
        self.request_signer.as_ref().map(|signer| serde_json::json!({
            "profile": "oxcrawl-request-v1", "identity": signer.identity(),
            "http_signature_algorithm": "ed25519",
            "keys": [{"kty":"OKP", "crv":"Ed25519", "kid":signer.key_id(), "use":"sig",
                "x":base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signer.public_key())}]
        }))
    }

    pub async fn signing_directory(&self) -> Result<(String, Vec<(String, String)>), CrawlError> {
        let signer = self
            .request_signer
            .as_ref()
            .ok_or_else(|| CrawlError::fetch("signing unavailable"))?;
        let created = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CrawlError::fetch("invalid signing clock"))?
            .as_secs();
        type DirectoryCache = Option<(String, u64, (String, Vec<(String, String)>))>;
        static CACHE: std::sync::OnceLock<tokio::sync::Mutex<DirectoryCache>> =
            std::sync::OnceLock::new();
        let cache_key = format!("{}:{:?}", signer.identity(), signer.public_key());
        // One bounded metadata signature in flight; concurrent directory lookups share it.
        let mut cache = CACHE
            .get_or_init(|| tokio::sync::Mutex::new(None))
            .lock()
            .await;
        if let Some((key, until, value)) = &*cache {
            if *key == cache_key && *until > created {
                return Ok(value.clone());
            }
        }

        let identity = signer.identity().to_string();
        let key = signer.public_key().to_vec();
        let (body, base, params) = crawl4rs_core::run_cpu(move || {
            let body = crawl4rs_core::web_bot_auth::directory_body(&key)?;
            let (base, params) =
                crawl4rs_core::web_bot_auth::directory_base(&identity, &key, created)?;
            Ok::<_, CrawlError>((body, base, params))
        })
        .await?;
        let signature = signer.sign_directory(base.as_bytes().to_vec()).await?;
        let public = signer.public_key().to_vec();
        let (signature, digest) = crawl4rs_core::run_cpu(move || {
            use base64::Engine;
            crawl4rs_core::request_signing::verify_raw_signature(
                &public,
                base.as_bytes(),
                &signature,
            )?;
            let digest = base
                .lines()
                .nth(1)
                .and_then(|l| l.strip_prefix("\"content-digest\": "))
                .ok_or_else(|| CrawlError::fetch("invalid directory digest"))?
                .to_string();
            Ok::<_, CrawlError>((
                base64::engine::general_purpose::STANDARD.encode(signature),
                digest,
            ))
        })
        .await?;
        let result = (
            body,
            vec![
                ("signature-input".into(), format!("keys={params}")),
                ("signature".into(), format!("keys=:{signature}:")),
                ("content-digest".into(), digest),
            ],
        );
        *cache = Some((cache_key, created.saturating_add(30), result.clone()));
        Ok(result)
    }

    /// Internal parser/LLM RPCs are not crawl traffic and must not consume crawl signatures.
    pub fn auxiliary_fetcher(&self) -> Arc<dyn Fetcher> {
        match &self.io {
            Some(engine) => engine.clone(),
            None => self.pipeline.http.clone(),
        }
    }

    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

    /// Crawls a page or a publisher-provided RSS/Atom feed URL.
    ///
    /// Feed endpoints use the same host pacing as HTML pages and obey robots.txt.
    /// A trusted operator may explicitly authorize URL prefixes through
    /// `OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES`; per-crawl `host_rps` can lower
    /// the request rate without exceeding the crawler's configured maximum.
    /// Detected access challenges are returned as failures rather than retried
    /// through browser rendering or an alternate HTTP fingerprint.
    pub async fn arun(&self, url: &str, cfg: CrawlerRunConfig) -> Vec<crawl4rs_core::CrawlResult> {
        if let Err(error) = cfg.validate() {
            return vec![CrawlResult::failure(url, error)];
        }
        if cfg.adaptive.is_some() {
            return adaptive_crawl(&self.pipeline, url, cfg).await;
        }
        if cfg.deep.is_some() {
            return deep_crawl(&self.pipeline, url, cfg, None).await;
        }
        vec![self.pipeline.arun(url, &cfg).await]
    }

    pub async fn arun_many(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> Vec<crawl4rs_core::CrawlResult> {
        self.pipeline.arun_many(urls, &cfg).await
    }

    /// Completion order. The server uses this when `config.stream` is set.
    pub fn arun_many_stream(
        &self,
        urls: &[String],
        cfg: CrawlerRunConfig,
    ) -> mpsc::Receiver<crawl4rs_core::CrawlResult> {
        let configs = if cfg.configs.is_empty() {
            vec![cfg]
        } else {
            cfg.configs.clone()
        };
        let bound = configs
            .first()
            .map(|item| item.semaphore_count.max(1))
            .unwrap_or(1);
        let mut indexed = self.pipeline.spawn_matched(urls, &configs);
        let (tx, rx) = mpsc::channel(bound);
        tokio::spawn(async move {
            while let Some((_idx, result)) = indexed.recv().await {
                if tx.send(result).await.is_err() {
                    break;
                }
            }
        });
        rx
    }

    pub async fn crawl_stream(
        &self,
        url: &str,
        cfg: CrawlerRunConfig,
        tx: Sender<crawl4rs_core::CrawlResult>,
    ) {
        if cfg.deep.is_some() {
            let _ = deep_crawl(&self.pipeline, url, cfg, Some(tx)).await;
            return;
        }
        if cfg.adaptive.is_some() {
            for result in self.arun(url, cfg).await {
                if tx.send(result).await.is_err() {
                    return;
                }
            }
            return;
        }
        if tx.send(self.pipeline.arun(url, &cfg).await).await.is_err() {}
    }
}

fn site_policies_from_env() -> std::io::Result<Vec<SitePolicy>> {
    let sites: Vec<SitePolicy> = match std::env::var("OXCRAWL_SITE_POLICIES") {
        Ok(json) => serde_json::from_str(&json).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid OXCRAWL_SITE_POLICIES: {e}"),
            )
        })?,
        Err(std::env::VarError::NotPresent) => Vec::new(),
        Err(e) => return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, e)),
    };
    for site in &sites {
        crawl4rs_core::origin(&site.url_prefix)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    }
    Ok(sites)
}

fn approved_sources_from_env() -> std::io::Result<Option<Arc<ApprovedSources>>> {
    read_approved_sources(
        std::env::var("OXCRAWL_APPROVED_SOURCES_REQUIRED"),
        std::env::var("OXCRAWL_APPROVED_SOURCES"),
    )
}

fn read_approved_sources(
    required: Result<String, std::env::VarError>,
    manifest: Result<String, std::env::VarError>,
) -> std::io::Result<Option<Arc<ApprovedSources>>> {
    use std::env::VarError;
    use std::io::{Error, ErrorKind::InvalidInput};

    let required = match required.as_deref() {
        Ok("1") => true,
        Ok("0") | Err(VarError::NotPresent) => false,
        _ => {
            return Err(Error::new(
                InvalidInput,
                "OXCRAWL_APPROVED_SOURCES_REQUIRED must be 0 or 1",
            ));
        }
    };
    match manifest {
        Ok(json) => ApprovedSources::from_json(&json)
            .map(|sources| Some(Arc::new(sources)))
            .map_err(|error| {
                Error::new(
                    InvalidInput,
                    format!("invalid OXCRAWL_APPROVED_SOURCES: {error}"),
                )
            }),
        Err(VarError::NotPresent) if !required => Ok(None),
        Err(VarError::NotPresent) => Err(Error::new(
            InvalidInput,
            "OXCRAWL_APPROVED_SOURCES is required by OXCRAWL_APPROVED_SOURCES_REQUIRED=1",
        )),
        Err(VarError::NotUnicode(_)) => Err(Error::new(
            InvalidInput,
            "OXCRAWL_APPROVED_SOURCES must be UTF-8",
        )),
    }
}

#[cfg(test)]
mod approved_sources_tests {
    use super::*;
    use std::env::VarError;

    #[test]
    fn required_approved_sources_fail_closed_on_missing_or_invalid_configuration() {
        let missing = || Err(VarError::NotPresent);
        let required = || Ok("1".into());
        assert!(
            read_approved_sources(missing(), missing())
                .unwrap()
                .is_none()
        );
        assert!(
            read_approved_sources(Ok("0".into()), missing())
                .unwrap()
                .is_none()
        );
        let error = read_approved_sources(required(), missing()).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("is required"));
        assert!(read_approved_sources(Ok("true".into()), Ok("{}".into())).is_err());
        for manifest in [
            "",
            "null",
            "{}{}",
            r#"{"https://publisher.example/data":"review-1","https://publisher.example/data":"review-2"}"#,
            r#"{"https://publisher.example/data":"review-1","https://PUBLISHER.example/data":"review-2"}"#,
            r#"{"https://publisher.example/data":{"review":"review-1","fields":{"count":"number","\u0063ount":"boolean"}}}"#,
        ] {
            assert!(
                read_approved_sources(required(), Ok(manifest.into())).is_err(),
                "{manifest}"
            );
        }

        let url = "https://publisher.example/data";
        let empty = read_approved_sources(required(), Ok("{}".into()))
            .unwrap()
            .unwrap();
        assert!(empty.validate_policy_origin(url).is_err());
        let manifest = r#"{"https://publisher.example/data":{"review":"review-1","fields":{"count":"number"}}}"#;
        let sources = read_approved_sources(required(), Ok(manifest.into()))
            .unwrap()
            .unwrap();
        assert!(sources.validate_policy_origin(url).is_ok());
    }
}

struct IdleFetch;

#[async_trait]
impl Fetcher for IdleFetch {
    async fn fetch(&self, req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        Err(CrawlError::fetch(format!(
            "admit replica does not fetch {}",
            req.url
        )))
    }
}

struct IdleProcess;

impl PageProcessor for IdleProcess {
    fn process(&self, _page: &FetchedPage, _cfg: &CrawlerRunConfig) -> ProcessedPage {
        ProcessedPage::default()
    }
}

/// Install context here, sign only at the final transport boundary (including redirects).
struct SigningFetch {
    host_pace: Arc<HostPace>,
    inner: Arc<dyn Fetcher>,
    signer: Arc<dyn request_signing::RequestSigner>,
}
#[async_trait]
impl Fetcher for SigningFetch {
    async fn fetch(&self, mut req: FetchRequest) -> Result<FetchedPage, CrawlError> {
        if req.proxy.is_some() || req.browser.proxy.is_some() {
            return Err(CrawlError::fetch(
                "signed fixed-egress crawling forbids caller-selected proxies",
            ));
        }
        req.origin_budget = self.host_pace.wire_budget(req.origin_spacing);
        req.signing = Some(request_signing::SigningContext::current(
            self.signer.clone(),
        )?);
        req.browser.signed_transport = true;
        self.inner.fetch(req).await
    }
}

/// An isolated deployment canary: no frontier, page request or local task state is opened.
pub async fn probe_configured_signer(
    engine: Arc<UringEngine>,
) -> Result<serde_json::Value, CrawlError> {
    let signer = kms_signing::from_env(engine.clone())
        .map_err(|_| CrawlError::fetch("invalid KMS probe configuration"))?
        .or(signing::from_env(engine)
            .map_err(|_| CrawlError::fetch("invalid signer probe configuration"))?)
        .ok_or_else(|| CrawlError::fetch("signer probe requires a configured backend"))?;
    request_signing::verify_signer_key(signer.clone()).await?;
    Ok(
        serde_json::json!({"scope":"signing key availability and public-key pin only","algorithm":"ed25519","key_id":signer.key_id(),"identity":signer.identity(),"verified":true}),
    )
}
