//! Full-site HTTP comparison of blog.ffgan.com against crawl4ai.
//!
//! Every CI run crawls each URL in the live sitemap, then a shallow deep crawl
//! from the homepage. `scripts/crawl4ai_site.py` times crawl4ai on the same list.

use oxcrawl::{
    CacheMode, Crawler, CrawlerRunConfig, DeepCrawlConfig, DeepStrategy, FetchMode, Options,
    default_user_agent,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

const SITEMAP: &str = "https://blog.ffgan.com/sitemap.xml";
const HOME: &str = "https://blog.ffgan.com/";
const DEEP_PAGES: usize = 80;

#[derive(Clone)]
struct PageStat {
    url: String,
    ok: bool,
    status: Option<u16>,
    error: String,
    wall_ms: f64,
    samples_ms: Vec<f64>,
    cjk: usize,
    markdown_chars: usize,
    title: String,
    final_url: String,
    markdown: String,
}

#[compio::main]
async fn main() {
    let ua = default_user_agent();
    let cache_dir = std::env::temp_dir().join(format!("oxcrawl-site-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache_dir);
    let browser = oxcrawl::BrowserConfig {
        user_agent: ua.clone(),
        ..Default::default()
    };
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: cache_dir.clone(),
        per_host_rps: 10_000.0,
        max_in_flight: 5,
        browser,
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
        sign_requests: true,
        unpaced: false,
    })
    .expect("bootstrap");

    eprintln!("fetch sitemap");
    let sitemap = crawler.arun(SITEMAP, cfg(&ua, None)).await;
    let page = sitemap.first();
    if page.is_some_and(body_comparison_unavailable) {
        println!("result: unavailable; publisher retention rules prohibit full-body comparison");
        // Distinct from pass and from acquisition/benchmark failure. CI reports
        // this precondition explicitly and must not launch the other crawler.
        std::process::exit(78);
    }
    let body = page.map(|page| page.html.as_str()).unwrap_or("");
    let urls = sitemap_locs(body);
    if urls.is_empty() {
        match page {
            Some(page) => {
                let snippet: String = page
                    .html
                    .chars()
                    .filter(|ch| !ch.is_control())
                    .take(180)
                    .collect();
                eprintln!(
                    "sitemap has no URLs status={:?} success={} error={} bytes={} body={snippet}",
                    page.status_code,
                    page.success,
                    page.error_message,
                    page.html.len()
                );
            }
            None => eprintln!("sitemap has no URLs: no crawl result"),
        }
        std::process::exit(1);
    }
    eprintln!("sitemap {}", urls.len());

    eprintln!("warmup oxcrawl");
    let _ = crawler.arun(HOME, cfg(&ua, None)).await;

    let mut runs = Vec::new();
    for pass in 0..2 {
        eprintln!("oxcrawl sequential {pass}");
        let mut pages = Vec::with_capacity(urls.len());
        for url in &urls {
            let started = Instant::now();
            let result = crawler.arun(url, cfg(&ua, None)).await;
            pages.push(stat_from(
                url,
                result.first(),
                started.elapsed().as_secs_f64() * 1000.0,
            ));
        }
        runs.push(pages);
    }
    let sequential = merge_seq(&urls, &runs);

    let mut batch_ms = Vec::new();
    let mut batch_ok = 0usize;
    for pass in 0..2 {
        eprintln!("oxcrawl batch {pass}");
        let started = Instant::now();
        let pages = crawler.arun_many(&urls, cfg(&ua, None)).await;
        batch_ms.push(started.elapsed().as_secs_f64() * 1000.0);
        batch_ok = pages.iter().filter(|page| page.success).count();
        if pages.len() != urls.len() {
            eprintln!("oxcrawl batch returned {} of {}", pages.len(), urls.len());
            std::process::exit(1);
        }
    }

    eprintln!("oxcrawl deep");
    let deep = DeepCrawlConfig {
        strategy: DeepStrategy::Bfs,
        max_depth: 3,
        max_pages: DEEP_PAGES,
        include_external: false,
        ..DeepCrawlConfig::default()
    };
    let started = Instant::now();
    let deep_pages = crawler.arun(HOME, cfg(&ua, Some(deep))).await;
    let deep_ms = started.elapsed().as_secs_f64() * 1000.0;
    // Count both the requested URL and where it landed. An HTML redirect stub
    // is still a sitemap page we fetched; its final URL is the real document.
    let deep_urls: Vec<String> = deep_pages
        .iter()
        .flat_map(|page| [page.url.clone(), page.final_url.clone()])
        .filter(|url| !url.is_empty())
        .collect();

    eprintln!("time crawl4ai");
    let ai = match crawl4ai(&ua, &urls).await {
        Ok(value) => value,
        Err(err) => {
            eprintln!("crawl4ai failed: {err}");
            let _ = std::fs::remove_dir_all(&cache_dir);
            std::process::exit(1);
        }
    };
    let _ = std::fs::remove_dir_all(&cache_dir);
    if let Some(err) = ai.get("error").and_then(|value| value.as_str()) {
        eprintln!("crawl4ai error: {err}");
        std::process::exit(1);
    }

    let version = ai
        .get("version")
        .and_then(|value| value.as_str())
        .unwrap_or("unknown");
    let ai_seq = ai_sequential(&ai);
    let ai_batch_ms = numbers(&ai, "batch_ms");
    let ai_batch_ok = ai["batch_pages"]
        .as_array()
        .map(|pages| {
            pages
                .iter()
                .filter(|page| page["ok"].as_bool().unwrap_or(false))
                .count()
        })
        .unwrap_or(0);
    let ai_deep_ms = ai["deep_ms"].as_f64().unwrap_or(0.0);
    let ai_deep_urls = ai["deep_pages"]
        .as_array()
        .map(|pages| {
            pages
                .iter()
                .flat_map(|page| {
                    [page["url"].as_str(), page["final_url"].as_str()]
                        .into_iter()
                        .flatten()
                        .filter(|url| !url.is_empty())
                        .map(|url| url.to_string())
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let rs_ok = sequential.iter().filter(|page| page.ok).count();
    let rs_warm = warm_samples(&sequential);
    let ai_warm = ai_seq
        .iter()
        .map(|page| page.samples_ms.last().copied().unwrap_or(page.wall_ms))
        .collect::<Vec<_>>();
    let rs_cjk: usize = sequential.iter().map(|page| page.cjk).sum();
    let ai_cjk: usize = ai_seq.iter().map(|page| page.cjk).sum();
    let rs_titles = sequential
        .iter()
        .filter(|page| !page.title.is_empty())
        .count();
    let ai_titles = ai_seq.iter().filter(|page| !page.title.is_empty()).count();
    let rs_cover = coverage(&urls, &deep_urls);
    let ai_cover = coverage(&urls, &ai_deep_urls);

    println!("blog.ffgan.com full site, {} sitemap urls", urls.len());
    println!(
        "oxcrawl {} vs crawl4ai {version}",
        env!("CARGO_PKG_VERSION")
    );
    println!("HTTP, cache bypass, robots on, concurrency 5, same User-Agent");
    println!("speedup = crawl4ai time / oxcrawl time");
    println!();
    println!(
        "speed  concurrent batch median  oxcrawl {} ({}/{})  crawl4ai {} ({}/{})  {}",
        ms(median(&batch_ms)),
        batch_ok,
        urls.len(),
        ms(median(&ai_batch_ms)),
        ai_batch_ok,
        ai["batch_pages"]
            .as_array()
            .map(|pages| pages.len())
            .unwrap_or(0),
        speedup(median(&ai_batch_ms), median(&batch_ms))
    );
    println!(
        "latency  warm sequential  oxcrawl median {} mean {} p95 {}  crawl4ai median {} mean {} p95 {}",
        ms(median(&rs_warm)),
        ms(mean(&rs_warm)),
        ms(percentile(&rs_warm, 0.95)),
        ms(median(&ai_warm)),
        ms(mean(&ai_warm)),
        ms(percentile(&ai_warm, 0.95))
    );
    let rs_chars: usize = sequential.iter().map(|page| page.markdown_chars).sum();
    let ai_chars: usize = ai_seq.iter().map(|page| page.markdown_chars).sum();
    println!(
        "content  oxcrawl cjk {rs_cjk} markdown {rs_chars} titles {rs_titles}/{}  crawl4ai cjk {ai_cjk} markdown {ai_chars} titles {ai_titles}/{}",
        sequential.len(),
        ai_seq.len()
    );
    println!(
        "success  oxcrawl {rs_ok}/{}  crawl4ai {}/{}",
        sequential.len(),
        ai_seq.iter().filter(|page| page.ok).count(),
        ai_seq.len()
    );
    println!(
        "deep  oxcrawl {} pages {} sitemap {rs_cover}/{}  crawl4ai {} pages {} sitemap {ai_cover}/{}",
        ms(deep_ms),
        deep_urls.len(),
        urls.len(),
        ms(ai_deep_ms),
        ai_deep_urls.len(),
        urls.len()
    );

    let mut failed = rs_ok != urls.len() || batch_ok != urls.len();
    if ai_seq.len() != urls.len() {
        failed = true;
        eprintln!(
            "crawl4ai sequential returned {} of {}",
            ai_seq.len(),
            urls.len()
        );
    }
    for page in &sequential {
        if !page.ok {
            eprintln!(
                "oxcrawl {} -> {} status {:?} {}",
                page.url, page.final_url, page.status, page.error
            );
        }
    }
    if let Ok(dir) = std::env::var("OXCRAWL_SITE_OUT") {
        if let Err(err) = write_dump(
            &dir,
            &ua,
            version,
            &urls,
            &sequential,
            &ai_seq,
            &batch_ms,
            &ai_batch_ms,
            batch_ok,
            ai_batch_ok,
            deep_ms,
            ai_deep_ms,
            &deep_urls,
            &ai_deep_urls,
        ) {
            eprintln!("site dump failed: {err}");
            std::process::exit(1);
        }
        eprintln!("saved crawl results to {dir}");
    }
    if failed {
        println!();
        println!("result: fail");
        std::process::exit(1);
    }
    println!();
    println!("result: pass");
}

fn body_comparison_unavailable(page: &oxcrawl::CrawlResult) -> bool {
    page.success
        && page
            .policy
            .as_ref()
            .is_some_and(|policy| policy.allowed && policy.saving_mode != oxcrawl::SavingMode::Full)
}

fn cfg(ua: &str, deep: Option<DeepCrawlConfig>) -> CrawlerRunConfig {
    CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 20_000,
        user_agent: Some(ua.to_string()),
        deep,
        ..CrawlerRunConfig::default()
    }
}

fn stat_from(url: &str, page: Option<&oxcrawl::CrawlResult>, wall_ms: f64) -> PageStat {
    let Some(page) = page else {
        return PageStat {
            url: url.to_string(),
            ok: false,
            status: None,
            error: "missing".into(),
            wall_ms,
            samples_ms: vec![wall_ms],
            cjk: 0,
            markdown_chars: 0,
            title: String::new(),
            final_url: String::new(),
            markdown: String::new(),
        };
    };
    let md = page.markdown.raw.as_str();
    PageStat {
        url: url.to_string(),
        ok: page.success,
        status: page.status_code,
        error: page.error_message.clone(),
        wall_ms,
        samples_ms: vec![wall_ms],
        cjk: cjk_count(md),
        markdown_chars: md.chars().count(),
        title: page.metadata.get("title").cloned().unwrap_or_default(),
        final_url: page.final_url.clone(),
        markdown: md.to_string(),
    }
}

fn merge_seq(urls: &[String], runs: &[Vec<PageStat>]) -> Vec<PageStat> {
    urls.iter()
        .enumerate()
        .map(|(index, url)| {
            let samples = runs
                .iter()
                .filter_map(|run| run.get(index))
                .map(|page| page.wall_ms)
                .collect::<Vec<_>>();
            let mut page = runs
                .last()
                .and_then(|run| run.get(index))
                .cloned()
                .unwrap_or(PageStat {
                    url: url.to_string(),
                    ok: false,
                    status: None,
                    error: "missing".into(),
                    wall_ms: 0.0,
                    samples_ms: Vec::new(),
                    cjk: 0,
                    markdown_chars: 0,
                    title: String::new(),
                    final_url: String::new(),
                    markdown: String::new(),
                });
            page.samples_ms = samples;
            page.wall_ms = median(&page.samples_ms);
            page
        })
        .collect()
}

fn warm_samples(pages: &[PageStat]) -> Vec<f64> {
    pages
        .iter()
        .map(|page| page.samples_ms.last().copied().unwrap_or(page.wall_ms))
        .collect()
}

fn ai_sequential(ai: &Value) -> Vec<PageStat> {
    ai["sequential"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            let page = &row["page"];
            PageStat {
                url: row["url"].as_str().unwrap_or("").to_string(),
                ok: page["ok"].as_bool().unwrap_or(false),
                status: page["status"].as_u64().map(|code| code as u16),
                error: page["error"].as_str().unwrap_or("").to_string(),
                wall_ms: row["median_ms"].as_f64().unwrap_or(0.0),
                samples_ms: row["samples_ms"]
                    .as_array()
                    .map(|values| values.iter().filter_map(|value| value.as_f64()).collect())
                    .unwrap_or_default(),
                cjk: page["cjk"].as_u64().unwrap_or(0) as usize,
                markdown_chars: page["markdown_chars"].as_u64().unwrap_or(0) as usize,
                title: page["title"].as_str().unwrap_or("").to_string(),
                final_url: page["final_url"].as_str().unwrap_or("").to_string(),
                markdown: page["markdown"].as_str().unwrap_or("").to_string(),
            }
        })
        .collect()
}

fn numbers(ai: &Value, name: &str) -> Vec<f64> {
    ai[name]
        .as_array()
        .map(|values| values.iter().filter_map(|value| value.as_f64()).collect())
        .unwrap_or_default()
}

fn coverage(sitemap: &[String], crawled: &[String]) -> usize {
    let got: HashSet<String> = crawled.iter().map(|url| url_key(url)).collect();
    sitemap
        .iter()
        .filter(|url| got.contains(&url_key(url)))
        .count()
}

fn url_key(url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return url.to_string();
    };
    parsed.set_fragment(None);
    parsed.set_query(None);
    let path = parsed.path().trim_end_matches('/').to_string();
    let path = if path.is_empty() {
        "/".to_string()
    } else {
        path
    };
    parsed.set_path(&path);
    parsed.to_string()
}

fn cjk_count(text: &str) -> usize {
    text.chars()
        .filter(|ch| ('\u{4e00}'..='\u{9fff}').contains(ch))
        .count()
}

fn sitemap_locs(xml: &str) -> Vec<String> {
    let mut urls = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<loc>") {
        rest = &rest[start + 5..];
        let Some(end) = rest.find("</loc>") else {
            break;
        };
        let loc = rest[..end].trim();
        if loc.starts_with("http://") || loc.starts_with("https://") {
            urls.push(loc.to_string());
        }
        rest = &rest[end + 6..];
    }
    urls
}

fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    sorted[sorted.len() / 2]
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn percentile(values: &[f64], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let index = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn ms(value: f64) -> String {
    format!("{value:.1} ms")
}

fn speedup(ai_ms: f64, rs_ms: f64) -> String {
    if ai_ms > 0.0 && rs_ms > 0.0 {
        format!("{:.2}x", ai_ms / rs_ms)
    } else {
        "n/a".into()
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "The benchmark writes a single combined snapshot from both engines"
)]
fn write_dump(
    dir: &str,
    ua: &str,
    version: &str,
    urls: &[String],
    sequential: &[PageStat],
    ai_seq: &[PageStat],
    batch_ms: &[f64],
    ai_batch_ms: &[f64],
    batch_ok: usize,
    ai_batch_ok: usize,
    deep_ms: f64,
    ai_deep_ms: f64,
    deep_urls: &[String],
    ai_deep_urls: &[String],
) -> std::io::Result<()> {
    let root = PathBuf::from(dir);
    let rs_dir = root.join("oxcrawl");
    let ai_dir = root.join("crawl4ai");
    std::fs::create_dir_all(&rs_dir)?;
    std::fs::create_dir_all(&ai_dir)?;
    let mut pages = Vec::new();
    for (index, url) in urls.iter().enumerate() {
        let rs = sequential.get(index);
        let ai = ai_seq.get(index);
        let slug = slug_for(url);
        if let Some(page) = rs {
            std::fs::write(rs_dir.join(format!("{slug}.md")), &page.markdown)?;
        }
        if let Some(page) = ai {
            std::fs::write(ai_dir.join(format!("{slug}.md")), &page.markdown)?;
        }
        pages.push(json!({
            "url": url,
            "slug": slug,
            "rs": page_json(rs),
            "ai": page_json(ai),
        }));
    }
    let summary = json!({
        "site": HOME,
        "sitemap": SITEMAP,
        "user_agent": ua,
        "oxcrawl_version": env!("CARGO_PKG_VERSION"),
        "crawl4ai_version": version,
        "protocol": "HTTP",
        "cache": "bypass",
        "robots": true,
        "concurrency": 5,
        "sitemap_urls": urls,
        "batch_ms": batch_ms,
        "ai_batch_ms": ai_batch_ms,
        "batch_ok": batch_ok,
        "ai_batch_ok": ai_batch_ok,
        "deep_ms": deep_ms,
        "ai_deep_ms": ai_deep_ms,
        "deep_pages": deep_urls.len(),
        "ai_deep_pages": ai_deep_urls.len(),
        "deep_urls": deep_urls,
        "ai_deep_urls": ai_deep_urls,
        "deep_sitemap_cover": coverage(urls, deep_urls),
        "ai_deep_sitemap_cover": coverage(urls, ai_deep_urls),
        "pages": pages,
    });
    std::fs::write(
        root.join("summary.json"),
        serde_json::to_vec_pretty(&summary).unwrap_or_default(),
    )?;
    Ok(())
}

fn page_json(page: Option<&PageStat>) -> Value {
    let Some(page) = page else {
        return Value::Null;
    };
    json!({
        "ok": page.ok,
        "status": page.status,
        "error": page.error,
        "median_ms": page.wall_ms,
        "samples_ms": page.samples_ms,
        "warm_ms": page.samples_ms.last().copied().unwrap_or(page.wall_ms),
        "cjk": page.cjk,
        "markdown_chars": page.markdown_chars,
        "title": page.title,
        "final_url": page.final_url,
        "excerpt": excerpt(&page.markdown),
    })
}

fn excerpt(text: &str) -> String {
    let trimmed = text.trim();
    let mut out = String::new();
    for (index, ch) in trimmed.chars().enumerate() {
        if index >= 420 {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

fn slug_for(url: &str) -> String {
    let path = url::Url::parse(url)
        .map(|parsed| parsed.path().trim_matches('/').to_string())
        .unwrap_or_default();
    if path.is_empty() {
        "index".into()
    } else {
        path.replace('/', "__")
    }
}

async fn crawl4ai(ua: &str, urls: &[String]) -> std::io::Result<Value> {
    let python = std::env::var("CRAWL4AI_PYTHON").unwrap_or_else(|_| "python3".into());
    let script = std::env::var("CRAWL4AI_SITE_PY")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("scripts/crawl4ai_site.py"));
    let spec = json!({
        "ua": ua,
        "home": HOME,
        "urls": urls,
        "deep_pages": DEEP_PAGES,
    });
    oxcrawl_async::island::initialize();
    oxcrawl_async::island::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let mut child = tokio::process::Command::new(python)
            .arg(&script)
            .env("CRAWL4AI_NO_CLOUD_NOTICE", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(spec.to_string().as_bytes()).await?;
        drop(stdin);
        let output = oxcrawl_async::timeout(Duration::from_secs(900), child.wait_with_output())
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "crawl4ai timed out")
            })??;
        let text = String::from_utf8_lossy(&output.stdout);
        let line = text
            .lines()
            .find(|line| line.starts_with("CRAWL4AI_JSON "))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("no CRAWL4AI_JSON line (status {})", output.status),
                )
            })?;
        serde_json::from_str(line.trim_start_matches("CRAWL4AI_JSON "))
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restricted_retention_is_unavailable_but_errors_are_not_skipped() {
        let mut page = oxcrawl::CrawlResult::failure(HOME, "");
        page.success = true;
        assert!(!body_comparison_unavailable(&page));
        page.policy = Some(oxcrawl::PolicyDecision {
            allowed: true,
            reason: "publisher retention".into(),
            sources: vec![],
            checked_at: 0,
            extracted_expires_at: None,
            approval_expires_at: None,
            purpose: oxcrawl::ContentPurpose::Collection,
            saving_mode: oxcrawl::SavingMode::Reference,
            signals: Default::default(),
        });
        assert!(body_comparison_unavailable(&page));
        page.success = false;
        assert!(!body_comparison_unavailable(&page));
        page.success = true;
        page.policy.as_mut().unwrap().allowed = false;
        assert!(!body_comparison_unavailable(&page));
        page.policy.as_mut().unwrap().allowed = true;
        page.policy.as_mut().unwrap().saving_mode = oxcrawl::SavingMode::Full;
        assert!(!body_comparison_unavailable(&page));
    }

    #[test]
    fn reads_sitemap_locs() {
        let xml = r#"<?xml version="1.0"?><urlset><url><loc>https://blog.ffgan.com/</loc></url><url><loc>https://blog.ffgan.com/about/</loc></url></urlset>"#;
        assert_eq!(
            sitemap_locs(xml),
            vec![
                "https://blog.ffgan.com/".to_string(),
                "https://blog.ffgan.com/about/".to_string(),
            ]
        );
    }
}
