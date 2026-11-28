//! Run the public scrape-content CSV through the local crawler and retain metrics.
use crawl4rs::{CacheMode, CrawlResult, Crawler, CrawlerRunConfig, FetchMode, Options};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Read, Write};
use std::time::Instant;

const ROWS: usize = 1_000;
const MAX_INPUT_BYTES: usize = 16 * 1024 * 1024;
const IN_FLIGHT: usize = 12;

#[derive(Deserialize)]
struct Job {
    id: String,
    url: String,
    truth_text: String,
    #[serde(default)]
    lie_text: String,
}

fn read_jobs(input: impl Read) -> Result<Vec<Job>, Box<dyn std::error::Error>> {
    let mut bytes = Vec::new();
    input
        .take((MAX_INPUT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_INPUT_BYTES {
        return Err("dataset exceeds input size limit".into());
    }
    let jobs = csv::Reader::from_reader(&bytes[..])
        .deserialize::<Job>()
        .take(ROWS + 1)
        .collect::<Result<Vec<_>, _>>()?;
    if jobs.len() != ROWS {
        return Err(format!("expected {ROWS} CSV rows, got {}", jobs.len()).into());
    }
    let mut ids = HashSet::new();
    if jobs
        .iter()
        .any(|job| job.id.trim().is_empty() || job.url.trim().is_empty() || !ids.insert(&job.id))
    {
        return Err("dataset contains blank URLs or blank/duplicate IDs".into());
    }
    Ok(jobs)
}

#[derive(Serialize)]
struct Score {
    recall: f64,
    f1: f64,
}

fn words(input: &str) -> impl Iterator<Item = String> + '_ {
    input
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
}

fn score(markdown: &str, truth: &str) -> Option<Score> {
    let mut expected = words(truth).peekable();
    expected.peek()?;
    let mut counts = HashMap::new();
    let mut output_tokens = 0;
    for word in words(markdown) {
        *counts.entry(word).or_insert(0usize) += 1;
        output_tokens += 1;
    }
    let (mut truth_tokens, mut overlap) = (0, 0);
    for word in expected {
        truth_tokens += 1;
        if let Some(count) = counts.get_mut(&word).filter(|count| **count > 0) {
            *count -= 1;
            overlap += 1;
        }
    }
    Some(Score {
        recall: overlap as f64 / truth_tokens as f64,
        f1: (2 * overlap) as f64 / (output_tokens + truth_tokens) as f64,
    })
}

fn p95(samples: &[u128]) -> Option<u128> {
    let mut values = samples.to_vec();
    values.sort_unstable();
    values
        .get((95 * values.len()).div_ceil(100).saturating_sub(1))
        .copied()
}

fn matches_noise(markdown: &str, reference: &str) -> Option<bool> {
    let noise: Vec<_> = words(reference).collect();
    if markdown.is_empty() || noise.is_empty() {
        return None;
    }
    let content: Vec<_> = words(markdown).collect();
    Some(content.windows(noise.len()).any(|window| window == noise))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [mode] if mode == "auto" => FetchMode::Auto,
        [mode] if mode == "http" => FetchMode::Http,
        _ => return Err("usage: scrape-content auto|http < dataset.csv".into()),
    };
    if std::env::var_os("OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES").is_some() {
        return Err("unset OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES for public benchmarking".into());
    }
    let jobs = read_jobs(io::stdin().lock())?;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        per_host_rps: 1.0,
        max_in_flight: IN_FLIGHT,
        local_browser: mode == FetchMode::Auto,
        ..Default::default()
    })
    .await?;
    let cfg = CrawlerRunConfig {
        fetch_mode: mode,
        cache_mode: CacheMode::Bypass,
        public_only: true,
        check_robots_txt: true,
        zero_data_retention: true,
        page_timeout_ms: 30_000,
        max_retries: 1,
        ..Default::default()
    };
    eprintln!("{}", json!({"mode": mode, "io": crawler.io_report()}));
    let run_start = Instant::now();
    let mut captures = stream::iter(&jobs)
        .map(|job| {
            let (crawler, cfg) = (&crawler, cfg.clone());
            async move {
                let start = Instant::now();
                let result = crawler.arun(&job.url, cfg).await.remove(0);
                (job, result, start.elapsed().as_millis())
            }
        })
        .buffer_unordered(IN_FLIGHT);
    let mut elapsed = Vec::with_capacity(jobs.len());
    let mut delivered = Vec::with_capacity(jobs.len());
    let mut covered = 0;
    let mut scorable = 0;
    let mut recall_sum = 0.0;
    let mut f1_sum = 0.0;
    let mut noise_evaluable = 0;
    let mut noise_matches = 0;
    let mut failures = BTreeMap::new();
    let mut out = io::stdout().lock();
    while let Some((job, page, ms)) = captures.next().await {
        let CrawlResult {
            success,
            markdown,
            status_code,
            execution,
            ..
        } = page;
        let body = if success { markdown.raw.trim() } else { "" };
        let error = execution
            .as_ref()
            .and_then(|report| report.error_code.as_deref());
        elapsed.push(ms);
        if !body.is_empty() {
            delivered.push(ms);
        } else {
            let reason = error
                .map(str::to_owned)
                .unwrap_or_else(|| match status_code {
                    Some(status) if !success => format!("status_{status}"),
                    _ => "empty_markdown".to_owned(),
                });
            *failures.entry(reason).or_insert(0usize) += 1;
        }
        let score = score(body, &job.truth_text);
        if let Some(score) = &score {
            scorable += 1;
            covered += usize::from(score.recall >= 0.10);
            recall_sum += score.recall;
            f1_sum += score.f1;
        }
        let noise_match = matches_noise(body, &job.lie_text);
        if let Some(matched) = noise_match {
            noise_evaluable += 1;
            noise_matches += usize::from(matched);
        }
        serde_json::to_writer(
            &mut out,
            &json!({
                "id": job.id, "ok": success, "markdown_bytes": body.len(),
                "status": status_code, "error_code": error, "elapsed_ms": ms, "score": score,
                "noise_match": noise_match
            }),
        )?;
        writeln!(out)?;
    }
    out.flush()?;
    eprintln!(
        "{}",
        json!({
            "planned": jobs.len(), "completed": elapsed.len(),
            "scorable": scorable, "unscorable": jobs.len() - scorable,
            "nonempty_markdown": delivered.len(), "covered_at_10pct": covered,
            "coverage": (scorable > 0).then(|| covered as f64 / scorable as f64),
            "mean_recall": (scorable > 0).then(|| recall_sum / scorable as f64),
            "mean_f1": (scorable > 0).then(|| f1_sum / scorable as f64),
            "noise_evaluable_deliveries": noise_evaluable, "noise_exact_matches": noise_matches,
            "p95_ms": p95(&elapsed), "nonempty_markdown_p95_ms": p95(&delivered),
            "failure_codes": failures, "wall_ms": run_start.elapsed().as_millis()
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_uses_word_counts_and_blank_truth_has_no_score() {
        assert!(score("content", " ").is_none());
        let partial = score("ONE, two.", "one one two three").unwrap();
        assert_eq!(partial.recall, 0.5);
        assert_eq!(partial.f1, 4.0 / 6.0);
        assert_eq!(score("", "expected").unwrap().recall, 0.0);
    }

    #[test]
    fn nearest_rank_percentile_handles_empty_and_small_runs() {
        assert_eq!(p95(&[]), None);
        assert_eq!(p95(&[3, 1, 2]), Some(3));
        assert_eq!(p95(&(1..=20).rev().collect::<Vec<_>>()), Some(19));
    }

    #[test]
    fn noise_requires_a_contiguous_phrase_in_a_delivery() {
        assert_eq!(matches_noise("Home / Contact", "home contact"), Some(true));
        assert_eq!(
            matches_noise("Home | Next | Contact", "home contact"),
            Some(false)
        );
        assert_eq!(matches_noise("", "home contact"), None);
        assert_eq!(matches_noise("Home", " "), None);
    }
}
