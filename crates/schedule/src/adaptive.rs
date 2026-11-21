use crawl4rs_core::CrawlResult;
use crawl4rs_core::{CrawlerRunConfig, Pipeline};
use crawl4rs_simd::dot_f32;
use std::collections::{BTreeMap, HashMap, HashSet};
use tokio::task::{Id, JoinSet};

/// High-score pages stay ahead of a wide fan-out. Fetches inside the window overlap.
const SCORE_WINDOW: usize = 8;

struct Started {
    seq: u64,
    url: String,
}

pub async fn adaptive_crawl(
    pipeline: &Pipeline,
    start: &str,
    cfg: CrawlerRunConfig,
) -> Vec<CrawlResult> {
    let adaptive = cfg.adaptive.clone().unwrap_or_default();
    let query_terms = terms(&adaptive.query);
    let mut seen_terms: HashSet<String> = HashSet::new();
    let mut results = Vec::new();
    let mut frontier = vec![(crate::deep::seed_url(pipeline, start), 1.0f64)];
    let mut visited = HashSet::new();
    let mut prev_coverage = 0.0f64;
    let query_vec = embed(&adaptive.query);
    let mut next_seq = 0u64;
    let mut next_commit = 0u64;
    let mut started: HashMap<Id, Started> = HashMap::new();
    let mut inflight = JoinSet::new();
    let mut finished: BTreeMap<u64, CrawlResult> = BTreeMap::new();
    let mut stop = false;

    loop {
        if stop || results.len() >= adaptive.max_pages {
            inflight.shutdown().await;
            break;
        }
        let cap = pipeline.memory.limit().max(1).min(SCORE_WINDOW);
        while results.len() + inflight.len() + finished.len() < adaptive.max_pages
            && inflight.len() < cap
        {
            frontier.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            let Some((url, _)) = frontier.pop() else {
                break;
            };
            if !visited.insert(url.clone()) {
                continue;
            }
            let seq = next_seq;
            next_seq += 1;
            let handle = inflight.spawn(fetch_page(pipeline, &cfg, &url));
            started.insert(handle.id(), Started { seq, url });
        }
        if inflight.is_empty() && finished.is_empty() {
            break;
        }
        if let Some(joined) = inflight.join_next_with_id().await {
            let (id, result) = match joined {
                Ok((id, result)) => (id, Ok(result)),
                Err(error) => (error.id(), Err(error)),
            };
            let flight = started.remove(&id).expect("tracked adaptive page");
            let result = result.unwrap_or_else(|err| {
                CrawlResult::failure(&flight.url, format!("crawl task failed: {err}"))
            });
            finished.insert(flight.seq, result);
        }
        while let Some(result) = finished.remove(&next_commit) {
            next_commit += 1;
            if commit_page(
                result,
                &adaptive,
                &query_terms,
                &query_vec,
                &mut seen_terms,
                &mut results,
                &mut frontier,
                &mut prev_coverage,
            ) {
                stop = true;
                break;
            }
            if results.len() >= adaptive.max_pages {
                stop = true;
                break;
            }
        }
    }
    results
}

fn fetch_page(
    pipeline: &Pipeline,
    cfg: &CrawlerRunConfig,
    url: &str,
) -> impl Future<Output = CrawlResult> + Send + 'static {
    let pipeline = pipeline.clone();
    let mut one = cfg.clone();
    one.adaptive = None;
    one.deep = None;
    let url = url.to_string();
    crawl4rs_core::request_signing::inherit_request_audit(
        crawl4rs_core::request_signing::current_request_audit(),
        async move { pipeline.arun(&url, &one).await },
    )
}

/// Returns true when the crawl should stop. Pages already in flight are dropped by the caller.
fn commit_page(
    result: CrawlResult,
    adaptive: &crawl4rs_core::AdaptiveConfig,
    query_terms: &HashSet<String>,
    query_vec: &[f32],
    seen_terms: &mut HashSet<String>,
    results: &mut Vec<CrawlResult>,
    frontier: &mut Vec<(String, f64)>,
    prev_coverage: &mut f64,
) -> bool {
    let page_terms = terms(&format!("{} {}", result.markdown.raw, result.plain_text()));
    let new_terms: HashSet<String> = page_terms.difference(seen_terms).cloned().collect();
    let gain = new_terms.len() as f64 / query_terms.len().max(1) as f64;
    seen_terms.extend(page_terms.iter().cloned());
    results.push(result);
    let coverage = if query_terms.is_empty() {
        1.0
    } else {
        query_terms.intersection(seen_terms).count() as f64 / query_terms.len() as f64
    };
    let consistency = if results.len() < 2 {
        1.0
    } else {
        1.0 - (gain - (coverage - *prev_coverage)).abs().min(1.0)
    };
    let saturation = 1.0 - gain.min(1.0);
    let confidence = 0.5 * coverage + 0.3 * consistency + 0.2 * saturation;
    *prev_coverage = coverage;
    if confidence >= adaptive.confidence_threshold
        || gain < adaptive.min_gain && !results.is_empty() && results.len() > 1
    {
        return true;
    }
    if let Some(last) = results.last() {
        let mut scored = Vec::new();
        for link in last
            .links
            .internal
            .iter()
            .filter(|link| {
                url::Url::parse(&link.href).is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
            })
            .take(32)
        {
            let link_vec = embed(&format!("{} {}", link.href, link.text));
            let score = if adaptive.use_embeddings {
                dot_f32(query_vec, &link_vec) as f64
            } else {
                terms(&format!("{} {}", link.href, link.text))
                    .intersection(query_terms)
                    .count() as f64
            };
            scored.push((link.href.clone(), score));
        }
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        for (href, score) in scored.into_iter().take(adaptive.top_k_links) {
            if crate::deep::is_cdn_cgi(&href) {
                continue;
            }
            frontier.push((crate::deep::strip_fragment(&href), score));
        }
    }
    false
}

trait Plain {
    fn plain_text(&self) -> String;
}

impl Plain for CrawlResult {
    fn plain_text(&self) -> String {
        self.markdown.raw.clone()
    }
}

fn terms(text: &str) -> HashSet<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() > 2)
        .map(|w| w.to_ascii_lowercase())
        .collect()
}

/// Feature hashing so the embedding strategy has a vector without a model download.
pub fn embed(text: &str) -> Vec<f32> {
    let mut vec = vec![0.0f32; 64];
    for term in terms(text) {
        let mut hash = 0xcbf29ce484222325u64;
        for b in term.as_bytes() {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        let idx = (hash as usize) % vec.len();
        let sign = if hash & 1 == 0 { 1.0 } else { -1.0 };
        vec[idx] += sign;
    }
    let norm = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 0.0 {
        for v in &mut vec {
            *v /= norm;
        }
    }
    let _ = HashMap::<u8, u8>::new();
    vec
}
