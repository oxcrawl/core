use crate::deep::{MAX_DISCOVERY_URL_BYTES, is_cdn_cgi_path};
use crawl4rs_core::{AdaptiveConfig, CrawlResult, CrawlerRunConfig, FailureCode, Pipeline};
use crawl4rs_simd::dot_f32;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};
use crawl4rs_async::{Id, JoinSet};

/// Include completed pages waiting for an earlier result in the same window.
const SCORE_WINDOW: usize = 8;
const FRONTIER_CAPACITY: usize = 4096;

struct Started {
    seq: usize,
    url: Arc<str>,
}

#[derive(Debug)]
struct Candidate {
    url: Arc<str>,
    score: f64,
}

impl Ord for Candidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.url.cmp(&self.url))
    }
}

impl PartialOrd for Candidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Candidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Candidate {}

#[derive(Default)]
struct Frontier {
    // Keep priority operations ordered and use the index to replace a URL's old score.
    ranked: BTreeSet<Candidate>,
    scores: HashMap<Arc<str>, f64>,
}

impl Frontier {
    fn offer(&mut self, candidate: Candidate) {
        if let Some(previous) = self.scores.get(&candidate.url) {
            if !candidate.score.total_cmp(previous).is_gt() {
                return;
            }
            self.ranked.remove(&Candidate {
                url: Arc::clone(&candidate.url),
                score: *previous,
            });
        }
        self.scores
            .insert(Arc::clone(&candidate.url), candidate.score);
        self.ranked.insert(candidate);
        if self.ranked.len() > FRONTIER_CAPACITY {
            let weakest = self.ranked.pop_first().expect("frontier is over capacity");
            self.scores.remove(&weakest.url);
        }
    }

    fn pop_best(&mut self) -> Option<Arc<str>> {
        let best = self.ranked.pop_last()?;
        self.scores.remove(&best.url);
        Some(best.url)
    }
}

struct Query {
    terms: HashSet<String>,
    embedding: Option<Vec<f32>>,
}

impl Query {
    fn new(config: &AdaptiveConfig) -> Self {
        Self {
            terms: terms(&config.query),
            embedding: config.use_embeddings.then(|| embed(&config.query)),
        }
    }

    fn score_links(&self, result: &CrawlResult) -> Vec<Candidate> {
        let mut candidates: Vec<_> = result
            .links
            .internal
            .iter()
            .filter_map(|link| {
                if link.href.len() > MAX_DISCOVERY_URL_BYTES {
                    return None;
                }
                let url = url::Url::parse(&link.href).ok()?;
                matches!(url.scheme(), "http" | "https").then_some((link, url))
            })
            .take(32)
            .filter(|(_, url)| !is_cdn_cgi_path(url.path()))
            .map(|(link, mut url)| {
                let text = format!("{} {}", link.href, link.text);
                let score = match &self.embedding {
                    Some(vector) => f64::from(dot_f32(vector, &embed(&text))),
                    None => terms(&text).intersection(&self.terms).count() as f64,
                };
                url.set_fragment(None);
                Candidate {
                    url: url.as_str().into(),
                    score,
                }
            })
            .collect();
        candidates.sort_unstable_by(|left, right| right.cmp(left));
        let mut distinct = HashSet::new();
        candidates.retain(|candidate| distinct.insert(Arc::clone(&candidate.url)));
        candidates
    }
}

#[derive(Default)]
struct Coverage {
    seen_terms: HashSet<String>,
    previous: f64,
}

impl Coverage {
    fn is_sufficient(
        &mut self,
        page_terms: HashSet<String>,
        query_terms: &HashSet<String>,
        pages: usize,
        config: &AdaptiveConfig,
    ) -> bool {
        let gain = page_terms.difference(&self.seen_terms).count() as f64
            / query_terms.len().max(1) as f64;
        self.seen_terms.extend(page_terms);
        let coverage = if query_terms.is_empty() {
            1.0
        } else {
            query_terms.intersection(&self.seen_terms).count() as f64 / query_terms.len() as f64
        };
        let consistency = if pages < 2 {
            1.0
        } else {
            1.0 - (gain - (coverage - self.previous)).abs().min(1.0)
        };
        let saturation = 1.0 - gain.min(1.0);
        let confidence = 0.5 * coverage + 0.3 * consistency + 0.2 * saturation;
        self.previous = coverage;
        confidence >= config.confidence_threshold || pages > 1 && gain < config.min_gain
    }
}

/// Crawls the seed and follows the highest-scoring candidates.
///
/// The window holds at most eight in-flight or uncommitted results. Results
/// commit in dispatch order even when fetches finish out of order.
/// Returns a failed page if the configuration is invalid.
pub async fn adaptive_crawl(
    pipeline: &Pipeline,
    start: &str,
    mut cfg: CrawlerRunConfig,
) -> Vec<CrawlResult> {
    if let Err(error) = cfg.validate() {
        return vec![CrawlResult::failure_with_code(
            start,
            FailureCode::InvalidOptions,
            error,
        )];
    }
    let adaptive = Arc::new(cfg.adaptive.take().unwrap_or_default());
    cfg.deep = None;
    let query = Arc::new(Query::new(&adaptive));
    let mut frontier = Frontier::default();
    frontier.offer(Candidate {
        url: crate::deep::seed_url(pipeline, start).into(),
        score: 1.0,
    });

    let mut visited = HashSet::new();
    let mut coverage = Coverage::default();
    let mut results = Vec::new();
    let mut next_dispatch = 0;
    let mut started: HashMap<Id, Started> = HashMap::new();
    let mut inflight = JoinSet::new();
    let mut finished = BTreeMap::new();

    'crawl: loop {
        let window = pipeline.memory.limit().clamp(1, SCORE_WINDOW);
        let outstanding_limit = window.min(adaptive.max_pages - results.len());
        while inflight.len() + finished.len() < outstanding_limit {
            let Some(url) = frontier.pop_best() else {
                break;
            };
            if !visited.insert(Arc::clone(&url)) {
                continue;
            }
            let handle = inflight.spawn(fetch_page(pipeline, &cfg, Arc::clone(&url)));
            started.insert(
                handle.id(),
                Started {
                    seq: next_dispatch,
                    url,
                },
            );
            next_dispatch += 1;
        }

        let Some(joined) = inflight.join_next_with_id().await else {
            break;
        };
        let (id, result) = match joined {
            Ok((id, result)) => (id, Ok(result)),
            Err(error) => (error.id(), Err(error)),
        };
        let flight = started.remove(&id).expect("tracked adaptive page");
        let result = result.unwrap_or_else(|error| {
            tracing::warn!(%id, panicked = error.is_panic(), "adaptive crawl task failed");
            CrawlResult::failure_with_code(
                flight.url.as_ref(),
                FailureCode::NoPage,
                "crawl task failed",
            )
        });
        finished.insert(flight.seq, result);

        while let Some(result) = finished.remove(&results.len()) {
            let pages = results.len() + 1;
            if pages == adaptive.max_pages {
                results.push(result);
                break 'crawl;
            }
            let scoring = Arc::clone(&query);
            let config = Arc::clone(&adaptive);
            let (result, updated_coverage, candidates) = crawl4rs_core::run_cpu(move || {
                let page_terms = terms(&result.markdown.raw);
                let complete = coverage.is_sufficient(page_terms, &scoring.terms, pages, &config);
                let candidates = (!complete).then(|| scoring.score_links(&result));
                (result, coverage, candidates)
            })
            .await;
            results.push(result);
            let Some(candidates) = candidates else {
                break 'crawl;
            };
            coverage = updated_coverage;
            for candidate in candidates
                .into_iter()
                .filter(|candidate| !visited.contains(&candidate.url))
                .take(adaptive.top_k_links)
            {
                frontier.offer(candidate);
            }
        }
    }
    inflight.shutdown().await;
    results
}

fn fetch_page(
    pipeline: &Pipeline,
    cfg: &CrawlerRunConfig,
    url: Arc<str>,
) -> impl Future<Output = CrawlResult> + Send + 'static {
    let pipeline = pipeline.clone();
    let cfg = cfg.clone();
    crawl4rs_core::request_signing::inherit_request_audit(
        crawl4rs_core::request_signing::current_request_audit(),
        async move { pipeline.arun(&url, &cfg).await },
    )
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
    vec
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_replaces_a_duplicate_with_its_best_score() {
        let mut frontier = Frontier::default();
        for (url, score) in [("b", 1.0), ("a", 2.0), ("b", 2.0), ("b", 0.0), ("c", 1.0)] {
            frontier.offer(Candidate {
                url: url.into(),
                score,
            });
        }
        for expected in ["a", "b", "c"] {
            assert_eq!(frontier.pop_best().as_deref(), Some(expected));
        }
        assert!(frontier.pop_best().is_none());
        assert!(frontier.scores.is_empty());
    }

    #[test]
    fn a_full_frontier_keeps_the_strongest_candidates() {
        let mut frontier = Frontier::default();
        for index in 0..FRONTIER_CAPACITY {
            frontier.offer(Candidate {
                url: format!("candidate-{index}").into(),
                score: index as f64,
            });
        }
        frontier.offer(Candidate {
            url: "weak".into(),
            score: -1.0,
        });
        frontier.offer(Candidate {
            url: "strong".into(),
            score: FRONTIER_CAPACITY as f64,
        });
        assert!(!frontier.scores.contains_key("weak"));
        assert!(!frontier.scores.contains_key("candidate-0"));
        assert_eq!(frontier.scores.len(), FRONTIER_CAPACITY);
        assert_eq!(frontier.ranked.len(), FRONTIER_CAPACITY);
        assert_eq!(frontier.pop_best().as_deref(), Some("strong"));
    }
}
