use crawl4rs_core::{CrawlerRunConfig, Pipeline};
use crawl4rs_core::CrawlResult;
use crawl4rs_simd::dot_f32;
use std::collections::{HashMap, HashSet};

pub async fn adaptive_crawl(pipeline: &Pipeline, start: &str, cfg: CrawlerRunConfig) -> Vec<CrawlResult> {
    let adaptive = cfg.adaptive.clone().unwrap_or_default();
    let query_terms = terms(&adaptive.query);
    let mut seen_terms: HashSet<String> = HashSet::new();
    let mut results = Vec::new();
    let mut frontier = vec![(start.to_string(), 1.0f64)];
    let mut visited = HashSet::new();
    let mut prev_coverage = 0.0f64;
    let query_vec = embed(&adaptive.query);
    while results.len() < adaptive.max_pages {
        frontier.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        let Some((url, _)) = frontier.pop() else { break };
        if !visited.insert(url.clone()) {
            continue;
        }
        let mut one = cfg.clone();
        one.adaptive = None;
        one.deep = None;
        one.fetch_mode = crawl4rs_core::FetchMode::Http;
        let result = pipeline.arun(&url, &one).await;
        let page_terms = terms(&format!("{} {}", result.markdown.raw, result.plain_text()));
        let new_terms: HashSet<String> = page_terms.difference(&seen_terms).cloned().collect();
        let gain = new_terms.len() as f64 / query_terms.len().max(1) as f64;
        seen_terms.extend(page_terms.iter().cloned());
        results.push(result);
        let coverage = if query_terms.is_empty() {
            1.0
        } else {
            query_terms.intersection(&seen_terms).count() as f64 / query_terms.len() as f64
        };
        let consistency = if results.len() < 2 {
            1.0
        } else {
            1.0 - (gain - (coverage - prev_coverage)).abs().min(1.0)
        };
        let saturation = 1.0 - gain.min(1.0);
        let confidence = 0.5 * coverage + 0.3 * consistency + 0.2 * saturation;
        prev_coverage = coverage;
        if confidence >= adaptive.confidence_threshold || gain < adaptive.min_gain && !results.is_empty() && results.len() > 1 {
            break;
        }
        if let Some(last) = results.last() {
            let mut scored = Vec::new();
            for link in last.links.internal.iter().take(32) {
                let link_vec = embed(&format!("{} {}", link.href, link.text));
                let score = if adaptive.use_embeddings {
                    dot_f32(&query_vec, &link_vec) as f64
                } else {
                    terms(&format!("{} {}", link.href, link.text))
                        .intersection(&query_terms)
                        .count() as f64
                };
                scored.push((link.href.clone(), score));
            }
            scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
            for (href, score) in scored.into_iter().take(adaptive.top_k_links) {
                frontier.push((href, score));
            }
        }
    }
    results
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
