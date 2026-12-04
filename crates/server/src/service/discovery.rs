//! URL selection for links and sitemaps discovered by regional workers.

use super::{CrawlSpec, MAX_CRAWL_PAGES};
use crawl4rs_core::{
    LinkSet, PathFilter, discovery_url_key, host_name, host_of_url, parse_canonical_http_url,
    registrable_host,
};
use std::{collections::HashSet, sync::Arc};

pub(super) struct DiscoveryFilter {
    spec: Arc<CrawlSpec>,
    allow_domains: Vec<String>,
    block_domains: Vec<String>,
    paths: PathFilter,
}

impl DiscoveryFilter {
    pub(super) fn new(spec: Arc<CrawlSpec>) -> Self {
        fn normalize_domains(domains: &[String]) -> Vec<String> {
            domains
                .iter()
                .map(|domain| domain.trim().trim_start_matches('.').to_ascii_lowercase())
                .collect()
        }

        Self {
            allow_domains: normalize_domains(&spec.allow_domains),
            block_domains: normalize_domains(&spec.block_domains),
            paths: PathFilter::new(
                &spec.include_paths,
                &spec.exclude_paths,
                spec.regex_on_full_url,
            ),
            spec,
        }
    }

    pub(super) fn child_urls(&self, page_url: &str, links: &LinkSet) -> Vec<String> {
        self.urls(
            page_url,
            links
                .internal
                .iter()
                .chain(&links.external)
                .map(|link| link.href.as_str()),
        )
    }

    pub(super) fn urls<'a>(
        &self,
        page_url: &str,
        urls: impl IntoIterator<Item = &'a str>,
    ) -> Vec<String> {
        let spec = &self.spec;
        let page_host = if spec.include_external {
            None
        } else if spec.allow_subdomains {
            host_of_url(page_url)
        } else {
            host_name(page_url)
        };
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        for href in urls {
            let Some(url) = parse_canonical_http_url(href) else {
                continue;
            };
            let Some(raw_host) = url.host_str() else {
                continue;
            };
            let host = raw_host.trim_end_matches('.');
            let in_scope = spec.include_external
                || if spec.allow_subdomains {
                    page_host.as_deref() == Some(registrable_host(raw_host).as_str())
                } else {
                    page_host.as_deref() == Some(host)
                };
            if !in_scope {
                continue;
            }
            if !self.allow_domains.is_empty() && !domain_matches(host, &self.allow_domains) {
                continue;
            }
            if domain_matches(host, &self.block_domains) || !self.paths.allows(&url, url.as_str()) {
                continue;
            }
            let url: String = url.into();
            let key = if spec.deduplicate_similar || spec.ignore_query {
                discovery_url_key(&url, spec.deduplicate_similar, spec.ignore_query)
            } else {
                url.clone()
            };
            if seen.insert(key) {
                out.push(url);
                if out.len() == MAX_CRAWL_PAGES {
                    break;
                }
            }
        }
        out
    }
}

fn domain_matches(host: &str, domains: &[String]) -> bool {
    domains.iter().any(|domain| {
        host == domain
            || host
                .strip_suffix(domain)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::spec_from;
    use crawl4rs_core::{CrawlerRunConfig, DeepCrawlConfig, Link};

    #[test]
    fn children_stay_on_the_site_and_inside_the_depth() {
        let mut cfg = CrawlerRunConfig {
            deep: Some(DeepCrawlConfig {
                max_depth: 1,
                max_pages: 10,
                allow_domains: vec![" .EXAMPLE.COM ".into()],
                block_domains: vec![" .ADS.EXAMPLE.COM ".into()],
                ..DeepCrawlConfig::default()
            }),
            ..Default::default()
        };
        let (spec, limit) = spec_from(&mut cfg);
        assert_eq!(limit, 10);
        assert!(cfg.deep.is_none());
        let links = LinkSet {
            internal: vec![
                Link {
                    href: "https://www.example.com/next#x".into(),
                    ..Link::default()
                },
                Link {
                    href: "https://ads.example.com/ad".into(),
                    ..Link::default()
                },
                Link {
                    href: "file:///etc/passwd".into(),
                    ..Link::default()
                },
            ],
            external: vec![Link {
                href: "https://notexample.com/out".into(),
                ..Link::default()
            }],
        };
        assert!(spec.follows_links(0));
        assert!(!spec.follows_links(1));
        let mut extended = spec.clone();
        extended.allow_subdomains = true;
        let exact_host = DiscoveryFilter::new(Arc::new(spec));
        assert!(
            exact_host
                .child_urls("https://example.com/a", &links)
                .is_empty(),
            "subdomains require explicit opt-in"
        );
        let subdomains = DiscoveryFilter::new(Arc::new(extended.clone()));
        assert_eq!(
            subdomains.child_urls("https://example.com/a", &links),
            vec!["https://www.example.com/next".to_string()]
        );
        extended.include_external = true;
        let external = DiscoveryFilter::new(Arc::new(extended));
        assert_eq!(
            external.child_urls("https://example.com/a", &links),
            vec!["https://www.example.com/next".to_string()]
        );
    }

    #[test]
    fn regional_discovery_ignores_queries_without_rewriting_the_fetch_url() {
        let mut cfg = CrawlerRunConfig {
            deep: Some(DeepCrawlConfig {
                ignore_query: true,
                include_paths: vec![r"\?from=[a-z]+$".into()],
                regex_on_full_url: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let (spec, _) = spec_from(&mut cfg);
        let links = [
            "https://example.com/item?from=first#intro",
            "https://example.com/item?from=second",
            "https://example.com/other?from=third",
            "https://example.com/ignored?ref=unknown",
        ];
        assert_eq!(
            DiscoveryFilter::new(Arc::new(spec)).urls("https://example.com/", links),
            [
                "https://example.com/item?from=first",
                "https://example.com/other?from=third"
            ]
        );
    }
}
