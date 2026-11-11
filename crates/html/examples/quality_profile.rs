//! Offline, deterministic content processor benchmark. Build in release mode.
//! Usage: quality_profile [minimum_input_bytes] [iterations]
use crawl4rs_core::{CrawlerRunConfig, FetchedPage, PageProcessor};
use crawl4rs_html::HtmlProcessor;
use std::{hint::black_box, time::Instant};
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let bytes: usize = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(100_000);
    let iterations: usize = args.get(2).and_then(|v| v.parse().ok()).unwrap_or(20);
    let block = "<section><h2>多语言文档</h2><p>中文正文没有空格。日本語の文章。مرحبا بالعالم English text with <em>inline</em> formatting.</p><ul><li>第一项</li><li>Second item</li></ul><pre><code class=\"language-rust\">let x: Vec&lt;String&gt; = vec![];</code></pre><a href=\"/next?q=1&amp;b=2\">链接</a></section>";
    let html = format!(
        "<!doctype html><html><body><main>{}</main></body></html>",
        block.repeat(bytes.div_ceil(block.len()))
    );
    let page = FetchedPage {
        body: html.into_bytes(),
        url: "https://example.com/docs".into(),
        final_url: "https://example.com/docs".into(),
        ..Default::default()
    };
    let cfg = CrawlerRunConfig::default();
    black_box(HtmlProcessor.process(&page, &cfg));
    let started = Instant::now();
    for _ in 0..iterations {
        black_box(HtmlProcessor.process(&page, &cfg));
    }
    println!(
        "input_bytes={} iterations={} elapsed_ms={:.3} ms_per_page={:.3}",
        page.body.len(),
        iterations,
        started.elapsed().as_secs_f64() * 1000.0,
        started.elapsed().as_secs_f64() * 1000.0 / iterations as f64
    );
}
