//! Crawl a local page through the composition root: scheduler, cache, HTML, and HTTP.

use crawl4rs::{CacheMode, Crawler, CrawlerRunConfig, FetchMode, Options};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;

const JSON_PAYLOAD: &str = "{\n  \"example\": \"<meta charset='windows-1252'><em>原始文字</em> &amp;\",\n  \"values\": [1, 2]\n}\n";
const NDJSON_PAYLOAD: &str = "{\"name\":\"First <em>literal</em>\"}\r\n{\"name\":\"第二条\"}\n";

async fn serve_with_policy_status(policy_status: u16) -> u16 {
    serve_with_policy(policy_status, b"User-agent: *\nDisallow: /private\n").await
}

async fn serve_with_policy(policy_status: u16, robots: &'static [u8]) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| async move {
                    let html = b"<html><head><title>Hello</title></head><body><h1>Integration</h1><p>Page body.</p></body></html>";
                    if req.uri().path() == "/sitemap-alias" {
                        return Ok::<_, Infallible>(
                            Response::builder()
                                .status(302)
                                .header("location", "/sitemap-article?a=1&b=2")
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        );
                    }
                    let (content_type, body) = match req.uri().path() {
                        "/robots.txt" => ("text/plain", String::from_utf8_lossy(robots).replace("{port}", &port.to_string()).into_bytes()),
                        "/.well-known/tdmrep.json" => ("application/json", br#"[{"location":"/large-fit-artifact$","tdm-reservation":0}]"#.to_vec()),
                        "/sitemap.xml" => ("application/xml", format!("<sitemapindex><sitemap><loc>http://127.0.0.1:{port}/working.xml</loc></sitemap><sitemap><loc>http://127.0.0.1:{port}/missing.xml</loc></sitemap></sitemapindex>").into_bytes()),
                        "/working.xml" => ("application/xml", format!("<sm:urlset xmlns:sm='http://www.sitemaps.org/schemas/sitemap/0.9'><sm:url><sm:loc>http://127.0.0.1:{port}/sitemap-article?a=1&amp;b=2</sm:loc></sm:url></sm:urlset>").into_bytes()),
                        "/slow-sitemap.xml" => {
                            tokio::time::sleep(std::time::Duration::from_secs(8)).await;
                            ("application/xml", b"<urlset></urlset>".to_vec())
                        }
                        "/large.xml" => {
                            use std::fmt::Write;
                            let mut sitemap = String::from("<urlset>");
                            for page in 0..4100 {
                                write!(sitemap, "<url><loc>http://127.0.0.1:{port}/entry-{page:04}</loc></url>").unwrap();
                            }
                            sitemap.push_str("</urlset>");
                            ("application/xml", sitemap.into_bytes())
                        }
                        "/sitemap-article" if req.uri().query() == Some("a=1&b=2") => ("text/html", b"<html><body><article><h1>Recovered sitemap article</h1><p>This document is discoverable only through the working child sitemap.</p></article></body></html>".to_vec()),
                        "/seed-with-query" => ("text/html", br#"<html><body><main><a href="/seed-with-query?alternate=1">Same seed with another query</a><a href="/second">Second independent document</a></main></body></html>"#.to_vec()),
                        "/redirect-queue" => ("text/html", br#"<html><body><main><a href="/sitemap-alias">Article alias</a><a href="/sitemap-article?a=1&amp;b=2">Direct article link</a><a href="/second">Second independent document</a></main></body></html>"#.to_vec()),
                        "/head-pagination" => ("text/html", br#"<html><head><base href="/collection/"><link rel="NEXT" href="?page=2"></head><body><article><h1>Product collection</h1><p>The next page is declared in the document head.</p><a href="/about">About our company</a></article></body></html>"#.to_vec()),
                        "/collection/" if req.uri().query() == Some("page=2") => ("text/html", br#"<html><body><article><h1>Second collection page</h1><p>The publisher exposes this page through its pagination declaration.</p></article></body></html>"#.to_vec()),
                        "/native.md" => ("text/markdown", "# 原生文档\n\n正文和 [链接](next)\n\n`[code](untouched)`\n".as_bytes().to_vec()),
                        "/published-video" | "/video-catalog" | "/subscription-video" => {
                            let subscribed = req.uri().path() == "/subscription-video";
                            let path = if subscribed { "/subscription-video" } else { "/published-video" };
                            ("text/html", format!(r#"<html><head><title>Publisher title</title></head><body><nav>Sign in or browse</nav>
                            <main id="app"></main><div itemscope itemtype="https://schema.org/VideoObject" itemid="http://127.0.0.1:{port}{path}">
                            <meta itemprop="name" content="A visit to the wildlife park">
                            <meta itemprop="description" content="The publisher describes a documented visit to the wildlife park and explains how the animals are cared for.">
                            <meta itemprop="duration" content="PT4M27S"><meta itemprop="requiresSubscription" content="{subscribed}">
                            <span itemscope itemprop="author"><meta itemprop="name" content="Publisher author"></span></div>
                            <script src="/assets/player.js"></script></body></html>"#).into_bytes())
                        }
                        "/plain" => ("text/plain", "a < b 与 C# *literal*".as_bytes().to_vec()),
                        "/document.json" => ("application/vnd.example+json; charset=windows-1252", JSON_PAYLOAD.as_bytes().to_vec()),
                        "/malformed.json" => ("application/json", b"{\"value\": [1,".to_vec()),
                        "/records.ndjson" => ("application/x-ndjson", NDJSON_PAYLOAD.as_bytes().to_vec()),
                        "/capped.ndjson" => {
                            let mut body = NDJSON_PAYLOAD.as_bytes().to_vec();
                            body.extend_from_slice(b"{\"name\":\"unfinished ");
                            body.resize(crawl4rs::MAX_BODY_BYTES - 1, b'x');
                            body.extend_from_slice("字\"}\n".as_bytes());
                            ("application/ndjson", body)
                        }
                        "/malformed.ndjson" => ("application/x-ndjson", b"{\"ok\":true}\n{\"bad\":]\n".to_vec()),
                        "/large-fit-artifact" => ("text/html", format!(
                            "<html><body><article><h1>Publisher article</h1><p class=\"{}\">This complete public article has an oversized HTML attribute.</p><p>Final paragraph available in Markdown.</p></article></body></html>",
                            "x".repeat(310_000)
                        ).into_bytes()),
                        "/readable.pdf" => ("text/html; charset=utf-8", html.to_vec()),
                        "/reserved.pdf" => ("text/html; charset=utf-8", br#"<html><head><meta name="tdm-reservation" content="1"></head><body><p>Reserved content.</p></body></html>"#.to_vec()),
                        "/missing-report.pdf" => ("application/pdf", b"Missing report".to_vec()),
                        "/records.csv" => ("application/octet-stream", b"Record,Value\nVerified entry,42\n".to_vec()),
                        "/capped.csv" => {
                            let mut body = b"Record,Value\nVerified entry,42\nUnfinished entry,\"with an embedded\n".to_vec();
                            body.resize(crawl4rs::MAX_BODY_BYTES + 32, b'x');
                            body.extend_from_slice(b"\"\n");
                            ("text/csv", body)
                        }
                        "/large.pdf" => ("application/pdf", large_pdf()),
                        "/capped.pdf" => {
                            let mut body = b"%PDF-1.4\n".to_vec();
                            body.resize(crawl4rs::MAX_PDF_BODY_BYTES + 32, b'x');
                            ("application/pdf", body)
                        }
                        "/frame-host" | "/empty-frame-host" => ("text/html", format!(r#"<html><body><main><h1>Frame host document</h1><iframe id="details" title="Embedded report" src="/embed/{}"></iframe><iframe sandbox srcdoc="<p>Opaque child content</p>"></iframe></main></body></html>"#, if req.uri().path() == "/frame-host" { "child" } else { "empty" }).into_bytes()),
                        "/embed/empty" => ("text/html", b"<html><body></body></html>".to_vec()),
                        "/embed/child" => ("text/html", br#"<html><head><base href="/published/"></head><body><article><h2>Embedded report</h2><p>The publisher supplied details in the embedded report.</p><a href="report">Report source</a><iframe src="/embed/nested"></iframe></article></body></html>"#.to_vec()),
                        "/embed/nested" => ("text/html", br#"<html><body><main><h2>Nested field notes</h2><p>These are the notes in the nested document.</p><a href="notes">Notes source</a></main></body></html>"#.to_vec()),
                        "/publisher-fragment" => ("text/html", b"<div><p>Schedule a public consultation with an adviser in your local office.</p><label>Choose a time</label></div>".to_vec()),
                        "/title-only" => ("text/html", b"<head><title>This is a title with enough words to look superficially like readable text outside the returned document body</title></head>".to_vec()),
                        "/localized-report" => ("text/html", r#"<html><head><title>Redirecting…</title><script>const locale = 'en'; location.replace('/' + locale + location.pathname + location.search);</script></head><body></body></html>"#.as_bytes().to_vec()),
                        "/en/localized-report" => ("text/html", br#"<html><body><main><h1>Localized publisher report</h1><p>The report documents how the site publishes public regional updates and describes the full results for readers in the selected language.</p></main></body></html>"#.to_vec()),
                        "/delayed" => ("text/html", br#"<html><body><p id="content">Waiting for the document content.</p><script>setTimeout(()=>fetch('/api').then(r=>r.text()).then(t=>document.getElementById('content').textContent=t),20)</script></body></html>"#.to_vec()),
                        "/lazy-shell" => ("text/html", format!(r#"<!doctype html><body style="min-height: 4000px"><nav>{}</nav><main id="app"></main><script>addEventListener('scroll', () => {{ setTimeout(() => {{ document.getElementById('app').innerHTML = '<article><h1>Recovered lazy article</h1><p>This article was mounted after scrolling and contains the actual requested page content.</p></article>'; }}, 500); }}, {{once: true}});</script></body>"#, "Account links, documentation, customer service and navigation. ".repeat(12)).into_bytes()),
                        "/spinner-shell" | "/spinner-stuck" => ("text/html", format!(r#"<!doctype html><body><div>{}</div><div id="profileDetail"></div>
                            <img src="/ajax-loader.gif"><script>
                            if (location.pathname === '/spinner-shell') setTimeout(() => {{
                                document.querySelector('#profileDetail').innerHTML = '<h1>Recovered directory profile</h1><p>The directory supplied these public business details after the original HTML finished loading.</p>';
                                document.querySelector('img').remove();
                            }}, 900);
                            </script></body>"#, "Account links, documentation, customer service and navigation. ".repeat(12)).into_bytes()),
                        "/selector-hydration" => ("text/html", format!(r#"<!doctype html><html><body><article>{}</article><main><section id="requested"></section><section id="never-filled"></section></main><script>setTimeout(() => {{ document.querySelector('#requested').innerHTML = '<h1>Requested hydrated section</h1><p>This is the specific content requested by the caller.</p>'; }}, 650);</script></body></html>"#, "Outside the requested section. This server-rendered introduction is readable but irrelevant to the CSS selection. ".repeat(8)).into_bytes()),
                        "/selector-repeated-deferred" => ("text/html", format!(r#"<!doctype html><html><head><script defer src="/slow-defer.js"></script></head><body><article>{}</article><main><section class="requested"></section><section class="requested" id="second"></section></main><script>document.querySelector('#second').innerHTML = '<h1>Second selected section is ready</h1><p>The first match stays empty while the second match supplies the requested content.</p>';</script></body></html>"#, "Unselected article text remains readable in the initial response. ".repeat(8)).into_bytes()),
                        "/placeholder-shell" => ("text/html", br#"<!doctype html><html><body><main id="app"></main><script>
                            document.querySelector('main').innerHTML = '<svg><defs><g id="countdown"><text>5 4 3 2 1</text></g></defs></svg><img src="/loader_beige.gif" alt="Loading">';
                            </script></body></html>"#.to_vec()),
                        "/open-shadow" => ("text/html", br#"<!doctype html><html><body><main id="app"></main><script>
                            setTimeout(() => {
                              const outer = document.createElement('search-results');
                              outer.innerHTML = '<p slot="summary">Assigned result summary.</p><p>Unassigned text is hidden by composition.</p>';
                              outer.attachShadow({mode:'open'}).innerHTML = '<slot name="summary">Fallback summary is hidden.</slot><search-card></search-card>';
                              outer.shadowRoot.querySelector('search-card').attachShadow({mode:'open'}).innerHTML = '<article id="shadow-result"><h1>Nested shadow result</h1><p>The actual search result is composed from a nested open shadow tree and remains visible in the browser.</p></article>';
                              document.querySelector('main').append(outer);
                            }, 350);
                            </script></body></html>"#.to_vec()),
                        "/slow-hydration" => ("text/html", br#"<!doctype html><html><body><main id="app"></main><script>
                            const root = document.querySelector('main');
                            root.innerHTML = '<div role="toolbar"><button>Filter results by location and category</button><button>Sort results by date, availability, popularity or distance</button><button>Save search preferences to your account</button></div>';
                            fetch('/slow-hydration-api').then(r => r.text()).then(t => {
                                root.dataset.result = t;
                                const renderer = document.createElement('script');
                                renderer.src = '/slow-hydration-render.js';
                                document.head.append(renderer);
                            });
                            </script></body></html>"#.to_vec()),
                        "/slow-hydration-api" => {
                            tokio::time::sleep(std::time::Duration::from_millis(6800)).await;
                            ("text/plain", br#"<article><h1>Delayed search results are available</h1><p>This is the actual result list supplied by the page API after the initial interface appeared.</p></article>"#.to_vec())
                        }
                        "/slow-hydration-render.js" => {
                            tokio::time::sleep(std::time::Duration::from_millis(1600)).await;
                            ("text/javascript", br#"const target = document.querySelector('main'); target.innerHTML = target.dataset.result;"#.to_vec())
                        }
                        "/idle-hydration" => ("text/html", br#"<!doctype html><html><body><main id="app"></main><script>
                            setTimeout(() => { document.querySelector('main').innerHTML = '<article><h1>Article available without a network request</h1><p>The client renders this complete article after a timer. The browser network has already been idle since the document loaded.</p></article>'; }, 2700);
                            </script></body></html>"#.to_vec()),
                        "/article-after-index" => ("text/html", br#"<!doctype html><main id="app"></main><script>
                            document.querySelector('main').innerHTML = '<header><h1>Documentation for the example provider and all integrations, ordered by availability, edition, and release version</h1></header><nav>Resource index</nav><article><div id="document-content"></div></article>';
                            setTimeout(() => {
                                document.querySelector('#document-content').innerHTML = '<h2>Recovered resource documentation</h2><p>The resource configures a stable address assignment and publishes it for consumers of the provider.</p>';
                            }, 900);
                            </script>"#.to_vec()),
                        "/deferred-shell" => ("text/html", br#"<!doctype html><html><head><script defer src="/slow-defer.js"></script></head><body><main id="app"></main><script>document.querySelector('main').innerHTML = '<article><h1>Article available before the load event</h1><p>The main document already contains the full article while an unrelated deferred script has not returned.</p></article>';</script></body></html>"#.to_vec()),
                        "/latency-shell" => ("text/html", br#"<!doctype html><html><head><script defer src="/latency-script.js"></script></head><body><main></main><script>document.querySelector('main').innerHTML = '<article><h1>Stable synthetic article</h1><p>The fixture contains complete stable document text even while a deferred script is outstanding. This text must be preserved.</p></article>';</script></body></html>"#.to_vec()),
                        "/latency-script.js" | "/latency-slow" => {
                            tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                            if req.uri().path() == "/latency-script.js" {
                                ("text/javascript", Vec::new())
                            } else {
                                ("text/html", html.to_vec())
                            }
                        }
                        "/alternative-main-shell" => ("text/html", br#"<!doctype html><html><head><script defer src="/slow-defer.js"></script></head><body><main hidden></main><main id="app"></main><script>document.querySelector('#app').innerHTML = '<article><h1>Second visible region</h1><p>The full report has arrived in the visible content region while an unrelated deferred script is still pending.</p></article>';</script></body></html>"#.to_vec()),
                        "/slow-defer.js" => {
                            tokio::time::sleep(std::time::Duration::from_secs(8)).await;
                            ("text/javascript", Vec::new())
                        }
                        "/post-load-request" => ("text/html", br#"<!doctype html><html><body><main><p id="content">Waiting for the asynchronous result.</p></main><script>addEventListener('load', () => { fetch('/slow-api').then(r => r.text()).then(t => document.querySelector('#content').textContent = t); });</script></body></html>"#.to_vec()),
                        "/slow-api" => {
                            tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                            ("text/plain", b"The post-load API returned the expected complete article content.".to_vec())
                        }
                        "/api" => ("text/plain", b"The asynchronously loaded article is now available.".to_vec()),
                        "/feed" => ("application/rss+xml", "<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>Feed</title><item><title>订阅正文</title><link>https://example.com/post</link><description>内容摘要</description></item></channel></rss>".as_bytes().to_vec()),
                        "/legacy" => ("text/html; charset=gb18030", b"<html><body><p>".iter().copied().chain([0xd6,0xd0,0xce,0xc4,0xb2,0xe2,0xca,0xd4]).chain(b"</p></body></html>".iter().copied()).collect()),
                        _ => ("text/html; charset=utf-8", html.to_vec()),
                    };
                    let response = Response::builder()
                        .status(match req.uri().path() {
                            "/robots.txt" => policy_status,
                            "/missing.xml" => 404,
                            "/missing-report.pdf" => 404,
                            _ => 200,
                        })
                        .header("content-type", content_type)
                        .body(Full::new(Bytes::from(body)))
                        .unwrap();
                    Ok::<_, Infallible>(response)
                });
                let _ = http1::Builder::new().serve_connection(io, service).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn json_documents_preserve_literal_markup_and_reject_invalid_data() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let base = format!("http://127.0.0.1:{port}");
    let config = CrawlerRunConfig::default();
    let json = crawler
        .arun(&format!("{base}/document.json"), config.clone())
        .await
        .remove(0);
    assert!(json.success, "{}", json.error_message);
    assert_eq!(json.markdown.raw, JSON_PAYLOAD);
    let quality = json.content_quality.unwrap();
    assert_eq!(quality.input_format, "json");
    assert_eq!(quality.encoding, "UTF-8");
    assert_eq!(json.execution.unwrap().attempts.len(), 1);

    let invalid = crawler
        .arun(&format!("{base}/malformed.json"), config)
        .await
        .remove(0);
    assert!(!invalid.success);
    assert_eq!(invalid.status_code, Some(200));
    assert!(invalid.markdown.raw.is_empty());
    let report = invalid.execution.unwrap();
    assert_eq!(report.error_code.as_deref(), Some("content_rejected"));
    assert_eq!(report.parsing, "failed");
}

#[tokio::test]
async fn html_fragment_requires_extracted_body_content() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        ..Default::default()
    };
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/publisher-fragment"),
            cfg.clone(),
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("Schedule a public consultation")
    );
    let title_only = crawler
        .arun(&format!("http://127.0.0.1:{port}/title-only"), cfg)
        .await
        .remove(0);
    assert!(!title_only.success);
    assert!(title_only.markdown.raw.is_empty());
    assert_eq!(
        title_only.execution.unwrap().error_code.as_deref(),
        Some("content_rejected")
    );
}

#[tokio::test]
async fn ndjson_keeps_complete_records_when_the_tail_is_cut() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    for (path, truncated) in [("records.ndjson", false), ("capped.ndjson", true)] {
        let result = crawler
            .arun(
                &format!("http://127.0.0.1:{port}/{path}"),
                CrawlerRunConfig::default(),
            )
            .await
            .remove(0);
        assert!(result.success, "{path}: {}", result.error_message);
        assert_eq!(result.markdown.raw, NDJSON_PAYLOAD);
        let quality = result.content_quality.unwrap();
        assert_eq!(quality.input_format, "ndjson");
        assert_eq!(quality.truncated, truncated);
        assert!(!quality.decoding_errors);
    }
    let invalid = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/malformed.ndjson"),
            CrawlerRunConfig::default(),
        )
        .await
        .remove(0);
    assert!(!invalid.success);
    assert!(invalid.markdown.raw.is_empty());
    assert_eq!(
        invalid.execution.unwrap().error_code.as_deref(),
        Some("content_rejected")
    );
}

#[tokio::test]
async fn ordinary_crawl_recovers_a_complete_pdf_over_the_generic_body_limit() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/large.pdf"),
            CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(result.markdown.raw.contains("Complete publisher report"));
    let quality = result.content_quality.unwrap();
    assert_eq!(quality.input_format, "pdf");
    assert!(!quality.truncated);
}

fn large_pdf() -> Vec<u8> {
    use std::io::Write;

    let text = "BT /F1 12 Tf 20 100 Td (Complete publisher report) Tj ET";
    let objects = [
        "<< /Type /Catalog /Pages 2 0 R >>".into(),
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>".into(),
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 300 200] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>".into(),
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".into(),
        format!("<< /Length {} >>\nstream\n{text}\nendstream", text.len()),
    ];
    let mut pdf = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::new();
    for (index, object) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        writeln!(pdf, "{} 0 obj\n{object}\nendobj", index + 1).unwrap();
    }
    let padding = 11 * 1024 * 1024;
    offsets.push(pdf.len());
    writeln!(pdf, "6 0 obj\n<< /Length {padding} >>\nstream").unwrap();
    pdf.resize(pdf.len() + padding, b'x');
    pdf.extend_from_slice(b"\nendstream\nendobj\n");
    let xref = pdf.len();
    pdf.extend_from_slice(b"xref\n0 7\n0000000000 65535 f \n");
    for offset in offsets {
        writeln!(pdf, "{offset:010} 00000 n ").unwrap();
    }
    writeln!(
        pdf,
        "trailer\n<< /Size 7 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF"
    )
    .unwrap();
    pdf
}

#[tokio::test]
async fn capped_downloads_keep_complete_csv_records_and_report_incomplete_pdf() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        ..Default::default()
    };
    let csv = crawler
        .arun(&format!("http://127.0.0.1:{port}/capped.csv"), cfg.clone())
        .await
        .remove(0);
    assert!(csv.success, "{}", csv.error_message);
    assert!(csv.markdown.raw.contains("Verified entry"));
    assert!(!csv.markdown.raw.contains("Unfinished entry"));
    assert!(csv.content_quality.unwrap().truncated);
    let pdf = crawler
        .arun(&format!("http://127.0.0.1:{port}/capped.pdf"), cfg)
        .await
        .remove(0);
    assert!(!pdf.success);
    assert_eq!(pdf.status_code, Some(200));
    assert_eq!(
        pdf.execution.unwrap().error_code.as_deref(),
        Some("incomplete_body")
    );
    assert!(pdf.content_quality.unwrap().truncated);
}

#[tokio::test]
async fn compressed_http_documents_recover_and_preserve_complete_markdown() {
    use std::io::Write;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let first = b"<html><body><article><h1>Transport recovered</h1><p>The publisher supplied a complete article containing a final paragraph.";
    let last = b" Final paragraph from a complete response.</p></article></body></html>";
    let compress = |part| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(part).unwrap();
        encoder.finish().unwrap()
    };
    let mut gzip = compress(first);
    gzip.extend(compress(last));
    let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    let mut raw = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
    for part in [first.as_slice(), last.as_slice()] {
        zlib.write_all(part).unwrap();
        raw.write_all(part).unwrap();
    }
    let mut stacked = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    stacked.write_all(&gzip).unwrap();
    let mut zstd = Vec::new();
    for part in [first.as_slice(), last.as_slice()] {
        // Single-segment Zstandard frame with one raw final block.
        zstd.extend_from_slice(&[
            0x28,
            0xb5,
            0x2f,
            0xfd,
            0x20,
            u8::try_from(part.len()).unwrap(),
        ]);
        let header = ((part.len() as u32) << 3) | 1;
        zstd.extend_from_slice(&header.to_le_bytes()[..3]);
        zstd.extend_from_slice(part);
    }
    let compressed = Arc::new([
        Bytes::from(gzip),
        Bytes::from(zlib.finish().unwrap()),
        Bytes::from(raw.finish().unwrap()),
        Bytes::from(zstd),
        Bytes::from(stacked.finish().unwrap()),
    ]);
    let attempts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let server_attempts = attempts.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let compressed = compressed.clone();
            let attempts = server_attempts.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                    let mut response = Response::builder();
                    let body = match request.uri().path() {
                        "/robots.txt" => {
                            response = response.header("content-type", "text/plain");
                            Bytes::from_static(b"User-agent: *\nAllow: /\n")
                        }
                        "/gzip" | "/zstd" => {
                            let (encoding, body, count, missing) =
                                if request.uri().path() == "/gzip" {
                                    ("gzip", &compressed[0], &attempts[0], 4)
                                } else {
                                    ("zstd", &compressed[3], &attempts[1], 1)
                                };
                            response = response
                                .header("content-type", "text/html")
                                .header("content-encoding", encoding);
                            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                                body.slice(..body.len() - missing)
                            } else {
                                body.clone()
                            }
                        }
                        "/zlib" | "/raw" => {
                            response = response
                                .header("content-type", "text/html")
                                .header("content-encoding", "deflate");
                            let index = if request.uri().path() == "/zlib" {
                                1
                            } else {
                                2
                            };
                            compressed[index].clone()
                        }
                        "/stacked" | "/stacked-fields" => {
                            response = response.header("content-type", "text/html");
                            response = if request.uri().path() == "/stacked-fields" {
                                response
                                    .header("content-encoding", "gzip")
                                    .header("content-encoding", "deflate")
                            } else {
                                response.header("content-encoding", "gzip, deflate")
                            };
                            compressed[4].clone()
                        }
                        "/unknown-coding" => {
                            response = response.header("content-encoding", "unknown");
                            Bytes::from_static(first)
                        }
                        _ => {
                            response = response.status(404);
                            Bytes::new()
                        }
                    };
                    std::future::ready(Ok::<_, Infallible>(response.body(Full::new(body)).unwrap()))
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    for (path, expected_attempts) in [
        ("gzip", 2),
        ("zlib", 1),
        ("raw", 1),
        ("zstd", 2),
        ("stacked", 1),
        ("stacked-fields", 1),
    ] {
        let result = crawler
            .arun(
                &format!("{base}/{path}"),
                CrawlerRunConfig {
                    max_retries: 1,
                    page_timeout_ms: 6000,
                    ..Default::default()
                },
            )
            .await
            .remove(0);
        assert!(result.success, "{path}: {}", result.error_message);
        assert!(
            result
                .markdown
                .raw
                .contains("Final paragraph from a complete response."),
            "{path}: {}",
            result.markdown.raw
        );
        let report = result.execution.unwrap();
        assert_eq!(report.attempts.len(), expected_attempts, "{path}");
        assert!(report.attempts.iter().all(|attempt| attempt.mode == "http"));
    }
    let unknown = crawler
        .arun(
            &format!("{base}/unknown-coding"),
            CrawlerRunConfig {
                max_retries: 1,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(!unknown.success);
    assert!(
        unknown
            .error_message
            .contains("unsupported HTTP response content coding")
    );
    assert_eq!(unknown.execution.unwrap().attempts.len(), 1);
    assert!(
        attempts
            .iter()
            .all(|count| count.load(Ordering::SeqCst) == 2)
    );
    server.abort();
}

#[tokio::test]
async fn model_summary_accepts_complete_markdown_when_only_fit_html_is_capped() {
    use crawl4rs_core::{
        ContentPurpose, CrawlError, FetchRequest, FetchedPage, Fetcher, LlmClient,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct ModelProbe(AtomicUsize);
    #[async_trait::async_trait]
    impl LlmClient for ModelProbe {
        async fn complete(&self, prompt: &str) -> Result<String, CrawlError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            assert!(prompt.contains("Final paragraph available in Markdown."));
            Ok("Complete summary".into())
        }
    }
    struct TruncatedResponse(Arc<dyn Fetcher>);
    #[async_trait::async_trait]
    impl Fetcher for TruncatedResponse {
        async fn fetch(&self, request: FetchRequest) -> Result<FetchedPage, CrawlError> {
            let mut page = self.0.fetch(request).await?;
            if page.final_url.ends_with("/large-fit-artifact") || page.final_url.ends_with("/plain")
            {
                page.truncated = true;
            }
            Ok(page)
        }
    }

    let port = serve_with_policy_status(200).await;
    let owner = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let model = Arc::new(ModelProbe::default());
    let mut pipeline = owner.pipeline().clone();
    pipeline.extract = Arc::new(crawl4rs_extract::StrategyExtractor::new(model.clone()));
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        content_purpose: ContentPurpose::AiInput,
        summary: true,
        ..Default::default()
    };
    let url = format!("http://127.0.0.1:{port}/large-fit-artifact");
    let result = pipeline.arun(&url, &cfg).await;
    assert!(result.success, "{}", result.error_message);
    assert_eq!(result.summary.as_deref(), Some("Complete summary"));
    let quality = result.content_quality.unwrap();
    assert!(quality.truncated);
    assert!(
        quality
            .warnings
            .iter()
            .any(|warning| warning == "fit_html_truncated")
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 1);

    pipeline.http = Arc::new(TruncatedResponse(pipeline.http.clone()));
    let rejected = pipeline.arun(&url, &cfg).await;
    assert!(!rejected.success, "{}", rejected.error_message);
    assert!(
        rejected
            .error_message
            .contains("incomplete HTML document prevents TDM metadata verification"),
        "{}",
        rejected.error_message
    );
    let rejected = pipeline
        .arun(&format!("http://127.0.0.1:{port}/plain"), &cfg)
        .await;
    assert!(!rejected.success, "{}", rejected.error_message);
    assert!(
        rejected
            .error_message
            .contains("requires successful, complete content"),
        "{}",
        rejected.error_message
    );
    assert_eq!(model.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn crawl_keeps_sitemap_links_when_a_sibling_returns_404() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 12_000,
        deep: Some(crawl4rs::DeepCrawlConfig {
            seed_sitemap: true,
            max_depth: 1,
            max_pages: 4,
            ..Default::default()
        }),
        ..Default::default()
    };
    let results = crawler
        .arun(&format!("http://127.0.0.1:{port}/"), config)
        .await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|page| page.success));
    let article = results
        .iter()
        .find(|page| page.url.contains("/sitemap-article"))
        .unwrap();
    assert!(article.url.ends_with("?a=1&b=2"));
    assert!(article.markdown.raw.contains("Recovered sitemap article"));
}

#[tokio::test]
async fn auto_uses_only_unambiguous_public_video_descriptions() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let url = |path| format!("http://127.0.0.1:{port}{path}");
    let cfg = CrawlerRunConfig {
        page_timeout_ms: 8000,
        include_raw_html: true,
        ..Default::default()
    };
    let video = crawler
        .arun(&url("/published-video"), cfg.clone())
        .await
        .remove(0);
    assert!(video.success, "{}", video.error_message);
    assert!(video.markdown.raw.contains("A visit to the wildlife park"));
    assert!(
        video
            .markdown
            .raw
            .contains("The publisher describes a documented visit")
    );
    assert!(video.markdown.raw.contains("PT4M27S"));
    assert!(!video.markdown.raw.contains("Sign in or browse"));
    assert!(video.html.contains("<script src=\"/assets/player.js\""));
    assert!(
        video
            .content_quality
            .unwrap()
            .warnings
            .iter()
            .any(|warning| warning == "structured_video_description")
    );
    assert_eq!(video.execution.unwrap().attempts.len(), 1);

    for path in ["/video-catalog", "/subscription-video"] {
        let result = crawler.arun(&url(path), cfg.clone()).await.remove(0);
        assert!(result.needs_browser);
        assert!(!result.success);
        assert!(!result.markdown.raw.contains("A visit to the wildlife park"));
    }
}

#[tokio::test]
async fn deep_crawl_follows_head_pagination_with_a_limited_page_budget() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let results = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/head-pagination"),
            CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                page_timeout_ms: 8000,
                css_selector: Some("article".into()),
                deep: Some(crawl4rs::DeepCrawlConfig {
                    seed_sitemap: false,
                    max_pages: 2,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(results.len(), 2);
    assert!(results[0].url.ends_with("/head-pagination"));
    assert!(results[1].url.ends_with("/collection/?page=2"));
    assert_eq!(results[1].depth, 1);
    assert!(results[1].success, "{}", results[1].error_message);
    assert!(results[1].markdown.raw.contains("Second collection page"));
}

#[tokio::test]
async fn deep_crawl_prioritizes_the_seed_and_deduplicates_redirect_targets() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 12000,
        deep: Some(crawl4rs::DeepCrawlConfig {
            strategy: crawl4rs::DeepStrategy::Dfs,
            max_depth: 1,
            max_pages: 2,
            ..Default::default()
        }),
        ..Default::default()
    };
    let alias = format!("http://127.0.0.1:{port}/sitemap-alias");
    let article = format!("http://127.0.0.1:{port}/sitemap-article?a=1&b=2");
    let results = crawler.arun(&alias, config.clone()).await;
    assert_eq!(results.len(), 1);
    assert!(results[0].success, "{}", results[0].error_message);
    assert_eq!(results[0].url, alias);
    assert_eq!(results[0].final_url, article);
    assert_eq!(results[0].depth, 0);

    let results = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/redirect-queue"),
            CrawlerRunConfig {
                deep: Some(crawl4rs::DeepCrawlConfig {
                    strategy: crawl4rs::DeepStrategy::Bfs,
                    max_pages: 3,
                    seed_sitemap: false,
                    ..config.deep.clone().unwrap()
                }),
                ..config.clone()
            },
        )
        .await;
    assert_eq!(results.len(), 3);
    assert_eq!(results[1].url, alias);
    assert_eq!(results[1].final_url, article);
    assert!(results[2].url.ends_with("/second"));

    let results = crawler
        .arun(
            &alias,
            CrawlerRunConfig {
                deep: Some(crawl4rs::DeepCrawlConfig {
                    max_pages: 1,
                    ..config.deep.unwrap()
                }),
                ..config
            },
        )
        .await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].url, alias);
}

#[tokio::test]
async fn deep_crawl_stream_emits_the_seed_without_waiting_for_sitemaps() {
    let port = serve_with_policy(
        200,
        b"User-agent: *\nSitemap: http://127.0.0.1:{port}/slow-sitemap.xml\n",
    )
    .await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let root = format!("http://127.0.0.1:{port}/");
    let url = root.clone();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::spawn(async move {
        crawler
            .crawl_stream(
                &url,
                CrawlerRunConfig {
                    fetch_mode: FetchMode::Http,
                    page_timeout_ms: 12000,
                    deep: Some(crawl4rs::DeepCrawlConfig {
                        max_pages: 2,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                tx,
            )
            .await;
    });
    let seed = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seed.url, root);
    assert!(seed.success, "{}", seed.error_message);
    drop(rx);
    tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn deep_crawl_uses_the_same_query_deduplication_rule_for_the_seed() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let root = format!("http://127.0.0.1:{port}/seed-with-query?initial=1");
    let results = crawler
        .arun(
            &root,
            CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                page_timeout_ms: 8000,
                deep: Some(crawl4rs::DeepCrawlConfig {
                    seed_sitemap: false,
                    max_pages: 2,
                    ignore_query: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].url, root);
    assert!(results[1].url.ends_with("/second"));
    assert!(results.iter().all(|result| result.success));
}

#[tokio::test]
async fn crawl_processes_admitted_pages_when_a_sitemap_fills_the_local_frontier() {
    // The server supplies the dynamic origin in its robots sitemap declaration.
    let port = serve_with_policy(
        200,
        b"User-agent: *\nSitemap: http://127.0.0.1:{port}/large.xml\n",
    )
    .await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 10_000,
        deep: Some(crawl4rs::DeepCrawlConfig {
            seed_sitemap: true,
            max_depth: 1,
            max_pages: 2,
            ..Default::default()
        }),
        ..Default::default()
    };
    let results = crawler
        .arun(&format!("http://127.0.0.1:{port}/"), config)
        .await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|page| page.success));
    assert!(results[1].url.ends_with("/entry-0000"));
}

#[tokio::test]
async fn short_deadline_does_not_delay_the_next_admissible_crawl() {
    let port = serve_with_policy(200, b"User-agent: *\nCrawl-delay: 2\n").await;
    let dir = tempfile::tempdir().unwrap();
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.path().to_owned(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: false,
        request_signer: None,
        require_request_signing: false,
    })
    .expect("bootstrap");
    let url = format!("http://127.0.0.1:{port}/");
    let mut cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        fetch_mode: FetchMode::Http,
        page_timeout_ms: 1000,
        ..CrawlerRunConfig::default()
    };
    let first = crawler.arun(&url, cfg.clone()).await.remove(0);
    let report = first.execution.unwrap();
    assert_eq!(report.error_code.as_deref(), Some("origin_wait_deadline"));

    let started = std::time::Instant::now();
    cfg.page_timeout_ms = 3200;
    let next = crawler.arun(&url, cfg).await.remove(0);
    assert!(next.success, "{}", next.error_message);
    assert!(next.markdown.raw.contains("Integration"));
    assert!(started.elapsed() > std::time::Duration::from_secs(1));
}

#[tokio::test]
async fn crawls_a_local_page_over_http() {
    let port = serve_with_policy_status(418).await;
    let dir = std::env::temp_dir().join(format!("crawl4rs-it-{}-{}", std::process::id(), port));
    let _ = std::fs::remove_dir_all(&dir);
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
    })
    .expect("bootstrap");
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        ..CrawlerRunConfig::default()
    };
    let denied = crawler
        .arun(&format!("http://127.0.0.1:{port}/private"), cfg.clone())
        .await;
    assert!(!denied[0].success);
    let report = denied[0].execution.as_ref().unwrap();
    assert_eq!(report.error_code.as_deref(), Some("robots_denied"));
    assert!(report.attempts.is_empty());
    let results = crawler
        .arun(&format!("http://127.0.0.1:{port}/"), cfg)
        .await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(results.len(), 1);
    let page = &results[0];
    assert!(page.success, "{}", page.error_message);
    assert_eq!(page.status_code, Some(200));
    assert!(page.html.contains("Integration"));
    assert!(page.markdown.raw.contains("Integration"));
}

#[tokio::test]
async fn routes_content_formats_and_exposes_provenance() {
    let port = serve_with_policy_status(200).await;
    let dir = std::env::temp_dir().join(format!("crawl4rs-formats-{}-{port}", std::process::id()));
    let crawler = Crawler::bootstrap(Options {
        shards: 1,
        sqpoll: false,
        cache_dir: dir.clone(),
        per_host_rps: 100.0,
        max_in_flight: 4,
        browser: Default::default(),
        local_browser: true,
        request_signer: None,
        require_request_signing: false,
    })
    .unwrap();
    let cfg = CrawlerRunConfig {
        cache_mode: CacheMode::Bypass,
        check_robots_txt: true,
        fetch_mode: FetchMode::Http,
        ..Default::default()
    };
    for (path, format, expected) in [
        ("native.md", "markdown", "# 原生文档"),
        ("plain", "text", "a < b 与 C# *literal*"),
        ("feed", "feed", "订阅正文"),
        ("legacy", "html", "中文测试"),
        ("readable.pdf", "html", "Integration"),
        ("records.csv?download=1", "csv", "Verified entry"),
    ] {
        let results = crawler
            .arun(&format!("http://127.0.0.1:{port}/{path}"), cfg.clone())
            .await;
        let result = &results[0];
        assert!(result.success, "{path}: {}", result.error_message);
        assert!(
            result.markdown.raw.contains(expected),
            "{path}: {}",
            result.markdown.raw
        );
        let quality = result.content_quality.as_ref().unwrap();
        assert_eq!(quality.input_format, format);
        if path == "native.md" {
            assert!(
                result
                    .markdown
                    .markdown_with_citations
                    .contains("`[code](untouched)`")
            );
            assert!(
                result
                    .links
                    .internal
                    .iter()
                    .any(|link| link.href.ends_with("/next"))
            );
        }
        if path == "legacy" {
            assert_eq!(quality.encoding_source, "http");
        }
    }
    let missing = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/missing-report.pdf"),
            cfg.clone(),
        )
        .await
        .remove(0);
    assert_eq!(missing.status_code, Some(404));
    assert!(!missing.success);
    let report = missing.execution.unwrap();
    assert_eq!(report.error_code.as_deref(), Some("http_status"));
    assert_eq!(report.parsing, "not_started");
    assert_eq!(
        missing
            .response_headers
            .iter()
            .find(|(name, _)| name == "content-type")
            .unwrap()
            .1,
        "application/pdf"
    );
    let reserved = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/reserved.pdf"),
            CrawlerRunConfig {
                content_purpose: crawl4rs::ContentPurpose::AiInput,
                ..cfg
            },
        )
        .await
        .remove(0);
    assert!(!reserved.success);
    assert!(
        reserved
            .error_message
            .contains("content purpose denied by HTML TDM metadata"),
        "{}",
        reserved.error_message
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn page_retries_http2_internal_error_and_extracts_the_next_response() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/article", listener.local_addr().unwrap());
    let fixture = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut preface = [0; 24];
        socket.read_exact(&mut preface).await.unwrap();
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        socket
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        for stream_id in [1u8, 3] {
            loop {
                let mut header = [0; 9];
                socket.read_exact(&mut header).await.unwrap();
                let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                assert!(length <= 16_384);
                socket
                    .read_exact(&mut vec![0; length as usize])
                    .await
                    .unwrap();
                if header[3] == 1 {
                    assert_eq!(header[5..], [0, 0, 0, stream_id]);
                    break;
                }
            }
            if stream_id == 1 {
                socket
                    .write_all(&[0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 2])
                    .await
                    .unwrap();
            } else {
                let body = b"<html><body><p>The retry recovered the complete publisher article.</p></body></html>";
                let mut response = vec![0, 0, 1, 1, 4, 0, 0, 0, 3, 0x88]; // :status 200
                response.extend([0, 0, body.len() as u8, 0, 1, 0, 0, 0, 3]);
                response.extend_from_slice(body);
                socket.write_all(&response).await.unwrap();
            }
        }
    });
    let owner = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut pipeline = owner.pipeline().clone();
    pipeline.robots = std::sync::Arc::new(crawl4rs::AllowAllRobots);
    let result = Crawler::from_pipeline(pipeline)
        .arun(
            &url,
            CrawlerRunConfig {
                fetch_mode: FetchMode::Http,
                cache_mode: CacheMode::Disabled,
                http2_prior_knowledge: true,
                max_retries: 1,
                page_timeout_ms: 4_000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("recovered the complete publisher article")
    );
    let report = result.execution.unwrap();
    assert_eq!(report.retries_used, 1);
    assert_eq!(report.attempts.len(), 2);
    fixture.await.unwrap();
}

async fn assert_fresh_navigation(mode: FetchMode) {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    #[derive(Default)]
    struct Requests {
        documents: AtomicUsize,
        robots: AtomicUsize,
        tdm: AtomicUsize,
        connections: AtomicUsize,
    }
    let requests = Arc::new(Requests::default());
    let observed = requests.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            observed.connections.fetch_add(1, Ordering::SeqCst);
            let observed = observed.clone();
            tokio::spawn(async move {
                let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                    let observed = observed.clone();
                    async move {
                        let (content_type, body) = match request.uri().path() {
                            "/robots.txt" => {
                                observed.robots.fetch_add(1, Ordering::SeqCst);
                                ("text/plain", "User-agent: *\nAllow: /\n".to_owned())
                            }
                            "/.well-known/tdmrep.json" => {
                                observed.tdm.fetch_add(1, Ordering::SeqCst);
                                ("application/json", "[]".to_owned())
                            }
                            _ => {
                                assert!(request.headers().get("if-none-match").is_none());
                                assert!(request.headers().get("if-modified-since").is_none());
                                let sequence = observed.documents.fetch_add(1, Ordering::SeqCst);
                                (
                                    "text/html",
                                    format!(
                                        "<html><body><p>Live complete response number {sequence} with fresh content.</p></body></html>"
                                    ),
                                )
                            }
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(200)
                                .header("content-type", content_type)
                                .header("etag", "fixed-validator")
                                .header("cache-control", "public, max-age=86400")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        max_in_flight: 4,
        local_browser: mode == FetchMode::Browser,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut config = CrawlerRunConfig {
        fetch_mode: mode,
        ..Default::default()
    };
    if mode == FetchMode::Browser {
        config.js_code = vec!["({width:innerWidth,height:innerHeight})".into()];
    } else {
        config.content_purpose = crawl4rs::ContentPurpose::AiInput;
    }
    let url = format!("{base}/fresh");
    let first = crawler.arun(&url, config.clone()).await.remove(0);
    let second = crawler.arun(&url, config).await.remove(0);
    server.abort();
    assert!(first.success, "{}", first.error_message);
    assert!(second.success, "{}", second.error_message);
    assert_ne!(first.markdown.raw, second.markdown.raw);
    assert_eq!(requests.documents.load(Ordering::SeqCst), 2);
    if mode == FetchMode::Browser {
        let measured: serde_json::Value =
            serde_json::from_str(first.js_result.as_deref().unwrap()).unwrap();
        assert_eq!(
            measured["result"]["result"]["value"],
            serde_json::json!({"width":1280,"height":720})
        );
    } else {
        assert_eq!(requests.robots.load(Ordering::SeqCst), 1);
        assert_eq!(requests.tdm.load(Ordering::SeqCst), 1);
        assert_eq!(requests.connections.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn http_and_auto_fetch_again_despite_cacheable_response() {
    assert_fresh_navigation(FetchMode::Http).await;
    assert_fresh_navigation(FetchMode::Auto).await;
}

#[tokio::test]
#[ignore = "requires installed Chromium; execute in the browser image"]
async fn browser_revisits_cacheable_page() {
    assert_fresh_navigation(FetchMode::Browser).await;
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_waits_for_a_loading_profile_amid_unmarked_navigation() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Options::default()
    })
    .await
    .unwrap();
    for (path, succeeds) in [("spinner-shell", true), ("spinner-stuck", false)] {
        let result = crawler
            .arun(
                &format!("http://127.0.0.1:{port}/{path}"),
                CrawlerRunConfig {
                    page_timeout_ms: 12_000,
                    ..Default::default()
                },
            )
            .await
            .remove(0);
        assert_eq!(result.success, succeeds, "{}", result.error_message);
        assert_eq!(
            result.markdown.raw.contains("Recovered directory profile"),
            succeeds
        );
        let report = result.execution.unwrap();
        assert_eq!(report.upgrade_reason.as_deref(), Some("loading_content"));
        assert_eq!(report.attempts.len(), 2);
    }
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_recovers_lazy_article_behind_navigation_text() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Options::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        page_timeout_ms: 8000,
        ..Default::default()
    };
    let result = crawler
        .arun(&format!("http://127.0.0.1:{port}/lazy-shell"), cfg)
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(result.markdown.raw.contains("Recovered lazy article"));
    let report = result.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn browser_render_delay_keeps_request_policy_events_moving() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        per_host_rps: 100.0,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let cfg = CrawlerRunConfig {
        fetch_mode: FetchMode::Browser,
        delay_before_return_html_ms: 2000,
        capture_network_requests: true,
        ..Default::default()
    };
    let result = crawler
        .arun(&format!("http://127.0.0.1:{port}/delayed"), cfg)
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("The asynchronously loaded article is now available."),
        "{}",
        result.markdown.raw
    );
    assert!(!result.markdown.raw.contains("Waiting for the document"));
    let navigation_events = result
        .network_requests
        .iter()
        .filter(|event| {
            event["method"] == "Network.requestWillBeSent"
                && event["params"]["request"]["url"]
                    .as_str()
                    .is_some_and(|url| url.ends_with("/delayed"))
        })
        .count();
    assert_eq!(navigation_events, 1, "record each document request once");
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn browser_wait_for_calls_a_javascript_predicate() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Browser,
        page_timeout_ms: 6000,
        wait_for: Some(
            "js:() => document.querySelector('#content')?.textContent.includes('now available')"
                .into(),
        ),
        ..Default::default()
    };
    let result = crawler
        .arun(&format!("http://127.0.0.1:{port}/delayed"), config)
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("The asynchronously loaded article is now available.")
    );
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_waits_for_the_requested_section_instead_of_returning_surrounding_text() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        css_selector: Some("#requested".into()),
        page_timeout_ms: 8000,
        ..Default::default()
    };
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/selector-hydration"),
            config.clone(),
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(result.markdown.raw.contains("Requested hydrated section"));
    assert!(
        !result
            .markdown
            .raw
            .contains("Outside the requested section")
    );
    let report = result.execution.unwrap();
    assert_eq!(
        report.upgrade_reason.as_deref(),
        Some("missing_content_selector")
    );
    assert_eq!(report.attempts.len(), 2);

    let missing = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/selector-hydration"),
            CrawlerRunConfig {
                css_selector: Some("#never-filled".into()),
                ..config
            },
        )
        .await
        .remove(0);
    assert!(!missing.success);
    assert_eq!(missing.status_code, Some(200));
    assert!(missing.markdown.raw.is_empty());
    let report = missing.execution.unwrap();
    assert_eq!(report.error_code.as_deref(), Some("content_rejected"));
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_waits_for_requested_target_elements_without_returning_page_chrome() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let url = format!("http://127.0.0.1:{port}/selector-hydration");
    let cfg = CrawlerRunConfig {
        page_timeout_ms: 9000,
        ..Default::default()
    };
    let result = crawler
        .arun(
            &url,
            CrawlerRunConfig {
                target_elements: vec!["#optional".into(), ":".into(), "#requested".into()],
                ..cfg.clone()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(result.markdown.raw.contains("Requested hydrated section"));
    assert!(
        !result
            .markdown
            .raw
            .contains("Outside the requested section")
    );
    let report = result.execution.unwrap();
    assert_eq!(
        report.upgrade_reason.as_deref(),
        Some("missing_target_elements")
    );
    assert_eq!(report.attempts.len(), 2);

    for selector in ["#absent", "#never-filled"] {
        let result = crawler
            .arun(
                &url,
                CrawlerRunConfig {
                    target_elements: vec![selector.into()],
                    ..cfg.clone()
                },
            )
            .await
            .remove(0);
        assert!(!result.success, "{selector}: {}", result.markdown.raw);
        assert!(result.markdown.raw.is_empty());
        let report = result.execution.unwrap();
        assert_eq!(report.error_code.as_deref(), Some("content_rejected"));
        assert_eq!(report.attempts.len(), 2);
    }
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_follows_a_contentless_inline_locale_navigation() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/localized-report?edition=latest"),
            CrawlerRunConfig::default(),
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert_eq!(
        result.final_url,
        format!("http://127.0.0.1:{port}/en/localized-report?edition=latest")
    );
    assert!(result.markdown.raw.contains("Localized publisher report"));
    let report = result.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_recovers_a_later_selector_match_before_dom_content_loaded() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/selector-repeated-deferred"),
            CrawlerRunConfig {
                css_selector: Some(".requested".into()),
                page_timeout_ms: 6000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("Second selected section is ready")
    );
    assert!(!result.markdown.raw.contains("Unselected article text"));
    let report = result.execution.unwrap();
    assert_eq!(
        report.upgrade_reason.as_deref(),
        Some("missing_content_selector")
    );
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_recovers_delayed_content_with_no_pending_network_requests() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/idle-hydration"),
            CrawlerRunConfig {
                page_timeout_ms: 8000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("Article available without a network request")
    );
    let report = result.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_does_not_count_loading_artifacts_as_extracted_content() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/placeholder-shell"),
            CrawlerRunConfig {
                page_timeout_ms: 8000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(!result.success, "{}", result.markdown.raw);
    assert_eq!(result.status_code, Some(200));
    assert!(result.markdown.raw.trim().is_empty());
    let execution = result.execution.unwrap();
    assert_eq!(
        execution.upgrade_reason.as_deref(),
        Some("javascript_shell")
    );
    assert_eq!(execution.error_code.as_deref(), Some("content_rejected"));
    assert_eq!(execution.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_recovers_a_main_iframe_and_rejects_an_empty_projection() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        page_timeout_ms: 10_000,
        ..Default::default()
    };
    let frame = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/frame-host"),
            config.clone(),
        )
        .await
        .remove(0);
    assert!(frame.success, "{}", frame.error_message);
    assert!(
        frame
            .markdown
            .raw
            .contains("The publisher supplied details")
    );
    let report = frame.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("embedded_document"));
    assert_eq!(report.attempts.len(), 2);

    let empty = crawler
        .arun(&format!("http://127.0.0.1:{port}/empty-frame-host"), config)
        .await
        .remove(0);
    assert!(!empty.success);
    assert_eq!(empty.status_code, Some(200));
    assert!(empty.markdown.raw.trim().is_empty());
    let report = empty.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("embedded_document"));
    assert_eq!(report.error_code.as_deref(), Some("content_rejected"));
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn browser_projects_same_origin_iframes_without_mutating_the_live_page() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/frame-host"),
            CrawlerRunConfig {
                fetch_mode: FetchMode::Browser,
                process_iframes: true,
                include_raw_html: true,
                page_timeout_ms: 12000,
                js_code: vec!["document.documentElement.setAttribute('data-live-frame-tag', document.getElementById('details')?.localName || 'missing')".into()],
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(result.html.contains("data-live-frame-tag=\"iframe\""));
    assert!(result.html.contains("id=\"details\""));
    let markdown = result.markdown.raw;
    assert!(markdown.contains("Embedded report"), "{markdown}");
    assert!(markdown.contains("Nested field notes"), "{markdown}");
    assert!(markdown.contains(&format!("http://127.0.0.1:{port}/published/report")));
    assert!(markdown.contains(&format!("http://127.0.0.1:{port}/embed/notes")));
    assert!(!markdown.contains("Opaque child content"));
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn browser_captures_nested_open_shadow_content_with_composed_slots() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let url = format!("http://127.0.0.1:{port}/open-shadow");
    for config in [
        CrawlerRunConfig {
            page_timeout_ms: 8000,
            ..Default::default()
        },
        CrawlerRunConfig {
            fetch_mode: FetchMode::Browser,
            page_timeout_ms: 8000,
            flatten_shadow_dom: true,
            include_raw_html: true,
            wait_for: Some("css:search-results".into()),
            js_code: vec!["document.documentElement.setAttribute('data-live-projections', document.querySelectorAll('[data-crawl4rs-shadow]').length)".into()],
            ..Default::default()
        },
    ] {
        let explicit_flattening = config.flatten_shadow_dom;
        let result = crawler.arun(&url, config).await.remove(0);
        assert!(result.success, "{}", result.error_message);
        let markdown = result.markdown.raw;
        assert!(markdown.contains("Nested shadow result"), "{markdown}");
        assert_eq!(markdown.matches("Assigned result summary").count(), 1);
        assert!(!markdown.contains("Fallback summary"));
        assert!(!markdown.contains("Unassigned text"));
        if explicit_flattening {
            assert!(result.html.contains("data-live-projections=\"0\""));
        } else {
            assert_eq!(result.execution.unwrap().attempts.len(), 2);
        }
    }
    let selected = crawler
        .arun(
            &url,
            CrawlerRunConfig {
                css_selector: Some("#shadow-result".into()),
                page_timeout_ms: 8000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(selected.success, "{}", selected.error_message);
    assert!(selected.markdown.raw.contains("Nested shadow result"));
    assert!(!selected.markdown.raw.contains("Assigned result summary"));
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_waits_for_nested_article_after_the_index_is_visible() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Options::default()
    })
    .await
    .unwrap();
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/article-after-index"),
            CrawlerRunConfig {
                page_timeout_ms: 8_000,
                ..Default::default()
            },
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("Recovered resource documentation"),
        "{}",
        result.markdown.raw
    );
    assert_eq!(
        result.execution.unwrap().upgrade_reason.as_deref(),
        Some("javascript_shell")
    );
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_waits_for_renderer_requested_after_the_data_response() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        page_timeout_ms: 17_000,
        ..Default::default()
    };
    let result = crawler
        .arun(&format!("http://127.0.0.1:{port}/slow-hydration"), config)
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("Delayed search results are available"),
        "{}",
        result.markdown.raw
    );
    let report = result.execution.unwrap();
    assert_eq!(report.upgrade_reason.as_deref(), Some("javascript_shell"));
    assert_eq!(report.attempts.len(), 2);
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn auto_captures_a_parsed_article_while_a_deferred_script_is_stalled() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        page_timeout_ms: 5000,
        ..Default::default()
    };
    for (path, heading) in [
        ("deferred-shell", "Article available before the load event"),
        ("alternative-main-shell", "Second visible region"),
    ] {
        let result = crawler
            .arun(&format!("http://127.0.0.1:{port}/{path}"), config.clone())
            .await
            .remove(0);
        assert!(result.success, "{path}: {}", result.error_message);
        assert!(result.markdown.raw.contains(heading), "{path}");
        assert_eq!(result.execution.unwrap().attempts.len(), 2);
    }
    let explicit_load = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/deferred-shell"),
            CrawlerRunConfig {
                wait_until: crawl4rs::WaitUntil::Load,
                ..config
            },
        )
        .await
        .remove(0);
    assert!(!explicit_load.success);
    assert!(
        explicit_load.error_message.contains("load timeout")
            || explicit_load.error_message.contains("deadline"),
        "{}",
        explicit_load.error_message
    );
}

#[tokio::test]
#[ignore = "requires installed Chromium; bounded loopback latency comparison"]
async fn crawl_latency_fixtures() {
    use std::time::Instant;

    let port = serve_with_policy_status(200).await;
    let create = || {
        Crawler::bootstrap_async(Options {
            shards: 1,
            per_host_rps: 1000.0,
            ..Options::default()
        })
    };
    let config = CrawlerRunConfig {
        page_timeout_ms: 5_000,
        ..Default::default()
    };
    for (path, label, expected) in [
        ("static", "http_static", "Page body."),
        ("latency-slow", "http_slow", "Page body."),
        (
            "latency-shell",
            "browser_dynamic",
            "Stable synthetic article",
        ),
    ] {
        let mut acquisition = [Vec::new(), Vec::new()];
        let mut completed = [Vec::new(), Vec::new()];
        let url = format!("http://127.0.0.1:{port}/{path}");
        for _ in 0..12 {
            let crawler = create().await.unwrap();
            let mut previous = None;
            for index in 0..2 {
                let started = Instant::now();
                let result = crawler.arun(&url, config.clone()).await.remove(0);
                completed[index].push(started.elapsed().as_micros());
                acquisition[index].push(result.fetch_us);
                assert!(result.success, "{path}: {}", result.error_message);
                assert!(
                    result.markdown.raw.contains(expected),
                    "{path}: {}",
                    result.markdown.raw
                );
                if let Some(markdown) = previous.replace(result.markdown.raw) {
                    assert_eq!(previous.as_deref(), Some(markdown.as_str()));
                }
            }
        }
        for (index, temperature) in ["cold", "repeat"].into_iter().enumerate() {
            let percentiles = |values: &mut Vec<u128>| {
                values.sort_unstable();
                [
                    values[values.len().div_ceil(2) - 1],
                    values[(values.len() * 95).div_ceil(100) - 1],
                ]
            };
            println!(
                "{label} {temperature} n={} acquisition_us={:?} completed_us={:?} (p50,p95)",
                completed[index].len(),
                percentiles(&mut acquisition[index]),
                percentiles(&mut completed[index])
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires installed Chromium"]
async fn network_idle_waits_for_a_request_started_by_the_load_handler() {
    let port = serve_with_policy_status(200).await;
    let crawler = Crawler::bootstrap_async(Options {
        shards: 1,
        sqpoll: false,
        local_browser: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = CrawlerRunConfig {
        fetch_mode: FetchMode::Browser,
        wait_until: crawl4rs::WaitUntil::NetworkIdle,
        page_timeout_ms: 7000,
        ..Default::default()
    };
    let result = crawler
        .arun(
            &format!("http://127.0.0.1:{port}/post-load-request"),
            config,
        )
        .await
        .remove(0);
    assert!(result.success, "{}", result.error_message);
    assert!(
        result
            .markdown
            .raw
            .contains("The post-load API returned the expected complete article content."),
        "{}",
        result.markdown.raw
    );
}

#[tokio::test]
async fn nonresponding_llm_http_endpoint_times_out_over_io_uring() {
    use crawl4rs::{LlmSettings, OpenAiLlm};
    use crawl4rs_core::LlmClient;
    use std::{sync::Arc, time::Duration};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (connected, connection) = tokio::sync::oneshot::channel();
    let held = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.unwrap();
        let _ = connected.send(());
        std::future::pending::<()>().await;
    });
    let llm = OpenAiLlm::new(
        LlmSettings {
            provider: "openai/test".into(),
            api_token: String::new(),
            base_url: format!("http://{addr}"),
            model: "test".into(),
            temperature: 0.0,
            attempts: 1,
            base_delay: Duration::from_millis(1),
            factor: 1.0,
            request_timeout: Duration::from_millis(250),
        },
        Arc::new(
            crawl4rs_fetch_uring::UringEngine::start(1, false)
                .await
                .unwrap(),
        ),
    );
    let error = tokio::time::timeout(Duration::from_secs(5), llm.complete("hello"))
        .await
        .expect("the request to a nonresponding server must be bounded")
        .unwrap_err();
    held.abort();
    connection
        .await
        .expect("the loopback server must accept the request");
    assert!(error.to_string().contains("timed out"), "{error}");
}
