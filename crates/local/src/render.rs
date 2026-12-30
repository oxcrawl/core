//! HTML and document to Markdown for local fetch paths.

use oxcrawl_core::{
    CrawlerRunConfig, FetchedPage, PageProcessor, document_markdown, sniff_document,
};
use oxcrawl_html::HtmlProcessor;
use url::Url;

/// Error returned when a fetched payload cannot be rendered to Markdown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenderError {
    pub code: &'static str,
    pub message: String,
}

/// Renders a fetched HTTP response body (HTML, text, JSON, PDF, Office, EPUB, CSV)
/// into Markdown plus absolute crawlable http(s) links.
///
/// Unsupported binary content types return a structured error instead of feeding
/// raw binary bytes into the HTML processor.
pub(crate) fn render_document(
    url: &str,
    final_url: &str,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> Result<(String, Vec<String>), RenderError> {
    let mime = normalized_mime(content_type);
    match sniff_document(body, content_type, final_url) {
        "pdf" | "docx" | "pptx" | "odt" | "odp" | "xlsx" | "xls" | "xlsb" | "ods" | "epub"
        | "csv" => {
            let markdown = document_markdown(body, content_type, final_url).map_err(|message| {
                RenderError {
                    code: "document_parse_failed",
                    message,
                }
            })?;
            Ok((markdown.trim().to_owned(), Vec::new()))
        }
        "legacy_office" => Err(RenderError {
            code: "unsupported_content_type",
            message: "legacy Word/PowerPoint parser unavailable; convert to DOCX/PPTX".to_owned(),
        }),
        "image" => Err(RenderError {
            code: "unsupported_content_type",
            message: format!(
                "unsupported binary content type: {}",
                if mime.is_empty() { "image" } else { mime }
            ),
        }),
        _ => {
            if is_unsupported_binary(mime, body) {
                return Err(RenderError {
                    code: "unsupported_content_type",
                    message: format!(
                        "unsupported binary content type: {}",
                        if mime.is_empty() {
                            "application/octet-stream"
                        } else {
                            mime
                        }
                    ),
                });
            }
            Ok(html_document(url, final_url, status, content_type, body))
        }
    }
}

/// Markdown plus absolute http(s) links from the same HTML pass.
///
/// `/cdn-cgi/` targets are dropped here so a later same-host crawl cannot spend
/// a page on Cloudflare's decoy path. Host filtering stays with the crawler.
pub(crate) fn html_document(
    url: &str,
    final_url: &str,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> (String, Vec<String>) {
    let page = FetchedPage {
        url: url.to_owned(),
        final_url: final_url.to_owned(),
        status,
        headers: vec![("content-type".to_owned(), content_type.to_owned())],
        body: body.to_vec(),
        ..FetchedPage::default()
    };
    let processed = HtmlProcessor.process(&page, &CrawlerRunConfig::default());
    let mut links = Vec::new();
    for link in processed
        .links
        .internal
        .iter()
        .chain(processed.links.external.iter())
    {
        if crawlable_href(&link.href) {
            links.push(link.href.clone());
        }
    }
    (processed.markdown.raw, links)
}

/// Extracts a `<meta http-equiv="refresh" content="...;url=...">` redirect URL
/// from an HTML response when present.
pub(crate) fn extract_meta_refresh(body: &[u8], base_url: &Url) -> Option<Url> {
    let sample = &body[..body.len().min(32 * 1024)];
    let text = String::from_utf8_lossy(sample);
    let lower = text.to_ascii_lowercase();
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find("<meta") {
        let start = offset + rel;
        let Some(end_rel) = lower[start..].find('>') else {
            break;
        };
        let end = start + end_rel + 1;
        let tag = &text[start..end];
        let tag_lower = &lower[start..end];
        offset = end;
        if !tag_lower.contains("http-equiv") || !tag_lower.contains("refresh") {
            continue;
        }
        let Some(content) = extract_attr_value(tag, tag_lower, "content") else {
            continue;
        };
        if let Some(target) = parse_refresh_url(content) {
            let resolved = Url::parse(target).or_else(|_| base_url.join(target)).ok()?;
            if matches!(resolved.scheme(), "http" | "https") && resolved != *base_url {
                return Some(resolved);
            }
        }
    }
    None
}

fn extract_attr_value<'a>(tag: &'a str, tag_lower: &str, name: &str) -> Option<&'a str> {
    let needle = format!("{name}=");
    let pos = tag_lower.find(&needle)?;
    let rest = tag[pos + needle.len()..].trim_start();
    if let Some(stripped) = rest.strip_prefix('"') {
        let end = stripped.find('"')?;
        Some(&stripped[..end])
    } else if let Some(stripped) = rest.strip_prefix('\'') {
        let end = stripped.find('\'')?;
        Some(&stripped[..end])
    } else {
        let end = rest
            .find(|ch: char| ch.is_whitespace() || ch == '>' || ch == '/')
            .unwrap_or(rest.len());
        Some(&rest[..end])
    }
}

fn parse_refresh_url(content: &str) -> Option<&str> {
    let lower = content.to_ascii_lowercase();
    let url_pos = lower.find("url=")?;
    let raw = content[url_pos + 4..].trim();
    let raw = raw
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .or_else(|| raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
        .unwrap_or(raw)
        .trim();
    (!raw.is_empty()).then_some(raw)
}

fn normalized_mime(content_type: &str) -> &str {
    content_type.split(';').next().unwrap_or("").trim()
}

fn is_unsupported_binary(mime: &str, body: &[u8]) -> bool {
    let lower = mime.to_ascii_lowercase();
    if lower.starts_with("image/")
        || lower.starts_with("audio/")
        || lower.starts_with("video/")
        || lower.starts_with("font/")
        || matches!(
            lower.as_str(),
            "application/octet-stream"
                | "application/zip"
                | "application/x-zip-compressed"
                | "application/gzip"
                | "application/x-gzip"
                | "application/x-tar"
                | "application/x-bzip2"
                | "application/x-xz"
                | "application/wasm"
                | "application/x-executable"
                | "application/vnd.ms-cab-compressed"
        )
    {
        return true;
    }
    let is_known_text = lower.starts_with("text/")
        || lower.contains("html")
        || lower.contains("xml")
        || lower.contains("json")
        || lower.contains("javascript")
        || lower.contains("ecmascript");
    !is_known_text && looks_like_binary(body)
}

fn looks_like_binary(body: &[u8]) -> bool {
    if body.is_empty() {
        return false;
    }
    let sample = &body[..body.len().min(8192)];
    if sample.starts_with(b"\x89PNG\r\n\x1a\n")
        || sample.starts_with(b"\xff\xd8\xff")
        || sample.starts_with(b"GIF87a")
        || sample.starts_with(b"GIF89a")
        || sample.starts_with(b"PK\x03\x04")
        || sample.starts_with(b"\x1f\x8b\x08")
        || sample.starts_with(b"\x00asm")
        || sample.starts_with(b"\x7fELF")
    {
        return true;
    }
    sample.contains(&0)
}

fn crawlable_href(href: &str) -> bool {
    let Ok(url) = Url::parse(href) else {
        return false;
    };
    if url.scheme() != "http" && url.scheme() != "https" {
        return false;
    }
    let path = url.path();
    !(path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_document_keeps_same_host_and_external_links() {
        let html = b"<html><body><p>Integration</p>\
            <a href=\"/a\">A</a>\
            <a href=\"https://example.com/out\">Out</a>\
            <a href=\"/cdn-cgi/l/email-protection\">Hide</a>\
            <a href=\"javascript:void(0)\">Js</a></body></html>";
        let (markdown, links) = html_document(
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            200,
            "text/html",
            html,
        );
        assert!(markdown.contains("Integration"), "{markdown}");
        assert!(
            links.iter().any(|link| link == "http://127.0.0.1/a"),
            "{links:?}"
        );
        assert!(
            links.iter().any(|link| link == "https://example.com/out"),
            "{links:?}"
        );
        assert!(
            links.iter().all(|link| !link.contains("cdn-cgi")),
            "{links:?}"
        );
        assert!(
            links.iter().all(|link| !link.starts_with("javascript:")),
            "{links:?}"
        );
    }

    #[test]
    fn render_document_rejects_binary_images_and_invalid_pdfs() {
        let png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR";
        let err = render_document(
            "https://example.com/pic.png",
            "https://example.com/pic.png",
            200,
            "image/png",
            png,
        )
        .unwrap_err();
        assert_eq!(err.code, "unsupported_content_type");

        let bad_pdf = b"%PDF-1.4\nnot a real pdf";
        let err = render_document(
            "https://example.com/doc.pdf",
            "https://example.com/doc.pdf",
            200,
            "application/pdf",
            bad_pdf,
        )
        .unwrap_err();
        assert_eq!(err.code, "document_parse_failed");
    }

    #[test]
    fn render_document_extracts_csv_via_document_markdown() {
        let csv = b"name,score\nalice,42\n";
        let (md, links) = render_document(
            "https://example.com/data.csv",
            "https://example.com/data.csv",
            200,
            "text/csv",
            csv,
        )
        .unwrap();
        assert!(md.contains("alice") && md.contains("42"), "{md}");
        assert!(links.is_empty());
    }

    #[test]
    fn extract_meta_refresh_resolves_relative_and_absolute_targets() {
        let base = Url::parse("https://www.baidu.com/").unwrap();
        let html = br#"<html><head><noscript><meta http-equiv="refresh" content="0;url=https://www.baidu.com/baidu.html?from=noscript"></noscript></head></html>"#;
        let next = extract_meta_refresh(html, &base).unwrap();
        assert_eq!(
            next.as_str(),
            "https://www.baidu.com/baidu.html?from=noscript"
        );
    }
}
