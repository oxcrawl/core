use crate::filter::{bm25, prune, split_blocks, word_count, Block};
use crate::token::{tokenize, Tok};
use crawl4rs_core::{
    ContentFilterKind, CrawlerRunConfig, FetchedPage, Link, LinkSet, MarkdownBody, MarkdownSource,
    MediaItem, MediaSet, PageProcessor, ProcessedPage, TableData,
};
use std::collections::BTreeMap;
use url::Url;

pub struct HtmlProcessor;

impl PageProcessor for HtmlProcessor {
    fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage {
        let mut html = page_html(&page.body, cfg.css_selector.as_deref()).into_owned();
        if let Some(selector) = &cfg.excluded_selector {
            html = strip_selector(&html, selector);
        }
        let toks = tokenize(&html);
        let base = base_from_tokens(&toks, &page.final_url);
        let (filtered, meta, links, media, tables) = walk(&toks, &base, cfg, &page.final_url);
        let mut cleaned_html = serialize(&filtered, cfg.keep_data_attributes);
        let markdown_raw = markdown_for_targets(&html, &filtered, cfg, &base);
        let filtered_on = !matches!(cfg.content_filter, ContentFilterKind::None);
        let (fit_html, fit_md) = if !filtered_on {
            let mut fit_html = cleaned_html.clone();
            if fit_html.len() > 300_000 {
                fit_html.truncate(300_000);
            }
            (fit_html, markdown_raw.clone())
        } else {
            let fit_blocks = match cfg.content_filter {
                ContentFilterKind::Bm25 => {
                    let query = cfg.bm25_query.clone().unwrap_or_default();
                    bm25(split_blocks(&filtered), &query)
                }
                ContentFilterKind::Pruning => prune(split_blocks(&filtered), cfg.word_count_threshold.max(1)),
                ContentFilterKind::None => Vec::new(),
            };
            let fit_toks = flatten_blocks(&fit_blocks);
            let mut fit_html = serialize(&fit_toks, cfg.keep_data_attributes);
            if fit_html.len() > 300_000 {
                fit_html.truncate(300_000);
            }
            (fit_html, render_markdown(&fit_toks, cfg, &base))
        };
        let chosen = match cfg.markdown_source {
            MarkdownSource::Raw => render_markdown(&toks, cfg, &base),
            MarkdownSource::Cleaned => markdown_raw,
            MarkdownSource::Fit => fit_md.clone(),
        };
        let plain_text = filtered
            .iter()
            .filter_map(|t| match t {
                Tok::Text(text) => Some(*text),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" ");
        if cfg.prettiify {
            cleaned_html = prettify(&cleaned_html);
        }
        ProcessedPage {
            cleaned_html,
            fit_html: fit_html.clone(),
            markdown: MarkdownBody::from_parts(chosen, fit_md, fit_html, filtered_on),
            links,
            media,
            metadata: meta,
            tables,
            plain_text,
        }
    }
}

fn render_markdown(toks: &[Tok<'_>], cfg: &CrawlerRunConfig, base: &str) -> String {
    let md = markdown_from(toks, cfg.word_count_threshold, base);
    if cfg.only_text {
        md.chars().filter(|ch| *ch != '#' && *ch != '*' && *ch != '`').collect()
    } else {
        md
    }
}

fn markdown_for_targets(html: &str, filtered: &[Tok<'_>], cfg: &CrawlerRunConfig, base: &str) -> String {
    if cfg.target_elements.is_empty() {
        return render_markdown(filtered, cfg, base);
    }
    let mut combined = String::new();
    for selector in &cfg.target_elements {
        combined.push_str(&select_region(html, selector));
    }
    let toks = tokenize(&combined);
    render_markdown(&toks, cfg, base)
}

fn strip_selector(html: &str, selector: &str) -> String {
    let Ok(sel) = scraper::Selector::parse(selector) else {
        return html.to_string();
    };
    let doc = scraper::Html::parse_document(html);
    let mut out = html.to_string();
    for el in doc.select(&sel) {
        let snippet = el.html();
        if let Some(pos) = out.find(&snippet) {
            out.replace_range(pos..pos + snippet.len(), "");
        }
    }
    out
}

fn flatten_blocks<'a>(blocks: &[Block<'a>]) -> Vec<Tok<'a>> {
    blocks.iter().flat_map(|b| b.toks.iter().cloned()).collect()
}

fn page_html<'a>(body: &'a [u8], selector: Option<&str>) -> std::borrow::Cow<'a, str> {
    let text = String::from_utf8_lossy(body);
    match selector {
        Some(selector) => std::borrow::Cow::Owned(select_region(text.as_ref(), selector)),
        None => text,
    }
}

fn select_region(html: &str, selector: &str) -> String {
    let Ok(sel) = scraper::Selector::parse(selector) else {
        return html.to_string();
    };
    let doc = scraper::Html::parse_document(html);
    doc.select(&sel)
        .next()
        .map(|el| el.inner_html())
        .unwrap_or_default()
}

fn base_from_tokens(toks: &[Tok<'_>], page_url: &str) -> String {
    for tok in toks {
        if let Tok::Start { name, attrs, .. } = tok {
            if name.eq_ignore_ascii_case("base") {
                if let Some((_, href)) = attrs.iter().find(|(k, _)| k.eq_ignore_ascii_case("href")) {
                    if let Ok(base) = Url::parse(page_url) {
                        if let Ok(joined) = base.join(href) {
                            return joined.to_string();
                        }
                    }
                }
            }
        }
    }
    page_url.to_string()
}

fn walk<'a>(
    toks: &[Tok<'a>],
    base: &str,
    cfg: &CrawlerRunConfig,
    page_url: &str,
) -> (
    Vec<Tok<'a>>,
    BTreeMap<String, String>,
    LinkSet,
    MediaSet,
    Vec<TableData>,
) {
    let mut filtered = Vec::new();
    let mut meta = BTreeMap::new();
    let mut links = LinkSet::default();
    let mut media = MediaSet::default();
    let mut tables = Vec::new();
    let mut skip_depth = 0usize;
    let mut current_link: Option<String> = None;
    let mut link_text = String::new();
    let mut link_title = String::new();
    let mut in_title = false;
    let mut title_text = String::new();
    let page_host = Url::parse(page_url).ok().and_then(|u| u.host_str().map(|h| h.to_string()));
    let mut table: Option<TableBuild> = None;
    let mut in_cell = false;
    let mut cell = String::new();
    let mut row: Vec<String> = Vec::new();
    let mut header_row = false;

    for tok in toks {
        match tok {
            Tok::Start { name, attrs, self_closing } => {
                let lname = name.to_ascii_lowercase();
                if skip_depth > 0 {
                    if !self_closing && !is_void(&lname) {
                        skip_depth += 1;
                    }
                    continue;
                }
                if dropped_tag(&lname, cfg) {
                    if !self_closing && !is_void(&lname) {
                        skip_depth = 1;
                    }
                    continue;
                }
                if lname == "meta" {
                    capture_meta(attrs, &mut meta);
                }
                if lname == "title" {
                    in_title = true;
                    title_text.clear();
                }
                if lname == "a" {
                    current_link = None;
                    link_text.clear();
                    link_title.clear();
                    if let Some(href) = attr(attrs, "href") {
                        if let Some(abs) = absolute(base, href) {
                            if !is_infrastructure_url(&abs) {
                                current_link = Some(abs);
                                link_title = attr(attrs, "title").unwrap_or("").trim().to_string();
                            }
                        }
                    }
                }
                if matches!(lname.as_str(), "img" | "video" | "audio" | "source") {
                    if let Some(src) = attr(attrs, "src").and_then(|s| absolute(base, s)) {
                        let alt = attr(attrs, "alt").unwrap_or("").to_string();
                        let srcset = attr(attrs, "srcset").unwrap_or("").to_string();
                        let desc = if word_count(&alt) >= cfg.image_description_min_word_threshold {
                            alt.clone()
                        } else {
                            String::new()
                        };
                        let score = image_score(&src, &alt, &desc);
                        let item = MediaItem { src, alt, desc, srcset, score };
                        match lname.as_str() {
                            "img" => media.images.push(item),
                            "video" | "source" => media.videos.push(item),
                            "audio" => media.audios.push(item),
                            _ => {}
                        }
                    }
                }
                if lname == "table" {
                    table = Some(TableBuild::default());
                }
                if lname == "tr" {
                    row.clear();
                    header_row = false;
                }
                if lname == "th" || lname == "td" {
                    in_cell = true;
                    header_row = lname == "th";
                    cell.clear();
                }
                filtered.push(Tok::Start {
                    name,
                    attrs: attrs.clone(),
                    self_closing: *self_closing,
                });
            }
            Tok::End { name } => {
                let lname = name.to_ascii_lowercase();
                if skip_depth > 0 {
                    if dropped_tag(&lname, cfg) || skip_depth > 1 {
                        skip_depth = skip_depth.saturating_sub(1);
                    }
                    if skip_depth > 0 && dropped_tag(&lname, cfg) {
                        skip_depth = 0;
                    }
                    continue;
                }
                if lname == "a" {
                    if let Some(href) = current_link.take() {
                        let mut text = link_text.trim().to_string();
                        let title = std::mem::take(&mut link_title);
                        if text.is_empty() {
                            text = title.clone();
                        }
                        let host = Url::parse(&href).ok().and_then(|u| u.host_str().map(|h| h.to_string()));
                        let external = match (&page_host, &host) {
                            (Some(a), Some(b)) => !a.eq_ignore_ascii_case(b),
                            _ => false,
                        };
                        if !social_or_blocked(host.as_deref(), cfg) {
                            let link = Link {
                                href: href.clone(),
                                text,
                                title,
                                domain: host.unwrap_or_default(),
                                context: context_window(&link_text),
                                ..Link::default()
                            };
                            if !(external && cfg.exclude_external_links) {
                                if external {
                                    links.external.push(link);
                                } else {
                                    links.internal.push(link);
                                }
                            }
                        }
                    } else {
                        link_title.clear();
                    }
                }
                if lname == "title" {
                    in_title = false;
                    let title = collapse_ws(&title_text);
                    if !title.is_empty() {
                        meta.insert("title".into(), title);
                    }
                    title_text.clear();
                }
                if in_cell && (lname == "td" || lname == "th") {
                    row.push(cell.trim().to_string());
                    in_cell = false;
                    cell.clear();
                }
                if lname == "tr" {
                    if let Some(table) = table.as_mut() {
                        if header_row || table.headers.is_empty() && row.iter().all(|c| !c.is_empty()) && table.rows.is_empty() && header_row {
                            table.headers = row.clone();
                        } else if header_row && table.headers.is_empty() {
                            table.headers = row.clone();
                        } else {
                            table.rows.push(row.clone());
                        }
                    }
                    row.clear();
                    header_row = false;
                }
                if lname == "table" {
                    if let Some(built) = table.take() {
                        tables.push(TableData {
                            headers: built.headers,
                            rows: built.rows,
                        });
                    }
                }
                filtered.push(Tok::End { name });
            }
            Tok::Text(text) => {
                if skip_depth > 0 {
                    continue;
                }
                if in_title {
                    title_text.push_str(text);
                }
                if current_link.is_some() {
                    link_text.push_str(text);
                }
                if in_cell {
                    cell.push_str(text);
                }
                filtered.push(Tok::Text(text));
            }
        }
    }
    media.images.retain(|item| item.score >= cfg.image_score_threshold);
    if cfg.exclude_external_images {
        let page_host = page_host.clone();
        media.images.retain(|item| {
            let host = Url::parse(&item.src).ok().and_then(|u| u.host_str().map(|h| h.to_string()));
            match (&page_host, host) {
                (Some(page), Some(image)) => page.eq_ignore_ascii_case(&image),
                _ => true,
            }
        });
    }
    (filtered, meta, links, media, tables)
}

fn social_or_blocked(host: Option<&str>, cfg: &CrawlerRunConfig) -> bool {
    let Some(host) = host else {
        return false;
    };
    if cfg.exclude_domains.iter().any(|domain| host_matches(host, domain)) {
        return true;
    }
    cfg.exclude_social_media_links && SOCIAL_HOSTS.iter().any(|domain| host_matches(host, domain))
}

fn host_matches(host: &str, domain: &str) -> bool {
    host.eq_ignore_ascii_case(domain)
        || host.to_ascii_lowercase().ends_with(&format!(".{domain}"))
}

const SOCIAL_HOSTS: &[&str] = &[
    "facebook.com",
    "twitter.com",
    "x.com",
    "instagram.com",
    "linkedin.com",
    "youtube.com",
    "tiktok.com",
    "pinterest.com",
    "reddit.com",
];

fn context_window(text: &str) -> String {
    let collapsed = collapse_ws(text);
    let chars: Vec<char> = collapsed.chars().collect();
    if chars.len() <= 160 {
        return collapsed;
    }
    chars[chars.len() - 160..].iter().collect()
}

#[derive(Default)]
struct TableBuild {
    headers: Vec<String>,
    rows: Vec<Vec<String>>,
}

fn is_dropped(name: &str) -> bool {
    matches!(name, "script" | "style" | "noscript")
}

fn dropped_tag(name: &str, cfg: &CrawlerRunConfig) -> bool {
    is_dropped(name)
        || cfg.excluded_tags.iter().any(|tag| tag.eq_ignore_ascii_case(name))
        || (cfg.remove_forms && name == "form")
}

fn is_void(name: &str) -> bool {
    matches!(
        name,
        "area" | "base" | "br" | "col" | "embed" | "hr" | "img" | "input" | "link" | "meta" | "source" | "track" | "wbr"
    )
}

fn attr<'a>(attrs: &[(&'a str, &'a str)], name: &str) -> Option<&'a str> {
    attrs
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| *v)
}

fn capture_meta(attrs: &[(&str, &str)], meta: &mut BTreeMap<String, String>) {
    let name = attr(attrs, "name").or_else(|| attr(attrs, "property"));
    let content = attr(attrs, "content");
    if let (Some(name), Some(content)) = (name, content) {
        meta.insert(name.to_string(), content.to_string());
    }
}

fn absolute(base: &str, href: &str) -> Option<String> {
    if href.starts_with("javascript:") || href.starts_with("data:") {
        return None;
    }
    let base = Url::parse(base).ok()?;
    base.join(href).ok().map(|u| u.to_string())
}

/// Cloudflare injects hidden `/cdn-cgi/` links. Following them fetches a decoy
/// page and spends a crawl slot that should have gone to a real document.
fn is_infrastructure_url(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    let path = parsed.path();
    path.eq_ignore_ascii_case("/cdn-cgi") || path.to_ascii_lowercase().starts_with("/cdn-cgi/")
}

fn collapse_ws(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn image_score(src: &str, alt: &str, desc: &str) -> i32 {
    let mut score = 1;
    if !alt.is_empty() {
        score += 1;
    }
    if !desc.is_empty() {
        score += 2;
    }
    let lower = src.to_ascii_lowercase();
    if lower.contains("pixel") || lower.contains("1x1") || lower.contains("spacer") || lower.contains("sprite") {
        score -= 2;
    }
    if lower.contains("icon") || lower.contains("logo") {
        score -= 1;
    }
    score
}

fn serialize(toks: &[Tok<'_>], keep_data: bool) -> String {
    let mut out = String::new();
    for tok in toks {
        match tok {
            Tok::Start { name, attrs, self_closing } => {
                out.push('<');
                out.push_str(name);
                for (k, v) in attrs {
                    if !keep_data && k.to_ascii_lowercase().starts_with("data-") {
                        continue;
                    }
                    out.push(' ');
                    out.push_str(k);
                    out.push_str("=\"");
                    out.push_str(&v.replace('"', "&quot;"));
                    out.push('"');
                }
                if *self_closing {
                    out.push_str(" />");
                } else {
                    out.push('>');
                }
            }
            Tok::End { name } => {
                out.push_str("</");
                out.push_str(name);
                out.push('>');
            }
            Tok::Text(text) => out.push_str(text),
        }
    }
    out
}

fn prettify(html: &str) -> String {
    html.replace("><", ">\n<")
}

pub fn markdown_from(toks: &[Tok<'_>], word_threshold: usize, base: &str) -> String {
    let mut out = String::new();
    let mut list_depth = 0i32;
    let mut ol = false;
    let mut ol_index = 0i32;
    let mut in_pre = false;
    let mut in_code = false;
    let mut heading = 0i32;
    let mut link: Option<String> = None;
    let mut link_text = String::new();
    let mut link_title = String::new();
    let mut skip_title = false;
    for (index, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Start { name, attrs, .. } => {
                let lname = name.to_ascii_lowercase();
                match lname.as_str() {
                    "h1" | "h2" | "h3" | "h4" | "h5" | "h6" => {
                        let level = lname.as_bytes()[1] - b'0';
                        heading += 1;
                        if !out.is_empty() && !out.ends_with('\n') {
                            out.push('\n');
                        }
                        out.push('\n');
                        for _ in 0..level {
                            out.push('#');
                        }
                        out.push(' ');
                    }
                    "p" | "div" | "section" | "article" | "br" => {
                        if lname == "br" {
                            out.push('\n');
                        } else if !out.ends_with("\n\n") && !out.is_empty() {
                            out.push_str("\n\n");
                        }
                    }
                    "li" => {
                        out.push('\n');
                        for _ in 1..list_depth {
                            out.push_str("  ");
                        }
                        if ol {
                            ol_index += 1;
                            out.push_str(&format!("{ol_index}. "));
                        } else {
                            out.push_str("- ");
                        }
                    }
                    "ul" => {
                        list_depth += 1;
                        ol = false;
                    }
                    "ol" => {
                        list_depth += 1;
                        ol = true;
                        ol_index = 0;
                    }
                    "pre" => {
                        out.push_str("\n\n```\n");
                        in_pre = true;
                    }
                    "code" if !in_pre => {
                        // Commands in <code> are short on purpose. The word-count
                        // gate below is for nav crumbs, so it must not apply here.
                        in_code = true;
                        out.push('`');
                    }
                    "a" => {
                        link = attr(attrs, "href").map(|s| s.to_string());
                        link_title = attr(attrs, "title").unwrap_or("").trim().to_string();
                        link_text.clear();
                    }
                    "img" => {
                        let alt = attr(attrs, "alt").unwrap_or("");
                        let src = attr(attrs, "src").unwrap_or("");
                        out.push_str(&format!("![{alt}]({src})"));
                    }
                    "strong" | "b" => out.push_str("**"),
                    "em" | "i" => out.push('*'),
                    "blockquote" => out.push_str("\n> "),
                    "title" => skip_title = true,
                    _ => {}
                }
            }
            Tok::End { name } => {
                let lname = name.to_ascii_lowercase();
                match lname.as_str() {
                    "h1" | "h2" | "h3" | "h4" | "h5" | "h6" => {
                        heading = (heading - 1).max(0);
                        out.push('\n');
                    }
                    "p" => out.push('\n'),
                    "ul" | "ol" => {
                        list_depth = (list_depth - 1).max(0);
                        out.push('\n');
                    }
                    "pre" => {
                        out.push_str("\n```\n");
                        in_pre = false;
                    }
                    "code" if !in_pre => {
                        in_code = false;
                        out.push('`');
                    }
                    "a" => {
                        let visible = link_text.trim().replace('\n', " ");
                        let title = std::mem::take(&mut link_title);
                        link_text.clear();
                        if let Some(href) = link.take() {
                            match absolute(base, &href) {
                                Some(href) if !is_infrastructure_url(&href) => {
                                    let text = if visible.is_empty() { title.clone() } else { visible };
                                    let quoted = if !title.is_empty() && title != text {
                                        title.as_str()
                                    } else {
                                        ""
                                    };
                                    out.push_str(&markdown_link(&text, &href, quoted));
                                }
                                _ => {
                                    if !visible.is_empty() {
                                        out.push_str(&visible);
                                    }
                                }
                            }
                        } else if !visible.is_empty() {
                            out.push_str(&visible);
                        }
                    }
                    "strong" | "b" => out.push_str("**"),
                    "em" | "i" => out.push('*'),
                    "title" => skip_title = false,
                    _ => {}
                }
            }
            Tok::Text(text) => {
                if skip_title {
                    continue;
                }
                if heading == 0
                    && word_threshold > 0
                    && !in_pre
                    && !in_code
                    && link.is_none()
                    && !adjacent_to_inline_code(toks, index)
                    && word_count(text) < word_threshold
                    && text.trim().len() < 40
                {
                    continue;
                }
                if link.is_some() {
                    link_text.push_str(text);
                } else {
                    out.push_str(text);
                }
            }
        }
    }
    collapse_blank(&out)
}

/// Short words glued to an inline command, such as 「为」 or 「首先需要安装Go,」,
/// belong with that command. Nav crumbs are not next to a `<code>` tag.
fn adjacent_to_inline_code(toks: &[Tok<'_>], index: usize) -> bool {
    neighbor_is_code(toks, index, -1) || neighbor_is_code(toks, index, 1)
}

fn neighbor_is_code(toks: &[Tok<'_>], index: usize, step: isize) -> bool {
    let mut cursor = index as isize + step;
    while cursor >= 0 && (cursor as usize) < toks.len() {
        match &toks[cursor as usize] {
            Tok::Text(text) if text.trim().is_empty() => {}
            Tok::Start { name, .. } | Tok::End { name } if name.eq_ignore_ascii_case("code") => return true,
            _ => return false,
        }
        cursor += step;
    }
    false
}

fn markdown_link(text: &str, href: &str, title: &str) -> String {
    if title.is_empty() {
        format!("[{text}]({href})")
    } else {
        format!("[{text}]({href} \"{}\")", escape_markdown_title(title))
    }
}

fn escape_markdown_title(title: &str) -> String {
    let mut out = String::with_capacity(title.len());
    for ch in title.chars() {
        match ch {
            '\\' | '"' | '(' | ')' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn collapse_blank(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut blanks = 0;
    for line in input.lines() {
        if line.trim().is_empty() {
            blanks += 1;
            if blanks <= 2 {
                out.push('\n');
            }
        } else {
            blanks = 0;
            out.push_str(line.trim_end());
            out.push('\n');
        }
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markdown_links_and_title() {
        let html = b"<html><head><title>Hello</title><meta name=\"description\" content=\"Desc\"></head><body><nav>nope</nav><h1>Title</h1><p>Hello <a href=\"/a\">world</a> and more words here.</p><img src=\"/i.png\" alt=\"pic\"><table><tr><th>H</th></tr><tr><td>C</td></tr></table></body></html>";
        let page = FetchedPage {
            url: "https://example.com/page".into(),
            final_url: "https://example.com/page".into(),
            status: 200,
            headers: vec![],
            body: html.to_vec(),
            early_links: vec![],
            screenshot: None,
            pdf: None,
            js_result: None,
        ..FetchedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.excluded_tags = vec!["nav".into()];
        let processed = HtmlProcessor.process(&page, &cfg);
        assert_eq!(processed.metadata.get("description").map(String::as_str), Some("Desc"));
        assert_eq!(processed.metadata.get("title").map(String::as_str), Some("Hello"));
        assert!(processed.markdown.raw.contains("# Title"));
        assert!(processed.markdown.raw.contains("[world](https://example.com/a)"));
        assert!(processed.markdown.markdown_with_citations.contains("world[1]"));
        assert!(processed.markdown.references_markdown.contains("https://example.com/a"));
        assert!(!processed.markdown.filtered);
        assert!(processed.markdown.raw.contains("![pic](/i.png)"));
        assert!(processed.links.internal.iter().any(|l| l.href.ends_with("/a")));
        assert!(!processed.cleaned_html.contains("<nav"));
        assert_eq!(processed.tables.len(), 1);
        assert_eq!(processed.media.images.len(), 1);
    }

    #[test]
    fn drops_doctype_honeypot_and_keeps_link_titles() {
        let html = "<!doctype html><html><head><title> \n 容器与动态链接 \n </title></head><body><a href=\"/cdn-cgi/content?id=1\"></a><a href=\"/about\" title=\"关于\">关于</a><a href=\"#top\" title=\"回到顶部 (Alt + G)\"></a><a href=\"/logo\" title=\"ffgan's blog (Alt + H)\">logo</a><p>正文</p></body></html>";
        let page = FetchedPage {
            url: "https://example.com/post".into(),
            final_url: "https://example.com/post".into(),
            status: 200,
            headers: vec![],
            body: html.as_bytes().to_vec(),
            early_links: vec![],
            screenshot: None,
            pdf: None,
            js_result: None,
        ..FetchedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        let processed = HtmlProcessor.process(&page, &cfg);
        let md = &processed.markdown.raw;
        assert!(!md.to_ascii_lowercase().contains("<!doctype"));
        assert!(!md.contains("cdn-cgi"));
        assert!(md.contains("[关于](https://example.com/about)"));
        assert!(md.contains("[回到顶部 (Alt + G)](https://example.com/post#top)"));
        assert!(md.contains("[logo](https://example.com/logo \"ffgan's blog \\(Alt + H\\)\")"));
        assert!(md.contains("正文"));
        assert_eq!(
            processed.metadata.get("title").map(String::as_str),
            Some("容器与动态链接")
        );
        assert!(processed.links.internal.iter().any(|link| link.text == "回到顶部 (Alt + G)"));
        assert!(processed.links.internal.iter().all(|link| !link.href.contains("cdn-cgi")));
    }

    #[test]
    fn keeps_inline_commands_when_word_threshold_drops_short_text() {
        let html = r#"<html><body>
            <span>Menu</span>
            <p>然后就可以直接执行<code>go mod tidy</code>。装依赖没有什么问题，大部分情况下都是网络问题，记得全程科学上网。最后就尝试一下<code>go build</code>。</p>
            <p>首先需要安装Go,<code>dnf install go -y</code>。</p>
            <p>里面目前列出了<code>linux/ppc64le linux/amd64</code>为<code>SUPPORTED_OSARCH</code>。</p>
            <pre><code>make test</code></pre>
        </body></html>"#;
        let page = FetchedPage {
            url: "https://example.com/post".into(),
            final_url: "https://example.com/post".into(),
            status: 200,
            headers: vec![],
            body: html.as_bytes().to_vec(),
            early_links: vec![],
            screenshot: None,
            pdf: None,
            js_result: None,
            ..FetchedPage::default()
        };
        let processed = HtmlProcessor.process(&page, &CrawlerRunConfig::default());
        let md = &processed.markdown.raw;
        assert!(md.contains("然后就可以直接执行`go mod tidy`"), "{md}");
        assert!(md.contains("尝试一下`go build`"), "{md}");
        assert!(md.contains("首先需要安装Go,`dnf install go -y`"), "{md}");
        assert!(md.contains("`linux/ppc64le linux/amd64`为`SUPPORTED_OSARCH`"), "{md}");
        assert!(md.contains("make test"), "{md}");
        assert!(!md.contains("`make test`"), "{md}");
        assert!(!md.contains("Menu"), "{md}");
    }
}
