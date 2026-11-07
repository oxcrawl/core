use crate::filter::{Block, bm25, prune, split_blocks, word_count};
use crate::token::{Tok, tokenize};
use crawl4rs_core::{
    ContentFilterKind, CrawlerRunConfig, FetchedPage, Link, LinkSet, MarkdownBody, MarkdownSource,
    MediaItem, MediaSet, PageProcessor, ProcessedPage, TableData,
};
use std::collections::BTreeMap;
use url::Url;

pub struct HtmlProcessor;

impl PageProcessor for HtmlProcessor {
    fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage {
        let html = prepare_html(&page.body, cfg);
        let toks = tokenize(&html);
        let base = base_from_tokens(&toks, &page.final_url);
        let (filtered, meta, links, media, tables) = walk(&toks, &base, cfg, &page.final_url);
        let mut cleaned_html = serialize(&filtered, cfg.keep_data_attributes);
        let markdown_raw = markdown_for_targets(&html, &filtered, cfg, &base);
        let filtered_on = !matches!(cfg.content_filter, ContentFilterKind::None);
        let (fit_html, fit_md) = if !filtered_on {
            let mut fit_html = cleaned_html.clone();
            truncate_utf8(&mut fit_html, 300_000);
            (fit_html, markdown_raw.clone())
        } else {
            let fit_blocks = match cfg.content_filter {
                ContentFilterKind::Bm25 => {
                    let query = cfg.bm25_query.clone().unwrap_or_default();
                    bm25(split_blocks(&filtered), &query)
                }
                ContentFilterKind::Pruning => {
                    prune(split_blocks(&filtered), cfg.word_count_threshold.max(1))
                }
                ContentFilterKind::None => Vec::new(),
            };
            let fit_toks = flatten_blocks(&fit_blocks);
            let mut fit_html = serialize(&fit_toks, cfg.keep_data_attributes);
            truncate_utf8(&mut fit_html, 300_000);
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
        md.chars()
            .filter(|ch| *ch != '#' && *ch != '*' && *ch != '`')
            .collect()
    } else {
        md
    }
}

fn markdown_for_targets(
    html: &str,
    filtered: &[Tok<'_>],
    cfg: &CrawlerRunConfig,
    base: &str,
) -> String {
    if cfg.target_elements.is_empty() {
        return render_markdown(filtered, cfg, base);
    }
    let doc = scraper::Html::parse_document(html);
    let mut combined = String::new();
    for selector in &cfg.target_elements {
        combined.push_str(&region_from(&doc, selector, html));
    }
    let toks = tokenize(&combined);
    render_markdown(&toks, cfg, base)
}

fn prepare_html(body: &[u8], cfg: &CrawlerRunConfig) -> String {
    let borrowed = String::from_utf8_lossy(body);
    let text = if noscript_unbalanced(borrowed.as_ref()) {
        strip_noscript_tags(borrowed.as_ref())
    } else {
        borrowed.into_owned()
    };
    match (
        cfg.css_selector.as_deref(),
        cfg.excluded_selector.as_deref(),
    ) {
        (None, None) => text,
        (Some(selector), excluded) => {
            let doc = scraper::Html::parse_document(text.as_ref());
            let html = region_from(&doc, selector, text.as_ref());
            match excluded {
                Some(excluded) => strip_selector(&html, excluded),
                None => html,
            }
        }
        (None, Some(excluded)) => strip_selector(&text, excluded),
    }
}

/// Drop `<noscript>` tags and keep their contents when one opener is left
/// unclosed. A scripting-enabled browser serializes a nested noscript by
/// ending it at the first close tag. A parser that allows nesting then treats
/// the rest of the document as the noscript body, and deleting the element
/// deletes the page. Balanced documents are left untouched, matching
/// Crawl4AI's `unwrap_orphaned_noscript`.
fn noscript_unbalanced(html: &str) -> bool {
    let bytes = html.as_bytes();
    let mut opens = 0usize;
    let mut closes = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if starts_ci(&bytes[i..], b"<!--") {
            i = bytes[i..]
                .windows(3)
                .position(|w| w == b"-->")
                .map(|end| i + end + 3)
                .unwrap_or(bytes.len());
            continue;
        }
        if starts_ci(&bytes[i..], b"<script") && tag_boundary(bytes, i + 7) {
            i = skip_region(bytes, i, b"</script");
            continue;
        }
        if starts_ci(&bytes[i..], b"<style") && tag_boundary(bytes, i + 6) {
            i = skip_region(bytes, i, b"</style");
            continue;
        }
        if starts_ci(&bytes[i..], b"<noscript") && tag_boundary(bytes, i + 9) {
            opens += 1;
            i += 9;
            continue;
        }
        if starts_ci(&bytes[i..], b"</noscript") && tag_boundary(bytes, i + 10) {
            closes += 1;
            i += 10;
            continue;
        }
        i += 1;
    }
    opens > closes
}

fn tag_boundary(bytes: &[u8], at: usize) -> bool {
    !bytes.get(at).is_some_and(|b| b.is_ascii_alphanumeric())
}

fn starts_ci(hay: &[u8], needle: &[u8]) -> bool {
    hay.len() >= needle.len() && hay[..needle.len()].eq_ignore_ascii_case(needle)
}

fn skip_region(bytes: &[u8], start: usize, close: &[u8]) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if starts_ci(&bytes[i..], close) && tag_boundary(bytes, i + close.len()) {
            let rest = &bytes[i + close.len()..];
            let end = rest.iter().position(|b| *b == b'>').unwrap_or(rest.len());
            return (i + close.len() + end + 1).min(bytes.len());
        }
        i += 1;
    }
    bytes.len()
}

fn strip_noscript_tags(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut i = 0usize;
    while i < html.len() {
        let is_open = starts_ci(&bytes[i..], b"<noscript") && tag_boundary(bytes, i + 9);
        let is_close = starts_ci(&bytes[i..], b"</noscript") && tag_boundary(bytes, i + 10);
        if is_open || is_close {
            if let Some(end) = bytes[i..].iter().position(|b| *b == b'>') {
                i += end + 1;
                continue;
            }
        }
        let ch = html[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn region_from(doc: &scraper::Html, selector: &str, fallback: &str) -> String {
    let Ok(sel) = scraper::Selector::parse(selector) else {
        return fallback.to_string();
    };
    doc.select(&sel)
        .next()
        .map(|el| el.inner_html())
        .unwrap_or_else(|| fallback.to_string())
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

fn base_from_tokens(toks: &[Tok<'_>], page_url: &str) -> String {
    for tok in toks {
        if let Tok::Start { name, attrs, .. } = tok {
            if name.eq_ignore_ascii_case("base") {
                if let Some((_, href)) = attrs.iter().find(|(k, _)| k.eq_ignore_ascii_case("href"))
                {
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
    let mut skip: Vec<String> = Vec::new();
    let mut current_link: Option<String> = None;
    let mut link_text = String::new();
    let mut link_title = String::new();
    let mut in_title = false;
    let mut title_text = String::new();
    let page_host = Url::parse(page_url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_string()));
    let mut table: Option<TableBuild> = None;
    let mut in_cell = false;
    let mut cell = String::new();
    let mut row: Vec<String> = Vec::new();
    let mut header_row = false;

    for tok in toks {
        match tok {
            Tok::Start {
                name,
                attrs,
                self_closing,
            } => {
                let lname = name.to_ascii_lowercase();
                if !skip.is_empty() {
                    if !*self_closing && !is_void(&lname) {
                        skip.push(lname);
                    }
                    continue;
                }
                if dropped_tag(&lname, cfg) || is_chrome(&lname, attrs) {
                    if !*self_closing && !is_void(&lname) {
                        skip.push(lname);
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
                        let href = decode_entities(href);
                        if let Some(abs) = absolute(base, href.as_ref()) {
                            if !is_infrastructure_url(&abs) {
                                current_link = Some(abs);
                                link_title = decode_entities(attr(attrs, "title").unwrap_or(""))
                                    .trim()
                                    .to_string();
                            }
                        }
                    }
                }
                if matches!(lname.as_str(), "img" | "video" | "audio" | "source") {
                    if let Some(src) = attr(attrs, "src")
                        .map(decode_entities)
                        .as_ref()
                        .and_then(|s| absolute(base, s.as_ref()))
                    {
                        let alt = decode_entities(attr(attrs, "alt").unwrap_or("")).into_owned();
                        let srcset =
                            decode_entities(attr(attrs, "srcset").unwrap_or("")).into_owned();
                        let desc = if word_count(&alt) >= cfg.image_description_min_word_threshold {
                            alt.clone()
                        } else {
                            String::new()
                        };
                        let score = image_score(&src, &alt, &desc);
                        let item = MediaItem {
                            src,
                            alt,
                            desc,
                            srcset,
                            score,
                        };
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
                if !skip.is_empty() {
                    // Unclosed children inside a skipped region must not keep
                    // the rest of the page hidden. `</nav>` closes the nav
                    // and every tag still open inside it.
                    if let Some(pos) = skip.iter().rposition(|open| open == &lname) {
                        skip.truncate(pos);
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
                        let host = Url::parse(&href)
                            .ok()
                            .and_then(|u| u.host_str().map(|h| h.to_string()));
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
                        if header_row
                            || table.headers.is_empty()
                                && row.iter().all(|c| !c.is_empty())
                                && table.rows.is_empty()
                                && header_row
                        {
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
                if !skip.is_empty() {
                    continue;
                }
                let decoded = decode_entities(text);
                if in_title {
                    title_text.push_str(decoded.as_ref());
                }
                if current_link.is_some() {
                    link_text.push_str(decoded.as_ref());
                }
                if in_cell {
                    cell.push_str(decoded.as_ref());
                }
                filtered.push(Tok::Text(text));
            }
        }
    }
    media
        .images
        .retain(|item| item.score >= cfg.image_score_threshold);
    if cfg.exclude_external_images {
        let page_host = page_host.clone();
        media.images.retain(|item| {
            let host = Url::parse(&item.src)
                .ok()
                .and_then(|u| u.host_str().map(|h| h.to_string()));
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
    if cfg
        .exclude_domains
        .iter()
        .any(|domain| host_matches(host, domain))
    {
        return true;
    }
    cfg.exclude_social_media_links && SOCIAL_HOSTS.iter().any(|domain| host_matches(host, domain))
}

fn host_matches(host: &str, domain: &str) -> bool {
    host.eq_ignore_ascii_case(domain) || host.to_ascii_lowercase().ends_with(&format!(".{domain}"))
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
        || cfg
            .excluded_tags
            .iter()
            .any(|tag| tag.eq_ignore_ascii_case(name))
        || (cfg.remove_forms && name == "form")
}

fn is_void(name: &str) -> bool {
    matches!(
        name,
        "area"
            | "base"
            | "br"
            | "col"
            | "embed"
            | "hr"
            | "img"
            | "input"
            | "link"
            | "meta"
            | "source"
            | "track"
            | "wbr"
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
        meta.insert(name.to_string(), decode_entities(content).into_owned());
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
    if lower.contains("pixel")
        || lower.contains("1x1")
        || lower.contains("spacer")
        || lower.contains("sprite")
    {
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
            Tok::Start {
                name,
                attrs,
                self_closing,
            } => {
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
    // `Some(true)` is `<sup>`, `Some(false)` is `<sub>`.
    let mut script: Option<bool> = None;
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
                        link = attr(attrs, "href").map(|s| decode_entities(s).into_owned());
                        link_title = decode_entities(attr(attrs, "title").unwrap_or(""))
                            .trim()
                            .to_string();
                        link_text.clear();
                    }
                    "sub" => script = Some(false),
                    "sup" => script = Some(true),
                    "img" => {
                        let alt = decode_entities(attr(attrs, "alt").unwrap_or(""));
                        let src = decode_entities(attr(attrs, "src").unwrap_or(""));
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
                    "sub" | "sup" => script = None,
                    "a" => {
                        let visible = link_text.trim().replace('\n', " ");
                        let title = std::mem::take(&mut link_title);
                        link_text.clear();
                        let href = link.take();
                        if is_formula_atom(&visible)
                            && (next_element_is_script(toks, index) || ends_with_script(&out))
                        {
                            out.push_str(&visible);
                        } else if let Some(href) = href {
                            match absolute(base, &href) {
                                Some(href) if !is_infrastructure_url(&href) => {
                                    let text = if visible.is_empty() {
                                        title.clone()
                                    } else {
                                        unwrap_citation(&visible).to_string()
                                    };
                                    if !text.is_empty() {
                                        let quoted = if !title.is_empty()
                                            && title != text
                                            && title != visible
                                        {
                                            title.as_str()
                                        } else {
                                            ""
                                        };
                                        out.push_str(&markdown_link(&text, &href, quoted));
                                    }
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
                let decoded = decode_entities(text);
                if let Some(sup) = script {
                    if link.is_some() {
                        link_text.push_str(decoded.as_ref());
                    } else {
                        for ch in decoded.chars() {
                            out.push(map_script(ch, sup));
                        }
                    }
                    continue;
                }
                if heading == 0
                    && word_threshold > 0
                    && !in_pre
                    && !in_code
                    && link.is_none()
                    && !adjacent_to_inline(toks, index)
                    && word_count(text) < word_threshold
                    && text.trim().len() < 40
                {
                    continue;
                }
                if link.is_some() {
                    link_text.push_str(decoded.as_ref());
                } else {
                    out.push_str(decoded.as_ref());
                }
            }
        }
    }
    collapse_blank(&out)
}

/// Short words glued to an inline command, formula, or link, such as 「为」 or
/// 「（」 before H₂O, belong with that run. Nav crumbs are not next to one.
fn adjacent_to_inline(toks: &[Tok<'_>], index: usize) -> bool {
    neighbor_is_inline(toks, index, -1) || neighbor_is_inline(toks, index, 1)
}

fn neighbor_is_inline(toks: &[Tok<'_>], index: usize, step: isize) -> bool {
    let mut cursor = index as isize + step;
    while cursor >= 0 && (cursor as usize) < toks.len() {
        match &toks[cursor as usize] {
            Tok::Text(text) if text.trim().is_empty() => {}
            Tok::Start { name, .. } | Tok::End { name } if is_kept_inline(name) => return true,
            _ => return false,
        }
        cursor += step;
    }
    false
}

fn is_kept_inline(name: &str) -> bool {
    ["a", "sub", "sup", "strong", "b", "em", "i", "code", "abbr"]
        .iter()
        .any(|tag| name.eq_ignore_ascii_case(tag))
}

fn markdown_link(text: &str, href: &str, title: &str) -> String {
    if title.is_empty() {
        format!("[{text}]({href})")
    } else {
        format!("[{text}]({href} \"{}\")", escape_markdown_title(title))
    }
}

fn truncate_utf8(text: &mut String, max_bytes: usize) {
    if text.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
}

fn is_chrome(name: &str, attrs: &[(&str, &str)]) -> bool {
    // A pagination nav is how a crawl walks past the first page. It is often
    // wrapped by `<footer class="page-footer">`, so that wrapper stays too.
    if is_pagination(attrs) {
        return false;
    }
    // A plain <nav> often holds the page's own actions, such as rust-lang.org's
    // Install link. Wikipedia chrome is selected by class, id, or role below.
    if attr(attrs, "role")
        .is_some_and(|role| matches!(role, "navigation" | "banner" | "contentinfo" | "search"))
    {
        return true;
    }
    let site_footer = name == "footer"
        && (attr(attrs, "id").is_some_and(chrome_attr)
            || attr(attrs, "class").is_some_and(chrome_attr));
    site_footer
        || attr(attrs, "id").is_some_and(chrome_attr)
        || attr(attrs, "class").is_some_and(chrome_attr)
}

fn is_pagination(attrs: &[(&str, &str)]) -> bool {
    fn marked(value: &str) -> bool {
        value.split_whitespace().any(|token| {
            let token = token.to_ascii_lowercase();
            token == "pagination"
                || token == "pager"
                || token.contains("pagination")
                || token.contains("pager")
        })
    }
    attr(attrs, "class").is_some_and(marked)
        || attr(attrs, "id").is_some_and(marked)
        || attr(attrs, "aria-label").is_some_and(|label| label.eq_ignore_ascii_case("pagination"))
}

fn chrome_attr(value: &str) -> bool {
    value.split_whitespace().any(chrome_token)
}

fn chrome_token(token: &str) -> bool {
    const CHROME: &[&str] = &[
        "mw-jump-link",
        "mw-header",
        "vector-header",
        "vector-header-container",
        "vector-sticky-header",
        "vector-sticky-header-container",
        "vector-main-menu",
        "vector-main-menu-landmark",
        "vector-main-menu-dropdown",
        "vector-user-links",
        "vector-appearance",
        "vector-appearance-landmark",
        "vector-page-tools",
        "vector-page-tools-landmark",
        "vector-dropdown",
        "vector-column-start",
        "vector-column-end",
        "mw-portlet-lang",
        "interlanguage-link",
        "mw-panel",
        "mw-panel-toc",
        "vector-toc",
        "vector-toc-landmark",
        "mw-table-of-contents-container",
        "sitesub",
        "mw-footer",
        "navbox",
        "vertical-navbox",
        "mw-editsection",
        "ambox",
        "sistersitebox",
    ];
    CHROME.iter().any(|item| token.eq_ignore_ascii_case(item))
}

fn is_formula_atom(text: &str) -> bool {
    let mut count = 0usize;
    for ch in text.chars() {
        if !ch.is_ascii_alphabetic() {
            return false;
        }
        count += 1;
        if count > 2 {
            return false;
        }
    }
    count > 0
}

fn next_element_is_script(toks: &[Tok<'_>], index: usize) -> bool {
    let mut cursor = index + 1;
    while cursor < toks.len() {
        match &toks[cursor] {
            Tok::Text(text) if text.trim().is_empty() => cursor += 1,
            Tok::Start { name, .. } => {
                return name.eq_ignore_ascii_case("sub") || name.eq_ignore_ascii_case("sup");
            }
            _ => return false,
        }
    }
    false
}

fn ends_with_script(text: &str) -> bool {
    text.chars()
        .rev()
        .find(|ch| !ch.is_whitespace())
        .is_some_and(is_script_char)
}

fn is_script_char(ch: char) -> bool {
    matches!(
        ch,
        '\u{00B2}' | '\u{00B3}' | '\u{00B9}' | '\u{2070}'..='\u{209C}'
    )
}

fn map_script(ch: char, sup: bool) -> char {
    if sup {
        match ch {
            '0' => '\u{2070}',
            '1' => '\u{00B9}',
            '2' => '\u{00B2}',
            '3' => '\u{00B3}',
            '4'..='9' => char::from_u32(0x2070 + (ch as u32 - '0' as u32)).unwrap_or(ch),
            '+' => '\u{207A}',
            '-' | '\u{2212}' => '\u{207B}',
            '=' => '\u{207C}',
            '(' => '\u{207D}',
            ')' => '\u{207E}',
            'n' => '\u{207F}',
            'i' => '\u{2071}',
            other => other,
        }
    } else {
        match ch {
            '0'..='9' => char::from_u32(0x2080 + (ch as u32 - '0' as u32)).unwrap_or(ch),
            '+' => '\u{208A}',
            '-' | '\u{2212}' => '\u{208B}',
            '=' => '\u{208C}',
            '(' => '\u{208D}',
            ')' => '\u{208E}',
            other => other,
        }
    }
}

/// Wikipedia writes citation brackets as `&#91;2&#93;`. The markdown link then
/// only needs the inner label, so the line reads `[2](url)` rather than `[[2]](url)`.
fn unwrap_citation(text: &str) -> &str {
    let trimmed = text.trim();
    if trimmed.len() >= 3
        && trimmed.starts_with('[')
        && trimmed.ends_with(']')
        && !trimmed[1..trimmed.len() - 1].contains(['[', ']'])
    {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

fn decode_entities(input: &str) -> std::borrow::Cow<'_, str> {
    if !input.contains('&') {
        return std::borrow::Cow::Borrowed(input);
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find('&') {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 1..];
        if let Some((ch, len)) = entity_at(after) {
            out.push(ch);
            rest = &after[len..];
        } else {
            out.push('&');
            rest = after;
        }
    }
    out.push_str(rest);
    std::borrow::Cow::Owned(out)
}

fn entity_at(after: &str) -> Option<(char, usize)> {
    if let Some(rest) = after.strip_prefix('#') {
        let (digits, hex) = if let Some(hex) = rest.strip_prefix(['x', 'X']) {
            (hex, true)
        } else {
            (rest, false)
        };
        let end = digits.find(';')?;
        if end == 0 || end > 7 {
            return None;
        }
        let num = &digits[..end];
        let code = if hex {
            u32::from_str_radix(num, 16).ok()?
        } else if num.bytes().all(|b| b.is_ascii_digit()) {
            num.parse().ok()?
        } else {
            return None;
        };
        if code == 0 {
            return None;
        }
        let ch = char::from_u32(code)?;
        let consumed = 1 + usize::from(hex) + end + 1;
        return Some((ch, consumed));
    }
    let end = after.find(';')?;
    if end == 0 || end > 16 {
        return None;
    }
    let ch = named_entity(&after[..end])?;
    Some((ch, end + 1))
}

fn named_entity(name: &str) -> Option<char> {
    Some(match name {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        "nbsp" => '\u{00A0}',
        "mdash" => '\u{2014}',
        "ndash" => '\u{2013}',
        "hellip" => '\u{2026}',
        "laquo" => '\u{00AB}',
        "raquo" => '\u{00BB}',
        "lsquo" => '\u{2018}',
        "rsquo" => '\u{2019}',
        "ldquo" => '\u{201C}',
        "rdquo" => '\u{201D}',
        "sbquo" => '\u{201A}',
        "bdquo" => '\u{201E}',
        "bull" => '\u{2022}',
        "middot" => '\u{00B7}',
        "times" => '\u{00D7}',
        "divide" => '\u{00F7}',
        "deg" => '\u{00B0}',
        "plusmn" => '\u{00B1}',
        "para" => '\u{00B6}',
        "sect" => '\u{00A7}',
        "copy" => '\u{00A9}',
        "reg" => '\u{00AE}',
        "trade" => '\u{2122}',
        "dagger" => '\u{2020}',
        "Dagger" => '\u{2021}',
        "prime" => '\u{2032}',
        "Prime" => '\u{2033}',
        "euro" => '\u{20AC}',
        "pound" => '\u{00A3}',
        "yen" => '\u{00A5}',
        "cent" => '\u{00A2}',
        "shy" => '\u{00AD}',
        "ensp" => '\u{2002}',
        "emsp" => '\u{2003}',
        "thinsp" => '\u{2009}',
        "zwnj" => '\u{200C}',
        "zwj" => '\u{200D}',
        "lrm" => '\u{200E}',
        "rlm" => '\u{200F}',
        _ => return None,
    })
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

    fn has_empty_markdown_link(markdown: &str) -> bool {
        markdown
            .match_indices("[](")
            .any(|(idx, _)| !markdown[..idx].ends_with('!'))
    }

    #[test]
    fn markdown_links_and_title() {
        let html = b"<html><head><title>Hello</title><meta name=\"description\" content=\"Desc\"></head><body><nav class=\"mw-panel\">nope</nav><h1>Title</h1><p>Hello <a href=\"/a\">world</a> and more words here.</p><img src=\"/i.png\" alt=\"pic\"><table><tr><th>H</th></tr><tr><td>C</td></tr></table></body></html>";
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
        assert_eq!(
            processed.metadata.get("description").map(String::as_str),
            Some("Desc")
        );
        assert_eq!(
            processed.metadata.get("title").map(String::as_str),
            Some("Hello")
        );
        assert!(processed.markdown.raw.contains("# Title"));
        assert!(
            processed
                .markdown
                .raw
                .contains("[world](https://example.com/a)")
        );
        assert!(
            processed
                .markdown
                .markdown_with_citations
                .contains("world[1]")
        );
        assert!(
            processed
                .markdown
                .references_markdown
                .contains("https://example.com/a")
        );
        assert!(!processed.markdown.filtered);
        assert!(processed.markdown.raw.contains("![pic](/i.png)"));
        assert!(
            processed
                .links
                .internal
                .iter()
                .any(|l| l.href.ends_with("/a"))
        );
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
        assert!(
            processed
                .links
                .internal
                .iter()
                .any(|link| link.text == "回到顶部 (Alt + G)")
        );
        assert!(
            processed
                .links
                .internal
                .iter()
                .all(|link| !link.href.contains("cdn-cgi"))
        );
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
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 200;
        let processed = HtmlProcessor.process(&page, &cfg);
        let md = &processed.markdown.raw;
        assert!(md.contains("然后就可以直接执行`go mod tidy`"), "{md}");
        assert!(md.contains("尝试一下`go build`"), "{md}");
        assert!(md.contains("首先需要安装Go,`dnf install go -y`"), "{md}");
        assert!(
            md.contains("`linux/ppc64le linux/amd64`为`SUPPORTED_OSARCH`"),
            "{md}"
        );
        assert!(md.contains("make test"), "{md}");
        assert!(!md.contains("`make test`"), "{md}");
        assert!(!md.contains("Menu"), "{md}");
    }

    #[test]
    fn truncate_stops_on_a_char_boundary() {
        let mut text = "你".repeat(4);
        truncate_utf8(&mut text, 4);
        assert!(text.is_char_boundary(text.len()));
        assert_eq!(text, "你");
    }

    #[test]
    fn large_page_survives_the_fit_html_cap() {
        let html = format!("<p>{}</p>", "水".repeat(120_000));
        let page = FetchedPage {
            url: "https://example.com/big".into(),
            final_url: "https://example.com/big".into(),
            status: 200,
            headers: vec![],
            body: html.into_bytes(),
            ..FetchedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        let processed = HtmlProcessor.process(&page, &cfg);
        assert!(processed.fit_html.len() <= 300_000);
        assert!(
            processed
                .markdown
                .raw
                .chars()
                .filter(|ch| *ch == '水')
                .count()
                > 1_000
        );
    }

    #[test]
    fn article_markdown_drops_chrome_and_keeps_formula() {
        let html = r##"<html><head><title>水</title></head><body>
            <a class="mw-jump-link" href="#content">跳转到内容</a>
            <header class="vector-header mw-header"><nav aria-label="站点">主菜单</nav><a href="/login">创建账号</a></header>
            <main>
            <header class="mw-body-header">
            <nav>开关目录</nav>
            <h1>水</h1>
            <div id="p-lang-btn" class="vector-dropdown mw-portlet-lang">277种语言
            <ul><li><a href="https://en.wikipedia.org/wiki/Water">English</a></li></ul></div>
            </header>
            <div id="siteSub">维基百科，自由的百科全书</div>
            <div id="mw-content-text">
            <p><b>水</b>（<a href="/wiki/%E6%B0%A2" title="氢">H</a><sub>2</sub><a href="/wiki/%E6%B0%A7" title="氧">O</a><sub></sub>）是一种无机化合物，常温下为无色透明液体<sup class="reference"><a href="#cite_note-2"><span class="cite-bracket">&#91;</span>2<span class="cite-bracket">&#93;</span></a></sup>。</p>
            <p>参考 <a href="/w/index.php?title=%E6%B0%B4&amp;action=edit">编辑本页</a> 可以看到更多说明文字。</p>
            <table class="navbox"><tr><td>导航模板不应出现在正文</td></tr></table>
            <a href="/wiki/File:Icon.svg"></a>
            </div>
            <footer class="page-footer"><nav aria-label="Pagination" class="pagination"><a href="/page/2/">下一页</a></nav></footer>
            </main>
            <footer id="footer" class="mw-footer">免责声明</footer>
            </body></html>"##;
        let page = FetchedPage {
            url: "https://zh.wikipedia.org/wiki/水".into(),
            final_url: "https://zh.wikipedia.org/wiki/水".into(),
            status: 200,
            headers: vec![],
            body: html.as_bytes().to_vec(),
            ..FetchedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        let processed = HtmlProcessor.process(&page, &cfg);
        let md = &processed.markdown.raw;
        assert!(md.contains("H₂O"), "{md}");
        assert!(md.contains("无机化合物"), "{md}");
        assert!(md.contains("[2]("), "{md}");
        assert!(md.contains("action=edit"), "{md}");
        assert!(!md.contains("&amp;"), "{md}");
        assert!(!md.contains("&#91;"), "{md}");
        assert!(!has_empty_markdown_link(md), "{md}");
        assert!(!md.contains("主菜单"), "{md}");
        assert!(!md.contains("创建账号"), "{md}");
        assert!(!md.contains("277种语言"), "{md}");
        assert!(!md.contains("English"), "{md}");
        assert!(!md.contains("自由的百科全书"), "{md}");
        assert!(!md.contains("导航模板"), "{md}");
        assert!(!md.contains("免责声明"), "{md}");
        assert!(!md.contains("跳转到内容"), "{md}");
        assert!(md.contains("下一页"), "{md}");
        assert!(md.contains("# 水"), "{md}");
    }

    #[test]
    fn omitted_list_end_inside_nav_does_not_hide_the_article() {
        // Real nav bars omit `</li>`. Depth counting then never closes the
        // nav, and the article after it disappears from the markdown.
        let html = b"<html><head><title>ffgan's blog</title></head><body>\
<header class=header><nav class=nav><ul>\
<li><a href=/about>About</a>\
<li><a href=/archive>Archive</a>\
</ul></nav></header>\
<main><article><h2>Penang</h2><p>The company trip went to Penang and Langkawi and wrote down the streets and food.</p></article></main>\
</body></html>";
        let page = FetchedPage {
            url: "https://blog.ffgan.com/".into(),
            final_url: "https://blog.ffgan.com/".into(),
            status: 200,
            headers: vec![],
            body: html.to_vec(),
            ..FetchedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        let processed = HtmlProcessor.process(&page, &cfg);
        let md = &processed.markdown.raw;
        assert!(md.contains("Penang"), "{md}");
        assert!(md.contains("Langkawi"), "{md}");
    }

    #[test]
    fn unclosed_noscript_keeps_the_rest_of_the_page() {
        let html = "<html><body><noscript><p>隐藏正文</p><p>后面还有</p></body></html>";
        let page = page_of(html);
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        let processed = HtmlProcessor.process(&page, &cfg);
        assert!(
            processed.markdown.raw.contains("隐藏正文"),
            "{}",
            processed.markdown.raw
        );
        assert!(
            processed.markdown.raw.contains("后面还有"),
            "{}",
            processed.markdown.raw
        );
        let balanced = "<html><body><noscript>only this</noscript><p>keep</p></body></html>";
        let processed = HtmlProcessor.process(&page_of(balanced), &cfg);
        assert!(
            !processed.markdown.raw.contains("only this"),
            "{}",
            processed.markdown.raw
        );
        assert!(
            processed.markdown.raw.contains("keep"),
            "{}",
            processed.markdown.raw
        );
    }

    #[test]
    fn css_selector_miss_keeps_the_document() {
        let html = "<html><body><p>全文还在</p></body></html>";
        let page = page_of(html);
        let mut cfg = CrawlerRunConfig::default();
        cfg.word_count_threshold = 0;
        cfg.css_selector = Some("article".into());
        let processed = HtmlProcessor.process(&page, &cfg);
        assert!(
            processed.markdown.raw.contains("全文还在"),
            "{}",
            processed.markdown.raw
        );
        cfg.css_selector = Some("p".into());
        let processed = HtmlProcessor.process(&page, &cfg);
        assert!(
            processed.markdown.raw.contains("全文还在"),
            "{}",
            processed.markdown.raw
        );
    }

    fn page_of(html: &str) -> FetchedPage {
        FetchedPage {
            url: "https://example.com/post".into(),
            final_url: "https://example.com/post".into(),
            status: 200,
            body: html.as_bytes().to_vec(),
            ..FetchedPage::default()
        }
    }
}
