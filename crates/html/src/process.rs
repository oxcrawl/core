use crate::filter::{Block, bm25, prune, split_blocks, word_count};
use crate::token::Tok;
use ego_tree::iter::Edge;
use oxcrawl_core::{
    ContentFilterKind, CrawlerRunConfig, FetchedPage, Link, LinkSet, MarkdownBody, MarkdownSource,
    MediaItem, MediaSet, PageProcessor, ProcessedPage, TableData,
};
use std::collections::{BTreeMap, HashSet};
use url::Url;

pub struct HtmlProcessor;

impl PageProcessor for HtmlProcessor {
    fn process(&self, page: &FetchedPage, cfg: &CrawlerRunConfig) -> ProcessedPage {
        let input = String::from_utf8_lossy(&page.body);
        let native_markdown = oxcrawl_core::is_markdown_input(
            page.header("content-type").unwrap_or(""),
            &page.final_url,
            &input,
        );
        let json_input = oxcrawl_core::json_media_format(page.header("content-type").unwrap_or(""));
        let plain_input = json_input.is_some()
            || (!native_markdown
                && page
                    .header("content-type")
                    .unwrap_or("")
                    .split(';')
                    .next()
                    .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/plain")));
        let body = if native_markdown {
            oxcrawl_core::markdown_html(&input)
        } else if plain_input {
            format!("<pre>{}</pre>", escape_text(&input))
        } else {
            input.to_string()
        };
        let body = protect_pre_literals(body);
        let html = if noscript_unbalanced(&body) {
            strip_noscript_tags(&body)
        } else {
            body
        };
        let mut warnings = Vec::new();
        // Keep URL context and metadata from the original DOM. Parse a second
        // document only when a selector changes the extraction scope.
        let context_doc = scraper::Html::parse_document(&html);
        let scoped_html = scope_html(&context_doc, cfg, &mut warnings);
        let scoped_doc = scoped_html.as_deref().map(scraper::Html::parse_document);
        let doc = scoped_doc.as_ref().unwrap_or(&context_doc);
        let mut toks = dom_tokens(doc);
        let base = if scoped_doc.is_some() {
            base_from_tokens(&dom_tokens(&context_doc), &page.final_url)
        } else {
            base_from_tokens(&toks, &page.final_url)
        };
        if cfg.css_selector.is_none()
            && cfg.target_elements.is_empty()
            && !matches!(cfg.markdown_source, MarkdownSource::Raw)
        {
            let duplicates = duplicate_header_outlines(doc, &base, &page.final_url);
            if !duplicates.is_empty() {
                let mut skipped = None;
                toks = dom_tokens_where(doc, |edge| {
                    if let Some(id) = skipped {
                        if matches!(edge, Edge::Close(node) if node.id() == id) {
                            skipped = None;
                        }
                        return false;
                    }
                    if let Edge::Open(node) = edge
                        && duplicates.contains(&node.id())
                    {
                        skipped = Some(node.id());
                        return false;
                    }
                    true
                });
            }
        }
        let (filtered, mut meta, mut links, mut media, tables) =
            walk(&toks, &base, cfg, &page.final_url);
        let target_tokens = markdown_target_tokens(doc, cfg, &mut warnings);
        let target_filtered = target_tokens
            .as_ref()
            .map(|tokens| walk(tokens, &base, cfg, &page.final_url).0);
        let markdown_tokens = target_filtered.as_deref().unwrap_or(&filtered);
        capture_document_meta(&context_doc, page, &base, &mut meta);
        collect_next_links(&context_doc, &base, &page.final_url, cfg, &mut links);
        enrich_media(doc, &base, &page.final_url, cfg, &mut media);
        meta.insert(
            "content_quality.input_format".into(),
            if native_markdown {
                "markdown"
            } else if let Some(format) = json_input {
                format
            } else if plain_input {
                "text"
            } else {
                "html"
            }
            .into(),
        );
        let mut cleaned_html = serialize(&filtered, cfg.keep_data_attributes);
        let repo =
            crate::github::repo_view(scoped_html.as_deref().unwrap_or(&html), &page.final_url).map(
                |mut view| {
                    view.markdown = apply_only_text(std::mem::take(&mut view.markdown), cfg);
                    view
                },
            );
        if let Some(view) = &repo {
            for (href, text) in &view.links {
                if links.internal.iter().any(|link| link.href == *href) {
                    continue;
                }
                links.internal.push(Link {
                    href: href.clone(),
                    text: text.clone(),
                    domain: "github.com".into(),
                    ..Link::default()
                });
            }
        }
        let markdown_repo = repo.as_ref().filter(|_| target_tokens.is_none());
        let markdown_raw = if let Some(view) = markdown_repo {
            view.markdown.clone()
        } else {
            render_markdown(markdown_tokens, cfg, &base, &mut warnings)
        };
        if target_tokens.is_some() && markdown_raw.trim().is_empty() {
            warnings.push(oxcrawl_core::ContentQuality::TARGET_ELEMENTS_EMPTY.into());
        }
        let filtered_on = !matches!(cfg.content_filter, ContentFilterKind::None);
        let (fit_html, fit_md) = if !filtered_on {
            let mut fit_html = match &target_filtered {
                Some(tokens) => serialize(tokens, cfg.keep_data_attributes),
                None => cleaned_html.clone(),
            };
            if fit_html.len() > 300_000 {
                warnings.push(oxcrawl_core::ContentQuality::FIT_HTML_TRUNCATED.into());
            }
            truncate_utf8(&mut fit_html, 300_000);
            (fit_html, markdown_raw.clone())
        } else {
            let mut fit_blocks = match cfg.content_filter {
                ContentFilterKind::Bm25 => {
                    let query = cfg.bm25_query.clone().unwrap_or_default();
                    bm25(split_blocks(markdown_tokens), &query)
                }
                ContentFilterKind::Pruning => prune(
                    split_blocks(markdown_tokens),
                    cfg.word_count_threshold.max(1),
                ),
                ContentFilterKind::None => Vec::new(),
            };
            if fit_blocks.is_empty()
                && (!matches!(cfg.content_filter, ContentFilterKind::Bm25)
                    || cfg
                        .bm25_query
                        .as_deref()
                        .is_none_or(|q| oxcrawl_core::search_terms(q).is_empty()))
                && markdown_tokens
                    .iter()
                    .any(|t| matches!(t, Tok::Text(v) if !v.trim().is_empty()))
            {
                fit_blocks = split_blocks(markdown_tokens);
                warnings.push("filter_empty_fallback".into());
            }
            let fit_toks = flatten_blocks(&fit_blocks);
            let mut fit_html = serialize(&fit_toks, cfg.keep_data_attributes);
            if fit_html.len() > 300_000 {
                warnings.push(oxcrawl_core::ContentQuality::FIT_HTML_TRUNCATED.into());
            }
            truncate_utf8(&mut fit_html, 300_000);
            (
                fit_html,
                render_markdown(&fit_toks, cfg, &base, &mut warnings),
            )
        };
        let fit_md = markdown_repo
            .map(|view| view.markdown.clone())
            .unwrap_or(fit_md);
        let chosen = if let Some(view) = markdown_repo {
            view.markdown.clone()
        } else {
            match cfg.markdown_source {
                MarkdownSource::Raw => render_markdown(
                    target_tokens.as_deref().unwrap_or(&toks),
                    cfg,
                    &base,
                    &mut warnings,
                ),
                MarkdownSource::Cleaned => markdown_raw,
                MarkdownSource::Fit => fit_md.clone(),
            }
        };
        let plain_text = if let Some(view) = &repo {
            view.plain.clone()
        } else {
            plain_from_tokens(&filtered)
        };
        if cfg.prettiify {
            cleaned_html = prettify(&cleaned_html);
        }
        // A successful HTTP response can still be an unrendered application
        // shell. Keep acquisition success compatible, but expose the absence
        // of extracted content instead of silently presenting it as usable.
        if !native_markdown
            && !plain_input
            && plain_text.trim().is_empty()
            && chosen.trim().is_empty()
        {
            warnings.push("empty_extracted_content".into());
        }
        if !warnings.is_empty() {
            let joined = warnings.join(",");
            meta.entry("content_quality.warnings".into())
                .and_modify(|v| {
                    v.push(',');
                    v.push_str(&joined);
                })
                .or_insert(joined);
        }
        let chosen = if (native_markdown || plain_input)
            && !matches!(cfg.markdown_source, MarkdownSource::Fit)
        {
            if cfg.only_text && native_markdown {
                oxcrawl_core::markdown_text(&input)
            } else {
                input.to_string()
            }
        } else {
            chosen
        };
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

fn render_markdown(
    toks: &[Tok<'_>],
    cfg: &CrawlerRunConfig,
    base: &str,
    warnings: &mut Vec<String>,
) -> String {
    let html = serialize(without_svg_definitions(toks), true);
    let md = match crate::markdown::convert_markdown(&html, base) {
        Ok(md) if md.trim().is_empty() && !plain_from_tokens(toks).is_empty() => {
            warnings.push("markdown_empty_plain_text_fallback".into());
            plain_from_tokens(toks)
        }
        Ok(md) => md.trim_matches('\n').to_owned(),
        Err(_) => {
            warnings.push("markdown_conversion_failed_plain_text_fallback".into());
            plain_from_tokens(toks)
        }
    };
    apply_only_text(md, cfg)
}

fn apply_only_text(md: String, cfg: &CrawlerRunConfig) -> String {
    if cfg.only_text {
        oxcrawl_core::markdown_text(&md)
    } else {
        md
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
        if (is_open || is_close)
            && let Some(end) = bytes[i..].iter().position(|b| *b == b'>')
        {
            i += end + 1;
            continue;
        }
        let ch = html[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn scope_html(
    doc: &scraper::Html,
    cfg: &CrawlerRunConfig,
    warnings: &mut Vec<String>,
) -> Option<String> {
    let mut removed = Vec::new();
    if let Some(input) = cfg.css_selector.as_deref() {
        match scraper::Selector::parse(input) {
            Ok(selector) => {
                let matches: Vec<_> = doc.select(&selector).collect();
                if matches.is_empty() {
                    warnings.push(oxcrawl_core::ContentQuality::CSS_SELECTOR_NO_MATCH.into());
                } else {
                    let roots: HashSet<_> = matches.iter().map(|node| node.id()).collect();
                    let mut ancestors = HashSet::new();
                    for node in matches {
                        for parent in node.ancestors() {
                            if !ancestors.insert(parent.id()) {
                                break;
                            }
                        }
                    }
                    // Keep ancestor elements for context, including table and list
                    // structure. A selected subtree is kept intact once.
                    let mut subtree = None;
                    for edge in doc.tree.root().traverse() {
                        if let Some(root) = subtree {
                            if matches!(edge, Edge::Close(node) if node.id() == root) {
                                subtree = None;
                            }
                        } else if let Edge::Open(node) = edge {
                            let id = node.id();
                            if roots.contains(&id) {
                                subtree = Some(id);
                            } else if !ancestors.contains(&id) {
                                removed.push(id);
                                subtree = Some(id);
                            }
                        }
                    }
                }
            }
            Err(_) => warnings.push("invalid_css_selector".into()),
        }
    }
    if let Some(input) = cfg.excluded_selector.as_deref() {
        match scraper::Selector::parse(input) {
            Ok(selector) => removed.extend(doc.select(&selector).map(|node| node.id())),
            Err(_) => warnings.push("invalid_excluded_selector".into()),
        }
    }
    if removed.is_empty() {
        return None;
    }
    let mut scoped = doc.clone();
    for id in removed {
        scoped
            .tree
            .get_mut(id)
            .expect("node id from source DOM")
            .detach();
    }
    Some(scoped.html())
}

fn flatten_blocks<'a>(blocks: &[Block<'a>]) -> Vec<Tok<'a>> {
    blocks.iter().flat_map(|b| b.toks.iter().cloned()).collect()
}

fn base_from_tokens(toks: &[Tok<'_>], page_url: &str) -> String {
    for tok in toks {
        if let Tok::Start { name, attrs, .. } = tok
            && name.eq_ignore_ascii_case("base")
            && let Some((_, href)) = attrs.iter().find(|(k, _)| k.eq_ignore_ascii_case("href"))
            && let Ok(base) = Url::parse(page_url)
            && let Ok(joined) = base.join(href)
            && matches!(joined.scheme(), "http" | "https")
        {
            return joined.to_string();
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
    let mut skip: Vec<&str> = Vec::new();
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
                // html5ever already lowercases HTML tag names. Borrow the name
                // instead of allocating a lowercased copy for every tag.
                let lname = *name;
                if !skip.is_empty() {
                    if !*self_closing && !is_void(lname) {
                        skip.push(lname);
                    }
                    continue;
                }
                if drop_element(lname, attrs, cfg) {
                    if !*self_closing && !is_void(lname) {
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
                        let href = std::borrow::Cow::Borrowed(href);
                        if let Some(abs) = absolute(base, href.as_ref())
                            && !is_infrastructure_url(&abs)
                        {
                            current_link = Some(abs);
                            link_title =
                                std::borrow::Cow::Borrowed(attr(attrs, "title").unwrap_or(""))
                                    .trim()
                                    .to_string();
                        }
                    }
                }
                if matches!(lname, "img" | "video" | "audio") {
                    let alt = attr(attrs, "alt").unwrap_or("");
                    if let Some(src) = attr(attrs, "src")
                        .filter(|src| lname != "img" || !loading_image(src, alt))
                        .or_else(|| attr(attrs, "data-src"))
                        .or_else(|| attr(attrs, "data-original"))
                        .map(std::borrow::Cow::Borrowed)
                        .as_ref()
                        .and_then(|s| absolute(base, s.as_ref()))
                        .filter(|s| {
                            Url::parse(s).is_ok_and(|u| matches!(u.scheme(), "http" | "https"))
                        })
                    {
                        let alt = alt.to_owned();
                        let srcset =
                            std::borrow::Cow::Borrowed(attr(attrs, "srcset").unwrap_or(""))
                                .into_owned();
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
                        match lname {
                            "img" => media.images.push(item),
                            "video" => media.videos.push(item),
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
                let lname = *name;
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
                        if header_row {
                            table.headers = row.clone();
                        } else {
                            table.rows.push(row.clone());
                        }
                    }
                    row.clear();
                    header_row = false;
                }
                if lname == "table"
                    && let Some(built) = table.take()
                {
                    tables.push(TableData {
                        headers: built.headers,
                        rows: built.rows,
                    });
                }
                filtered.push(Tok::End { name });
            }
            Tok::Text(text) => {
                if !skip.is_empty() {
                    continue;
                }
                let decoded = std::borrow::Cow::Borrowed(*text);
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
    if host.eq_ignore_ascii_case(domain) {
        return true;
    }
    let Some(suffix) = host.get(host.len().saturating_sub(domain.len().saturating_add(1))..) else {
        return false;
    };
    suffix.as_bytes().first() == Some(&b'.') && suffix[1..].eq_ignore_ascii_case(domain)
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
    matches!(
        name,
        "script" | "style" | "noscript" | "textarea" | "template"
    )
}

fn dropped_tag(name: &str, cfg: &CrawlerRunConfig) -> bool {
    is_dropped(name)
        || cfg
            .excluded_tags
            .iter()
            .any(|tag| tag.eq_ignore_ascii_case(name))
        || (cfg.remove_forms && name == "form")
}

fn drop_element(name: &str, attrs: &[(&str, &str)], cfg: &CrawlerRunConfig) -> bool {
    (dropped_tag(name, cfg) || is_chrome(name, attrs))
        && !(name == "script" && crate::token::is_math_script(attrs))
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
        meta.insert(name.to_string(), content.to_owned());
    }
}

pub(crate) fn absolute(base: &str, href: &str) -> Option<String> {
    let joined = Url::parse(base).ok()?.join(href.trim()).ok()?;
    matches!(joined.scheme(), "http" | "https" | "mailto" | "tel").then(|| joined.to_string())
}

/// Cloudflare injects hidden `/cdn-cgi/` links. Following them fetches a decoy
/// page and spends a crawl slot that should have gone to a real document.
pub(crate) fn is_infrastructure_url(url: &str) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    let path = parsed.path();
    path.eq_ignore_ascii_case("/cdn-cgi") || has_ascii_prefix(path, "/cdn-cgi/")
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
    if contains_ascii_ci(src, "pixel")
        || contains_ascii_ci(src, "1x1")
        || contains_ascii_ci(src, "spacer")
        || contains_ascii_ci(src, "sprite")
    {
        score -= 2;
    }
    if contains_ascii_ci(src, "icon") || contains_ascii_ci(src, "logo") {
        score -= 1;
    }
    score
}

pub(crate) fn loading_image(src: &str, alt: &str) -> bool {
    let alt = alt.trim().trim_end_matches(['.', '…']).trim_end();
    if !alt.eq_ignore_ascii_case("loading") && !alt.eq_ignore_ascii_case("please wait") {
        return false;
    }
    let path = src.split(['?', '#']).next().unwrap_or("");
    path.rsplit('/').next().is_some_and(|name| {
        name.split(|ch: char| !ch.is_ascii_alphanumeric())
            .any(|part| {
                ["loading", "loader", "spinner"]
                    .iter()
                    .any(|word| part.eq_ignore_ascii_case(word))
            })
    })
}

fn serialize<'a, 'source: 'a>(
    toks: impl IntoIterator<Item = &'a Tok<'source>>,
    keep_data: bool,
) -> String {
    let mut out = String::new();
    let mut in_raw = false;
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
                    if has_ascii_prefix(k, "on") {
                        continue;
                    }
                    if matches!(*k, "href" | "src" | "action" | "formaction")
                        && Url::parse(v.trim()).is_ok_and(|u| {
                            !matches!(u.scheme(), "http" | "https" | "mailto" | "tel")
                        })
                    {
                        continue;
                    }
                    if !keep_data && has_ascii_prefix(k, "data-") {
                        continue;
                    }
                    out.push(' ');
                    out.push_str(k);
                    out.push_str("=\"");
                    out.push_str(&escape_attr(v));
                    out.push('"');
                }
                if *self_closing {
                    out.push_str(" />");
                } else {
                    out.push('>');
                    in_raw = matches!(*name, "script" | "style");
                }
            }
            Tok::End { name } => {
                if matches!(*name, "script" | "style") {
                    in_raw = false;
                }
                out.push_str("</");
                out.push_str(name);
                out.push('>');
            }
            Tok::Text(text) => {
                if in_raw {
                    out.push_str(text);
                } else {
                    out.push_str(&escape_text(text));
                }
            }
        }
    }
    out
}

fn prettify(html: &str) -> String {
    html.replace("><", ">\n<")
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

fn duplicate_header_outlines(
    doc: &scraper::Html,
    base: &str,
    page_url: &str,
) -> HashSet<ego_tree::NodeId> {
    use scraper::{ElementRef, Selector};
    use std::sync::LazyLock;

    static HEADERS: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse("header :is(ul, ol)[id]").expect("static selector"));
    static NAVIGATION: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse(r#"[role="navigation"]"#).expect("static selector"));
    static LINKS: LazyLock<Selector> =
        LazyLock::new(|| Selector::parse("a[href]").expect("static selector"));

    let headers: Vec<_> = doc.select(&HEADERS).take(16).collect();
    if headers.is_empty() {
        return HashSet::new();
    }
    let (Ok(base), Ok(mut page)) = (Url::parse(base), Url::parse(page_url)) else {
        return HashSet::new();
    };
    page.set_fragment(None);
    let outline = |region: ElementRef<'_>| {
        let mut items = Vec::new();
        for link in region.select(&LINKS).take(513) {
            let mut target = base.join(link.attr("href")?).ok()?;
            let fragment = target
                .fragment()
                .filter(|fragment| !fragment.is_empty())?
                .to_owned();
            target.set_fragment(None);
            if target != page || items.len() == 512 {
                return None;
            }
            let label = link
                .text()
                .flat_map(str::split_whitespace)
                .collect::<Vec<_>>()
                .join(" ");
            if label.is_empty() {
                return None;
            }
            items.push((fragment, label));
        }
        (items.len() >= 5).then_some(items)
    };
    let known: HashSet<_> = doc
        .select(&NAVIGATION)
        .take(16)
        .filter_map(outline)
        .collect();
    if known.is_empty() {
        return HashSet::new();
    }
    headers
        .into_iter()
        .filter_map(|list| {
            let items = outline(list)?;
            if !known.contains(&items)
                || !list.descendants().filter_map(ElementRef::wrap).all(|node| {
                    matches!(
                        node.value().name(),
                        "ul" | "ol" | "li" | "a" | "span" | "code" | "em" | "strong"
                    )
                })
                || !list
                    .text()
                    .flat_map(str::split_whitespace)
                    .eq(items.iter().flat_map(|(_, label)| label.split_whitespace()))
            {
                return None;
            }
            Some(list.id())
        })
        .collect()
}

fn is_pagination(attrs: &[(&str, &str)]) -> bool {
    fn marked(value: &str) -> bool {
        value.split_whitespace().any(|token| {
            contains_ascii_ci(token, "pagination") || contains_ascii_ci(token, "pager")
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

pub(crate) fn is_formula_atom(text: &str) -> bool {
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

pub(crate) fn map_script(ch: char, sup: bool) -> char {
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
pub(crate) fn unwrap_citation(text: &str) -> &str {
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

fn escape_text(text: &str) -> String {
    escape_html(text, false)
}

fn escape_attr(text: &str) -> String {
    escape_html(text, true)
}

fn escape_html(text: &str, quotes: bool) -> String {
    let dirty = text
        .bytes()
        .any(|byte| matches!(byte, b'&' | b'<' | b'>') || (quotes && byte == b'"'));
    if !dirty {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' if quotes => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn pre_formatting_tag(tag: &str) -> bool {
    const TAGS: &[&str] = &[
        "code", "span", "div", "br", "font", "mark", "small", "nobr", "wbr", "em", "strong", "b",
        "i", "a", "p", "tt", "kbd", "samp", "var", "sub", "sup",
    ];
    TAGS.iter().any(|name| tag.eq_ignore_ascii_case(name))
}

fn has_ascii_prefix(value: &str, prefix: &str) -> bool {
    let bytes = value.as_bytes();
    let prefix = prefix.as_bytes();
    bytes.len() >= prefix.len() && bytes[..prefix.len()].eq_ignore_ascii_case(prefix)
}

fn contains_ascii_ci(hay: &str, needle: &str) -> bool {
    let hay = hay.as_bytes();
    let needle = needle.as_bytes();
    !needle.is_empty()
        && hay.len() >= needle.len()
        && hay
            .windows(needle.len())
            .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Borrow tokens directly from the HTML5 DOM, including its repaired structure.
fn dom_tokens(doc: &scraper::Html) -> Vec<Tok<'_>> {
    dom_tokens_where(doc, |_| true)
}

fn dom_tokens_where<'a>(
    doc: &'a scraper::Html,
    mut include: impl FnMut(Edge<'a, scraper::Node>) -> bool,
) -> Vec<Tok<'a>> {
    let mut toks = Vec::new();
    for edge in doc.tree.root().traverse().filter(|edge| include(*edge)) {
        match edge {
            Edge::Open(node) => match node.value() {
                scraper::Node::Element(el) => toks.push(Tok::Start {
                    name: el.name(),
                    attrs: el.attrs().collect(),
                    self_closing: is_void(el.name()),
                }),
                scraper::Node::Text(text) => toks.push(Tok::Text(text)),
                _ => {}
            },
            Edge::Close(node) => {
                if let scraper::Node::Element(el) = node.value()
                    && !is_void(el.name())
                {
                    toks.push(Tok::End { name: el.name() });
                }
            }
        }
    }
    toks
}

fn markdown_target_tokens<'a>(
    doc: &'a scraper::Html,
    cfg: &CrawlerRunConfig,
    warnings: &mut Vec<String>,
) -> Option<Vec<Tok<'a>>> {
    if cfg.target_elements.is_empty() {
        return None;
    }
    let mut roots = HashSet::new();
    let mut invalid = false;
    for input in &cfg.target_elements {
        match scraper::Selector::parse(input) {
            Ok(selector) => roots.extend(doc.select(&selector).map(|element| element.id())),
            Err(_) => invalid = true,
        }
    }
    if invalid {
        warnings.push("invalid_target_element_selector".into());
    }
    if roots.is_empty() {
        warnings.push(oxcrawl_core::ContentQuality::TARGET_ELEMENTS_NO_MATCH.into());
        return None;
    }

    let mut region = None;
    let mut attrs = Vec::new();
    Some(dom_tokens_where(doc, |edge| {
        if let Some((root, include)) = region {
            if matches!(edge, Edge::Close(node) if node.id() == root) {
                region = None;
            }
            return include;
        }
        if let Edge::Open(node) = edge
            && let scraper::Node::Element(element) = node.value()
        {
            // A target inside a discarded ancestor must stay discarded.
            // Traverse selected subtrees once, even if nested roots also match.
            attrs.clear();
            attrs.extend(element.attrs());
            if drop_element(element.name(), &attrs, cfg) {
                region = Some((node.id(), false));
            } else if roots.contains(&node.id()) {
                region = Some((node.id(), true));
                return true;
            }
        }
        false
    }))
}

fn capture_document_meta(
    doc: &scraper::Html,
    page: &FetchedPage,
    base: &str,
    meta: &mut BTreeMap<String, String>,
) {
    use std::sync::LazyLock;
    static META: LazyLock<scraper::Selector> =
        LazyLock::new(|| scraper::Selector::parse("meta[content]").expect("static selector"));
    static TITLE: LazyLock<scraper::Selector> =
        LazyLock::new(|| scraper::Selector::parse("title").expect("static selector"));
    static LANG: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("html[lang], body[lang]").expect("static selector")
    });
    static DIR: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("html[dir], body[dir]").expect("static selector")
    });
    static CANONICAL: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("link[rel~=canonical]").expect("static selector")
    });
    static HREFLANG: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("link[hreflang][href]").expect("static selector")
    });
    static JSON_LD: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("script[type='application/ld+json']").expect("static selector")
    });
    for el in doc.select(&META) {
        capture_meta(&el.value().attrs().collect::<Vec<_>>(), meta);
    }
    if let Some(title) = doc.select(&TITLE).next() {
        meta.insert(
            "title".into(),
            collapse_ws(&title.text().collect::<String>()),
        );
    }
    for (selector, attribute, key) in [
        (&*LANG, "lang", "lang"),
        (&*DIR, "dir", "dir"),
        (&*CANONICAL, "href", "canonical"),
    ] {
        if let Some(value) = doc
            .select(selector)
            .next()
            .and_then(|el| el.value().attr(attribute))
        {
            let value = if key == "canonical" {
                absolute(base, value).unwrap_or_default()
            } else {
                value.to_owned()
            };
            meta.insert(key.into(), value);
        }
    }
    if let Some(language) = page.header("content-language") {
        meta.insert("content-language".into(), language.into());
    }
    let alternates: Vec<_> = doc.select(&HREFLANG).filter_map(|el| Some(serde_json::json!({"lang":el.value().attr("hreflang")?,"href":absolute(base,el.value().attr("href")?)?}))).collect();
    if !alternates.is_empty() {
        meta.insert(
            "hreflang".into(),
            serde_json::to_string(&alternates).unwrap(),
        );
    }
    let mut data = Vec::new();
    for el in doc.select(&JSON_LD) {
        match serde_json::from_str::<serde_json::Value>(&el.text().collect::<String>()) {
            Ok(value) => data.push(value),
            Err(_) => {
                meta.insert("content_quality.warnings".into(), "invalid_json_ld".into());
            }
        }
    }
    if !data.is_empty() {
        meta.insert("json_ld".into(), serde_json::to_string(&data).unwrap());
    }
}

fn collect_next_links(
    doc: &scraper::Html,
    base: &str,
    page_url: &str,
    cfg: &CrawlerRunConfig,
    links: &mut LinkSet,
) {
    if dropped_tag("head", cfg) || dropped_tag("link", cfg) {
        return;
    }
    let (Ok(base), Ok(mut page)) = (Url::parse(base), Url::parse(page_url)) else {
        return;
    };
    page.set_fragment(None);
    use std::sync::LazyLock;
    static SELECTED: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("head link[rel~='next' i][href]").expect("static selector")
    });
    let selected = &*SELECTED;
    let excluded = cfg
        .excluded_selector
        .as_deref()
        .and_then(|selector| scraper::Selector::parse(selector).ok());
    let (mut internal_next, mut external_next) = (0, 0);
    for el in doc.select(selected).take(16) {
        if excluded.as_ref().is_some_and(|selector| {
            selector.matches(&el)
                || el
                    .ancestors()
                    .filter_map(scraper::ElementRef::wrap)
                    .any(|ancestor| selector.matches(&ancestor))
        }) {
            continue;
        }
        let href = el.value().attr("href").unwrap_or("").trim();
        if href.is_empty() || href.starts_with('#') || href.len() > 8192 {
            continue;
        }
        let Ok(mut url) = base.join(href) else {
            continue;
        };
        url.set_fragment(None);
        if url == page
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || is_infrastructure_url(url.as_str())
            || social_or_blocked(url.host_str(), cfg)
        {
            continue;
        }
        let external = url.host_str() != page.host_str();
        if external && cfg.exclude_external_links {
            continue;
        }
        let (group, next_index) = if external {
            (&mut links.external, &mut external_next)
        } else {
            (&mut links.internal, &mut internal_next)
        };
        if let Some(index) = group
            .iter()
            .position(|link| link.href.split('#').next() == Some(url.as_str()))
        {
            if index < *next_index {
                continue;
            }
            group[*next_index..=index].rotate_right(1);
        } else {
            let title = el.value().attr("title").unwrap_or("").trim();
            group.insert(
                *next_index,
                Link {
                    href: url.to_string(),
                    domain: url.host_str().unwrap_or_default().into(),
                    text: title.into(),
                    title: title.into(),
                    ..Default::default()
                },
            );
        }
        *next_index += 1;
    }
}

pub(crate) fn markdown_link(text: &str, href: &str, title: &str) -> String {
    let href = href
        .replace('(', "%28")
        .replace(')', "%29")
        .replace(' ', "%20");
    if title.is_empty() {
        format!("[{text}]({href})")
    } else {
        format!("[{text}]({href} \"{}\")", escape_markdown_title(title))
    }
}

/// Preserve legacy literal generic tags in code while letting HTML5 parse formatting.
fn protect_pre_literals(html: String) -> String {
    if !html
        .as_bytes()
        .windows(4)
        .any(|v| v.eq_ignore_ascii_case(b"<pre"))
    {
        return html;
    }
    let toks = crate::token::tokenize(&html);
    let mut ranges = Vec::new();
    let mut in_pre = false;
    for tok in toks {
        match tok {
            Tok::Start { name, .. } if name.eq_ignore_ascii_case("pre") => in_pre = true,
            Tok::End { name } if name.eq_ignore_ascii_case("pre") => in_pre = false,
            Tok::Text(text) if in_pre => {
                let start = text.as_ptr() as usize - html.as_ptr() as usize;
                let mut body = String::new();
                let mut rest = text;
                while let Some(pos) = rest.find('<') {
                    body.push_str(&rest[..pos]);
                    rest = &rest[pos..];
                    let tag = rest[1..]
                        .trim_start_matches('/')
                        .split(|c: char| !c.is_ascii_alphanumeric())
                        .next()
                        .unwrap_or("");
                    if !tag.is_empty() && !pre_formatting_tag(tag) {
                        body.push_str("&lt;");
                    } else {
                        body.push('<');
                    }
                    rest = &rest[1..];
                }
                body.push_str(rest);
                ranges.push((start..start + text.len(), body));
            }
            _ => {}
        }
    }
    let mut out = html;
    for (range, value) in ranges.into_iter().rev() {
        out.replace_range(range, &value);
    }
    out
}

pub(crate) fn escape_markdown_title(title: &str) -> String {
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

fn without_svg_definitions<'a, 'source>(
    toks: &'a [Tok<'source>],
) -> impl Iterator<Item = &'a Tok<'source>> {
    let mut svg_depth = 0usize;
    let mut skipped_depth = 0usize;
    toks.iter().filter(move |tok| match tok {
        Tok::Start {
            name, self_closing, ..
        } if skipped_depth > 0
            || (svg_depth > 0
                && matches!(
                    *name,
                    "defs" | "symbol" | "clipPath" | "mask" | "pattern" | "marker" | "filter"
                )) =>
        {
            skipped_depth += usize::from(!self_closing);
            false
        }
        Tok::End { .. } if skipped_depth > 0 => {
            skipped_depth -= 1;
            false
        }
        Tok::Start {
            name: "svg",
            self_closing: false,
            ..
        } => {
            svg_depth += 1;
            true
        }
        Tok::End { name: "svg" } => {
            svg_depth = svg_depth.saturating_sub(1);
            true
        }
        _ => skipped_depth == 0,
    })
}

fn plain_from_tokens(toks: &[Tok<'_>]) -> String {
    let mut text = String::new();
    let mut skipped = 0usize;
    for tok in without_svg_definitions(toks) {
        match tok {
            Tok::Start {
                self_closing: false,
                ..
            } if skipped > 0 => {
                skipped += 1;
                continue;
            }
            Tok::End { .. } if skipped > 0 => {
                skipped -= 1;
                continue;
            }
            _ if skipped > 0 => continue,
            Tok::Start {
                name,
                attrs,
                self_closing: false,
            } if matches!(
                *name,
                "title" | "style" | "noscript" | "textarea" | "template"
            ) || (*name == "script" && !crate::token::is_math_script(attrs)) =>
            {
                skipped = 1;
                continue;
            }
            _ => {}
        }
        match tok {
            Tok::Text(v) => text.push_str(v),
            Tok::Start { name: "br", .. } => text.push('\n'),
            Tok::End { name }
                if matches!(
                    *name,
                    "p" | "div" | "li" | "tr" | "h1" | "h2" | "h3" | "pre" | "section"
                ) =>
            {
                text.push('\n')
            }
            Tok::End { name: "td" | "th" } => text.push('\t'),
            _ => {}
        }
    }
    text.trim().to_owned()
}

fn enrich_media(
    doc: &scraper::Html,
    base: &str,
    page_url: &str,
    cfg: &CrawlerRunConfig,
    media: &mut MediaSet,
) {
    use std::sync::LazyLock;
    static MEDIA: LazyLock<scraper::Selector> = LazyLock::new(|| {
        scraper::Selector::parse("img, picture source, video source, audio source")
            .expect("static selector")
    });
    let selector = &*MEDIA;
    // Match the first existing item, including when the initial walk kept duplicates.
    let index = |items: &[MediaItem]| {
        let mut positions = std::collections::HashMap::new();
        for (i, item) in items.iter().enumerate() {
            positions.entry(item.src.clone()).or_insert(i);
        }
        positions
    };
    let mut images = index(&media.images);
    let mut videos = index(&media.videos);
    let mut audios = index(&media.audios);
    for el in doc.select(selector) {
        if el
            .ancestors()
            .filter_map(scraper::ElementRef::wrap)
            .any(|parent| {
                let attrs: Vec<_> = parent.value().attrs().collect();
                dropped_tag(parent.value().name(), cfg) || is_chrome(parent.value().name(), &attrs)
            })
        {
            continue;
        }
        let attrs = el.value();
        let mut candidates = Vec::new();
        for key in ["src", "data-src", "data-original", "data-lazy-src"] {
            if let Some(url) = attrs.attr(key).and_then(|v| absolute(base, v)) {
                candidates.push(url);
            }
        }
        let mut sets = Vec::new();
        for key in ["srcset", "data-srcset"] {
            if let Some(set) = attrs.attr(key) {
                let mut normalized = Vec::new();
                for (candidate, descriptor) in srcset_candidates(set) {
                    if let Some(url) = absolute(base, candidate) {
                        normalized.push(format!("{url} {descriptor}").trim().to_owned());
                        candidates.push(url);
                    }
                }
                sets.extend(normalized);
            }
        }
        let parent = el
            .ancestors()
            .filter_map(scraper::ElementRef::wrap)
            .find(|n| matches!(n.value().name(), "picture" | "audio" | "video"));
        let parent_tag = parent.map(|p| p.value().name());
        let alt = attrs.attr("alt").unwrap_or("").to_owned();
        let srcset = sets.join(", ");
        for src in candidates {
            if !url::Url::parse(&src).is_ok_and(|u| matches!(u.scheme(), "http" | "https")) {
                continue;
            }
            if attrs.name() == "img" && loading_image(&src, &alt) {
                continue;
            }
            let (list, positions) = match parent_tag {
                Some("audio") => (&mut media.audios, &mut audios),
                Some("video") => (&mut media.videos, &mut videos),
                _ => (&mut media.images, &mut images),
            };
            if cfg.exclude_external_images
                && matches!(parent_tag, None | Some("picture"))
                && Url::parse(&src)
                    .ok()
                    .and_then(|u| u.host_str().map(str::to_owned))
                    != Url::parse(page_url)
                        .ok()
                        .and_then(|u| u.host_str().map(str::to_owned))
            {
                continue;
            }
            if let Some(&i) = positions.get(&src) {
                if !srcset.is_empty() {
                    list[i].srcset.clone_from(&srcset);
                }
                continue;
            }
            let desc = if word_count(&alt) >= cfg.image_description_min_word_threshold {
                alt.clone()
            } else {
                String::new()
            };
            let score = image_score(&src, &alt, &desc);
            if matches!(parent_tag, None | Some("picture")) && score < cfg.image_score_threshold {
                continue;
            }
            positions.insert(src.clone(), list.len());
            list.push(MediaItem {
                src,
                alt: alt.clone(),
                desc,
                srcset: srcset.clone(),
                score,
            });
        }
    }
}

// URLs in srcset may contain commas (including data URLs). A comma only
// separates candidates after the URL token or within the descriptor list.
fn srcset_candidates(mut input: &str) -> Vec<(&str, &str)> {
    let mut out = Vec::new();
    while !input.is_empty() {
        input = input.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == ',');
        if input.is_empty() {
            break;
        }
        let end = input
            .find(|c: char| c.is_ascii_whitespace())
            .unwrap_or(input.len());
        let url = &input[..end];
        input = &input[end..];
        if url.ends_with(',') {
            out.push((url.trim_end_matches(','), ""));
            continue;
        }
        let mut depth = 0usize;
        let end = input
            .char_indices()
            .find_map(|(i, c)| {
                match c {
                    '(' => depth += 1,
                    ')' => depth = depth.saturating_sub(1),
                    ',' if depth == 0 => return Some(i),
                    _ => {}
                }
                None
            })
            .unwrap_or(input.len());
        out.push((url, input[..end].trim()));
        input = &input[end..];
    }
    out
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
    fn extraction_omits_loading_images_and_hidden_svg_definitions() {
        let page = FetchedPage {
            final_url: "https://example.com/chart".into(),
            body: br#"<html><body><a href="/chart"><svg><defs><g id="countdown"><text>Placeholder countdown</text></g></defs><text>Visible chart label</text></svg></a>
              <img src="/loader_beige_2x.gif" alt="Loading">
              <img src="/spinner.gif" data-src="/actual-figure.jpg" alt="Loading&#x2026;">
              <img src="/loader.jpg" alt="Wheeled front loader">
              </body></html>"#.to_vec(),
            ..FetchedPage::default()
        };
        for markdown_source in [MarkdownSource::Raw, MarkdownSource::Cleaned] {
            let cfg = CrawlerRunConfig {
                markdown_source,
                ..Default::default()
            };
            let result = HtmlProcessor.process(&page, &cfg);
            assert!(!result.markdown.raw.contains("Placeholder countdown"));
            assert!(!result.plain_text.contains("Placeholder countdown"));
            assert!(result.markdown.raw.contains("Visible chart label"));
            assert!(result.cleaned_html.contains("<defs>"));
            assert!(result.markdown.raw.contains("/actual-figure.jpg"));
            assert!(result.markdown.raw.contains("/loader.jpg"));
            assert!(!result.markdown.raw.contains("/loader_beige_2x.gif"));
            assert!(!result.markdown.raw.contains("/spinner.gif"));
            assert_eq!(result.media.images.len(), 2);
        }
    }

    #[test]
    fn head_pagination_preserves_the_base_and_reuses_matching_article_links() {
        let page = page_of(
            r##"<html><head><base href="/chapters/">
            <link rel="NeXt" href="?page=2#intro" title="Second chapter">
            <link rel="next alternate" href="third.html">
            <link rel="next" href="?page=2">
            <link rel="next" class="ignore" href="/excluded">
            <link rel="next" href="/post#self">
            <link rel="next" href="https://other.example/elsewhere">
            <link rel="next" href="https://user:pass@example.com/credentials">
            <link rel="prev" href="/previous">
            </head><body><article><a href="/ordinary">Ordinary</a>
            <a href="?page=2#intro">Read chapter two</a></article></body></html>"##,
        );
        let cfg = CrawlerRunConfig {
            css_selector: Some("article".into()),
            excluded_selector: Some(".ignore".into()),
            exclude_external_links: true,
            ..Default::default()
        };
        let result = HtmlProcessor.process(&page, &cfg);
        let links = &result.links.internal;
        assert_eq!(
            links
                .iter()
                .map(|link| link.href.as_str())
                .collect::<Vec<_>>(),
            [
                "https://example.com/chapters/?page=2#intro",
                "https://example.com/chapters/third.html",
                "https://example.com/ordinary",
            ]
        );
        assert_eq!(links[0].text, "Read chapter two");
        assert!(result.links.external.is_empty());
        assert!(!result.markdown.raw.contains("third.html"));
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
        let cfg = CrawlerRunConfig {
            excluded_tags: vec!["nav".into()],
            ..Default::default()
        };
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
        assert!(
            processed
                .markdown
                .raw
                .contains("![pic](https://example.com/i.png)")
        );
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
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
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
    fn word_threshold_preserves_inline_commands_and_short_content() {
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
        let cfg = CrawlerRunConfig {
            word_count_threshold: 200,
            ..Default::default()
        };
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
        assert!(md.contains("Menu"), "{md}");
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
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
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
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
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
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let processed = HtmlProcessor.process(&page, &cfg);
        let md = &processed.markdown.raw;
        assert!(md.contains("Penang"), "{md}");
        assert!(md.contains("Langkawi"), "{md}");
    }

    #[test]
    fn uppercase_markup_still_drops_scripts_handlers_and_decoy_links() {
        let page = page_of(
            r#"<html><body><SCRIPT>secret()</SCRIPT><p>kept</p><a href="/CDN-CGI/trace" OnClick="bad()">decoy</a><a href="https://News.Facebook.com/story">social</a><img src="/Logo.PNG" alt="Logo"></body></html>"#,
        );
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            exclude_social_media_links: true,
            ..Default::default()
        };
        let processed = HtmlProcessor.process(&page, &cfg);
        assert!(!processed.cleaned_html.contains("secret"));
        assert!(
            !processed
                .cleaned_html
                .to_ascii_lowercase()
                .contains("onclick")
        );
        assert!(processed.cleaned_html.contains("kept"));
        assert!(
            processed
                .links
                .internal
                .iter()
                .all(|link| !link.href.to_ascii_lowercase().contains("cdn-cgi"))
        );
        assert!(
            processed.links.external.is_empty(),
            "{:?}",
            processed.links.external
        );
        assert_eq!(image_score("/Logo.PNG", "Logo", ""), 1);
        assert!(host_matches("News.Facebook.com", "facebook.com"));
        assert!(!host_matches("notfacebook.com", "facebook.com"));
        assert_eq!(escape_attr("a&b<c>\""), "a&amp;b&lt;c&gt;&quot;");
        assert_eq!(escape_text("plain"), "plain");
    }

    #[test]
    fn html_process_bench() {
        if std::env::var_os("OXCRAWL_HTML_BENCH").is_none() {
            return;
        }
        let mut html = String::from("<html><body>");
        for i in 0..5_000 {
            html.push_str(&format!(
                "<p class='c{i}'>word <a href='/p{i}' onclick='x'>link</a> &amp; more</p>"
            ));
        }
        html.push_str("</body></html>");
        let page = page_of(&html);
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let started = std::time::Instant::now();
        for _ in 0..8 {
            std::hint::black_box(HtmlProcessor.process(&page, &cfg));
        }
        eprintln!("html process {:?}", started.elapsed());
    }

    #[test]
    fn unclosed_noscript_keeps_the_rest_of_the_page() {
        let html = "<html><body><noscript><p>隐藏正文</p><p>后面还有</p></body></html>";
        let page = page_of(html);
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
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
        let mut cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            css_selector: Some("article".into()),
            ..Default::default()
        };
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

    #[test]
    fn css_selector_keeps_repeated_rows_and_their_table_context() {
        let page = page_of(
            r#"<html><head><title>Published listings</title><base href="https://example.com/news/"></head>
            <body><nav><a href="/unrelated">Unrelated page</a></nav><table id="listings">
              <tr class="listing"><td><a href="first">First listing</a></td></tr>
              <tr class="listing sponsor"><td>Sponsored slot</td></tr>
              <tr class="listing"><td><a href="second"><span>Second listing</span></a></td></tr>
            </table></body></html>"#,
        );
        let cfg = CrawlerRunConfig {
            css_selector: Some(".listing, .listing span".into()),
            excluded_selector: Some("#listings .sponsor".into()),
            ..Default::default()
        };
        let processed = HtmlProcessor.process(&page, &cfg);
        let markdown = &processed.markdown.raw;
        assert!(markdown.contains("First listing"), "{markdown}");
        assert_eq!(markdown.matches("Second listing").count(), 1, "{markdown}");
        assert!(!markdown.contains("Sponsored slot"), "{markdown}");
        assert!(!markdown.contains("Unrelated page"), "{markdown}");
        assert_eq!(processed.metadata["title"], "Published listings");
        assert_eq!(processed.tables.len(), 1);
        assert_eq!(processed.links.internal.len(), 2);
        assert_eq!(
            processed.links.internal[1].href,
            "https://example.com/news/second"
        );
    }

    #[test]
    fn markdown_targets_keep_all_matching_sections_once_and_preserve_page_links() {
        let page = page_of(
            r#"<html><body>
            <p><a href="/outside">Outside content</a></p>
            <article class="result"><h2>First result</h2><p class="inner">Nested result</p>
              <aside>Excluded sidebar</aside></article>
            <article class="result"><h2>Second result</h2><p>Second body</p></article>
            <aside><p class="result">Excluded ancestor</p></aside>
            </body></html>"#,
        );
        for (source, content_filter) in [
            (MarkdownSource::Cleaned, ContentFilterKind::None),
            (MarkdownSource::Fit, ContentFilterKind::None),
            (MarkdownSource::Fit, ContentFilterKind::Pruning),
        ] {
            let cfg = CrawlerRunConfig {
                markdown_source: source,
                content_filter,
                target_elements: vec![
                    ".inner".into(),
                    ".absent".into(),
                    ":".into(),
                    ".result".into(),
                ],
                excluded_tags: vec!["aside".into()],
                word_count_threshold: 0,
                ..Default::default()
            };
            let processed = HtmlProcessor.process(&page, &cfg);
            let markdown = &processed.markdown.raw;
            assert!(markdown.contains("## First result"), "{markdown}");
            assert!(markdown.contains("## Second result"), "{markdown}");
            assert_eq!(markdown.matches("Nested result").count(), 1, "{markdown}");
            assert!(!markdown.contains("Outside content"), "{markdown}");
            assert!(!markdown.contains("Excluded"), "{markdown}");
            assert!(markdown.find("First result") < markdown.find("Second result"));
            assert!(processed.cleaned_html.contains("Outside content"));
            assert!(!processed.fit_html.contains("Outside content"));
            assert_eq!(
                processed.metadata["content_quality.warnings"],
                "invalid_target_element_selector"
            );
            assert!(
                processed
                    .links
                    .internal
                    .iter()
                    .any(|link| link.href.ends_with("/outside"))
            );
        }
    }

    #[test]
    fn markdown_target_misses_fall_back_to_cleaned_content_once() {
        let page = page_of("<p>Keep this text</p><aside>Exclude this text</aside>");
        let cfg = CrawlerRunConfig {
            target_elements: vec![".missing".into(), "#absent".into()],
            excluded_tags: vec!["aside".into()],
            ..Default::default()
        };
        let processed = HtmlProcessor.process(&page, &cfg);
        assert_eq!(processed.markdown.raw.trim(), "Keep this text");
        assert_eq!(
            processed.metadata["content_quality.warnings"],
            "target_elements_no_match_fallback"
        );
    }

    #[test]
    fn markdown_keeps_tables_lists_quotes_and_code() {
        let html = r#"<html><body>
            <table><tr><th>H</th><th>I</th></tr><tr><td>C</td><td>D|E</td></tr></table>
            <ol><li>One<ul><li>Nest</li></ul></li><li>Two</li></ol>
            <blockquote><p>First line</p><p>Second line</p></blockquote>
            <hr>
            <pre><code class="language-rust">fn main() { let v: Vec<String> = vec![]; }</code></pre>
            <p>之后还有正文</p>
            <p>see <a href="/a"><strong>world</strong></a> now</p>
        </body></html>"#;
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let processed = HtmlProcessor.process(&page_of(html), &cfg);
        let md = &processed.markdown.raw;
        assert!(
            md.lines()
                .any(|line| line.contains("| H |") && line.contains('I')),
            "{md}"
        );
        assert!(md.contains("| C |") && md.contains("D\\|E"), "{md}");
        assert!(md.contains("1. One"), "{md}");
        assert!(md.contains("2. Two"), "{md}");
        assert!(md.contains("Nest"), "{md}");
        assert!(md.contains("> First line"), "{md}");
        assert!(md.contains("> Second line"), "{md}");
        assert!(md.lines().any(|line| line.trim() == "---"), "{md}");
        assert!(md.contains("```rust"), "{md}");
        assert!(md.contains("Vec<String>"), "{md}");
        assert!(md.contains("之后还有正文"), "{md}");
        assert!(md.contains("[**world**](https://example.com/a)"), "{md}");
    }

    #[test]
    fn markdown_keeps_tex_strike_tasks_and_footnotes() {
        let html = r##"<html><body>
            <p>Energy <script type="math/tex">E=mc^2</script> and <script type="math/tex; mode=display">\frac{1}{2}</script> then <span id="eq" class="math math-inline">a^2+b^2</span>.</p>
            <span class="katex"><span class="katex-mathml"><math><semantics><mrow><mi>1</mi></mrow><annotation encoding="application/x-tex">\frac{1}{2}</annotation></semantics></math></span><span class="katex-html" aria-hidden="true"><span>12</span></span></span>
            <span class="mwe-math-element"><span class="mwe-math-mathml-inline"><math alttext="{\displaystyle E=mc^{2}}"><semantics><mrow><mi>E</mi></mrow><annotation encoding="application/x-tex">E=mc^{2}</annotation></semantics></math></span><img class="mwe-math-fallback-image-inline" alt="E=mc^{2}" src="/formula.svg"></span>
            <p>see <del>old</del> and <s>gone</s></p>
            <ul><li><input type="checkbox" checked> Done</li><li><input type="checkbox"> Later</li></ul>
            <p>Note<sup class="footnote-ref"><a href="#fn1" id="fnref1">[1]</a></sup> and <a href="#cite_note-2"><span>[</span>2<span>]</span></a></p>
            <section class="footnotes"><ol><li id="fn1" role="doc-endnote"><p>The note.</p><a href="#fnref1" class="footnote-backref">↩</a></li></ol></section>
            <p>之后</p>
        </body></html>"##;
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let md = HtmlProcessor.process(&page_of(html), &cfg).markdown.raw;
        assert!(md.contains("$E=mc^2$"), "{md}");
        assert!(md.contains("$$") && md.contains("\\frac{1}{2}"), "{md}");
        assert!(md.contains("$a^2+b^2$"), "{md}");
        assert_eq!(md.matches("$E=mc^{2}$").count(), 1, "{md}");
        assert!(!md.contains("!["), "{md}");
        assert!(!md.contains(">12<") && !md.contains("12"), "{md}");
        assert!(md.contains("~~old~~") && md.contains("~~gone~~"), "{md}");
        assert!(md.contains("[x]") && md.contains("Done"), "{md}");
        assert!(md.contains("[ ]") && md.contains("Later"), "{md}");
        assert!(md.contains("[^1]"), "{md}");
        assert!(md.contains("[^1]: The note."), "{md}");
        assert!(md.contains("[2]("), "{md}");
        assert!(!md.contains("fnref"), "{md}");
        assert!(md.contains("之后"), "{md}");
    }

    #[test]
    fn markdown_keeps_common_extensions() {
        let html = r##"<html><body>
            <p>Press <kbd>Ctrl</kbd>+<kbd>C</kbd>, <mark>this</mark>, and <ins>new</ins>.</p>
            <p><abbr title="Hypertext Transfer Protocol">HTTP</abbr> <q>hello</q> <cite>Book</cite> <var>x</var></p>
            <dl><dt>Term</dt><dd>Means this.</dd></dl>
            <figure><img src="/pic.png" alt="pic"><figcaption>A caption</figcaption></figure>
            <iframe src="https://example.com/embed" title="Demo"></iframe>
            <video><source src="/clip.mp4"></video>
            <div class="markdown-alert markdown-alert-warning"><p class="markdown-alert-title">Warning</p><p>Be careful.</p></div>
            <details><summary>More</summary><p>Hidden fact.</p></details>
            <p><ruby>漢<rp>(</rp><rt>かん</rt><rp>)</rp>字<rt>じ</rt></ruby></p>
            <p><span class="spoiler">secret</span> <time datetime="2024-03-01">March</time></p>
            <img class="emoji" alt="🎉" src="/e.png">
            <p>正文还在</p>
        </body></html>"##;
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let md = HtmlProcessor.process(&page_of(html), &cfg).markdown.raw;
        assert!(
            md.contains("<kbd>Ctrl</kbd>") && md.contains("<kbd>C</kbd>"),
            "{md}"
        );
        assert!(
            md.contains("<mark>this</mark>") && md.contains("<ins>new</ins>"),
            "{md}"
        );
        assert!(md.contains("HTTP (Hypertext Transfer Protocol)"), "{md}");
        assert!(
            md.contains("\"hello\"") && md.contains("*Book*") && md.contains("*x*"),
            "{md}"
        );
        assert!(
            md.contains("<dt>Term</dt>") && md.contains("<dd>Means this.</dd>"),
            "{md}"
        );
        assert!(md.contains("![pic](https://example.com/pic.png)"), "{md}");
        assert!(md.contains("*A caption*"), "{md}");
        assert!(md.contains("[Demo](https://example.com/embed)"), "{md}");
        assert!(
            md.contains("[clip.mp4](https://example.com/clip.mp4)"),
            "{md}"
        );
        assert!(md.contains("> [!WARNING]"), "{md}");
        assert!(md.contains("> Be careful."), "{md}");
        assert!(!md.contains("> Warning"), "{md}");
        assert!(
            md.contains("<summary>More</summary>") && md.contains("Hidden fact."),
            "{md}"
        );
        assert!(
            md.contains("<rt>かん</rt>") && md.contains("<rt>じ</rt>"),
            "{md}"
        );
        assert!(!md.contains("（かん）"), "{md}");
        assert!(
            md.contains("<summary>spoiler</summary>") && md.contains("secret"),
            "{md}"
        );
        assert!(md.contains("March (2024-03-01)"), "{md}");
        assert!(md.contains('🎉'), "{md}");
        assert!(!md.contains("/e.png"), "{md}");
        assert!(md.contains("正文还在"), "{md}");
    }

    #[test]
    fn markdown_uses_github_forms() {
        let html = r##"<html><body>
            <p><a href="https://example.com/docs">https://example.com/docs</a></p>
            <p><a href="mailto:dev@example.com">dev@example.com</a></p>
            <p><a href="https://www.example.com/guide">www.example.com/guide</a></p>
            <p><a href="https://github.com/octocat">@octocat</a></p>
            <p><a href="https://github.com/octocat">The Octocat</a></p>
            <p><a href="https://github.com/orgs/octo/teams/dev">@octo/dev</a></p>
            <p><a href="https://github.com/octo/hello/issues/12">#12</a></p>
            <p><a href="https://github.com/octo/hello/commit/abcdef1">abcdef1</a></p>
            <p><a href="https://en.wikipedia.org/wiki/Water#cite_note-2">[2]</a></p>
            <table>
              <tr><th align="left">L</th><th align="center">C</th><th align="right">R</th></tr>
              <tr><td>a</td><td>b</td><td>c</td></tr>
            </table>
            <div class="markdown-alert markdown-alert-note"><p>FYI.</p></div>
            <div class="markdown-alert markdown-alert-tip"><p>Try this.</p></div>
            <div class="markdown-alert markdown-alert-important"><p>Read this.</p></div>
            <div class="markdown-alert markdown-alert-caution"><p>Stop.</p></div>
            <p><g-emoji alias="tada">🎉</g-emoji> H<sup>th</sup></p>
            <pre class="mermaid"><code>graph TD
A-->B</code></pre>
            <img src="/pic.png" alt="pic" title="A picture">
            <p>正文还在</p>
        </body></html>"##;
        let cfg = CrawlerRunConfig {
            word_count_threshold: 0,
            ..Default::default()
        };
        let md = HtmlProcessor.process(&page_of(html), &cfg).markdown.raw;
        assert!(md.contains("https://example.com/docs"), "{md}");
        assert!(!md.contains("[https://example.com/docs]"), "{md}");
        assert!(md.contains("dev@example.com"), "{md}");
        assert!(!md.contains("mailto:"), "{md}");
        assert!(md.contains("www.example.com/guide"), "{md}");
        assert!(!md.contains("[www.example.com/guide]"), "{md}");
        assert!(md.contains("@octocat"), "{md}");
        assert!(!md.contains("[@octocat]"), "{md}");
        assert!(
            md.contains("[The Octocat](https://github.com/octocat)"),
            "{md}"
        );
        assert!(md.contains("@octo/dev"), "{md}");
        assert!(!md.contains("teams/dev"), "{md}");
        assert!(md.contains("octo/hello#12"), "{md}");
        assert!(!md.contains("/issues/12"), "{md}");
        assert!(md.contains("octo/hello@abcdef1"), "{md}");
        assert!(!md.contains("/commit/abcdef1"), "{md}");
        assert!(md.contains("[2]("), "{md}");
        assert!(!md.contains("[^2]"), "{md}");
        assert!(
            md.lines().any(|line| {
                let cells: Vec<&str> = line
                    .trim()
                    .trim_matches('|')
                    .split('|')
                    .map(str::trim)
                    .collect();
                cells.as_slice() == [":---", ":---:", "---:"]
            }),
            "{md}"
        );
        assert!(md.contains("> [!NOTE]") && md.contains("> FYI."), "{md}");
        assert!(
            md.contains("> [!TIP]") && md.contains("> Try this."),
            "{md}"
        );
        assert!(
            md.contains("> [!IMPORTANT]") && md.contains("> Read this."),
            "{md}"
        );
        assert!(
            md.contains("> [!CAUTION]") && md.contains("> Stop."),
            "{md}"
        );
        assert!(md.contains(":tada:"), "{md}");
        assert!(md.contains("<sup>th</sup>"), "{md}");
        assert!(md.contains("```mermaid"), "{md}");
        assert!(md.contains("A-->B"), "{md}");
        assert!(
            md.contains("![pic](https://example.com/pic.png \"A picture\")"),
            "{md}"
        );
        assert!(md.contains("正文还在"), "{md}");
    }

    #[test]
    fn github_repository_markdown_keeps_code_and_file_links() {
        let html = r#"<html><body><nav role="navigation">Sign in</nav>
            <script type="application/json">{"refInfo":{"name":"main"},"path":"src/main.rs","rawLines":["fn main() {","    let v: Vec<String> = vec![];","}"]}</script>
            <p>Star this repository</p></body></html>"#;
        let page = FetchedPage {
            url: "https://github.com/octo/hello/blob/main/src/main.rs".into(),
            final_url: "https://github.com/octo/hello/blob/main/src/main.rs".into(),
            status: 200,
            body: html.as_bytes().to_vec(),
            ..FetchedPage::default()
        };
        let processed = HtmlProcessor.process(&page, &CrawlerRunConfig::default());
        let md = &processed.markdown.raw;
        assert!(md.contains("```rust"), "{md}");
        assert!(md.contains("Vec<String>"), "{md}");
        assert!(!md.contains("Sign in"), "{md}");
        assert!(!md.contains("Star this repository"), "{md}");
        assert_eq!(processed.markdown.fit, processed.markdown.raw);
    }

    #[test]
    fn textarea_and_template_style_blobs_do_not_leak_into_markdown() {
        let html = r#"<html><body>
            <textarea id="s_is_result_css" style="display:none;"><style data-for="result" type="text/css">body{color:red}.foo{display:block}</style></textarea>
            <template><style>.hidden{opacity:0}</style><p>Template content</p></template>
            <h1>Real Heading</h1>
            <p>Actual article paragraph.</p>
        </body></html>"#;
        let processed = HtmlProcessor.process(&page_of(html), &CrawlerRunConfig::default());
        let md = &processed.markdown.raw;
        assert!(md.contains("Real Heading"), "{md}");
        assert!(md.contains("Actual article paragraph."), "{md}");
        assert!(!md.contains("data-for"), "{md}");
        assert!(!md.contains("color:red"), "{md}");
        assert!(!md.contains("Template content"), "{md}");
    }

    #[test]
    fn example_domain_keeps_heading_and_learn_more_link() {
        let html = r#"<!doctype html><html lang="en"><head><title>Example Domain</title><meta name="viewport" content="width=device-width, initial-scale=1"><style>body{background:#eee;width:60vw;margin:15vh auto;font-family:system-ui,sans-serif}h1{font-size:1.5em}div{opacity:0.8}a:link,a:visited{color:#348}</style><body><div><h1>Example Domain</h1><p>This domain is for use in documentation examples without needing permission. Avoid use in operations.<p><a href="https://iana.org/domains/example">Learn more</a></div></body></html>"#;
        let processed = HtmlProcessor.process(&page_of(html), &CrawlerRunConfig::default());
        let md = &processed.markdown.raw;
        assert!(md.contains("Example Domain"), "{md}");
        assert!(
            md.contains("This domain is for use in documentation examples"),
            "{md}"
        );
        assert!(
            md.contains("[Learn more](https://iana.org/domains/example)"),
            "{md}"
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
