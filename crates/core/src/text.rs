//! Shared Unicode text boundaries and Markdown semantics.
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

/// GFM and established extensions; no typography rewriting or metadata stripping.
pub fn markdown_options() -> Options {
    Options::ENABLE_TABLES
        | Options::ENABLE_FOOTNOTES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_MATH
        | Options::ENABLE_GFM
        | Options::ENABLE_DEFINITION_LIST
}

fn continuous(c: char) -> bool {
    matches!(c as u32, 0x2e80..=0x9fff | 0xac00..=0xd7af | 0x20000..=0x323af | 0x0e00..=0x0eff)
}

/// Byte ranges preserve original spacing and never split a grapheme cluster.
pub fn text_units(text: &str) -> Vec<std::ops::Range<usize>> {
    // ASCII word bounds in `unicode-segmentation` match UAX #29 without the category tables.
    if text.is_ascii() {
        return text
            .unicode_word_indices()
            .map(|(offset, word)| offset..offset + word.len())
            .collect();
    }
    let mut out = Vec::new();
    for (offset, word) in text.split_word_bound_indices() {
        if !word.chars().any(char::is_alphanumeric) {
            continue;
        }
        if word.chars().any(continuous) {
            out.extend(
                word.grapheme_indices(true)
                    .filter(|(_, g)| g.chars().any(char::is_alphanumeric))
                    .map(|(i, g)| offset + i..offset + i + g.len()),
            );
        } else {
            out.push(offset..offset + word.len());
        }
    }
    out
}
pub fn text_word_count(text: &str) -> usize {
    text_units(text).len()
}
pub fn search_terms(text: &str) -> Vec<String> {
    if text.is_ascii() {
        let normalized = text.to_ascii_lowercase();
        return text_units(&normalized)
            .into_iter()
            .map(|range| normalized[range].to_owned())
            .collect();
    }
    let normalized: String = text.nfkc().flat_map(char::to_lowercase).collect();
    let units = text_units(&normalized);
    let mut terms: Vec<String> = units
        .iter()
        .map(|r| normalized[r.clone()].to_owned())
        .collect();
    for pair in units.windows(2) {
        if pair[0].end == pair[1].start && normalized[pair[0].clone()].chars().any(continuous) {
            terms.push(normalized[pair[0].start..pair[1].end].to_owned());
        }
    }
    terms
}
pub fn unicode_chunks(text: &str, size: usize, overlap: usize) -> Vec<String> {
    let units = text_units(text);
    if units.is_empty() {
        return vec![text.to_owned()];
    }
    let size = size.max(1);
    let step = size - overlap.min(size - 1);
    let mut out = Vec::new();
    let mut start = 0;
    loop {
        let end = (start + size).min(units.len());
        let from = if start == 0 { 0 } else { units[start].start };
        let to = if end == units.len() {
            text.len()
        } else {
            units[end].start
        };
        out.push(text[from..to].to_owned());
        if end == units.len() {
            break;
        }
        start += step;
    }
    out
}
pub fn markdown_text(markdown: &str) -> String {
    let mut out = String::new();
    for event in Parser::new_ext(markdown, markdown_options()) {
        match event {
            Event::Text(t) | Event::Code(t) | Event::InlineMath(t) | Event::DisplayMath(t) => {
                out.push_str(&t)
            }
            Event::Html(html) => {
                let safe = ammonia::clean(&html);
                let doc = scraper::Html::parse_fragment(&safe);
                out.extend(doc.root_element().text());
                out.push('\n');
            }
            Event::End(TagEnd::TableCell) => out.push('\t'),
            Event::TaskListMarker(checked) => out.push_str(if checked { "[x] " } else { "[ ] " }),
            Event::FootnoteReference(label) => {
                out.push('[');
                out.push_str(&label);
                out.push(']');
            }
            Event::SoftBreak | Event::HardBreak | Event::Rule => out.push('\n'),
            Event::End(
                TagEnd::Paragraph
                | TagEnd::Heading(_)
                | TagEnd::Item
                | TagEnd::CodeBlock
                | TagEnd::TableRow,
            ) => out.push('\n'),
            _ => {}
        }
    }
    out.trim().to_owned()
}
pub fn markdown_citations(markdown: &str) -> (String, String) {
    let mut edits = Vec::new();
    let mut stack: Vec<(usize, usize, String, Option<std::ops::Range<usize>>)> = Vec::new();
    let mut refs = String::new();
    let mut count = 0;
    let mut image_depth = 0usize;
    for (event, range) in Parser::new_ext(markdown, markdown_options()).into_offset_iter() {
        if !matches!(event, Event::End(TagEnd::Link))
            && let Some((_, _, _, label)) = stack.last_mut()
        {
            *label = Some(match label.take() {
                Some(old) => old.start.min(range.start)..old.end.max(range.end),
                None => range.clone(),
            });
        }
        match &event {
            Event::Start(Tag::Image { .. }) => {
                image_depth += 1;
                continue;
            }
            Event::End(TagEnd::Image) => {
                image_depth = image_depth.saturating_sub(1);
                continue;
            }
            _ if image_depth > 0 => continue,
            _ => {}
        }
        match event {
            Event::Start(Tag::Link { dest_url, .. }) => {
                stack.push((range.start, range.end, dest_url.to_string(), None))
            }
            Event::End(TagEnd::Link) => {
                if let Some((start, end, url, label)) = stack.pop() {
                    count += 1;
                    let label = label.map(|range| &markdown[range]).unwrap_or("");
                    edits.push((start..end, format!("{label}[{count}]")));
                    refs.push_str(&format!(
                        "[{count}]: <{}>\n",
                        url.replace('>', "%3E").replace('\n', "%0A")
                    ));
                }
            }
            _ => {}
        }
    }
    let mut out = String::with_capacity(markdown.len());
    let mut cursor = 0;
    for (range, replacement) in edits {
        out.push_str(&markdown[cursor..range.start]);
        out.push_str(&replacement);
        cursor = range.end;
    }
    out.push_str(&markdown[cursor..]);
    (out, refs)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ascii_units_match_unicode_word_bounds() {
        fn slow(text: &str) -> Vec<std::ops::Range<usize>> {
            let mut out = Vec::new();
            for (offset, word) in text.split_word_bound_indices() {
                if !word.chars().any(char::is_alphanumeric) {
                    continue;
                }
                out.push(offset..offset + word.len());
            }
            out
        }
        let samples = [
            "don't",
            "well-known",
            "a.b",
            "1.2",
            "foo_bar",
            "end.",
            "hello, world",
            "C++",
            "100%",
            "foo's",
            "a:b",
            "123abc",
            "3.14",
            "1,000",
            "http://example.com",
            "e.g.",
            "rock'n'roll",
            "a..b",
            "word-",
            "-word",
            "it's",
            "___",
            "a_b",
            "1.2.3",
            "foo  bar",
            "",
            "Sentence 12 describes the product price and the public archive.",
        ];
        for sample in samples {
            assert_eq!(text_units(sample), slow(sample), "{sample}");
            let lowered = sample.to_ascii_lowercase();
            let nfkc: String = sample.nfkc().flat_map(char::to_lowercase).collect();
            assert_eq!(lowered, nfkc, "{sample}");
            assert_eq!(
                search_terms(sample),
                slow(&nfkc)
                    .into_iter()
                    .map(|range| nfkc[range].to_owned())
                    .collect::<Vec<_>>()
            );
        }
        let mut state = 0x1234_5678_u64;
        for _ in 0..2_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let len = (state % 48) as usize;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                bytes.push((state % 128) as u8);
            }
            let sample = String::from_utf8(bytes).unwrap();
            assert_eq!(text_units(&sample), slow(&sample));
        }
    }
    #[test]
    fn multilingual() {
        assert_eq!(text_word_count("中文测试"), 4);
        assert!(search_terms("中文测试").contains(&"中文".into()));
        let s = "中文，ไทย e\u{301} 👨‍👩‍👧 مرحبا";
        assert_eq!(unicode_chunks(s, 2, 0).concat(), s);
        assert!(search_terms("ＣＡＦÉ").contains(&"café".into()));
    }
    #[test]
    fn citations_skip_code() {
        let (out, refs) = markdown_citations("`[x](bad)`\n\n[A](https://e.test/a_(b))");
        assert!(out.contains("`[x](bad)`"));
        assert!(out.contains("A[1]"));
        assert!(refs.contains("a_(b)"));
        assert!(!refs.contains("bad"));
    }
}

pub fn is_markdown_input(content_type: &str, url: &str, text: &str) -> bool {
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if matches!(mime.as_str(), "text/markdown" | "text/x-markdown") {
        return true;
    }
    let path = url::Url::parse(url)
        .ok()
        .map(|u| u.path().to_ascii_lowercase())
        .unwrap_or_default();
    let beginning = text
        .trim_start()
        .chars()
        .take(16)
        .collect::<String>()
        .to_ascii_lowercase();
    (mime.is_empty() || mime == "text/plain")
        && (path.ends_with(".md") || path.ends_with(".markdown"))
        && ![
            "<!doctype",
            "<html",
            "<head",
            "<body",
            "<article",
            "<main",
            "<div",
            "<p>",
            "<p ",
            "<table",
        ]
        .iter()
        .any(|prefix| beginning.starts_with(prefix))
}
pub fn markdown_html(markdown: &str) -> String {
    let mut html = String::new();
    pulldown_cmark::html::push_html(&mut html, Parser::new_ext(markdown, markdown_options()));
    ammonia::Builder::default()
        .add_tags(&["input"])
        .add_tag_attributes("input", &["type", "checked", "disabled"])
        .add_tag_attributes("code", &["class"])
        .add_tag_attributes("span", &["class"])
        .add_tag_attributes("div", &["class"])
        .add_generic_attributes(&["id"])
        .clean(&html)
        .to_string()
}

#[cfg(test)]
mod input_tests {
    use super::*;
    #[test]
    fn markdown_content_routing() {
        assert!(is_markdown_input(
            "text/markdown; charset=utf-8",
            "https://e.test/a",
            "# A"
        ));
        assert!(is_markdown_input(
            "text/plain",
            "https://e.test/a.MD?q=1",
            "# A"
        ));
        assert!(!is_markdown_input(
            "text/html",
            "https://e.test/a.md",
            "<p>A</p>"
        ));
        assert!(!is_markdown_input(
            "text/plain",
            "https://e.test/a.md",
            "<!DOCTYPE html><html>"
        ));
    }
    #[test]
    fn ast_citations_cover_reference_links_and_images() {
        let (out, refs) = markdown_citations(
            "![x](img) [a][ref]\n\n[ref]: https://example.com/a_(b)\n\n```\n[x](untouched)\n```\n",
        );
        assert!(out.contains("![x](img)"));
        assert!(out.contains("a[1]"));
        assert!(out.contains("[x](untouched)"));
        assert!(!refs.contains("img"));
    }
}
