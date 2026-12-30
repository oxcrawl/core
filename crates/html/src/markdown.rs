//! Markdown via `htmd` (html5ever), written so GitHub can render it.
//! Tables, lists, quotes, and fenced code come from that converter. Links,
//! images, subscripts, and `<pre>` stay local so a formula stays `H₂O`, a
//! citation stays `[2](url)`, and `Vec<String>` inside a code block is not
//! parsed as a tag. GitHub constructs (tables with alignment, task lists,
//! strikethrough, autolinks, alerts, footnotes, math, diagram fences, mentions,
//! issues, and emoji shortcodes) are emitted in GitHub's own spelling. Effects
//! GitHub only supports as HTML (`<mark>`, `<ins>`, `<kbd>`, `<details>`,
//! `<dl>`, `<ruby>`) stay as that HTML.

use htmd::element_handler::{Context, HandlerResult, Handlers};
use htmd::node::{Node, NodeChildren, NodeStr};
use htmd::options::{BulletListMarker, Options};
use htmd::{Element, HtmlToMarkdown};
use url::Url;

use crate::process::{
    absolute, escape_markdown_title, is_formula_atom, is_infrastructure_url, loading_image,
    map_script, markdown_link, unwrap_citation,
};
use crate::token::is_math_type;

pub(crate) fn convert_markdown(html: &str, base: &str) -> Result<String, String> {
    let base_link = base.to_string();
    let base_img = base.to_string();
    let base_embed = base.to_string();
    let base_table = base.to_string();
    let base_definition = base.to_string();
    let options = Options {
        bullet_list_marker: BulletListMarker::Dash,
        ul_bullet_spacing: 1,
        ol_number_spacing: 1,
        ..Default::default()
    };
    let converter = HtmlToMarkdown::builder()
        .options(options)
        .skip_tags(vec!["title", "style", "noscript", "textarea", "template"])
        .add_handler(
            vec!["a"],
            move |handlers: &dyn Handlers, element: &Element<'_>| {
                anchor(handlers, element, &base_link)
            },
        )
        .add_handler(
            vec!["img"],
            move |_handlers: &dyn Handlers, element: &Element<'_>| image(element, &base_img),
        )
        .add_handler(vec!["sub", "sup"], script_element)
        .add_handler(vec!["hr"], hr_element)
        .add_handler(
            vec!["table"],
            move |handlers: &dyn Handlers, element: &Element<'_>| {
                table_element(handlers, element, &base_table)
            },
        )
        .add_handler(vec!["pre"], pre_element)
        .add_handler(vec!["script"], tex_script)
        .add_handler(vec!["math"], math_element)
        .add_handler(vec!["span"], span_element)
        .add_handler(vec!["del", "s", "strike"], strike_element)
        .add_handler(vec!["input"], input_element)
        .add_handler(vec!["ol", "ul"], list_element)
        .add_handler(vec!["li"], list_item_element)
        .add_handler(vec!["mark"], mark_element)
        .add_handler(vec!["ins", "u"], ins_element)
        .add_handler(vec!["kbd", "samp"], kbd_element)
        .add_handler(vec!["var", "cite", "dfn"], italic_element)
        .add_handler(vec!["abbr"], abbr_element)
        .add_handler(vec!["q"], quote_element)
        .add_handler(vec!["time"], time_element)
        .add_handler(
            vec!["dl"],
            move |handlers: &dyn Handlers, element: &Element<'_>| {
                dl_element(handlers, element, &base_definition)
            },
        )
        .add_handler(vec!["dt"], dt_element)
        .add_handler(vec!["dd"], dd_element)
        .add_handler(vec!["ruby"], ruby_element)
        .add_handler(vec!["g-emoji"], emoji_element)
        .add_handler(vec!["figcaption"], figcaption_element)
        .add_handler(vec!["details"], details_element)
        .add_handler(vec!["summary"], summary_element)
        .add_handler(vec!["rt"], rt_element)
        .add_handler(vec!["rp", "track", "source"], skip_element)
        .add_handler(
            vec!["div", "aside", "section", "blockquote"],
            callout_element,
        )
        .add_handler(
            vec!["iframe", "video", "audio", "embed", "object"],
            move |handlers: &dyn Handlers, element: &Element<'_>| {
                embed_element(handlers, element, &base_embed)
            },
        )
        .build();
    // htmd writes a literal pipe as `&#124;` so the column is not split.
    // `\|` is the markdown spelling of that same character.
    converter
        .convert(html)
        .map(|md| unescape_table_pipes(&md))
        .map_err(|err| err.to_string())
}

fn unescape_table_pipes(markdown: &str) -> String {
    let mut out = String::with_capacity(markdown.len());
    for line in markdown.split_inclusive('\n') {
        if line.trim_start().starts_with('|') {
            out.push_str(&line.replace("&#124;", "\\|"));
        } else {
            out.push_str(line);
        }
    }
    out
}

fn anchor(handlers: &dyn Handlers, element: &Element<'_>, base: &str) -> Option<HandlerResult> {
    let plain = one_line(&plain_text(element.node));
    if is_footnote_backlink(element) {
        return Some(String::new().into());
    }
    if let Some(label) = footnote_ref_label(element, plain.trim()) {
        return Some(format!("[^{label}]").into());
    }
    let href = attr(element, "href");
    let title = attr(element, "title")
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_string();
    let rich = has_rich(element.node);
    let label = if rich {
        one_line(&handlers.walk_children_content(element.node, element.context))
    } else {
        plain.clone()
    };
    if is_formula_atom(plain.trim()) && touches_script(element.node) {
        return Some(plain.trim().to_string().into());
    }
    let Some(href) = href else {
        return Some(label.into());
    };
    let Some(href) = absolute(base, &href) else {
        return Some(label.into());
    };
    if is_infrastructure_url(&href) {
        return Some(String::new().into());
    }
    let text = if label.is_empty() {
        title.clone()
    } else if rich {
        label
    } else {
        unwrap_citation(label.trim()).to_string()
    };
    if text.is_empty() {
        return Some(String::new().into());
    }
    let titled = !title.is_empty() && title != text && title != plain.trim();
    if !rich
        && !titled
        && let Some(shortcut) = github_shortcut(&href, text.trim())
    {
        return Some(shortcut.into());
    }
    let quoted = if titled { title.as_str() } else { "" };
    let text = if rich {
        text
    } else {
        escape_plain_label(&text)
    };
    Some(markdown_link(&text, &href, quoted).into())
}

fn image(element: &Element<'_>, base: &str) -> Option<HandlerResult> {
    if hidden_tracking_pixel(element) {
        return Some(String::new().into());
    }
    if attr(element, "class").is_some_and(|class| {
        class
            .split_whitespace()
            .any(|token| token.to_ascii_lowercase().starts_with("mwe-math-fallback"))
    }) {
        return Some(String::new().into());
    }
    let alt_attr = attr(element, "alt");
    let alt = alt_attr.as_deref().unwrap_or("");
    if is_emoji(element) && !alt.is_empty() && alt.chars().count() <= 8 {
        if let Some(shortcode) = emoji_shortcode(alt) {
            return Some(shortcode.to_string().into());
        }
        return Some(alt.to_string().into());
    }
    let candidate = attr(element, "src")
        .filter(|v| !v.is_empty() && !loading_image(v, alt))
        .or_else(|| attr(element, "data-src"))
        .or_else(|| attr(element, "data-original"))
        .or_else(|| attr(element, "data-lazy-src"));
    let srcset = attr(element, "srcset").or_else(|| attr(element, "data-srcset"));
    let responsive = srcset.as_deref().and_then(|v| v.split_whitespace().next());
    let picture = element
        .node
        .parent()
        .filter(|parent| parent.tag_name() == Some("picture"))
        .and_then(|parent| {
            element_children(&parent.children()).find_map(|node| {
                node_attr(&node, "srcset")
                    .and_then(|set| set.split_whitespace().next().map(str::to_owned))
            })
        });
    let src = candidate
        .as_deref()
        .or(responsive)
        .or(picture.as_deref())
        .unwrap_or("")
        .trim_end_matches(',');
    if src.is_empty() {
        return Some(String::new().into());
    }
    let Some(src) = absolute(base, src)
        .filter(|s| Url::parse(s).is_ok_and(|u| matches!(u.scheme(), "http" | "https")))
    else {
        return Some(String::new().into());
    };
    let src = src.replace('(', "%28").replace(')', "%29");
    let title_attr = attr(element, "title");
    let title = title_attr.as_deref().unwrap_or("").trim();
    let alt = escape_brackets(alt);
    if title.is_empty() {
        Some(format!("![{alt}]({src})").into())
    } else {
        Some(format!("![{alt}]({src} \"{}\")", escape_markdown_title(title)).into())
    }
}

fn hidden_tracking_pixel(element: &Element<'_>) -> bool {
    let one = |key| attr(element, key).is_some_and(|v| v.trim().parse::<u32>() == Ok(1));
    if !one("width") || !one("height") || attr(element, "alt").is_some_and(|v| !v.trim().is_empty())
    {
        return false;
    }
    // Tiny placeholders can stand in for useful lazy/responsive images.
    if [
        "srcset",
        "data-srcset",
        "data-src",
        "data-original",
        "data-lazy-src",
    ]
    .iter()
    .any(|key| attr(element, key).is_some_and(|v| !v.trim().is_empty()))
        || element
            .node
            .parent()
            .is_some_and(|p| p.tag_name() == Some("picture"))
    {
        return false;
    }
    has_flag(element, "hidden")
        || attr(element, "style").is_some_and(|style| {
            style.split(';').any(|declaration| {
                let Some((property, value)) = declaration.split_once(':') else {
                    return false;
                };
                let value = value.trim();
                (property.trim().eq_ignore_ascii_case("display")
                    && value.eq_ignore_ascii_case("none"))
                    || (property.trim().eq_ignore_ascii_case("visibility")
                        && value.eq_ignore_ascii_case("hidden"))
            })
        })
}

fn script_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if has_element_child(element.node) {
        return Some(handlers.walk_children(element.node, element.context));
    }
    let sup = element.tag.eq_ignore_ascii_case("sup");
    let raw = plain_text(element.node);
    let raw = raw.trim();
    if raw.is_empty() {
        return Some(String::new().into());
    }
    let mut mapped = String::new();
    let mut complete = true;
    for ch in raw.chars() {
        let next = map_script(ch, sup);
        if next == ch && !ch.is_whitespace() {
            complete = false;
        }
        mapped.push(next);
    }
    if complete {
        return Some(mapped.into());
    }
    // GitHub has no unicode for the rest of the alphabet. `<sub>` / `<sup>` is
    // the spelling its markdown renderer actually styles.
    let tag = if sup { "sup" } else { "sub" };
    Some(format!("<{tag}>{}</{tag}>", escape_html(raw)).into())
}

fn hr_element(_handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if class_has(element, "footnotes-sep") {
        return Some(String::new().into());
    }
    Some("\n\n---\n\n".to_string().into())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Align {
    Default,
    Left,
    Center,
    Right,
}

struct Cell {
    text: String,
    align: Option<Align>,
}

fn table_element(
    handlers: &dyn Handlers,
    element: &Element<'_>,
    base: &str,
) -> Option<HandlerResult> {
    let mut table = element.node.clone();
    while let Some(nested) = nested_table_in_layout_cell(&table) {
        table = nested;
    }
    let nested_in_cell = inside_cell(element.node);
    if element.context.is_block()
        && let Some(cells) = legacy_layout_cells(&table).or_else(|| {
            nested_in_cell
                .then(|| legacy_text_row_cells(&table))
                .flatten()
        })
    {
        let mut output = String::new();
        for cell in cells {
            let content = handlers.walk_children_content(&cell, Context::BLOCK);
            if !content.trim().is_empty() {
                output.push_str("\n\n");
                output.push_str(content.trim_matches('\n'));
            }
        }
        output.push_str("\n\n");
        return Some(output.into());
    }
    if complex_table(&table) {
        return Some(format!("\n\n{}\n\n", safe_table_html(&table, base)).into());
    }

    if table == *element.node && element.context.is_inline() && nested_in_cell {
        let text = one_line(&handlers.walk_children_content(element.node, element.context));
        return Some(text.into());
    }
    let col_align = column_aligns(&table);
    let mut caption = String::new();
    let mut header: Vec<Cell> = Vec::new();
    let mut rows: Vec<Vec<Cell>> = Vec::new();
    let mut header_done = false;

    for child in element_children(&table.children()) {
        match child.tag_name() {
            Some("caption") => {
                if let Some(result) = handlers.handle(&child, Context::INLINE) {
                    caption = one_line(&result.content);
                }
            }
            Some("colgroup") | Some("col") => {}
            Some("thead") => {
                let children = child.children();
                let row = element_children(&children).find(|row| row.tag_name() == Some("tr"));
                let cells = row_cells(handlers, row.as_ref().unwrap_or(&child));
                if !cells.is_empty() {
                    header = cells;
                    header_done = true;
                }
            }
            Some("tbody") | Some("tfoot") => {
                for row in element_children(&child.children()) {
                    if row.tag_name() != Some("tr") {
                        continue;
                    }
                    push_row(handlers, &row, &mut header, &mut rows, &mut header_done);
                }
            }
            Some("tr") => push_row(handlers, &child, &mut header, &mut rows, &mut header_done),
            _ => {}
        }
    }

    if header.is_empty() && rows.is_empty() {
        return handlers.fallback(element);
    }
    Some(render_table(&caption, &header, &rows, &col_align).into())
}

fn push_row(
    handlers: &dyn Handlers,
    row: &Node<'_>,
    header: &mut Vec<Cell>,
    rows: &mut Vec<Vec<Cell>>,
    header_done: &mut bool,
) {
    let cells = row_cells(handlers, row);
    if cells.is_empty() {
        return;
    }
    if !*header_done {
        *header = cells;
        *header_done = true;
    } else {
        rows.push(cells);
    }
}

fn row_cells(handlers: &dyn Handlers, row: &Node<'_>) -> Vec<Cell> {
    let mut cells = Vec::new();
    for cell in element_children(&row.children()) {
        let tag = cell.tag_name().unwrap_or_default();
        if tag != "td" && tag != "th" {
            continue;
        }
        let Some(result) = handlers.handle(&cell, Context::INLINE) else {
            continue;
        };
        let text = one_line(&result.content);
        let align = align_of(&cell);
        let span = colspan(&cell);
        cells.push(Cell { text, align });
        for _ in 1..span {
            cells.push(Cell {
                text: String::new(),
                align,
            });
        }
    }
    cells
}

fn render_table(
    caption: &str,
    header: &[Cell],
    rows: &[Vec<Cell>],
    col_align: &[Option<Align>],
) -> String {
    let cols = header
        .len()
        .max(rows.iter().map(Vec::len).max().unwrap_or(0));
    if cols == 0 {
        return String::new();
    }
    let mut out = String::from("\n\n");
    if !caption.is_empty() {
        out.push('*');
        out.push_str(caption);
        out.push_str("*\n\n");
    }
    out.push_str(&format_cells(header, cols));
    out.push('|');
    for index in 0..cols {
        let spec = match column_align(index, header, rows, col_align) {
            Align::Left => ":---",
            Align::Center => ":---:",
            Align::Right => "---:",
            Align::Default => "---",
        };
        out.push(' ');
        out.push_str(spec);
        out.push_str(" |");
    }
    out.push('\n');
    for row in rows {
        out.push_str(&format_cells(row, cols));
    }
    out.push('\n');
    out
}

fn format_cells(row: &[Cell], cols: usize) -> String {
    let mut line = String::from("|");
    for index in 0..cols {
        let text = row
            .get(index)
            .map(|cell| escape_cell(&cell.text))
            .unwrap_or_default();
        line.push(' ');
        line.push_str(&text);
        line.push_str(" |");
    }
    line.push('\n');
    line
}

fn column_align(
    index: usize,
    header: &[Cell],
    rows: &[Vec<Cell>],
    col_align: &[Option<Align>],
) -> Align {
    if let Some(align) = header.get(index).and_then(|cell| cell.align) {
        return align;
    }
    for row in rows {
        if let Some(align) = row.get(index).and_then(|cell| cell.align) {
            return align;
        }
    }
    col_align
        .get(index)
        .copied()
        .flatten()
        .unwrap_or(Align::Default)
}

fn column_aligns(table: &Node<'_>) -> Vec<Option<Align>> {
    let mut aligns = Vec::new();
    for child in element_children(&table.children()) {
        match child.tag_name() {
            Some("col") => aligns.push(align_of(&child)),
            Some("colgroup") => {
                let children = child.children();
                let mut cols = element_children(&children)
                    .filter(|col| col.tag_name() == Some("col"))
                    .peekable();
                if cols.peek().is_none() {
                    aligns.push(align_of(&child));
                } else {
                    for col in cols {
                        aligns.push(align_of(&col));
                    }
                }
            }
            _ => {}
        }
    }
    aligns
}

fn align_of(node: &Node<'_>) -> Option<Align> {
    if let Some(value) = node_attr(node, "align")
        && let Some(align) = parse_align(&value)
    {
        return Some(align);
    }
    let style = node_attr(node, "style")?;
    let lower = style.to_ascii_lowercase();
    let rest = lower.split("text-align").nth(1)?;
    let word: String = rest
        .trim_start_matches(|ch: char| ch == ':' || ch.is_whitespace())
        .chars()
        .take_while(|ch| ch.is_ascii_alphabetic())
        .collect();
    parse_align(&word)
}

fn parse_align(value: &str) -> Option<Align> {
    match value.trim().to_ascii_lowercase().as_str() {
        "left" => Some(Align::Left),
        "center" | "middle" => Some(Align::Center),
        "right" => Some(Align::Right),
        _ => None,
    }
}

fn colspan(node: &Node<'_>) -> usize {
    node_attr(node, "colspan")
        .and_then(|value| value.parse().ok())
        .unwrap_or(1)
        .clamp(1, 20)
}

fn escape_cell(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\' && chars.peek() == Some(&'|') {
            out.push('\\');
            out.push(chars.next().unwrap_or('|'));
            continue;
        }
        if ch == '|' {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn tex_script(_handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let type_attr = attr(element, "type");
    let ty = type_attr.as_deref().unwrap_or("");
    if !is_math_type(ty) {
        return Some(String::new().into());
    }
    let display = ty.to_ascii_lowercase().contains("mode=display");
    Some(wrap_math(&plain_text(element.node), display).into())
}

fn math_element(_handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let tex = find_tex_annotation(element.node)
        .or_else(|| attr(element, "alttext").map(|value| value.to_string()))
        .unwrap_or_else(|| plain_text(element.node));
    Some(wrap_math(&tex, math_is_display(element)).into())
}

fn span_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if class_has(element, "katex-html") {
        return Some(String::new().into());
    }
    let display = class_has(element, "math-display");
    let inline = class_has(element, "math-inline");
    if (display || inline) && !has_element_child(element.node) {
        return Some(wrap_math(&plain_text(element.node), display).into());
    }
    if is_spoiler(element) {
        return Some(
            spoiler(&handlers.walk_children_content(element.node, element.context)).into(),
        );
    }
    handlers.fallback(element)
}

fn strike_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let content = one_line(&handlers.walk_children_content(element.node, element.context));
    if content.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("~~{content}~~").into())
}

fn input_element(_handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if !attr(element, "type").is_some_and(|kind| kind.eq_ignore_ascii_case("checkbox")) {
        return Some(String::new().into());
    }
    let checked = element.node.attr("checked").is_some();
    let mark = if checked { "[x] " } else { "[ ] " };
    Some(mark.to_string().into())
}

fn list_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if children_are_footnotes(element.node) {
        return Some(
            handlers
                .walk_children_content(element.node, element.context)
                .into(),
        );
    }
    handlers.fallback(element)
}

fn list_item_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if let Some(label) = footnote_def_label(element) {
        let body = handlers.walk_children_content(element.node, element.context);
        return Some(format_footnote(&label, &body).into());
    }
    handlers.fallback(element)
}

fn mark_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    html_inline(handlers, element, "mark")
}

fn ins_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    html_inline(handlers, element, "ins")
}

fn kbd_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let tag = if element.tag.eq_ignore_ascii_case("samp") {
        "samp"
    } else {
        "kbd"
    };
    html_inline(handlers, element, tag)
}

fn italic_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    wrapped(handlers, element, "*", "*")
}

fn abbr_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let text = one_line(&handlers.walk_children_content(element.node, element.context));
    let title_attr = attr(element, "title");
    let title = title_attr.as_deref().unwrap_or("").trim();
    if text.is_empty() {
        return Some(title.to_string().into());
    }
    if title.is_empty() || title == text {
        return Some(text.into());
    }
    Some(format!("{text} ({title})").into())
}

fn quote_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    wrapped(handlers, element, "\"", "\"")
}

fn time_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let text = one_line(&handlers.walk_children_content(element.node, element.context));
    let stamp = attr(element, "datetime")
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_string();
    if text.is_empty() {
        return Some(stamp.into());
    }
    if stamp.is_empty() || stamp == text || text.contains(&stamp) {
        return Some(text.into());
    }
    Some(format!("{text} ({stamp})").into())
}

fn dl_element(
    _handlers: &dyn Handlers,
    element: &Element<'_>,
    base: &str,
) -> Option<HandlerResult> {
    if plain_text(element.node).trim().is_empty() {
        return Some(String::new().into());
    }
    // GFM does not parse Markdown inside a definition-list HTML block.
    // Serialize its structure as safe HTML, just as for complex tables, so
    // nested lists, emphasis, code and resolved links remain renderable.
    Some(format!("\n\n{}\n\n", safe_table_html(element.node, base)).into())
}

fn dt_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let term = one_line(&handlers.walk_children_content(element.node, element.context));
    if term.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("<dt>{}</dt>\n", escape_html(&term)).into())
}

fn dd_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let body = one_line(&handlers.walk_children_content(element.node, element.context));
    if body.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("<dd>{}</dd>\n", escape_html(&body)).into())
}

fn figcaption_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let caption = one_line(&handlers.walk_children_content(element.node, element.context));
    if caption.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("\n\n*{caption}*\n\n").into())
}

fn details_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let summary = summary_text(element.node);
    let body = handlers.walk_children_content(element.node, element.context);
    let body = body.trim();
    let open = if has_flag(element, "open") {
        " open"
    } else {
        ""
    };
    if summary.is_empty() {
        return Some(format!("\n\n<details{open}>\n\n{body}\n\n</details>\n\n").into());
    }
    // A blank line after `</summary>` is what lets GitHub render the body as markdown.
    Some(
        format!(
            "\n\n<details{open}>\n<summary>{}</summary>\n\n{body}\n\n</details>\n\n",
            escape_html(&summary)
        )
        .into(),
    )
}

fn summary_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if parent_tag_is(element.node, "details") {
        return Some(String::new().into());
    }
    let text = one_line(&handlers.walk_children_content(element.node, element.context));
    if text.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("**{text}**").into())
}

fn ruby_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let inner = one_line(&handlers.walk_children_content(element.node, element.context));
    if inner.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("<ruby>{inner}</ruby>").into())
}

fn rt_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let reading = one_line(&handlers.walk_children_content(element.node, element.context));
    if reading.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("<rt>{}</rt>", escape_html(&reading)).into())
}

fn emoji_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if let Some(alias) = attr(element, "alias")
        && let Some(shortcode) = emoji_shortcode(&format!(":{alias}:"))
    {
        return Some(shortcode.to_string().into());
    }
    let text = one_line(&handlers.walk_children_content(element.node, element.context));
    if let Some(shortcode) = emoji_shortcode(&text) {
        return Some(shortcode.to_string().into());
    }
    Some(text.into())
}

fn skip_element(_handlers: &dyn Handlers, _element: &Element<'_>) -> Option<HandlerResult> {
    Some(String::new().into())
}

fn callout_element(handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    if let Some(lang) = diagram_language(element)
        && !contains_tag(element.node, "svg")
    {
        let body = plain_text(element.node);
        let body = body.trim();
        if !body.is_empty() {
            return Some(fenced(lang, body).into());
        }
    }
    if let Some(kind) = admonition_kind(element) {
        let body = handlers.walk_children_content(element.node, element.context);
        return Some(render_alert(kind, &body).into());
    }
    if is_spoiler(element) {
        return Some(
            spoiler(&handlers.walk_children_content(element.node, element.context)).into(),
        );
    }
    handlers.fallback(element)
}

fn embed_element(
    handlers: &dyn Handlers,
    element: &Element<'_>,
    base: &str,
) -> Option<HandlerResult> {
    let src = attr(element, "src")
        .or_else(|| attr(element, "data"))
        .or_else(|| attr(element, "data-src"))
        .map(|value| value.to_string())
        .or_else(|| child_source_src(element.node));
    let Some(src) = src.filter(|value| !value.is_empty()) else {
        return handlers.fallback(element);
    };
    let Some(src) = absolute(base, &src) else {
        return Some(String::new().into());
    };
    let label = attr(element, "title")
        .or_else(|| attr(element, "aria-label"))
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| media_label(element.tag, &src));
    Some(format!("[{label}]({src})").into())
}

fn wrapped(
    handlers: &dyn Handlers,
    element: &Element<'_>,
    open: &str,
    close: &str,
) -> Option<HandlerResult> {
    let content = one_line(&handlers.walk_children_content(element.node, element.context));
    if content.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("{open}{content}{close}").into())
}

fn html_inline(handlers: &dyn Handlers, element: &Element<'_>, tag: &str) -> Option<HandlerResult> {
    let content = one_line(&handlers.walk_children_content(element.node, element.context));
    if content.is_empty() {
        return Some(String::new().into());
    }
    Some(format!("<{tag}>{}</{tag}>", escape_html(&content)).into())
}

fn format_footnote(label: &str, body: &str) -> String {
    let mut lines = body.trim().lines();
    let Some(first) = lines.next() else {
        return format!("\n\n[^{label}]:\n");
    };
    let mut out = format!("\n\n[^{label}]: {}\n", first.trim());
    for line in lines {
        let line = line.trim();
        if line.is_empty() {
            out.push('\n');
        } else {
            out.push_str("    ");
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

fn github_shortcut(href: &str, text: &str) -> Option<String> {
    let text = text.trim();
    let bare = text
        .strip_prefix('<')
        .and_then(|value| value.strip_suffix('>'))
        .unwrap_or(text)
        .trim();
    if let Some(mail) = href.strip_prefix("mailto:") {
        let mail = mail.split(['?', '#']).next().unwrap_or(mail);
        if bare.eq_ignore_ascii_case(mail) {
            return Some(mail.to_string());
        }
        return None;
    }
    if eq_url(bare, href) {
        return Some(bare.to_string());
    }
    if let Some(www) = www_autolink(href, bare) {
        return Some(www);
    }
    let url = Url::parse(href).ok()?;
    let host = url.host_str()?.trim_start_matches("www.");
    if !host.eq_ignore_ascii_case("github.com") {
        return None;
    }
    let segs: Vec<&str> = url
        .path()
        .split('/')
        .filter(|seg| !seg.is_empty())
        .collect();
    if segs.len() == 1 && is_login(segs[0]) && is_mention_label(bare, segs[0]) {
        return Some(format!("@{}", segs[0]));
    }
    if segs.len() >= 4 && segs[0] == "orgs" && segs[2] == "teams" && is_login(segs[1]) {
        let org = segs[1];
        let team = segs[3];
        if is_team_label(bare, org, team) {
            return Some(format!("@{org}/{team}"));
        }
    }
    if segs.len() >= 4
        && matches!(segs[2], "issues" | "pull" | "pulls")
        && segs[3].chars().all(|ch| ch.is_ascii_digit())
        && is_issue_label(bare, segs[0], segs[1], segs[3])
    {
        return Some(format!("{}/{}#{}", segs[0], segs[1], segs[3]));
    }
    if segs.len() >= 4 && segs[2] == "commit" && is_sha(segs[3]) && is_commit_label(bare, segs[3]) {
        return Some(format!("{}/{}@{}", segs[0], segs[1], segs[3]));
    }
    None
}

fn eq_url(text: &str, href: &str) -> bool {
    text.trim_end_matches('/') == href.trim_end_matches('/')
}

fn www_autolink(href: &str, text: &str) -> Option<String> {
    let url = Url::parse(href).ok()?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return None;
    }
    let host = url.host_str()?;
    if !host.to_ascii_lowercase().starts_with("www.") {
        return None;
    }
    let mut shown = host.to_string();
    if url.path() != "/" {
        shown.push_str(url.path());
    }
    if let Some(query) = url.query() {
        shown.push('?');
        shown.push_str(query);
    }
    if text.eq_ignore_ascii_case(&shown) {
        Some(text.to_string())
    } else {
        None
    }
}

fn is_login(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=39).contains(&bytes.len())
        && !name.starts_with('-')
        && !name.ends_with('-')
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "settings"
                | "orgs"
                | "explore"
                | "topics"
                | "marketplace"
                | "features"
                | "pricing"
                | "about"
                | "security"
                | "login"
                | "join"
                | "sponsors"
                | "notifications"
                | "issues"
                | "pulls"
                | "codespaces"
                | "discussions"
                | "new"
                | "account"
                | "organizations"
                | "readme"
                | "enterprise"
                | "team"
                | "collections"
                | "events"
                | "trending"
                | "apps"
        )
}

fn is_sha(value: &str) -> bool {
    (7..=40).contains(&value.len()) && value.chars().all(|ch| ch.is_ascii_hexdigit())
}

fn is_mention_label(text: &str, login: &str) -> bool {
    text.trim()
        .trim_start_matches('@')
        .eq_ignore_ascii_case(login)
}

fn is_team_label(text: &str, org: &str, team: &str) -> bool {
    let text = text.trim().trim_start_matches('@');
    text.eq_ignore_ascii_case(team) || text.eq_ignore_ascii_case(&format!("{org}/{team}"))
}

fn is_issue_label(text: &str, owner: &str, repo: &str, num: &str) -> bool {
    let text = text.trim();
    text.eq_ignore_ascii_case(&format!("#{num}"))
        || text == num
        || text.eq_ignore_ascii_case(&format!("{owner}/{repo}#{num}"))
        || text.eq_ignore_ascii_case(&format!("GH-{num}"))
}

fn is_commit_label(text: &str, sha: &str) -> bool {
    let text = text.trim();
    text.len() >= 7
        && sha
            .to_ascii_lowercase()
            .starts_with(&text.to_ascii_lowercase())
        && text.chars().all(|ch| ch.is_ascii_hexdigit())
}

fn emoji_shortcode(text: &str) -> Option<&str> {
    let text = text.trim();
    let inner = text.strip_prefix(':')?.strip_suffix(':')?;
    if inner.is_empty() || inner.contains(':') {
        return None;
    }
    if inner
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '+' | '-'))
    {
        Some(text)
    } else {
        None
    }
}

fn diagram_language(element: &Element<'_>) -> Option<String> {
    attr(element, "class")
        .as_deref()
        .and_then(language_of_class)
        .filter(|lang| {
            matches!(
                lang.as_str(),
                "mermaid" | "geojson" | "topojson" | "stl" | "math"
            )
        })
}

fn fenced(lang: impl AsRef<str>, body: &str) -> String {
    let fence = fence_for(body);
    let newline = if body.ends_with('\n') { "" } else { "\n" };
    format!("\n\n{fence}{}\n{body}{newline}{fence}\n", lang.as_ref())
}

fn spoiler(text: &str) -> String {
    let text = one_line(text);
    if text.is_empty() {
        String::new()
    } else {
        format!("<details>\n<summary>spoiler</summary>\n\n{text}\n\n</details>")
    }
}

fn is_spoiler(element: &Element<'_>) -> bool {
    let class = attr(element, "class");
    class
        .as_deref()
        .unwrap_or("")
        .split_whitespace()
        .any(|token| {
            let token = token.to_ascii_lowercase();
            token == "spoiler" || token == "md-spoiler" || token.ends_with("-spoiler")
        })
}

fn is_emoji(element: &Element<'_>) -> bool {
    let class = attr(element, "class");
    class
        .as_deref()
        .unwrap_or("")
        .split_whitespace()
        .any(|token| {
            let token = token.to_ascii_lowercase();
            token == "emoji" || token == "twemoji" || token.contains("emoji")
        })
}

fn admonition_kind(element: &Element<'_>) -> Option<&'static str> {
    attr(element, "class")?
        .split_whitespace()
        .find_map(kind_from_class)
}

fn kind_from_class(token: &str) -> Option<&'static str> {
    let token = token.to_ascii_lowercase();
    for prefix in ["markdown-alert-", "admonition-", "alert--", "alert-"] {
        if let Some(rest) = token.strip_prefix(prefix) {
            return canonical_alert(rest);
        }
    }
    canonical_alert(&token)
}

fn canonical_alert(name: &str) -> Option<&'static str> {
    match name {
        "note" | "info" | "hint" | "example" | "abstract" | "quote" => Some("NOTE"),
        "tip" | "success" => Some("TIP"),
        "important" | "attention" => Some("IMPORTANT"),
        "warning" => Some("WARNING"),
        "caution" | "danger" | "failure" | "bug" | "error" => Some("CAUTION"),
        _ => None,
    }
}

fn render_alert(kind: &str, body: &str) -> String {
    let mut lines = vec![format!("> [!{kind}]")];
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || is_alert_title(line, kind) {
            continue;
        }
        lines.push(format!("> {line}"));
    }
    format!("\n\n{}\n\n", lines.join("\n"))
}

fn is_alert_title(line: &str, kind: &str) -> bool {
    let line = line.trim_matches(|ch: char| ch == ':' || ch == '：');
    line.eq_ignore_ascii_case(kind)
        || match kind {
            "NOTE" => line.eq_ignore_ascii_case("note") || line.eq_ignore_ascii_case("info"),
            "TIP" => line.eq_ignore_ascii_case("tip"),
            "IMPORTANT" => line.eq_ignore_ascii_case("important"),
            "WARNING" => line.eq_ignore_ascii_case("warning"),
            "CAUTION" => {
                line.eq_ignore_ascii_case("caution")
                    || line.eq_ignore_ascii_case("danger")
                    || line.eq_ignore_ascii_case("error")
            }
            _ => false,
        }
}

fn summary_text(node: &Node<'_>) -> String {
    for child in node.children().iter() {
        if child.tag_name() == Some("summary") {
            return one_line(&plain_text(&child));
        }
    }
    String::new()
}

fn child_source_src(node: &Node<'_>) -> Option<String> {
    for child in node.children().iter() {
        if child.tag_name() == Some("source")
            && let Some(src) = node_attr(&child, "src")
            && !src.is_empty()
        {
            return Some(src);
        }
    }
    None
}

fn media_label(tag: &str, url: &str) -> String {
    let name = url
        .rsplit('/')
        .next()
        .unwrap_or("")
        .split(['?', '#'])
        .next()
        .unwrap_or("");
    if !name.is_empty() {
        return name.to_string();
    }
    match tag {
        "video" => "video",
        "audio" => "audio",
        _ => "embed",
    }
    .to_string()
}

fn parent_tag_is(node: &Node<'_>, tag: &str) -> bool {
    node.parent()
        .as_ref()
        .and_then(Node::tag_name)
        .is_some_and(|name| name == tag)
}

fn wrap_math(tex: &str, display: bool) -> String {
    let tex = tidy_tex(tex);
    if tex.is_empty() {
        return String::new();
    }
    if display {
        format!("\n\n$$\n{tex}\n$$\n\n")
    } else {
        format!("${tex}$")
    }
}

fn tidy_tex(tex: &str) -> String {
    let tex = tex.trim();
    for wrapper in ["{\\displaystyle", "{\\textstyle", "{\\scriptstyle"] {
        if let Some(rest) = tex.strip_prefix(wrapper)
            && let Some(inner) = rest.trim_start().strip_suffix('}')
        {
            return inner.trim().to_string();
        }
    }
    tex.to_string()
}

fn math_is_display(element: &Element<'_>) -> bool {
    if attr(element, "display").is_some_and(|value| value.eq_ignore_ascii_case("block")) {
        return true;
    }
    if node_class_marks_display(element.node) {
        return true;
    }
    let mut current = element.node.parent();
    for _ in 0..4 {
        let Some(node) = current else {
            break;
        };
        if node_class_marks_display(&node) {
            return true;
        }
        let tag = node.tag_name().unwrap_or_default();
        if matches!(
            tag,
            "p" | "li" | "td" | "th" | "article" | "body" | "main" | "section"
        ) {
            break;
        }
        current = node.parent();
    }
    false
}

fn find_tex_annotation(node: &Node<'_>) -> Option<String> {
    if node.tag_name() == Some("annotation")
        && node
            .attr("encoding")
            .is_some_and(|encoding| encoding.to_ascii_lowercase().contains("x-tex"))
    {
        let text = plain_text(node);
        if !text.trim().is_empty() {
            return Some(text);
        }
    }
    node.children()
        .iter()
        .find_map(|child| find_tex_annotation(&child))
}

fn is_footnote_backlink(element: &Element<'_>) -> bool {
    class_has(element, "footnote-backref")
        || class_has(element, "footnote-back")
        || attr(element, "role").is_some_and(|role| role == "doc-backlink")
        || attr(element, "href")
            .as_deref()
            .and_then(fragment)
            .is_some_and(|value| {
                let value = value.to_ascii_lowercase();
                value.starts_with("fnref") || value.starts_with("footnote-ref")
            })
}

fn footnote_ref_label(element: &Element<'_>, text: &str) -> Option<String> {
    let marked = class_has(element, "footnote-ref")
        || attr(element, "role").is_some_and(|role| role == "doc-noteref");
    let from_href = attr(element, "href")
        .as_deref()
        .and_then(fragment)
        .and_then(normalize_fn_id);
    if marked {
        return from_href.or_else(|| marker_digits(text));
    }
    let label = from_href?;
    if is_footnote_marker(text, &label) {
        Some(label)
    } else {
        None
    }
}

fn footnote_def_label(element: &Element<'_>) -> Option<String> {
    let id = attr(element, "id")?;
    let label = normalize_fn_id(&id)?;
    let marked = class_has(element, "footnote-item")
        || class_has(element, "footnote")
        || attr(element, "role").is_some_and(|role| role == "doc-endnote")
        || id.to_ascii_lowercase().starts_with("fn");
    if marked { Some(label) } else { None }
}

fn children_are_footnotes(node: &Node<'_>) -> bool {
    let children = node.children();
    let mut items = element_children(&children)
        .filter(|child| child.tag_name() == Some("li"))
        .peekable();
    items.peek().is_some()
        && items.all(|item| {
            item.attr("id")
                .and_then(|id| normalize_fn_id(&id))
                .is_some()
        })
}

fn fragment(href: &str) -> Option<&str> {
    let (_, fragment) = href.split_once('#')?;
    (!fragment.is_empty()).then_some(fragment)
}

fn normalize_fn_id(value: &str) -> Option<String> {
    let value = value.trim().trim_start_matches('#').to_ascii_lowercase();
    if value.starts_with("fnref") || value.starts_with("footnote-ref") {
        return None;
    }
    let rest = value
        .strip_prefix("footnote")
        .or_else(|| value.strip_prefix("fn"))?;
    let rest = rest.trim_start_matches(['-', ':', '_']);
    if rest.is_empty() {
        return None;
    }
    if rest
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
    {
        Some(rest.to_string())
    } else {
        None
    }
}

fn is_footnote_marker(text: &str, label: &str) -> bool {
    let bare = text
        .trim()
        .trim_matches(|ch: char| matches!(ch, '[' | ']' | '(' | ')' | '^' | '↩' | '↑' | '*'));
    bare.is_empty() || bare == label || marker_digits(bare).is_some()
}

fn marker_digits(text: &str) -> Option<String> {
    let bare = text
        .trim()
        .trim_matches(|ch: char| matches!(ch, '[' | ']' | '(' | ')' | '^' | '↩' | '↑' | '*'));
    if bare.is_empty() || !bare.chars().all(|ch| ch.is_ascii_digit()) {
        None
    } else {
        Some(bare.to_string())
    }
}

fn class_has(element: &Element<'_>, needle: &str) -> bool {
    attr(element, "class").is_some_and(|class| {
        class
            .split_whitespace()
            .any(|token| token.eq_ignore_ascii_case(needle))
    })
}

fn node_class_marks_display(node: &Node<'_>) -> bool {
    node_attr(node, "class").is_some_and(|class| {
        class.split_whitespace().any(|token| {
            let token = token.to_ascii_lowercase();
            token.contains("display")
        })
    })
}

fn node_attr(node: &Node<'_>, name: &str) -> Option<String> {
    node.attrs()
        .iter()
        .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then(|| value.to_owned()))
}

fn pre_element(_handlers: &dyn Handlers, element: &Element<'_>) -> Option<HandlerResult> {
    let lang = attr(element, "class")
        .as_deref()
        .and_then(language_of_class)
        .or_else(|| {
            element_children(&element.node.children())
                .into_iter()
                .find_map(|node| node_attr(&node, "class").and_then(|v| language_of_class(&v)))
        });
    let body = plain_text(element.node);
    if body.is_empty() {
        return Some(String::new().into());
    }
    Some(fenced(lang.unwrap_or_default(), &body).into())
}

fn language_of_class(class: &str) -> Option<String> {
    class.split_whitespace().find_map(|token| {
        let lower = token.to_ascii_lowercase();
        if let Some(lang) = lower
            .strip_prefix("language-")
            .or_else(|| lower.strip_prefix("lang-"))
            .or_else(|| lower.strip_prefix("highlight-source-"))
            && !lang.is_empty()
        {
            return Some(lang.to_string());
        }
        if is_bare_language(&lower) {
            Some(lower)
        } else {
            None
        }
    })
}

fn is_bare_language(token: &str) -> bool {
    matches!(token, "mermaid" | "geojson" | "topojson" | "stl" | "math")
}

fn fence_for(body: &str) -> String {
    let mut longest = 0usize;
    let mut run = 0usize;
    for ch in body.chars() {
        if ch == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    "`".repeat(3.max(longest + 1))
}

fn attr<'a>(element: &'a Element<'_>, name: &str) -> Option<NodeStr<'a>> {
    element.node.attr(name)
}

fn one_line(text: &str) -> String {
    text.trim().replace(['\n', '\r'], " ")
}

fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn escape_brackets(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if ch == '[' || ch == ']' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn has_flag(element: &Element<'_>, name: &str) -> bool {
    element
        .node
        .attrs()
        .iter()
        .any(|(key, _)| key.eq_ignore_ascii_case(name))
}

fn element_children<'a>(children: &'a NodeChildren<'_>) -> impl Iterator<Item = Node<'a>> {
    children.iter().filter(|child| child.tag_name().is_some())
}

fn only_element<'a>(node: &Node<'a>) -> Option<Node<'a>> {
    let mut found = None;
    let mut child = node.first_child();
    while let Some(current) = child {
        child = current.next_sibling();
        if current.tag_name().is_some() {
            if found.is_some() {
                return None;
            }
            found = Some(current);
        } else if current.text().is_some_and(|text| !text.trim().is_empty()) {
            return None;
        }
    }
    found
}

fn has_table_semantics(table: &Node<'_>) -> bool {
    table.attrs().iter().any(|(name, value)| {
        matches!(
            name,
            "summary" | "title" | "aria-label" | "aria-labelledby" | "aria-describedby"
        ) || (name == "role" && !matches!(value, "none" | "presentation"))
    })
}

fn has_cell_semantics(cell: &Node<'_>) -> bool {
    cell.attrs().iter().any(|(name, _)| {
        matches!(
            name,
            "headers" | "scope" | "aria-label" | "aria-labelledby" | "aria-describedby" | "abbr"
        )
    })
}

fn plain_layout_cell(cell: &Node<'_>) -> bool {
    cell.tag_name() == Some("td")
        && !has_cell_semantics(cell)
        && !cell
            .attrs()
            .iter()
            .any(|(name, value)| matches!(name, "rowspan" | "colspan") && value != "1")
}

/// A legacy layout table can wrap an entire listing in one otherwise empty cell.
fn nested_table_in_layout_cell<'a>(table: &Node<'a>) -> Option<Node<'a>> {
    if has_table_semantics(table) {
        return None;
    }
    let mut row = only_element(table)?;
    if row.tag_name() == Some("tbody") {
        row = only_element(&row)?;
    }
    if row.tag_name() != Some("tr") {
        return None;
    }
    let cell = only_element(&row)?;
    if !plain_layout_cell(&cell) {
        return None;
    }
    let nested = only_element(&cell)?;
    (nested.tag_name() == Some("table")).then_some(nested)
}

fn legacy_layout_cells<'a>(table: &Node<'a>) -> Option<Vec<Node<'a>>> {
    if has_table_semantics(table) || node_attr(table, "border").as_deref() != Some("0") {
        return None;
    }
    let explicit_spacing = ["cellpadding", "cellspacing"]
        .into_iter()
        .all(|name| node_attr(table, name).as_deref() == Some("0"));
    let section = only_element(table)?;
    if section.tag_name() != Some("tbody") {
        return None;
    }
    let mut cells = Vec::new();
    let mut nested = false;
    let mut only_nested = true;
    let mut next = section.first_child();
    while let Some(row) = next {
        next = row.next_sibling();
        if row.tag_name().is_none() {
            continue;
        }
        if row.tag_name() != Some("tr") {
            return None;
        }
        if let Some(cell) = only_element(&row) {
            if !plain_layout_cell(&cell) {
                return None;
            }
            nested |=
                element_children(&cell.children()).any(|child| child.tag_name() == Some("table"));
            only_nested &=
                only_element(&cell).is_some_and(|child| child.tag_name() == Some("table"));
            cells.push(cell);
        } else if !row.children().iter().all(|node| {
            node.tag_name().is_none() && node.text().is_none_or(|text| text.trim().is_empty())
        }) {
            return None;
        }
    }
    (nested && (explicit_spacing || (only_nested && cells.len() >= 2))).then_some(cells)
}

fn legacy_text_row_cells<'a>(table: &Node<'a>) -> Option<Vec<Node<'a>>> {
    if has_table_semantics(table) || node_attr(table, "border").as_deref() != Some("0") {
        return None;
    }
    let section = only_element(table)?;
    if section.tag_name() != Some("tbody") {
        return None;
    }
    let row = only_element(&section)?;
    if row.tag_name() != Some("tr") {
        return None;
    }
    let mut cells = Vec::new();
    let mut next = row.first_child();
    while let Some(cell) = next {
        next = cell.next_sibling();
        if cell.tag_name().is_some() {
            cells.push(cell);
        }
    }
    let (content, decorations) = cells.split_last()?;
    // Borderless nested rows often use empty/icon cells for layout and place
    // the only prose in the last cell. Leave actual data columns as tables.
    if decorations.is_empty()
        || !cells.iter().all(plain_layout_cell)
        || !decorations
            .iter()
            .all(|cell| plain_text(cell).trim().is_empty())
        || !complex_table(content)
    {
        return None;
    }
    Some(cells)
}

fn inside_cell(node: &Node<'_>) -> bool {
    let mut current = node.parent();
    while let Some(parent) = current {
        if parent
            .tag_name()
            .is_some_and(|tag| tag == "td" || tag == "th")
        {
            return true;
        }
        current = parent.parent();
    }
    false
}

fn contains_tag(node: &Node<'_>, name: &str) -> bool {
    if node.tag_name() == Some(name) {
        return true;
    }
    node.children()
        .iter()
        .any(|child| contains_tag(&child, name))
}

fn touches_script(node: &Node<'_>) -> bool {
    neighbor_is_script(node, true) || neighbor_is_script(node, false)
}

fn neighbor_is_script(node: &Node<'_>, forward: bool) -> bool {
    let advance = if forward {
        Node::next_sibling
    } else {
        Node::prev_sibling
    };
    let mut sibling = advance(node);
    while let Some(other) = sibling {
        if !other.text().is_some_and(|text| text.trim().is_empty()) {
            return matches!(other.tag_name(), Some("sub" | "sup"));
        }
        sibling = advance(&other);
    }
    false
}

fn has_element_child(node: &Node<'_>) -> bool {
    node.children()
        .iter()
        .any(|child| child.tag_name().is_some())
}

fn has_rich(node: &Node<'_>) -> bool {
    for child in node.children().iter() {
        if child.tag_name().is_some_and(|tag| {
            matches!(
                tag,
                "strong" | "b" | "em" | "i" | "code" | "img" | "sub" | "sup"
            )
        }) {
            return true;
        }
        if has_rich(&child) {
            return true;
        }
    }
    false
}

fn plain_text(node: &Node<'_>) -> String {
    let mut out = String::new();
    append_text(node, &mut out);
    out
}

fn append_text(node: &Node<'_>, out: &mut String) {
    if let Some(text) = node.text() {
        out.push_str(&text);
        return;
    }
    for child in node.children().iter() {
        append_text(&child, out);
    }
}

fn complex_table(node: &Node<'_>) -> bool {
    if node_attr(node, "rowspan").is_some_and(|v| v != "1")
        || node_attr(node, "colspan").is_some_and(|v| v != "1" && !empty_spanning_cell(node, &v))
    {
        return true;
    }
    for child in node.children().iter() {
        let block = match child.tag_name() {
            Some("table" | "pre" | "ul" | "ol" | "blockquote") => true,
            // Empty layout decorations do not require HTML table cells.
            Some("div") => {
                child
                    .attrs()
                    .iter()
                    .any(|(name, _)| matches!(name, "aria-label" | "aria-labelledby"))
                    || child.children().iter().any(|node| {
                        node.tag_name().is_some()
                            || node.text().is_some_and(|text| !text.trim().is_empty())
                    })
            }
            _ => false,
        };
        if block || complex_table(&child) {
            return true;
        }
    }
    false
}

fn empty_spanning_cell(node: &Node<'_>, span: &str) -> bool {
    node.tag_name() == Some("td")
        && span
            .parse::<usize>()
            .is_ok_and(|span| (2..=20).contains(&span))
        && !has_cell_semantics(node)
        && node.children().iter().all(|child| {
            child.tag_name().is_none() && child.text().is_none_or(|text| text.trim().is_empty())
        })
}
fn safe_table_html(node: &Node<'_>, base: &str) -> String {
    if let Some(text) = node.text() {
        return escape_html(&text);
    }
    let Some(tag) = node.tag_name() else {
        return String::new();
    };
    if matches!(tag, "script" | "style" | "iframe" | "object") {
        return String::new();
    }
    let mut out = format!("<{tag}");
    for (key, value) in node.attrs().iter() {
        if matches!(
            key,
            "rowspan" | "colspan" | "scope" | "align" | "title" | "alt"
        ) {
            out.push_str(&format!(" {key}=\"{}\"", escape_html(value)));
        }
        if matches!(key, "href" | "src")
            && let Some(url) = absolute(base, value)
        {
            out.push_str(&format!(" {key}=\"{}\"", escape_html(&url)));
        }
    }
    out.push('>');
    for child in node.children().iter() {
        out.push_str(&safe_table_html(&child, base));
    }
    if !matches!(tag, "br" | "hr" | "img" | "input") {
        out.push_str(&format!("</{tag}>"));
    }
    out
}

fn escape_plain_label(text: &str) -> String {
    let mut out = String::new();
    for ch in text.chars() {
        if matches!(ch, '\\' | '[' | ']' | '*' | '_' | '`' | '<' | '>') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
