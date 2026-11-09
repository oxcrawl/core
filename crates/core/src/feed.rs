use quick_xml::Reader;
use quick_xml::events::{BytesStart, Event};
use scraper::Html;

#[derive(Default)]
struct Entry {
    title: String,
    link: String,
    published: String,
    content: String,
    summary: String,
}

#[derive(Clone, Copy)]
enum Field {
    Title,
    Link,
    Published,
    Content,
    Summary,
}

struct Parser {
    root: Option<String>,
    entries: Vec<Entry>,
    current: Option<Entry>,
    entry_depth: usize,
    field: Option<Field>,
    field_depth: usize,
    field_text: String,
}

impl Parser {
    fn new() -> Self {
        Self {
            root: None,
            entries: Vec::new(),
            current: None,
            entry_depth: 0,
            field: None,
            field_depth: 0,
            field_text: String::new(),
        }
    }

    fn start(
        &mut self,
        tag: &str,
        depth: usize,
        element: &BytesStart<'_>,
        reader: &Reader<&[u8]>,
    ) -> Result<(), String> {
        if depth == 1 {
            self.root = Some(tag.to_ascii_lowercase());
        }
        if matches!(tag, "item" | "entry") && self.current.is_none() {
            self.current = Some(Entry::default());
            self.entry_depth = depth;
            return Ok(());
        }
        if self.current.is_none() || depth != self.entry_depth + 1 {
            return Ok(());
        }
        let field = match tag {
            "title" => Field::Title,
            "link" => {
                for attribute in element.attributes() {
                    let attribute = attribute.map_err(|error| error.to_string())?;
                    if local_name(attribute.key.as_ref()).eq_ignore_ascii_case(b"href") {
                        let href = attribute
                            .decode_and_unescape_value(reader.decoder())
                            .map_err(|error| error.to_string())?;
                        if let Some(entry) = &mut self.current {
                            if entry.link.is_empty() {
                                entry.link = href.into_owned();
                            }
                        }
                        return Ok(());
                    }
                }
                Field::Link
            }
            "pubdate" | "published" | "updated" => Field::Published,
            "encoded" | "content" => Field::Content,
            "description" | "summary" => Field::Summary,
            _ => return Ok(()),
        };
        self.field = Some(field);
        self.field_depth = depth;
        self.field_text.clear();
        Ok(())
    }

    fn text(&mut self, text: &str) {
        if self.current.is_some() && self.field.is_some() {
            self.field_text.push_str(text);
        }
    }

    fn end(&mut self, depth: usize) {
        if self.field.is_some() && depth == self.field_depth {
            let value = self.field_text.trim().to_string();
            if let Some(entry) = &mut self.current {
                match self.field.take() {
                    Some(Field::Title) if entry.title.is_empty() => entry.title = value,
                    Some(Field::Link) if entry.link.is_empty() => entry.link = value,
                    Some(Field::Published) if entry.published.is_empty() => entry.published = value,
                    Some(Field::Content) if entry.content.is_empty() => entry.content = value,
                    Some(Field::Summary) if entry.summary.is_empty() => entry.summary = value,
                    _ => {}
                }
            }
            self.field_text.clear();
        }
        if self.current.is_some() && depth == self.entry_depth {
            if let Some(entry) = self.current.take() {
                self.entries.push(entry);
            }
        }
    }
}

/// Converts RSS/Atom entries into safe HTML for the shared document processor.
/// `None` means the response is another document format, such as a sitemap.
pub(crate) fn render_if_feed(xml: &str, content_type: &str) -> Result<Option<String>, String> {
    let media_type = content_type.split(';').next().unwrap_or("").trim();
    let declared_feed = media_type.eq_ignore_ascii_case("application/rss+xml")
        || media_type.eq_ignore_ascii_case("application/atom+xml");

    if !declared_feed && !looks_like_feed_root(xml) {
        return Ok(None);
    }

    let mut reader = Reader::from_str(xml);
    let mut parser = Parser::new();
    let mut depth = 0usize;
    loop {
        match reader.read_event() {
            Ok(Event::Start(element)) => {
                depth += 1;
                let tag = String::from_utf8_lossy(local_name(element.name().as_ref()))
                    .to_ascii_lowercase();
                parser.start(&tag, depth, &element, &reader)?;
            }
            Ok(Event::Empty(element)) => {
                depth += 1;
                let tag = String::from_utf8_lossy(local_name(element.name().as_ref()))
                    .to_ascii_lowercase();
                parser.start(&tag, depth, &element, &reader)?;
                parser.end(depth);
                depth -= 1;
            }
            Ok(Event::Text(text)) => {
                let decoded = text.decode().map_err(|error| error.to_string())?;
                let unescaped =
                    quick_xml::escape::unescape(&decoded).map_err(|error| error.to_string())?;
                parser.text(&unescaped);
            }
            Ok(Event::CData(text)) => {
                let decoded = text.decode().map_err(|error| error.to_string())?;
                parser.text(&decoded);
            }
            Ok(Event::GeneralRef(reference)) => {
                let decoded = reference.decode().map_err(|error| error.to_string())?;
                let value = format!("&{decoded};");
                let unescaped =
                    quick_xml::escape::unescape(&value).map_err(|error| error.to_string())?;
                parser.text(&unescaped);
            }
            Ok(Event::End(_)) => {
                parser.end(depth);
                depth = depth.saturating_sub(1);
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(error) => return Err(format!("feed parsing failed: {error}")),
        }
    }

    let root = parser.root.as_deref().unwrap_or("");
    if !matches!(root, "rss" | "rdf" | "feed") {
        return if declared_feed {
            Err("feed parsing failed: expected an RSS or Atom document".into())
        } else {
            Ok(None)
        };
    }
    let entries: Vec<Entry> = parser
        .entries
        .into_iter()
        .filter(|entry| {
            !entry.title.is_empty()
                || !entry.link.is_empty()
                || !entry.content.is_empty()
                || !entry.summary.is_empty()
        })
        .collect();
    if entries.is_empty() {
        return Err("feed parsing failed: no entries found".into());
    }
    Ok(Some(render_entries(&entries)))
}

fn looks_like_feed_root(xml: &str) -> bool {
    let mut rest = xml.trim_start();
    loop {
        if rest.starts_with("<?") || rest.starts_with("<!--") {
            let end = if rest.starts_with("<!--") {
                rest.find("-->").map(|index| index + 3)
            } else {
                rest.find("?>").map(|index| index + 2)
            };
            let Some(end) = end else {
                return false;
            };
            rest = rest[end..].trim_start();
        } else if rest.starts_with("<!") {
            let Some(end) = rest.find('>') else {
                return false;
            };
            rest = rest[end + 1..].trim_start();
        } else {
            break;
        }
    }
    let Some(open) = rest.strip_prefix('<') else {
        return false;
    };
    let name = open
        .split(|ch: char| ch.is_ascii_whitespace() || ch == '/' || ch == '>')
        .next()
        .unwrap_or("");
    let local = name.rsplit(':').next().unwrap_or(name);
    matches!(local.to_ascii_lowercase().as_str(), "rss" | "rdf" | "feed")
}

fn local_name(name: &[u8]) -> &[u8] {
    name.rsplit(|byte| *byte == b':').next().unwrap_or(name)
}

fn render_entries(entries: &[Entry]) -> String {
    let mut html = String::from(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Feed</title></head><body><h1>Feed</h1>",
    );
    for entry in entries {
        html.push_str("<article><h2>");
        let link = valid_link(&entry.link);
        if let Some(link) = &link {
            html.push_str("<a href=\"");
            html.push_str(&escape_html(link));
            html.push_str("\">");
        }
        html.push_str(&escape_html(&entry.title));
        if link.is_some() {
            html.push_str("</a>");
        }
        html.push_str("</h2>");
        if !entry.published.is_empty() {
            html.push_str("<time>");
            html.push_str(&escape_html(&entry.published));
            html.push_str("</time>");
        }
        let content = if entry.content.is_empty() {
            &entry.summary
        } else {
            &entry.content
        };
        let text = Html::parse_fragment(content)
            .root_element()
            .text()
            .collect::<Vec<_>>()
            .join(" ");
        if !text.trim().is_empty() {
            html.push_str("<p>");
            html.push_str(&escape_html(text.trim()));
            html.push_str("</p>");
        }
        html.push_str("</article>");
    }
    html.push_str("</body></html>");
    html
}

fn valid_link(link: &str) -> Option<String> {
    let url = url::Url::parse(link.trim()).ok()?;
    matches!(url.scheme(), "http" | "https").then(|| url.to_string())
}

fn escape_html(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::render_if_feed;

    #[test]
    fn parses_rss_entries_and_namespaced_content() {
        let rss = r#"<?xml version="1.0"?><rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><item><title>Linux &amp; open source</title><link>https://example.com/story</link><pubDate>Mon, 02 Nov 2026 10:00:00 GMT</pubDate><content:encoded><![CDATA[<p>A useful &amp; safe article.</p>]]></content:encoded></item></channel></rss>"#;
        let html = render_if_feed(rss, "application/rss+xml; charset=utf-8")
            .unwrap()
            .unwrap();
        assert!(html.contains("Linux &amp; open source"), "{html}");
        assert!(html.contains("https://example.com/story"));
        assert!(html.contains("A useful &amp; safe article."));
        assert!(html.contains("Mon, 02 Nov 2026 10:00:00 GMT"));
    }

    #[test]
    fn parses_atom_links_and_summaries() {
        let atom = r#"<feed xmlns="http://www.w3.org/2005/Atom"><entry><title>Atom entry</title><link rel="alternate" href="https://example.com/atom"/><updated>2026-11-02T10:00:00Z</updated><summary>Short summary</summary></entry></feed>"#;
        let html = render_if_feed(atom, "application/atom+xml")
            .unwrap()
            .unwrap();
        assert!(html.contains("Atom entry"));
        assert!(html.contains("https://example.com/atom"));
        assert!(html.contains("Short summary"));
    }

    #[test]
    fn ignores_non_feed_xml_and_errors_on_malformed_declared_feed() {
        assert_eq!(
            render_if_feed("<urlset/>", "application/xml").unwrap(),
            None
        );
        assert_eq!(
            render_if_feed("<html><p>not an XML feed", "text/html").unwrap(),
            None
        );
        assert!(render_if_feed("<broken", "application/rss+xml").is_err());
    }
}
