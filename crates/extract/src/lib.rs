//! CSS, XPath, and LLM extraction. LLM calls go through [`LlmClient`] and never
//! sit on the io_uring thread.

use async_trait::async_trait;
use crawl4rs_core::{
    CrawlError, CrawlerRunConfig, CssSchema, ExtractionMode, Extractor, LlmClient, ProcessedPage,
    XPathSchema,
};
use crawl4rs_html::{tokenize, Tok};
use scraper::{Html, Selector};
use serde_json::{json, Value};
use std::sync::Arc;

pub struct StrategyExtractor {
    pub llm: Arc<dyn LlmClient>,
}

impl StrategyExtractor {
    pub fn new(llm: Arc<dyn LlmClient>) -> Self {
        Self { llm }
    }
}

#[async_trait]
impl Extractor for StrategyExtractor {
    async fn extract(
        &self,
        page: &ProcessedPage,
        html: &str,
        cfg: &CrawlerRunConfig,
    ) -> Result<Option<Value>, CrawlError> {
        match &cfg.extraction {
            ExtractionMode::None => Ok(None),
            ExtractionMode::Css(schema) => Ok(Some(extract_css(html, schema))),
            ExtractionMode::XPath(schema) => Ok(Some(extract_xpath(html, schema))),
            ExtractionMode::Llm {
                instruction,
                chunk_words,
            } => {
                let source = if page.markdown.fit.is_empty() {
                    &page.markdown.raw
                } else {
                    &page.markdown.fit
                };
                let chunks = chunk_words_str(source, *chunk_words);
                let mut rows = Vec::new();
                for chunk in chunks {
                    let prompt = format!("{instruction}\n\n{chunk}");
                    let text = self.llm.complete(&prompt).await?;
                    rows.push(parse_llm_json(&text));
                }
                Ok(Some(Value::Array(rows)))
            }
        }
    }
}

pub fn extract_css(html: &str, schema: &CssSchema) -> Value {
    let doc = Html::parse_document(html);
    let Ok(base) = Selector::parse(&schema.base_selector) else {
        return json!({"error": "bad base selector", "name": schema.name});
    };
    let mut rows = Vec::new();
    for node in doc.select(&base) {
        let mut row = serde_json::Map::new();
        for field in &schema.fields {
            let value = if field.selector.is_empty() {
                field_text(node, field.attr.as_deref())
            } else if let Ok(sel) = Selector::parse(&field.selector) {
                node.select(&sel)
                    .next()
                    .map(|el| field_text(el, field.attr.as_deref()))
                    .unwrap_or_default()
            } else {
                String::new()
            };
            row.insert(field.name.clone(), Value::String(value));
        }
        rows.push(Value::Object(row));
    }
    json!({"name": schema.name, "items": rows})
}

fn field_text(el: scraper::ElementRef<'_>, attr: Option<&str>) -> String {
    if let Some(attr) = attr {
        el.value().attr(attr).unwrap_or("").trim().to_string()
    } else {
        el.text().collect::<String>().trim().to_string()
    }
}

pub fn extract_xpath(html: &str, schema: &XPathSchema) -> Value {
    let dom = Dom::parse(html);
    let mut row = serde_json::Map::new();
    for field in &schema.fields {
        match dom.query(&field.expression) {
            Ok(values) => {
                row.insert(field.name.clone(), Value::Array(values.into_iter().map(Value::String).collect()));
            }
            Err(err) => {
                row.insert(field.name.clone(), Value::String(format!("error: {err}")));
            }
        }
    }
    json!({"name": schema.name, "items": [row]})
}

struct Node {
    tag: String,
    attrs: Vec<(String, String)>,
    children: Vec<Node>,
    text: String,
}

struct Dom {
    roots: Vec<Node>,
}

impl Dom {
    fn parse(html: &str) -> Self {
        let toks = tokenize(html);
        let mut roots = Vec::new();
        let mut stack: Vec<Node> = Vec::new();
        for tok in toks {
            match tok {
                Tok::Start { name, attrs, self_closing } => {
                    let node = Node {
                        tag: name.to_ascii_lowercase(),
                        attrs: attrs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
                        children: Vec::new(),
                        text: String::new(),
                    };
                    if self_closing || is_void(&node.tag) {
                        push_child(&mut stack, &mut roots, node);
                    } else {
                        stack.push(node);
                    }
                }
                Tok::End { .. } => {
                    if let Some(node) = stack.pop() {
                        push_child(&mut stack, &mut roots, node);
                    }
                }
                Tok::Text(text) => {
                    if let Some(parent) = stack.last_mut() {
                        parent.text.push_str(text);
                    }
                }
            }
        }
        while let Some(node) = stack.pop() {
            push_child(&mut stack, &mut roots, node);
        }
        Self { roots }
    }

    fn query(&self, expr: &str) -> Result<Vec<String>, String> {
        let expr = expr.trim();
        let (path, attr) = if let Some(rest) = expr.strip_suffix("/text()") {
            (rest, QueryAttr::Text)
        } else if let Some((path, attr)) = expr.rsplit_once("/@") {
            (path, QueryAttr::Attr(attr.to_string()))
        } else {
            (expr, QueryAttr::Text)
        };
        let (tag, pred_attr, pred_val) = parse_step(path)?;
        let mut hits = Vec::new();
        for root in &self.roots {
            walk(root, &tag, pred_attr.as_deref(), pred_val.as_deref(), &attr, &mut hits);
        }
        Ok(hits)
    }
}

enum QueryAttr {
    Text,
    Attr(String),
}

fn parse_step(path: &str) -> Result<(String, Option<String>, Option<String>), String> {
    let path = path.trim_start_matches('/').trim_start_matches('/');
    let path = path.split('/').next().unwrap_or(path);
    if let Some(start) = path.find("[@") {
        let tag = path[..start].to_string();
        let rest = &path[start + 2..];
        let rest = rest.trim_end_matches(']');
        let (k, v) = rest.split_once('=').ok_or_else(|| format!("unsupported xpath {path}"))?;
        let v = v.trim().trim_matches('\'').trim_matches('"').to_string();
        Ok((tag, Some(k.to_string()), Some(v)))
    } else if path.is_empty() {
        Err(format!("unsupported xpath {path}"))
    } else {
        Ok((path.to_string(), None, None))
    }
}

fn walk(node: &Node, tag: &str, key: Option<&str>, val: Option<&str>, attr: &QueryAttr, out: &mut Vec<String>) {
    if node.tag == tag && pred_ok(node, key, val) {
        match attr {
            QueryAttr::Text => {
                let text = node.text.trim();
                if !text.is_empty() {
                    out.push(text.to_string());
                }
                for child in &node.children {
                    let mut extra = String::new();
                    collect_text(child, &mut extra);
                    if !extra.trim().is_empty() && text.is_empty() {
                        out.push(extra.trim().to_string());
                    }
                }
                if out.is_empty() {
                    let mut extra = String::new();
                    collect_text(node, &mut extra);
                    if !extra.trim().is_empty() {
                        out.push(extra.trim().to_string());
                    }
                }
            }
            QueryAttr::Attr(name) => {
                if let Some((_, v)) = node.attrs.iter().find(|(k, _)| k == name) {
                    out.push(v.clone());
                }
            }
        }
    }
    for child in &node.children {
        walk(child, tag, key, val, attr, out);
    }
}

fn collect_text(node: &Node, out: &mut String) {
    out.push_str(&node.text);
    for child in &node.children {
        collect_text(child, out);
    }
}

fn pred_ok(node: &Node, key: Option<&str>, val: Option<&str>) -> bool {
    match (key, val) {
        (Some(k), Some(v)) => node.attrs.iter().any(|(ak, av)| ak == k && av == v),
        _ => true,
    }
}

fn push_child(stack: &mut Vec<Node>, roots: &mut Vec<Node>, node: Node) {
    if let Some(parent) = stack.last_mut() {
        parent.children.push(node);
    } else {
        roots.push(node);
    }
}

fn is_void(tag: &str) -> bool {
    matches!(tag, "br" | "img" | "meta" | "input" | "hr" | "link" | "source")
}

pub fn chunk_words_str(text: &str, size: usize) -> Vec<String> {
    let size = size.max(1);
    let words: Vec<&str> = text.split_whitespace().collect();
    if words.is_empty() {
        return vec![String::new()];
    }
    words
        .chunks(size)
        .map(|chunk| chunk.join(" "))
        .collect()
}

pub fn parse_llm_json(text: &str) -> Value {
    let trimmed = text.trim();
    let start = trimmed.find('{').or_else(|| trimmed.find('[')).unwrap_or(0);
    let mut owned = trimmed[start..].as_bytes().to_vec();
    match simd_json::serde::from_slice::<Value>(&mut owned) {
        Ok(value) => value,
        Err(_) => serde_json::from_str(trimmed).unwrap_or(Value::String(trimmed.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawl4rs_core::{CssField, XPathField};

    #[test]
    fn css_and_xpath() {
        let html = "<ul><li class=\"a\"><a href=\"/x\">One</a></li><li class=\"b\">Two</li></ul>";
        let css = extract_css(
            html,
            &CssSchema {
                name: "items".into(),
                base_selector: "li".into(),
                fields: vec![CssField {
                    name: "text".into(),
                    selector: String::new(),
                    attr: None,
                }],
            },
        );
        assert_eq!(css["items"].as_array().unwrap().len(), 2);
        let xpath = extract_xpath(
            html,
            &XPathSchema {
                name: "links".into(),
                fields: vec![XPathField {
                    name: "href".into(),
                    expression: "//a/@href".into(),
                }],
            },
        );
        let hrefs = &xpath["items"][0]["href"];
        assert_eq!(hrefs[0], "/x");
    }

    #[tokio::test]
    async fn llm_chunks_json() {
        struct Echo;
        #[async_trait]
        impl LlmClient for Echo {
            async fn complete(&self, prompt: &str) -> Result<String, CrawlError> {
                let n = prompt.split_whitespace().count();
                Ok(format!("{{\"n\":{n}}}"))
            }
        }
        let extractor = StrategyExtractor::new(Arc::new(Echo));
        let page = ProcessedPage {
            markdown: crawl4rs_core::MarkdownBody {
                raw: "one two three four".into(),
                fit: String::new(),
            },
            ..ProcessedPage::default()
        };
        let mut cfg = CrawlerRunConfig::default();
        cfg.extraction = ExtractionMode::Llm {
            instruction: "count".into(),
            chunk_words: 2,
        };
        let value = extractor.extract(&page, "", &cfg).await.unwrap().unwrap();
        assert_eq!(value.as_array().unwrap().len(), 2);
    }
}
