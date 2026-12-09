//! CSS, XPath, and LLM extraction. LLM calls go through [`LlmClient`] and never
//! sit on the io_uring thread.

use async_trait::async_trait;
use crawl4rs_core::{
    CrawlError, CrawlerRunConfig, CssSchema, ExtractionMode, Extractor, LlmClient, ProcessedPage,
    XPathSchema,
};
use crawl4rs_html::{Tok, tokenize};
use scraper::{Html, Selector};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

pub struct StrategyExtractor {
    pub llm: Arc<dyn LlmClient>,
    pub document_parser: Arc<dyn crawl4rs_core::DocumentParser>,
}

impl StrategyExtractor {
    pub fn new(llm: Arc<dyn LlmClient>) -> Self {
        Self {
            llm,
            document_parser: Arc::new(crawl4rs_core::BuiltinDocumentParser),
        }
    }

    pub fn with_document_parser(mut self, parser: Arc<dyn crawl4rs_core::DocumentParser>) -> Self {
        self.document_parser = parser;
        self
    }

    async fn augment(
        &self,
        page: &ProcessedPage,
        cfg: &CrawlerRunConfig,
        data: Option<Value>,
    ) -> Result<Option<Value>, CrawlError> {
        let source = if page.markdown.fit.is_empty() {
            page.markdown.raw.as_str()
        } else {
            page.markdown.fit.as_str()
        };
        let mut summary = None;
        let mut answer = None;
        if cfg.summary {
            summary = Some(
                self.llm
                    .complete(&format!(
                        "Summarize the page in three sentences.\n\n{source}"
                    ))
                    .await?,
            );
        }
        if let Some(question) = &cfg.question {
            answer = Some(
                self.llm
                    .complete(&format!("Question: {question}\n\nPage:\n{source}"))
                    .await?,
            );
        }
        let highlights = if cfg.highlights {
            crawl4rs_core::passages(source, cfg.question.as_deref().unwrap_or(""), 5)
        } else {
            Vec::new()
        };
        if summary.is_none() && answer.is_none() && highlights.is_empty() {
            return Ok(data);
        }
        Ok(Some(json!({
            "extracted": data,
            "summary": summary,
            "answer": answer,
            "highlights": highlights,
        })))
    }
}

#[async_trait]
impl Extractor for StrategyExtractor {
    async fn parse_document(
        &self,
        bytes: Vec<u8>,
        content_type: String,
        name: String,
    ) -> Result<String, CrawlError> {
        self.document_parser.parse(bytes, content_type, name).await
    }
    async fn extract(
        &self,
        page: &ProcessedPage,
        html: &str,
        cfg: &CrawlerRunConfig,
    ) -> Result<Option<Value>, CrawlError> {
        cfg.validate_model_purpose()
            .map_err(CrawlError::PolicyDenied)?;
        let data = match &cfg.extraction {
            ExtractionMode::None => None,
            ExtractionMode::Css(schema) => {
                let html = html.to_string();
                let schema = schema.clone();
                Some(crawl4rs_core::run_cpu(move || extract_css(&html, &schema)).await)
            }
            ExtractionMode::XPath(schema) => {
                let html = html.to_string();
                let schema = schema.clone();
                Some(crawl4rs_core::run_cpu(move || extract_xpath(&html, &schema)).await)
            }
            ExtractionMode::Llm {
                instruction,
                chunk_words,
                overlap_words,
                schema,
                chunking,
                chunk_pattern,
            } => {
                let source = if page.markdown.fit.is_empty() {
                    &page.markdown.raw
                } else {
                    &page.markdown.fit
                };
                let chunks = chunk_source(
                    source,
                    *chunk_words,
                    *overlap_words,
                    chunking,
                    chunk_pattern,
                );
                let mut rows = Vec::new();
                for chunk in chunks {
                    let mut prompt = format!("{instruction}\n\n{chunk}");
                    if let Some(schema) = schema {
                        prompt.push_str("\n\nJSON Schema:\n");
                        prompt.push_str(&schema.to_string());
                    }
                    let text = self.llm.complete(&prompt).await?;
                    rows.push(crawl4rs_core::apply_schema(
                        parse_llm_json(&text),
                        schema.as_ref(),
                    ));
                }
                Some(Value::Array(rows))
            }
            ExtractionMode::Regex {
                patterns,
                custom,
                input,
            } => {
                let source = regex_source(page, html, *input);
                let patterns = patterns.clone();
                let custom = custom.clone();
                Some(
                    crawl4rs_core::run_cpu(move || extract_regex(&source, &patterns, &custom))
                        .await,
                )
            }
        };
        self.augment(page, cfg, data).await
    }
}

pub fn extract_css(html: &str, schema: &CssSchema) -> Value {
    let doc = Html::parse_document(html);
    let selector = if schema.base_selector.is_empty() {
        "html"
    } else {
        schema.base_selector.as_str()
    };
    let Ok(base) = Selector::parse(selector) else {
        return json!({"error": "bad base selector", "name": schema.name});
    };
    let base_fields = compile_css(&schema.base_fields);
    let fields = compile_css(&schema.fields);
    let mut rows = Vec::new();
    for node in doc.select(&base) {
        let mut row = read_css_fields(node, &base_fields);
        row.extend(read_css_fields(node, &fields));
        rows.push(Value::Object(row));
    }
    json!({"name": schema.name, "items": rows})
}

enum CssSelector {
    SelfNode,
    Parsed(Selector),
    Invalid,
}

struct CompiledCss<'a> {
    field: &'a crawl4rs_core::CssField,
    selector: CssSelector,
    nested: Vec<CompiledCss<'a>>,
}

fn compile_css(fields: &[crawl4rs_core::CssField]) -> Vec<CompiledCss<'_>> {
    fields
        .iter()
        .map(|field| CompiledCss {
            selector: if field.selector.is_empty() {
                CssSelector::SelfNode
            } else {
                match Selector::parse(&field.selector) {
                    Ok(selector) => CssSelector::Parsed(selector),
                    Err(_) => CssSelector::Invalid,
                }
            },
            nested: compile_css(&field.fields),
            field,
        })
        .collect()
}

fn read_css_fields(
    node: scraper::ElementRef<'_>,
    fields: &[CompiledCss<'_>],
) -> serde_json::Map<String, Value> {
    let mut row = serde_json::Map::new();
    for field in fields {
        row.insert(field.field.name.clone(), css_value(node, field));
    }
    row
}

fn selected_nodes<'a>(
    node: scraper::ElementRef<'a>,
    selector: &CssSelector,
) -> Vec<scraper::ElementRef<'a>> {
    match selector {
        CssSelector::SelfNode => vec![node],
        CssSelector::Invalid => Vec::new(),
        CssSelector::Parsed(selector) => node.select(selector).collect(),
    }
}

fn css_value(node: scraper::ElementRef<'_>, field: &CompiledCss<'_>) -> Value {
    use crawl4rs_core::FieldType;
    let selected = selected_nodes(node, &field.selector);
    let spec = field.field;
    match spec.kind {
        FieldType::List => Value::Array(
            selected
                .iter()
                .map(|el| Value::String(field_text(*el, spec.attr.as_deref())))
                .collect(),
        ),
        FieldType::Nested => selected
            .first()
            .map(|el| Value::Object(read_css_fields(*el, &field.nested)))
            .unwrap_or(Value::Null),
        FieldType::NestedList => Value::Array(
            selected
                .iter()
                .map(|el| Value::Object(read_css_fields(*el, &field.nested)))
                .collect(),
        ),
        FieldType::Html => Value::String(selected.first().map(|el| el.html()).unwrap_or_default()),
        FieldType::Regex => {
            let text = selected
                .first()
                .map(|el| field_text(*el, spec.attr.as_deref()))
                .unwrap_or_default();
            Value::String(apply_pattern(&text, spec.pattern.as_deref()))
        }
        FieldType::Attribute | FieldType::Text => Value::String(
            selected
                .first()
                .map(|el| field_text(*el, spec.attr.as_deref()))
                .unwrap_or_default(),
        ),
    }
}

fn field_text(el: scraper::ElementRef<'_>, attr: Option<&str>) -> String {
    if let Some(attr) = attr {
        el.value().attr(attr).unwrap_or("").trim().to_string()
    } else {
        el.text().collect::<String>().trim().to_string()
    }
}

fn apply_pattern(text: &str, pattern: Option<&str>) -> String {
    let Some(pattern) = pattern else {
        return text.to_string();
    };
    let Some(re) = compile_pattern(pattern) else {
        return String::new();
    };
    re.find(text)
        .map(|m| m.as_str().to_string())
        .unwrap_or_default()
}

pub fn extract_xpath(html: &str, schema: &XPathSchema) -> Value {
    let dom = Dom::parse(html);
    let bases = if schema.base_selector.is_empty() {
        dom.roots.iter().collect::<Vec<_>>()
    } else {
        match dom.query_nodes(&schema.base_selector) {
            Ok(nodes) => nodes,
            Err(err) => return json!({"error": err, "name": schema.name}),
        }
    };
    let base_fields = bind_xpath(&schema.base_fields);
    let fields = bind_xpath(&schema.fields);
    let mut rows = Vec::new();
    for node in bases {
        let mut row = serde_json::Map::new();
        for field in base_fields.iter().chain(fields.iter()) {
            row.insert(field.field.name.clone(), xpath_value(&dom, node, field));
        }
        rows.push(Value::Object(row));
    }
    json!({"name": schema.name, "items": rows})
}

enum XQuery {
    Node,
    Path(CompiledXPath),
    Invalid,
}

struct BoundXPath<'a> {
    field: &'a crawl4rs_core::XPathField,
    query: XQuery,
    attr_from_expr: Option<String>,
    nested: Vec<BoundXPath<'a>>,
}

struct CompiledXPath {
    descend: bool,
    steps: Vec<XStep>,
    attr: Option<String>,
    identity: bool,
}

struct XStep {
    tag: String,
    key: Option<String>,
    val: Option<String>,
}

fn bind_xpath(fields: &[crawl4rs_core::XPathField]) -> Vec<BoundXPath<'_>> {
    fields
        .iter()
        .map(|field| {
            let expr = field.query();
            BoundXPath {
                query: if expr.is_empty() {
                    XQuery::Node
                } else {
                    match compile_xpath(expr) {
                        Ok(query) => XQuery::Path(query),
                        Err(_) => XQuery::Invalid,
                    }
                },
                attr_from_expr: expr.rsplit_once("/@").map(|(_, name)| name.to_string()),
                nested: bind_xpath(&field.fields),
                field,
            }
        })
        .collect()
}

fn compile_xpath(expr: &str) -> Result<CompiledXPath, String> {
    let expr = expr.trim().trim_end_matches("/text()");
    let (path, attr) = if let Some((path, attr)) = expr.rsplit_once("/@") {
        (path, Some(attr.to_string()))
    } else {
        (expr, None)
    };
    if path.is_empty() && attr.is_some() {
        return Ok(CompiledXPath {
            descend: false,
            steps: Vec::new(),
            attr,
            identity: true,
        });
    }
    let descend = path.contains("//");
    let mut steps = Vec::new();
    for step in split_steps(path.trim_start_matches('.')) {
        if step.is_empty() {
            continue;
        }
        let (tag, key, val) = parse_step(&step)?;
        steps.push(XStep { tag, key, val });
    }
    Ok(CompiledXPath {
        descend,
        steps,
        attr,
        identity: false,
    })
}

fn xpath_value(dom: &Dom, node: &Node, field: &BoundXPath<'_>) -> Value {
    use crawl4rs_core::FieldType;
    let nodes = match &field.query {
        XQuery::Node => vec![node],
        XQuery::Invalid => Vec::new(),
        XQuery::Path(query) => dom.eval(node, query),
    };
    let spec = field.field;
    match spec.kind {
        FieldType::NestedList => Value::Array(
            nodes
                .iter()
                .map(|child| {
                    let mut row = serde_json::Map::new();
                    for nested in &field.nested {
                        row.insert(nested.field.name.clone(), xpath_value(dom, child, nested));
                    }
                    Value::Object(row)
                })
                .collect(),
        ),
        FieldType::Nested => nodes
            .first()
            .map(|child| {
                let mut row = serde_json::Map::new();
                for nested in &field.nested {
                    row.insert(nested.field.name.clone(), xpath_value(dom, child, nested));
                }
                Value::Object(row)
            })
            .unwrap_or(Value::Null),
        FieldType::List
        | FieldType::Text
        | FieldType::Attribute
        | FieldType::Html
        | FieldType::Regex => {
            let values: Vec<Value> = nodes
                .iter()
                .map(|child| {
                    let text = if spec.kind == FieldType::Html {
                        node_html(child)
                    } else if let Some(attr) = spec.attr.as_ref().or(field.attr_from_expr.as_ref())
                    {
                        child
                            .attrs
                            .iter()
                            .find(|(key, _)| key == attr)
                            .map(|(_, value)| value.clone())
                            .unwrap_or_default()
                    } else {
                        let mut text = String::new();
                        collect_text(child, &mut text);
                        text.trim().to_string()
                    };
                    Value::String(if spec.kind == FieldType::Regex {
                        apply_pattern(&text, spec.pattern.as_deref())
                    } else {
                        text
                    })
                })
                .collect();
            if matches!(spec.kind, FieldType::List) || values.len() != 1 {
                Value::Array(values)
            } else {
                values
                    .into_iter()
                    .next()
                    .unwrap_or(Value::String(String::new()))
            }
        }
    }
}

fn node_html(node: &Node) -> String {
    let mut text = String::new();
    collect_text(node, &mut text);
    text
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
                Tok::Start {
                    name,
                    attrs,
                    self_closing,
                } => {
                    let node = Node {
                        tag: name.to_ascii_lowercase(),
                        attrs: attrs
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect(),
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

    fn query_nodes(&self, expr: &str) -> Result<Vec<&Node>, String> {
        let query = compile_xpath(expr)?;
        let mut hits = Vec::new();
        for root in &self.roots {
            hits.extend(self.eval(root, &query));
        }
        Ok(hits)
    }

    fn eval<'a>(&'a self, node: &'a Node, query: &CompiledXPath) -> Vec<&'a Node> {
        if query.identity || query.steps.is_empty() {
            return vec![node];
        }
        let mut current = vec![node];
        for step in &query.steps {
            let mut next = Vec::new();
            for start in current {
                if query.descend {
                    collect_descendants(
                        start,
                        &step.tag,
                        step.key.as_deref(),
                        step.val.as_deref(),
                        &mut next,
                    );
                } else {
                    for child in &start.children {
                        if child.tag == step.tag
                            && pred_ok(child, step.key.as_deref(), step.val.as_deref())
                        {
                            next.push(child);
                        }
                    }
                }
            }
            current = next;
        }
        if let Some(attr) = &query.attr {
            current.retain(|node| node.attrs.iter().any(|(key, _)| key == attr));
        }
        current
    }
}

fn split_steps(path: &str) -> Vec<String> {
    let mut steps = Vec::new();
    let mut cur = String::new();
    let mut depth = 0i32;
    for ch in path.chars() {
        match ch {
            '[' => {
                depth += 1;
                cur.push(ch);
            }
            ']' => {
                depth -= 1;
                cur.push(ch);
            }
            '/' if depth == 0 => {
                if !cur.is_empty() {
                    steps.push(std::mem::take(&mut cur));
                }
            }
            _ => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        steps.push(cur);
    }
    steps
}

fn collect_descendants<'a>(
    node: &'a Node,
    tag: &str,
    key: Option<&str>,
    val: Option<&str>,
    out: &mut Vec<&'a Node>,
) {
    if node.tag == tag && pred_ok(node, key, val) {
        out.push(node);
    }
    for child in &node.children {
        collect_descendants(child, tag, key, val, out);
    }
}

fn parse_step(path: &str) -> Result<(String, Option<String>, Option<String>), String> {
    let path = path.trim_start_matches('/').trim_start_matches('/');
    let path = path.split('/').next().unwrap_or(path);
    if let Some(start) = path.find("[@") {
        let tag = path[..start].to_string();
        let rest = &path[start + 2..];
        let rest = rest.trim_end_matches(']');
        let (k, v) = rest
            .split_once('=')
            .ok_or_else(|| format!("unsupported xpath {path}"))?;
        let v = v.trim().trim_matches('\'').trim_matches('"').to_string();
        Ok((tag, Some(k.to_string()), Some(v)))
    } else if path.is_empty() {
        Err(format!("unsupported xpath {path}"))
    } else {
        Ok((path.to_string(), None, None))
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

fn push_child(stack: &mut [Node], roots: &mut Vec<Node>, node: Node) {
    if let Some(parent) = stack.last_mut() {
        parent.children.push(node);
    } else {
        roots.push(node);
    }
}

fn is_void(tag: &str) -> bool {
    matches!(
        tag,
        "br" | "img" | "meta" | "input" | "hr" | "link" | "source"
    )
}

fn chunk_source(
    text: &str,
    size: usize,
    overlap: usize,
    kind: &crawl4rs_core::ChunkKind,
    pattern: &str,
) -> Vec<String> {
    match kind {
        crawl4rs_core::ChunkKind::Sentence => chunk_sentences(text, size.max(1)),
        crawl4rs_core::ChunkKind::Regex => {
            if pattern.is_empty() {
                return vec![text.to_string()];
            }
            let Some(re) = compile_pattern(pattern) else {
                return vec![text.to_string()];
            };
            let parts: Vec<String> = re
                .split(text)
                .map(|part| part.trim().to_string())
                .filter(|part| !part.is_empty())
                .collect();
            if parts.is_empty() {
                vec![text.to_string()]
            } else {
                parts
            }
        }
        crawl4rs_core::ChunkKind::Words => chunk_words_overlap(text, size, overlap),
    }
}

fn chunk_sentences(text: &str, size: usize) -> Vec<String> {
    let sentences: Vec<&str> = text
        .split_inclusive(['.', '!', '?', '。', '！', '？', '۔'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if sentences.is_empty() {
        return vec![text.to_string()];
    }
    sentences
        .chunks(size)
        .map(|chunk| chunk.join(" "))
        .collect()
}

pub fn chunk_words_overlap(text: &str, size: usize, overlap: usize) -> Vec<String> {
    crawl4rs_core::unicode_chunks(text, size, overlap)
}

fn regex_source(page: &ProcessedPage, html: &str, input: crawl4rs_core::RegexInput) -> String {
    match input {
        crawl4rs_core::RegexInput::Html => html.to_string(),
        crawl4rs_core::RegexInput::FitHtml => {
            if page.fit_html.is_empty() {
                page.cleaned_html.clone()
            } else {
                page.fit_html.clone()
            }
        }
        crawl4rs_core::RegexInput::Text => page.plain_text.clone(),
        crawl4rs_core::RegexInput::Markdown => {
            if page.markdown.fit.is_empty() {
                page.markdown.raw.clone()
            } else {
                page.markdown.fit.clone()
            }
        }
    }
}

fn extract_regex(
    text: &str,
    patterns: &[String],
    custom: &std::collections::BTreeMap<String, String>,
) -> Value {
    let mut found = serde_json::Map::new();
    for name in patterns {
        if let Some(re) = builtin_regex(name) {
            found.insert(name.clone(), Value::Array(pattern_matches(text, &re)));
        }
    }
    for (name, pattern) in custom {
        found.insert(name.clone(), Value::Array(find_all(text, pattern)));
    }
    Value::Object(found)
}

fn find_all(text: &str, pattern: &str) -> Vec<Value> {
    let Some(re) = compile_pattern(pattern) else {
        return Vec::new();
    };
    pattern_matches(text, &re)
}

fn pattern_matches(text: &str, re: &regex::Regex) -> Vec<Value> {
    re.find_iter(text)
        .map(|m| Value::String(m.as_str().to_string()))
        .collect()
}

/// User patterns share a cache of this many entries. Longer patterns are compiled per call.
const USER_PATTERN_LIMIT: usize = 64;
const USER_PATTERN_BYTES: usize = 512;

struct UserPatterns {
    compiled: HashMap<String, regex::Regex>,
    recent: VecDeque<String>,
}

static USER_PATTERNS: LazyLock<Mutex<UserPatterns>> = LazyLock::new(|| {
    Mutex::new(UserPatterns {
        compiled: HashMap::new(),
        recent: VecDeque::new(),
    })
});

fn user_patterns() -> std::sync::MutexGuard<'static, UserPatterns> {
    USER_PATTERNS
        .lock()
        .expect("extraction pattern cache lock poisoned")
}

fn compile_pattern(pattern: &str) -> Option<regex::Regex> {
    if pattern.len() > USER_PATTERN_BYTES {
        return regex::Regex::new(pattern).ok();
    }
    let mut cache = user_patterns();
    if let Some(re) = cache.compiled.get(pattern) {
        let re = re.clone();
        if let Some(pos) = cache.recent.iter().position(|key| key == pattern)
            && let Some(key) = cache.recent.remove(pos)
        {
            cache.recent.push_back(key);
        }
        return Some(re);
    }
    let re = regex::Regex::new(pattern).ok()?;
    while cache.compiled.len() >= USER_PATTERN_LIMIT {
        let Some(old) = cache.recent.pop_front() else {
            cache.compiled.clear();
            break;
        };
        cache.compiled.remove(&old);
    }
    cache.recent.push_back(pattern.to_string());
    cache.compiled.insert(pattern.to_string(), re.clone());
    Some(re)
}

/// Built-in patterns are compiled once per process.
fn builtin_regex(name: &str) -> Option<regex::Regex> {
    macro_rules! compiled {
        ($pattern:literal) => {{
            static RE: LazyLock<regex::Regex> = LazyLock::new(|| {
                regex::Regex::new($pattern).expect("builtin extraction pattern is valid")
            });
            RE.clone()
        }};
    }
    Some(match name.to_ascii_lowercase().as_str() {
        "email" => compiled!(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"),
        "phone_intl" => compiled!(r"\+[1-9][0-9]{6,14}"),
        "phone_us" => compiled!(r"\(?[0-9]{3}\)?[-.\s][0-9]{3}[-.\s][0-9]{4}"),
        "url" => compiled!(r"https?://[^\s<>]+"),
        "ipv4" => compiled!(r"\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b"),
        "date_iso" => compiled!(r"\b[0-9]{4}-[0-9]{2}-[0-9]{2}\b"),
        "currency" => compiled!(r"[$€£]\s?[0-9]{1,3}(?:,[0-9]{3})*(?:\.[0-9]{2})?"),
        "uuid" => compiled!(
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
        ),
        "hashtag" => compiled!(r"#[A-Za-z0-9_]+"),
        _ => return None,
    })
}

pub fn chunk_words_str(text: &str, size: usize) -> Vec<String> {
    let size = size.max(1);
    crawl4rs_core::unicode_chunks(text, size, 0)
}

pub fn parse_llm_json(text: &str) -> Value {
    let trimmed = text.trim();
    let start = trimmed.find('{').or_else(|| trimmed.find('[')).unwrap_or(0);
    let mut owned = trimmed.as_bytes()[start..].to_vec();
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
                    ..CssField::default()
                }],
                ..CssSchema::default()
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
                    ..XPathField::default()
                }],
                ..XPathSchema::default()
            },
        );
        assert_eq!(xpath["items"][0]["href"].as_str().unwrap(), "/x");
    }

    #[test]
    fn nested_css_and_regex_email() {
        let html = r#"<div class="category" data-cat-id="1"><h2 class="category-name">Books</h2><div class="product"><h3 class="product-name">Rust</h3><span class="price">$10</span></div></div><p>write me at ada@example.com</p>"#;
        let css = extract_css(
            html,
            &CssSchema {
                name: "catalog".into(),
                base_selector: "div.category".into(),
                base_fields: vec![CssField {
                    name: "data_cat_id".into(),
                    kind: crawl4rs_core::FieldType::Attribute,
                    attr: Some("data-cat-id".into()),
                    ..CssField::default()
                }],
                fields: vec![
                    CssField {
                        name: "category_name".into(),
                        selector: "h2.category-name".into(),
                        ..CssField::default()
                    },
                    CssField {
                        name: "products".into(),
                        selector: "div.product".into(),
                        kind: crawl4rs_core::FieldType::NestedList,
                        fields: vec![
                            CssField {
                                name: "name".into(),
                                selector: "h3.product-name".into(),
                                ..CssField::default()
                            },
                            CssField {
                                name: "price".into(),
                                selector: "span.price".into(),
                                ..CssField::default()
                            },
                        ],
                        ..CssField::default()
                    },
                ],
            },
        );
        assert_eq!(css["items"][0]["category_name"], "Books");
        assert_eq!(css["items"][0]["products"][0]["name"], "Rust");
        assert_eq!(css["items"][0]["data_cat_id"], "1");
        let found = extract_regex(html, &["email".into()], &std::collections::BTreeMap::new());
        assert_eq!(found["email"][0], "ada@example.com");
    }

    #[test]
    fn xpath_crypto_rows() {
        let html = r#"<div class="crypto-row"><h2 class="coin-name">Bitcoin</h2><span class="coin-price">$28,000</span></div><div class="crypto-row"><h2 class="coin-name">Ethereum</h2><span class="coin-price">$1,800</span></div>"#;
        let value = extract_xpath(
            html,
            &XPathSchema {
                name: "coins".into(),
                base_selector: "//div[@class='crypto-row']".into(),
                fields: vec![
                    XPathField {
                        name: "coin_name".into(),
                        selector: ".//h2[@class='coin-name']".into(),
                        ..XPathField::default()
                    },
                    XPathField {
                        name: "price".into(),
                        selector: ".//span[@class='coin-price']".into(),
                        ..XPathField::default()
                    },
                ],
                ..XPathSchema::default()
            },
        );
        assert_eq!(value["items"][0]["coin_name"], "Bitcoin");
        assert_eq!(value["items"][1]["price"], "$1,800");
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
                ..crawl4rs_core::MarkdownBody::default()
            },
            ..ProcessedPage::default()
        };
        let mut cfg = CrawlerRunConfig {
            extraction: ExtractionMode::Llm {
                instruction: "count".into(),
                chunk_words: 2,
                overlap_words: 0,
                schema: None,
                chunking: crawl4rs_core::ChunkKind::Words,
                chunk_pattern: String::new(),
            },
            ..Default::default()
        };
        assert!(matches!(
            extractor.extract(&page, "", &cfg).await,
            Err(CrawlError::PolicyDenied(_))
        ));
        cfg.content_purpose = crawl4rs_core::ContentPurpose::AiInput;
        let value = extractor.extract(&page, "", &cfg).await.unwrap().unwrap();
        assert_eq!(value.as_array().unwrap().len(), 2);
    }

    #[test]
    fn user_patterns_are_reused_and_bounded() {
        let pattern = r"cache-token-[0-9]+";
        assert_eq!(find_all("cache-token-7", pattern)[0], "cache-token-7");
        assert!(user_patterns().compiled.contains_key(pattern));
        assert_eq!(find_all("cache-token-8", pattern)[0], "cache-token-8");
        {
            let cache = user_patterns();
            assert!(cache.compiled.contains_key(pattern));
            assert_eq!(
                cache
                    .recent
                    .iter()
                    .filter(|key| key.as_str() == pattern)
                    .count(),
                1
            );
        }

        assert!(find_all("x", "(unclosed").is_empty());
        let long = "a".repeat(USER_PATTERN_BYTES + 1);
        assert_eq!(find_all(&long, &long).len(), 1);
        {
            let cache = user_patterns();
            assert!(!cache.compiled.contains_key("(unclosed"));
            assert!(!cache.compiled.contains_key(&long));
        }

        for i in 0..USER_PATTERN_LIMIT + 16 {
            let pattern = format!("bound{i}");
            assert!(find_all("zz", &pattern).is_empty());
        }
        let cache = user_patterns();
        assert!(cache.compiled.len() <= USER_PATTERN_LIMIT);
        assert_eq!(cache.compiled.len(), cache.recent.len());
    }

    #[test]
    fn builtin_names_stay_out_of_the_user_cache() {
        let found = extract_regex(
            "write ada@example.com",
            &["EMAIL".into()],
            &std::collections::BTreeMap::new(),
        );
        assert_eq!(found["EMAIL"][0], "ada@example.com");
        let cache = user_patterns();
        assert!(!cache.compiled.keys().any(|key| key.contains("A-Za-z")));
    }

    #[test]
    fn regex_chunks_keep_an_invalid_pattern_as_one_piece() {
        let whole = chunk_source("a,b", 1, 0, &crawl4rs_core::ChunkKind::Regex, "(unclosed");
        assert_eq!(whole, vec!["a,b".to_string()]);
        let parts = chunk_source("a,b", 1, 0, &crawl4rs_core::ChunkKind::Regex, ",");
        assert_eq!(parts, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(apply_pattern("id 42", Some(r"\d+")), "42");
        assert_eq!(apply_pattern("id 42", Some("(unclosed")), "");
    }

    #[test]
    fn extraction_query_bench() {
        if std::env::var_os("CRAWL4RS_SCAN_BENCH").is_none() {
            return;
        }
        let mut html = String::from("<ul>");
        for i in 0..2_000 {
            html.push_str(&format!(
                "<li class=\"item\"><a href=\"/p{i}\">Name {i}</a><span class=\"price\">$1</span></li>"
            ));
        }
        html.push_str("</ul>");
        let css = CssSchema {
            name: "items".into(),
            base_selector: "li.item".into(),
            fields: vec![
                CssField {
                    name: "href".into(),
                    selector: "a".into(),
                    attr: Some("href".into()),
                    ..CssField::default()
                },
                CssField {
                    name: "price".into(),
                    selector: "span.price".into(),
                    ..CssField::default()
                },
            ],
            ..CssSchema::default()
        };
        let value = extract_css(&html, &css);
        assert_eq!(value["items"].as_array().unwrap().len(), 2_000);
        let started = std::time::Instant::now();
        for _ in 0..8 {
            std::hint::black_box(extract_css(&html, &css));
        }
        eprintln!("css extract {:?} bytes={}", started.elapsed(), html.len());
        let xpath = XPathSchema {
            name: "items".into(),
            base_selector: "//li".into(),
            fields: vec![
                XPathField {
                    name: "href".into(),
                    expression: ".//a/@href".into(),
                    ..XPathField::default()
                },
                XPathField {
                    name: "price".into(),
                    expression: ".//span".into(),
                    ..XPathField::default()
                },
            ],
            ..XPathSchema::default()
        };
        let value = extract_xpath(&html, &xpath);
        assert_eq!(value["items"].as_array().unwrap().len(), 2_000);
        let started = std::time::Instant::now();
        for _ in 0..8 {
            std::hint::black_box(extract_xpath(&html, &xpath));
        }
        eprintln!("xpath extract {:?}", started.elapsed());
    }
}
