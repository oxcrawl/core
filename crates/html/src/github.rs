//! GitHub repository pages. The file list, README, and source live in the page
//! payload, not in the article text, so a normal HTML walk keeps the chrome
//! and drops the code.

use url::Url;

use crate::markdown::convert_markdown;

pub(crate) struct RepoView {
    pub markdown: String,
    pub plain: String,
    pub links: Vec<(String, String)>,
}

pub(crate) fn repo_view(html: &str, page_url: &str) -> Option<RepoView> {
    let loc = code_url(page_url)?;
    match loc.kind {
        Kind::Blob => blob_view(html, page_url, &loc),
        Kind::Root | Kind::Tree => tree_view(html, page_url, &loc),
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Root,
    Tree,
    Blob,
}

struct CodeUrl {
    owner: String,
    repo: String,
    kind: Kind,
    reference: Option<String>,
    path: String,
}

fn code_url(page_url: &str) -> Option<CodeUrl> {
    let url = Url::parse(page_url).ok()?;
    let host = url.host_str()?.trim_start_matches("www.");
    if !host.eq_ignore_ascii_case("github.com") {
        return None;
    }
    let segs: Vec<&str> = url
        .path()
        .split('/')
        .filter(|seg| !seg.is_empty())
        .collect();
    if segs.len() < 2 || is_site_section(segs[0]) || is_site_section(segs[1]) {
        return None;
    }
    let owner = segs[0].to_string();
    let repo = segs[1].to_string();
    if segs.len() == 2 {
        return Some(CodeUrl {
            owner,
            repo,
            kind: Kind::Root,
            reference: None,
            path: String::new(),
        });
    }
    let kind = match segs[2] {
        "tree" => Kind::Tree,
        "blob" => Kind::Blob,
        _ => return None,
    };
    if segs.len() < 4 {
        return None;
    }
    Some(CodeUrl {
        owner,
        repo,
        kind,
        reference: Some(segs[3].to_string()),
        path: segs[4..].join("/"),
    })
}

fn is_site_section(name: &str) -> bool {
    matches!(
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

fn blob_view(html: &str, page_url: &str, loc: &CodeUrl) -> Option<RepoView> {
    let filename = file_name(&loc.path);
    let path = payload_path(html, filename).unwrap_or_else(|| loc.path.clone());
    let filename = file_name(&path);
    if let Some(lines) = raw_lines(html) {
        return Some(render_blob(filename, &path, &lines));
    }
    if let Some(lines) = dom_lines(html) {
        return Some(render_blob(filename, &path, &lines));
    }
    let readme = rich_text(html).or_else(|| readme_html(html))?;
    let markdown = convert_markdown(&readme, page_url).ok()?.trim().to_string();
    if markdown.is_empty() {
        return None;
    }
    Some(RepoView {
        plain: markdown.clone(),
        markdown,
        links: Vec::new(),
    })
}

fn render_blob(filename: &str, path: &str, lines: &[String]) -> RepoView {
    let body = lines.join("\n");
    let markdown = if is_markdown_file(filename) {
        body.clone()
    } else {
        let heading = if path.is_empty() {
            filename.to_string()
        } else {
            path.to_string()
        };
        format!("# {heading}\n\n{}\n", fenced(&language_of(filename), &body))
    };
    RepoView {
        markdown,
        plain: body,
        links: Vec::new(),
    }
}

fn tree_view(html: &str, page_url: &str, loc: &CodeUrl) -> Option<RepoView> {
    let items = tree_items(html);
    let readme_html = rich_text(html).or_else(|| readme_html(html));
    if items.is_empty() && readme_html.is_none() {
        return None;
    }
    let reference = branch_name(html)
        .or_else(|| loc.reference.clone())
        .unwrap_or_else(|| "HEAD".to_string());
    let mut markdown = String::new();
    let title = if loc.path.is_empty() {
        format!("{}/{}", loc.owner, loc.repo)
    } else {
        format!("{}/{}/{}", loc.owner, loc.repo, loc.path)
    };
    markdown.push_str(&format!("# {title}\n\n"));
    let mut links = Vec::new();
    for item in &items {
        let kind = if is_directory(&item.content_type) {
            "tree"
        } else {
            "blob"
        };
        let href = github_url(&loc.owner, &loc.repo, kind, &reference, &item.path);
        markdown.push_str(&format!("- {}\n", md_link(&item.name, &href)));
        links.push((href, item.name.clone()));
    }
    if let Some(readme) = readme_html {
        let body = convert_markdown(&readme, page_url).ok()?;
        let body = body.trim();
        if !body.is_empty() {
            if !items.is_empty() {
                markdown.push('\n');
            }
            markdown.push_str(body);
            markdown.push('\n');
        }
    }
    let plain = markdown.clone();
    Some(RepoView {
        markdown,
        plain,
        links,
    })
}

struct TreeItem {
    name: String,
    path: String,
    content_type: String,
}

fn tree_items(html: &str) -> Vec<TreeItem> {
    let mut best = Vec::new();
    for raw in json_values(html, "items") {
        let Ok(value) = serde_json::from_str::<Vec<serde_json::Value>>(raw) else {
            continue;
        };
        let mut items = Vec::new();
        let mut valid = !value.is_empty();
        for entry in &value {
            let (Some(name), Some(path), Some(kind)) = (
                entry.get("name").and_then(|item| item.as_str()),
                entry.get("path").and_then(|item| item.as_str()),
                entry.get("contentType").and_then(|item| item.as_str()),
            ) else {
                valid = false;
                break;
            };
            if !is_tree_kind(kind) {
                valid = false;
                break;
            }
            items.push(TreeItem {
                name: name.to_string(),
                path: path.to_string(),
                content_type: kind.to_string(),
            });
        }
        if valid && items.len() > best.len() {
            best = items;
        }
    }
    best
}

fn is_tree_kind(kind: &str) -> bool {
    matches!(
        kind.to_ascii_lowercase().as_str(),
        "file" | "directory" | "dir" | "symlink" | "submodule"
    )
}

fn is_directory(kind: &str) -> bool {
    matches!(kind.to_ascii_lowercase().as_str(), "directory" | "dir")
}

fn branch_name(html: &str) -> Option<String> {
    for raw in json_values(html, "refInfo") {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        if let Some(name) = value.get("name").and_then(|name| name.as_str())
            && !name.is_empty()
        {
            return Some(name.to_string());
        }
    }
    None
}

fn raw_lines(html: &str) -> Option<Vec<String>> {
    let mut best: Option<Vec<String>> = None;
    for raw in json_values(html, "rawLines") {
        let Ok(lines) = serde_json::from_str::<Vec<String>>(raw) else {
            continue;
        };
        let replace = best
            .as_ref()
            .is_none_or(|have| text_len(have) < text_len(&lines));
        if replace {
            best = Some(lines);
        }
    }
    best
}

fn text_len(lines: &[String]) -> usize {
    lines.iter().map(String::len).sum()
}

fn payload_path(html: &str, filename: &str) -> Option<String> {
    if filename.is_empty() {
        return None;
    }
    for raw in json_values(html, "path") {
        let Ok(path) = serde_json::from_str::<String>(raw) else {
            continue;
        };
        if path == filename || path.ends_with(&format!("/{filename}")) {
            return Some(path);
        }
    }
    None
}

fn rich_text(html: &str) -> Option<String> {
    let mut best: Option<String> = None;
    for raw in json_values(html, "richText") {
        if raw == "null" {
            continue;
        }
        let Ok(text) = serde_json::from_str::<String>(raw) else {
            continue;
        };
        if !text.contains("markdown-body") && !text.contains("<h") && !text.contains("<p") {
            continue;
        }
        let replace = best.as_ref().is_none_or(|have| text.len() > have.len());
        if replace {
            best = Some(text);
        }
    }
    best
}

fn readme_html(html: &str) -> Option<String> {
    let doc = scraper::Html::parse_document(html);
    let selector = scraper::Selector::parse("article.markdown-body").ok()?;
    let article = doc.select(&selector).next()?;
    let inner = article.inner_html();
    if inner.trim().is_empty() {
        None
    } else {
        Some(inner)
    }
}

fn dom_lines(html: &str) -> Option<Vec<String>> {
    let doc = scraper::Html::parse_document(html);
    let selector = scraper::Selector::parse("[data-testid='code-cell']").ok()?;
    let lines: Vec<String> = doc
        .select(&selector)
        .map(|cell| cell.text().collect::<String>())
        .collect();
    if lines.is_empty() { None } else { Some(lines) }
}

fn file_name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn is_markdown_file(filename: &str) -> bool {
    let lower = filename.to_ascii_lowercase();
    lower.ends_with(".md")
        || lower.ends_with(".markdown")
        || lower.ends_with(".mdown")
        || lower.ends_with(".mkd")
}

fn language_of(filename: &str) -> String {
    let lower = filename.to_ascii_lowercase();
    match lower.as_str() {
        "dockerfile" => return "dockerfile".to_string(),
        "makefile" | "gnumakefile" => return "makefile".to_string(),
        _ => {}
    }
    let Some(ext) = lower.rsplit_once('.').map(|(_, ext)| ext) else {
        return String::new();
    };
    match ext {
        "rs" => "rust",
        "py" | "pyi" => "python",
        "js" | "mjs" | "cjs" => "javascript",
        "ts" => "typescript",
        "tsx" => "tsx",
        "jsx" => "jsx",
        "go" => "go",
        "java" => "java",
        "c" | "h" => "c",
        "cpp" | "cc" | "cxx" | "hpp" | "hh" => "cpp",
        "cs" => "csharp",
        "rb" => "ruby",
        "php" => "php",
        "swift" => "swift",
        "kt" | "kts" => "kotlin",
        "scala" => "scala",
        "sh" | "bash" | "zsh" => "shell",
        "yml" | "yaml" => "yaml",
        "toml" => "toml",
        "json" => "json",
        "html" | "htm" => "html",
        "css" => "css",
        "scss" => "scss",
        "sql" => "sql",
        "xml" => "xml",
        "vue" => "vue",
        "lua" => "lua",
        "zig" => "zig",
        "ex" | "exs" => "elixir",
        "hs" => "haskell",
        "r" => "r",
        "dart" => "dart",
        "proto" => "protobuf",
        "graphql" | "gql" => "graphql",
        "tf" => "hcl",
        "diff" | "patch" => "diff",
        other => other,
    }
    .to_string()
}

fn fenced(lang: &str, body: &str) -> String {
    let fence = fence_for(body);
    if lang.is_empty() {
        format!("{fence}\n{body}\n{fence}")
    } else {
        format!("{fence}{lang}\n{body}\n{fence}")
    }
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

fn github_url(owner: &str, repo: &str, kind: &str, reference: &str, path: &str) -> String {
    let mut url = format!(
        "https://github.com/{}/{}/{}/{}",
        encode_seg(owner),
        encode_seg(repo),
        kind,
        encode_seg(reference)
    );
    for seg in path.split('/').filter(|seg| !seg.is_empty()) {
        url.push('/');
        url.push_str(&encode_seg(seg));
    }
    url
}

fn encode_seg(seg: &str) -> String {
    let mut out = String::new();
    for byte in seg.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn md_link(text: &str, href: &str) -> String {
    let text = text
        .replace('\\', "\\\\")
        .replace('[', "\\[")
        .replace(']', "\\]");
    format!("[{text}]({href})")
}

fn json_values<'a>(html: &'a str, key: &str) -> Vec<&'a str> {
    let needle = format!("\"{key}\"");
    let bytes = html.as_bytes();
    let mut out = Vec::new();
    let mut offset = 0usize;
    while let Some(rel) = html[offset..].find(&needle) {
        let mut index = offset + rel + needle.len();
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if bytes.get(index) != Some(&b':') {
            offset = offset + rel + 1;
            continue;
        }
        index += 1;
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        if index >= bytes.len() {
            break;
        }
        let rest = &html[index..];
        let Some(end) = json_value_end(rest) else {
            break;
        };
        out.push(&rest[..end]);
        offset = index + end;
    }
    out
}

fn json_value_end(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    match bytes.first()? {
        b'"' => json_string_end(value),
        b'[' | b'{' => json_bracket_end(value),
        b't' if value.starts_with("true") => Some(4),
        b'f' if value.starts_with("false") => Some(5),
        b'n' if value.starts_with("null") => Some(4),
        b'-' | b'0'..=b'9' => Some(
            value
                .find([',', '}', ']', ' ', '\n', '\r', '\t'])
                .unwrap_or(value.len()),
        ),
        _ => None,
    }
}

fn json_string_end(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    let mut index = 1usize;
    while index < bytes.len() {
        match bytes[index] {
            b'\\' => index += 2,
            b'"' => return Some(index + 1),
            _ => index += 1,
        }
    }
    None
}

fn json_bracket_end(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    let mut depth = 0i32;
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => {
                let end = json_string_end(&value[index..])?;
                index += end;
            }
            b'[' | b'{' => {
                depth += 1;
                index += 1;
            }
            b']' | b'}' => {
                depth -= 1;
                index += 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => index += 1,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_blob_keeps_the_code_and_drops_chrome() {
        let html = r#"<html><body><nav>Sign in</nav>
            <script type="application/json">{"path":"src/main.rs","rawLines":["fn main() {","    let v: Vec<String> = vec![];","}"]}</script>
            <p>Star this repository</p></body></html>"#;
        let view = repo_view(html, "https://github.com/octo/hello/blob/main/src/main.rs").unwrap();
        assert!(view.markdown.contains("# src/main.rs"), "{}", view.markdown);
        assert!(view.markdown.contains("```rust"), "{}", view.markdown);
        assert!(view.markdown.contains("Vec<String>"), "{}", view.markdown);
        assert!(!view.markdown.contains("Sign in"), "{}", view.markdown);
        assert!(!view.markdown.contains("Star"), "{}", view.markdown);
        assert_eq!(
            view.plain,
            "fn main() {\n    let v: Vec<String> = vec![];\n}"
        );
    }

    #[test]
    fn markdown_blob_stays_markdown() {
        let html = r##"<html><body><nav>Sign in</nav>
            <script type="application/json">{"rawLines":["# Hello","","See **this**."]}</script>
            </body></html>"##;
        let view = repo_view(html, "https://github.com/octo/hello/blob/main/README.md").unwrap();
        assert!(view.markdown.contains("# Hello"), "{}", view.markdown);
        assert!(view.markdown.contains("**this**"), "{}", view.markdown);
        assert!(!view.markdown.contains("```"), "{}", view.markdown);
        assert!(!view.markdown.contains("Sign in"), "{}", view.markdown);
    }

    #[test]
    fn inner_backticks_lengthen_the_fence() {
        let html = r#"<html><body>
            <script type="application/json">{"rawLines":["let s = \"```\";"]}</script>
            </body></html>"#;
        let view = repo_view(html, "https://github.com/octo/hello/blob/main/main.rs").unwrap();
        assert!(view.markdown.contains("````rust"), "{}", view.markdown);
        assert!(
            view.markdown.contains("let s = \"```\";"),
            "{}",
            view.markdown
        );
    }

    #[test]
    fn dom_code_cells_are_the_source_when_the_payload_is_missing() {
        let html = r#"<html><body><p>Star</p>
            <div data-testid="code-cell">fn main() {}</div>
            </body></html>"#;
        let view = repo_view(html, "https://github.com/octo/hello/blob/main/src/lib.rs").unwrap();
        assert!(view.markdown.contains("```rust"), "{}", view.markdown);
        assert!(view.markdown.contains("fn main() {}"), "{}", view.markdown);
        assert!(!view.markdown.contains("Star"), "{}", view.markdown);
    }

    #[test]
    fn repo_root_lists_files_and_keeps_the_readme() {
        let html = r#"<html><body><nav role="navigation">Sign in</nav>
            <article class="markdown-body"><h1>Hello</h1><p>Body text here.</p></article>
            <script type="application/json">{"refInfo":{"name":"main"},"items":[{"name":"README.md","path":"README.md","contentType":"file"},{"name":"src","path":"src","contentType":"directory"}]}</script>
            </body></html>"#;
        let view = repo_view(html, "https://github.com/octo/hello").unwrap();
        assert!(view.markdown.contains("# octo/hello"), "{}", view.markdown);
        assert!(
            view.markdown
                .contains("[README.md](https://github.com/octo/hello/blob/main/README.md)"),
            "{}",
            view.markdown
        );
        assert!(
            view.markdown
                .contains("[src](https://github.com/octo/hello/tree/main/src)"),
            "{}",
            view.markdown
        );
        assert!(view.markdown.contains("# Hello"), "{}", view.markdown);
        assert!(
            view.markdown.contains("Body text here."),
            "{}",
            view.markdown
        );
        assert!(!view.markdown.contains("Sign in"), "{}", view.markdown);
        assert_eq!(view.links.len(), 2);
    }

    #[test]
    fn issues_and_other_hosts_stay_untouched() {
        let html = r#"<p>Issue body</p><script>{"rawLines":["fn main() {}"]}</script>"#;
        assert!(repo_view(html, "https://github.com/octo/hello/issues/1").is_none());
        assert!(repo_view(html, "https://example.com/octo/hello").is_none());
    }
}
