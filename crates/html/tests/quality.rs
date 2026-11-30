use crawl4rs_core::*;
use crawl4rs_html::HtmlProcessor;
fn page(text: &str, content_type: &str, url: &str) -> FetchedPage {
    FetchedPage {
        body: text.as_bytes().to_vec(),
        final_url: url.into(),
        url: url.into(),
        headers: vec![("content-type".into(), content_type.into())],
        ..Default::default()
    }
}

#[test]
fn single_cell_table_wrapper_allows_native_markdown_links() {
    use pulldown_cmark::{Event, Options, Parser, Tag};

    let p = page(
        r#"<table><tr><td><table><tr><th>Rank</th><th></th><th>Story</th></tr>
        <tr><td>1</td><td><a href="vote"><div title="upvote"></div></a></td>
        <td><a href="first">First story</a></td></tr>
        <tr><td>2</td><td></td><td><a href="second">Second story</a></td></tr>
        </table></td></tr></table>"#,
        "text/html",
        "https://example.com/",
    );
    let md = HtmlProcessor.process(&p, &Default::default()).markdown.raw;
    let links: Vec<_> = Parser::new_ext(&md, Options::ENABLE_TABLES)
        .filter_map(|event| match event {
            Event::Start(Tag::Link { dest_url, .. }) => Some(dest_url.into_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        links,
        ["https://example.com/first", "https://example.com/second"],
        "{md}"
    );
}

#[test]
fn nested_data_table_retains_its_caption_and_spans() {
    let p = page(
        r#"<table><caption>Quarterly totals</caption><tr><td><table>
        <tr><th rowspan="2">Quarter</th><td>First</td></tr><tr><td>Second</td></tr>
        </table></td></tr></table>"#,
        "text/html",
        "https://example.com/",
    );
    let md = HtmlProcessor.process(&p, &Default::default()).markdown.raw;
    assert!(md.contains("<caption>Quarterly totals</caption>"), "{md}");
    assert!(md.contains("<th rowspan=\"2\">Quarter</th>"), "{md}");
}

#[test]
fn legacy_layout_rows_preserve_story_and_navigation_links_as_markdown() {
    use pulldown_cmark::{Event, Options, Parser, Tag};

    let p = page(
        r#"<table border="0" cellpadding="0" cellspacing="0"><tr><td><a href="home">Home</a></td></tr>
        <tr></tr><tr><td><table><tr><td>1.</td><td><a href="story">Story</a></td></tr>
        <tr><td colspan="2"></td><td><a href="discussion">Discussion</a></td></tr>
        </table></td></tr><tr><td><a href="next">Next</a></td></tr></table>"#,
        "text/html",
        "https://example.com/",
    );
    let md = HtmlProcessor.process(&p, &Default::default()).markdown.raw;
    let links: Vec<_> = Parser::new_ext(&md, Options::ENABLE_TABLES)
        .filter_map(|event| match event {
            Event::Start(Tag::Link { dest_url, .. }) => Some(dest_url.into_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        links,
        [
            "https://example.com/home",
            "https://example.com/story",
            "https://example.com/discussion",
            "https://example.com/next"
        ],
        "{md}"
    );
}

#[test]
fn nested_borderless_discussions_convert_comments_without_html_tables() {
    let page = page(
        r#"<table border="0" cellpadding="0" cellspacing="0">
        <tr><td><h1>Project discussion</h1></td></tr>
        <tr><td><table border="0">
        <tr><td><table border="0"><tr><td><img src="/spacer.gif" width="1" height="1"></td>
        <td><a href="/vote"><span></span></a></td>
        <td><div><a href="/first-author">First author</a></div>
        <div><p>First comment.</p><blockquote>Important quoted text.</blockquote>
        <p><a href="/example">Example code</a></p></div></td></tr></table></td></tr>
        <tr><td><table border="0"><tr><td></td><td></td>
        <td><div><p>Second comment.</p></div></td></tr></table></td></tr>
        </table></td></tr></table>"#,
        "text/html",
        "https://example.com/",
    );
    let markdown = HtmlProcessor
        .process(&page, &Default::default())
        .markdown
        .raw;
    assert!(!markdown.contains("<table"), "{markdown}");
    assert!(markdown.contains("[First author](https://example.com/first-author)"));
    assert!(markdown.contains("[Example code](https://example.com/example)"));
    assert!(markdown.contains("> Important quoted text."));
    assert!(markdown.find("First comment.").unwrap() < markdown.find("Second comment.").unwrap());
}

#[test]
fn cleaned_document_omits_a_duplicate_header_toc_and_keeps_explicit_selection() {
    let outline = (1..=5)
        .map(|n| format!(r#"<li><a href="guide.html#part{n}">Outline {n}</a></li>"#))
        .collect::<String>();
    let html = format!(
        r#"<header><h1>API Guide</h1><ul id="outline">{outline}</ul>
        <ul><li><a href="/downloads">Download examples</a></li></ul></header>
        <details role="navigation"><summary>Table of contents</summary><ul>{outline}</ul></details>
        <main><article><h2 id="part1">Part 1</h2>
        <p>Complete API prose with an <a href="guide.html#part2">inline cross-reference</a>.</p>
        </article></main>"#
    );
    let p = page(&html, "text/html", "https://example.com/path/guide.html");
    let cleaned = HtmlProcessor.process(&p, &Default::default()).markdown.raw;
    assert!(!cleaned.contains("Outline 1"), "{cleaned}");
    assert!(cleaned.contains("Download examples"));
    assert!(
        cleaned.contains("[inline cross-reference](https://example.com/path/guide.html#part2)")
    );

    let different_label = page(
        &html.replacen("Outline 1", "Custom header label", 1),
        "text/html",
        "https://example.com/path/guide.html",
    );
    assert!(
        HtmlProcessor
            .process(&different_label, &Default::default())
            .markdown
            .raw
            .contains("Custom header label")
    );

    for config in [
        CrawlerRunConfig {
            css_selector: Some("#outline".into()),
            ..Default::default()
        },
        CrawlerRunConfig {
            markdown_source: crawl4rs_core::MarkdownSource::Raw,
            ..Default::default()
        },
    ] {
        assert!(
            HtmlProcessor
                .process(&p, &config)
                .markdown
                .raw
                .contains("Outline 1")
        );
    }
}

#[test]
fn definition_lists_preserve_renderable_links_and_nested_structure() {
    let p = page(
        include_str!("fixtures/definition-navigation.html"),
        "text/html",
        "https://developer.mozilla.org/en-US/docs/Web/JavaScript/Guide",
    );
    let out = HtmlProcessor.process(&p, &Default::default());
    let md = &out.markdown.raw;
    // GFM treats dl as an HTML block: Markdown links/lists inside it are literal.
    assert!(
        md.contains("<dt><code>Array</code> <strong>reference</strong></dt>"),
        "{md}"
    );
    assert!(md.contains("<ul>") && md.contains("<li><a href="), "{md}");
    assert!(
        md.contains(
            "https://developer.mozilla.org/en-US/docs/Web/Reference/Global_Objects/Array/map"
        ),
        "{md}"
    );
    assert!(md.contains("<code>map()</code></a>"), "{md}");
    assert!(
        md.contains("a=1&amp;b=2") && md.contains("Other <em>guide</em>"),
        "{md}"
    );
    assert_eq!(md.matches("<dl>").count(), 2, "{md}");
    assert!(
        !md.contains("[map()]") && !md.contains("&lt;code&gt;"),
        "{md}"
    );
    assert!(out.plain_text.contains("A new array."));
}

#[test]
fn definition_list_html_keeps_safe_attributes_only() {
    let out = HtmlProcessor.process(
        &page(
            "<dl onclick='bad()'><dt>Term</dt><dd><a href='javascript:bad()' onmouseover='bad()'>label</a><script>bad()</script><img src='/diagram.png' onerror='bad()'><p title='a &amp; b'>Description</p></dd></dl>",
            "text/html", "https://example.com/guide",
        ),
        &Default::default(),
    );
    assert!(!out.markdown.raw.contains("javascript:") && !out.markdown.raw.contains("bad()"));
    assert!(
        out.markdown
            .raw
            .contains("src=\"https://example.com/diagram.png\"")
    );
    assert!(out.markdown.raw.contains("title=\"a &amp; b\""));
    assert!(out.plain_text.contains("Description"));
}

#[test]
fn hidden_tracking_pixels_do_not_pollute_markdown_or_hide_real_image_candidates() {
    let out = HtmlProcessor.process(
        &page(
            "<main><p>Product description.</p><img width='1' height='1' style='display:none;visibility:hidden' src='/tracking'><img width='1' height='1' src='/visible-dot.png'><img width='1' height='1' hidden src='/placeholder' data-src='/cover.jpg'><img width='1' height='1' hidden src='/responsive-placeholder' srcset='/large.jpg 2x'><img width='1' height='1' hidden alt='Meaningful diagram' src='/diagram.svg'></main>",
            "text/html", "https://example.com/product",
        ),
        &Default::default(),
    );
    assert!(
        !out.markdown.raw.contains("https://example.com/tracking"),
        "{}",
        out.markdown.raw
    );
    for name in [
        "visible-dot.png",
        "placeholder",
        "responsive-placeholder",
        "diagram.svg",
    ] {
        assert!(
            out.markdown.raw.contains(name),
            "missing {name}: {}",
            out.markdown.raw
        );
    }
    // Retain acquisition/media inventory evidence; this only removes presentation noise.
    assert!(
        out.media
            .images
            .iter()
            .any(|i| i.src == "https://example.com/tracking")
    );
    assert!(
        out.media
            .images
            .iter()
            .any(|i| i.src == "https://example.com/cover.jpg")
    );
}

#[test]
fn script_only_documents_report_empty_extracted_content() {
    let out = HtmlProcessor.process(
        &page("<html><head><title>Interactive map</title><script>window.data = [1,2,3];</script></head><body><div id='map'></div><script src='/map.js'></script></body></html>", "text/html", "https://example.com/map"),
        &Default::default(),
    );
    assert!(out.plain_text.trim().is_empty() && out.markdown.raw.trim().is_empty());
    assert!(
        out.metadata
            .get("content_quality.warnings")
            .is_some_and(|s| s.contains("empty_extracted_content"))
    );
}
#[test]
fn html5_multilingual_structures_and_media() {
    let page = page(
        include_str!("fixtures/multilingual.html"),
        "text/html",
        "https://example.com/post",
    );
    let out = HtmlProcessor.process(&page, &CrawlerRunConfig::default());
    for text in [
        "中文没有空格",
        "日本語",
        "한국어",
        "ภาษาไทย",
        "مرحبا",
        "שלום",
        "é",
        "👨‍👩‍👧",
        "∳",
        "≂\u{338}",
        "&lt;",
    ] {
        assert!(
            out.plain_text.contains(text),
            "missing {text}: {}",
            out.plain_text
        );
    }
    assert_eq!(out.metadata["lang"], "zh-Hans");
    assert_eq!(out.metadata["canonical"], "https://example.com/docs/intro");
    assert!(out.metadata["json_ld"].contains("Article"));
    assert!(out.metadata["hreflang"].contains("ja/intro"));
    assert!(
        out.links
            .internal
            .iter()
            .any(|l| l.href == "https://example.com/a?q=1&b=2")
    );
    assert!(
        !out.links
            .external
            .iter()
            .chain(&out.links.internal)
            .any(|l| l.href.to_ascii_lowercase().starts_with("javascript:"))
    );
    assert!(out.markdown.raw.contains("rowspan=\"2\""));
    assert!(
        out.markdown.raw.contains("  let s = \"&lt; <T>\";"),
        "{}",
        out.markdown.raw
    );
    assert!(out.markdown.raw.contains("````rust"));
    for suffix in ["small.webp", "large.webp", "fallback.webp"] {
        assert!(
            out.media.images.iter().any(|i| i.src.ends_with(suffix)),
            "{suffix}: {:?}",
            out.media
        );
    }
    assert!(
        out.media
            .audios
            .iter()
            .any(|i| i.src.ends_with("voice.ogg"))
    );
    assert!(
        !out.media
            .videos
            .iter()
            .any(|i| i.src.ends_with("voice.ogg"))
    );
}
#[test]
fn native_markdown_and_plain_text_are_not_html() {
    let text =
        "# 标题\n\n正文 *强调* [链接](../next) ![图](img.png)\n\n```html\n<b>literal</b>\n```\n";
    let out = HtmlProcessor.process(
        &page(text, "text/markdown", "https://example.com/docs/a.md"),
        &Default::default(),
    );
    assert_eq!(out.markdown.raw, text);
    assert!(
        out.links
            .internal
            .iter()
            .any(|l| l.href == "https://example.com/next")
    );
    assert!(
        out.media
            .images
            .iter()
            .any(|i| i.src == "https://example.com/docs/img.png")
    );
    assert!(out.plain_text.contains("<b>literal</b>"));
    let cfg = CrawlerRunConfig {
        only_text: true,
        ..Default::default()
    };
    let out = HtmlProcessor.process(
        &page(
            "a # b *literal* `x*y`",
            "text/plain",
            "https://example.com/a",
        ),
        &cfg,
    );
    assert_eq!(out.markdown.raw, "a # b *literal* `x*y`");
    let out = HtmlProcessor.process(
        &page(
            "<script>alert(1)</script>\n\n[bad](javascript:alert(1))",
            "text/markdown",
            "https://example.com/a",
        ),
        &Default::default(),
    );
    assert!(!out.cleaned_html.contains("<script"));
    assert!(out.links.internal.is_empty() && out.links.external.is_empty());
}
#[test]
fn filters_keep_complete_blocks_and_report_empty_fallback() {
    let p = page("<main><p>短</p></main>", "text/html", "https://example.com");
    let mut cfg = CrawlerRunConfig {
        content_filter: ContentFilterKind::Pruning,
        word_count_threshold: 200,
        ..Default::default()
    };
    let out = HtmlProcessor.process(&p, &cfg);
    assert!(out.markdown.fit.contains("短"));
    assert!(out.metadata["content_quality.warnings"].contains("filter_empty_fallback"));
    cfg.content_filter = ContentFilterKind::Bm25;
    cfg.bm25_query = Some("不存在".into());
    assert!(HtmlProcessor.process(&p, &cfg).markdown.fit.is_empty());
    cfg.bm25_query = Some("中文".into());
    let p = page(
        "<main><section><p>中文正文测试</p><p>其他资料内容</p></section></main>",
        "text/html",
        "https://example.com",
    );
    let out = HtmlProcessor.process(&p, &cfg);
    assert!(out.markdown.fit.contains("中文正文测试"));
    assert!(!out.markdown.fit.contains("其他资料内容"));
    assert!(out.fit_html.contains("</section></main>"));
}
#[test]
fn only_text_preserves_literal_punctuation() {
    let cfg = CrawlerRunConfig {
        only_text: true,
        ..Default::default()
    };
    let out = HtmlProcessor.process(
        &page(
            "<p>C# 和 <code>a*b</code> 与 # 标签</p>",
            "text/html",
            "https://example.com",
        ),
        &cfg,
    );
    assert!(out.markdown.raw.contains("C#"));
    assert!(out.markdown.raw.contains("a*b"));
}

#[test]
fn markdown_code_whitespace_and_native_gfm_fit_are_preserved() {
    let code = "  a  \n\n\n\n  b\n";
    let html = format!("<pre><code class=\"language-text\">{code}</code></pre>");
    let out = HtmlProcessor.process(
        &page(&html, "text/html", "https://example.com"),
        &Default::default(),
    );
    assert!(out.markdown.raw.contains(code), "{:?}", out.markdown.raw);
    let input = "# Title\n\n- [x] Done\n\n| A | B |\n|---|---|\n| C | D |\n\n```rust\nfn main() {}\n```\n\n\"quotes\" -- stay literal\n";
    let out = HtmlProcessor.process(
        &page(input, "text/markdown", "https://example.com/a.md"),
        &Default::default(),
    );
    assert_eq!(out.markdown.raw, input);
    assert!(out.markdown.fit.contains("[x]"), "{}", out.markdown.fit);
    assert!(out.markdown.fit.contains("```rust"), "{}", out.markdown.fit);
    assert_eq!(out.tables.len(), 1);
    assert!(out.plain_text.contains("\"quotes\" -- stay literal"));
}

#[test]
fn excluded_selector_uses_dom_nodes_and_truncation_is_visible() {
    let cfg = CrawlerRunConfig {
        excluded_selector: Some(".remove".into()),
        ..Default::default()
    };
    let out = HtmlProcessor.process(
        &page(
            "<p>keep</p><p class=remove>remove &amp; entity</p>",
            "text/html",
            "https://example.com",
        ),
        &cfg,
    );
    assert!(!out.plain_text.contains("remove"));
    assert!(out.plain_text.contains("keep"));
    let html = format!("<p>{}</p>", "中文".repeat(60_000));
    let out = HtmlProcessor.process(
        &page(&html, "text/html", "https://example.com"),
        &Default::default(),
    );
    assert!(out.metadata["content_quality.warnings"].contains("truncated"));
    assert!(std::str::from_utf8(out.fit_html.as_bytes()).is_ok());
}

#[test]
fn math_raw_text_and_link_labels_keep_literal_characters() {
    let out = HtmlProcessor.process(
        &page(
            "<script type=\"math/tex\">a < b & c</script><p><a href=\"/x_(y)\">a * b [c]</a></p>",
            "text/html",
            "https://example.com",
        ),
        &Default::default(),
    );
    assert!(
        out.markdown.raw.contains("$a < b & c$"),
        "{}",
        out.markdown.raw
    );
    assert!(out.markdown.raw.contains("\\[c\\]"));
    assert!(out.links.internal.iter().any(|l| l.text == "a * b [c]"));
}

#[test]
fn generated_markdown_parses_into_expected_structures() {
    use pulldown_cmark::{Event, Parser, Tag};
    let html = "<h2>标题</h2><blockquote><p>引用</p></blockquote><ol><li>甲<ul><li>乙</li></ul></li></ol><table><tr><th>A</th><th>B</th></tr><tr><td>C</td><td>D</td></tr></table><pre><code class=\"language-rust\">  let s = \"[x](literal)\";\n\n\n</code></pre>";
    let out = HtmlProcessor.process(
        &page(html, "text/html", "https://example.com"),
        &Default::default(),
    );
    let events: Vec<_> = Parser::new_ext(&out.markdown.raw, markdown_options()).collect();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Start(Tag::Heading { .. })))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Start(Tag::BlockQuote(_))))
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::Start(Tag::List(_))))
            .count(),
        2
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Start(Tag::Table(_))))
    );
    assert!(
        events.iter().any(
            |e| matches!(e, Event::Text(t) if t.as_ref() == "  let s = \"[x](literal)\";\n\n\n")
        )
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::Start(Tag::Link { .. })))
    );
    assert!(out.markdown.references_markdown.is_empty());
}

#[test]
fn pruning_does_not_split_inline_text_in_a_leaf_container() {
    let cfg = CrawlerRunConfig {
        content_filter: ContentFilterKind::Pruning,
        word_count_threshold: 5,
        ..Default::default()
    };
    let p = page(
        "<main><div>中文<span>完整正文应当保留</span>结尾</div><p>另一个足够长的完整段落内容。</p></main>",
        "text/html",
        "https://example.com",
    );
    let out = HtmlProcessor.process(&p, &cfg);
    assert!(
        out.markdown.fit.contains("中文完整正文应当保留结尾"),
        "{}",
        out.markdown.fit
    );
}

#[test]
fn content_selection_preserves_document_context() {
    let input = r#"<html lang="zh-Hans"><head>
        <base href="/assets/">
        <title> 文档 &amp; 示例 </title>
        <meta property="og:title" content="分享标题">
        <link rel="canonical" href="article">
        <script type="application/ld+json">{"@type":"Article"}</script>
        </head><body><aside>外部噪声</aside>
        <main><p>正文 <a href="next">下一页</a></p><img src="photo.png" alt="photo"></main>
        </body></html>"#;
    for exclude in [false, true] {
        let mut cfg = CrawlerRunConfig::default();
        if exclude {
            cfg.excluded_selector = Some("head, aside".into());
        } else {
            cfg.css_selector = Some("main".into());
        }
        let out = HtmlProcessor.process(
            &page(input, "text/html", "https://example.com/redirected/page"),
            &cfg,
        );
        assert_eq!(out.metadata["title"], "文档 & 示例");
        assert_eq!(out.metadata["og:title"], "分享标题");
        assert_eq!(out.metadata["lang"], "zh-Hans");
        assert_eq!(
            out.metadata["canonical"],
            "https://example.com/assets/article"
        );
        assert!(out.metadata["json_ld"].contains("Article"));
        assert!(
            out.links
                .internal
                .iter()
                .any(|l| l.href == "https://example.com/assets/next")
        );
        assert!(
            out.media
                .images
                .iter()
                .any(|m| m.src == "https://example.com/assets/photo.png")
        );
        assert!(out.markdown.raw.contains("https://example.com/assets/next"));
        assert!(!out.plain_text.contains("外部噪声"));
        assert!(!out.plain_text.contains("Article"));
    }
}

#[test]
fn responsive_media_urls_keep_embedded_commas() {
    let out = HtmlProcessor.process(
        &page(
            r#"<picture><source srcset="data:image/png;base64,AAAA 1x, /img/large,wide.png 2x"><img src="/fallback.png" srcset="/small.png, /large.png 2x"></picture>"#,
            "text/html", "https://example.com/page",
        ), &Default::default(),
    );
    let urls: Vec<_> = out.media.images.iter().map(|m| m.src.as_str()).collect();
    assert!(
        urls.contains(&"https://example.com/img/large,wide.png"),
        "{urls:?}"
    );
    assert!(urls.contains(&"https://example.com/small.png"));
    assert!(urls.contains(&"https://example.com/large.png"));
    assert!(!urls.contains(&"https://example.com/AAAA"), "{urls:?}");
}

#[test]
fn selector_fallbacks_are_visible_without_losing_content() {
    for (selector, warning) in [
        (".missing", "css_selector_no_match_fallback"),
        ("[", "invalid_css_selector"),
    ] {
        let cfg = CrawlerRunConfig {
            css_selector: Some(selector.into()),
            excluded_selector: Some("[".into()),
            ..Default::default()
        };
        let out = HtmlProcessor.process(
            &page("<main>保留正文</main>", "text/html", "https://example.com"),
            &cfg,
        );
        assert!(out.plain_text.contains("保留正文"));
        assert!(out.metadata["content_quality.warnings"].contains(warning));
        assert!(out.metadata["content_quality.warnings"].contains("invalid_excluded_selector"));
    }
}
