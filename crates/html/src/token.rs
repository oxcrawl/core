#[derive(Debug, Clone)]
pub enum Tok<'a> {
    Start {
        name: &'a str,
        attrs: Vec<(&'a str, &'a str)>,
        self_closing: bool,
    },
    End {
        name: &'a str,
    },
    Text(&'a str),
}

pub fn tokenize(html: &str) -> Vec<Tok<'_>> {
    let bytes = html.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'<' {
            if bytes[i..].starts_with(b"<!--") {
                if let Some(end) = find_sub(bytes, i + 4, b"-->") {
                    i = end + 3;
                } else {
                    break;
                }
                continue;
            }
            // Declarations such as `<!doctype html>` and processing instructions are
            // not elements. Leaving them as text leaks the doctype into markdown.
            if matches!(bytes.get(i + 1), Some(b'!') | Some(b'?')) {
                let Some(end) = memchr::memchr(b'>', &bytes[i + 2..]) else {
                    break;
                };
                i = i + 2 + end + 1;
                continue;
            }
            if bytes.get(i + 1) == Some(&b'/') {
                let start = i + 2;
                let end = memchr::memchr(b'>', &bytes[start..]).map(|p| start + p);
                if let Some(end) = end {
                    let name = std::str::from_utf8(&bytes[start..end]).unwrap_or("");
                    let name = name.split_whitespace().next().unwrap_or("");
                    out.push(Tok::End { name });
                    i = end + 1;
                } else {
                    break;
                }
                continue;
            }
            if bytes.get(i + 1).is_some_and(|b| b.is_ascii_alphabetic()) {
                if let Some((tok, next)) = parse_start(html, i) {
                    let raw = match &tok {
                        Tok::Start {
                            name,
                            attrs,
                            self_closing: false,
                            ..
                        } if is_raw_text(name) => Some(script_region(name, attrs)),
                        Tok::Start {
                            name,
                            self_closing: false,
                            ..
                        } if name.eq_ignore_ascii_case("pre") => Some(RawRegion::Keep(*name)),
                        _ => None,
                    };
                    out.push(tok);
                    i = next;
                    if let Some(region) = raw {
                        let name = region.name();
                        // `<pre>` keeps its body as text. `Vec<String>` and
                        // `a < b` must not open a tag. Script and style bodies
                        // are dropped; they are not page content.
                        let Some((body_end, end)) = find_raw_bounds(bytes, i, name) else {
                            if region.keep_body() && i < html.len() {
                                out.push(Tok::Text(&html[i..]));
                                out.push(Tok::End { name });
                            }
                            break;
                        };
                        if region.keep_body() && body_end > i {
                            out.push(Tok::Text(&html[i..body_end]));
                        }
                        out.push(Tok::End { name });
                        i = end;
                    }
                    continue;
                }
            }
            // Literal '<'.
            let next = memchr::memchr(b'<', &bytes[i + 1..])
                .map(|p| i + 1 + p)
                .unwrap_or(bytes.len());
            out.push(Tok::Text(&html[i..next]));
            i = next;
            continue;
        }
        let next = memchr::memchr(b'<', &bytes[i..])
            .map(|p| i + p)
            .unwrap_or(bytes.len());
        if next > i {
            out.push(Tok::Text(&html[i..next]));
        }
        i = next;
    }
    out
}

fn parse_start(html: &str, start: usize) -> Option<(Tok<'_>, usize)> {
    let bytes = html.as_bytes();
    let mut i = start + 1;
    let name_start = i;
    while i < bytes.len()
        && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-' || bytes[i] == b':')
    {
        i += 1;
    }
    let name = &html[name_start..i];
    let mut attrs = Vec::new();
    let mut self_closing = false;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            return None;
        }
        if bytes[i] == b'>' {
            return Some((
                Tok::Start {
                    name,
                    attrs,
                    self_closing,
                },
                i + 1,
            ));
        }
        if bytes[i] == b'/' {
            self_closing = true;
            i += 1;
            continue;
        }
        let key_start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b'='
            && bytes[i] != b'>'
            && bytes[i] != b'/'
        {
            i += 1;
        }
        let key = &html[key_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i < bytes.len() && bytes[i] == b'=' {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i >= bytes.len() {
                return None;
            }
            let quote = bytes[i];
            if quote == b'"' || quote == b'\'' {
                let vstart = i + 1;
                let vend = memchr::memchr(quote, &bytes[vstart..])? + vstart;
                attrs.push((key, &html[vstart..vend]));
                i = vend + 1;
            } else {
                let vstart = i;
                while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'>' {
                    i += 1;
                }
                attrs.push((key, &html[vstart..i]));
            }
        } else if !key.is_empty() {
            attrs.push((key, ""));
        } else {
            i += 1;
        }
    }
}

#[derive(Copy, Clone)]
enum RawRegion<'a> {
    /// Script, style, and noscript. The body is not page text.
    Drop(&'a str),
    /// `<pre>`. The body is code and must survive as text.
    Keep(&'a str),
}

impl<'a> RawRegion<'a> {
    fn name(self) -> &'a str {
        match self {
            RawRegion::Drop(name) | RawRegion::Keep(name) => name,
        }
    }

    fn keep_body(self) -> bool {
        matches!(self, RawRegion::Keep(_))
    }
}

fn is_raw_text(name: &str) -> bool {
    name.eq_ignore_ascii_case("script")
        || name.eq_ignore_ascii_case("style")
        || name.eq_ignore_ascii_case("noscript")
}

fn script_region<'a>(name: &'a str, attrs: &[(&str, &str)]) -> RawRegion<'a> {
    if name.eq_ignore_ascii_case("script") && is_math_script(attrs) {
        RawRegion::Keep(name)
    } else {
        RawRegion::Drop(name)
    }
}

/// MathJax stores the formula in `<script type="math/tex">`. That body is the
/// TeX source, unlike a normal script.
pub(crate) fn is_math_script(attrs: &[(&str, &str)]) -> bool {
    attrs
        .iter()
        .any(|(key, value)| key.eq_ignore_ascii_case("type") && is_math_type(value))
}

pub(crate) fn is_math_type(value: &str) -> bool {
    let value = value.trim().to_ascii_lowercase();
    value == "math/tex"
        || value.starts_with("math/tex;")
        || value == "math/asciimath"
        || value.starts_with("math/asciimath;")
}

/// `(index of the closing tag, index after that tag's `>`)`.
fn find_raw_bounds(bytes: &[u8], from: usize, name: &str) -> Option<(usize, usize)> {
    let mut i = from;
    while let Some(rel) = memchr::memchr(b'<', &bytes[i..]) {
        i += rel;
        if bytes.get(i + 1) != Some(&b'/') {
            i += 1;
            continue;
        }
        let rest = &bytes[i + 2..];
        if rest.len() >= name.len() && rest[..name.len()].eq_ignore_ascii_case(name.as_bytes()) {
            let mut j = i + 2 + name.len();
            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'>' {
                return Some((i, j + 1));
            }
        }
        i += 1;
    }
    None
}

fn find_sub(hay: &[u8], from: usize, needle: &[u8]) -> Option<usize> {
    memchr::memmem::find(&hay[from..], needle).map(|p| from + p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_attrs_and_text() {
        let toks = tokenize("<p class=\"a\">Hi<br/></p>");
        assert!(matches!(toks[0], Tok::Start { name: "p", .. }));
        assert!(matches!(toks[1], Tok::Text("Hi")));
        assert!(matches!(
            toks[2],
            Tok::Start {
                name: "br",
                self_closing: true,
                ..
            }
        ));
        assert!(matches!(toks[3], Tok::End { name: "p" }));
    }

    #[test]
    fn script_and_style_bodies_are_not_markup() {
        let toks =
            tokenize("<p>a</p><script>if (a < b) { }</script><style>a < b {}</style><p>槟城</p>");
        let texts: Vec<&str> = toks
            .iter()
            .filter_map(|tok| match tok {
                Tok::Text(text) => Some(*text),
                _ => None,
            })
            .collect();
        assert!(texts.iter().any(|text| text.contains('槟')));
        assert!(texts.iter().all(|text| !text.contains("if (a")));
    }

    #[test]
    fn pre_body_is_text_and_does_not_swallow_the_page() {
        let toks = tokenize(
            "<p>前</p><pre><code class=\"language-rust\">let v: Vec<String> = vec![];</code></pre><p>后</p>",
        );
        let texts: Vec<&str> = toks
            .iter()
            .filter_map(|tok| match tok {
                Tok::Text(text) => Some(*text),
                _ => None,
            })
            .collect();
        assert!(texts.iter().any(|text| text.contains("Vec<String>")));
        assert!(texts.iter().any(|text| text.contains('后')));
        assert!(toks.iter().any(|tok| matches!(
            tok,
            Tok::Start { name, .. } if name.eq_ignore_ascii_case("pre")
        )));
    }

    #[test]
    fn math_script_keeps_tex_and_a_normal_script_does_not() {
        let toks = tokenize(
            "<p>前</p><script type=\"math/tex\">a<b</script><script>if (a < b)</script><p>后</p>",
        );
        let texts: Vec<&str> = toks
            .iter()
            .filter_map(|tok| match tok {
                Tok::Text(text) => Some(*text),
                _ => None,
            })
            .collect();
        assert!(texts.iter().any(|text| text.contains("a<b")));
        assert!(texts.iter().all(|text| !text.contains("if (a")));
        assert!(texts.iter().any(|text| text.contains('后')));
    }

    #[test]
    fn skips_doctype_and_processing_instruction() {
        let toks = tokenize("<!DOCTYPE html><?xml version=\"1.0\"?><p>Hi</p>");
        assert!(
            toks.iter()
                .all(|tok| !matches!(tok, Tok::Text(text) if text.contains("<!")))
        );
        assert!(matches!(toks[0], Tok::Start { name: "p", .. }));
        assert!(matches!(toks[1], Tok::Text("Hi")));
    }
}
