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
                    out.push(tok);
                    i = next;
                    continue;
                }
            }
            // Literal '<'.
            let next = memchr::memchr(b'<', &bytes[i + 1..]).map(|p| i + 1 + p).unwrap_or(bytes.len());
            out.push(Tok::Text(&html[i..next]));
            i = next;
            continue;
        }
        let next = memchr::memchr(b'<', &bytes[i..]).map(|p| i + p).unwrap_or(bytes.len());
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
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-' || bytes[i] == b':') {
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
        assert!(matches!(toks[2], Tok::Start { name: "br", self_closing: true, .. }));
        assert!(matches!(toks[3], Tok::End { name: "p" }));
    }

    #[test]
    fn skips_doctype_and_processing_instruction() {
        let toks = tokenize("<!DOCTYPE html><?xml version=\"1.0\"?><p>Hi</p>");
        assert!(toks.iter().all(|tok| !matches!(tok, Tok::Text(text) if text.contains("<!"))));
        assert!(matches!(toks[0], Tok::Start { name: "p", .. }));
        assert!(matches!(toks[1], Tok::Text("Hi")));
    }
}
