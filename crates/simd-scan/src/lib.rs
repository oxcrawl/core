//! Byte scans that sit on the same core as an io_uring completion.
//!
//! HTML tokenization stays scalar. These routines only find special bytes and
//! run wide arithmetic. Each routine has a scalar twin so tests can prove they match.

mod arch;

pub use arch::{Isa, dot_f32, isa};

/// Stable content hash for cache keys and head fingerprints.
pub fn xxh3(data: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(data)
}

/// Index of the `\r\n\r\n` that ends an HTTP/1.1 header block.
pub fn find_header_end(buf: &[u8]) -> Option<usize> {
    if buf.len() >= 64 && arch::avx2_available() {
        // SAFETY: AVX2 support was checked on this CPU.
        unsafe { arch::find_header_end_avx2(buf) }
    } else {
        find_header_end_scalar(buf)
    }
}

pub fn find_header_end_scalar(buf: &[u8]) -> Option<usize> {
    memchr::memmem::find(buf, b"\r\n\r\n")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpVersion {
    Http10,
    Http11,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedHeaders {
    pub status: u16,
    pub version: HttpVersion,
    pub headers: Vec<(String, String)>,
    /// Bytes consumed, including the blank line.
    pub total: usize,
}

pub fn parse_response_head(buf: &[u8]) -> Option<ParsedHeaders> {
    let end = find_header_end(buf)?;
    let head = &buf[..end];
    let total = end + 4;
    let mut lines = head.split(|&b| b == b'\n');
    let status_line = lines.next()?;
    let status_line = status_line.strip_suffix(b"\r").unwrap_or(status_line);
    let (version, status) = parse_status(status_line)?;
    let mut headers = Vec::new();
    for line in lines {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            continue;
        }
        let colon = memchr::memchr(b':', line)?;
        let name = String::from_utf8_lossy(&line[..colon])
            .trim()
            .to_ascii_lowercase();
        let value = String::from_utf8_lossy(&line[colon + 1..])
            .trim()
            .to_string();
        headers.push((name, value));
    }
    Some(ParsedHeaders {
        status,
        version,
        headers,
        total,
    })
}

fn parse_status(line: &[u8]) -> Option<(HttpVersion, u16)> {
    // HTTP/1.1 200 OK
    let mut parts = line.split(|b| *b == b' ');
    let version = match parts.next()? {
        b"HTTP/1.0" => HttpVersion::Http10,
        b"HTTP/1.1" => HttpVersion::Http11,
        _ => HttpVersion::Other,
    };
    let code = parts.next()?;
    let status = std::str::from_utf8(code).ok()?.parse().ok()?;
    Some((version, status))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteSpan {
    pub start: usize,
    pub end: usize,
    pub kind: SpanKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    Text,
    Tag,
}

/// Split HTML into tag spans and text spans by locating `<`.
pub fn classify_html(buf: &[u8]) -> Vec<ByteSpan> {
    let marks = if buf.len() >= 64 && arch::avx2_available() {
        // SAFETY: AVX2 support was checked on this CPU.
        unsafe { arch::find_lt_avx2(buf) }
    } else {
        find_lt_scalar(buf)
    };
    spans_from_marks(buf, &marks)
}

pub fn find_lt_scalar(buf: &[u8]) -> Vec<usize> {
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(pos) = memchr::memchr(b'<', &buf[i..]) {
        out.push(i + pos);
        i += pos + 1;
    }
    out
}

fn spans_from_marks(buf: &[u8], marks: &[usize]) -> Vec<ByteSpan> {
    let mut spans = Vec::with_capacity(marks.len() * 2 + 1);
    let mut cursor = 0usize;
    for &start in marks {
        if start > cursor {
            spans.push(ByteSpan {
                start: cursor,
                end: start,
                kind: SpanKind::Text,
            });
        }
        let mut end = start + 1;
        while end < buf.len() && buf[end] != b'>' {
            end += 1;
        }
        if end < buf.len() {
            end += 1;
        }
        spans.push(ByteSpan {
            start,
            end,
            kind: SpanKind::Tag,
        });
        cursor = end;
    }
    if cursor < buf.len() {
        spans.push(ByteSpan {
            start: cursor,
            end: buf.len(),
            kind: SpanKind::Text,
        });
    }
    spans
}

/// Harvest `href` / `src` values. `carry` keeps a short tail so a match can cross chunks.
pub fn harvest_urls(chunk: &[u8], carry: &mut Vec<u8>) -> Vec<String> {
    carry.extend_from_slice(chunk);
    let mut found = Vec::new();
    let data = carry.as_slice();
    let mut i = 0;
    while i < data.len() {
        let rest = &data[i..];
        let href = memchr::memmem::find(rest, b"href");
        let src = memchr::memmem::find(rest, b"src");
        let next = match (href, src) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let Some(rel) = next else { break };
        let abs = i + rel;
        if let Some((value, consumed)) = read_attr_value(&data[abs..]) {
            if !value.is_empty() && !value.starts_with('#') {
                found.push(value);
            }
            i = abs + consumed;
        } else {
            break;
        }
    }
    // Keep the last 16 bytes so a split attribute survives the next chunk.
    let keep = carry.len().saturating_sub(16);
    carry.drain(..keep);
    found
}

fn read_attr_value(window: &[u8]) -> Option<(String, usize)> {
    let eq = memchr::memchr(b'=', window)?;
    let mut i = eq + 1;
    while i < window.len() && window[i].is_ascii_whitespace() {
        i += 1;
    }
    if i >= window.len() {
        return None;
    }
    let quote = window[i];
    if quote == b'"' || quote == b'\'' {
        let start = i + 1;
        let end = memchr::memchr(quote, &window[start..])?;
        let value = String::from_utf8_lossy(&window[start..start + end]).into_owned();
        Some((value, start + end + 1))
    } else {
        let start = i;
        while i < window.len() && !window[i].is_ascii_whitespace() && window[i] != b'>' {
            i += 1;
        }
        let value = String::from_utf8_lossy(&window[start..i]).into_owned();
        Some((value, i))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_end_matches_scalar() {
        let buf = b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nX-A: 1\r\n\r\n<body>";
        assert_eq!(find_header_end(buf), find_header_end_scalar(buf));
        let parsed = parse_response_head(buf).unwrap();
        assert_eq!(parsed.status, 200);
        assert_eq!(parsed.version, HttpVersion::Http11);
        assert_eq!(parsed.headers[0].0, "content-type");
        assert!(buf[parsed.total..].starts_with(b"<body>"));
    }

    #[test]
    fn http10_version_is_distinct() {
        let buf = b"HTTP/1.0 204 No Content\r\nConnection: keep-alive\r\n\r\n";
        let parsed = parse_response_head(buf).unwrap();
        assert_eq!(parsed.version, HttpVersion::Http10);
        assert_eq!(parsed.status, 204);
        assert_eq!(
            parsed.headers[0],
            ("connection".into(), "keep-alive".into())
        );
    }

    #[test]
    fn header_scan_matches_scalar_across_vector_boundaries_and_tails() {
        let mut buf = [b'a'; 132];
        for len in 60..=buf.len() {
            assert_eq!(find_header_end(&buf[..len]), None);
            for start in 0..=len - 4 {
                buf[start..start + 4].copy_from_slice(b"\r\n\r\n");
                assert_eq!(
                    find_header_end(&buf[..len]),
                    find_header_end_scalar(&buf[..len]),
                    "delimiter at {start}, buffer length {len}"
                );
                buf[start..start + 4].fill(b'a');
            }
            buf[len - 3..len].copy_from_slice(b"\r\n\r");
            assert_eq!(find_header_end(&buf[..len]), None);
            buf[len - 3..len].fill(b'a');
        }
    }

    #[test]
    fn classify_matches_scalar_marks() {
        let html =
            b"<html><body>Hello <a href=\"/x\">link</a><p>Another paragraph</p></body></html>";
        let marks = if arch::avx2_available() {
            // SAFETY: AVX2 support was checked on this CPU.
            unsafe { arch::find_lt_avx2(html) }
        } else {
            find_lt_scalar(html)
        };
        assert_eq!(marks, find_lt_scalar(html));
        let spans = classify_html(html);
        assert!(spans.iter().any(|s| s.kind == SpanKind::Tag));
        let text: Vec<_> = spans
            .iter()
            .filter(|s| s.kind == SpanKind::Text)
            .map(|s| &html[s.start..s.end])
            .collect();
        assert!(text.iter().any(|t| t.windows(5).any(|w| w == b"Hello")));
    }

    #[test]
    fn harvest_crosses_chunks() {
        let mut carry = Vec::new();
        assert!(harvest_urls(b"<a hr", &mut carry).is_empty());
        let found = harvest_urls(b"ef=\"/next\">", &mut carry);
        assert_eq!(found, vec!["/next".to_string()]);
    }

    #[test]
    fn dot_matches_scalar() {
        let a = [1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 0.5];
        let b = [0.5f32, 0.5, 0.5, 0.5, 1.0, 1.0, 1.0, 1.0, 2.0];
        let scalar: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        let wide = dot_f32(&a, &b);
        assert!((scalar - wide).abs() < 1e-5, "{scalar} vs {wide}");
    }
}
