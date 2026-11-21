use crawl4rs_core::MAX_BODY_BYTES;
use crawl4rs_html::{BrotliDecoder, ZstdDecoder};
use crawl4rs_simd::{HttpVersion, harvest_urls, parse_response_head};
use flate2::write::{DeflateDecoder, GzDecoder};

#[derive(Debug)]
enum BodyMode {
    Unknown,
    Length(usize),
    Chunked,
    UntilEof,
}

enum Coding {
    Identity,
    Gzip(GzDecoder<Vec<u8>>),
    Deflate(DeflateDecoder<Vec<u8>>),
    Brotli(BrotliDecoder),
    Zstd(ZstdDecoder),
}

pub struct Http1 {
    raw: Vec<u8>,
    pub parsed: bool,
    pub status: u16,
    pub version: HttpVersion,
    pub headers: Vec<(String, String)>,
    mode: BodyMode,
    got: usize,
    chunk_buf: Vec<u8>,
    chunk_need: Option<usize>,
    chunk_reading_crlf: bool,
    chunk_done: bool,
    coding: Coding,
    emitted: usize,
    pub decoded: Vec<u8>,
    pub done: bool,
    pub truncated: bool,
    pub early_links: Vec<String>,
    carry: Vec<u8>,
    prefetch: bool,
    head_only: bool,
}

impl Http1 {
    pub fn new(prefetch: bool) -> Self {
        Self {
            raw: Vec::new(),
            parsed: false,
            status: 0,
            version: HttpVersion::Other,
            headers: Vec::new(),
            mode: BodyMode::Unknown,
            got: 0,
            chunk_buf: Vec::new(),
            chunk_need: None,
            chunk_reading_crlf: false,
            chunk_done: false,
            coding: Coding::Identity,
            emitted: 0,
            decoded: Vec::new(),
            done: false,
            truncated: false,
            early_links: Vec::new(),
            carry: Vec::new(),
            prefetch,
            head_only: false,
        }
    }

    pub fn for_method(prefetch: bool, method: &str) -> Self {
        let mut parser = Self::new(prefetch);
        parser.head_only = method.eq_ignore_ascii_case("HEAD");
        parser
    }

    pub fn push(&mut self, data: &[u8]) {
        if self.done {
            return;
        }
        if !self.parsed {
            self.raw.extend_from_slice(data);
            let Some(head) = parse_response_head(&self.raw) else {
                return;
            };
            self.status = head.status;
            self.version = head.version;
            self.headers = head.headers;
            let rest = self.raw[head.total..].to_vec();
            self.raw.clear();
            self.parsed = true;
            self.choose_mode();
            self.push_body(&rest);
            return;
        }
        self.push_body(data);
    }

    /// HTTP/1.1 stays open unless the peer sent `Connection: close`.
    /// HTTP/1.0 stays open only when the peer sent `Connection: keep-alive`.
    /// A body that runs until EOF has already consumed the connection.
    pub fn reusable(&self) -> bool {
        if self.truncated || !self.parsed || matches!(self.mode, BodyMode::UntilEof) {
            return false;
        }
        connection_reusable(self.version, &self.headers)
    }

    pub fn eof(&mut self) {
        if self.done {
            return;
        }
        if matches!(self.mode, BodyMode::UntilEof) || !self.parsed {
            self.finish_coding();
            self.done = self.parsed;
        }
    }

    /// A complete header block was received but could not be parsed.
    pub(crate) fn malformed_head(&self) -> bool {
        !self.parsed && crawl4rs_simd::find_header_end(&self.raw).is_some()
    }

    /// `Content-Length` or chunked framing ended before the body was finished.
    pub fn incomplete(&self) -> bool {
        if !self.parsed || self.done {
            return false;
        }
        match self.mode {
            BodyMode::Length(n) => self.got < n,
            BodyMode::Chunked => !self.chunk_done,
            BodyMode::UntilEof | BodyMode::Unknown => false,
        }
    }

    fn choose_mode(&mut self) {
        if self.head_only || matches!(self.status, 204 | 304) {
            self.mode = BodyMode::Length(0);
            self.done = true;
            return;
        }
        let encoding = self
            .header("content-encoding")
            .unwrap_or("")
            .to_ascii_lowercase();
        self.coding = if encoding.contains("gzip") {
            Coding::Gzip(GzDecoder::new(Vec::new()))
        } else if encoding.contains("deflate") {
            Coding::Deflate(DeflateDecoder::new(Vec::new()))
        } else if encoding.contains("br") {
            Coding::Brotli(BrotliDecoder::new())
        } else if encoding.contains("zstd") {
            Coding::Zstd(ZstdDecoder::new())
        } else {
            Coding::Identity
        };
        let te = self
            .header("transfer-encoding")
            .unwrap_or("")
            .to_ascii_lowercase();
        if te.contains("chunked") {
            self.mode = BodyMode::Chunked;
            return;
        }
        if let Some(len) = self.header("content-length").and_then(|v| v.parse().ok()) {
            self.mode = BodyMode::Length(len);
            if len == 0 {
                self.finish_coding();
                self.done = true;
            }
            return;
        }
        self.mode = BodyMode::UntilEof;
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn push_body(&mut self, data: &[u8]) {
        if data.is_empty() || self.done {
            return;
        }
        match self.mode {
            BodyMode::Length(n) => {
                let room = n.saturating_sub(self.got);
                let take = room.min(data.len());
                self.emit(&data[..take]);
                self.got += take;
                if self.got >= n {
                    self.finish_coding();
                    self.done = true;
                }
            }
            BodyMode::Chunked => self.push_chunked(data),
            BodyMode::UntilEof => self.emit(data),
            BodyMode::Unknown => {}
        }
        if self.prefetch && !self.early_links.is_empty() && !self.decoded.is_empty() {
            self.done = true;
        }
    }

    fn push_chunked(&mut self, data: &[u8]) {
        self.chunk_buf.extend_from_slice(data);
        loop {
            if self.chunk_done {
                self.finish_coding();
                self.done = true;
                return;
            }
            if self.chunk_reading_crlf {
                if self.chunk_buf.len() < 2 {
                    return;
                }
                self.chunk_buf.drain(..2);
                self.chunk_reading_crlf = false;
                continue;
            }
            if let Some(need) = self.chunk_need {
                if self.chunk_buf.len() < need {
                    return;
                }
                let piece = self.chunk_buf.drain(..need).collect::<Vec<_>>();
                self.chunk_need = None;
                self.chunk_reading_crlf = true;
                if need == 0 {
                    self.chunk_done = true;
                } else {
                    self.emit(&piece);
                }
                continue;
            }
            let Some(pos) = find_crlf(&self.chunk_buf) else {
                return;
            };
            let line = self.chunk_buf[..pos].to_vec();
            self.chunk_buf.drain(..pos + 2);
            let line = String::from_utf8_lossy(&line);
            let size_txt = line.split(';').next().unwrap_or("0").trim();
            let size = usize::from_str_radix(size_txt, 16).unwrap_or(0);
            if size == 0 {
                self.chunk_done = true;
                self.finish_coding();
                self.done = true;
                return;
            }
            self.chunk_need = Some(size);
        }
    }

    fn emit(&mut self, plain: &[u8]) {
        if self.truncated {
            return;
        }
        match &mut self.coding {
            Coding::Identity => self.decoded.extend_from_slice(plain),
            Coding::Gzip(dec) => {
                let _ = std::io::Write::write_all(dec, plain);
                let all = dec.get_ref();
                if all.len() > self.emitted {
                    self.decoded.extend_from_slice(&all[self.emitted..]);
                    self.emitted = all.len();
                }
            }
            Coding::Deflate(dec) => {
                let _ = std::io::Write::write_all(dec, plain);
                let all = dec.get_ref();
                if all.len() > self.emitted {
                    self.decoded.extend_from_slice(&all[self.emitted..]);
                    self.emitted = all.len();
                }
            }
            Coding::Brotli(dec) => {
                dec.write(plain);
                let all = dec.output();
                if all.len() > self.emitted {
                    self.decoded.extend_from_slice(&all[self.emitted..]);
                    self.emitted = all.len();
                }
            }
            Coding::Zstd(dec) => {
                let produced = dec.write(plain);
                self.decoded.extend_from_slice(&produced);
            }
        }
        let start = self
            .decoded
            .len()
            .saturating_sub(plain.len().saturating_add(64));
        if self.prefetch {
            let slice = &self.decoded[start..];
            self.early_links
                .extend(harvest_urls(slice, &mut self.carry));
        }
        self.clip();
    }

    fn clip(&mut self) {
        if self.decoded.len() > MAX_BODY_BYTES {
            self.decoded.truncate(MAX_BODY_BYTES);
            self.truncated = true;
            self.done = true;
        }
    }

    fn finish_coding(&mut self) {
        match &mut self.coding {
            Coding::Gzip(dec) => {
                if let Ok(finished) = std::mem::replace(dec, GzDecoder::new(Vec::new())).finish() {
                    if finished.len() > self.emitted {
                        self.decoded.extend_from_slice(&finished[self.emitted..]);
                    }
                }
            }
            Coding::Deflate(dec) => {
                if let Ok(finished) =
                    std::mem::replace(dec, DeflateDecoder::new(Vec::new())).finish()
                {
                    if finished.len() > self.emitted {
                        self.decoded.extend_from_slice(&finished[self.emitted..]);
                    }
                }
            }
            Coding::Brotli(dec) => {
                let finished = std::mem::replace(dec, BrotliDecoder::new()).finish();
                if finished.len() > self.emitted {
                    self.decoded.extend_from_slice(&finished[self.emitted..]);
                }
            }
            Coding::Zstd(dec) => {
                let tail = dec.finish();
                self.decoded.extend_from_slice(&tail);
            }
            Coding::Identity => {}
        }
        if self.prefetch {
            self.early_links
                .extend(harvest_urls(&self.decoded, &mut self.carry));
        }
        self.clip();
    }
}

fn connection_reusable(version: HttpVersion, headers: &[(String, String)]) -> bool {
    let mut keep = false;
    let mut close = false;
    if let Some(value) = headers
        .iter()
        .find(|(name, _)| name == "connection")
        .map(|(_, value)| value)
    {
        for part in value.split(',') {
            let part = part.trim();
            if part.eq_ignore_ascii_case("close") {
                close = true;
            } else if part.eq_ignore_ascii_case("keep-alive") {
                keep = true;
            }
        }
    }
    match version {
        HttpVersion::Http10 => keep && !close,
        HttpVersion::Http11 => !close,
        HttpVersion::Other => false,
    }
}

fn push_document_headers(req: &mut String, extra: &[(String, String)]) {
    for (name, value) in crawl4rs_core::document_request_headers(extra) {
        let wire = match name {
            "accept" => "Accept",
            "accept-language" => "Accept-Language",
            "upgrade-insecure-requests" => "Upgrade-Insecure-Requests",
            other => other,
        };
        req.push_str(wire);
        req.push_str(": ");
        req.push_str(value);
        req.push_str("\r\n");
    }
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

pub fn build_request(
    url: &url::Url,
    ua: &str,
    extra: &[(String, String)],
    method: &str,
    body: &[u8],
) -> Vec<u8> {
    let mut path = url.path().to_string();
    if path.is_empty() {
        path = "/".into();
    }
    if let Some(q) = url.query() {
        path.push('?');
        path.push_str(q);
    }
    let host = match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        _ => String::new(),
    };
    let method = if method.is_empty() { "GET" } else { method };
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: {ua}\r\nAccept-Encoding: gzip, deflate, br, zstd\r\nConnection: keep-alive\r\n"
    );
    push_document_headers(&mut req, extra);
    if !body.is_empty() {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    for (k, v) in extra {
        req.push_str(k);
        req.push_str(": ");
        req.push_str(v);
        req.push_str("\r\n");
    }
    req.push_str("\r\n");
    let mut bytes = req.into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push(raw: &[u8]) -> Http1 {
        let mut http = Http1::new(false);
        http.push(raw);
        http
    }

    #[test]
    fn short_content_length_stays_incomplete() {
        let mut http = Http1::new(false);
        http.push(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc");
        assert!(!http.done);
        assert!(http.incomplete());
        http.eof();
        assert!(http.incomplete());
        assert!(!http.done);
    }

    #[test]
    fn full_content_length_is_complete() {
        let http = push(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        assert!(http.done);
        assert!(!http.incomplete());
    }

    #[test]
    fn http11_without_connection_is_reusable() {
        let http = push(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        assert!(http.done);
        assert!(http.reusable());
        assert_eq!(http.version, HttpVersion::Http11);
    }

    #[test]
    fn http11_close_is_not_reusable() {
        let http = push(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
        assert!(!http.reusable());
    }

    #[test]
    fn http10_defaults_to_close() {
        let http = push(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok");
        assert_eq!(http.version, HttpVersion::Http10);
        assert!(!http.reusable());
    }

    #[test]
    fn request_asks_for_html_unless_the_caller_set_accept() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let raw = build_request(&url, "ua", &[], "GET", b"");
        let text = String::from_utf8(raw).unwrap();
        assert!(text.contains(
            "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8\r\n"
        ));
        assert!(text.contains("Accept-Language: en-US,en;q=0.5\r\n"));
        assert!(text.contains("Upgrade-Insecure-Requests: 1\r\n"));
        let custom = build_request(
            &url,
            "ua",
            &[("Accept".into(), "application/json".into())],
            "GET",
            b"",
        );
        let text = String::from_utf8(custom).unwrap();
        assert!(text.contains("Accept: application/json\r\n"));
        assert!(!text.contains("text/html,application/xhtml+xml"));
        assert!(text.contains("Accept-Language: en-US,en;q=0.5\r\n"));
    }

    #[test]
    fn http10_keep_alive_is_reusable() {
        let http =
            push(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok");
        assert!(http.reusable());
        assert_eq!(http.decoded, b"ok");
    }
}
