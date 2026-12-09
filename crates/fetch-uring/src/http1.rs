use crate::MAX_INFORMATIONAL_RESPONSES;
use crawl4rs_core::MAX_BODY_BYTES;
use crawl4rs_html::{BodyOutput, BrotliDecoder, ZstdDecoder};
use crawl4rs_simd::{HttpVersion, find_header_end, harvest_urls, parse_response_head};
use flate2::write::{DeflateDecoder, MultiGzDecoder};

pub(crate) const HEAD_LIMIT: usize = 64 * 1024;
const CHUNK_LINE_LIMIT: usize = 8 * 1024;
const ENCODED_BODY_LIMIT: usize = 2 * MAX_BODY_BYTES;

#[derive(Debug)]
enum BodyMode {
    Unknown,
    Length(usize),
    Chunked,
    UntilEof,
}

enum ChunkState {
    Size,
    Data(usize),
    Delimiter,
    End,
}

enum Coding {
    Identity,
    Gzip(MultiGzDecoder<BodyOutput>),
    Deflate(DeflateDecoder<BodyOutput>),
    Deferred,
    Brotli(Box<BrotliDecoder>),
    Zstd(Box<ZstdDecoder>),
}

pub struct Http1 {
    raw: Vec<u8>,
    informational_responses: u8,
    pub parsed: bool,
    pub status: u16,
    pub version: HttpVersion,
    pub headers: Vec<(String, String)>,
    mode: BodyMode,
    got: usize,
    chunk_buf: Vec<u8>,
    chunk_state: ChunkState,
    coding: Coding,
    encoded: usize,
    emitted: usize,
    pub decoded: Vec<u8>,
    pub done: bool,
    pub truncated: bool,
    pub(crate) invalid_gzip: bool,
    pub early_links: Vec<String>,
    carry: Vec<u8>,
    prefetch: bool,
    head_only: bool,
    identity_body_limit: Option<usize>,
    pub(crate) allow_large_pdf: bool,
}

impl Http1 {
    pub fn new(prefetch: bool) -> Self {
        Self {
            raw: Vec::new(),
            informational_responses: 0,
            parsed: false,
            status: 0,
            version: HttpVersion::Other,
            headers: Vec::new(),
            mode: BodyMode::Unknown,
            got: 0,
            chunk_buf: Vec::new(),
            chunk_state: ChunkState::Size,
            coding: Coding::Identity,
            encoded: 0,
            emitted: 0,
            decoded: Vec::new(),
            done: false,
            truncated: false,
            invalid_gzip: false,
            early_links: Vec::new(),
            carry: Vec::new(),
            prefetch,
            head_only: false,
            identity_body_limit: None,
            allow_large_pdf: false,
        }
    }

    pub fn for_method(prefetch: bool, method: &str, identity_body_limit: Option<usize>) -> Self {
        let mut parser = Self::new(prefetch);
        parser.head_only = method.eq_ignore_ascii_case("HEAD");
        parser.identity_body_limit = identity_body_limit;
        parser
    }

    pub fn push(&mut self, mut data: &[u8]) {
        if self.done {
            return;
        }
        while !self.parsed {
            let take = data.len().min(HEAD_LIMIT - self.raw.len());
            // `\r\n\r\n` is four bytes, so a new delimiter can start at most
            // three bytes before the bytes just appended. An empty read still
            // scans the whole buffer, which is how a finished block is parsed
            // after an informational response is drained from the same chunk.
            let scan_from = if take == 0 {
                0
            } else {
                self.raw.len().saturating_sub(3)
            };
            self.raw.extend_from_slice(&data[..take]);
            if find_header_end(&self.raw[scan_from..]).is_none() {
                if self.raw.len() == HEAD_LIMIT {
                    self.reject_body();
                }
                return;
            }
            let Some(head) = parse_response_head(&self.raw) else {
                if self.raw.len() == HEAD_LIMIT {
                    self.reject_body();
                }
                return;
            };
            data = &data[take..];
            if (100..200).contains(&head.status) {
                if head.status == 101 || self.informational_responses == MAX_INFORMATIONAL_RESPONSES
                {
                    self.reject_body();
                    return;
                }
                self.informational_responses += 1;
                self.raw.drain(..head.total);
                continue;
            }
            self.status = head.status;
            self.version = head.version;
            self.headers = head.headers;
            let mut raw = std::mem::take(&mut self.raw);
            raw.extend_from_slice(data);
            self.parsed = true;
            self.choose_mode();
            self.push_body(&raw[head.total..]);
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

    pub(crate) fn needs_body_decode(&self) -> bool {
        matches!(self.coding, Coding::Deferred)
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
        !self.parsed && (self.truncated || crawl4rs_simd::find_header_end(&self.raw).is_some())
    }

    /// `Content-Length` or chunked framing ended before the body was finished.
    pub fn incomplete(&self) -> bool {
        if !self.parsed || self.done {
            return false;
        }
        match self.mode {
            BodyMode::Length(n) => self.got < n,
            BodyMode::Chunked => true,
            BodyMode::UntilEof | BodyMode::Unknown => false,
        }
    }

    fn choose_mode(&mut self) {
        if self.head_only || matches!(self.status, 204 | 304) {
            self.mode = BodyMode::Length(0);
            self.done = true;
            return;
        }
        if let Some(limit) = self.identity_body_limit {
            self.choose_identity_mode(limit);
            return;
        }
        let (encoding, stacked) = {
            let mut encodings = self.header_values("content-encoding");
            let encoding = encodings.next().unwrap_or("").trim().to_ascii_lowercase();
            let stacked = encoding.contains(',') || encodings.next().is_some();
            (encoding, stacked)
        };
        self.coding = match encoding.as_str() {
            _ if stacked => Coding::Deferred,
            "" | "identity" => Coding::Identity,
            "gzip" | "x-gzip" => Coding::Gzip(MultiGzDecoder::new(BodyOutput::default())),
            "deflate" if self.prefetch => {
                Coding::Deflate(DeflateDecoder::new(BodyOutput::default()))
            }
            "br" if self.prefetch => Coding::Brotli(Box::new(BrotliDecoder::new())),
            "zstd" if self.prefetch => Coding::Zstd(Box::new(ZstdDecoder::new())),
            _ => Coding::Deferred,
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

    fn choose_identity_mode(&mut self, limit: usize) {
        if !crawl4rs_core::identity_content_encoding(&self.headers) {
            self.reject_body();
            return;
        }
        let mode = {
            let mut lengths = self.header_values("content-length");
            let mut encodings = self.header_values("transfer-encoding");
            match (lengths.next(), encodings.next()) {
                (None, None) => Some(BodyMode::UntilEof),
                (None, Some(encoding))
                    if encoding.eq_ignore_ascii_case("chunked") && encodings.next().is_none() =>
                {
                    Some(BodyMode::Chunked)
                }
                (Some(length), None)
                    if length.bytes().all(|byte| byte.is_ascii_digit())
                        && lengths.next().is_none() =>
                {
                    length
                        .parse::<usize>()
                        .ok()
                        .filter(|&length| length <= limit)
                        .map(BodyMode::Length)
                }
                _ => None,
            }
        };
        let Some(mode) = mode else {
            self.reject_body();
            return;
        };
        self.done = matches!(mode, BodyMode::Length(0));
        self.mode = mode;
    }

    fn header_values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.headers
            .iter()
            .filter_map(move |(key, value)| (key == name).then_some(value.as_str()))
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
                if self.identity_body_limit.is_some() && take < data.len() {
                    self.reject_body();
                    return;
                }
                self.emit(&data[..take]);
                self.got += take;
                if self.got >= n && !self.done {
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
        let approved = self.identity_body_limit.is_some();
        while !self.done {
            match self.chunk_state {
                ChunkState::Size => {
                    let Some(pos) = find_crlf(&self.chunk_buf) else {
                        if self.chunk_buf.len() > CHUNK_LINE_LIMIT + 1 {
                            self.reject_body();
                        }
                        return;
                    };
                    if pos > CHUNK_LINE_LIMIT {
                        self.reject_body();
                        return;
                    }
                    let line = String::from_utf8_lossy(&self.chunk_buf[..pos]);
                    let size_text = if approved {
                        line.split_once(';').map_or(line.as_ref(), |(size, _)| {
                            size.trim_end_matches([' ', '\t'])
                        })
                    } else {
                        line.split(';').next().unwrap_or("").trim()
                    };
                    let size = usize::from_str_radix(size_text, 16);
                    if approved
                        && (!size_text.bytes().all(|byte| byte.is_ascii_hexdigit())
                            || size.is_err())
                    {
                        self.reject_body();
                        return;
                    }
                    let size = size.unwrap_or(0);
                    self.chunk_buf.drain(..pos + 2);
                    if self.exceeds_identity_body_limit(size) {
                        self.reject_body();
                        return;
                    }
                    if size == 0 && !approved {
                        self.finish_coding();
                        self.done = true;
                        return;
                    }
                    self.chunk_state = if size == 0 {
                        ChunkState::End
                    } else {
                        ChunkState::Data(size)
                    };
                }
                ChunkState::Data(size) => {
                    let take = self.chunk_buf.len().min(size);
                    if take == 0 {
                        return;
                    }
                    let mut buffered = std::mem::take(&mut self.chunk_buf);
                    self.emit(&buffered[..take]);
                    buffered.drain(..take);
                    self.chunk_buf = buffered;
                    self.chunk_state = if take == size {
                        ChunkState::Delimiter
                    } else {
                        ChunkState::Data(size - take)
                    };
                }
                ChunkState::Delimiter => {
                    if self.chunk_buf.len() < 2 {
                        return;
                    }
                    if approved && !self.chunk_buf.starts_with(b"\r\n") {
                        self.reject_body();
                        return;
                    }
                    self.chunk_buf.drain(..2);
                    self.chunk_state = ChunkState::Size;
                }
                ChunkState::End => {
                    // Approved responses require an empty trailer section.
                    // A trailer could change permission or framing metadata.
                    match self.chunk_buf.as_slice() {
                        b"" | b"\r" => return,
                        b"\r\n" => {
                            self.chunk_buf.clear();
                            self.done = true;
                        }
                        _ => self.reject_body(),
                    }
                }
            }
        }
    }

    fn emit(&mut self, plain: &[u8]) {
        if self.truncated {
            return;
        }
        if self.exceeds_identity_body_limit(plain.len()) {
            self.reject_body();
            return;
        }
        let remaining = ENCODED_BODY_LIMIT - self.encoded;
        let input_clipped = plain.len() > remaining;
        let plain = &plain[..plain.len().min(remaining)];
        self.encoded += plain.len();
        let mut invalid_gzip = false;
        match &mut self.coding {
            Coding::Identity | Coding::Deferred => self.decoded.extend_from_slice(plain),
            Coding::Gzip(dec) => {
                invalid_gzip = std::io::Write::write_all(dec, plain).is_err();
                let all = dec.get_ref().bytes();
                if all.len() > self.emitted {
                    self.decoded.extend_from_slice(&all[self.emitted..]);
                    self.emitted = all.len();
                }
            }
            Coding::Deflate(dec) => {
                let _ = std::io::Write::write_all(dec, plain);
                let all = dec.get_ref().bytes();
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
        if self.prefetch && !self.needs_body_decode() {
            let slice = &self.decoded[start..];
            self.early_links
                .extend(harvest_urls(slice, &mut self.carry));
        }
        self.clip();
        if input_clipped {
            self.truncated = true;
            self.done = true;
        }
        if invalid_gzip && !self.truncated {
            self.reject_gzip();
        }
    }

    fn exceeds_identity_body_limit(&self, incoming: usize) -> bool {
        self.identity_body_limit
            .is_some_and(|limit| incoming > limit.saturating_sub(self.decoded.len()))
    }

    fn reject_body(&mut self) {
        self.raw.clear();
        self.decoded.clear();
        self.chunk_buf.clear();
        self.truncated = true;
        self.done = true;
    }

    fn clip(&mut self) {
        if !self.needs_body_decode() && self.decoded.len() > MAX_BODY_BYTES {
            let limit = if self.allow_large_pdf
                && crate::permits_large_pdf(
                    self.status,
                    &self.headers,
                    self.decoded.iter().copied(),
                ) {
                crawl4rs_core::MAX_PDF_BODY_BYTES
            } else {
                MAX_BODY_BYTES
            };
            if self.decoded.len() > limit {
                self.decoded.truncate(limit);
                self.truncated = true;
                self.done = true;
            }
        }
    }

    fn reject_gzip(&mut self) {
        self.reject_body();
        self.invalid_gzip = true;
        self.early_links.clear();
    }

    fn finish_coding(&mut self) {
        let mut invalid_gzip = false;
        match &mut self.coding {
            Coding::Gzip(dec) => {
                invalid_gzip = self.encoded > 0 && dec.try_finish().is_err();
                let finished = dec.get_ref().bytes();
                self.decoded.extend_from_slice(&finished[self.emitted..]);
            }
            Coding::Deflate(dec) => {
                let _ = dec.try_finish();
                let finished = dec.get_ref().bytes();
                self.decoded.extend_from_slice(&finished[self.emitted..]);
            }
            Coding::Brotli(dec) => {
                let finished = std::mem::replace(&mut **dec, BrotliDecoder::new()).finish();
                if finished.len() > self.emitted {
                    self.decoded.extend_from_slice(&finished[self.emitted..]);
                }
            }
            Coding::Zstd(dec) => {
                let tail = dec.finish();
                self.decoded.extend_from_slice(&tail);
            }
            Coding::Identity | Coding::Deferred => {}
        }
        self.clip();
        if invalid_gzip && !self.truncated {
            self.reject_gzip();
            return;
        }
        if self.prefetch && !self.needs_body_decode() {
            self.early_links
                .extend(harvest_urls(&self.decoded, &mut self.carry));
        }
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
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: {ua}\r\nConnection: keep-alive\r\n"
    );
    if !extra
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("accept-encoding"))
    {
        req.push_str("Accept-Encoding: gzip, deflate, br, zstd\r\n");
    }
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
    fn informational_responses_leave_the_final_head_and_body_intact() {
        let mut http = Http1::new(false);
        http.push(b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n");
        http.push(b"\r\nHTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n");
        assert!(!http.parsed && !http.done);
        http.push(b"Content-Length: 2\r\n\r\nok");
        assert_eq!(http.status, 200);
        assert_eq!(http.headers, vec![("content-length".into(), "2".into())]);
        assert_eq!(http.decoded, b"ok");
        assert!(http.done && http.reusable());
    }

    #[test]
    fn one_byte_reads_match_a_single_push() {
        let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-Trace: abc\r\n\r\nhello";
        let once = push(response);
        let mut slow = Http1::new(false);
        for byte in response {
            slow.push(std::slice::from_ref(byte));
        }
        assert_eq!(slow.status, once.status);
        assert_eq!(slow.headers, once.headers);
        assert_eq!(slow.decoded, once.decoded);
        assert!(slow.done && slow.reusable());
    }

    #[test]
    fn header_delimiter_split_on_the_overlap_still_parses() {
        let mut http = Http1::new(false);
        http.push(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r");
        assert!(!http.parsed);
        http.push(b"\nX");
        assert_eq!(http.status, 200);
        assert_eq!(http.decoded, b"X");
        assert!(http.done);

        let mut early = Http1::new(false);
        let response = b"HTTP/1.1 103 Early Hints\r\nLink: </a.css>; rel=preload\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
        for byte in response {
            early.push(std::slice::from_ref(byte));
        }
        assert_eq!(early.status, 200);
        assert_eq!(early.decoded, b"ok");
        assert!(early.done && early.reusable());
    }

    #[test]
    fn invalid_header_block_stays_malformed_when_later_bytes_arrive() {
        let mut http = Http1::new(false);
        http.push(b"HTTP/1.1 200 OK\r\nNot-A-Header\r\n\r\n");
        assert!(http.malformed_head());
        assert!(!http.parsed);
        http.push(b"body-bytes");
        assert!(http.malformed_head() && !http.parsed);
        assert!(http.decoded.is_empty());
    }

    #[test]
    fn unfinished_header_still_stops_at_the_limit_when_reads_are_short() {
        let mut http = Http1::new(false);
        let block = [b'a'; 100];
        for _ in 0..(HEAD_LIMIT / block.len() + 2) {
            if http.done {
                break;
            }
            http.push(&block);
        }
        assert!(http.done && http.truncated && !http.reusable());
    }

    #[test]
    fn header_byte_scan_bench() {
        if std::env::var_os("CRAWL4RS_HEADER_BENCH").is_none() {
            return;
        }
        let mut head = b"HTTP/1.1 200 OK\r\n".to_vec();
        for i in 0..1500 {
            head.extend(format!("X-{i}: value\r\n").into_bytes());
        }
        head.extend(b"Content-Length: 0\r\n\r\n");
        let started = std::time::Instant::now();
        for end in 1..=head.len() {
            let _ = find_header_end(&head[..end]);
        }
        let full = started.elapsed();
        let started = std::time::Instant::now();
        let mut http = Http1::new(false);
        for byte in &head {
            http.push(std::slice::from_ref(byte));
        }
        let incremental = started.elapsed();
        assert_eq!(http.status, 200);
        eprintln!(
            "header bytes {} full-rescan {full:?} incremental-push {incremental:?}",
            head.len()
        );
    }

    #[test]
    fn chunked_response_survives_every_two_read_split() {
        let response = b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: text/plain\r\n\r\n2\r\nhe\r\n3\r\nllo\r\n0\r\n\r\n";
        for identity_limit in [None, Some(5)] {
            for split in 0..=response.len() {
                let mut parser = Http1::for_method(false, "GET", identity_limit);
                let (first, second) = response.split_at(split);
                parser.push(first);
                parser.push(second);
                assert_eq!(parser.status, 200, "split at {split}");
                assert_eq!(parser.header("content-type"), Some("text/plain"));
                assert_eq!(parser.decoded, b"hello", "split at {split}");
                assert!(
                    parser.done && !parser.truncated && parser.reusable(),
                    "split at {split}"
                );
            }
        }
    }

    #[test]
    fn informational_responses_are_bounded_and_cannot_upgrade() {
        let mut http = Http1::new(false);
        let hint = b"HTTP/1.1 103 Early Hints\r\n\r\n";
        http.push(&hint.repeat(MAX_INFORMATIONAL_RESPONSES.into()));
        assert!(!http.parsed && !http.done);
        http.push(hint);
        assert!(http.done && http.malformed_head() && !http.reusable());

        let upgrade = push(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n");
        assert!(upgrade.done && upgrade.malformed_head() && !upgrade.reusable());
    }

    #[test]
    fn identity_budget_rejects_oversized_or_compressed_bodies_from_the_head() {
        for head in [
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n".as_slice(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Encoding: gzip\r\n\r\n",
        ] {
            let mut http = Http1::for_method(false, "GET", Some(4));
            http.push(head);
            assert!(http.done && http.truncated && !http.reusable());
            assert!(http.decoded.is_empty());
        }
    }

    #[test]
    fn identity_budget_covers_chunked_and_close_delimited_bodies() {
        let mut exact = Http1::for_method(false, "GET", Some(4));
        exact.push(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\n1234\r\n0\r\n\r\n");
        assert!(exact.done && !exact.truncated);
        assert_eq!(exact.decoded, b"1234");

        let mut chunked = Http1::for_method(false, "GET", Some(4));
        chunked.push(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n12\r\n3\r\n");
        assert!(chunked.done && chunked.truncated && !chunked.reusable());
        assert!(chunked.decoded.is_empty());

        let mut until_eof = Http1::for_method(false, "GET", Some(4));
        until_eof.push(b"HTTP/1.1 200 OK\r\n\r\n1234");
        assert!(!until_eof.done);
        until_eof.push(b"5");
        assert!(until_eof.done && until_eof.truncated);
        assert!(until_eof.decoded.is_empty());
    }

    #[test]
    fn approved_chunks_require_an_empty_trailer_section_and_final_crlf() {
        let head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
        let mut http = Http1::for_method(false, "GET", Some(4));
        http.push(head);
        http.push(b"2;token=value\r\n{}\r\n0\r\n");
        assert!(http.incomplete() && !http.done);
        http.push(b"\r");
        assert!(http.incomplete() && !http.done);
        http.push(b"\n");
        assert!(http.done && !http.incomplete() && http.reusable());
        assert_eq!(http.decoded, b"{}");

        for body in [
            b"2\r\n{}XX0\r\n\r\n".as_slice(),
            b"2\r\n{}\r\n+0\r\n\r\n",
            b"2\r\n{}\r\n0\r\nTDM-Reservation: 1\r\n\r\n",
        ] {
            let mut http = Http1::for_method(false, "GET", Some(4));
            http.push(head);
            http.push(body);
            assert!(http.done && http.truncated && !http.reusable());
            assert!(http.decoded.is_empty());
        }
    }

    #[test]
    fn approved_http1_rejects_ambiguous_body_framing() {
        for response in [
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n"
                .as_slice(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 3\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: +2\r\n\r\n{}",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}extra",
        ] {
            let mut http = Http1::for_method(false, "GET", Some(4));
            http.push(response);
            assert!(http.done && http.truncated && !http.reusable());
            assert!(http.decoded.is_empty());
        }
    }

    #[test]
    fn approved_http1_bounds_unfinished_header_and_chunk_lines() {
        let mut headers = Http1::for_method(false, "GET", Some(4));
        headers.push(&vec![b'a'; HEAD_LIMIT]);
        assert!(headers.done && headers.truncated && !headers.reusable());

        let mut chunked = Http1::for_method(false, "GET", Some(4));
        chunked.push(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n");
        chunked.push(&vec![b'a'; CHUNK_LINE_LIMIT + 2]);
        assert!(chunked.done && chunked.truncated && !chunked.reusable());
    }

    #[test]
    fn a_large_chunk_is_consumed_incrementally_and_capped() {
        let mut response = Http1::new(false);
        response.push(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1000000\r\n");
        let block = [b'x'; 8192];
        response.push(&block);
        assert_eq!(response.decoded.len(), block.len());
        assert!(response.chunk_buf.is_empty());
        for _ in 0..MAX_BODY_BYTES / block.len() {
            response.push(&block);
        }
        assert_eq!(response.decoded.len(), MAX_BODY_BYTES);
        assert!(response.done && response.truncated && !response.reusable());
    }

    #[test]
    fn a_compressed_response_cannot_exceed_the_decoded_body_limit() {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut encoder, &vec![b'x'; MAX_BODY_BYTES + 4096]).unwrap();
        let compressed = encoder.finish().unwrap();
        let mut response = Http1::new(false);
        response.push(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
                compressed.len()
            )
            .as_bytes(),
        );
        response.push(&compressed);
        assert_eq!(response.decoded.len(), MAX_BODY_BYTES);
        assert!(response.done && response.truncated && !response.reusable());
        let Coding::Gzip(decoder) = &response.coding else {
            unreachable!()
        };
        assert_eq!(decoder.get_ref().bytes().len(), MAX_BODY_BYTES + 1);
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

        let identity = build_request(
            &url,
            "ua",
            &[("accept-encoding".into(), "identity".into())],
            "GET",
            b"",
        );
        let identity = String::from_utf8(identity).unwrap().to_ascii_lowercase();
        assert!(identity.contains("accept-encoding: identity\r\n"));
        assert_eq!(identity.matches("accept-encoding:").count(), 1);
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
