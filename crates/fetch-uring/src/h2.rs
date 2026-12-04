//! One HTTP/2 connection, driven by plaintext bytes.
//! The io_uring shard pushes socket bytes in and pulls frames out. No futures.
//! Streams share a response HPACK decoder. Requests use the static table.

use crate::MAX_INFORMATIONAL_RESPONSES;
use bytes::BytesMut;
use crawl4rs_core::MAX_BODY_BYTES;
use hpack::{Decoder, encoder::encode_integer_into};
use std::collections::HashMap;

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const END_STREAM: u8 = 0x1;
const ACK: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;
const WINDOW_STEP: usize = 32 * 1024;
const LOCAL_STREAM_CAP: usize = 8;
const MAX_FIELD_SECTION_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_FRAME_PAYLOAD: usize = 16 * 1024;

struct FieldSection {
    stream: u32,
    end_stream: bool,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy)]
enum ResponseReset {
    Protocol = 1,
    Cancel = 8,
}

impl ResponseReset {
    fn frame(self, stream: u32) -> Vec<u8> {
        frame(0x3, 0, stream, &(self as u32).to_be_bytes())
    }
}

struct StreamState {
    status: u16,
    informational_responses: u8,
    identity_body_limit: Option<usize>,
    allow_large_pdf: bool,
    expected_body_len: Option<usize>,
    body: Vec<u8>,
    headers: Vec<(String, String)>,
    headers_done: bool,
    stream_done: bool,
    stream_taken: usize,
    error: Option<String>,
    retryable: bool,
    truncated: bool,
}

impl StreamState {
    fn new(identity_body_limit: Option<usize>) -> Self {
        Self {
            status: 0,
            informational_responses: 0,
            identity_body_limit,
            allow_large_pdf: false,
            expected_body_len: None,
            body: Vec::new(),
            headers: Vec::new(),
            headers_done: false,
            stream_done: false,
            stream_taken: 0,
            error: None,
            retryable: false,
            truncated: false,
        }
    }

    fn reject_body(&mut self, reason: ResponseReset) {
        self.body.clear();
        self.truncated = true;
        self.stream_done = true;
        if matches!(reason, ResponseReset::Protocol) {
            self.error = Some("invalid http2 response framing".into());
        }
    }

    fn accept_informational(&mut self, status: u16, end_stream: bool) -> Result<(), ResponseReset> {
        if status == 101
            || end_stream
            || self.informational_responses == MAX_INFORMATIONAL_RESPONSES
        {
            return Err(ResponseReset::Protocol);
        }
        self.informational_responses += 1;
        Ok(())
    }

    fn approved_headers(
        &mut self,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
        end_stream: bool,
        limit: usize,
    ) -> Result<(), ResponseReset> {
        use ResponseReset::{Cancel, Protocol};

        if self.headers_done {
            if !end_stream || !fields.is_empty() {
                return Err(Protocol);
            }
            return self.finish_approved_body();
        }
        let (status_field, headers) = fields.split_first().ok_or(Protocol)?;
        if status_field.0 != b":status" {
            return Err(Protocol);
        }
        let status = http::StatusCode::from_bytes(&status_field.1).map_err(|_| Protocol)?;
        let mut lengths = headers
            .iter()
            .filter(|(name, _)| name == b"content-length")
            .map(|(_, value)| value);
        let length = lengths
            .next()
            .map(|value| {
                let value = std::str::from_utf8(value)
                    .map_err(|_| Protocol)?
                    .trim_matches([' ', '\t']);
                if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(Protocol);
                }
                value.parse::<u64>().map_err(|_| Protocol)
            })
            .transpose()?;
        if lengths.next().is_some()
            || headers.iter().any(|(name, value)| {
                name.iter().any(u8::is_ascii_uppercase)
                    || http::HeaderName::from_bytes(name).is_err()
                    || http::HeaderValue::from_bytes(value).is_err()
                    || matches!(
                        name.as_slice(),
                        b"transfer-encoding"
                            | b"connection"
                            | b"proxy-connection"
                            | b"keep-alive"
                            | b"upgrade"
                    )
            })
        {
            return Err(Protocol);
        }
        if status.is_informational() {
            if length.is_some() {
                return Err(Protocol);
            }
            return self.accept_informational(status.as_u16(), end_stream);
        }
        self.status = status.as_u16();
        self.headers = fields
            .into_iter()
            .skip(1)
            .map(|(name, value)| {
                (
                    String::from_utf8_lossy(&name).into_owned(),
                    String::from_utf8_lossy(&value).into_owned(),
                )
            })
            .collect();
        if !crawl4rs_core::identity_content_encoding(&self.headers) {
            return Err(Cancel);
        }
        self.expected_body_len = match self.status {
            204 | 205 if length.unwrap_or(0) != 0 => return Err(Protocol),
            204 | 205 | 304 => Some(0),
            _ => match length {
                Some(length) if length > limit as u64 => return Err(Cancel),
                length => length.map(|length| length as usize),
            },
        };
        self.headers_done = true;
        if end_stream {
            self.finish_approved_body()?;
        }
        Ok(())
    }

    fn approved_data(
        &mut self,
        data: &[u8],
        end_stream: bool,
        limit: usize,
    ) -> Result<(), ResponseReset> {
        if !self.headers_done
            || self
                .expected_body_len
                .is_some_and(|length| data.len() > length.saturating_sub(self.body.len()))
        {
            return Err(ResponseReset::Protocol);
        }
        if data.len() > limit.saturating_sub(self.body.len()) {
            return Err(ResponseReset::Cancel);
        }
        self.body.extend_from_slice(data);
        if end_stream {
            self.finish_approved_body()?;
        }
        Ok(())
    }

    fn finish_approved_body(&mut self) -> Result<(), ResponseReset> {
        if self
            .expected_body_len
            .is_some_and(|length| length != self.body.len())
        {
            return Err(ResponseReset::Protocol);
        }
        self.stream_done = true;
        Ok(())
    }
}

pub struct FinishedStream {
    pub id: u32,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub error: Option<String>,
    pub retryable: bool,
    pub truncated: bool,
    pub decode: bool,
}

pub struct H2Machine {
    inbound: BytesMut,
    field_section: Option<FieldSection>,
    // The parser tests inspect the last stream before draining it.
    #[cfg(test)]
    pub status: u16,
    #[cfg(test)]
    pub body: Vec<u8>,
    #[cfg(test)]
    pub headers: Vec<(String, String)>,
    #[cfg(test)]
    pub headers_done: bool,
    #[cfg(test)]
    pub stream_done: bool,
    pub truncated: bool,
    pub goaway: bool,
    conn_error: Option<String>,
    decoder: Decoder<'static>,
    next_stream: u32,
    stream_id: u32,
    preface_sent: bool,
    conn_taken: usize,
    streams: HashMap<u32, StreamState>,
    max_streams: usize,
}

impl H2Machine {
    pub fn new() -> Self {
        Self {
            inbound: BytesMut::new(),
            field_section: None,
            #[cfg(test)]
            status: 0,
            #[cfg(test)]
            body: Vec::new(),
            #[cfg(test)]
            headers: Vec::new(),
            #[cfg(test)]
            headers_done: false,
            #[cfg(test)]
            stream_done: false,
            truncated: false,
            goaway: false,
            conn_error: None,
            decoder: Decoder::new(),
            next_stream: 1,
            stream_id: 0,
            preface_sent: false,
            conn_taken: 0,
            streams: HashMap::new(),
            max_streams: LOCAL_STREAM_CAP,
        }
    }

    pub fn fatal(&self) -> Option<&str> {
        self.conn_error.as_deref()
    }

    pub fn opened_stream(&self) -> u32 {
        self.stream_id
    }

    pub fn cancel_stream(&mut self, id: u32) -> Vec<u8> {
        if self.streams.remove(&id).is_none() {
            return Vec::new();
        }
        self.sync_focus();
        // Late frames still update connection flow control and HPACK state.
        ResponseReset::Cancel.frame(id)
    }

    /// Another request can share this connection.
    pub fn can_open(&self) -> bool {
        self.preface_sent
            && self.conn_error.is_none()
            && !self.goaway
            && self.next_stream < 0x7fff_ffff
            && self.inflight() < self.max_streams
    }

    /// Queue a job on a connection whose preface is not on the wire yet.
    pub fn accepting(&self) -> bool {
        self.conn_error.is_none() && !self.goaway && (self.can_open() || !self.preface_sent)
    }

    pub fn busy(&self) -> bool {
        self.conn_error.is_none() && self.streams.values().any(|stream| !stream.stream_done)
    }

    fn inflight(&self) -> usize {
        self.streams
            .values()
            .filter(|stream| !stream.stream_done)
            .count()
    }

    /// The connection can be parked: preface sent, no incomplete stream, no error.
    pub fn can_reuse(&self) -> bool {
        self.preface_sent
            && self.conn_error.is_none()
            && !self.goaway
            && self.next_stream < 0x7fff_ffff
            && self
                .streams
                .values()
                .all(|stream| stream.stream_done && stream.error.is_none() && stream.status != 0)
    }

    /// Bytes for the next request. The first call on a connection includes the
    /// preface, SETTINGS, and a connection-level WINDOW_UPDATE. Later calls
    /// send the field section on the next odd stream ID.
    pub fn request_bytes(
        &mut self,
        url: &url::Url,
        ua: &str,
        extra: &[(String, String)],
        identity_body_limit: Option<usize>,
    ) -> Vec<u8> {
        if self.goaway || self.conn_error.is_some() {
            self.conn_error = Some("http2 connection is going away".into());
            return Vec::new();
        }
        let stream = self.next_stream;
        self.stream_id = stream;
        self.next_stream = stream.saturating_add(2);
        self.streams
            .insert(stream, StreamState::new(identity_body_limit));

        let mut out = Vec::new();
        if !self.preface_sent {
            out.extend_from_slice(PREFACE);
            let mut settings = Vec::new();
            // SETTINGS_ENABLE_PUSH = 0
            settings.extend_from_slice(&2u16.to_be_bytes());
            settings.extend_from_slice(&0u32.to_be_bytes());
            // SETTINGS_INITIAL_WINDOW_SIZE. The stream does not exist yet, so
            // this is the only stream-window advertisement. A WINDOW_UPDATE
            // on stream 1 before HEADERS is a protocol error.
            settings.extend_from_slice(&4u16.to_be_bytes());
            settings.extend_from_slice(&16_777_215u32.to_be_bytes());
            // SETTINGS_MAX_FRAME_SIZE
            settings.extend_from_slice(&5u16.to_be_bytes());
            settings.extend_from_slice(&(1u32 << 20).to_be_bytes());
            out.extend(frame(0x4, 0, 0, &settings));
            out.extend(frame(0x8, 0, 0, &16_777_215u32.to_be_bytes()));
            self.preface_sent = true;
        }
        let block = Self::encode_request(url, ua, extra);
        let mut parts = block.chunks(DEFAULT_MAX_FRAME_PAYLOAD).peekable();
        let first = parts.next().expect("request includes pseudo-headers");
        let flags = END_STREAM
            | if parts.peek().is_none() {
                END_HEADERS
            } else {
                0
            };
        out.extend(frame(0x1, flags, stream, first));
        while let Some(part) = parts.next() {
            let flags = if parts.peek().is_none() {
                END_HEADERS
            } else {
                0
            };
            out.extend(frame(0x9, flags, stream, part));
        }
        self.sync_focus();
        out
    }

    pub(crate) fn has_response_head(&self, id: u32) -> bool {
        self.streams
            .get(&id)
            .is_some_and(|stream| stream.headers_done)
    }

    pub fn body_prefix(&self, id: u32) -> Option<crawl4rs_core::BodyPrefix> {
        let stream = self.streams.get(&id)?;
        if !stream.headers_done
            || stream.identity_body_limit.is_some()
            || stream.stream_done
            || stream.body.len() < 4096
            || !(200..300).contains(&stream.status)
            || !stream.headers.iter().any(|(k, v)| {
                k.eq_ignore_ascii_case("content-type")
                    && v.to_ascii_lowercase().contains("text/html")
            })
        {
            return None;
        }
        Some(crawl4rs_core::BodyPrefix {
            encoded: true,
            page: crawl4rs_core::FetchedPage {
                status: stream.status,
                headers: stream.headers.clone(),
                body: stream.body[..stream.body.len().min(65536)].to_vec(),
                ..Default::default()
            },
        })
    }

    pub(crate) fn enable_large_pdf(&mut self, id: u32) {
        self.streams
            .get_mut(&id)
            .expect("stream just opened")
            .allow_large_pdf = true;
    }
    /// Finished streams, removed so the connection can carry more.
    pub fn drain_finished(&mut self) -> Vec<FinishedStream> {
        let ids: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, stream)| stream.stream_done)
            .map(|(id, _)| *id)
            .collect();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(stream) = self.streams.remove(&id) else {
                continue;
            };
            out.push(FinishedStream {
                id,
                status: stream.status,
                headers: stream.headers,
                body: stream.body,
                error: stream.error,
                retryable: stream.retryable,
                truncated: stream.truncated,
                decode: stream.identity_body_limit.is_none() && stream.headers_done,
            });
        }
        self.sync_focus();
        out
    }

    pub fn settings_ack() -> Vec<u8> {
        frame(0x4, ACK, 0, &[])
    }

    /// Feed plaintext. Returns control frames that must be written back.
    pub fn push(&mut self, data: &[u8]) -> Vec<u8> {
        if self.conn_error.is_some() {
            return Vec::new();
        }
        self.inbound.extend_from_slice(data);
        let mut control = Vec::new();
        loop {
            if self.inbound.len() < 9 {
                break;
            }
            let len = ((self.inbound[0] as usize) << 16)
                | ((self.inbound[1] as usize) << 8)
                | self.inbound[2] as usize;
            if len > 2 * 1024 * 1024 {
                self.conn_error = Some("http2 frame too large".into());
                self.inbound.clear();
                break;
            }
            if self.inbound.len() < 9 + len {
                break;
            }
            let ty = self.inbound[3];
            let flags = self.inbound[4];
            let stream = u32::from_be_bytes(self.inbound[5..9].try_into().unwrap()) & 0x7fff_ffff;
            // Detach the completed frame while retaining ownership of any
            // following bytes in the connection's inbound buffer.
            let frame_bytes = self.inbound.split_to(9 + len);
            let payload = &frame_bytes[9..];
            if match &self.field_section {
                Some(section) => ty != 0x9 || stream != section.stream,
                None => ty == 0x9,
            } {
                self.conn_error = Some("invalid http2 header continuation".into());
                break;
            }
            match ty {
                0x0 => {
                    let Some(data) = data_block(flags, payload) else {
                        self.fail_stream(stream, "http2 bad data padding");
                        control.extend(rst(stream));
                        continue;
                    };
                    if let Some(state) = self.streams.get_mut(&stream).filter(|s| !s.stream_done) {
                        let end_stream = flags & END_STREAM != 0;
                        if let Some(limit) = state.identity_body_limit {
                            if let Err(reason) = state.approved_data(data, end_stream, limit) {
                                state.reject_body(reason);
                                control.extend(reason.frame(stream));
                            }
                        } else if !state.headers_done {
                            let reason = ResponseReset::Protocol;
                            state.reject_body(reason);
                            control.extend(reason.frame(stream));
                        } else {
                            let limit = if data.len()
                                > MAX_BODY_BYTES.saturating_sub(state.body.len())
                                && state.allow_large_pdf
                                && crate::permits_large_pdf(
                                    state.status,
                                    &state.headers,
                                    state.body.iter().chain(data).copied(),
                                ) {
                                crawl4rs_core::MAX_PDF_BODY_BYTES
                            } else {
                                MAX_BODY_BYTES
                            };
                            let room = limit.saturating_sub(state.body.len());
                            state.body.extend_from_slice(&data[..data.len().min(room)]);
                            state.truncated = data.len() > room;
                            state.stream_done = end_stream || state.truncated;
                            if state.truncated && !end_stream {
                                control.extend(ResponseReset::Cancel.frame(stream));
                            }
                        }
                    }
                    self.note_data(stream, payload.len(), &mut control);
                }
                0x1 => {
                    let Some(block) = header_block(flags, payload) else {
                        self.conn_error = Some("invalid http2 headers frame".into());
                        break;
                    };
                    // Push is disabled, and every opened client stream has an
                    // odd ID below next_stream, even after its result is drained.
                    if stream % 2 == 0 || stream >= self.next_stream {
                        self.conn_error = Some("http2 headers on an unopened stream".into());
                        break;
                    }
                    self.field_section = Some(FieldSection {
                        stream,
                        end_stream: flags & END_STREAM != 0,
                        bytes: Vec::new(),
                    });
                    self.push_field_fragment(flags, block, &mut control);
                }
                0x9 => {
                    self.push_field_fragment(flags, payload, &mut control);
                }
                0x5 => {
                    self.conn_error = Some("http2 push is disabled".into());
                    break;
                }
                0x3 => {
                    let Ok(bytes) = payload.try_into() else {
                        self.fail_stream(stream, "invalid http2 stream reset payload");
                        continue;
                    };
                    let code = u32::from_be_bytes(bytes);
                    if let Some(state) = self.streams.get_mut(&stream).filter(|s| !s.stream_done) {
                        state.error = Some(format!("http2 stream reset (code={code})"));
                        // Streams on this transport carry bodyless GET requests.
                        // INTERNAL_ERROR and REFUSED_STREAM can be retried before
                        // the origin has sent its final status or response headers.
                        state.retryable = !state.headers_done && matches!(code, 2 | 7);
                        state.stream_done = true;
                    }
                }
                0x4 => {
                    if flags & ACK == 0 {
                        self.apply_settings(payload);
                        control.extend(Self::settings_ack());
                    }
                }
                0x6 => {
                    if flags & ACK == 0 {
                        control.extend(frame(0x6, ACK, 0, payload));
                    }
                }
                0x7 => {
                    self.goaway = true;
                    if stream != 0 || payload.len() < 8 {
                        self.conn_error = Some("invalid http2 goaway frame".into());
                        break;
                    }
                    let last = u32::from_be_bytes(payload[..4].try_into().unwrap()) & 0x7fff_ffff;
                    let code = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                    for (&id, state) in &mut self.streams {
                        if !state.stream_done && (id > last || code != 0) {
                            state.error = Some(format!(
                                "http2 goaway (code={code}, last_stream={last}, stream={id})"
                            ));
                            state.retryable = id > last;
                            state.stream_done = true;
                        }
                    }
                }
                _ => {}
            }
            if self.conn_error.is_some() {
                break;
            }
        }
        self.sync_focus();
        control
    }

    fn fail_stream(&mut self, id: u32, message: &str) {
        if let Some(state) = self.streams.get_mut(&id).filter(|s| !s.stream_done) {
            if state.error.is_none() {
                state.error = Some(message.into());
            }
            state.stream_done = true;
        }
    }

    fn sync_focus(&mut self) {
        if let Some(state) = self.streams.get(&self.stream_id) {
            self.truncated = state.truncated;
            #[cfg(test)]
            {
                self.status = state.status;
                self.headers_done = state.headers_done;
                self.stream_done = state.stream_done;
                self.headers.clone_from(&state.headers);
                if state.stream_done {
                    self.body.clone_from(&state.body);
                }
            }
        }
        #[cfg(test)]
        if !self.streams.contains_key(&self.stream_id) {
            self.stream_done = true;
        }
    }

    fn encode_request(url: &url::Url, ua: &str, extra: &[(String, String)]) -> Vec<u8> {
        let mut path = url.path().to_string();
        if path.is_empty() {
            path = "/".into();
        }
        if let Some(query) = url.query() {
            path.push('?');
            path.push_str(query);
        }
        let authority = url
            .host_str()
            .map(|host| {
                if let Some(port) = url.port() {
                    format!("{host}:{port}")
                } else {
                    host.to_string()
                }
            })
            .unwrap_or_default();
        // A zero-sized request table satisfies every peer limit. Static
        // indices are from RFC 7541 Appendix A. Request SETTINGS never
        // change the response decoder's table.
        let mut block = vec![0x20, 0x82]; // Table size 0, then :method GET.
        block.push(if url.scheme() == "https" { 0x87 } else { 0x86 });
        literal_field(&mut block, 1, b":authority", authority.as_bytes());
        literal_field(&mut block, 4, b":path", path.as_bytes());
        literal_field(&mut block, 58, b"user-agent", ua.as_bytes());
        if !extra
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("accept-encoding"))
        {
            literal_field(
                &mut block,
                16,
                b"accept-encoding",
                b"gzip, deflate, br, zstd",
            );
        }
        for (name, value) in crawl4rs_core::document_request_headers(extra) {
            literal_field(&mut block, 0, name.as_bytes(), value.as_bytes());
        }
        for (name, value) in extra {
            if hop_by_hop(name) {
                continue;
            }
            literal_field(
                &mut block,
                0,
                &name.as_bytes().to_ascii_lowercase(),
                value.as_bytes(),
            );
        }
        block
    }

    fn apply_settings(&mut self, payload: &[u8]) {
        let mut i = 0;
        while i + 6 <= payload.len() {
            let id = u16::from_be_bytes([payload[i], payload[i + 1]]);
            let val = u32::from_be_bytes([
                payload[i + 2],
                payload[i + 3],
                payload[i + 4],
                payload[i + 5],
            ]);
            if id == 3 {
                self.max_streams = (val as usize).min(LOCAL_STREAM_CAP);
            }
            i += 6;
        }
    }

    fn note_data(&mut self, stream: u32, n: usize, control: &mut Vec<u8>) {
        self.conn_taken += n;
        if self.conn_taken >= WINDOW_STEP {
            let inc = self.conn_taken as u32;
            self.conn_taken = 0;
            control.extend(frame(0x8, 0, 0, &inc.to_be_bytes()));
        }
        if stream != 0
            && let Some(state) = self.streams.get_mut(&stream).filter(|s| !s.stream_done)
        {
            state.stream_taken += n;
            if state.stream_taken >= WINDOW_STEP {
                let inc = state.stream_taken as u32;
                state.stream_taken = 0;
                control.extend(frame(0x8, 0, stream, &inc.to_be_bytes()));
            }
        }
    }

    fn push_field_fragment(&mut self, flags: u8, fragment: &[u8], control: &mut Vec<u8>) {
        let section = self
            .field_section
            .as_mut()
            .expect("validated field section");
        if fragment.len() > MAX_FIELD_SECTION_BYTES - section.bytes.len() {
            self.field_section = None;
            self.conn_error = Some("http2 compressed field section too large".into());
            return;
        }
        section.bytes.extend_from_slice(fragment);
        if flags & END_HEADERS != 0 {
            let section = self.field_section.take().expect("validated field section");
            let stream = section.stream;
            if let Some(reset) = self.decode_headers(section) {
                control.extend(reset.frame(stream));
            }
        }
    }

    fn decode_headers(&mut self, section: FieldSection) -> Option<ResponseReset> {
        let state = self
            .streams
            .get_mut(&section.stream)
            .filter(|s| !s.stream_done);
        let mut list = Vec::new();
        let mut remaining = MAX_FIELD_SECTION_BYTES;
        let mut oversized = false;
        // Decode even when the stream was canceled. HPACK's dynamic table is
        // shared across streams, but fields from closed streams are discarded.
        let decoded = self.decoder.decode_with_cb(&section.bytes, |name, value| {
            if state.is_none() || oversized {
                return;
            }
            let size = name.len() + value.len() + 32;
            if size > remaining {
                oversized = true;
            } else {
                remaining -= size;
                list.push((name.into_owned(), value.into_owned()));
            }
        });
        match decoded {
            Ok(()) => {
                let state = state?;
                if oversized {
                    self.conn_error = Some("http2 decoded field section too large".into());
                    return None;
                }
                if let Some(limit) = state.identity_body_limit {
                    if let Err(reason) = state.approved_headers(list, section.end_stream, limit) {
                        state.reject_body(reason);
                        return Some(reason);
                    }
                    return None;
                }
                let status = list
                    .iter()
                    .find(|(name, _)| name == b":status")
                    .and_then(|(_, value)| http::StatusCode::from_bytes(value).ok());
                if let Some(status) = status {
                    if state.headers_done {
                        state.reject_body(ResponseReset::Protocol);
                        return Some(ResponseReset::Protocol);
                    }
                    if status.is_informational() {
                        let result =
                            state.accept_informational(status.as_u16(), section.end_stream);
                        if let Err(reason) = result {
                            state.reject_body(reason);
                            return Some(reason);
                        }
                        return None;
                    }
                    state.status = status.as_u16();
                    state.headers_done = true;
                }
                state.stream_done = section.end_stream;
                for (name, value) in list {
                    if name.first() == Some(&b':') {
                        continue;
                    }
                    let key = String::from_utf8_lossy(&name).to_ascii_lowercase();
                    let val = String::from_utf8_lossy(&value).into_owned();
                    state.headers.push((key, val));
                }
                if state.status == 0 && state.error.is_none() {
                    state.error = Some("http2 response missing :status".into());
                    state.stream_done = true;
                }
            }
            Err(_) => {
                self.conn_error = Some("http2 header decode failed".into());
            }
        }
        None
    }
}

fn rst(stream: u32) -> Vec<u8> {
    frame(0x3, 0, stream, &0u32.to_be_bytes())
}

pub fn frame(ty: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(9 + payload.len());
    out.push((len >> 16) as u8);
    out.push((len >> 8) as u8);
    out.push(len as u8);
    out.push(ty);
    out.push(flags);
    out.extend_from_slice(&(stream & 0x7fff_ffff).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" | "host"
    )
}

/// HEADERS payload with the optional pad length and priority prefix removed.
fn literal_field(block: &mut Vec<u8>, name_index: usize, name: &[u8], value: &[u8]) {
    // Literal field without indexing, using raw HPACK strings.
    encode_integer_into(name_index, 4, 0, block).expect("writing to a Vec");
    if name_index == 0 {
        encode_integer_into(name.len(), 7, 0, block).expect("writing to a Vec");
        block.extend_from_slice(name);
    }
    encode_integer_into(value.len(), 7, 0, block).expect("writing to a Vec");
    block.extend_from_slice(value);
}

fn header_block(flags: u8, payload: &[u8]) -> Option<&[u8]> {
    let mut rest = payload;
    let mut pad = 0usize;
    if flags & PADDED != 0 {
        pad = *rest.first()? as usize;
        rest = rest.get(1..)?;
    }
    if flags & PRIORITY != 0 {
        if rest.len() < 5 {
            return None;
        }
        rest = &rest[5..];
    }
    if rest.len() < pad {
        return None;
    }
    Some(&rest[..rest.len() - pad])
}

fn data_block(flags: u8, payload: &[u8]) -> Option<&[u8]> {
    if flags & PADDED == 0 {
        return Some(payload);
    }
    let pad = *payload.first()? as usize;
    if payload.len() < 1 + pad {
        return None;
    }
    Some(&payload[1..payload.len() - pad])
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use hpack::Encoder;
    use std::io::Write;

    fn frames_of(bytes: &[u8]) -> Vec<(u8, u32)> {
        let mut bytes = bytes;
        if bytes.starts_with(PREFACE) {
            bytes = &bytes[PREFACE.len()..];
        }
        let mut out = Vec::new();
        while bytes.len() >= 9 {
            let len = ((bytes[0] as usize) << 16) | ((bytes[1] as usize) << 8) | bytes[2] as usize;
            let ty = bytes[3];
            let stream = u32::from_be_bytes(bytes[5..9].try_into().unwrap()) & 0x7fff_ffff;
            out.push((ty, stream));
            if bytes.len() < 9 + len {
                break;
            }
            bytes = &bytes[9 + len..];
        }
        out
    }

    fn respond(
        machine: &mut H2Machine,
        status: &str,
        headers: &[(&[u8], &[u8])],
        body: &[u8],
        end_on_headers: bool,
    ) {
        let mut encoder = Encoder::new();
        let mut pairs: Vec<(&[u8], &[u8])> = vec![(b":status", status.as_bytes())];
        pairs.extend_from_slice(headers);
        let block = encoder.encode(pairs);
        let flags = if end_on_headers {
            END_HEADERS | END_STREAM
        } else {
            END_HEADERS
        };
        machine.push(&frame(0x1, flags, machine.stream_id, &block));
        if !end_on_headers {
            machine.push(&frame(0x0, END_STREAM, machine.stream_id, body));
        }
    }

    #[test]
    fn per_stream_prefixes_are_bounded_and_exclude_completed_streams() {
        let mut h2 = H2Machine::new();
        let mut state = StreamState::new(None);
        state.status = 200;
        state.headers_done = true;
        state.headers = vec![("content-type".into(), "text/html".into())];
        state.body = vec![b'x'; 100000];
        h2.streams.insert(1, state);
        let prefix = h2.body_prefix(1).unwrap();
        assert_eq!(prefix.page.body.len(), 65536);
        h2.streams.get_mut(&1).unwrap().stream_done = true;
        assert!(h2.body_prefix(1).is_none());
        assert!(h2.body_prefix(3).is_none());
    }
    #[test]
    fn preface_has_no_stream_window_update_before_headers() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        let bytes = machine.request_bytes(&url, "ua", &[], None);
        assert!(bytes.starts_with(PREFACE));
        assert_eq!(frames_of(&bytes), vec![(0x4, 0), (0x8, 0), (0x1, 1)]);
    }

    #[test]
    fn peer_header_table_limit_applies_only_to_requests() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        let zero_table_size = [0, 1, 0, 0, 0, 0];
        assert_eq!(
            machine.push(&frame(0x4, 0, 0, &zero_table_size)),
            H2Machine::settings_ack()
        );
        let second = machine.request_bytes(&url, "ua", &[], None);
        let mut peer_decoder = Decoder::new();
        peer_decoder.set_max_table_size(0);
        let decoded = peer_decoder.decode(&second[9..]).unwrap();
        assert!(
            decoded
                .iter()
                .any(|(name, value)| name == b"user-agent" && value == b"ua")
        );

        let mut peer_encoder = Encoder::new();
        for id in [1, 3] {
            let block = peer_encoder.encode([
                (&b":status"[..], &b"200"[..]),
                (&b"x-peer"[..], &b"dynamic-response-field"[..]),
            ]);
            machine.push(&frame(0x1, END_HEADERS | END_STREAM, id, &block));
            let response = machine.drain_finished().pop().unwrap();
            assert_eq!(response.status, 200);
            assert_eq!(
                response.headers,
                vec![("x-peer".into(), "dynamic-response-field".into())]
            );
        }
        assert!(machine.fatal().is_none());
    }

    #[test]
    fn large_request_headers_use_default_sized_continuation_frames() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        let long_value = "x".repeat(33_000);
        let bytes =
            machine.request_bytes(&url, "ua", &[("x-long".into(), long_value.clone())], None);
        assert_eq!(frames_of(&bytes), vec![(0x1, 3), (0x9, 3), (0x9, 3)]);
        let mut remaining = bytes.as_slice();
        let mut block = Vec::new();
        for expected_flags in [END_STREAM, 0, END_HEADERS] {
            let len = u32::from_be_bytes([0, remaining[0], remaining[1], remaining[2]]) as usize;
            assert!(len <= 16 * 1024);
            assert_eq!(remaining[4], expected_flags);
            block.extend_from_slice(&remaining[9..9 + len]);
            remaining = &remaining[9 + len..];
        }
        assert!(remaining.is_empty());
        let decoded = Decoder::new().decode(&block).unwrap();
        assert!(
            decoded
                .iter()
                .any(|(name, value)| name == b"x-long" && value == long_value.as_bytes())
        );
    }

    #[test]
    fn status_headers_and_padded_priority() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        let mut encoder = Encoder::new();
        let block = encoder.encode([
            (&b":status"[..], &b"201"[..]),
            (&b"x-test"[..], &b"yes"[..]),
        ]);
        let mut payload = Vec::new();
        payload.push(2);
        payload.extend_from_slice(&0u32.to_be_bytes());
        payload.push(15);
        payload.extend_from_slice(&block);
        payload.extend_from_slice(&[0, 0]);
        machine.push(&frame(0x1, END_HEADERS | PRIORITY | PADDED, 1, &payload));
        let mut data = vec![4u8];
        data.extend_from_slice(b"hello");
        data.extend_from_slice(&[0, 0, 0, 0]);
        machine.push(&frame(0x0, PADDED | END_STREAM, 1, &data));
        assert_eq!(machine.status, 201);
        assert!(machine.headers_done);
        assert_eq!(machine.headers, vec![("x-test".into(), "yes".into())]);
        assert_eq!(machine.body, b"hello");
        assert!(machine.fatal().is_none());
        assert!(machine.can_reuse());
    }

    #[test]
    fn informational_responses_leave_the_final_head_and_body_intact() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        let mut encoder = Encoder::new();
        let hint = encoder.encode([
            (b":status".as_slice(), b"103".as_slice()),
            (b"link".as_slice(), b"</style.css>; rel=preload".as_slice()),
        ]);
        machine.push(&frame(0x1, END_HEADERS, 1, &hint));
        assert!(!machine.headers_done);

        let head = encoder.encode([
            (b":status".as_slice(), b"200".as_slice()),
            (b"content-type".as_slice(), b"text/html".as_slice()),
        ]);
        machine.push(&frame(0x1, END_HEADERS, 1, &head));
        machine.push(&frame(0x0, END_STREAM, 1, b"hello"));
        let finished = machine.drain_finished().pop().unwrap();
        assert_eq!(finished.status, 200);
        assert_eq!(
            finished.headers,
            vec![("content-type".into(), "text/html".into())]
        );
        assert_eq!(finished.body, b"hello");
    }

    #[test]
    fn multiplexed_responses_survive_every_two_read_split() {
        let url = url::Url::parse("https://example.test/page").unwrap();
        let mut encoder = Encoder::new();
        let first = encoder.encode([
            (b":status".as_slice(), b"200".as_slice()),
            (b"content-type".as_slice(), b"text/plain".as_slice()),
        ]);
        let second = encoder.encode([(b":status".as_slice(), b"201".as_slice())]);
        let (head, continuation) = first.split_at(first.len() / 2);
        let response = [
            frame(0x1, 0, 1, head),
            frame(0x9, END_HEADERS, 1, continuation),
            frame(0x1, END_HEADERS, 3, &second),
            frame(0x0, 0, 1, b"he"),
            frame(0x0, END_STREAM, 3, b"two"),
            frame(0x0, END_STREAM, 1, b"llo"),
        ]
        .concat();

        for split in 0..=response.len() {
            let mut machine = H2Machine::new();
            machine.request_bytes(&url, "ua", &[], None);
            machine.request_bytes(&url, "ua", &[], None);
            let (first, second) = response.split_at(split);
            machine.push(first);
            let mut done = machine.drain_finished();
            machine.push(second);
            done.extend(machine.drain_finished());
            done.sort_by_key(|stream| stream.id);
            assert_eq!(done.len(), 2, "split at {split}");
            for (stream, id, status, body) in [
                (&done[0], 1, 200, b"hello".as_slice()),
                (&done[1], 3, 201, b"two".as_slice()),
            ] {
                assert_eq!(
                    (stream.id, stream.status, stream.body.as_slice()),
                    (id, status, body),
                    "split at {split}"
                );
                assert!(
                    stream.error.is_none() && !stream.truncated,
                    "split at {split}"
                );
            }
            assert_eq!(
                done[0].headers,
                vec![("content-type".into(), "text/plain".into())]
            );
            assert!(
                machine.fatal().is_none() && machine.can_reuse(),
                "split at {split}"
            );
        }
    }

    #[test]
    fn excessive_or_terminal_informational_responses_only_reset_the_affected_stream() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        for limit in [None, Some(16), None] {
            machine.request_bytes(&url, "ua", &[], limit);
        }
        let mut encoder = Encoder::new();
        for _ in 0..MAX_INFORMATIONAL_RESPONSES {
            let hint = encoder.encode([(b":status".as_slice(), b"103".as_slice())]);
            assert!(machine.push(&frame(0x1, END_HEADERS, 1, &hint)).is_empty());
        }
        let hint = encoder.encode([(b":status".as_slice(), b"103".as_slice())]);
        assert_eq!(
            machine.push(&frame(0x1, END_HEADERS, 1, &hint)),
            ResponseReset::Protocol.frame(1)
        );
        let hint = encoder.encode([(b":status".as_slice(), b"103".as_slice())]);
        assert_eq!(
            machine.push(&frame(0x1, END_HEADERS | END_STREAM, 3, &hint)),
            ResponseReset::Protocol.frame(3)
        );
        let head = encoder.encode([(b":status".as_slice(), b"200".as_slice())]);
        machine.push(&frame(0x1, END_HEADERS, 5, &head));
        machine.push(&frame(0x0, END_STREAM, 5, b"ok"));
        let results = machine.drain_finished();
        assert_eq!(
            results
                .iter()
                .filter(|stream| stream.error.is_some())
                .count(),
            2
        );
        assert_eq!(
            results.iter().find(|stream| stream.id == 5).unwrap().body,
            b"ok"
        );
        assert!(machine.fatal().is_none());
    }

    #[test]
    fn identity_budget_cancels_only_the_oversized_stream() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], Some(4));
        machine.request_bytes(&url, "ua", &[], Some(8));
        let mut encoder = Encoder::new();
        for id in [1, 3] {
            let block = encoder.encode([(&b":status"[..], &b"200"[..])]);
            machine.push(&frame(0x1, END_HEADERS, id, &block));
        }
        assert!(machine.push(&frame(0x0, 0, 1, b"1234")).is_empty());
        assert_eq!(
            machine.push(&frame(0x0, 0, 1, b"5")),
            ResponseReset::Cancel.frame(1)
        );
        let rejected = machine.drain_finished().pop().unwrap();
        assert_eq!(rejected.id, 1);
        assert!(rejected.truncated && rejected.body.is_empty());
        assert!(machine.busy());

        machine.push(&frame(0x0, END_STREAM, 3, b"12345678"));
        let finished = machine.drain_finished().pop().unwrap();
        assert_eq!(finished.id, 3);
        assert!(!finished.truncated);
        assert_eq!(finished.body, b"12345678");
    }

    #[test]
    fn regular_body_cap_cancels_only_overflow_and_keeps_exact_limit_complete() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        machine.request_bytes(&url, "ua", &[], None);
        let mut encoder = Encoder::new();
        for id in [1, 3] {
            let block = encoder.encode([(&b":status"[..], &b"200"[..])]);
            machine.push(&frame(0x1, END_HEADERS, id, &block));
            machine
                .streams
                .get_mut(&id)
                .unwrap()
                .body
                .resize(MAX_BODY_BYTES, b'x');
        }
        assert_eq!(
            machine.push(&frame(0x0, 0, 1, b"extra")),
            ResponseReset::Cancel.frame(1)
        );
        let capped = machine.drain_finished().pop().unwrap();
        assert_eq!(capped.id, 1);
        assert_eq!(capped.body.len(), MAX_BODY_BYTES);
        assert!(capped.truncated);
        assert!(machine.busy());

        assert!(machine.push(&frame(0x0, END_STREAM, 3, b"")).is_empty());
        let exact = machine.drain_finished().pop().unwrap();
        assert_eq!(exact.id, 3);
        assert_eq!(exact.body.len(), MAX_BODY_BYTES);
        assert!(!exact.truncated);
        assert!(machine.can_reuse());
    }

    #[test]
    fn larger_pdf_budget_uses_both_media_type_and_signature_and_stays_bounded() {
        let url = url::Url::parse("https://example.com/report").unwrap();
        for (enable, signature, cap) in [
            (true, b"%PDF-", crawl4rs_core::MAX_PDF_BODY_BYTES),
            (true, b"<html", MAX_BODY_BYTES),
            (false, b"%PDF-", MAX_BODY_BYTES),
        ] {
            let mut machine = H2Machine::new();
            machine.request_bytes(&url, "ua", &[], None);
            if enable {
                machine.enable_large_pdf(1);
            }
            let block = Encoder::new().encode([
                (&b":status"[..], &b"200"[..]),
                (&b"content-type"[..], &b"application/pdf"[..]),
            ]);
            machine.push(&frame(0x1, END_HEADERS, 1, &block));
            let body = &mut machine.streams.get_mut(&1).unwrap().body;
            body.extend_from_slice(signature);
            body.resize(MAX_BODY_BYTES, b'x');
            if cap > MAX_BODY_BYTES {
                assert!(
                    machine
                        .push(&frame(0x0, 0, 1, b"past generic cap"))
                        .is_empty()
                );
                assert!(machine.drain_finished().is_empty());
                let body = &mut machine.streams.get_mut(&1).unwrap().body;
                assert_eq!(body.len(), MAX_BODY_BYTES + b"past generic cap".len());
                body.resize(cap, b'x');
            }
            assert_eq!(
                machine.push(&frame(0x0, 0, 1, b"overflow")),
                ResponseReset::Cancel.frame(1)
            );
            let finished = machine.drain_finished().pop().unwrap();
            assert_eq!(finished.body.len(), cap);
            assert!(finished.truncated);
        }
    }

    #[test]
    fn identity_budget_rejects_unsupported_encoding_before_receiving_data() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], Some(4));
        let block = Encoder::new().encode([
            (&b":status"[..], &b"200"[..]),
            (&b"content-encoding"[..], &b"gzip"[..]),
        ]);
        assert_eq!(
            machine.push(&frame(0x1, END_HEADERS, 1, &block)),
            ResponseReset::Cancel.frame(1)
        );
        let rejected = machine.drain_finished().pop().unwrap();
        assert!(rejected.truncated && rejected.body.is_empty());
    }

    #[test]
    fn approved_http2_rejects_mismatched_lengths_in_both_directions() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        for (length, body) in [(&b"3"[..], &b"{}"[..]), (b"1", b"{}")] {
            let mut machine = H2Machine::new();
            machine.request_bytes(&url, "ua", &[], Some(4));
            let block = Encoder::new().encode([
                (&b":status"[..], &b"200"[..]),
                (&b"content-length"[..], length),
            ]);
            machine.push(&frame(0x1, END_HEADERS, 1, &block));
            assert_eq!(
                machine.push(&frame(0x0, END_STREAM, 1, body)),
                ResponseReset::Protocol.frame(1),
            );
            let rejected = machine.drain_finished().pop().unwrap();
            assert!(rejected.truncated && rejected.body.is_empty());
            assert!(rejected.error.is_some());
            assert!(machine.fatal().is_none());
        }
    }

    #[test]
    fn approved_http2_requires_final_headers_and_rejects_trailers() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], Some(4));
        machine.request_bytes(&url, "ua", &[], Some(4));
        machine.request_bytes(&url, "ua", &[], Some(4));
        let mut encoder = Encoder::new();
        assert_eq!(
            machine.push(&frame(0x0, 0, 1, b"{}")),
            ResponseReset::Protocol.frame(1),
        );

        let early = encoder.encode([(&b":status"[..], &b"103"[..])]);
        machine.push(&frame(0x1, END_HEADERS, 3, &early));
        let final_headers = encoder.encode([
            (&b":status"[..], &b"200"[..]),
            (&b"content-length"[..], &b"2"[..]),
        ]);
        machine.push(&frame(0x1, END_HEADERS, 3, &final_headers));
        machine.push(&frame(0x0, END_STREAM | PADDED, 3, b"\x01{}\x00"));

        machine.push(&frame(0x1, END_HEADERS, 5, &final_headers));
        machine.push(&frame(0x0, 0, 5, b"{}"));
        let trailer = encoder.encode([(&b"tdm-reservation"[..], &b"1"[..])]);
        assert_eq!(
            machine.push(&frame(0x1, END_HEADERS | END_STREAM, 5, &trailer)),
            ResponseReset::Protocol.frame(5),
        );
        let mut finished = machine.drain_finished();
        finished.sort_by_key(|stream| stream.id);
        assert_eq!(finished.len(), 3);
        assert!(finished[0].error.is_some() && finished[0].body.is_empty());
        assert_eq!(finished[1].status, 200);
        assert_eq!(finished[1].body, b"{}");
        assert!(finished[1].error.is_none());
        assert!(finished[2].error.is_some() && finished[2].body.is_empty());
    }

    #[test]
    fn approved_http2_rejects_multiple_length_fields() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], Some(4));
        let block = Encoder::new().encode([
            (&b":status"[..], &b"200"[..]),
            (&b"content-length"[..], &b"2"[..]),
            (&b"content-length"[..], &b"3"[..]),
        ]);
        assert_eq!(
            machine.push(&frame(0x1, END_HEADERS, 1, &block)),
            ResponseReset::Protocol.frame(1),
        );
        assert!(machine.drain_finished().pop().unwrap().error.is_some());
    }

    #[test]
    fn late_frames_after_body_cancel_preserve_connection_state() {
        let url = url::Url::parse("https://example.com/data").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], Some(4));
        machine.request_bytes(&url, "ua", &[], Some(4));
        let mut encoder = Encoder::new();
        let ok = (&b":status"[..], &b"200"[..]);
        machine.push(&frame(0x1, END_HEADERS, 1, &encoder.encode([ok])));
        assert_eq!(
            machine.push(&frame(0x0, 0, 1, b"12345")),
            ResponseReset::Cancel.frame(1)
        );
        let rejected = machine.drain_finished().pop().unwrap();
        assert!(rejected.truncated && rejected.body.is_empty());

        let late = vec![0; WINDOW_STEP];
        let control = machine.push(&frame(0x0, 0, 1, &late));
        assert_eq!(frames_of(&control), vec![(0x8, 0)]);
        let indexed = (&b"x-test"[..], &b"late-trailer-entry"[..]);
        let trailer = encoder.encode([indexed]);
        let (first, continuation) = trailer.split_at(1);
        machine.push(&frame(0x1, END_STREAM, 1, first));
        machine.push(&frame(0x9, END_HEADERS, 1, continuation));
        assert!(machine.drain_finished().is_empty());

        let block = encoder.encode([ok, indexed]);
        assert_eq!(block, [0x88, 0xbe]);
        machine.push(&frame(0x1, END_STREAM, 3, &block[..1]));
        assert!(machine.drain_finished().is_empty());
        machine.push(&frame(0x9, END_HEADERS, 3, &block[1..]));
        assert!(machine.fatal().is_none());
        let finished = machine.drain_finished().pop().unwrap();
        assert_eq!(finished.id, 3);
        assert_eq!(finished.status, 200);
        assert_eq!(
            finished.headers,
            vec![("x-test".into(), "late-trailer-entry".into())]
        );
    }

    #[test]
    fn field_section_limit_spans_continuations() {
        let url = url::Url::parse("https://example.com/data").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        machine.push(&frame(0x1, 0, 1, &vec![0; MAX_FIELD_SECTION_BYTES]));
        assert!(machine.fatal().is_none());
        machine.push(&frame(0x9, END_HEADERS, 1, &[0]));
        assert_eq!(
            machine.fatal(),
            Some("http2 compressed field section too large")
        );
        assert!(machine.drain_finished().is_empty());
    }

    #[test]
    fn indexed_fields_count_toward_decoded_header_budget() {
        let url = url::Url::parse("https://example.com/data").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        let fields = vec![0x88; MAX_FIELD_SECTION_BYTES / 32 + 1];
        machine.push(&frame(0x1, END_HEADERS | END_STREAM, 1, &fields));
        assert_eq!(
            machine.fatal(),
            Some("http2 decoded field section too large")
        );
        assert!(machine.drain_finished().is_empty());
    }

    #[test]
    fn ping_is_acked_and_window_opens_after_data() {
        let url = url::Url::parse("https://example.com/").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        let ping = frame(0x6, 0, 0, b"01234567");
        let ack = machine.push(&ping);
        assert_eq!(ack, frame(0x6, ACK, 0, b"01234567"));
        let head = Encoder::new().encode([(b":status".as_slice(), b"200".as_slice())]);
        machine.push(&frame(0x1, END_HEADERS, 1, &head));
        let chunk = vec![0u8; WINDOW_STEP];
        let control = machine.push(&frame(0x0, 0, 1, &chunk));
        let frames = frames_of(&control);
        assert!(frames.contains(&(0x8, 0)));
        assert!(frames.contains(&(0x8, 1)));
    }

    #[test]
    fn goaway_before_response_is_an_error() {
        let url = url::Url::parse("https://example.com/").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u32.to_be_bytes());
        payload.extend_from_slice(&0u32.to_be_bytes());
        machine.push(&frame(0x7, 0, 0, &payload));
        assert!(machine.drain_finished()[0].retryable);
        assert!(!machine.can_reuse());
    }

    #[test]
    fn graceful_goaway_drains_accepted_stream_and_rejects_later_stream() {
        let url = url::Url::parse("https://example.com/").unwrap();
        let mut machine = H2Machine::new();
        machine.request_bytes(&url, "ua", &[], None);
        machine.request_bytes(&url, "ua", &[], None);
        machine.push(&frame(0x7, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]));
        let rejected = machine.drain_finished();
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].id, 3);
        assert!(rejected[0].retryable);
        assert!(machine.busy());
        assert!(!machine.can_open());
        respond_id(&mut machine, 1, "200", b"ok");
        let finished = machine.drain_finished();
        assert_eq!(finished[0].body, b"ok");
        assert!(finished[0].error.is_none());
        assert!(!machine.can_reuse());
    }

    #[test]
    fn goaway_after_response_is_not_reused() {
        let url = url::Url::parse("https://example.com/").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        respond(&mut machine, "200", &[], b"ok", false);
        assert!(machine.can_reuse());
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u32.to_be_bytes());
        payload.extend_from_slice(&0u32.to_be_bytes());
        machine.push(&frame(0x7, 0, 0, &payload));
        assert!(machine.fatal().is_none());
        assert_eq!(machine.body, b"ok");
        assert!(!machine.can_reuse());
    }

    #[test]
    fn second_stream_reuses_session() {
        let first_url = url::Url::parse("https://example.com/a").unwrap();
        let second_url = url::Url::parse("https://example.com/b").unwrap();
        let mut machine = H2Machine::new();
        let first = machine.request_bytes(&first_url, "crawl4rs-test", &[], None);
        assert!(first.starts_with(PREFACE));
        respond(&mut machine, "200", &[], b"one", false);
        assert!(machine.can_reuse());
        let second = machine.request_bytes(&second_url, "crawl4rs-test", &[], None);
        assert!(!second.starts_with(PREFACE));
        assert!(!second.windows(PREFACE.len()).any(|w| w == PREFACE));
        assert_eq!(frames_of(&second), vec![(0x1, 3)]);
        respond(&mut machine, "200", &[], b"two", false);
        assert_eq!(machine.body, b"two");
        assert!(machine.can_reuse());
    }

    fn respond_id(machine: &mut H2Machine, stream: u32, status: &str, body: &[u8]) {
        let mut encoder = Encoder::new();
        let block = encoder.encode([(b":status".as_slice(), status.as_bytes())]);
        machine.push(&frame(0x1, END_HEADERS, stream, &block));
        machine.push(&frame(0x0, END_STREAM, stream, body));
    }

    #[test]
    fn two_streams_share_one_connection() {
        let first_url = url::Url::parse("https://example.com/a").unwrap();
        let second_url = url::Url::parse("https://example.com/b").unwrap();
        let mut machine = H2Machine::new();
        let first = machine.request_bytes(&first_url, "ua", &[], None);
        assert!(first.starts_with(PREFACE));
        assert!(machine.can_open());
        let second = machine.request_bytes(&second_url, "ua", &[], None);
        assert!(!second.starts_with(PREFACE));
        assert_eq!(frames_of(&second), vec![(0x1, 3)]);
        assert!(!machine.can_open() || machine.inflight() == 2);
        respond_id(&mut machine, 3, "200", b"two");
        respond_id(&mut machine, 1, "200", b"one");
        let mut done = machine.drain_finished();
        done.sort_by_key(|stream| stream.id);
        assert_eq!(done.len(), 2);
        assert_eq!(done[0].id, 1);
        assert_eq!(done[0].body, b"one");
        assert!(done[0].error.is_none());
        assert_eq!(done[1].id, 3);
        assert_eq!(done[1].body, b"two");
        assert!(machine.fatal().is_none());
        assert!(machine.can_reuse());
        assert!(machine.can_open());
    }

    #[test]
    fn reset_leaves_the_other_stream_open() {
        let first_url = url::Url::parse("https://example.com/a").unwrap();
        let second_url = url::Url::parse("https://example.com/b").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&first_url, "ua", &[], None);
        let _ = machine.request_bytes(&second_url, "ua", &[], None);
        machine.push(&frame(0x3, 0, 1, &0u32.to_be_bytes()));
        respond_id(&mut machine, 3, "200", b"ok");
        let done = machine.drain_finished();
        let reset = done.iter().find(|stream| stream.id == 1).unwrap();
        let live = done.iter().find(|stream| stream.id == 3).unwrap();
        assert!(reset.error.as_deref().unwrap().contains("reset"));
        assert_eq!(live.body, b"ok");
        assert!(live.error.is_none());
        assert!(machine.fatal().is_none());
        assert!(machine.can_reuse());
    }

    #[test]
    fn only_temporary_stream_resets_before_final_headers_are_retryable() {
        for (code, status, retryable) in [
            (7u32, None, true),
            (2, None, true),
            (2, Some("103"), true),
            (2, Some("403"), false),
            (2, Some("429"), false),
            (7, Some("429"), false),
            (1, None, false),
            (8, None, false),
            (11, None, false),
        ] {
            let mut machine = H2Machine::new();
            machine.request_bytes(
                &url::Url::parse("https://example.com/").unwrap(),
                "ua",
                &[],
                None,
            );
            if let Some(status) = status {
                let block = hpack::Encoder::new().encode([(&b":status"[..], status.as_bytes())]);
                machine.push(&frame(0x1, END_HEADERS, 1, &block));
            }
            machine.push(&frame(0x3, 0, 1, &code.to_be_bytes()));
            let done = machine.drain_finished();
            assert_eq!(done.len(), 1);
            assert_eq!(
                done[0].error,
                Some(format!("http2 stream reset (code={code})"))
            );
            assert_eq!(done[0].retryable, retryable);
        }
    }

    #[test]
    fn peer_stream_limit_is_capped_at_eight() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        let mut payload = Vec::new();
        payload.extend_from_slice(&3u16.to_be_bytes());
        payload.extend_from_slice(&1u32.to_be_bytes());
        let ack = machine.push(&frame(0x4, 0, 0, &payload));
        assert_eq!(ack, H2Machine::settings_ack());
        assert!(!machine.can_open());
    }

    #[test]
    fn gzip_body_is_delivered_to_the_fetcher_encoded() {
        let url = url::Url::parse("https://example.com/g").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[], None);
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(b"gzip-body").unwrap();
        let gz = enc.finish().unwrap();
        respond(
            &mut machine,
            "200",
            &[(b"content-encoding", b"gzip")],
            &gz,
            false,
        );
        assert_eq!(machine.status, 200);
        assert_eq!(machine.drain_finished()[0].body, gz);
        assert!(
            machine
                .headers
                .iter()
                .any(|(k, v)| k == "content-encoding" && v == "gzip")
        );
    }
}
