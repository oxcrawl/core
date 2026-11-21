//! One HTTP/2 connection, driven by plaintext bytes.
//! The io_uring shard pushes socket bytes in and pulls frames out. No futures.
//! Several streams share the connection HPACK encoder and decoder.

use crawl4rs_core::MAX_BODY_BYTES;
use crawl4rs_html::decode_full;
use hpack::{Decoder, Encoder};
use std::collections::HashMap;

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const END_STREAM: u8 = 0x1;
const ACK: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;
const WINDOW_STEP: usize = 32 * 1024;
const LOCAL_STREAM_CAP: usize = 8;

struct StreamState {
    status: u16,
    body: Vec<u8>,
    headers: Vec<(String, String)>,
    header_block: Vec<u8>,
    headers_done: bool,
    stream_done: bool,
    body_decoded: bool,
    stream_taken: usize,
    error: Option<String>,
    retryable: bool,
    truncated: bool,
}

impl StreamState {
    fn new() -> Self {
        Self {
            status: 0,
            body: Vec::new(),
            headers: Vec::new(),
            header_block: Vec::new(),
            headers_done: false,
            stream_done: false,
            body_decoded: false,
            stream_taken: 0,
            error: None,
            retryable: false,
            truncated: false,
        }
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
}

pub struct H2Machine {
    inbound: Vec<u8>,
    /// Mirrors the most recently opened stream so single-stream callers keep working.
    pub status: u16,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub headers_done: bool,
    pub stream_done: bool,
    pub truncated: bool,
    pub goaway: bool,
    conn_error: Option<String>,
    decoder: Decoder<'static>,
    encoder: Encoder<'static>,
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
            inbound: Vec::new(),
            status: 0,
            body: Vec::new(),
            headers: Vec::new(),
            headers_done: false,
            stream_done: false,
            truncated: false,
            goaway: false,
            conn_error: None,
            decoder: Decoder::new(),
            encoder: Encoder::new(),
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
    /// only send HEADERS on the next odd stream id.
    pub fn request_bytes(
        &mut self,
        url: &url::Url,
        ua: &str,
        extra: &[(String, String)],
    ) -> Vec<u8> {
        if self.goaway || self.conn_error.is_some() {
            self.conn_error = Some("http2 connection is going away".into());
            return Vec::new();
        }
        let stream = self.next_stream;
        self.stream_id = stream;
        self.next_stream = stream.saturating_add(2);
        self.streams.insert(stream, StreamState::new());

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
        let block = self.encode_request(url, ua, extra);
        out.extend(frame(0x1, END_HEADERS | END_STREAM, stream, &block));
        self.sync_focus();
        out
    }

    pub fn body_prefix(&self, id: u32) -> Option<crawl4rs_core::BodyPrefix> {
        let stream = self.streams.get(&id)?;
        if !stream.headers_done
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
            let payload = self.inbound[9..9 + len].to_vec();
            self.inbound.drain(..9 + len);
            match ty {
                0x0 => {
                    let Some(data) = data_block(flags, &payload) else {
                        self.fail_stream(stream, "http2 bad data padding");
                        control.extend(rst(stream));
                        continue;
                    };
                    if let Some(state) = self.streams.get_mut(&stream) {
                        if state.body.len() < MAX_BODY_BYTES {
                            let room = MAX_BODY_BYTES - state.body.len();
                            if data.len() > room {
                                state.body.extend_from_slice(&data[..room]);
                                state.truncated = true;
                            } else {
                                state.body.extend_from_slice(data);
                            }
                        } else {
                            state.truncated = true;
                        }
                        if flags & END_STREAM != 0 {
                            state.stream_done = true;
                        }
                    }
                    self.note_data(stream, payload.len(), &mut control);
                }
                0x1 => {
                    let Some(block) = header_block(flags, &payload) else {
                        self.fail_stream(stream, "http2 bad headers");
                        control.extend(rst(stream));
                        continue;
                    };
                    let end_headers = flags & END_HEADERS != 0;
                    let end_stream = flags & END_STREAM != 0;
                    if let Some(state) = self.streams.get_mut(&stream) {
                        state.header_block.extend_from_slice(block);
                        if end_stream {
                            state.stream_done = true;
                        }
                    } else if stream != 0 {
                        continue;
                    }
                    if end_headers {
                        self.decode_headers(stream);
                    }
                }
                0x9 => {
                    if let Some(state) = self.streams.get_mut(&stream) {
                        state.header_block.extend_from_slice(&payload);
                    }
                    if flags & END_HEADERS != 0 {
                        self.decode_headers(stream);
                    }
                }
                0x3 => {
                    let Ok(bytes) = payload.as_slice().try_into() else {
                        self.fail_stream(stream, "invalid http2 stream reset payload");
                        continue;
                    };
                    let code = u32::from_be_bytes(bytes);
                    self.fail_stream(stream, &format!("http2 stream reset (code={code})"));
                    // REFUSED_STREAM explicitly says the request was not processed.
                    if code == 7 {
                        if let Some(state) = self.streams.get_mut(&stream) {
                            state.retryable = true;
                        }
                    }
                }
                0x4 => {
                    if flags & ACK == 0 {
                        self.apply_settings(&payload);
                        control.extend(Self::settings_ack());
                    }
                }
                0x6 => {
                    if flags & ACK == 0 {
                        control.extend(frame(0x6, ACK, 0, &payload));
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
            let done_ids: Vec<u32> = self
                .streams
                .iter()
                .filter(|(_, state)| state.stream_done)
                .map(|(id, _)| *id)
                .collect();
            for id in done_ids {
                self.finish_body(id);
            }
            if self.conn_error.is_some() {
                break;
            }
        }
        self.sync_focus();
        control
    }

    fn fail_stream(&mut self, id: u32, message: &str) {
        if let Some(state) = self.streams.get_mut(&id) {
            if state.error.is_none() {
                state.error = Some(message.into());
            }
            state.stream_done = true;
        }
    }

    fn sync_focus(&mut self) {
        if let Some(state) = self.streams.get(&self.stream_id) {
            self.status = state.status;
            self.headers_done = state.headers_done;
            self.stream_done = state.stream_done;
            self.headers.clone_from(&state.headers);
            self.truncated = state.truncated;
            if state.stream_done {
                self.body.clone_from(&state.body);
            }
        } else {
            self.stream_done = true;
        }
    }

    fn encode_request(&mut self, url: &url::Url, ua: &str, extra: &[(String, String)]) -> Vec<u8> {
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
        let mut owned = Vec::with_capacity(8 + extra.len());
        owned.push((b":method".to_vec(), b"GET".to_vec()));
        owned.push((b":scheme".to_vec(), url.scheme().as_bytes().to_vec()));
        owned.push((b":authority".to_vec(), authority.into_bytes()));
        owned.push((b":path".to_vec(), path.into_bytes()));
        owned.push((b"user-agent".to_vec(), ua.as_bytes().to_vec()));
        owned.push((
            b"accept-encoding".to_vec(),
            b"gzip, deflate, br, zstd".to_vec(),
        ));
        for (name, value) in crawl4rs_core::document_request_headers(extra) {
            owned.push((name.as_bytes().to_vec(), value.as_bytes().to_vec()));
        }
        for (name, value) in extra {
            if hop_by_hop(name) {
                continue;
            }
            owned.push((
                name.as_bytes().to_ascii_lowercase(),
                value.as_bytes().to_vec(),
            ));
        }
        self.encoder
            .encode(owned.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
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
            if id == 1 {
                self.decoder.set_max_table_size(val as usize);
            } else if id == 3 {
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
        if stream != 0 {
            if let Some(state) = self.streams.get_mut(&stream) {
                state.stream_taken += n;
                if state.stream_taken >= WINDOW_STEP {
                    let inc = state.stream_taken as u32;
                    state.stream_taken = 0;
                    control.extend(frame(0x8, 0, stream, &inc.to_be_bytes()));
                }
            }
        }
    }

    fn decode_headers(&mut self, stream: u32) {
        let block = {
            let Some(state) = self.streams.get_mut(&stream) else {
                return;
            };
            state.headers_done = true;
            std::mem::take(&mut state.header_block)
        };
        match self.decoder.decode(&block) {
            Ok(list) => {
                let Some(state) = self.streams.get_mut(&stream) else {
                    return;
                };
                for (name, value) in list {
                    if name.as_slice() == b":status" {
                        if state.status == 0 {
                            if let Ok(text) = std::str::from_utf8(&value) {
                                if let Ok(code) = text.parse::<u16>() {
                                    state.status = code;
                                }
                            }
                        }
                        continue;
                    }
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
    }

    fn finish_body(&mut self, stream: u32) {
        let Some(state) = self.streams.get_mut(&stream) else {
            return;
        };
        if state.body_decoded || !state.stream_done || !state.headers_done || state.error.is_some()
        {
            return;
        }
        state.body_decoded = true;
        let encoding = state
            .headers
            .iter()
            .find(|(name, _)| name == "content-encoding")
            .map(|(_, value)| value.clone());
        if let Some(encoding) = encoding {
            if let Ok(out) = decode_full(Some(encoding.trim()), &state.body) {
                state.body = out;
            }
        }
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
        let mut state = StreamState::new();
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
        let bytes = machine.request_bytes(&url, "ua", &[]);
        assert!(bytes.starts_with(PREFACE));
        assert_eq!(frames_of(&bytes), vec![(0x4, 0), (0x8, 0), (0x1, 1)]);
    }

    #[test]
    fn status_headers_and_padded_priority() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[]);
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
    fn ping_is_acked_and_window_opens_after_data() {
        let url = url::Url::parse("https://example.com/").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[]);
        let ping = frame(0x6, 0, 0, b"01234567");
        let ack = machine.push(&ping);
        assert_eq!(ack, frame(0x6, ACK, 0, b"01234567"));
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
        let _ = machine.request_bytes(&url, "ua", &[]);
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
        machine.request_bytes(&url, "ua", &[]);
        machine.request_bytes(&url, "ua", &[]);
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
        let _ = machine.request_bytes(&url, "ua", &[]);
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
        let first = machine.request_bytes(&first_url, "crawl4rs-test", &[]);
        assert!(first.starts_with(PREFACE));
        respond(&mut machine, "200", &[], b"one", false);
        assert!(machine.can_reuse());
        let second = machine.request_bytes(&second_url, "crawl4rs-test", &[]);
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
        let first = machine.request_bytes(&first_url, "ua", &[]);
        assert!(first.starts_with(PREFACE));
        assert!(machine.can_open());
        let second = machine.request_bytes(&second_url, "ua", &[]);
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
        let _ = machine.request_bytes(&first_url, "ua", &[]);
        let _ = machine.request_bytes(&second_url, "ua", &[]);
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
    fn refused_stream_is_retryable_but_protocol_reset_is_terminal() {
        for (code, retryable) in [(7u32, true), (1, false)] {
            let mut machine = H2Machine::new();
            machine.request_bytes(&url::Url::parse("https://example.com/").unwrap(), "ua", &[]);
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
        let _ = machine.request_bytes(&url, "ua", &[]);
        let mut payload = Vec::new();
        payload.extend_from_slice(&3u16.to_be_bytes());
        payload.extend_from_slice(&1u32.to_be_bytes());
        let ack = machine.push(&frame(0x4, 0, 0, &payload));
        assert_eq!(ack, H2Machine::settings_ack());
        assert!(!machine.can_open());
    }

    #[test]
    fn gzip_body_is_decoded() {
        let url = url::Url::parse("https://example.com/g").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[]);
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
        assert_eq!(machine.body, b"gzip-body");
        assert!(
            machine
                .headers
                .iter()
                .any(|(k, v)| k == "content-encoding" && v == "gzip")
        );
    }
}
