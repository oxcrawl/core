//! One HTTP/2 connection, driven by plaintext bytes.
//! The io_uring shard pushes socket bytes in and pulls frames out. No futures.
//! The HPACK encoder and decoder stay with the connection so later streams reuse them.

use crawl4rs_html::decode_full;
use hpack::{Decoder, Encoder};

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const END_STREAM: u8 = 0x1;
const ACK: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;
const WINDOW_STEP: usize = 32 * 1024;

pub struct H2Machine {
    inbound: Vec<u8>,
    header_block: Vec<u8>,
    pub status: u16,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub headers_done: bool,
    pub stream_done: bool,
    pub goaway: bool,
    error: Option<String>,
    decoder: Decoder<'static>,
    encoder: Encoder<'static>,
    next_stream: u32,
    stream_id: u32,
    preface_sent: bool,
    body_decoded: bool,
    conn_taken: usize,
    stream_taken: usize,
}

impl H2Machine {
    pub fn new() -> Self {
        Self {
            inbound: Vec::new(),
            header_block: Vec::new(),
            status: 0,
            body: Vec::new(),
            headers: Vec::new(),
            headers_done: false,
            stream_done: false,
            goaway: false,
            error: None,
            decoder: Decoder::new(),
            encoder: Encoder::new(),
            next_stream: 1,
            stream_id: 0,
            preface_sent: false,
            body_decoded: false,
            conn_taken: 0,
            stream_taken: 0,
        }
    }

    pub fn fatal(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// The connection can carry another request: the preface was sent, this
    /// stream finished cleanly, and the peer has not gone away.
    pub fn can_reuse(&self) -> bool {
        self.preface_sent
            && self.error.is_none()
            && !self.goaway
            && self.stream_done
            && self.status != 0
            && self.next_stream < 0x7fff_ffff
    }

    /// Bytes for the next request. The first call on a connection includes the
    /// preface, SETTINGS, and a connection-level WINDOW_UPDATE. Later calls
    /// only send HEADERS on the next odd stream id.
    pub fn request_bytes(&mut self, url: &url::Url, ua: &str, extra: &[(String, String)]) -> Vec<u8> {
        self.header_block.clear();
        self.status = 0;
        self.body.clear();
        self.headers.clear();
        self.headers_done = false;
        self.stream_done = false;
        self.body_decoded = false;
        self.stream_taken = 0;
        self.error = None;
        if self.goaway {
            self.error = Some("http2 connection is going away".into());
            return Vec::new();
        }
        let stream = self.next_stream;
        self.stream_id = stream;
        self.next_stream = stream.saturating_add(2);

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
        out
    }

    pub fn settings_ack() -> Vec<u8> {
        frame(0x4, ACK, 0, &[])
    }

    /// Feed plaintext. Returns control frames that must be written back.
    pub fn push(&mut self, data: &[u8]) -> Vec<u8> {
        if self.error.is_some() {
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
                self.error = Some("http2 frame too large".into());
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
                    if self.stream_id != 0 && stream != self.stream_id {
                        continue;
                    }
                    let Some(data) = data_block(flags, &payload) else {
                        self.error = Some("http2 bad data padding".into());
                        break;
                    };
                    self.body.extend_from_slice(data);
                    self.note_data(stream, payload.len(), &mut control);
                    if flags & END_STREAM != 0 {
                        self.stream_done = true;
                    }
                }
                0x1 => {
                    if self.stream_id != 0 && stream != self.stream_id {
                        continue;
                    }
                    let Some(block) = header_block(flags, &payload) else {
                        self.error = Some("http2 bad headers".into());
                        break;
                    };
                    self.header_block.extend_from_slice(block);
                    if flags & END_HEADERS != 0 {
                        self.decode_headers();
                    }
                    if flags & END_STREAM != 0 {
                        self.stream_done = true;
                    }
                }
                0x9 => {
                    if self.stream_id != 0 && stream != self.stream_id {
                        continue;
                    }
                    self.header_block.extend_from_slice(&payload);
                    if flags & END_HEADERS != 0 {
                        self.decode_headers();
                    }
                }
                0x3 => {
                    if stream == self.stream_id && !self.stream_done {
                        self.error = Some("http2 stream reset".into());
                        self.stream_done = true;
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
                    if !self.stream_done {
                        self.error = Some("http2 goaway before the response finished".into());
                    }
                }
                _ => {}
            }
            if self.stream_done {
                self.finish_body();
            }
            if self.error.is_some() {
                break;
            }
        }
        control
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
        owned.push((b"accept".to_vec(), b"*/*".to_vec()));
        owned.push((
            b"accept-encoding".to_vec(),
            b"gzip, deflate, br, zstd".to_vec(),
        ));
        for (name, value) in extra {
            if hop_by_hop(name) {
                continue;
            }
            owned.push((name.as_bytes().to_ascii_lowercase(), value.as_bytes().to_vec()));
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
            self.stream_taken += n;
            if self.stream_taken >= WINDOW_STEP {
                let inc = self.stream_taken as u32;
                self.stream_taken = 0;
                control.extend(frame(0x8, 0, stream, &inc.to_be_bytes()));
            }
        }
    }

    fn decode_headers(&mut self) {
        let block = std::mem::take(&mut self.header_block);
        self.headers_done = true;
        match self.decoder.decode(&block) {
            Ok(list) => {
                for (name, value) in list {
                    if name.as_slice() == b":status" {
                        if self.status == 0 {
                            if let Ok(text) = std::str::from_utf8(&value) {
                                if let Ok(code) = text.parse::<u16>() {
                                    self.status = code;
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
                    self.headers.push((key, val));
                }
                if self.status == 0 && self.error.is_none() {
                    self.error = Some("http2 response missing :status".into());
                }
            }
            Err(_) => {
                self.error = Some("http2 header decode failed".into());
            }
        }
    }

    fn finish_body(&mut self) {
        if self.body_decoded || !self.stream_done || !self.headers_done || self.error.is_some() {
            return;
        }
        self.body_decoded = true;
        let encoding = self
            .headers
            .iter()
            .find(|(name, _)| name == "content-encoding")
            .map(|(_, value)| value.clone());
        if let Some(encoding) = encoding {
            if let Ok(out) = decode_full(Some(encoding.trim()), &self.body) {
                self.body = out;
            }
        }
    }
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
    use flate2::write::GzEncoder;
    use flate2::Compression;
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

    fn respond(machine: &mut H2Machine, status: &str, headers: &[(&[u8], &[u8])], body: &[u8], end_on_headers: bool) {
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
        assert!(machine.fatal().unwrap().contains("goaway"));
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

    #[test]
    fn gzip_body_is_decoded() {
        let url = url::Url::parse("https://example.com/g").unwrap();
        let mut machine = H2Machine::new();
        let _ = machine.request_bytes(&url, "ua", &[]);
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(b"gzip-body").unwrap();
        let gz = enc.finish().unwrap();
        respond(&mut machine, "200", &[(b"content-encoding", b"gzip")], &gz, false);
        assert_eq!(machine.status, 200);
        assert_eq!(machine.body, b"gzip-body");
        assert!(machine
            .headers
            .iter()
            .any(|(k, v)| k == "content-encoding" && v == "gzip"));
    }
}
