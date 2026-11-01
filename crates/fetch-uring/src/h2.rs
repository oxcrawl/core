//! A single-stream HTTP/2 state machine driven by plaintext bytes.
//! The io_uring shard pushes socket bytes in and pulls frames out. No futures.

use hpack::{Decoder, Encoder};

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

#[derive(Default)]
pub struct H2Machine {
    inbound: Vec<u8>,
    header_block: Vec<u8>,
    pub status: u16,
    pub body: Vec<u8>,
    pub headers_done: bool,
    pub stream_done: bool,
    pub goaway: bool,
    decoder: Option<Decoder<'static>>,
}

impl H2Machine {
    pub fn new() -> Self {
        Self {
            decoder: Some(Decoder::new()),
            ..Self::default()
        }
    }

    pub fn opening_bytes(url: &url::Url) -> Vec<u8> {
        let mut out = PREFACE.to_vec();
        // SETTINGS with a large initial window and max frame size.
        let mut settings = Vec::new();
        settings.extend_from_slice(&4u16.to_be_bytes());
        settings.extend_from_slice(&16_777_215u32.to_be_bytes());
        settings.extend_from_slice(&5u16.to_be_bytes());
        settings.extend_from_slice(&(1u32 << 20).to_be_bytes());
        out.extend(frame(0x4, 0, 0, &settings));
        // Connection and stream window so a page can exceed 64 KiB.
        out.extend(frame(0x8, 0, 0, &16_777_215u32.to_be_bytes()));
        out.extend(frame(0x8, 0, 1, &16_777_215u32.to_be_bytes()));
        let block = encode_request(url);
        out.extend(frame(0x1, 0x4 | 0x1, 1, &block));
        out
    }

    pub fn settings_ack() -> Vec<u8> {
        frame(0x4, 0x1, 0, &[])
    }

    /// Feed plaintext. Returns control frames that must be written back.
    pub fn push(&mut self, data: &[u8]) -> Vec<u8> {
        self.inbound.extend_from_slice(data);
        let mut control = Vec::new();
        loop {
            if self.inbound.len() < 9 {
                break;
            }
            let len = ((self.inbound[0] as usize) << 16)
                | ((self.inbound[1] as usize) << 8)
                | self.inbound[2] as usize;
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
                    self.body.extend_from_slice(&payload);
                    if flags & 0x1 != 0 {
                        self.stream_done = true;
                    }
                }
                0x1 | 0x9 => {
                    self.header_block.extend_from_slice(&payload);
                    if flags & 0x4 != 0 {
                        self.decode_headers();
                        self.headers_done = true;
                    }
                    if flags & 0x1 != 0 {
                        self.stream_done = true;
                    }
                }
                0x3 => self.stream_done = true,
                0x4 => {
                    if flags & 0x1 == 0 {
                        control.extend(Self::settings_ack());
                    }
                }
                0x7 => self.goaway = true,
                _ => {}
            }
            let _ = stream;
        }
        control
    }

    fn decode_headers(&mut self) {
        let Some(decoder) = self.decoder.as_mut() else {
            return;
        };
        let block = std::mem::take(&mut self.header_block);
        if let Ok(headers) = decoder.decode(&block) {
            for (name, value) in headers {
                if name.as_slice() == b":status" {
                    if let Ok(text) = std::str::from_utf8(&value) {
                        if let Ok(code) = text.parse::<u16>() {
                            self.status = code;
                        }
                    }
                }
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

fn encode_request(url: &url::Url) -> Vec<u8> {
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
    let scheme = url.scheme().as_bytes().to_vec();
    let path_bytes = path.into_bytes();
    let authority_bytes = authority.into_bytes();
    let mut encoder = Encoder::new();
    encoder.encode([
        (&b":method"[..], &b"GET"[..]),
        (&b":scheme"[..], scheme.as_slice()),
        (&b":path"[..], path_bytes.as_slice()),
        (&b":authority"[..], authority_bytes.as_slice()),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preface_and_status_roundtrip() {
        let url = url::Url::parse("https://example.com/a").unwrap();
        let bytes = H2Machine::opening_bytes(&url);
        assert!(bytes.starts_with(PREFACE));
        let mut machine = H2Machine::new();
        let headers = encode_request(&url::Url::parse("https://example.com/").unwrap());
        // Build a response header block with a literal :status.
        let mut encoder = Encoder::new();
        let block = encoder.encode([(&b":status"[..], &b"200"[..])]);
        let frame_bytes = frame(0x1, 0x4 | 0x1, 1, &block);
        let data = frame(0x0, 0x1, 1, b"hi");
        // The HEADERS frame already has END_STREAM, so DATA is extra and also ends.
        let _ = headers;
        machine.push(&frame_bytes);
        machine.push(&data);
        assert_eq!(machine.status, 200);
        assert!(machine.headers_done);
        assert_eq!(machine.body, b"hi");
    }
}
