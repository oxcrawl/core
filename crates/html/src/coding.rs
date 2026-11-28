use flate2::bufread::{DeflateDecoder, GzDecoder};
use std::io;

// Keep one extra byte so the fetcher can distinguish a body at the exact limit.
const STREAM_OUTPUT_LIMIT: usize = crawl4rs_core::MAX_BODY_BYTES + 1;

/// In-memory sink for streaming response decoders.
#[derive(Default)]
pub struct BodyOutput(Vec<u8>);

impl BodyOutput {
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
}

impl io::Write for BodyOutput {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        let take = data.len().min(STREAM_OUTPUT_LIMIT - self.0.len());
        if take == 0 {
            return Err(io::Error::other("decoded response body limit reached"));
        }
        self.0.extend_from_slice(&data[..take]);
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub struct DecodeError(pub String);

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

/// Decode a finished body. Gzip is also inflated incrementally inside the uring engine.
pub fn decode_full(encoding: Option<&str>, body: &[u8]) -> Result<Vec<u8>, DecodeError> {
    decode_up_to(encoding, body, usize::MAX)
}

/// Decode at most `limit` bytes. Callers can read one extra byte to detect truncation.
pub fn decode_up_to(
    encoding: Option<&str>,
    body: &[u8],
    limit: usize,
) -> Result<Vec<u8>, DecodeError> {
    let enc = encoding.unwrap_or("").trim();
    if enc.eq_ignore_ascii_case("gzip") || enc.eq_ignore_ascii_case("x-gzip") {
        return read_up_to(GzDecoder::new(body), limit);
    }
    if enc.eq_ignore_ascii_case("deflate") {
        return read_up_to(DeflateDecoder::new(body), limit)
            .or_else(|_| read_up_to(flate2::bufread::ZlibDecoder::new(body), limit));
    }
    if enc.eq_ignore_ascii_case("br") {
        return read_up_to(brotli::Decompressor::new(body, 4096), limit);
    }
    if enc.eq_ignore_ascii_case("zstd") {
        let reader = ruzstd::decoding::StreamingDecoder::new(body)
            .map_err(|err| DecodeError(err.to_string()))?;
        return read_up_to(reader, limit);
    }
    Ok(body[..body.len().min(limit)].to_vec())
}

fn read_up_to(reader: impl io::Read, limit: usize) -> Result<Vec<u8>, DecodeError> {
    let mut out = Vec::new();
    io::Read::read_to_end(&mut io::Read::take(reader, limit as u64), &mut out)
        .map_err(|err| DecodeError(err.to_string()))?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn chunks(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
        bytes.chunks(3)
    }

    #[test]
    fn brotli_streams_in_small_writes() {
        let plain = b"brotli-body-streams-without-waiting-for-eof";
        let mut comp = Vec::new();
        {
            let mut writer = brotli::CompressorWriter::new(&mut comp, 4096, 5, 22);
            writer.write_all(plain).unwrap();
        }
        let mut dec = BrotliDecoder::new();
        for chunk in chunks(&comp) {
            dec.write(chunk);
        }
        let out = dec.finish();
        assert_eq!(out, plain);
        assert_eq!(decode_full(Some("br"), &comp).unwrap(), plain);
    }

    #[test]
    fn zstd_streams_in_small_writes() {
        let plain = b"zstd-body-streams-without-waiting-for-eof";
        let comp = ruzstd::encoding::compress_to_vec(
            &plain[..],
            ruzstd::encoding::CompressionLevel::Fastest,
        );
        let mut dec = ZstdDecoder::new();
        let mut out = Vec::new();
        for chunk in chunks(&comp) {
            out.extend(dec.write(chunk));
        }
        out.extend(dec.finish());
        assert_eq!(out, plain);
        assert_eq!(decode_full(Some("zstd"), &comp).unwrap(), plain);
    }
}

/// Incremental brotli. `output` grows as compressed bytes are written.
pub struct BrotliDecoder {
    inner: brotli::DecompressorWriter<BodyOutput>,
}

impl BrotliDecoder {
    pub fn new() -> Self {
        Self {
            inner: brotli::DecompressorWriter::new(BodyOutput::default(), 4096),
        }
    }

    pub fn write(&mut self, data: &[u8]) {
        let _ = io::Write::write_all(&mut self.inner, data);
    }

    pub fn output(&self) -> &[u8] {
        self.inner.get_ref().bytes()
    }

    pub fn finish(self) -> Vec<u8> {
        match self.inner.into_inner() {
            Ok(buf) | Err(buf) => buf.0,
        }
    }
}

/// Incremental zstd. Incomplete blocks stay buffered until the next write.
pub struct ZstdDecoder {
    dec: ruzstd::decoding::FrameDecoder,
    pending: Vec<u8>,
    produced: usize,
}

impl ZstdDecoder {
    pub fn new() -> Self {
        Self {
            dec: ruzstd::decoding::FrameDecoder::new(),
            pending: Vec::new(),
            produced: 0,
        }
    }

    pub fn write(&mut self, data: &[u8]) -> Vec<u8> {
        if !data.is_empty() {
            self.pending.extend_from_slice(data);
        }
        let mut out = Vec::new();
        let mut buf = [0u8; 8 * 1024];
        while self.produced < STREAM_OUTPUT_LIMIT {
            if self.pending.is_empty() && self.dec.can_collect() == 0 {
                break;
            }
            let room = buf.len().min(STREAM_OUTPUT_LIMIT - self.produced);
            match self.dec.decode_from_to(&self.pending, &mut buf[..room]) {
                Ok((read, written)) => {
                    if written > 0 {
                        out.extend_from_slice(&buf[..written]);
                        self.produced += written;
                    }
                    // ruzstd reports a 4-byte content checksum as read even when the
                    // source is still short of those bytes. Wait until they arrive.
                    if read > self.pending.len() {
                        break;
                    }
                    if read > 0 {
                        self.pending.drain(..read);
                    }
                    if written < room {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        out
    }

    pub fn finish(&mut self) -> Vec<u8> {
        self.write(&[])
    }
}
