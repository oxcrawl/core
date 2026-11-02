use flate2::bufread::{DeflateDecoder, GzDecoder};
use std::io::{self, Read, Write};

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
    let enc = encoding.unwrap_or("").trim();
    if enc.is_empty() || enc.eq_ignore_ascii_case("identity") {
        return Ok(body.to_vec());
    }
    if enc.eq_ignore_ascii_case("gzip") || enc.eq_ignore_ascii_case("x-gzip") {
        let mut out = Vec::new();
        GzDecoder::new(body)
            .read_to_end(&mut out)
            .map_err(|err| DecodeError(err.to_string()))?;
        return Ok(out);
    }
    if enc.eq_ignore_ascii_case("deflate") {
        let mut out = Vec::new();
        DeflateDecoder::new(body)
            .read_to_end(&mut out)
            .or_else(|_| {
                out.clear();
                flate2::bufread::ZlibDecoder::new(body).read_to_end(&mut out)
            })
            .map_err(|err: io::Error| DecodeError(err.to_string()))?;
        return Ok(out);
    }
    if enc.eq_ignore_ascii_case("br") {
        let mut out = Vec::new();
        let mut reader = brotli::Decompressor::new(body, 4096);
        reader
            .read_to_end(&mut out)
            .map_err(|err| DecodeError(err.to_string()))?;
        return Ok(out);
    }
    if enc.eq_ignore_ascii_case("zstd") {
        let mut reader = ruzstd::decoding::StreamingDecoder::new(body)
            .map_err(|err| DecodeError(err.to_string()))?;
        let mut out = Vec::new();
        reader
            .read_to_end(&mut out)
            .map_err(|err| DecodeError(err.to_string()))?;
        return Ok(out);
    }
    Ok(body.to_vec())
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
    inner: brotli::DecompressorWriter<Vec<u8>>,
}

impl BrotliDecoder {
    pub fn new() -> Self {
        Self {
            inner: brotli::DecompressorWriter::new(Vec::new(), 4096),
        }
    }

    pub fn write(&mut self, data: &[u8]) {
        let _ = self.inner.write_all(data);
    }

    pub fn output(&self) -> &[u8] {
        self.inner.get_ref()
    }

    pub fn finish(self) -> Vec<u8> {
        match self.inner.into_inner() {
            Ok(buf) => buf,
            Err(buf) => buf,
        }
    }
}

/// Incremental zstd. Incomplete blocks stay buffered until the next write.
pub struct ZstdDecoder {
    dec: ruzstd::decoding::FrameDecoder,
    pending: Vec<u8>,
}

impl ZstdDecoder {
    pub fn new() -> Self {
        Self {
            dec: ruzstd::decoding::FrameDecoder::new(),
            pending: Vec::new(),
        }
    }

    pub fn write(&mut self, data: &[u8]) -> Vec<u8> {
        if !data.is_empty() {
            self.pending.extend_from_slice(data);
        }
        let mut out = Vec::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            if self.pending.is_empty() && self.dec.can_collect() == 0 {
                break;
            }
            match self.dec.decode_from_to(&self.pending, &mut buf) {
                Ok((read, written)) => {
                    if written > 0 {
                        out.extend_from_slice(&buf[..written]);
                    }
                    // ruzstd reports a 4-byte content checksum as read even when the
                    // source is still short of those bytes. Wait until they arrive.
                    if read > self.pending.len() {
                        break;
                    }
                    if read > 0 {
                        self.pending.drain(..read);
                    }
                    if read == 0 || written < buf.len() {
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
