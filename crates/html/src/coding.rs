use flate2::bufread::{DeflateDecoder, GzDecoder};
use std::io::{self, Read};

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
