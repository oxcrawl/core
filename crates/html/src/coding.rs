use flate2::bufread::MultiGzDecoder;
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
pub enum DecodeError {
    Invalid(String),
    UnsupportedCoding,
    LayerLimit,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::UnsupportedCoding => f.write_str("unsupported HTTP response content coding"),
            Self::LayerLimit => f.write_str("HTTP response content coding limit exceeded"),
        }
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
    decode_content_encodings(encoding, body, limit)
}

/// Content-Encoding field values in wire order, including repeated fields.
pub fn decode_content_encodings<'a>(
    encodings: impl IntoIterator<Item = &'a str>,
    body: &[u8],
    limit: usize,
) -> Result<Vec<u8>, DecodeError> {
    use std::borrow::Cow;

    const MAX_LAYERS: usize = 4;
    const MAX_INTERMEDIATE_BYTES: usize = 2 * crawl4rs_core::MAX_BODY_BYTES;
    let mut layers = Vec::with_capacity(MAX_LAYERS);
    for token in encodings.into_iter().flat_map(|value| value.split(',')) {
        let token = token.trim();
        if token.is_empty() || token.eq_ignore_ascii_case("identity") {
            continue;
        }
        if !["gzip", "x-gzip", "deflate", "br", "zstd"]
            .iter()
            .any(|coding| coding.eq_ignore_ascii_case(token))
        {
            return Err(DecodeError::UnsupportedCoding);
        }
        if layers.len() == MAX_LAYERS {
            return Err(DecodeError::LayerLimit);
        }
        layers.push(token);
    }
    let Some((inner, outer)) = layers.split_first() else {
        return Ok(body[..body.len().min(limit)].to_vec());
    };
    let mut data = Cow::Borrowed(body);
    for coding in outer.iter().rev() {
        let decoded = decode_layer(coding, &data, MAX_INTERMEDIATE_BYTES + 1)?;
        if decoded.len() > MAX_INTERMEDIATE_BYTES {
            return Err(DecodeError::LayerLimit);
        }
        data = Cow::Owned(decoded);
    }
    decode_layer(inner, &data, limit)
}

fn decode_layer(enc: &str, body: &[u8], limit: usize) -> Result<Vec<u8>, DecodeError> {
    if enc.eq_ignore_ascii_case("gzip") || enc.eq_ignore_ascii_case("x-gzip") {
        return read_up_to(MultiGzDecoder::new(body), limit);
    }
    if enc.eq_ignore_ascii_case("deflate") {
        return inflate_deflate(body, limit, true).or_else(|_| inflate_deflate(body, limit, false));
    }
    if enc.eq_ignore_ascii_case("br") {
        return read_up_to(brotli::Decompressor::new(body, 4096), limit);
    }
    if enc.eq_ignore_ascii_case("zstd") {
        return decode_zstd(body, limit);
    }
    Err(DecodeError::UnsupportedCoding)
}

fn decode_zstd(mut input: &[u8], limit: usize) -> Result<Vec<u8>, DecodeError> {
    use ruzstd::decoding::errors::{FrameDecoderError, ReadFrameHeaderError};
    use ruzstd::decoding::{FrameDecoder, StreamingDecoder};

    if input.is_empty() {
        return Err(DecodeError::Invalid("missing zstd frame".into()));
    }
    let mut frame = FrameDecoder::new();
    let mut output = Vec::new();
    for _ in 0..4096 {
        if input.is_empty() || output.len() == limit {
            return Ok(output);
        }
        let mut reader = match StreamingDecoder::new_with_decoder(&mut input, &mut frame) {
            Ok(reader) => reader,
            Err(FrameDecoderError::ReadFrameHeaderError(ReadFrameHeaderError::SkipFrame {
                length,
                ..
            })) => {
                input = input.get(length as usize..).ok_or_else(|| {
                    DecodeError::Invalid("incomplete zstd skippable frame".into())
                })?;
                continue;
            }
            Err(error) => return Err(DecodeError::Invalid(error.to_string())),
        };
        let room = limit - output.len();
        io::Read::read_to_end(&mut io::Read::take(&mut reader, room as u64), &mut output)
            .map_err(|error| DecodeError::Invalid(error.to_string()))?;
        if output.len() < limit
            && frame
                .get_checksum_from_data()
                .is_some_and(|expected| frame.get_calculated_checksum() != Some(expected))
        {
            return Err(DecodeError::Invalid("zstd frame checksum mismatch".into()));
        }
    }
    if input.is_empty() || output.len() == limit {
        return Ok(output);
    }
    Err(DecodeError::LayerLimit)
}

fn read_up_to(reader: impl io::Read, limit: usize) -> Result<Vec<u8>, DecodeError> {
    let mut out = Vec::new();
    io::Read::read_to_end(&mut io::Read::take(reader, limit as u64), &mut out)
        .map_err(|err| DecodeError::Invalid(err.to_string()))?;
    Ok(out)
}

fn inflate_deflate(body: &[u8], limit: usize, zlib: bool) -> Result<Vec<u8>, DecodeError> {
    use flate2::{Decompress, FlushDecompress, Status};
    let mut decoder = Decompress::new(zlib);
    let mut output = Vec::new();
    let mut buffer = [0; 8192];
    while output.len() < limit {
        let read_before = decoder.total_in() as usize;
        let written_before = decoder.total_out() as usize;
        let room = (limit - output.len()).min(buffer.len());
        let status = decoder
            .decompress(
                &body[read_before..],
                &mut buffer[..room],
                FlushDecompress::None,
            )
            .map_err(|error| DecodeError::Invalid(error.to_string()))?;
        let written = decoder.total_out() as usize - written_before;
        output.extend_from_slice(&buffer[..written]);
        if status == Status::StreamEnd {
            return if decoder.total_in() as usize == body.len() {
                Ok(output)
            } else {
                Err(DecodeError::Invalid(
                    "trailing bytes after deflate response".into(),
                ))
            };
        }
        if decoder.total_in() as usize == read_before && written == 0 {
            return Err(DecodeError::Invalid("incomplete deflate response".into()));
        }
    }
    Ok(output)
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

impl Default for BrotliDecoder {
    fn default() -> Self {
        Self::new()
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

impl Default for ZstdDecoder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn chunks(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
        bytes.chunks(3)
    }

    #[test]
    fn deflate_checks_both_wire_formats_and_requires_the_end_of_the_stream() {
        let body = b"Repeated response content ".repeat(500);
        let mut raw = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
        let mut zlib = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        raw.write_all(&body).unwrap();
        zlib.write_all(&body).unwrap();
        for mut wire in [raw.finish().unwrap(), zlib.finish().unwrap()] {
            assert_eq!(decode_full(Some("deflate"), &wire).unwrap(), body);
            assert_eq!(
                decode_up_to(Some("deflate"), &wire, 100).unwrap(),
                body[..100]
            );
            wire.pop();
            assert!(decode_full(Some("deflate"), &wire).is_err());
        }
    }

    #[test]
    fn combined_content_codings_are_removed_in_reverse_order() {
        let body = b"Complete body after decoding both layers";
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(body).unwrap();
        let mut wire = Vec::new();
        {
            let mut brotli = brotli::CompressorWriter::new(&mut wire, 4096, 5, 22);
            brotli.write_all(&gzip.finish().unwrap()).unwrap();
        }
        assert_eq!(decode_full(Some("gZiP, Br"), &wire).unwrap(), body);
        assert_eq!(decode_up_to(Some("gZiP, Br"), &wire, 8).unwrap(), body[..8]);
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

    #[test]
    fn zstd_reads_all_frames_and_rejects_an_incomplete_tail() {
        let first = b"First document section. ";
        let second = b"Final section in the next frame.";
        let compress = |input: &[u8]| {
            ruzstd::encoding::compress_to_vec(input, ruzstd::encoding::CompressionLevel::Fastest)
        };
        let mut encoded = compress(first);
        // An RFC 8878 skippable frame with two bytes of metadata.
        encoded.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 2, 0, 0, 0, 0xaa, 0xbb]);
        encoded.extend(compress(second));
        let expected = [first.as_slice(), second.as_slice()].concat();
        assert_eq!(decode_full(Some("zstd"), &encoded).unwrap(), expected);
        assert_eq!(
            decode_up_to(Some("zstd"), &encoded, first.len() + 3).unwrap(),
            expected[..first.len() + 3]
        );
        encoded.pop();
        assert!(decode_full(Some("zstd"), &encoded).is_err());
    }

    #[test]
    fn zstd_validates_the_optional_frame_checksum() {
        // Empty single-segment frame with the low 32 bits of XXH64("").
        let mut frame = [
            0x28, 0xb5, 0x2f, 0xfd, 0x24, 0, 1, 0, 0, 0x99, 0xe9, 0xd8, 0x51,
        ];
        assert!(decode_full(Some("zstd"), &frame).unwrap().is_empty());
        frame[12] ^= 1;
        assert!(decode_full(Some("zstd"), &frame).is_err());
    }
}
