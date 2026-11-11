# Content quality

The pipeline decodes response bytes once, then processes HTML, native Markdown,
plain text, or feeds. The default favors preserving source content. It does not
translate text, call an LLM, or require external services.

## Encodings and languages

Encoding precedence is BOM, a recognized HTTP charset, a recognized HTML meta
charset in the first 1024 bytes, valid UTF-8, then chardetng detection. HTML meta
attributes are parsed as HTML rather than scanned for arbitrary `charset=` text.
The original response headers remain available on the result.

Shared Unicode boundaries are used for pruning, BM25, passages, and extraction
chunks. CJK and Thai/Lao continuous text receives grapheme-safe units; CJK search
also uses adjacent units. Search normalizes NFKC and Unicode lowercase; source
output is never normalized. This is not dictionary-based segmentation. Chunk
sizes are text units, not model tokens, and chunks retain original punctuation
and spacing. `word_count_threshold` does not delete individual text nodes from
raw/cleaned Markdown; content filtering operates on complete blocks.

Existing request headers can select `Accept-Language`. The default request
language remains unchanged. Metadata records declared `lang`, `dir`,
`content-language`, and JSON-encoded `hreflang` alternatives without guessing a
language when declarations are absent.

## HTML and Markdown

The HTML5 DOM supplies repaired nesting, complete entity decoding, and the token
view used for cleaning/extraction. A narrow compatibility pass preserves literal
unknown tags inside legacy preformatted code. Orphaned `noscript` handling and
GitHub repository extraction remain supported. CSS exclusions detach actual DOM
nodes instead of matching reserialized snippets against source strings.

Markdown output uses GFM with existing math, footnotes, alerts, and diagram
fences. Complex tables retain safe HTML instead of flattening spans or nested
blocks. Code keeps indentation, blank lines, and literal entity spellings.
Citations and `only_text` use Markdown parser events, so code links and literal
punctuation are not rewritten as prose links or removed as formatting.

`text/markdown` and `text/x-markdown` select native Markdown. `.md` and
`.markdown` URL paths also select it when MIME is empty or `text/plain` and the
content does not begin as an HTML document/block. Explicit HTML MIME takes
precedence over the filename. Native raw Markdown retains the decoded original;
its cleaned HTML is sanitized, while text, links, images, tables, and fit output
are derived from its parsed structure. Plain text is preserved literally.
Text documents do not need an HTML body tag to be successful. HTTP restrictions
are still checked.

`markdown_source` continues to choose raw, cleaned, or fit output. For native
Markdown, raw/cleaned selection returns the original Markdown; fit selection
returns generated filtered output. Empty pruning falls back to cleaned content
and records a warning. Explicit BM25 queries with no matches retain empty fit
output. The existing 300,000-byte fit HTML cap remains UTF-8 safe and is reported;
fit Markdown is generated from the complete selected content.

Links resolve against the final URL and a valid HTTP(S) base. Display links can
include mail and telephone links; crawl traversal accepts HTTP(S) only. Media
extraction retains responsive and lazy-load candidates and associates `source`
with picture, video, or audio parents. Canonical URLs are metadata, not implicit
redirects. Metadata also contains Open Graph values and JSON-encoded `json_ld`.

## Result contract

`CrawlResult.content_quality` and `PageDocument.content_quality` are optional,
backward-compatible JSON fields. Older serialized results deserialize with
`None`. The worker CLI serves these same HTTP/document models; no extra CLI flag
is required. Cache and wire serialization carry the diagnostics automatically.
The public document schema includes the typed diagnostics.

A present quality object contains:

- `input_format`: `html`, `markdown`, `text`, or `feed`.
- `encoding` and `encoding_source`: actual decoder and `bom`, `http`, `meta`,
  `utf8`, or `detected` provenance.
- `decoding_errors`: whether decoding required error replacement.
- `replacement_characters`: count of U+FFFD in decoded output, including literal
  source U+FFFD characters.
- `truncated`: whether response bytes or fit HTML were truncated.
- `warnings`: recoverable issues such as `unknown_http_charset`,
  `decoding_replacement`, `filter_empty_fallback`, `fit_html_truncated`,
  `invalid_json_ld`, or Markdown conversion fallback.

Conversion errors fall back to readable text with a warning rather than silently
returning an empty Markdown result. Processing metadata exposes input format and
warnings for direct processor callers; encoding diagnostics belong to the
pipeline decoding boundary.

## Verification

Offline tests cover multilingual fixtures, legacy encodings, BOM precedence,
malformed HTML, multi-codepoint entities, code whitespace, GFM, complex tables,
relative links, lazy media, pruning/BM25 behavior, and old-cache deserialization.
The local HTTP test exercises HTML, Markdown, plain text, feeds, and GB18030.

Run:

```sh
cargo test -p crawl4rs-core -p crawl4rs-html -p crawl4rs-extract
cargo test -p crawl4rs --test http_crawl
cargo test --workspace
cargo build --release -p crawl4rs-html --example quality_profile
/usr/bin/time -f 'peak_rss_kib=%M' target/release/examples/quality_profile 100000 30
/usr/bin/time -f 'peak_rss_kib=%M' target/release/examples/quality_profile 1000000 10
```

The benchmark uses fixed multilingual HTML with lists, code, and links; it warms
one page, then measures processing without networking. Peak RSS includes the
whole process and allocator. It is a local microbenchmark, not a production
throughput estimate.

### Local measurement (2026-11-11)

Compared the pre-change `6bc2620` HTML/core implementation with this content
quality implementation, using the same release-mode example and this host.
Three runs were interleaved per variant; numbers below are medians.

For the 100,254-byte page (30 iterations/run), processing changed from 3.997 to
6.482 ms/page, and peak process RSS from 6,784 to 10,104 KiB. For the
1,000,384-byte page (10 iterations/run), processing changed from 40.906 to
68.414 ms/page, and peak RSS from 31,824 to 47,632 KiB. This is approximately
62–67% more processing time and 49% more peak memory in this corpus, reflecting
the additional HTML5 DOM, semantic extraction, and Markdown parsing. These costs
are explicit tradeoffs of the fidelity-first default, not a throughput gain.

The original GitHub/formula/noscript tests, the new offline quality corpus, and
local HTTP format routing pass. A whole-workspace run also exercises unrelated
policy/cache and server scheduling changes present in the shared worktree;
cache roundtrip and lane timing assertions have failed there. Live external
HTTPS tests additionally failed on robots.txt timeouts. These failures are not
counted as passing content-quality validation.

### Publish validation

The content-quality-only change was isolated from concurrent policy work before
publication. `cargo test --workspace --lib` passed in that isolated worktree,
as did the two local HTTP tests and nine HTML quality integration tests. The
shared-worktree failures above do not reproduce in this isolated change.
