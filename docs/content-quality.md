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
Unscoped cleaned Markdown omits a header outline when it exactly duplicates
the ordered labels and same-page targets of a navigation landmark.

Markdown output uses GFM with existing math, footnotes, alerts, and diagram
fences. A layout table that only wraps another table in one cell is unwrapped so
the inner table can produce native Markdown links. A legacy zero-spacing
single-column page layout with nested tables is rendered as ordered content
blocks. Repeated borderless discussion rows also render their prose as Markdown
with working links and quotes. Empty column spacers can use blank Markdown cells. Complex data tables
retain safe HTML for meaningful spans or nested blocks. Code keeps indentation,
blank lines, and literal entity spellings.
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
JSON media types, including `application/*+json`, retain the decoded payload
in default Markdown output. JSON defaults to UTF-8, and literal HTML inside a
string remains text. Invalid and truncated JSON report a failure before
extraction.
NDJSON validates each nonblank record and retains the original line separators.
When the response cap cuts off a stream, it keeps records through the last
line break and marks the result truncated. A response without a complete
record reports `incomplete_body`.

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

`css_selector` retains all matching regions in document order, including the
table or list structure around them. Overlapping regions appear once.
`excluded_selector` matches against the original document, so it can refer to
ancestors of the excluded element. Base URL, title, meta tags, language,
canonical, alternates, and JSON-LD remain sourced from the original document.
Processing retains an additional DOM when selection changes the document.
A missing content selector retains the document scope and reports
`css_selector_no_match_fallback`. Invalid selectors report
`invalid_css_selector` or `invalid_excluded_selector`. Responsive media URL
tokens retain embedded commas; data URL payload fragments are not treated as
relative image URLs.

For HTML, `target_elements` focuses Markdown and fit HTML on all matching
regions in document order. Overlapping matches appear once. Cleaned and fit
Markdown apply the usual exclusions inside the selected regions. Cleaned HTML,
links, media, tables, and document metadata retain the existing page scope.
Invalid entries emit `invalid_target_element_selector`. If no selector matches,
Markdown uses the usual source and emits `target_elements_no_match_fallback`.
Empty matched regions emit `empty_target_elements`. Automatic browser recovery
uses these warnings to reject a render that has no requested target content.

Further quality work should be driven by representative site fixtures. Encoding,
Markdown structure, selection context, URL resolution, media candidates, and
fallback diagnostics can be checked deterministically offline. Browser rendering
can recover client-rendered content, but requires Chromium-image validation and
bounded escalation budgets. Site-specific selectors need drift monitoring;
aggressive boilerplate removal risks losing short or navigation-heavy content.
LLM extraction and OCR require separate accuracy, latency, and cost evaluation
before becoming defaults. Existing retry/pacing and robots restrictions remain
the acquisition contract. None of these parser checks establish production
transport compliance or replica capacity.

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

Model-backed extraction uses the complete Markdown when the source response
is complete and the publisher permits AI input. The independent fit HTML cap
still reports `fit_html_truncated` in the result.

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

### Live-site investigation (2026-11-11–12, Asia/Singapore)

The reproducible [bench and evidence format](../crates/bench/quality/README.md)
and [per-page results](../crates/bench/quality/results.json) cover sixteen URLs:
the twelve original samples plus four explicitly labelled replacements. Thirteen
pages obtained usable rendered references after repairs; original failures remain
in the report. Page jobs were sequential, admission capped at two, origin pacing
at one request/second, page budgets at thirty seconds and retries at one. The
browser used the same crawler identity/language and a measured 1280×900 viewport.
No regional service or production deployment was involved.

Across those thirteen browser references, raw body block matches were 111/115,
link precision 226/226, link recall 178/191, image-candidate URL precision 44/44,
and image-candidate recall 34/42. These are sampled aggregate counts, not whole-page
coverage or per-page acceptance. Wikipedia's English/Chinese/Japanese pages miss
maintenance boxes, editing/authority-navigation links and decorative notice icons
because existing cleaning intentionally removes them. Several per-page recall
goals therefore remain unmet; the report retains these misses without lowering
thresholds. Titles and sampled block order matched all thirteen references.

The JavaScript Quotes page matched 0/10 body blocks in HTTP-only mode and 10/10
in Browser and Auto modes; Auto recorded `javascript_shell` escalation. Books
Travel retained all eleven sampled covers and the detail page its one cover.
All twelve loaded `currentSrc` samples were extracted. NASA retained twenty
sampled image URLs, but none of those images had loaded at the capture instant;
this does not establish image download/display success. Default output also
retains some source navigation and repeated labels, notably on MDN. This run does
not establish universal main-content-only extraction or image-pixel fidelity.

Repairs found by the investigation include recycling selected io_uring buffers
on discarded/late receive completions; retaining an authorized main document when
optional subresources fail robots checks (while still blocking those resources);
setting the actual CSS viewport rather than only the outer window size; and
servicing CDP authorization events during explicit render delays. The last issue
was reproduced by an asynchronous local article that remained at its placeholder
despite a two-second wait. A real Chromium regression now receives its body.
NASA's analytics-robots failure no longer discards its news document, and the
latest live run succeeds. Thirty-two pre-existing saved processor snapshots
replayed identically after the transport/diagnostic repairs. Live acquisition
rechecks are separate observations; deterministic tests establish the repaired
lifecycle behavior.

GitHub and Books homepages still exceed the fixed browser budget; no completed
transport error establishes a narrower cause. Unsplash returns upstream HTTP 401
at an access-restriction redirect; subsequent Browser/Auto requests are blocked
by cooldown without another upstream request. NASA HTTP additionally showed an
intermittent TLS decryption failure on one recheck, while other attempts succeeded;
no certificate bypass or speculative TLS workaround was introduced. Detailed
records distinguish those cases from empty source bytes and from parsing errors.
The existing public failure reason now carries stage/mode/URL/budget/last-error
context, and empty HTTP responses carry status, final URL and byte count rather
than an unsupported anti-bot attribution. The frontend placeholder text mentioned
in the request does not exist in this repository; consumers must retain the
backend reason instead of replacing it with a generic empty-content message.

Validation includes core/html/extract tests, the HTML quality corpus, five local
HTTP/Chromium integrations (including viewport and asynchronous-render checks),
nine browser tests including the live guarded-navigation test, workspace library
tests, source/dependency gates and fetch-ring syscall verification. Kernel buffer
ownership, malformed TLS bursts, protocol reuse and cancellation tests pass.
Existing owned I/O debt remains. These checks do not certify excluded third-party
transports, live regional failover or 128-replica capacity.
