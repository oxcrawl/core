# Live content quality investigation

This bench runs the real `Crawler` pipeline with io_uring HTTP and guarded
Chromium. It does not use crawl4ai, a regional control plane, or production
credentials. `sites.json` contains the twelve original pages and four explicit
replacement pages; original failures are retained. Roots describe the reference
content region, not a production extraction override.

```sh
cargo run -p crawl4rs-cli --bin oxcrawl-worker -- probe-io
cargo build -p crawl4rs-bench --bin crawl4rs-quality
target/debug/crawl4rs-quality capture crates/bench/quality/sites.json target/quality-live-run
target/debug/crawl4rs-quality replay target/quality-live-run before
python3 crates/bench/quality/evaluate.py target/quality-live-run before
python3 crates/bench/quality/diagnose.py target/quality-live-run
# After a repair, replay the SAME saved decoded HTML, without fetching again.
target/debug/crawl4rs-quality replay target/quality-live-run after
python3 crates/bench/quality/evaluate.py target/quality-live-run after
python3 -m unittest discover -s crates/bench/quality -p 'test_*.py'
```

Use a new output directory for a new live run. An optional final capture
argument selects one site ID. Existing `result.json` files are never overwritten.
Record before replays before changing code. A replay tests processing only;
network lifecycle repairs require separate live rechecks and deterministic
transport/policy regression tests. Live before/after timings are not paired
causal measurements because publishers and networks change.

## Artifacts and reference method

Each site/mode directory contains its manifest entry, compiled source hashes,
raw transport response bodies and their header/status/time/hash envelopes,
decoded HTML, Markdown, full result, and execution report. Successful Browser
runs additionally retain a viewport screenshot and a DOM API reference. Raw
transport bodies are after transport decompression; they are not TLS packet
captures. Failed requests cannot provide a response or screenshot they never
received. Robots requests are not captured by the page wrapper; errors retain
available policy evidence. Snapshots live under ignored `target/`, not in git.

The browser reference samples at most ten visible content blocks, twenty
content links and twenty images, with at most five noise blocks. Sampling is
uniform in DOM order; arrays and text sizes are capped. `root_found=false`
invalidates the reference rather than receiving a perfect score. The initial
site calibration found changed Python-blog markup and multiple Books header
wrappers; use the manifest's verified content roots.

The evaluator normalizes whitespace for body matching and percent encoding for
URL comparison; queries/fragments remain significant. It records block
occurrences and order, title agreement, link precision/recall, image URL
precision/recall, and loaded `currentSrc` recall separately. Responsive/hidden
image candidates are checked against an independent Python HTMLParser inventory
of rendered DOM attributes. This is URL extraction quality, not image download
success, pixel similarity, or a complete srcset conformance test. Inline SVG and
CSS background images are outside the img/source metric. Review screenshots,
DOM, Markdown and missing-item lists before accepting automatic scores.

No samples means N/A, never 100%. Wikipedia's reference region includes edit
links and maintenance/navigation boxes intentionally dropped by current cleaning
rules. Raw scores retain those misses and the report explains them; thresholds
are not silently lowered. Precision samples include all returned network-image
candidates, not just the browser-selected responsive size. The 95% body, 95%
precision and 90% recall goals are per applicable page, not a guarantee inferred
from an aggregate average.

## Bounds and failure presentation

Page jobs run sequentially, configured maximum admission is two, per-origin
pacing is one request per second, page budget is thirty seconds, and retries are
at most one. Browser subrequests use the existing bounded policy authorization
path (128 outstanding authorizations/leases). Requests retain the same identity,
TLS verification and robots policy; challenge/cooldown decisions are not bypassed.

`diagnose.py` writes per-page `diagnostic.json` and a combined `diagnostics.json`.
It distinguishes robots availability/denial, access restrictions/cooldowns,
DNS/TLS, receive-buffer exhaustion and deadlines using recorded evidence. It
includes exact errors, attempts, actual/final URLs when known, response sizes,
status provenance, elapsed time and uncertainty. Synthetic policy statuses are
not represented as observed upstream HTTP responses. Unknown causes stay unknown.

The `Empty content / No markdown came back for this URL` UI text is not present
in this repository. Consumers should display `PageDocument.card.block_reason`
with `PageDocument.execution`, not replace an acquisition failure with that
placeholder. The backend now includes deadline stage, mode, URL, attempts and
last completed error in that existing reason field. It also retains status,
final URL and response headers for restricted HTTP responses, and the offending
resource URL for fatal browser-policy errors. No public schema change is needed.

## Verification limits

Run core/html/extract tests, the HTML quality corpus, local HTTP/Chromium
integration tests, workspace library tests, source/dependency gates and
`scripts/trace-fetch-io.sh`. The transport fix additionally has kernel-buffer
ownership, burst, protocol and cancellation regression coverage. These checks do
not certify third-party transports, eliminate existing owned I/O debt, test a
live regional failover, or establish 128-replica capacity. No deployment is made.

The completed local investigation is summarized in `results.json`. To regenerate
that summary from the retained local runs:

```sh
python3 crates/bench/quality/report.py crates/bench/quality/results.json \
  target/quality-live target/quality-final target/quality-latest
```

The first directory supplies original failure history; later directories override
individual page/mode evidence. The latest four-page recheck follows the additional
render-delay and unavailable-subresource repairs. Source hashes are per capture,
so the shared worktree's concurrent changes cannot be mistaken for one immutable
build. Existing captures are not silently rewritten. `image_loaded_current_src_recall`
is specifically loaded browser-selected URLs, not every candidate or a screenshot
pixel match.


---

# English website quality investigation

`english-sites.json` fixes three public URLs for each of 30 English-language
sites, plus three Books/Quotes to Scrape controls. It is a representative corpus,
not a traffic ranking or a guarantee that these publishers permit collection.
Some news/media entries are section pages rather than permanent articles.
Denied URLs stay in the report; controls never replace mainstream failures.

## Acquisition

Build the bench binaries and freeze the pre-change processor binary before
editing production code:

```sh
cargo build --locked -p crawl4rs-bench --bin crawl4rs-quality --bin crawl4rs-english
cp target/debug/crawl4rs-quality target/english-quality-baseline
target/debug/crawl4rs-english crates/bench/quality/english-sites.json target/english-live
```

The last optional argument selects a site or one page ID, for example
`wikihow-3`. Use a **new output directory** for refetches; completed results are
intentionally reused when resuming the same directory.

The harness admits two page tasks, paces each host at one request per second,
uses a 30-second page deadline and at most one retry, and retains upstream
robots/cooldown rules. Browser attempts authorize at most 96 proposed requests;
each lane admits at most 16 transport invocations. Auto is measured without
browser-requiring options, so measurement does not change its dispatch.
HTTP policy denials skip subsequent modes with explicit `skipped.json` records.
No login, challenge bypass, paid proxy, or TLS-verification override is used.

HTTP payloads retain the core body cap; browser artifacts retain the existing
16 MiB cap. Chromium subrequest **count** is bounded, but these artifact limits
do not bound its aggregate on-wire subresource bytes. No aggregate browser byte
budget or Chromium transport compliance is claimed.

Each page/mode directory saves configuration provenance, raw completed response
bodies and headers, processed HTML/Markdown, result/quality diagnostics, and
browser DOM reference/screenshot when available. Failed transport invocations
also get records. JSONL request journals are written before HTTP dispatch and
after browser authorization; periodic aggregate ledgers aid inspection. Browser
authorizations and response policy hooks are observations, **not** exact
on-wire request counts. In particular document headers/body can invoke response
hooks separately. The initial interrupted run in this investigation has only
checkpointed aggregate evidence, so its request counts are lower bounds.

Ordinary artifact file I/O stays in this bench crate. Production acquisition
uses the existing io_uring engine and policy-controlled Chromium integration;
mandatory ring capability failure aborts startup without backend substitution.

## Offline comparison

After rebuilding the candidate processor, replay both versions against the
same saved, decoded processor inputs:

```sh
target/english-quality-baseline replay target/english-live before
target/debug/crawl4rs-english replay target/english-live after 3
python3 crates/bench/quality/english_report.py \
  crates/bench/quality/english-sites.json target/english-live before after
python3 -m unittest discover -s crates/bench/quality -p 'test_english_report.py'
```

Replay never fetches a URL or re-decodes saved HTML using its original charset.
Browser DOM samples are independent screening references, not complete ground
truth. Root-selector misses, absent references and failed requests remain
unevaluated rather than becoming zero-error observations. HTTP/browser
differences can reflect acquisition or time-dependent source changes; only
same-input processor comparisons establish parser changes.

`report.json` includes all planned page/mode pairs, pending/skipped entries,
acquisition categories, before/after content metrics, actual HTML links inside
definition blocks, processor timings and observational request counts. Structure
and correctness beyond sampled metrics require the focused regression fixtures
and manual review. Resource monitoring is optional:

```sh
python3 crates/bench/quality/resource_monitor.py PID target/english-live/resource-samples.jsonl
```

Its process-tree RSS sum double counts shared pages and monitoring may start
mid-run. Neither this sample, debug replay timings, nor a small public-site run
establishes production throughput or 128-replica capacity. Regional TiKV/S3,
leases, deployment and production data are outside this investigation.

The candidate adds `empty_extracted_content` to existing quality warnings when
HTML yields neither text nor Markdown. Acquisition success remains compatible;
the report treats such responses as empty content, not usable acquisitions.
Large script-heavy Google Maps shells remain a known Auto-detection limitation;
this diagnostic does not assert that browser recovery succeeded.
