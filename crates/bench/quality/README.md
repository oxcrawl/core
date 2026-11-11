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
