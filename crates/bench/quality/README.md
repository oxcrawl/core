# Live content quality investigation

This bench runs the real `Crawler` pipeline with io_uring HTTP and guarded
Chromium. It does not use crawl4ai, a regional control plane, or production
credentials. `sites.json` contains the twelve original pages and four explicit
replacement pages; original failures are retained. Roots describe the reference
content region, not a production extraction override.

## Local HTTP performance

Run a fixed corpus of 2,000 generated HTML documents on Linux with io_uring.
The benchmark starts 16 HTTP origins on ephemeral loopback ports. Up to 16
warmup pages must pass the same status and content checks as timed pages.
Core retains its normal per-origin pacing. Use the same host, build profile,
page count, and Core configuration for repeat runs. Pass a number from 1 to
2,000 after `measure` for a smaller run.

```sh
OXCRAWL_ROBOTS_REDIS_URL= cargo run --release --locked -p crawl4rs-bench \
  --bin crawl4rs-biglocal -- measure
```

The JSON result includes batch wall time, verified pages per second, failures,
and fetch and processing p50, p95, and p99 for verified pages. Fetch time
includes waiting for the origin's request interval. Every URL must return HTTP 200 and its exact Markdown marker. Missing, duplicate,
and unexpected results make the command fail. The workload uses HTTP,
robots checks, cache bypass, one ring shard, and concurrency 16. The timings
cover the local crawler pipeline and fixture server. Regional queue latency and
horizontal capacity require a regional test.

To compare builds, run the same page count on the same host and keep the JSON
from several independent processes per build.

```sh
cargo build --release --locked -p crawl4rs-bench --bin crawl4rs-biglocal
python3 crates/bench/quality/repeat_loopback.py target/release/crawl4rs-biglocal \
  --pages 2000 --runs 5 > loopback-results.json
```

The report records the binary SHA-256, Linux kernel, CPU model and available
logical CPUs, and every raw trial. For complete trial sets it reports the
minimum, median, and maximum of throughput and of each trial's fetch and
processing p99. Any incomplete trial makes the combined command exit nonzero.

For the optional Crawl4AI comparison, install `scripts/requirements-compare.txt`
in a Python environment, then start `crawl4rs-biglocal serve` in one terminal
and run `CRAWL4AI_PYTHON=/path/to/python crawl4rs-biglocal compare` in another.
Both commands use the same local fixtures on ports 8765 through 8780. The
comparison prints a wall-time ratio only when both sides verify the full corpus.
Core retains its normal publisher pacing in the comparison. The ratio includes
any differences in scheduling and rate policy.

## Firecrawl public scrape-content dataset

Download the CSV export of the
[public dataset](https://huggingface.co/datasets/firecrawl/scrape-content-dataset-v1)
with its original `id`, `url`, and `truth_text` columns. The runner requires
1,000 unique row IDs, preserves the original URL schemes, and uses Core's local
pipeline with robots checks, zero data retention, cache bypass, a 30-second page
budget, at most one retry, and at most 12 in-flight page jobs. The publisher
rate is capped at one request per second per host. Auto uses guarded Chromium.
Run the two modes sequentially if collecting both.

```sh
cargo build --locked -p crawl4rs-bench --bin scrape-content
sha256sum dataset.csv target/debug/scrape-content > target/scrape-content-inputs.sha256
target/debug/scrape-content auto < dataset.csv \
  > target/scrape-content-auto-rows.jsonl 2> target/scrape-content-auto.log
```

The final log line reports the completed run. Stdout records one metrics row per
input, without retaining crawled bodies. Coverage uses at least 10% recall of the
reference words. Words are Unicode alphanumeric runs compared case-insensitively
with multiplicity. Rows without reference words are reported separately and
excluded from coverage, mean recall and mean F1. Failed deliveries with a
reference score zero. P95 uses nearest rank and includes failures. The log also
reports P95 for nonempty deliveries. These are Core's scoring and runtime
settings. Where `lie_text` is present, the runner also counts exact normalized
noise-phrase matches among nonempty deliveries.
Firecrawl's published figures used its own harness and acquisition
environment on the January 13, 2026 run.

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

The separate CI full-site comparison (`crawl4rs-site`) requires publisher
permission to retain full bodies. A successful policy decision restricting
retention to reference/immediate mode exits with status 78 and an explicit
`result: unavailable`; CI records a notice, not a benchmark pass. It does not
run crawl4ai on that site. Acquisition errors, missing policy decisions and
ordinary empty sitemaps still fail. This does not change the English corpus's
failure accounting or remove any URLs from it.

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
robots/cooldown rules. Browser attempts allow at most 96 policy grants (pending
proposals do not spend this budget; the core's 128 outstanding-guard cap still applies);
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

## Paired single-page acquisition regression

The current Auto classifier inspects full bounded HTML on the CPU executor;
large hydration data no longer prevents shell detection. That repair does not
guarantee browser recovery for Google Maps or any other publisher.

Freeze the baseline executable before production edits. Both executable versions
must include the same measurement-only `english.rs` mode-selection change. The
two source trees must use **separate Cargo target directories**; shared output
paths can reuse the wrong executable. The runner rejects identical binary hashes.
The optional fourth capture argument (`SITE` may be `all`) selects modes explicitly;
`http,auto` measures Auto for **every** manifest page without browser-only options.
Without this argument the original capture behavior is retained.

```sh
python3 crates/bench/quality/paired_acquisition.py \
  crates/bench/quality/english-sites.json \
  /absolute/path/to/baseline-english /absolute/path/to/candidate-english \
  target/single-page-paired
```

The runner processes one site at a time and alternates which version runs first.
Each process keeps the existing two-page admission, one request/second per origin,
30-second deadline and one retry. Each site/version invocation has a ten-minute
runner cap. Runs remain resumable with identical manifest/binary hashes; a changed
binary requires a new directory. Publisher policy skips and pending entries stay
in the denominators, with no invented latency. Controls remain separate.
An abnormal exit or site timeout preserves completed captures and continues the
remaining site/version jobs. The failure ledger records the error and missing
rows are marked `capture_failed`. The affected group has no technical failure
rate until capture completes. The command exits nonzero while a failed job
remains. Reinvoking it with the same frozen inputs fills missing captures.

`summary.json` includes per-URL evidence, nonempty-Markdown acquisition rates,
success-only and all-completed-request nearest-rank percentiles, plus P95 on the
subset that succeeded in **both** versions. This avoids calling faster failures a
latency improvement. These are observational local acquisition measurements;
they do not test independent body correctness, gateway/queue latency, durable
TiKV/S3 publication or regional capacity. Use same-input replays for processing
quality and deployment logs for durable single-page latency.

`both_content_verified_p95_ms` compares annotated pages only when both
versions pass their content checks and provide a timing. The field
`both_content_verified_timed_count` records that shared sample size.

Pages can specify `markdown_contains_any` with expected content fragments.
The report counts verified, failed and pending captures for those pages by mode
and version. A verified capture succeeds and contains at least one fragment in
raw Markdown after case folding and whitespace normalization. Each group gives
the number of pages with configured fragments. To score existing captures with
new markers, use `--report-only --summary-path /path/to/scored-summary.json`.
The report records both the capture manifest hash and the scoring manifest hash.
Keep the original URL and ID when scoring historical captures. When replacing a
retired page, assign the replacement a new ID and capture it separately. The
YouTube listing now uses YouTube Charts after the publisher retired Trending.
Historical reports retain their original listing URL.
The YouTube home and charts samples require a watch or individual Shorts URL.
For the home sample, the final destination must also remain the homepage.
The report counts successful structured video descriptions separately from the
overall nonempty-Markdown count.
`usable_after_content_checks` also requires configured markers on annotated
pages. This excludes pages whose output contains only navigation or a loading
indicator when the expected content is absent. Unannotated pages use the
nonempty-Markdown requirement.
For an identity-sensitive product page, `expected_final_path` checks the exact
path on the requested origin so a category redirect cannot satisfy that sample.
Use `markdown_contains_all` for required markers such as a place name and its
street address. The Google Maps place sample uses Google's documented Place ID
URL and requires both markers.

## Model input size

To measure model-input size on an existing paired run, use the completed
content-checked score and its original capture directory.

```sh
python -m pip install tiktoken==0.12.0
python crates/bench/quality/token_efficiency.py CAPTURE_ROOT SCORED_SUMMARY TOKEN_SUMMARY
```

The offline scorer counts retained HTML and raw Markdown using `o200k_base`.
It compares the same mainstream URLs per mode only when both versions pass
their configured content checks and have complete source and Markdown.
It reports total token reduction and the median per-page reduction alongside
the tokenizer version, the score hash and the excluded pairs. Each version
uses its own HTML capture. Token counts measure size, while content checks
remain limited to the selected markers.

## Technical failure target

The reliability target is **below 3% technical failures among pages without a
positively confirmed refusal**. Full-corpus success/failure remains available.
Explicit robots denial and core-confirmed access restriction/cooldown are listed
separately. DNS failure, unavailable robots, 404, empty Markdown and deadlines
remain technical failures; unknown permission never removes a failed page from
the denominator. An unfinished capture cannot pass the target. Mainstream pages
and controls retain separate results.

HTTP 418 by itself is not a confirmed refusal. The runtime can enforce a bounded,
complete canonical robots document that unconditionally disallows this crawler,
even on an error status; a complete ordinary 418 with no applicable rule allows the path. The report
uses explicit core denial reasons, including the originating HTTP result for a
skipped Auto mode, rather than interpreting every robots error as refusal.

The approved budget profile is 30 seconds normally and an explicit 90 seconds
for the three Hacker News URLs (published Crawl-delay: 30 seconds). The manifest
and each page's `run-config.json` retain this difference; the environment's
30-second value describes the default. All 93 URLs remain in the manifest.

```sh
python3 crates/bench/quality/capture_reliability.py \
  crates/bench/quality/english-sites.json /absolute/path/to/frozen-english \
  target/reliability-run
```

This single-binary capture keeps one resident runtime, two page jobs, existing
origin pacing and bounded retries, with a 30-minute outer harness cap. It makes
an absolute reliability measurement, not a causal before/after claim. Identical
manifest/binary hashes are required to resume. The report includes every refusal
and technical failure with its error evidence, as well as the stricter full-corpus
acquisition rate. Ordinary I/O remains confined to this bench tooling.

## Local 100,000-site paired benchmark

From the repository root, freeze a Tranco list by permanent ID and pin the
public suffix data used to deduplicate registrable domains. The November run
uses list 46YVX and seed 20261121. Each rank decile supplies 10,000 distinct
sites, including unreachable domains. The first 1,000 rows are a stratified
pilot and remain part of the full cohort.

```sh
p=target/live100k-reproduction
mkdir -p "$p"
curl -fLsS https://tranco-list.eu/download/46YVX/1000000 -o "$p/ranks.csv"
cp /usr/share/publicsuffix/public_suffix_list.dat "$p/suffix.dat"
python3 crates/bench/quality/live_paired.py freeze "$p/ranks.csv" 46YVX "$p/suffix.dat" "$p/sites.csv"
bash crates/bench/quality/build_live_pair.sh "$p" 78f168e
python3 crates/bench/quality/run_live_campaign.py "$p/sites.csv" "$p/round1" \
  "$p/baseline-build/release/live-worker" "$p/candidate-build/release/live-worker"
python3 crates/bench/quality/live_report.py "$p/sites.csv" "$p/round1"
```

The local benchmark journal stores metadata and shared per-origin admission.
Use the same output directory to resume an interrupted campaign with the same
inputs. Each 1,000-site wave recycles both workers. The two binaries contact
public sites using their own robots decisions, a common origin budget and a
persistent veto on paths already confirmed denied. Each version has one browser
slot. The seed determines the four measurement orders per site. An unavailable
robots file, an HTTP challenge and a paired veto have separate outcome fields.

The free run uses the local HTTP stack and Chromium. Its network counters and
Chrome RSS samples are host-wide; shared memory pages can be counted more than
once. Full-corpus success rates become available when each lane is complete.
Use `live_report.py --pilot` for the first thousand sites. Reported causes
include underlying DNS details even when the failure surfaced during robots
acquisition. The diagnostic journal contains no captured page bodies.

For the three-version comparison, add `--with-dns-fix` after the baseline
commit in the build command. Once the first full report is complete, run:

```sh
python3 crates/bench/quality/verify_live_fix.py "$p/sites.csv" "$p/round1" "$p/round2" \
  "$p/candidate-build/release/live-worker" "$p/optimized-build/release/live-worker" \
  crates/bench/quality/live_paired.py
```

The validation cohort samples up to 256 observed missing-family DNS failures
and 256 earlier successes. It preserves publisher refusals and cooldowns from
the first campaign. The subsequent full campaign uses the original 100,000
sites. In round two the report's baseline label denotes the original candidate;
the candidate label denotes the additional DNS adjustment.
