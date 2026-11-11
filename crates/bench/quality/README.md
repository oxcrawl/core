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
