# Crawling operation semantics

The operation determines URL scheduling; scrape options determine how each page
is fetched and transformed. Async execution, browser rendering, extraction,
and returning links do not by themselves make an operation a crawl.

- **Scrape** (`CrawlService::fetch_page`): process one supplied URL and return one
  page document. Ignore traversal options (`deep`, `adaptive`); never seed
  sitemaps or schedule links. Redirects, retries, browser escalation, and page
  resources remain part of processing that page.
- **Batch scrape** (`CrawlService::batch_scrape`): asynchronously process the
  explicit URL list only. Ignore traversal options before validation and page
  budgeting. The existing regional frontier may deduplicate repeated URLs.
- **Crawl** (`CrawlService::crawl`): start at one seed and discover pages within
  configured depth, path, domain, sitemap, and page limits. Use existing bounded
  deep defaults when omitted (depth 1, 50 pages, subdomains enabled); do not select adaptive search.
  Every fetched page uses the same page processing pipeline as scrape.
  Regional admission returns `invalid_options` for local traversal settings
  such as non-default `deep.strategy`, `url_patterns`, `keywords`, and
  `score_threshold`. Regional path filtering uses `include_paths` and
  `exclude_paths`. Both lists must compile as bounded regex sets before
  admission. Regional jobs retain progress by job ID and reject local
  `checkpoint_path` and `resume` options.
- **Map** (`CrawlService::map_links`): discover URLs and return only links, not
  page documents. Admit queues a leased regional HTTP operation. Discovery may
  fetch the seed page and sitemaps. The current
  implementation is limited to those sources; it does not promise a complete
  site inventory or Firecrawl's search index coverage.

General admission stores `webhook_url` as crawl metadata. Observe worker
completion through crawl status and results. Callers using the separate
`crawl4rs_control::deliver` helper have 10 seconds for address screening
and receipt of the HTTP response headers.

Discovery accepts XML sitemap indexes, XML URL sets, and one-URL-per-line
sitemaps, including gzip files. XML locations retain escaped query delimiters.
Each fetched sitemap must be complete. Discovery logs individual failures and
keeps URLs collected from other sitemaps within the same deadline. Each run
admits up to 100 distinct sitemap locations and retains up to 100,000 distinct
page URLs totaling at most 8 MiB of URL text. A local recursive crawl at
frontier capacity continues with the pages
already queued.

Public-only and unrestricted robots lookups have separate cache entries and
revalidation metadata. A crawl uses the rules and delays observed under its
own network scope. Each scope holds up to 1,024 origins. Only idle, expired
entries with no remaining robots delay can be evicted. New lookups report
`robots_unavailable` when every entry is protected. Once a known policy has
been evicted, missing or unreachable rules without a cached policy also report
`robots_unavailable` in that scope.
For each network request, allow rules, content signals, and publisher spacing
come from one robots snapshot. Browser regional admission uses the spacing
captured in that request's origin lease.

Core replicas share verified public robots rules through Redis when reachable.
The default endpoint is `redis://127.0.0.1:6379/0` with namespace `core-local`.
Core uses `OXCRAWL_ROBOTS_REDIS_URL` and `OXCRAWL_ROBOTS_REDIS_NAMESPACE`
when set, and otherwise uses `OXCRAWL_REDIS_URL` and `OXCRAWL_REDIS_NAMESPACE`
if present. An empty effective URL disables Redis. Use a separate namespace
for each region, egress policy, and approved-source manifest. Process-local
hits stay in memory. On a cold public lookup, Core checks Redis before
fetching the origin. Keys separate origins, crawler user agents, and signed versus
unsigned-probe configurations. Approved-source lookups use a separate key
scope and still validate origin approval on every lookup. Unrestricted network
lookups use their existing local path.

Redis stores complete, directly fetched successful policies and their
validators. Redirects, failures, partial responses, Retry-After responses,
and responses with a Vary header or any Cache-Control field marked private,
no-store, or no-cache use the local path.
Workers using the current key version warm their shared cache as policies are
re-fetched. Entries written under the earlier key version expire normally.
The shared entry retains the original one-hour expiry, and local publisher
pacing still applies. Redis commands have a 30 ms budget and fall back to
normal robots acquisition on a miss, timeout, or invalid entry. Monitor
`robots_redis_hit`, `robots_redis_miss`, and `robots_network_probe` to
compare reuse and origin traffic.
Each process holds up to 4,096 local origin pacing slots. An idle slot becomes
reusable after its scheduled wait ends. Existing origins keep their slots while
requests hold or wait for them. Pacing admission returns `origin_budget_unavailable`
for a new origin if every slot is still in use or paced.
The local token limiter keeps 128 buckets in each of 32 shards. A saturated
shard admits a new origin only after a resident bucket could have fully
refilled at the slowest supported rate. The wait counts against the crawl's
existing deadline.
Each process tracks up to 4,096 exact publisher cooldowns. When all are
active, additional origins share one of 64 local cooldown buckets until the
recorded waits expire. Regional updates carry the responding origin's observed
delay, so a local bucket collision can delay another origin locally without
publishing that shared delay to TiKV.

## Synchronous page latency

Single-page requests return the document, not an admission receipt. Distributed
requests retain the regional frontier and fenced durable publication path.
Independent artifact uploads (at most four per group) and body reads (at most
three per page) run concurrently within existing lane admission bounds. Writes
finish before the page is published; a failed write never publishes success.
Markdown-only requests do not download HTML. A complete bounded card can supply
markdown directly from TiKV only when its length and content hash match the S3
artifact reference; truncated cards still load the full object. Object reads
check the declared size when present and verify the hash of content-addressed
objects before using the body. Markdown up to 64KiB also retains an inline TiKV
copy after its S3 write succeeds; larger bodies continue to use object
references. S3 remains the durable artifact store, and no local result cache
or alternate task truth is used.

Page probes are spaced 50ms apart for the first two seconds and 250ms apart
after that. Status probes use intervals of 500ms and 1s. A terminal status
triggers an immediate page probe. The wait deadline includes storage reads
and body hydration. Structured logs correlate
`synchronous page latency` (admission, wait, total), `page acquisition and
processing latency`, and `page durable publication latency` by crawl ID.
These timings must be measured in the deployment environment before claiming
an end-to-end latency or replica-capacity improvement.

Single-page execution also emits `page phase latency` records for validation and
robots, memory admission, origin policy and regional budget waits, HTTP, browser
classification/rendering, parsing and extraction. Worker records inherit the
`page_execution` span's crawl ID, item ID and lane. `unfinished` means the phase
exited before its completion marker (including cancellation or an early error),
not proof of a transport timeout. Phases can be nested; do not sum them as
disjoint wall-clock time. `page queue lifecycle` logs mark enqueue start,
successful commit and execution start (`claimed`); correlate the item ID for
handoffs and the crawl ID for initial batch commits. These timestamps bracket
queue/dispatch time without adding regional state or changing the protocol.
Result-read records include completed read count/time even on timeout; artifact
write records separate object persistence from overall durable publication.

Synchronous single-page requests use an internal result wait and active worker
wake when the Gateway has an internal token. Admit reserves a bounded notification
slot before enqueue for eligible requests. Fetch sends the crawl ID after durable
publication. The waiter reads the committed page on notification. Polling the
same crawl ID recovers from lost notifications, restarts and exhausted slots.
The registration is released when the caller stops waiting. An unused reservation
between submit and wait expires after five seconds.

Set `OXCRAWL_TRIAL_FETCH_WAKE_PEERS` on Admit to the active HTTP and Browser
fetch loopback listeners. Set `OXCRAWL_TRIAL_ADMIT_RESULT_PEERS` on Fetch to
the Admit listeners serving Gateway waits. During a blue/green switch, validate
these targets against the listeners and Gateway upstream before retiring the
old slots. Deploy the Admit handler before enabling the new Fetch notification.
A missing handler or unavailable peer leaves durable polling in effect.

General-public workers use an unsigned public `GET /robots.txt` with the
same TiKV per-origin bucket and cooldown as page traffic. The partition owner
can start the robots request while the Gateway checks quota. The first
same-origin page wire attempt can redeem that request's one-time rate grant.
Publisher spacing and cooldowns still apply. Redirects and retries reserve
their own grants. Page content still uses the ordinary signed transport.
An approved-source worker keeps its reviewed fetch path. A robots redirect
outside the same-origin literal policy endpoint can be followed by the
leased crawl through the signed transport. Keep the internal routes private.
Use `OXCRAWL_PAGE_LATENCY=0` on Gateway to disable the direct path and
`OXCRAWL_UNSIGNED_ROBOTS=0` on workers to restore signed robots.

Auto classifies complete, nontruncated HTML on the bounded CPU executor using
decoded DOM text and executable scripts. Classification builds the DOM in
geometrically increasing chunks and stops once it establishes enough visible
text (400 alphanumeric characters, or 120 inside `main`/`article`/`role=main`).
Only a shell decision requires inspecting the entire document. It considers content after large
hydration payloads. Navigation and footer text cannot make an empty app mount
or main region count as readable content. A standalone navigation directory
can still stay on HTTP. Long visible articles stay on HTTP; data scripts, JSON/PDF,
non-HTML MIME types and access denials do not trigger browser recovery. AWS WAF
challenge and CAPTCHA responses are identified by `x-amzn-waf-action`,
including challenges delivered with HTTP 202. Inputs
above the existing body bound are not classified. Local recovery and distributed
handoff use the same decision, with at most one upgrade per logical page. In
automatic browser recovery, two short scrolls can trigger lazy loading before
Core waits for readable text. The readiness check prefers the main region and
excludes controls and progress indicators when estimating text readiness.
When a page has several main regions, readiness can come from a later visible
region after hidden placeholders are skipped.
Auto allows up to three seconds for timers to render content even if the
network is idle. If requests remain in progress, the wait can continue for up
to six seconds total, with time reserved to capture the DOM. A parsed main
document with visible content can
be captured after a short grace period while a deferred script still delays
DOMContentLoaded. An explicit `wait_for` can use a CSS selector,
a JavaScript boolean expression, or a zero-argument JavaScript predicate.
If every match for the requested CSS selector is missing or lacks usable text
and media on a complete HTTP page with executable scripts, Auto can spend its
one browser upgrade waiting for matching content. Readiness can come from a
later match as well as the first. If the selector is still missing or the
extracted region is empty after rendering, the result reports `content_rejected`
without returning unrelated Markdown.
When `target_elements` supplies the requested scope without `css_selector`, Auto
can use the same upgrade if all usable targets are absent or empty and the HTTP
page has executable scripts. It waits for any valid target and rejects a rendered
result that still has no usable target content. The combined browser readiness
selector is bounded to 8 KiB. Explicit `css_selector` keeps precedence when set.

For a video page with no readable document body, default Auto can use the
publisher's Schema.org `VideoObject` microdata when it uniquely names the final
URL and provides a substantial description. The result records
`structured_video_description` in its content-quality warnings. It contains
the published description and available duration or upload date. On a public
YouTube watch page, a bounded player payload can expand an ellipsized preview
when its video ID, title and description prefix match the page metadata. Browser-only
options, explicitly scoped extraction and pages marked as subscription-only
follow their normal acquisition path.

Automatic browser recovery and explicit `flatten_shadow_dom` capture include
open shadow roots in the HTML snapshot. Slot assignments are included once in
their rendered positions, and nested open roots are included. The snapshot is
built in a detached document, leaving the live page available for scripts and
visual artifacts. Shadow capture is bounded and falls back to ordinary HTML if
the snapshot traversal reaches its limits. During Auto recovery, an extraction
CSS selector can match within an open shadow root.
With `process_iframes`, the same detached snapshot includes loaded, accessible
same-origin frames and their nested frames. Relative links and common media
URLs resolve against the child document's base URL. Scripts and actions
continue to see the live page and its original frame elements.
For an unscoped Auto request, a thin HTML page with a titled same-origin
iframe in its main content can use its one browser upgrade to load the frame.
The browser waits for embedded content within the page budget. A missing or
empty frame records `content_rejected`.

Markdown and plain-text extraction omit SVG definitions such as countdown
templates while retaining visible SVG labels. Image URLs identified as loading
placeholders are omitted, with an available lazy-load source used for Markdown
and media extraction. A browser recovery that extracts no content reports
`content_rejected` even when the document response has HTTP status 200.

Retries distinguish typed transient transport errors from terminal errors.
Connection resets/refusals, premature EOF, timeouts and incomplete GOAWAY
responses can retry within the existing attempt cap. HTTP/2 INTERNAL_ERROR and
REFUSED_STREAM resets can also retry a GET before final response headers. Invalid
URLs, certificate/protocol failures, policy denials and unclassified errors do
not retry automatically. Generic `CrawlError::fetch` errors are terminal;
transport implementations must preserve an I/O error kind or explicitly use
`CrawlError::Transient` for a known temporary failure. Diagnostic strings never
choose retry behavior. Waiting and per-dispatch transport timeouts consume the
shared page deadline, including time spent on a previous worker lane. If a
retry's known wait cannot fit, return the last error or observed HTTP response;
retain its Retry-After cooldown for other requests to the origin that sent it,
including when a different origin initiated the redirect chain.
A queued request checks the origin cooldown before dispatch. An active
access-restriction cooldown records an access refusal. A publisher wait that
exceeds the remaining page budget records a wait deadline.
Admission rechecks publisher cooldowns after waiting on a local rate limiter.
Tracing separates origin-lock wait from publisher pacing wait within policy
admission.
Page fetching follows up to five redirect hops under the same request policy
and deadline. If a bodyless GET encounters a retryable transport error at a
redirect target, the next attempt resumes at that target. It preserves the
redirect count, same-host cookies, and the policy collected on earlier hops.
The target goes through normal network admission again.
An HTTP destination's temporary DNS error can use that same retry after the
short negative cache expires.
HTTP redirects honor Retry-After within that deadline. If the wait
cannot fit, the result retains the observed redirect status and explains why
the target could not be requested.
HTTP/1 and HTTP/2 discard informational responses such as 103 Early Hints and
wait for the final status, headers and body. Each request accepts up to 16
informational responses.
HTTP/2 request headers use static HPACK indices and literals without dynamic
indexing, including when a server advertises a zero-sized request table.
The response decoder retains its independent connection state. Request field
sections larger than 16 KiB use continuation frames within the default peer
frame limit.
An unsuccessful HTTP response for a document retains its HTTP failure status
and skips document conversion. For successful responses, detected PDF or
supported ZIP document formats still take precedence, and an explicit HTML
media type takes precedence over a document suffix in the URL path.
When the response body cap cuts off a CSV, the built-in parser returns records
that ended before the cutoff and marks the content truncated. Downloads for
formats that need a complete file, such as PDF, report `incomplete_body`
before invoking a parser. Partial documents stay ineligible for model input.
Ordinary page downloads with PDF parsing enabled accept up to 12 MiB for a
complete HTTP 200 response with PDF media type, PDF signature and identity
encoding. The standard 8 MiB cap still applies to HTML and other ordinary
responses. Approved sources use their own existing identity-body cap.
The built-in PDF parser rejects text that exceeds the 8 MiB output limit during
extraction.
HTTP/1 and HTTP/2 preserve all members of a gzip response. A decoding failure
on a successful response can retry a read-only request within the existing
page budget. An unsuccessful response retains its HTTP status and headers when
decoding fails.
Regular HTTP/1 and HTTP/2 requests decode zlib-wrapped or raw deflate on the
bounded CPU executor. Complete responses require the decoder to reach the end
of the stream. Encoded and decoded body caps still apply.
Regular HTTP/1 and HTTP/2 requests also decode Brotli and Zstandard on that
executor. Zstandard reads concatenated frames, verifies supplied checksums,
and caps the response at 4096 compressed or skippable frames.
Both HTTP versions decode comma-separated or repeated Content-Encoding fields
in reverse application order. The response can have up to four encoding layers,
each intermediate decoded value is capped at 16 MiB, and unsupported codings
report a terminal HTTP protocol error for a successful response.
An HTTP/2 response that exceeds its wire body cap cancels only that stream.
The result remains marked truncated and compressed bytes still go through
bounded decoding before text extraction. An empty end-of-stream frame at the
exact cap leaves the response complete.

HTTP and the browser lane share the page deadline and retry allowance. The
first browser attempt following a confirmed JavaScript shell is an upgrade.
Browser admission, launch and navigation share the browser request deadline.
Navigation receives the time left after queueing and launch. A timed-out launch
or navigation releases the browser pool slot.
When all pool slots are accounted for, an idle browser without a named session
can be replaced to make room for a different configuration.
Default headless sessions use Chromium-owned temporary profiles. Closing a
session starts a bounded DevTools shutdown so Chromium can remove the profile.
Up to four graceful closes run concurrently, each with a one-second deadline.
If graceful close cannot finish, Core terminates the process.
Chromium stderr stays drained through session shutdown. The io_uring reader
keeps at most 64 KiB while looking for the DevTools advertisement, and discards
later stderr using a fixed buffer. Each process admits up to 32 such readers.
Short server-rendered indexes can stay on HTTP when a visible primary heading
and multiple visible prose blocks outside navigation and controls establish
readable content. Pages with an empty application mount follow the regular
browser recovery checks.
A contentless response titled “Redirecting” with an inline call to
`location.replace` or `location.assign` can use that upgrade. The browser
authorizes navigations through the usual network policy. HTML fragments without
an explicit body tag can be delivered when the processor extracts visible text
and Markdown from them.
Any browser retries consume only the allowance left by HTTP. A regional
handoff checks the source delivery token and running crawl status while
committing the browser queue entry, source completion marker, and browser
wake epoch together. Idle browser workers can observe the committed epoch
even if the source worker exits immediately. Each wake probe reads a fresh
snapshot with a 250ms budget. Idle workers can retry a stalled probe within
their existing polling deadline. A retry after an unknown commit reuses the
same browser delivery ID and confirms the handoff from the source completion
marker.

Each lane keeps one pull in flight. Heartbeats and partition refreshes run
while it waits, with a one-second deadline for each ownership request. A failed
refresh clears the local assignments for the next pull. TiKV validates
partition ownership before issuing each delivery lease, and the Worker can
still process leases returned by the in-flight pull. During shutdown, the
Worker stops starting pulls and gives the current pull up to one second of
the existing drain budget to return. It processes any returned deliveries
within the remaining budget. Leases from an unresolved pull expire normally.

For regional reliability measurement, `page terminal outcome` records the
first durable publication with the crawl ID, logical page ID, lane, acquisition
mode, available failure code, status and Markdown/empty-content indicators. It
covers durable worker publications. Use `page delivery failed` and `page execution
interrupted` to investigate failed intermediate attempts, and `synchronous page
result reads` to distinguish result failures from reader deadlines. A successful
read can carry a failed page. Separate result readability and format-specific
content checks from durable publication, and use terminal job state for accepted
pages whose outcome log is missing. A synchronous reader stops after five
consecutive page-read failures, including reads after observing a terminal
status. Retries use the normal probe interval and the original deadline.

`crawl admission outcome` records accepted, existing and rejected batch or
recursive submissions at the internal API. `crawl request outcome` records
completed synchronous scrape responses and separates the request outcome from
the returned page's success. `page fetch retry started` records a retry entering
the fetch pipeline with its lane, trigger and remaining deadline. It does not
count on-wire requests. Join worker events by crawl ID and logical page ID.
These new events omit URLs, tenant identifiers and raw diagnostic messages.

To trace an individual failure, start with the request ID, UTC time window,
and failure stage and code. Use the crawl ID and page sequence if a page was
already recorded. For requests that failed before admission, use the request
ID to trace the response and worker logs.

Recursive workers enqueue links from a completed page before waiting for seed
sitemap discovery. The seed stays outstanding and lease-fenced until discovery
finishes, so parallel child execution cannot finish the crawl prematurely.
For both local and regional traversals, `seed_sitemap: false` disables the
seed sitemap request. In `sitemap: only` mode, that combination fetches only
the requested seed page.

The local deep crawler always fetches the requested seed first and can stream
its result before sitemap discovery. It then discovers links and sitemaps
within the same frontier limits. URL deduplication applies to the seed as well
as discovered URLs. A directly queued URL already fetched as the successful
destination of a redirect does not consume another page slot. Closing the
result receiver cancels the local traversal, including in-flight discovery.
`delay_ms` applies between page fetches. Best-first traversal visits the
highest-scoring pending page first, with the newest entry winning score ties.
Deep crawl delay is limited to 300 seconds per wait. Regional workers apply it
before enqueueing child URLs or fetching a seed sitemap. A delivery with no
further discovery settles immediately. Stored regional jobs with an excessive
delay settle with `invalid_crawl_spec` before fetching a page.

Path filters match the parsed path by default. With `regex_on_full_url`,
local traversal matches the discovered URL before removing its fragment.
Regional traversal matches the canonical discovery URL, with the fragment
already removed. Exclude matches take precedence over include matches.

The Rust adaptive crawler admits the highest-scoring pending pages first and
breaks score ties by URL. It keeps at most eight pages either in flight or
waiting to commit. An out-of-order response contributes to the stopping
decision once all earlier dispatched results have committed. The local
frontier keeps up to 4096 pending URLs and retains the best score for each.

The Rust SDK uses adaptive mode when both local traversal modes are configured.
`CrawlResult::failure_code()` exposes structured diagnostics where available.
A panicking batch page task produces a `no_page` result for that input and the
other inputs continue. Stream receivers receive results in completion order.
Rust batches accept a single list of up to 100 matching configurations.
Each profile supplies page options directly. Nested `configs` lists are rejected
with `invalid_options` before any page is scheduled. The computed delay for
each input is capped at 300 seconds. An input with an excessive delay or invalid
options returns `invalid_options` before sleeping.

`url_matcher` and local deep `url_patterns` share wildcard rules. A pattern
without `*` matches a substring. With `*`, literal prefixes and suffixes are
anchored, so `/docs/*` matches `/docs/rust`.

HTML links declared as `<link rel="next">` in the document head contribute to
link discovery, including when a CSS selector scopes extracted content. They
resolve against the document base URL and are ordered before ordinary links
within their link group. A matching body link keeps its original label. The
usual domain, path, publisher policy, depth and page limits apply.

For regional recursive crawls that opt into `ignore_query` or
`deduplicate_similar`, a fenced TiKV transaction applies the same comparison
rules to the crawl's already admitted URLs and new candidates. The first
admitted URL retains its original query for fetches. Explicit batches continue
to use exact URLs. Existing seen-index entries remain readable.

## Compatibility

`admit` and `/internal/crawls` retain legacy config-driven dispatch: `batch=true`
disables traversal; `deep` enables bounded traversal; neither means only the
supplied URLs. A nonrecursive job does not seed sitemaps. New service callers
should choose the explicit operation methods. Single-page requests always use
scrape semantics, even if callers send traversal options.

The public gateway uses `/v1/pages`, `/v1/batch`, `/v1/crawls`, and `/v1/map`.
These implement the operation semantics, not Firecrawl-compatible wire shapes.
New clients submit through `/internal/crawl` (exactly one seed in `urls`) or
`/internal/batch/scrape` (the explicit URL list), using the existing admission
request and response shapes. The compatibility `/internal/crawls` admission
endpoint remains available for older gateways. Stored specs of existing jobs
are unchanged. Existing job IDs,
regional ownership, lease fencing, cancellation, and storage contracts remain
in force. Search, agent workflows, and structured extraction are separate
capabilities, not synonyms for crawl.

Semantic references: [Scrape](https://docs.firecrawl.dev/features/scrape),
[Batch scrape](https://docs.firecrawl.dev/features/batch-scrape),
[Crawl](https://docs.firecrawl.dev/features/crawl), and
[Map](https://docs.firecrawl.dev/features/map).

## Public API migration

`POST /v1/crawls` now requires `url` and rejects nonempty `urls` or `batch=true`
with HTTP 400 and guidance to `/v1/batch`. A crawl reserves `max_pages` upfront
(default 50, range 1–100), matching the worker's execution cap. Use `max_pages: 1`
when one page is intentionally the entire crawl budget, or `/v1/pages` for a
single page response. Batch reserves one page per unique valid input URL, up to
100; blank inputs are removed and invalid input handling follows
`ignore_invalid_urls` (default true). Job status, pages, events, cancellation,
and idempotent replay response formats are shared and unchanged.

Old batch-style request (now rejected):

```json
{"urls":["https://example.com/a","https://example.com/b"],"batch":true}
```

Send the explicit list to `POST /v1/batch` instead:

```json
{"urls":["https://example.com/a","https://example.com/b"]}
```

Send a recursive crawl to `POST /v1/crawls`:

```json
{"url":"https://example.com/","max_depth":1,"max_pages":50}
```

MCP `crawl` requires one `url`; use the new `batch_scrape` tool for `urls`.
`fetch_page` remains the single-page scrape tool. All use the same gateway
service for identity, quotas, submission refunds, and job lifecycle handling.

## Delivery order

Ship the core worker with the new internal endpoints before the gateway that
uses them. Do not fall back to a different operation when an endpoint is
unavailable. Restore the previous gateway first if rolling back; retaining the
new core is compatible with the previous gateway. Rolling back the gateway
also restores its previous public input semantics. No state migration or
production deployment is part of this change.

## Provisional single-page previews

`POST /v1/pages/stream` accepts the existing page request and returns SSE:
`preview` contains `{ "markdown": "...", "title": "..." }` (up to 8000 Unicode
characters); `complete` contains the existing public page response; `error`
contains a safe error message. Preview text is provisional, not a successful
page delivery. An optional bounded prefix is parsed on the CPU executor while HTTP/1 or HTTP/2
is still downloading. Candidates are not exposed until the complete response
passes access and content-use checks. Candidate work uses only immediately
available CPU slots, at most 64KiB of encoded/decoded prefix and one queued
snapshot per request; otherwise it is skipped. A later processed preview can
replace the candidate before artifact persistence. Only full-retention, successful results emit previews.

The stream reserves one page using the same single-page quota and credit hold
as `/v1/pages`. Although its internal execution uses the explicit-URL frontier,
it does not reserve a batch/crawl quota. Completion is emitted only after the
page is durably published and the credit hold settles. A disconnected stream
must not be transparently retried. Existing leased work may still finish, as
with a disconnected synchronous page request. Existing cancellation fencing
remains in force.

The homepage uses the stream for Markdown requests, labels previews as still
processing, and treats a missing completion frame as an error. HTML responses
use the existing JSON endpoint. Missing stream endpoints (404/405) allow a
single pre-admission compatibility fallback to JSON; errors after a stream
starts never replay the crawl. Roll out core, then gateway, then frontend.

The events endpoint rechecks TiKV after a 100 ms poll delay when a crawl is
still running. Regional page events and final completion commit with their
corresponding durable state.

Legacy requests enqueue work in the regional frontier. NDJSON streams read
results from regional TiKV and S3. Follow-up reads use the job's owning region. Adaptive legacy execution
uses a single renewable delivery with up to 100 pages and restarts the search
on redelivery. A fetched legacy result has a 16 MiB serialized limit. Legacy
aggregate reads use the same total limit. The live departure board reads from
the regional archive and remains a best-effort display of successful pages.

## Regional burst mode and DNS

Regional fetch workers use shared wire admission. `OXCRAWL_ORIGIN_RPS_MILLI`
is mandatory (1–1000, and no larger than the operator's configured rate).
Allocate each active region an explicit share. A single active region may
receive 1000 milli-RPS, or two may receive 500 each. TiKV stores the immutable
allocation and rejects incompatible workers. A configured
`OXCRAWL_ORIGIN_BURST` must be `2`. Altering an existing allocation requires
a separate drained migration.

Wire admission uses a two-token regional bucket shared by robots, HTTP,
redirects, retries and browser resources. Each mutation validates the current
delivery lease and running crawl. Explicit publisher spacing is applied to the
prior request, including a robots request that disclosed the rule. Access
restriction and Retry-After cooldowns are persisted before proceeding, so they
also constrain other replicas. Admission waits are bounded by the request's
existing deadline and a 64-attempt contention cap. Signatures are prepared after
budget waits so a long wait does not reuse an expired authorization.

DNS validation and dialling share the runtime's process-lifetime ring authority:
four ring workers, 64 admitted jobs, 4096 cache cells, 16 addresses per answer,
and a four-second query deadline. Only configured system resolvers are used;
there is no system/blocking/Tokio fallback. UDP truncation uses bounded TCP DNS.
Positive entries honor the smallest returned TTL, capped at 60 seconds; failures
are cached for one second. Mixed public/private answers are rejected as a set.
Caller cancellation or expiry stops the wait. The worker skips canceled jobs
still in the queue and retains submitted buffers and the job's admission slot
until the kernel operations drain. Missing DNS ring capabilities/configuration
fail startup, including the admit process. The workers are bounded and retained
for the process lifetime rather than recreated for individual requests.

The four-second DNS deadline includes cache coalescing and the ring job's queue
wait. Each configured system resolver can retransmit unanswered A/AAAA
questions once inside its existing time allocation, including a temporary
SERVFAIL response. If one address family completed before that retry, a
second receive timeout permits one more retransmission of the missing family.
A completed family is never
resent and a partial address set never authorizes a public URL. Negative DNS
response codes and family-completion/deadline evidence survive the cache and
dial path; no alternate resolver or I/O backend is selected.
An initial public URL check can spend one page retry on a typed temporary DNS
error after the one-second negative cache expires. It uses the original page
deadline and rechecks the full address set before acquisition.
Regional Admit can also recheck a seed once after a temporary DNS failure
before it creates a crawl. Seeds in the same request share a single cache wait
and up to five seconds of additional screening within the configured page
timeout. Each seed must pass the full public-address check before any seeds
are enqueued. Admission checks do not consume worker page retries.
Cache hits do not occupy ring-job admission. Misses can coalesce behind one
per-name lookup with at most 256 cache waiters, sharing the same four-second
deadline; actual ring jobs remain bounded at 64. Cache expiry is still honored.
The HTTP transport can try up to four distinct addresses from one validated
DNS answer, with at most two simultaneous TCP connects and the existing request
deadline. It selects the first connected socket before sending the HTTP request.
If a request fails while both connects are outstanding, the ring cancels both.
Failure handling similarly cancels outstanding sends and receives. Socket
addresses, I/O buffers and admission permits stay owned until their completion
events arrive.
One transport deadline covers DNS, redirects and wire admission. When HTTP/2
multiplexing is enabled, each stream has its own deadline. A canceled or expired
stream sends a stream reset and leaves an in-progress sibling on the same socket.

Robots acquisition permits one retry for typed temporary connection errors
or an eligible HTTP 408, 500, 502, 503 or 504. Responses with Retry-After, confirmed
access restrictions, or a potential plain-text denial document stay on the
existing policy path. The retry uses the same identity, headers and policy
admission, and shares a single ten-second total budget with redirects.
Structured failure logs record acquisition categories or an unusable response's
status and body-limit flags without recording URLs or response contents. Temporary acquisition failures
are negatively cached for five seconds; other failures retain the existing
60-second cache. Confirmed denials, access challenges and Retry-After cooldowns
are not overridden. For general crawls, a 401 or 403 on the robots file without
an access challenge or Retry-After is treated as an unavailable policy file.
Complete ordinary 4xx responses use applicable rules in the response, then
the last known rules, then the default allow policy. Page and resource requests
still enforce access restrictions at their own URLs. Proxy authentication,
legal restrictions, rate limits and Retry-After responses do not grant permission.
Complete 5xx responses without Retry-After use the same rules fallback, which
expires after five seconds. Partial
responses (including HTTP 206), truncation and oversized policy bodies cannot
establish permission. Failure details include the policy origin, number of wire
attempts and redirects, and response status and size when available.

If robots acquisition fails during the network request or exceeds the redirect
limit, use the last known rules or default to allowing the path when no rules
are cached. Cache that fallback for the failure's negative-cache interval.
A temporary regional request-budget failure on the robots probe may also use
the fallback for general crawls. The page request independently acquires
regional capacity. Lease validation errors and access restrictions still stop
the request.

Regional wire admission enforces the publisher interval for each request. Local
admission checks spacing from the last verified robots response and advances the
origin slot only after it admits a request. A page whose budget is too short
does not reserve a future slot. Time spent waiting for the origin mutex counts
toward the publisher wait.

Long publisher waits require an explicit larger `page_timeout_ms` from the caller;
the default remains 30000. The reliability corpus uses 90000 for Hacker News,
whose published Crawl-delay is 30 seconds, and 30000 elsewhere. This budget
profile is recorded per captured page; it is not an automatic production timeout
increase or permission to shorten publisher spacing.

Guarded Chromium selects HTTP/1 before navigation for both signed and unsigned
sessions, matching the existing signed transport profile. It does not retry an
access refusal using a different protocol or identity. Dedicated workers inherit
the ancestor Fetch interception; their own Network/runtime guards must all be
acknowledged before execution resumes. Unsigned workers use this existing signed
worker setup too, avoiding an unsupported worker-local `Fetch.enable` command.
Missing guards still fail closed. CDP command timeouts include the command name
and last network event and are bounded by the remaining request budget and the
existing 20-second command cap. These changes do not certify Chromium or remove
the owned CDP transport debt.

Each Chromium session submits at most one optional subresource authorization
per origin to the shared policy at a time. Document requests enter that policy
directly, so another page's resource burst cannot occupy every earlier position
in the origin wait queue. All requests still pass the same authorization and
publisher spacing checks.

Markdown acquisition defaults to text mode: Image, Media and Font requests are
omitted before network authorization. Fetch/XHR/Other requests with an explicit
image/audio/video `mime` query parameter are also omitted. Scripts, documents
and ordinary API requests remain available; resource URLs remain in the DOM.
`text_mode: false` requests full loading. Screenshot, PDF, MHTML, branding,
network/console capture, visual actions, custom JavaScript, explicit waits,
full-page scans and virtual scrolling force full loading. This does not promise
that dynamically undiscovered media URLs will be present.

Browser navigation readiness uses Chromium lifecycle events for the current
main document loader. A new main document resets readiness. DOM, load and
`networkidle` waits use the remaining page deadline. CDP events buffered during
a command are consumed once, preserving space for later network diagnostics.

Denied optional subresources remain blocked. A denied child document may leave
its parent usable only after the live frame tree proves it is a child; primary,
unknown or detached documents fail closed. Content-use restrictions and generic
policy failures remain fatal. A DNS resolution failure for a known optional
resource leaves the parent running and records the failed resource. DNS answers
that violate the public-address policy remain fatal. Only the primary session's
root-frame Document
response updates the returned URL, status and response headers. The CDP event
queue is bounded at 4096 entries.

DNS transaction IDs use bounded nonblocking kernel entropy, probed at startup;
there is no entropy fallback or lazy crypto-provider filesystem read on a ring worker.
The DNS syscall audit distinguishes glibc's pthread allocator CPU-topology read
before the first ring setup, measured with `strace -k` through
`thread_start`/`arena_get2`/`get_nprocs`. This upstream runtime startup metadata
read is excluded, like the existing signer-thread startup check; reads after
ring setup and all core-owned socket/filesystem payload syscalls remain checked.

Frontend Performance entries `oxcrawl:first-preview` and
`oxcrawl:complete-page` separately record the streamed request to each milestone;
entries are replaced rather than accumulated and contain no URL or credentials.

Deploy core/gateway compatibility first with burst mode disabled. Probe the
actual deployment containers (including `probe-io` and DNS syscall fixtures),
drain older network workers, then enable the same reviewed regional allocation
on all network workers. Do not update the signer, data service, host, secret
policy or cluster protocol for this feature. Roll back applications with burst
mode disabled; retain the regional budget rows and prior task/image captures.
Local tests and the one-second-vs-zero synthetic spacing check are not a fleet
capacity claim or an Internet-site latency guarantee.

### Single-page result reads

The internal `/internal/crawls/{id}/pages` query accepts `include_html=false` to
hydrate Markdown without fetching cleaned/raw HTML objects. Omission preserves
existing HTML reads. A nonempty Markdown artifact reference whose full content
cannot be loaded returns an error, so callers may retry within their operation
budget rather than presenting an empty or truncated body as complete. Page events
are notifications; readers must also check durable pages when notifications are
missing. Neither a disconnected reader nor its local timeout proves cancellation
of accepted work.

## Request-thread isolation

CPU parsing/signing work uses a fixed native worker set and a bounded queue; it
no longer shares Tokio's blocking pool with runtime startup and legacy adapters.
`CRAWL4RS_PARSE` must be in 1..=32; absent configuration uses CPU affinity
capped at 32 (or two workers if affinity is unavailable). Required CPU work waits for admission. Optional prefix work is
skipped when every slot is occupied. A cancelled waiter retains its occupied
slot until the owned CPU job finishes. Parser panics propagate to the caller
without retiring the worker. These workers accept CPU work only.

The adaptive memory gate reads a coherent cached snapshot. One process-lifetime
io_uring worker samples the cgroup/proc virtual files every 250ms, with a 32KiB
per-file bound. Open/read/close capabilities are mandatory at startup, with no
filesystem backend fallback. Async bootstrap awaits the initial sample; sync
bootstrap admits conservatively until it arrives. Unavailable or older-than-two-
second snapshots reduce concurrency instead of assuming zero pressure. Sample
changes also wake blocked admission checks. These changes remove memory sampling
and CPU-adapter source debt, not the remaining ingress/browser/local-adapter debt.

## Approved public sources

Set `OXCRAWL_APPROVED_SOURCES_REQUIRED=1` and the same
`OXCRAWL_APPROVED_SOURCES` on admission and fetch workers in an approved-source
pool. The manifest is a JSON object keyed by exact HTTPS URL. The required
flag makes a missing manifest a startup error.

```json
{
  "https://publisher.example/status.json": {
    "review": "source-review-001",
    "purpose": "collection",
    "expires_at": 1798761600,
    "min_interval_ms": 2000,
    "retention_secs": 3600,
    "retention_until": 1798761600,
    "fields": {
      "station_count": {"integer_range": {"min": 0, "max": 250}},
      "available": "boolean",
      "status": {"one_of": ["open", "closed"]}
    }
  }
}
```

An empty object denies every page URL. Omitting the manifest with the required
flag unset or set to `0` uses the general crawler policy. Invalid documents,
duplicate source URLs and duplicate configured fields fail startup. A URL
mapped directly to a review string remains valid and yields only crawl metadata.
Use `min_interval_ms` for a publisher's minimum spacing between requests in a
region. The strictest value across an origin's approved URLs applies to page,
robots and TDM policy requests, including redirects. Robots or operator limits
can require wider spacing. Divide any global publisher allowance explicitly
across regions before running there.

Regional admission binds each queued crawl to the policy fingerprint. It
covers the source approvals, field rules, trusted site policies and crawler
identity. Set matching configurations on admission and fetch processes. A
worker with a different binding declines the delivery before fetching. The
queue can retry the delivery on a worker with the matching policy. An
idempotency key stays bound to its original policy. Use a new key for a new
crawl after a policy change.

The protected queue envelope also causes older workers to reject these jobs
during decoding. Upgrade all fetch workers to a build that checks the binding
before admitting approved-source jobs, so old workers cannot fail new jobs
during a rollout. A policy change can affect pending work. Drain jobs
under the current policy when its approvals still permit them, or cancel
affected jobs before enabling the replacement. Existing result retention
continues according to the policy that applied when the fields were written.
The redirect-chain cutoff and private audit rules use a new binding version.
Drain or cancel pending approved-source jobs before switching the pool to it.
Upgrade the signing broker and audit anchor alongside the admission and fetch
processes before admitting jobs under the new binding.

Each approval covers one `purpose`, which defaults to `collection`. A
review-only entry covers `collection`. Set the optional `expires_at` to the
exclusive expiry in Unix seconds (UTC) when the authorization has an end
date. An omitted expiry has no automatic cutoff. Admission, dequeued page
execution and transport submission check the approval. The earliest cutoff in
the redirect chain also applies before projection and successful page return.
HTTP transport limits budget waits, signing admission and the queued request
deadline to the cutoff. Robots and TDM policy probes also carry their approved
origin cutoff into the HTTP transport.
The regional publication transaction rechecks that cutoff before staging the
page write, including after a transaction retry. A late write stores crawl
metadata without the extracted values. Existing records follow their own
retention and deletion rules. Rotating the manifest to a different fingerprint
blocks result and status access to previous-fingerprint crawls in the updated
pool. Drain or cancel those crawls before rotating. Approved-source pools use
the page results API. The policy binding version also covers this restriction,
so workers with different export behavior decline new deliveries.

Approved-source requests use `public_only=true` and `fetch_mode=http` with
anonymous GET, without a request body, custom headers, cookies, or proxies.
URLs and redirect targets must match an approved entry after URL parsing.
Credentials, queries and fragments are excluded, including from traversal seeds.
The crawler follows HTTP redirects only. HTML refresh elements and links in
response bodies do not redirect approved-source requests. Robots policy can be retrieved
from approved HTTPS origins, including redirects within that set of origins.
Robots rules, publisher throttling and existing access and content checks still
apply. Page redirects carry no response cookies. Sitemap discovery and raw
response access are disabled in this mode.

Approved-source admission rejects per-crawl webhook URLs before target
resolution or task creation. Retrieve results through the scoped results API.
Previously registered deliveries and downstream copies require separate review.
The gateway and queue omit unused model questions, extraction settings,
BM25 queries, change tracking, nested batch options and HTML selector and
parser settings. Browser-only options and `c4a_script` are rejected before
task creation. Authorized HTTP requests also omit caller session identifiers
and the notes and terms URLs on per-request site policies. Site policy URL
prefixes and prohibitions still apply. The queue holds the approved URL,
purpose and execution controls needed by the worker.

Configured fields are read from the top-level object of a complete
`application/json` response of at most 1 MiB. Approved page requests ask for
`Accept-Encoding: identity`. The HTTP transport stops receiving the body when
the limit is exceeded and rejects other content encodings. Each configured
field must occur exactly once. A missing field, duplicate configured field,
value outside its type or enumeration, or invalid response fails the page.
For approved HTTP/1.1 responses, chunked framing requires the final empty
line and an empty trailer section. Conflicting or repeated framing headers
and chunk delimiters other than CRLF also fail the response.
On HTTP/2, canceling an oversized body leaves other streams on the connection
active. Late frames on the canceled stream affect only shared HTTP/2 protocol
state. The transport limits each HTTP/2 field section to 64 KiB in both
compressed and decoded form for responses it accepts.
For approved HTTP/2 responses, any declared Content-Length must match the
message content in DATA frames. Body data must follow the final response
headers. Nonempty trailer sections fail the response.
Use `integer_range` with inclusive `min` and `max` for values such as counts or
status codes with a documented domain. Decimal, exponent and string values do
not match this type, even if they represent an integer. The `number` rule
remains available for reviewed numeric values with other formats.
Responses with multiple Content-Type headers or a Content-Range header fail
the projection. Values outside the field list are skipped during parsing.
Results contain the selected fields in
`extracted` and crawl metadata. Markdown previews, response headers, cookies,
raw bodies, and change snapshots are excluded. If the effective saving mode
is `reference` or `immediate`, results contain only crawl metadata. The
HTTP transport failure message records a stable failure code in place of raw
transport diagnostic text. The code and retry policy still apply. The
general `zero_data_retention` option suppresses raw captures. Set
`saving_mode=immediate` for a metadata-only approved-source result.

Set `retention_secs` to a positive integer to limit how long extracted fields
are stored, measured from the page's policy decision. Set `retention_until` to
an exclusive Unix timestamp in seconds (UTC) for a fixed cutoff shared by
all crawls of that source. If both settings are supplied, the earlier cutoff
applies. At the cutoff, new results contain only crawl metadata. These settings
apply to pages processed with that policy. The admission process
sweeps expired values from regional TiKV in bounded batches. Ordinary reads
omit expired values even before the sweep. The page sequence and crawl
metadata are retained for pagination and replay protection. Legacy, adaptive
and map operations create separate objects and are disabled in approved-source
pools. An omitted retention leaves the existing field lifecycle in effect.

This setting clears field values from current TiKV records. Engine MVCC
history, backups, previous exports, downstream copies and crawl metadata
remain subject to their own retention and erasure controls.

Record the publisher authorization, its permitted uses and the approved
fields with each review reference. Verify that the selected values are
non-personal, including whether numeric values act as personal identifiers.
Check the original response as transient processing and verify downstream
delivery, data retention and deletion for the specific use case.

Approved-source crawls stay out of the public crawl board and archive. Their
signing events and archived authorizations remain available for internal audit.
Ordinary event polling returns crawl progress and billing events without signing
events. Audit records do not contribute to the public origin directory or public
timestamp proofs. Review previously published records and external recipients separately.

The result APIs scope crawl lists, statuses, pages, events and cancellation to
the policy fingerprint under which the crawl was admitted. General pools serve
general crawls. Historical approved-source records retain their original
retention and become unavailable through the result API when a different
fingerprint is active. Direct object-key downloads and legacy result reads are
unavailable in approved-source pools. Regional storage and operator access are
governed separately.

The approved-source pool rejects standalone model requests and document uploads
before processing their request bodies. It does not initialize external model
or document-parser clients. General-purpose pools can provide those services
under their own data processing arrangements.

Model extraction, summaries and questions require `content_purpose=ai_input`.
The standalone model endpoint assigns `ai_input` when the request uses the
default `collection` purpose. Its model call requires a successful, complete
page with a policy decision permitting full AI-input use. The same completeness
and policy checks apply to model processing inside the crawler.

For `ai_input` and `ai_train` jobs, supplied
`TDM-Reservation` response headers permit processing only when every value
is `0`. HTML documents also check `meta[name=tdm-reservation]`. Every
recognized declaration must have a valid `0` value. A `0` in one location
does not clear a restriction in another. The HTTP path checks the full
document before processing, including before following HTML redirects. The
browser path checks document responses, including error pages, and Fetch/XHR
response bodies before releasing them to the renderer. AI jobs block partial
responses that could omit declarations. In the inspected browser paths, they
also block HTTP 304 responses and enforce an 8 MiB body limit. AI jobs skip
preview parsing before the full response check.

Before the content request, AI jobs also probe the origin's
`/.well-known/tdmrep.json`. The probe uses the same crawler identity,
publisher budget and cooldown as the crawl. Site policies and robots.txt
apply to the probe. Only same-origin policy redirects are followed, up to
three. Rules match the case-sensitive URL path using wildcards and the end
anchor. The first matching rule wins. An origin reservation stops the content
request. Explicit 404 or 410 responses mean the policy file is absent.
Other unavailable or malformed responses deny the request. Parsed rules
are cached per origin, identity and network scope for up to five minutes.

Recognized PDF and EPUB documents are checked before text extraction or
dispatch to a document parser. PDF uses the catalog XMP stream, with bounded
reading for uncompressed or Flate-compressed metadata. EPUB checks package
metadata for both EPUB 2 and EPUB 3 reservations. Reserved, incomplete or
unverifiable metadata blocks processing. The checks cover HTTP documents and
recognized formats in inspected browser responses. Other browser resource paths
and downstream uses still require assessment.

Documents governed by `use=reference` or `use=immediate` use the built-in
parser. Unsuccessful or incomplete responses also stay on that parser path.
The configured remote document parser or OCR service can receive only complete
successful document responses under the full saving mode. Restricted documents
that require unavailable local parsing return a metadata-only failure.

### Tenant crawl cleanup

The tenant cleanup endpoint marks its crawls `purging` before deleting
objects. Normal page and event queries hide those records. Workers cannot
publish new pages or events under a purging crawl. The process keeps stored
object references available so a later cleanup request can retry failed deletions.
It also deletes change snapshots that can be identified from the stored page's
original URL and change tag. Snapshots from writes without a stored page still
require a separate inventory.
The crawl header is removed after the object delete calls and indexed-state
deletion succeed. For a versioned S3 bucket, the ordinary object delete creates
a delete marker and historical versions remain subject to version-level
retention or deletion. Verify that lifecycle before reporting physical erasure.

This path acts on the crawls in the cleanup inventory. Retention schedules,
object-store versions and backups, unmanaged objects, and downstream copies
have separate lifecycles. Verify those lifecycles before asserting erasure.
