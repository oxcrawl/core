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
- **Map** (`CrawlService::map_links`): discover URLs and return only links, not
  page documents. Discovery may fetch the seed page and sitemaps. The current
  implementation is limited to those sources; it does not promise a complete
  site inventory or Firecrawl's search index coverage.

## Synchronous page latency

Single-page requests return the document, not an admission receipt. Distributed
requests retain the regional frontier and fenced durable publication path.
Independent artifact uploads (at most four per group) and body reads (at most
three per page) run concurrently within existing lane admission bounds. Writes
finish before the page is published; a failed write never publishes success.
Markdown-only requests do not download HTML. A complete bounded card can supply
markdown directly from TiKV only when its length and content hash match the S3
artifact reference; truncated cards still load the full object. Markdown up to
64KiB also retains an inline TiKV copy after its S3 write succeeds; larger
bodies continue to use object references. S3 remains the
durable artifact store, and no local result cache or alternate task truth is used.

Page availability is checked every 50ms after each completed read; terminal
status is checked at most every 500ms after each completed status read. The wait
deadline includes storage reads and body hydration. Structured logs correlate
`synchronous page latency` (admission, wait, total), `page acquisition and
processing latency`, and `page durable publication latency` by crawl ID.
These timings must be measured in the deployment environment before claiming
an end-to-end latency or replica-capacity improvement.

Recursive workers enqueue links from a completed page before waiting for seed
sitemap discovery. The seed stays outstanding and lease-fenced until discovery
finishes, so parallel child execution cannot finish the crawl prematurely.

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

Cross-process event availability is rechecked after at most 100ms of local
notification waiting instead of waiting 15 seconds on a process-local notify.
This trades more empty-event reads for earlier cross-replica delivery; verify
TiKV load and first-preview/completion latency before production enablement.

## Regional burst mode and DNS

`OXCRAWL_ORIGIN_BURST=2` enables shared wire admission on distributed signed
workers only. `OXCRAWL_ORIGIN_RPS_MILLI` is mandatory (1–1000, and no larger
than the operator's configured rate). Every region must receive an explicit
allocation; e.g. one active region may receive 1000, or two regions may receive
500 each. Never assign the full global budget independently to both regions.
The regional allocation is stored in TiKV and incompatible worker settings fail
closed. Altering an existing allocation requires a separate drained migration.
The default, unset or `0`, retains the legacy strict spacing policy.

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
and a 1.5-second query deadline. Only configured system resolvers are used;
there is no system/blocking/Tokio fallback. UDP truncation uses bounded TCP DNS.
Positive entries honor the smallest returned TTL, capped at 60 seconds; failures
are cached for one second. Mixed public/private answers are rejected as a set.
Caller cancellation cannot release worker-owned query buffers or job admission
until the kernel operations drain. Missing DNS ring capabilities/configuration
fail startup, including the admit process. The workers are bounded and retained
for the process lifetime rather than recreated for individual requests.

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

### Single-page result reads

The internal `/internal/crawls/{id}/pages` query accepts `include_html=false` to
hydrate Markdown without fetching cleaned/raw HTML objects. Omission preserves
existing HTML reads. A nonempty Markdown artifact reference whose full content
cannot be loaded returns an error, so callers may retry within their operation
budget rather than presenting an empty or truncated body as complete. Page events
are notifications; readers must also check durable pages when notifications are
missing. Neither a disconnected reader nor its local timeout proves cancellation
of accepted work.
