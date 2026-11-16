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
artifact reference; truncated cards still load the full object. S3 remains the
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
