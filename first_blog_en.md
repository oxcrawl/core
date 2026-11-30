# Introducing oxcrawl

Give oxcrawl a URL. It fetches the page live and returns the readable content as Markdown. Use **Scrape** for a single page. Use **Crawl** to start from a URL and follow links within the depth, path, domain, and page limits you set. Each page goes through the same conversion.

We built oxcrawl for developers who want to put live web content into an application or a model without maintaining their own browser fleet and content extraction pipeline. We also wanted website owners to know who was requesting their pages, control how often those requests arrived, and receive a share of the revenue from eligible paid crawls.

## Markdown that keeps the page's structure

A text dump can lose the parts of a page you came for. A code example needs its indentation and blank lines. A table needs its rows and columns. A link needs to resolve against the page you actually reached.

oxcrawl preserves headings, lists, links, code blocks, and supported math, footnotes, and diagram fences. Simple tables become Markdown tables. Tables with merged cells or nested tables can retain their HTML. Open Graph and JSON-LD are available in the page metadata, and media references can preserve responsive and lazy-loaded URLs.

The default Markdown conversion runs without a language model, so the extracted text stays in the source's own words. You can pass it to a model as context and keep the final URL alongside it for attribution. Structured extraction, HTML, screenshots, and PDFs are available as separate outputs when supported by the request.

Some pages need JavaScript to reveal their content. In Auto mode, oxcrawl starts with HTTP. If the response is a JavaScript shell, oxcrawl can render the page once in a browser as part of the same request. The rendered snapshot can capture content in open shadow roots. If Markdown conversion fails and readable text is available, the fallback includes a warning. Empty responses and challenge pages do not count as usable content.

## A short path from the live web to the API

A new scrape fetches the requested page from the origin, subject to its access rules. Where conditional revalidation is enabled, a `304 Not Modified` response lets us use the body the origin has just confirmed is unchanged. Scrape returns the result in the API response. Crawl creates a job you can follow as its pages finish.

For pages that already have readable content in the HTTP response, the fast path stays in Rust. It decodes and parses the response, extracts the content, and writes Markdown in the crawl process. Avoiding a browser launch on that path removes an entire rendering step.

Core uses Linux `io_uring` for its direct HTTP and DNS I/O. The kernel can handle outstanding operations across many sites while a bounded CPU pool does the parsing. Slow network responses can wait without holding a thread per connection. Chromium manages its own network I/O in the separate browser process.

## Parallel across sites, paced at each origin

We get parallelism by working across different sites. Our default crawler policy allows one in-flight request per origin within a crawler process, with at least one second between request starts. Regional deployments can coordinate request budgets across workers. The applicable budget covers robots requests, page fetches, redirects, retries, and browser resources. If the site owner or API caller sets a stricter rate limit, we follow it.

Network crawls check `robots.txt`, and content requests to disallowed paths are blocked. We revalidate cached robots rules with the origin. Publisher content-use signals also help determine what we can return and retain for the requested purpose.

On a `429` or `503`, we honor the full `Retry-After` value. If that wait exceeds the job's deadline, the job ends with a retry-later result. Access denials on content and challenge pages stop the fetch and trigger a 30-minute origin cooldown. The crawler keeps the same identity.

## A crawler publishers can verify

Our User-Agent identifies the crawler as `oxcrawl/<version>` and includes a public contact address. Publishers can use the `oxcrawl` group in `robots.txt` to apply rules to our crawler specifically. The [crawler identity page](https://oxcrawl.com/crawler-identity.html) is the starting point for checking our published IP ranges and signing keys.

Under our active [request identity protocol](https://oxcrawl.com/crawler-auth.txt), outbound crawl requests carry a fresh request ID and an Ed25519 HTTP Message Signature. The signature binds the method, target URL, and request identity. Retries, redirects, and requests for browser resources have their own identities. Publishers can verify authorization using the signed fields and the published key, then use their server logs to confirm receipt.

## A share for the site that serves the page

In paid mode, each eligible page consumes one credit. A page qualifies when the fetch succeeds and returns usable content without a block or challenge. Retries, redirects, and an HTTP-to-browser handoff are part of the same logical page. Free and bonus credits generate no publisher revenue.

Where publisher revenue sharing is enabled, **70% of the consumed credit's purchase value** accrues by default to the final origin that served the content. An agreement can set a higher share, up to 100%. The credit's value comes from the actual USDC or USDT paid for its purchase lot. We keep that asset and value throughout accounting and carry fractional amounts forward.

Earnings accrue by origin, including for sites that have yet to be claimed. Website owners can verify domain control through DNS to view their ledger. Payouts are grouped by origin and asset, reviewed manually, and reconciled against a Solana transaction. The ledger records what has accrued and which transfers have been confirmed.

## Try it on a page you know

Start in the [playground](https://oxcrawl.com/), or make a Scrape request with your API key.

```sh
curl -sS -X POST 'https://oxcrawl.com/api/v1/pages' \
  -H "Authorization: Bearer $OXCRAWL_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/html","fetch_mode":"auto"}'
```

## Try a guest scrape

Try any public HTTP or HTTPS URL without an account or API key. The trial follows the playground’s quota rules and defaults to 20 total pages per source IP, with no daily refill. The response uses the standard page JSON format, with the extracted content in `markdown`.

```sh
curl -sS -X POST 'https://oxcrawl.com/api/v1/trial/pages' \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/html","fetch_mode":"auto"}'
```

oxcrawl is in active development. The [API reference](https://oxcrawl.com/docs.html) covers request options and response fields. If you run a site, [For publishers](https://oxcrawl.com/publishers.html) explains how to verify a domain and where to ask about crawler access or revenue sharing.
