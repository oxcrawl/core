# oxcrawl

We are glad to announce today that the site is officially live.

We are oxcrawl. The name comes from Rust and crawling together: oxide and crawl. We are a live, high-quality, compliant crawler API provider, and we aim to be the most compliant collection infrastructure. We offer a hosted crawler and an AI-ready data collection API. You pay for crawls, and we return 70% or more of that revenue to the sites that were crawled. oxcrawl's goal is to raise that share as high as it can.

oxcrawl turns a fetch into one simple call. Submit a URL, and that call retrieves the page from the origin and returns complete Markdown. That is all oxcrawl does.

Use **Scrape** for a single page. Use **Crawl** to start from a seed URL and continue within the depth, path, domain, and page limits you set. Every page goes through the same conversion.

You get the complete body, a live result for this request, low latency, coverage across many sites without saturating any one of them, and Markdown a model can take directly.

Every request identifies itself as oxcrawl. Payables to origins accrue in stablecoin and clear in one transfer once they reach a settlement batch. oxcrawl is in active development, and these behaviors are already fixed.

## Complete body

The default result is Markdown, the page structure stays in the result, and the Markdown follows GitHub Flavored Markdown. Headings, lists, links, code, math, footnotes, and diagram fences are kept as they appear on the source page. Code blocks keep their indentation, blank lines, and literals. Simple tables become Markdown tables. Tables with merged cells or nested tables keep their HTML, so they are not flattened into a paragraph of plain text. Links resolve to the final URL after redirects. Images, audio, and video keep responsive and lazy-loaded URLs. Open Graph and JSON-LD come back with the page metadata.

A page whose body appears only after scripts run is upgraded to a browser, and the rendered body is written into the same result. A long article that already has a readable body stays on HTTP, and a browser is not opened first. The same logical page is upgraded at most once. Open shadow roots are included in the rendered snapshot. On a video page with no readable body, when the origin provides a single VideoObject whose description is substantial enough, the title, description, duration, and upload date are written into the result.

If conversion fails, oxcrawl falls back to readable text and attaches a warning. Empty Markdown is not treated as success. Empty pages, block pages, and challenge pages do not count as usable content. Besides Markdown, the same call can also return HTML and an extraction result, plus a screenshot or PDF when you explicitly request one.

## AI-friendly

A model reads the Markdown oxcrawl returns. You do not have to keep a browser, an HTML parser, and a content-cleaning step of your own. Headings, lists, code blocks, tables, and links keep their structure. Code is not collapsed onto one line, and tables are not flattened into a paragraph of plain text. This Markdown can go into a model context as it is.

The default conversion does not call a language model. Sentences from the source page stay in the result of this fetch. They are not summarized or rewritten by another model first. When you need fields, the same call also returns an extraction result, JSON-LD, and Open Graph.

The result corresponds to the final URL visited for this request. The request ID and signature can travel downstream with the body, so you can check which origin visit produced the content.

## Fetched on this call, at low latency

Every call visits the origin when the request is made and returns the page for that response. oxcrawl does not sell a prebuilt index of the web. When the origin returns `304`, it is stating that the content is unchanged, and this call uses the body the origin has just confirmed.

A single-page call returns the page directly. You do not take a queue receipt and then poll. Decoding, parsing, cleaning, and Markdown generation finish inside the crawl process. The default path does not call a language model, and it does not hand the body to an external script runtime. The page bytes are decoded once.

The browser handles shell pages only. When the visible body in the HTTP response is already enough, the result is returned at the HTTP stage. Once the visible body reaches a readable length, further classification stops, and the full document is scanned only for shell pages. oxcrawl pays for one browser startup and one render only after the page is confirmed to be a script shell. This fast path is implemented in Rust and `io_uring`.

## Parallel across sites, paced at each origin

Parallelism happens across different sites. Regional workers scale out, and task state lives in regional storage. A failure, a cooldown, or a rate limit on one site stays on that site and is not placed into the queues of other sites.

The same origin has only one request in flight, and at least one second between adjacent requests. `robots.txt`, the body, redirects, retries, and browser resources share that slot. If the site publishes a `Crawl-delay` or a `Request-rate`, or you set a per-site rate, oxcrawl follows the stricter interval.

On a `429` or `503`, oxcrawl waits for the full `Retry-After`, including a wait longer than 24 hours. If that wait does not fit the job's deadline, the job ends as retry later and does not hit the origin again early. A human-verification response, a `401`, a `403`, or a challenge page stops that page and cools the origin for 30 minutes.

oxcrawl does not solve challenges, does not change its identity after a refusal, and does not rotate proxies. A page the site refuses stops on that attempt.

One job can therefore spread across many sites, while the number of requests and the gap between them at each site stay inside that site's own rate limit. It can spread because a connection that is waiting does not hold a worker thread.

## What Rust and io_uring deliver

Fetch connections, DNS, and page payloads use `io_uring`. After a read or a write is submitted to the kernel, the worker thread goes on to submit requests for other sites and reaps completion events as they arrive. Time spent waiting on the network no longer takes one thread per connection, so the thread count does not have to grow with the number of sites. Work can fan out across sites. Each site still has one request in flight, and that site's own rate limit still applies.

As soon as a page has been read, the same Rust code decodes it, parses it, and generates Markdown. The bytes are decoded once. Headings, code, tables, and links are preserved in that conversion. The default path does not send the body into a runtime in another language, and it does not hand the body to a language model first. What you receive in the same response is the body read from the origin this time.

Parsing runs on a bounded CPU thread pool. When a large page fills its own compute slot, connections for other sites continue to be reaped. A slow response, a cooldown, or a cancellation on one site ends only that site's request. Buffers already submitted to the kernel finish with that request, and payloads for other sites continue to be delivered.

The browser is a separate process and starts only for a shell page. Most pages finish over HTTP and become Markdown inside the process, without the cost of starting a browser. Low latency comes from this short path. Scale comes from the thread count not growing with the connection count, while the per-site limit still holds.

## Compliance on every call

### It identifies itself

Every request sent to an origin identifies itself as oxcrawl. The User-Agent starts with the product token `oxcrawl/<version>`, followed by a public contact address. Scrape, Crawl, sitemaps, retries, redirects, and browser rendering use the same identity. You cannot rewrite the User-Agent for a job, and you cannot replace it with another browser's name.

`robots.txt` matches this product token. A site can write one rule for oxcrawl and allow or refuse it alone, without affecting other crawlers.

Every request also carries a new request ID and a signature. The signature covers the method, the full URL, and the request identity. Using the public key oxcrawl publishes, the site can verify that the request it received was authorized by oxcrawl. Retries, redirects, and subresources loaded by the browser are each signed and carry their own request ID.

### It follows robots.txt

Network crawls always check `robots.txt`. The check cannot be turned off. Scrape, Crawl, sitemaps, retries, and every redirect use the same check. A disallowed URL does not receive a content request. robots rules are cached from the origin for at most about an hour and revalidated with `ETag` or `Last-Modified`. The cache stores the rules, not the page body.

Each valid fetch records one ledger entry. On a paid request, a page that returns HTTP success, was not blocked, and has non-empty content counts as one entry, priced at the actual unit price of that purchase lot. By default, **70%** goes to the final origin that delivered the content. Failures, empty pages, retries, redirects, and browser upgrades are not recorded again. Free allowance and gifted allowance create no payable to the origin. An agreement with the origin can set a higher share. The share is frozen when the job starts.

Payables for the same origin accrue first. A single page is usually worth less than the network fee of one transfer. Once the balance reaches a settlement batch, oxcrawl sends a transfer to the site owner who has completed DNS verification for the domain. Origins that have not been claimed continue to accrue.

In its own access log, the site sees oxcrawl's User-Agent and signature, and it receives requests at its own pace. The payable can accrue and then be settled. You receive the complete Markdown for the page fetched this time, and you do not pay for failed pages.

## Blockchain-friendly

The accounting asset is USDC or USDT, counted in that asset's smallest unit. The unit price is frozen at purchase. The payable for each page is calculated from the amount actually received. There is no exchange-rate conversion, and a per-page amount is not rounded into another currency. A remainder smaller than one smallest unit rolls into that origin's next settlement.

Payables for multiple pages on the same origin are combined into one Solana transfer. The site owner is paid at their own stablecoin address. The settlement record keeps the signature of that transaction. The receiving address, the asset, and the amount follow that transaction. The unit price you paid for credit, and the payable recorded for the origin, use the same frozen price.

## Current status

oxcrawl is in active development. Complete body text, Markdown for models, live fetches, low latency and cross-site scale on Rust and `io_uring`, per-site rate limits, a public identity, `robots.txt`, and accrual in USDC or USDT with batched Solana transfers all run as this page describes. Settlement batch size and API details will continue to tighten.

## Try a guest scrape

Try any public HTTP or HTTPS URL without an account or API key. The trial follows the playground’s quota rules and defaults to 20 total pages per source IP, with no daily refill. The response uses the standard page JSON format, with the extracted content in `markdown`.

```sh
curl -sS -X POST 'https://oxcrawl.com/api/v1/trial/pages' \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/html","fetch_mode":"auto"}'
```

## Try it on a page you know

Start in the [playground](https://oxcrawl.com/), or make a Scrape request with your API key.

```sh
curl -sS -X POST 'https://oxcrawl.com/api/v1/pages' \
  -H "Authorization: Bearer $OXCRAWL_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/html","fetch_mode":"auto"}'
```

The [API reference](https://oxcrawl.com/docs.html) covers request options and response fields. If you run a site, [For publishers](https://oxcrawl.com/publishers.html) explains how to verify a domain and where to ask about crawler access or revenue sharing.
