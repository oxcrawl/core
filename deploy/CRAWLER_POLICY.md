# OXCRAWL crawling policy

OXCRAWL identifies itself and respects publisher access and content-use rules.
It does not solve challenges, change identity or rotate proxies after denial,
reuse challenge clearance, or treat Cloudflare verification as publisher consent.

## Mandatory access checks

- Network crawls require `check_robots_txt=true` (the default). An explicit false
  is a configuration error. Local inline/file inputs and offline cache reads do
  not acquire network permission.
- SDK, CLI, server, sitemap discovery, conditional cache validation, retries and
  every redirect use the same policy entry point. Raw HTTP transport requests
  used by this policy return one response, without transparent redirects or
  protocol fallback attempts.
- Robots groups use the crawler's own product token, independent of browser
  compatibility strings. Matching groups are merged. Rules support `*`, `$`,
  query strings, percent encoding and longest-match/allow-on-tie precedence.
- The robots cache is keyed by scheme, host and port, expires after one hour
  (below RFC 9309's usual 24-hour maximum), and revalidates with ETag or
  Last-Modified. Concurrent readers share a cancellation-safe loader.
- Only unchallenged 404/410 responses mean a missing robots file. Other errors
  fail closed and are cached for 60 seconds to avoid repeatedly probing an
  unavailable policy. Stale allow rules are not used after a failed refresh.
- Each origin has one in-flight request in a crawler process. The default
  policy has at least one second between starts; robots share that slot.
  Explicit regional burst mode instead uses a TiKV wire-request bucket with
  capacity two and an explicitly divided regional refill allocation. It covers
  robots, content, redirects, retries and browser resources without multiplying
  allowance per worker. Publisher spacing and response cooldowns remain binding.
  Slower operator limits, Crawl-delay and Request-rate remain binding.
- 401/403, challenge bodies and `cf-mitigated: challenge` stop the request and
  cause a 30-minute origin cooldown. 429/503 honor the complete Retry-After,
  including waits over 24 hours. A wait exceeding the task deadline ends the
  task with a retry-later error; it never causes an early retry.

The single-in-flight slots are process-local. In regional burst mode, wire
budgets, publisher spacing and response cooldowns are also fenced in TiKV.
Distributed queue admission already has a shared
host token budget, but it is not a distributed lease for every browser resource,
redirect and robots request. Until that lease exists, run only one network
crawler process for an origin; multiple independent replicas cannot claim the
single-in-flight guarantee across the fleet.

## Identity and browser behavior

Set `OXCRAWL_USER_AGENT` (or `CRAWL4RS_USER_AGENT`) to a stable truthful identity
beginning with an RFC 9309 product token, followed by version and a public contact
URL. The default is `oxcrawl/<version>` with the project repository URL.
Per-task identity changes and User-Agent header overrides are rejected.

Browser requests are paused before dispatch and share the HTTP policy and origin
slots. Document responses are inspected for challenge content before scripts run.
Browser cache, downloads and service-worker interception are disabled; guarded
sessions are discarded after each page. Streaming transports are disabled.
Auxiliary worker/frame targets remain paused rather than run without an
acknowledged guard; sites requiring them may not render completely. Real
Chromium acceptance tests must run in the browser image.

## Content purposes and retention

`content_purpose` defaults to `collection`. Other explicit values are `search`,
`ai_input` and `ai_train`; ordinary collection does not imply permission for
those uses. Missing Content Signals neither grant nor restrict those uses.
Robots permission is not a copyright license, permission to republish, or proof
that a site's terms permit a particular collection.

`saving_mode` defaults to `full`. Applicable robots and response-header
Content-Signal restrictions are combined conservatively, including duplicate
groups, redirects and browser resources. `allow_policy_downgrade` defaults to
true. Set it to false to reject a page requiring reduced retention.

- `use=reference`: return only source URLs and an excerpt of at most 200 Unicode
  characters. Do not return or cache HTML, screenshots, PDF, MHTML, extraction
  results, tables, media, cookies, network/console captures or other body fields.
- `use=immediate`: keep processing in memory; return no body or derived content,
  and write no body cache or change-tracking snapshot.
- `use=full` or no storage signal: the requested mode remains the upper bound.
  It does not create rights beyond applicable publisher permissions.

Results, cards and documents include `policy`: the decision, reason, sources,
check time, declared purpose, effective saving mode and observed signals.
Legacy cache entries lacking policy metadata are not served. Entries conflicting
with current storage restrictions are deleted. Conditional 304 responses cannot
restore a body that is now restricted. Audit decisions contain no restricted body.

## Site terms and migration

`site_policies` can record `url_prefix`, `terms_url`, `review` and `prohibited`.
Trusted process-wide policies can be supplied as a JSON array through
`OXCRAWL_SITE_POLICIES`; request-level rules can only add restrictions. An origin
and path matching a prohibited rule is rejected before content access. Terms
review is an operator responsibility; the crawler does not infer consent from
robots Allow or automatically accept website terms.

Both `OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES` and
`CRAWL4RS_ROBOTS_AUTHORIZED_URL_PREFIXES` now cause startup errors, even when
present with an empty value. Remove them from deployment configuration. Ask a
publisher to update robots.txt for the bot or provide an authorized API.
The ECS rollout script removes both legacy variables.

API changes: `seed_sitemaps` now accepts `&Pipeline` and `&CrawlerRunConfig`, so
it inherits purpose, public-address restrictions, robots and request limits.
Custom CacheStore implementations must implement removal. Custom pipelines also
provide their trusted site policy list.

## Verification and rollout

Run the local compliance suite and library checks before deployment. In the
browser image, explicitly run the ignored Chromium compliance test, then use a
small publisher-approved set to verify deployed behavior. Keep rejection reasons
and policy errors observable; do not increase access attempts to improve success
rates. A Cloudflare BotBase submission, if desired, requires operator identity
and ownership verification and is separate from permission to visit a site.

References:

- [RFC 9309](https://www.rfc-editor.org/rfc/rfc9309.html)
- [Cloudflare verified bots](https://developers.cloudflare.com/bots/concepts/bot/verified-bots/)
- [Cloudflare challenge detection](https://developers.cloudflare.com/cloudflare-challenges/challenge-types/challenge-pages/detect-response/)
- [Cloudflare robots and Content Signals](https://developers.cloudflare.com/bots/additional-configurations/managed-robots-txt/)
