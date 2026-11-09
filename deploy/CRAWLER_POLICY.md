# OXCRAWL crawling policy

OXCRAWL is an identified, permission-respecting crawler. It does not attempt to
complete challenges, rotate proxies after an access denial, disguise itself as a
browser, or reuse challenge cookies.

## Identity and request rate

- The default `User-Agent` is `oxcrawl/<version>` and links to this project's
  repository. Set `OXCRAWL_USER_AGENT` to a stable, truthful operator identity
  with a public contact URL before production use.
- The default ceiling is one request per second per host. `OXCRAWL_RPS` may set
  a lower ceiling; it must never be used to override publisher directives.
- `robots.txt` is checked before every uncached crawl. OXCRAWL honours the
  most restrictive applicable `Crawl-delay` and `Request-rate` value, including
  for concurrent callers in the same worker process.

## Access controls

- A missing `robots.txt` (HTTP 404 or 410) is treated as an empty policy.
  A challenge, access denial, rate limit, server error, or network failure while
  reading it fails closed: the requested content is not fetched.
- `cf-mitigated: challenge`, challenge pages, and access-denial pages are
  terminal outcomes. They create a 30-minute in-process host cooldown; later
  crawls fail without opening another connection to that host.
- `Retry-After` is honoured for up to 24 hours. HTTP 429 and 503 also apply
  shared per-host exponential backoff.
- `OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES` is permitted only with direct,
  documented publisher authorization. It does not bypass Cloudflare or any
  other access restriction.

## Cloudflare verified bot onboarding

For large-scale recurring crawling, the operator must publish a stable identity
and egress IP ranges, then submit OXCRAWL through Cloudflare BotBase using Web
Bot Auth or IP validation. This repository cannot complete that account-level
submission because it requires the operator's Cloudflare account, public IP
ranges, and ownership attestation.
