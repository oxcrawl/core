# Credit revenue and crawl identity, v3

This is a coordinated source change, not a production activation record. Regional
cluster protocol, region ownership and 256 partitions do not change. V1/v2 remain
historically verifiable; their minor-unit `price.amount` is never reinterpreted.

## Customer contract

Every new operation selects `billing_mode: free | paid`, defaulting to `free`.
The mode is immutable for the operation. Free uses only grants/anonymous quotas,
never monthly or purchased credits, and produces no publisher payable. Paid uses
only confirmed purchase lots, with earliest expiry first and permanent purchases
last. There is no fallback between modes. Monthly allowances expire on their
original date; refunds to an expired period do not extend that date. Permanent
purchases do not expire. An unconsumed credit never funds a publisher payment.

One effective page consumes one credit. Both customer settlement and publisher
accrual require a successful 2xx result, no block/challenge reason, and nonempty
markdown/HTML or structured extracted content. A 403/404, empty response, challenge
or transport error is returned as an attempt but consumes no credit. Admission,
attempt, time, resource and concurrency limits still apply to those attempts.

Scrape authorizes one logical page. Crawl reserves its maximum page budget and
settles effective completed pages, including partial cancelled jobs. Batch and
Search scraping use Scrape's per-page rule. Agent and Monitor retain their chosen
mode and use the same page service. Pure search/map/parse service units do not
create publisher page payables. Internal discovery and browser resources do not
create additional customer page charges or publisher payables.

Retries, HTTP-to-browser handoff and redirects retain the logical page's credit
allocation. Each network request still receives a fresh request ID, nonce and
signature. Only the final effective content origin receives one share. A new
explicit user operation may consume a new credit. Single-page REST/MCP calls
accept an optional `idempotency_key`; REST also accepts `Idempotency-Key`. A key
may contain 1–190 bytes; conflicting body/header keys are rejected. Idempotent
single-page streaming emits a completed result without replaying provisional
previews. Unknown execution outcomes retain holds for recovery, not time refunds.

## Exact value and regional accounting

A frozen lot contains its confirmed payment asset (USDC or USDT), six decimal
places, received atomic units and purchased credit count. Its credit value is
`received_atoms / purchased_credits` atomic units. Default publisher share is
7,000 basis points; Scrape/Crawl agreements may independently raise it to 10,000.
`OXCRAWL_PUBLISHER_SHARES_JSON` is a bounded array of up to 128 exact HTTPS origins,
each with `origin`, `version`, `scrape_share_bps` and `crawl_share_bps`. It is frozen
with the operation; changing configuration does not reprice existing work.

For each effective paid page the exact payable is:

    numerator = received_atoms * share_bps
    denominator = purchased_credits * 10000

No monthly revenue redistribution, per-page rounding, foreign exchange conversion
or assumed USD peg occurs. E.g. 59.40 USDC / 100,000 credits creates 415.8 USDC
atomic units for a 70% page share. Publisher payment batches aggregate numerators
by source lot, carry fractional atomic units forward and transfer whole atoms.
Zero-atom batches are rejected without consuming their entries or carry.

The fenced TiKV page transaction writes the completion, page, event and publisher
accrual together. Accruals and payout/carry records are outside crawl deletion and
have no automatic expiry. Every origin accrues, including unclaimed websites;
accrual is neither a content licence nor proof of external payment. Access and
robots restrictions remain enforced, including fee-required content that our
platform revenue sharing does not purchase from an external payment network.

Gateway PostgreSQL retains customer purchase lots/holds and a recoverable history
projection. It is not the authoritative publisher ledger. Gateway settlement uses
the worker's completed page identities and lot allocations; no cross-store atomic
commit is assumed. A disconnected or restarted gateway must reconcile its saved
operation. Missing evidence stays pending for operator investigation.

## Public signatures and Web Bot Auth

The primary RFC 9421 `crawl` signature uses version 3 and tag
`oxcrawl-request-v3`. `oxcrawl-billing` is canonical base64 JSON containing only
the opaque page authorization, operation, billing mode, target origin, resource
flag, policy/agreement version, share basis points and conditional credit value.
Free/resource signatures contain zero share and no credit value. Customer
reservation/crawl/lot identifiers and the monthly/purchased split stay private.

An independent `bot` companion covers those same method, full target URI, digest,
request identity and billing components, plus `@authority` and `signature-agent`.
It uses tag `web-bot-auth` and the Ed25519 JWK thumbprint as key ID. The two
signatures share RFC 9421 dictionary headers. The companion also covers v1 and
v2 requests. The isolated broker's `/v1/sign-v3` verifies the allocation and
lease, creates both
signatures, and persists one durable audit record before returning the bundle.
Neither signature authorizes payment before effective content completion.

`/.well-known/http-message-signatures-directory` proxies to the public signing
listener's `/public/signing/directory`. Its JWKS contains only the pinned public
key. The directory response is signed with tag
`http-message-signatures-directory`, covers request authority and response body
digest, expires in 60 seconds and is cached for at most 30 seconds. Broker
`/v1/directory` accepts only a canonical response for its own configured identity
and pinned key, with bounded issuance. It is not a general signing oracle. The
existing private signer transport remains on the ring. Cloudflare registration
and real-provider interoperability are deployment prerequisites, not implied by
unit tests or by publishing these source routes.

The bundle requires two KMS Sign calls per regional network authorization. Measure
that cost, KMS quotas, S3/TiKV amplification and TSA backlog before increasing
capacity. The current TSA batch bounds and existing owned I/O debt are unchanged.

## Publisher claim and manual reconciliation

Authenticated account sessions create bounded DNS challenges under
`_oxcrawl-publisher.<exact-host>`. HTTPS DNS-over-HTTPS checks use Gateway's
existing upstream client transport, excluded from core io_uring certification.
The regional ledger accepts a first verified owner once; later domain control
does not silently transfer historical ownership. Transfers need operator review.
Ledger responses redact customer task IDs, lot IDs and audit links; pagination
uses stored opaque tokens rather than exposing financial storage keys.

Gateway routes:

- `GET/POST /v1/publishers/claims`
- `POST /v1/publishers/claims/{id}/verify`
- `GET /v1/publishers/ledger?origin=...&after=...`
- `GET /v1/admin/publishers/ledger?origin=...&after=...`
- `POST /v1/admin/publishers/batches` — approve up to 100 entries for one asset.
- `GET /v1/admin/publishers/batches/{id}` — resume an existing batch.
- `POST /v1/admin/publishers/batches/{id}/confirm` — record an external attestation.

Only verified owners can read their ledger; only database administrators approve
or confirm payouts. The console exports the currently displayed entries as CSV.
Batch approval is idempotent and atomically assigns entries/carry. Confirmation
requires an administrator's explicit `externally_verified: true` and a Solana
transaction signature; it is a manual attestation, not an automatic chain check.
The operator must independently check recipient, asset, amount and finality.
Transaction references are reserved before the regional confirmation RPC so an
ambiguous response can be retried without assigning that transfer to a new batch.
No wallet signing key, automatic transfer or payment-network integration is added.

## Cutover and rollback

1. Run unit, contract, isolated PostgreSQL/TiKV and real-container checks. Do not
   substitute test-only adapters or compilation for runtime capability/failover
   verification. Keep strict I/O mode failing while owned debt remains.
2. Obtain production approval for concrete image/schema/config diffs, consistent
   database backups and a tested rollback. Pause admission and drain/reconcile old
   jobs, customer holds and publisher completions before schema cutover.
3. Snapshot lot provenance. Confirmed monthly periods can retain exact balances.
   Proven permanent purchases are assigned FIFO historical consumption at cutover
   using their original credit-grant/payment joins; unproven legacy balances stay
   grants. Reconcile totals before resuming; never fabricate purchase prices.
4. Install broker and workers supporting the bundle/directory endpoints, then
   gateway schema/code, then frontend. Check actual unsigned/free, paid Scrape,
   paid Crawl, error, redirect and Chromium-resource traffic and public receipts.
5. Rollback pauses admission and drains v3 work before restoring old binaries.
   Keep additive lots, financial records and confirmations. Never reinterpret v3
   contexts as v2 prices or replay tasks into another region. Real transfers and
   their reversals require separate operator actions and audit records.
