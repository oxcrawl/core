# Signed real-time crawl requests (v1)

## Public statement

Every request sent under this profile receives a fresh random request ID, nonce,
creation time and Ed25519 signature. Retries, redirects and later visits to the
same URL receive new identities. Our HTTP transport does not intentionally
resubmit an already-sent signed authorization. Duplicate copies of an ID and
signature are not evidence of multiple independently issued authorizations;
they are suspected replay or transport anomalies, not proof of who replayed them.

A signature authenticates the authorization and its declared time. It does not
prove delivery, actual arrival time, exact network send count, or the identity
of a replayer. Historical signature verification remains possible after expiry.
An expiry limits acceptance of a new live request, not the lifetime of evidence.

The profile uses RFC 9421 HTTP Message Signatures, RFC 9530 Content-Digest,
Ed25519 and SHA-256. It is not post-quantum cryptography. No TEE is required. Independently verified RFC 3161 receipts establish an
upper bound on evidence existence, separately from the crawler signature.

## Wire profile

HTTPS is required for the signer and key directory. A public crawl target may
use HTTP for a free GET or HEAD with no credentials or request body. Plain HTTP
does not authenticate the origin or protect response bytes in transit.
URL credentials are rejected and fragments removed. The signature base uses the actual case-sensitive method and canonical URL emitted
by the transport. The implementation accepts uppercase method tokens containing
letters and hyphens. Header names are case-insensitive; signed field values are
trimmed for surrounding SP/HTAB as in RFC 9421. Duplicate signed fields are
rejected. Only this constrained profile is accepted by the reference verifier;
it is not a general RFC 9421 parser.

The signature label is `crawl`. Covered components, in order:

1. `@method`
2. `@target-uri` (including scheme, authority, path and complete query)
3. `content-digest` (`sha-256=:BASE64:`), including for an empty body
4. `oxcrawl-request-id` (32 random bytes encoded as 64 lowercase hex characters)
5. `oxcrawl-signer` (canonical HTTPS signer origin ending in `/`)
6. `oxcrawl-signature-version` (`1`)
7. `content-type`, only when present

Parameters, in order: `created`, `expires=created+60`, `nonce` (32 independent
random bytes in standard base64), `keyid`, `alg="ed25519"`,
`tag="oxcrawl-request-v1"`. The `crawl` entries in `Signature-Input` and
`Signature` carry that component list and the Base64 signature respectively.
New signed requests add a `bot` entry to both headers and send `Signature-Agent`.
This Web Bot Auth companion is issued for v1, v2 and v3. The verifier continues
to accept historical evidence containing only the `crawl` signature.
The signature base ends with the RFC 9421 `"@signature-params"` line and has no
trailing newline. Fields and parameters cannot be omitted or reordered.

Caller-supplied signature/profile headers and HTTP framing/Host overrides are
rejected by signed HTTP requests. Browser interception replaces previous
signature headers to ensure redirect inheritance cannot reuse an authorization.
The verifier takes trusted signer identity, key ID and a 32-byte Ed25519 public
key from configuration, never follows an arbitrary key URL supplied by a request.

## Worker integration

The deployed dedicated-host signing broker and rollback runbook are in
`deploy/aws/security/README.md`. Workers use its pinned private TLS endpoint; only
the isolated broker role can invoke the unchanged regional KMS key, from its fixed
egress address. The broker uses a leased JSON private API at `/v1/sign-v3`
for signature bundles and retains `/v1/sign` for legacy v2 workers.

`Options.request_signer` accepts an `Arc<dyn RequestSigner>`. Software
`Ed25519Signer::from_seed` is available for tests and explicitly trusted hosts;
it is not automatically loaded into production workers. The isolated production
broker uses AWS KMS `ECC_NIST_EDWARDS25519`,
`ED25519_SHA_512` with `MessageType=RAW`. This is standard Ed25519; do not
substitute the prehash variant. The private key remains in KMS. Broker KMS configuration:

- `OXCRAWL_KMS_KEY_ARN`: immutable regional key ARN, never an alias.
- `OXCRAWL_KMS_SIGNER_IDENTITY`: trusted HTTPS identity origin.
- `OXCRAWL_KMS_PUBLIC_KEY`: pinned raw 32-byte public key, base64.
- `OXCRAWL_KMS_EXPECTED_ROLE_ARN`: expected ECS task role.
- `OXCRAWL_REQUEST_AUDIT_BUCKET`: dedicated regional evidence bucket.
- `OXCRAWL_REQUEST_SIGNING_REQUIRED=1`.
- `OXCRAWL_AUDIT_ANCHOR=1` on the designated anchoring worker only.

Task credentials come only from the fixed ECS link-local credentials endpoint;
role/account and credential expiry are checked. SigV4 computation uses the
bounded CPU executor, while the existing ring engine performs credential/KMS
transport. The signer uses a five-second timeout without redirects or automatic
retries. Every returned signature is verified against the pinned public key.
`probe-signing` performs a domain-separated random challenge without crawling or
opening the frontier. Distributed fetch workers require signing; an environment
flag cannot disable this. Local library consumers must opt into signing.

Production workers configure `OXCRAWL_SIGNER_URL`, `OXCRAWL_SIGNER_KEY_ID`,
`OXCRAWL_SIGNER_IDENTITY`, `OXCRAWL_SIGNER_PUBLIC_KEY` and the dedicated
`OXCRAWL_SIGNER_CA_DER`. `OXCRAWL_SIGNER_TOKEN` is injected from Secrets Manager;
workers have no direct KMS configuration or Sign permission. The CA is scoped to
a separate signer engine. The remote adapter requires a captured delivery lease,
verifies the returned signature, and relies on the broker's durable fenced audit
instead of writing a duplicate object. It is an alternative backend, not combined
with KMS. Partial or conflicting configuration fails startup.

Every signed crawl requires a `RequestAudit` scope. Regional frontier executions
install one automatically. Before send, the callback appends a fenced `request_authorizing` event, writes
a create-only S3 authorization object, then appends `request_authorized` under the
captured delivery lease token.
TiKV checks that token atomically in the event transaction. Browser child tasks
explicitly retain this audit scope. Failure to persist authorization blocks send.
Standalone consumers must supply an equally durable, fenced audit implementation;
there is no production in-memory/logging fallback.

Each audit record contains request ID, origin (without path/query), method, times,
key identity, signature headers and a SHA-256 commitment to the signature base.
It does not contain body, Cookie, Authorization or full URL. Authorized records
are intent, not delivery receipts: cancellation or a crash can leave authorized
requests unsent. The existing authenticated crawl events API exposes these records.
`GET /internal/signing` exposes the current public key as an OKP/Ed25519 JWK
under the existing internal API authentication; `/health/io` also reports signing
configuration. Neither endpoint is a historical key directory.
No public tenant events endpoint is introduced.

HTTP redirects are signed independently, TCP Fast Open and prefetch are disabled
for signed requests, and signed transport queue deadlines are capped. TLS 0-RTT
is not enabled. The legacy Tokio fetcher rejects signing contexts rather than
silently bypassing signing. Internal LLM/parser service calls made by runtime
composition remain separate from crawl requests.

Browser interception signs requests with exact binary body entries, explicitly
replacing CDP post data. Missing file bytes, text-only body representations,
more than 128 entries or more than 1 MiB fail closed. Signed sessions require an
ephemeral profile, verified TLS, no custom browser arguments, and no proxy.
HTTP/2, QUIC and connection reuse are disabled in this constrained browser mode.
Dedicated workers are guarded before execution; their HTTP traffic is intercepted
by the ancestor page and completion is correlated across target sessions.
Streaming APIs, persistent/shared/service workers and nested dedicated workers
are blocked. Unsupported targets/guard installation failures fail the crawl.
A real Chromium TLS fixture checks redirects, iframe/resources, binary POST,
dedicated-worker HTTP, blocked streaming/nested workers, and pre-response disconnects.
This fixture establishes those paths on the tested browser image, not a proof of
all possible browser internals or a capacity certification.

Signed local/legacy executions without a durable audit scope fail closed. The
current direct map/discovery API has no regional execution lease and must not be
advertised as signed-map support until it is routed through a leased execution.

## Optional website integration

No website participation is needed for ordinary receipt or later offline
verification. For independent evidence, retain method, original effective URL,
Signature, Signature-Input, all covered headers, and body if body integrity must
be checked. Ordinary access logs usually do not retain these automatically.

For historical verification call `request_signing::verify_request` with
`now=None` and the trusted historical public key. Run this CPU work on a bounded
executor. Report key compromise/revocation status separately from mathematical
signature validity. The API cannot infer whether a compromised key was trusted
at the claimed time.

For live replay rejection use `verify_live_request` before cache lookup or
forwarding. Provide a shared `ReplayStore` with atomic insert-if-absent keyed by
trusted signer, key version and nonce. The reference API validates signatures
before consuming nonce, allows 30 seconds of clock skew, and retains nonce until
`expires+30`. All receiving replicas must see the same atomic state. Never use
per-process caches, eventually consistent KV, or eviction of unexpired entries.
Restart/failover must preserve entries; otherwise fail closed until all possible
previous signatures have expired. Store errors reject authentication. A captured request can race the original;
nonce consumption guarantees at most one acceptance, not which connection wins.
Use the published fixed-egress allowlist as an additional network-origin check,
using only trusted proxy connection metadata. A fresh
retry is a new signed request, not an exactly-once business operation.

The repository supplies the verification library/interface and concurrency tests,
not a deployed CDN plugin or production replay-store adapter. Websites may put
this logic into existing gateway middleware without changing business handlers.
Close origin bypass paths and preserve original request components through any
trusted proxies. Unsigned requests do not acquire our identity by matching a
User-Agent. A malicious website administrator can bypass its own middleware;
replay rejection does not establish attribution against that administrator.

## Publication and operational prerequisites

Before enabling the public promise, deploy the regional signer and fixed egress,
publish a trusted HTTPS key directory (including historical key versions,
activation/retirement and compromise events), and publish only approved crawl
origins, not sensitive paths or tenant tasks. Do not infer a trusted identity
from an unpinned directory URL. No domain list, public keys or production DNS
records are fabricated or published by this change.

## Evidence archive and independent timestamp

Authorization objects contain no job/tenant IDs, URL path/query, cookies or body.
Their association with tasks stays behind authenticated TiKV events. The dedicated
S3 bucket is versioned, blocks public access, requires TLS and conditional writes,
and uses 90-day governance retention. Worker roles cannot delete objects or
bypass retention. Lifecycle expiry starts at 91 days and is asynchronous.
Privileged account administrators remain inside the operational trust boundary.

The anchor worker takes a unique 75-second TiKV lease, with at most one regional
TSA attempt per minute. It scans only closed minute partitions (at least 120
seconds old), up to 1,024 records per batch and eight concurrent reads. Domain-
separated Merkle leaves bind request ID and exact record bytes; the root also
commits to leaf count. Checkpoint and proof visibility are published atomically
under the current lease token. Crash recovery can leave immutable orphan objects,
but stale workers cannot publish their links. Source evidence survives TSA outages;
receipts remain pending and callers must not label them independently timestamped.

The initial provider is `http://timestamp.digicert.com/`. Only a SHA-256 Merkle
commitment and random nonce are sent. The unencrypted transport is not trusted:
the application verifies RFC 3161 status, nonce, imprint, CMS attributes/signature,
exclusive critical timestamp EKU and certificate chain against the pinned DigiCert
Trusted Root G4 at token generation time. Invalid responses never become proofs.
Provider/root changes require review; arbitrary user-provided trust roots are not
accepted. This implementation does not perform online revocation checking or
provide qualified long-term legal evidence; incident/revocation history must be
assessed separately. No paid contract or availability SLA is established.

`timestamp::proof::verify_request_receipt` composes the original HTTP signature,
authorization commitment, Merkle path and TSA verification using a caller-trusted
historical crawler key. TSA validity alone does not establish crawler identity.
Independent real TSA fixtures and independently constructed Merkle vectors cover
this composed path. Keep historical public keys after evidence expires.

Public publication routes prepared by the nginx template:

- `/.well-known/oxcrawl-signing-keys.json`: pinned versioned public key document.
- `/.well-known/oxcrawl-egress.json`: reserved regional egress address.
- `/crawler-auth.txt`: deployment status and public policy.
- `/.well-known/oxcrawl-crawl-origins.json`: paginated observed authorized origins.
- `/.well-known/oxcrawl-crawl-records.json`: the live departure board. Each entry includes the successful crawl's full URL, UTC time in milliseconds, and crawl task ID when available. Signatures and request IDs are not in this response.
- `/.well-known/oxcrawl-crawl-records.json?archive=1`: the recent archive of those same successes, newest first, searchable by website or full URL. Empty `q` lists recent crawls. A request ID is not a search. Each entry shows the full crawled URL, UTC time in milliseconds, and crawl task ID when available. Older entries omit the task ID. The archive is written by the display consumer, not by the crawl transaction.
- `GET /v1/crawl-board`: the live board for a signed-in account, including the signature and request ID when the crawl had one.
- `/crawler-identity.html`: public crawler IP ranges and signing keys, signing record lookup, and browser-local verification of captured request signatures.
- `/records.html`: the public board and the anonymous recent search. Watching it does not read or wait on crawl tasks.
- `POST /crawler-auth/lookup` accepts a JSON `digest` containing the lowercase SHA-256 hex of the `crawl` signature’s padded Base64 text. The public response contains the signed origin and creation time. This lookup covers signatures indexed during fenced signing authorization and uses the audit retention period. Existing receipts can still be looked up by request ID and creation time.
- `/crawler-auth/proof/REQUEST_ID?created=UNIX_SECONDS`: the same public record, plus timestamp status when a receipt exists.

Public crawl records contain the authorized HTTP(S) origin, method, times, signer,
key id, signature, signature input and content digest. They do not contain
customer or tenant identity, billing, URL paths or queries, or any crawl result.
The request ID selects one receipt; it is not a search key for customers or page
bodies. The authenticated operator endpoint
`/internal/signing/audits/search` matches a supplied candidate URL against stored
commitments within a maximum five-minute window, 128 records/page. Searches
require `X-Internal-Token` and a separate `X-Audit-Read-Token`. Configure the
admission process with `OXCRAWL_AUDIT_READ_TOKEN`, or leave it unset to disable
the endpoint. Give the second credential only to operators who need audit
access. For regional ECS, inject it with `audit_read_token_secret_arn`. General
pools omit results from the private audit profile. Public origins
are authorization observations, not delivery proof; records age out logically
after 90 days. Incremental TiKV GC removes expired origin/index/event entries;
monitor GC lag, since physical deletion is eventual and TSA backlog can delay it.
No directory or public promise is active until the production rollout completes.

For approved-source jobs, the authorization is written under the private audit
profile in the regional archive, with the same storage controls. Public proof
lookups reject that profile and the timestamp anchor skips it. The regional
store also skips public origin registration, and successful approved-source
pages do not enter the public departure board or its archive. The operator
audit search can still examine the retained authorization evidence.

Before production: run protocol/tampering/replay, cancellation/fencing/failover,
source/dependency and syscall checks in the actual deployment container; inspect
real Chromium traffic; verify no proxy retry or TLS interception changes the
promise; validate target-scale capacity. Existing owned I/O debt is unchanged,
so passing the regression gate does not mean full io_uring compliance. Production
changes require the contract's concrete plan, backup, rollback and user approval.

## Initial production activation

Activated 2026-11-13 23:36:44 Asia/Singapore in ap-northeast-1 under the explicitly
approved migration-mode exception. Worker revision 9, browser revision 8 and web
revision 8 implement the public endpoints; existing I/O debt remains. The public
evidence paths use the existing fetch health listener (8082), retaining host
rules that prevent web from reaching the management API (8081). No management or
crawl route is added to the public read facade. Three owned HTTP/Chromium wire
requests and their publicly retrieved independent timestamp chains were verified
offline against the actual pinned KMS key. See the deployment runbook for rollout,
backup, final evidence and rollback details. Maximum public-origin inventory is
100,000 entries; exhaustion rejects new origin authorizations. Timestamp batches
are bounded to 1,024 records and one regional attempt per minute, so sustained
higher authorization rates can create an asynchronous proof backlog. This is not
a 128-replica capacity certification.

## Publisher billing profile (v2)

New regional signed requests require gateway-created `config.billing`. Missing or
conflicting context blocks signing. Offline v1 verification remains supported;
v1 never authorizes a publisher payment. Unsigned local library use is unchanged,
but the billing interface requires regional TiKV execution.

V2 uses `oxcrawl-signature-version: 2`, tag `oxcrawl-request-v2`, and covers
`oxcrawl-billing` immediately after `oxcrawl-signature-version`, before optional
`content-type`. All other v1 fields, times, nonce and replay rules remain in force.
The billing header is canonical standard-base64 encoded UTF-8 JSON, emitted in
this order: `page`, `payment`, `price`, `resource`. `payment` explicitly declares
`free` or `paid` and must agree with the funding source. The page object contains `page_id`, optional `crawl_id`,
`reservation`, `entrypoint`, `funding`. Regional allocations always include the
owning crawl ID, allowing synchronous clients to read its events/results. Funding is `monthly`, `purchased`, `bonus`
or `free`; only monthly and purchased authorize publisher fees. `price` is null
for free/bonus requests and resources. Otherwise it contains canonical HTTPS
`origin`, `agreement`, `version`, three-letter `currency`, and integer minor-unit
`amount`. `resource` is a boolean. Unknown fields and noncanonical encoding are
rejected. The decoder caps encoded billing at 2048 bytes. No user identity, URL
path, credentials or lease token is included.

The trusted budget includes reserved monthly, purchased and bonus quantities and
at most 128 distinct publisher prices. TiKV assigns a stable funding slot to each
logical page under its delivery lease. HTTP retries and browser handoff retain
that page and funding; each network authorization still gets a new request ID.
The broker independently reads the allocation and budget and rejects changed
funding, reservation, origin, agreement, version or amount before invoking KMS.
V2 workers request both signatures through the existing `/v1/sign-v3` bundle
endpoint. Update brokers before these workers in a coordinated rollout. Bundled
v2 requests require two KMS `Sign` calls per authorization.
An unknown paid main-request origin is rejected; resources have no independent
publisher fee. Cross-origin main redirects need their own configured agreement.

`PageDocument.billing` joins a result to its reservation and signed requests.
`page_billing_completed` crawl events contain region, page, optional authorized
price and the archived main-request reference. The event, persistent completion
record (`c4/billing/completed/{crawl}/{page}`), and page are written atomically in
one fenced TiKV transaction. A completion with a price requires a committed
`request_authorized` for that main-request origin. Retrying publication does not
create another completion. A page without an HTTP response has no publisher
payable, even if a failed result is returned. An HTTP error response still counts
as a returned result. Authorization is intent; only a matching completion creates
a payable. This is an accrual ledger, not a wallet transfer or x402 integration.

Completion records are retained when crawl result data is deleted. Do not delete
financial records until they are reconciled and archived according to the
operator's retention policy. Existing crawl events/results APIs expose joins;
there is no public tenant-wide or publisher-wide financial lookup endpoint.

Roll out only after preparing gateway schema backups and rollback: pause new
admission, drain/reconcile old gateway holds and worker jobs, apply the gateway
migration, install v2 gateway/worker/broker/verifiers, validate fixtures, then
resume. A v2 budget must not be sent to an old worker (unknown config fields could
be ignored). Rollback requires paused admission and draining v2 work before
restoring old binaries; retain the additive financial columns and receipts.
Neither this change nor tests apply production migrations or transfer funds.

Regional page billing rejects unowned legacy UUID crawl IDs. New ECS work uses
the configured cluster region or supported container `AWS_REGION` for owning IDs;
this does not rewrite the existing TiKV cluster contract. Drain existing legacy
work before enabling v2; never relabel or replay it across regions.

## Credit-based revenue profile (v3)

New credit-mode behavior, exact fractional shares,
manual publisher reconciliation and coordinated rollout are specified in
[credit-revenue-v3.md](credit-revenue-v3.md). V2 above remains a historical
fixed-publisher-price contract; v3 does not change its amount units.
