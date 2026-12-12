# Signed-crawl production rollout review

Status: **deployed and active**, 2026-11-13 23:36:44 Asia/Singapore.
Worker `:9`, browser `:8`, web `:8`; data `:1`.
This is a migration-mode release, not full io_uring certification. The source
regression gate still reports 60 owned findings; strict mode must remain failing.

## Scope and baseline

Account, region, and cluster come from `deploy/aws/production.local.env`. The reviewed cluster name is `oxcrawl`.
Current baseline: worker `oxcrawl-worker:7`, browser `oxcrawl-browser:7`, web
`oxcrawl-web:7`. Data `:1` is outside the change. Identity, quotas, and billing are outside this repository.
Only one EC2 host is available; host-network replacements require a brief outage.
The reserved crawl egress address is `OXCRAWL_CRAWL_EGRESS`; do not change DNS, EIP, host, kernel or data tasks.
There is no Singapore ECS cluster to roll out.

Read-only capture tool:

```sh
python3 deploy/aws/signing/prepare.py --directory PRIVATE_NEW_DIRECTORY
```

The capture includes original task definitions, service counts, IAM policy,
volume/snapshot inventory and a SHA-256 manifest. Keep this directory private:
it contains deployment configuration and secret references. It is a configuration
backup, not a new database snapshot. Existing snapshots must be checked for age
and usability; no database schema change or data-service update is planned.

## Preconditions and approval boundary

Before changing AWS, review the exact source diff, gate/test outputs, immutable
image digests, task JSON, IAM/bucket policies, key configuration, host-file backup
locations and this rollback sequence. Obtain approval explicitly covering the
migration-mode exception, new KMS/S3 resources and worker/browser/web updates.
The workspace AGENTS.md requires concrete plans, backups, rollback and approval;
a general ability to access AWS does not waive that contract.

Use private immutable image tags for staging; do not push release tags that
trigger unrelated workflows. Overlay the new worker binary onto the **existing
pinned browser image**, preserving Chromium and OS packages. Never ship unrelated
frontend worktree changes. The web image stays at its baseline digest; mount only
the reviewed nginx template and public identity files.

## Resource creation after approval

1. Refresh the read-only capture and reject changed service/task/image/role/EIP
   baselines. Verify all original task definitions remain ACTIVE for rollback.
2. Capture the host nginx configuration, existing signing directory if present,
   ownership/modes and checksums into a private timestamped backup. Verify the
   backup before replacing any file. Use `patch_nginx.py --baseline CAPTURED_TEMPLATE
   --output NEW_PRIVATE_TEMPLATE` to add only the 42 public-route lines to the
   live oxcrawl.com server. Preserve the legacy domain server and all existing
   production routes; the repository template is not the live baseline. Re-run
   `nginx -t` on the candidate config.
3. Create a single-region, SIGN_VERIFY KMS key with key spec
   `ECC_NIST_EDWARDS25519`. Keep root/account administration recovery, grant no
   public access and no worker administration permission. Retrieve the public key;
   verify `ED25519_SHA_512`, RAW support and RFC8410 Ed25519 SPKI structure.
   Automatic rotation is not assumed for asymmetric keys. Never schedule deletion
   during rollback: historic proofs require stable key identity/history.
4. Create dedicated bucket
   `oxcrawl-request-audit-<region>-<account>` with Object Lock enabled,
   versioning, Block Public Access, BucketOwnerEnforced ownership and explicit
   default encryption. Apply the reviewed 90-day governance retention, 91-day
   lifecycle and restrictive bucket policy. Do not alter the existing results
   bucket. Governance retention is not protection against account administrators.
5. Render exact task and policy documents using the actual key and pinned images:

   ```sh
   python3 deploy/aws/signing/render.py --capture PRIVATE_CAPTURE \
     --public-key ACTUAL_KMS_GET_PUBLIC_KEY_JSON \
     --worker-image REGIONAL_WORKER_DIGEST \
     --browser-image REGIONAL_BROWSER_DIGEST --output PRIVATE_NEW_RENDER
   ```

   Review all diffs against captured task definitions. Add a separate inline
   role policy using `worker-evidence-policy.json`; leave RegionalResultObjects
   intact. Validate IAM policy actions/conditions before applying. The shared role
   remains an operational trust boundary; pinned worker credentials are not remote
   attestation of the exact application binary.
6. Publish identity files in `preparing` state before traffic switches. Keep the
   existing frontend assets/image. Verify nginx path matching, traversal rejection,
   authentication boundaries and public proof/origin response limits.

## Canary and service rollout after approval

1. Register reviewed revisions. Run a disposable one-off signing canary with the
   fetch container's exact task role, pinned key and image, overriding entrypoint
   to `oxcrawl-worker probe-io`, then `oxcrawl-worker probe-signing` separately.
   No frontier/crawl is opened. Mandatory ring capability failure stops rollout;
   migration mode does not waive capabilities. Preserve existing measured flags,
   do not newly enable SQPOLL/kTLS/NAPI. Confirm stopped canary exit codes/logs.
2. Stop admission of new crawl work during the bounded replacement window using
   the already reviewed operational mechanism. Allow live leases to settle;
   never rewrite leases, partitions or regional task identifiers.
3. Update worker and browser independently to the reviewed revisions, preserving
   counts and existing deployment configuration. Poll until each new deployment
   is completed and all running tasks use the exact new revision/digest. An old
   unsigned task must not remain when the public promise becomes active.
4. Update web only after host files/config are staged and tested. Data
   revisions must remain unchanged. Verify ordinary web health.
5. Send only an owned controlled-fixture crawl. Verify wire signature, fixed
   egress, fresh identities across redirects/revisits, safe archived metadata,
   stale lease denial and public proof lookup. Wait through minute closure and
   an actual TSA cycle; verify the receipt offline with the published trusted key.
   A pending receipt is not a completed timestamp test. Exercise optional website
   atomic nonce rejection separately; signature-only verification cannot prevent
   a receiver from accepting a captured duplicate.
6. Activate the public statement only after these checks pass and old tasks are
   gone. Record activation time, public key document hashes, service revisions,
   image digests and evidence receipt IDs. Resume admission. Monitor KMS failures,
   signing latency, TSA backlog, anchor lease health, archive failures and GC lag.
   The regional KMS quota and one-host test are not 128-replica capacity proof.

## Rollback

On mandatory capability failure, signature mismatch, unsigned fixture request,
archive fencing failure, repeated crash or service health regression, stop the
rollout. Change the public status to `suspended` before resuming any unsigned old
worker; do not preserve an inaccurate active promise.

Restore web task `oxcrawl-web:7` and backed-up host nginx configuration/public
status files; test nginx before restart. Restore browser `oxcrawl-browser:7`
and worker `oxcrawl-worker:7` independently using their captured desired counts
and deployment settings. Wait for completed deployments and original pinned image
digests. Verify gateway/data still match the baseline. Reopen admission only once
health checks pass. Old workers may leave new evidence/index keys unused; no
existing task/state schema is migrated or deleted by rollback.

Retain the KMS key, historical public key document, versioned evidence bucket,
proofs and private deployment record. Do not delete evidence, disable the key or
remove read permissions required for receipt verification as part of rollback.
Remove added sign permission only after new signed workers have stopped and the
consequences for pending work are reviewed. TSA downtime alone leaves receipts
pending; it must not be misreported as a delivered or independently timed crawl.

## Prepared local evidence (2026-11-13)

Private review directory:
the private operator journal `core-signing/2026-11-13/preflight-1`.
`release-review.json` binds exact local-built worker/browser manifest digests,
service baselines and nginx checksums. `release-evidence-sha256.json` hashes the
captured configuration and validation logs. At that pre-approval checkpoint, images had not been pushed and no
new KMS key, audit bucket, IAM policy or ECS revision had been applied.

The full live nginx template was captured in bounded read-only SSM chunks and
SHA-256 verified (18,196 bytes). Candidate adds 42 lines and deletes none, retains
both domain servers, and passes a local nginx syntax check with fixture TLS certs.
Snapshots listed in the capture are existing completed snapshots, latest dated
2026-11-11; restoration has not been tested in this change.

Validation: 257 unit/binary tests passed, 2 ignored; isolated TiKV anchor/fencing
checks passed (3 tests); real pinned Chromium wire test passed; fetch-ring syscall
check passed within its stated scope. Controlled integration suites passed. The
complete integration command failed 4 existing public-site tests because robots
fetches against books/quotes.toscrape.com timed out; 3 other public-site tests
passed and 1 was ignored. These failures have not been relabeled as success.
The migration regression gate passed; strict gate correctly rejects the existing
60 source findings and 4 transport gaps. No 128-replica capacity result is claimed.

## Approved rollout adjustment

The user approved the migration-mode resource creation and three-service rollout.
The live host applies cgroup-specific nftables rules that intentionally prohibit
web access to the management API on 8081. These protections are retained. The two
bounded public evidence GET routes also run on the existing fetch health listener
8082, with no crawl/admin routes added there and no new socket call site. Nginx
forwards only those two paths to 8082. Proof IDs use a named regex capture so
subsequent HTTP-method checks cannot replace the captured request identifier.

A worker-only image update includes this facade on the previously built source
snapshot; no unrelated worktree edits are introduced by this adjustment. Existing
management API protections, gateway/data services, security groups, host kernel
and firewall remain unchanged. The existing health-router test checks that the
public read route is reachable while management paths remain absent. All 25 server
tests and the I/O regression gate pass; the 60 existing findings remain.

The live web parent mount is read-only. An empty mount-point directory at
`/var/lib/oxcrawl-web/signing` is required before the nested read-only signing
volume starts. Creating this directory resolved the initial web task start error;
existing frontend files were not replaced. Rollback leaves this empty directory
harmlessly in place. A temporary public admission gate and health-only wire log
are removed after evidence verification, before activation.

## Completed verification and operational record

Public HTTPS key directory and policy report `active`. The observed-origin list
and all three owned-fixture receipt URLs are reachable without application
credentials. Independent offline verification passes for each original wire
signature, distinct request ID/nonce, observed fixed egress and complete
Merkle/RFC3161 chain, using the actual KMS public key. The public directory key
was checked byte-for-byte against the KMS public key. Normal admission is restored
(an unauthenticated POST returns the ordinary 401, not the temporary 503).

Private completion record and checksummed evidence:
the private operator journal `core-signing/2026-11-13/approved-apply/deployment-complete.json`
and `deployment-evidence-sha256.json`. This record supersedes the pre-approval
local-image manifest; the registry re-encoded compressed layers, so deployed
manifest digests differ while config digests and uncompressed filesystem layers
were verified identical. The worker facade fix is a separately verified image.
The final nginx template retains all prior production routes, adds the 42 public
route lines with named receipt capture and read-only upstream 8082, and removes
the temporary admission gate and health-only wire log. Firewall policy was not
changed. ECR upload credentials created for this session were removed afterward.

Public endpoints:
- https://oxcrawl.com/.well-known/oxcrawl-signing-keys.json
- https://oxcrawl.com/.well-known/oxcrawl-egress.json
- https://oxcrawl.com/.well-known/oxcrawl-crawl-origins.json
- https://oxcrawl.com/.well-known/oxcrawl-crawl-records.json
- https://oxcrawl.com/crawler-auth.txt

Offline verification fixture runner:
`OXCRAWL_VERIFY_CAPTURE=PRIVATE_CAPTURE cargo test -p oxcrawl-core --test deployed_receipt -- --ignored --nocapture`.
The capture contains `keys.json`, `wire.jsonl` and one `receipt-ID.json` per
signed fixture request. It never includes crawler private keys or task credentials.

The signature authenticates authorization; the independent timestamp authenticates
existence by a time. Neither establishes delivery or who repeated a request.
Live duplicate rejection still requires the receiver's atomic nonce store.
