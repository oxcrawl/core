# Signing-key isolation and AWS hardening

## Client-certificate hardening (deployed 2026-11-14)

The user requires the business host's existing SSH access to remain available.
Do not remove its port 51222 ingress rule or change its allowed sources as part
of this hardening. The signer retains its current public AWS egress and private
signing ingress; no PrivateLink endpoints are proposed in this change.

The regional signer client now supports mutual TLS on its dedicated ring engine.
Set `OXCRAWL_SIGNER_MTLS_REQUIRED=1` together with the existing pinned
`OXCRAWL_SIGNER_CA_DER` and two secret-backed settings:

- `OXCRAWL_SIGNER_CLIENT_CERT_DER`: base64 DER leaf certificate, issued directly
  by the private transport CA with clientAuth EKU and the approved DNS identity.
- `OXCRAWL_SIGNER_CLIENT_KEY_DER`: base64 DER private key matching that leaf.

Both values are bounded to 8192 encoded bytes. Missing, malformed or mismatched
material fails startup when mTLS is required; it never retries anonymously.
Without the new settings the existing pinned-server TLS deployment remains
compatible. Client credentials and the private CA remain confined to the broker
engine and must never be added to crawl-target, browser or KMS TLS configuration.
Bearer-token authentication, public-key pinning, lease fencing, regional budgets
and evidence persistence remain required after the TLS handshake.

### Approval and activation sequence

The activation sequence below was completed for this rollout. Future changes
require fresh approval and evidence. Before activation, review the exact diff,
pin new worker/browser image digests,
capture live task definitions/counts, execution-role policies and the signer's
stunnel configuration, and hash the private rollback capture. Obtain approval
for the worker/browser update, certificate secrets and stunnel change. Preserve
the existing KMS key policy, public identity, EIPs, security groups, SSH and data.

After approval, issue separate worker and browser leaf/key pairs with DNS SANs
`core-worker` and `core-browser`. Keep validity within the issuing CA lifetime;
monitor and renew them before expiry. Put each pair in a dedicated Secrets
Manager JSON secret with `cert_der` and `key_der` fields; inject those fields
through ECS `secrets` references, never plaintext task JSON, command arguments,
images or logs. Grant the existing client execution role only GetSecretValue on
the exact new secret ARNs. The runtime task roles need no secret-read grant.

Stage new client revisions with the required flag, their own secret references,
and the existing private signer URL and CA. Before switching production, use a
temporary, loopback-bound stunnel fixture with the captured server identity and
the following checks to test the actual pinned image's ring/signing probes.
Require a valid client certificate on the signer's `[signer-https]` section:

```ini
verifyChain = yes
requireCert = yes
checkHost = core-worker
checkHost = core-browser
```

The existing private CAfile and private-address:443 listener remain in place.
Other stunnel sections, including the mutually authenticated PD/TiKV tunnels,
must remain byte-for-byte unchanged. Check the installed stunnel syntax and
prove missing certificates, an unrelated CA and the wrong client DNS identity
are rejected. Verify successful worker/browser client handshakes, mandatory ring
capabilities and signing canaries before enforcing the live listener.

Pause admission during the bounded enforcement window. Drain live leases, replace
worker/browser tasks with the reviewed revisions, enforce the listener checks,
and terminate old TLS sessions so an authenticated connection cannot outlive the
policy change. Verify source/dependency gates, owned ring syscall traces,
cancellation/fencing and signer-unavailable behavior, then run an owned crawl
through actual KMS signing, S3 evidence and receipt verification before resuming.
Do not treat the in-memory TLS unit tests as these deployment checks or as a
128-replica capacity result. Existing I/O migration debt still applies.

On failure keep admission paused. Restore the captured stunnel configuration and
reload/restart it before restoring the original client definitions and counts;
verify signatures, evidence and service health before resuming. Retain the key,
historical evidence, old task/image digests and new secrets for diagnosis. A
rollback explicitly returns to the captured server-auth TLS plus token baseline,
not an enforced mTLS state; report that fact. No data migration or SSH change is
part of activation or rollback.

## Completed mTLS verification

Worker `oxcrawl-worker:12` and browser `oxcrawl-browser:11` use separate
client certificates with required mTLS and immutable image digests. The broker
remains `oxcrawl-request-signer:3`; only its independently operated stunnel
listener was hardened. Gateway `:6`, web `:8`, data `:1`, both host identities,
EIPs, KMS key policy and all security-group rules are unchanged, including the
business host's existing SSH access on 51222.

Both pinned images passed `probe-io`, `probe-signing-io` and `probe-signing` in
actual containers on the dedicated AWS host. The temporary local-only preflight
listener used the host's private IP on 8443 to match its existing certificate IP
SAN; the unchanged signer SG did not allow remote 8443 access. That listener is
removed and all three disposable task definitions are inactive. Missing client
certificates, an unrelated CA and a same-CA certificate with the wrong client
identity were rejected on both the fixture and the actual production listener.
The actual client also failed closed when its signer endpoint was unavailable.

Two owned HTTP crawls and one owned browser crawl completed successfully. All
three distinct production wire signatures, fixed crawl egress, S3 evidence and
independent RFC3161 timestamp chains passed offline verification. The bounded
syscall check observed 553 ring-enter calls on nine owned broker/KMS ring threads
and no owned non-ring payload calls within that scope. Third-party transports
remain excluded, not certified. Disposable TiKV reconnect/fencing tests (3),
broker archive-failure/lease-loss checks (1), ingress cancellation/disconnect/
shutdown tests (3), the runtime tests (8), and source/dependency gates passed.
Strict I/O remains blocked by the existing 60 owned findings and four transport
gaps; this is the approved migration-mode release, not fleet-capacity proof.

The new private client leaf certificates expire with the existing transport
server leaf on **2027-02-12 14:22:34 Asia/Singapore**. The existing transport
certificate-expiry alarm therefore covers the same deadline; renew both client
identities as well as the existing transport leaves before that deadline.
Certificate/key pairs are version-pinned Secrets Manager references with an exact
execution-role GetSecretValue grant; no private material is embedded in images
or plaintext task definitions. The original source data snapshots are retained,
and encrypted signer-root snapshot `snap-005a8e3c8401341f3` completed before live
configuration enforcement. This is a configuration rollout, not a data migration.

Private, checksummed deployment evidence and rollback configuration references:
the private operator journal `core-mtls/approved-20261114`. The completion record binds
service/task revisions, immutable image digests, source/binary hashes, actual
probe results, restored admission configuration and final network comparisons.

## Baseline before the mTLS rollout

Status: approved deployment on 2026-11-14, using the dedicated-host TLS variant.
The operator journal, configuration backups, four initial completed crash-consistent EBS
snapshots plus four completed snapshots of stopped EBS volumes and captured verification results are private at
the private operator journal `core-security/approved-20261114` (0700/0600).
This is preventive hardening; the existing KMS key and public identity are retained.

The deployed topology uses the signer instance recorded as `OXCRAWL_SIGNER_INSTANCE`
(`c7i-flex.large`, Tokyo), ECS cluster `oxcrawl-signing`, signer task `:3`,
worker `:11` and browser `:10`. Gateway `:6`, web `:8` and data `:1` retain their
captured definitions. Signer and crawl egress addresses are `OXCRAWL_SIGNER_EGRESS`
and `OXCRAWL_CRAWL_EGRESS` in the local production env. The user subsequently authorized capacity expansion. The original host is resized
from c7i-flex.large (4 GiB) to m7i-flex.large (8 GiB), keeping its four EBS volumes,
instance/private IP/EIP and kernel. No public DNS or database schema migration
is part of this rollout. The initially planned t3.medium was rejected
by the account's Free Plan, so a permitted c7i-flex.large was used without upgrading
the account plan. Provisioning scripts are journaled one-time operator tools,
not idempotent infrastructure reconcilers; do not rerun them on existing resources.

## Verified baseline, 2026-11-14 Asia/Singapore

Read-only capture: the private operator journal `core-security/20261114T053919Z`, directory
mode 0700 and files 0600, with a SHA-256 manifest. It contains configuration and
secret references, never private signing material or retrieved secret values.
This is a configuration backup, not a recoverable database snapshot.

- The account in `deploy/aws/production.local.env`, Tokyo cluster `oxcrawl`; worker `:9`, browser `:8`,
  gateway `:6`, web `:8`, data `:1`; ECS Exec is disabled on these services.
- The KMS key id in that file is an enabled, AWS-generated,
  single-region `ECC_NIST_EDWARDS25519` `SIGN_VERIFY` KMS key, with no grants.
  Its private material is not exported. The captured baseline key policy delegated through
  the account principal; the shared worker/browser task role has narrowly scoped
  `kms:Sign` with RAW/Ed25519 algorithm conditions.
- The worker task also includes admit; all use the same EC2 host. Task roles on
  this host do not establish a strong isolation boundary against a compromised
  host or co-located privileged process.
- Tokyo `describe-trails` and `list-event-data-stores` returned empty lists.
  CloudTrail event history is distinct from an operating retained trail.
- PD and TiKV listen on the original host loopback. Do not expose these ports,
  rewrite advertised addresses, change cluster identity or restart data services
  just to make a new signer connect.

## Implemented boundaries

The deployed broker binds `127.0.0.1:8090` on its dedicated host. Independently
operated stunnel terminates TLS on the signer's private address:443; its security
group accepts that port only from the original worker host security group, and
has no inbound SSH. Workers pin the dedicated private CA using a separate signer
HTTP engine; this CA never extends crawl-target or KMS trust. The default offline
renderer also supports an ALB variant; that variant is not deployed here.

PD/TiKV remain on original loopback. Mutual TLS tunnels expose only private
9444/9445 to the signer security group. Signer-side loopback tunnels preserve both
advertised service names/ports, verify the source certificate identity and require
a source-verified signer client certificate. No generic TCP relay is exposed.
TLS leaf keys live in separate Secrets Manager secrets and root-only host files;
node roles cannot read the private issuing CA. Leaves expire on 2027-02-12 UTC.
A CloudWatch alarm warns at 14 days remaining and treats missing metrics as a
failure. Renew leaves through `transport.py`'s reviewed issuance/install functions,
retaining the pinned CA; check peer identity and canaries before expiry. Replacing
the CA requires a coordinated client-image/task trust rollout.

The broker runs as UID 65532, read-only, with all capabilities dropped and
no-new-privileges. Its task has its own narrow signing role. IMDSv2 is mandatory;
a persistent nftables output rule blocks instance metadata for UID 65532 while
preserving the ECS task credential endpoint and the root ECS agent. ECS Exec is
disabled. The new host alone uses a deny-default OCI seccomp profile with only
three ring syscalls added. Both mandatory probes and actual production ring-thread
syscall verification passed. No privileged or unconfined container is used.
The new host's required kernel was installed during initial provisioning; the
existing production host was not upgraded. Legacy HTTP tasks had enabled SQPOLL/kTLS. The final client tasks explicitly
disable both: measured idle polling consumed nearly a CPU per fetch task on the
shared 2-vCPU data host. NAPI polling remains off.

The private API is separate from the unchanged public RFC 9421 crawl profile:

- `POST /v1/sign`: JSON `{signature_base: BASE64, lease: {crawl_id, item_id,
  partition, token}}`, `Authorization: Bearer TOKEN`, `oxcrawl-signing-key: ARN`,
  `Content-Type: application/json`. Success is exactly 64 raw signature bytes.
- `POST /v1/probe`: the same envelope with a null lease and exactly a
  domain-separated 32-byte random key challenge. Four attempts per process per
  minute; this never authorizes a crawl. Startup probes KMS directly.
- `GET /health`: process liveness after startup probes, not proof that a new
  signing/audit transaction will succeed. Use controlled signing canaries for
  end-to-end readiness, and alert on actual failures.

The service validates the exact canonical profile, pinned identity/key, public HTTP or HTTPS
target and a narrow freshness window before invoking KMS. It rejects arbitrary
messages, wrong algorithms, missing leases, known private literal targets and
oversize inputs. Domain-name checks do not establish where DNS will resolve;
the crawler's actual transport must still enforce its network policy.

TiKV atomically fences the current delivery and consumes an identity and the
calling workspace's signing budget. The workspace is read from the durable
crawl header. Set `OXCRAWL_SIGNING_WORKSPACE_RPS` to the workspace allocation
(default 32 signatures/second, range 1–128). Regional replicas share the
workspace counters and must use the same allocation. The legacy environment
variable `OXCRAWL_SIGNING_RPS` supplies that allocation when the new variable
is unset. Each publisher still has its own crawl budget. Signing identities
are retained for at least the live freshness window and reclaimed periodically
in bounded transactions. Broker cancellation, failure or key/audit unavailability
does not cause an unsigned send or backend fallback. Reattempts require fresh
request identities. At most eight connections, eight handlers and eight queued
requests exist per broker; headers/body are bounded and reads, sends and handlers
have deadlines. All direct ingress and KMS/credential HTTP payload I/O uses rings.
Submit/wait failures that cannot safely drain SQEs terminate the process rather
than release kernel-visible memory early. TiKV/S3 upstream client transport
internals remain excluded, not io_uring-certified.

Before returning a crawl signature, the broker verifies it against the pinned
public key and persists create-only S3 evidence plus a fenced TiKV event. Its
response failure can leave authorized-but-unsent evidence, as before. Worker
adapters retain the explicit audit scope solely to pass the captured lease, and
verify every returned signature; they do not write a second archive object.
Full URLs, bodies, bearer tokens and lease tokens are never logged or stored in
the public evidence. Chromium now receives only an allowlist of noncredential
environment variables. This reduces accidental inheritance; it is not a sandbox
against reading the parent process's memory/environment after a host compromise.

Only the broker task role can use the crawler KMS key. The deployed key policy
explicitly denies other signers even if another IAM policy/grant allows them.
The MFA-gated key-admin role manages policy and emergency enable/disable, but
cannot sign. The account recovery path can repair the policy. CreateGrant and
ScheduleKeyDeletion are denied until a separate policy review changes that
protection. Administrators who can replace policy or change the signer service
remain trusted; this design does not attest the executing binary.

The bucket policy permits authorization-record writes only by the broker;
existing anchor/proof read/write permissions are preserved. Ordinary deployment
CI receives explicit denies on passing signer/admin roles, changing the signer
service or using SSM on the signer host. Broker deployment uses a separately
reviewed operator role and digest. Never give CI broad SSM, EC2, IAM or role
administration rights that bypass those protections.

## Prepare review artifacts

`render.py` is offline and cannot apply anything. It verifies the private
capture manifest, preserves unrelated task settings, requires immutable regional
image digests and a different signer host, and rejects plaintext token parameters.

Parameters are six non-secret values: `endpoint` (private HTTPS URL ending in
`/v1/sign`), `token_secret_arn`, `signer_instance_id`, `pd_endpoints`, `worker_image`
and `browser_image`. These must be actual reviewed resources/digests; do not
invent production identifiers. A pre-provisioning review can inspect the renderer
and its test-only fixture identifiers; final rendering occurs only after the
separately approved infrastructure stage supplies actual identifiers.

```sh
python3 deploy/aws/security/render.py --capture PRIVATE_CAPTURE \
  --parameters PRIVATE_REVIEWED_PARAMETERS --output PRIVATE_NEW_REVIEW
```

Outputs include exact candidate worker/browser/signer task JSON, key and bucket
policies, separate runtime/execution/admin trust and permission documents, CI
denies, and CloudTrail/bucket/log-filter/alarm API input documents. All output
files are mode 0600. The status is always `review_only_not_approved_for_deployment`;
the captured loopback data layout is an explicit blocker. The CloudTrail/S3/Logs
inputs are individual reviewed API requests, not an automatic provisioning script.
Create the named log groups, logging role and SNS topic before creating the trail
and alarms. Create the trail, apply selectors with **no excluded KMS source**,
start logging, then verify delivery/log validation and the metric filters using
actual events. Apply each alarm definition separately. Alarm subscription and a
successful notification delivery test are mandatory; merely creating a topic
does not deliver an alert. Set log-group retention to 90 days; retain versioned
S3 audit logs for at least 90 days under separately reviewed storage lifecycle.
No policy or log group grants the application permission to delete these logs.

Generate a 256-bit random broker token directly into a dedicated Secrets Manager
secret after approval. Do not persist the value in tfvars, Terraform state, JSON,
shell history, image layers or logs. Both task configurations reference its ARN.
Execution roles retrieve it; runtime roles do not need GetSecretValue. The
rendered execution policy assumes the AWS-managed Secrets Manager encryption key;
if a customer-managed wrapping key is used, separately scope execution-role
Decrypt to that key, **never the asymmetric crawler signing key**. Rotate the
token by pausing admission and replacing broker and client tasks in one controlled
window; running ECS tasks do not automatically reload rotated secret values.

## Approved rollout and rollback

The user explicitly authorized deployment and push after the concrete topology,
backup and rollback plan. Four EBS snapshots completed before worker replacement;
they are crash-consistent, and this change does not claim a database restore test.
A second four-volume snapshot set was captured with all source services and
the instance stopped, before its user-approved resize to m7i-flex.large. Tokyo
on-demand compute for that host is $0.12369/hour (about $90.29/730 hours), before
credits, storage, networking, taxes and other resources. Its original kernel,
volume identities and fixed IPs are retained. The original host's
ECS/Docker/firewall/listener configuration and nginx template
are backed up under `/var/lib/oxcrawl-security-backup/20261114`.

Operator sequence: `ops.py` captures baselines and obtains conditional deployment
locks; `provision.py`, `transport.py`, `audit.py` establish isolated resources;
`host_boundary.py` protects instance metadata; `resize.py` performs the user-approved
capacity increase with stopped-volume snapshots. `reregister.py` backs up the ECS
agent checkpoint and replaces only an empty host registration, because ECS binds
a registration to its original instance type; it never uses force deregistration
or discards a live task checkpoint. `preflight.py`, the client canary
and `prod_trace.py` validate actual containers. A forced signer replacement also
verifies immediate listener restart. `gate.py pause` temporarily rejects new
crawl admission while keeping health/public read routes available. `cutover.py
apply` checks snapshots, baseline/policy drift, image-specific probes, stable
signer and trace evidence, then replaces only worker/browser and applies policies.
`permission_probe.py` checks successful broker signing and denied legacy direct
KMS signing; `fixture.py` admits only owned health URLs. `receipt_capture.py` waits
for independent timestamp receipts; the ignored deployed-receipt Rust test verifies
the captured wire and timestamp chains offline. `gate.py resume` restores the
original nginx template byte for byte. Never treat pending receipts as verified.

The new key policy explicitly denies Sign outside the dedicated signer role and
fixed egress IP, regardless of other IAM grants. The shared crawler role has no
Sign permission; the record bucket allows broker-only create operations. Ordinary
CI is denied access to signer PassRole/service/SSM administration. CloudTrail is
retained in a separate encrypted/versioned bucket with validation enabled and
CloudWatch logs/alarms. SNS targets the address in `OXCRAWL_SECURITY_EMAIL`; email
subscription delivery requires the recipient to confirm the SNS email. Check
actual subscription state rather than assuming delivery is active.

For rollback, pause admission, run `cutover.py rollback` to stop changed workers,
restore captured key/shared-role/bucket policies, and restore worker `:9` and
browser `:8` with captured counts/settings. The script also rolls back on a failed
apply. Verify signing/readiness/receipts before `gate.py resume`. Stop the dedicated
signer only after no clients reference it. Preserve the crawler key, receipts,
CloudTrail and backups. No database snapshot restore or cross-region replay is
needed for task/configuration rollback. Revoke only the journaled TLS ingress rules
and restore captured host files if separately rolling back the transport.

## Rotation and incident handling

Asymmetric KMS keys do not use automatic symmetric-key rotation. For planned
rotation, create a new AWS-generated regional Ed25519 key, retrieve and pin its
public key, publish a trusted historical key version with activation time,
canary the new key and roll out broker plus clients in a paused window. Retain
old public keys, key IDs, receipt data and activation/retirement history. Do not
schedule old-key deletion during rollout/rollback. A retired private key may be
disabled once no signer uses it; offline historical verification uses public
material and does not require an enabled KMS key.

On suspected compromise, pause admission, revoke broker access/disable signing
through the approved emergency admin path, preserve logs, identify the affected
time/role/key and publish compromise status independently from mathematical
signature validity. Replace credentials and the key with an explicit reviewed
rotation; never silently replay tasks into another region or fall back to a
local seed/unsigned transport. A compromised authorized crawler can still ask
for valid-profile signatures within live leases and budgets. KMS nonexportability
does not prove that every signing request was honest, or that a signature proves
delivery/replayer identity.

## Verification commands

Final worker `:11`, browser `:10` and signer `:3` ran their pinned final image
digests with all expected services healthy. Three owned public-health crawls
(two HTTP, one Chromium) returned 200 with distinct request IDs/nonces and the
original crawl EIP. All three complete independent timestamp chains and wire
signatures passed the ignored deployed-receipt test offline. CloudTrail matched
the old-role negative probe to an AccessDenied event, while broker signing
succeeded from its dedicated EIP. Public key bytes were unchanged. The production
trace covered nine broker ring threads with 551 ring-enter calls and no owned
non-ring payload syscalls; it does not certify third-party transports.

The first task attempt was rolled back after readiness failures on the original
4-GiB host. The user approved expansion; the final deployment followed stopped
volume backups, resize, empty ECS re-registration and disabled optional polling.
Afterward all four application readiness endpoints returned 200; observed
available memory was about 4.8 GiB and idle fetch CPU fell below 2% per task.
These are a small controlled fixture and a point-in-time observation, not a
128-replica load test. The user-confirmed SNS subscription is active.


Local evidence: canonical/tampering/replay protocol tests, eight-thread ingress
slow-client/disconnect/timeout/shutdown tests, actual syscall tracing, temporary
TiKV concurrent admission/reconnect/fencing tests, broker archive-failure and
mid-archive lease-loss tests, and the actual Chromium TLS wire fixture. AWS Access
Analyzer returned no findings for the proposed KMS key policy, broker runtime
policy and ECS task trust (using the AssumeRolePolicyDocument resource type).
Local glibc allocator startup may read `/sys/devices/system/cpu/online` before
worker execution; stack tracing attributed this to glibc `get_nprocs` from pthread
allocator initialization. The syscall check permits only that exact startup
metadata read and eventfd control wakes, never owned payload reads or writes.
These local results do not certify production capacity or production networking.

```sh
python3 -m unittest discover -s deploy/aws/security -p 'test_*.py'
cargo test --locked -p oxcrawl-core --lib request_signing
cargo test --locked -p oxcrawl-fetch-uring --lib ingress
cargo test --locked -p oxcrawl-server --lib
cargo test --locked -p oxcrawl-fetch-browser --lib
bash scripts/test-regional-tikv.sh
bash scripts/trace-signing-io.sh
python3 scripts/check-io-contract.py
python3 scripts/check-production-deps.py
```

Strict I/O remains blocked by 60 owned findings and owned transport gaps. This
work must not increase allowances or relabel third-party transports as certified.
The approved migration-mode release retains this debt; strict compliance and
128-replica capacity are not claimed.

AWS references: [KMS key policies](https://docs.aws.amazon.com/kms/latest/developerguide/key-policies.html),
[asymmetric-key rotation](https://docs.aws.amazon.com/kms/latest/developerguide/rotate-keys.html),
[ECS task-role isolation limits](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task-iam-roles.html),
and [CloudTrail recording of KMS calls](https://docs.aws.amazon.com/kms/latest/developerguide/logging-using-cloudtrail.html).

## Signer right-sizing (2026-11-14)

The approved cost adjustment changes the signer instance named by `OXCRAWL_SIGNER_INSTANCE`
from `c7i-flex.large` to `t3.small` (2 vCPU, 2 GiB). Signer task revision
`oxcrawl-request-signer:4` changes only its container memory reservation/hard
limit from 2048 to 1024 MiB; its immutable image, roles, environment, secrets,
network mode and security settings remain unchanged. The business host remains
`m7i-flex.large` with 8 GiB, and worker `:12`, browser `:11`, data, web and
gateway retain their definitions. Business SSH on 51222, both EIPs, disks,
private IPs, KMS source-IP policy and enforced mTLS are preserved.

A fresh root-volume snapshot and root-only transport/agent/firewall backups
precede the stop/change/start operation. Admission is paused and workers are
drained before the signer is stopped. ECS is re-registered with its actual
smaller memory capacity before placing tasks. Rollback restores the original
instance type and signer revision `:3`, retains mTLS, and restores the captured
worker/browser definitions before validating and resuming admission.

A live 1 GiB broker canary completed four concurrent KMS probes before the
resize. The unchanged image then passed `probe-io`, `probe-signing-io` and
`probe-signing` on the actual t3.small container. Two HTTP crawls and one browser crawl completed after the resize; all three
production signatures and independent timestamp chains passed offline verification.
The production listener rejected missing, unrelated-CA and wrong-identity client
certificates. Nine owned signer/KMS ring threads showed io_uring entry calls
and no non-ring payload calls in the bounded syscall fixture; third-party I/O
remains excluded. The private operator journal
is the private operator journal `core-signer-resize/approved-20261114`; its completion
record and signed-crawl receipts determine whether admission was restored.
These bounded checks do not establish peak-load or 128-replica capacity.

At the captured Tokyo on-demand prices and 730 hours/month, signer EC2 base
cost falls from $77.91 to $19.86, saving about $58.06/month before tax and
credits. This leaves the earlier low-traffic account estimate around $140/month
with a $160 planning budget. T3 uses Unlimited credit mode; sustained CPU above
its baseline can incur additional charges, excluded from these figures. Inspect
CPU credit balances and surplus-credit charges when usage changes. The AWS
account remains on its existing Free plan; no Paid-plan upgrade is authorized.
