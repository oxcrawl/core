# Regional ECS migration package

This package defines the regional worker configuration and cutover procedure. `release_verified`
defaults to false. Advance that gate only after the applicable source,
dependency, real-container, routing and state recovery checks pass. The worker
starts with an explicit region and either the admission role or a single
fetch lane regardless of I/O policy.

## Confirmed environment

On 2026-11-30, a read-only Systems Manager inspection of the Tokyo
application and signing hosts confirmed Ubuntu 26.04.1 LTS on x86_64, kernel
`7.0.0-1018-aws`, `kernel.io_uring_disabled=0`, and Docker `29.1.3` on
both hosts. EC2 still reports the original Amazon Linux 2023 ECS launch AMIs.

The `oxcrawl` ECS cluster reports Agent `1.108.3` and Docker `29.1.3`.
It runs one task each for `oxcrawl-data` and `oxcrawl-redis`. The Gateway
service has zero desired and running tasks. Tokyo's Core application
services run as native units. See the [current deployment guide](../README.md).

The 2026-11-11 inspection of the source instance in `OXCRAWL_SOURCE_INSTANCE` captured the previous
Amazon Linux kernel `6.18.56-125.164.amzn2023.x86_64` with
`io_uring_disabled=0`, `CONFIG_IO_URING=y`, `CONFIG_TLS=m`, and
`CONFIG_NET_RX_BUSY_POLL=y`. Recheck mandatory capabilities inside the
deployment runtime and security configuration before sending work.
Core pinning is opt-in (`OXCRAWL_PIN_CORES=1`) for measured dedicated cpusets;
shared ECS tasks otherwise keep scheduler placement to avoid pinning every
task onto the same host CPUs.

## Prerequisites and stack boundaries

Run this module as a new, independently state-backed stack in each region:
`ap-northeast-1` and `ap-southeast-1`. Never apply the historical parent
`deploy/aws/main.tf`. The regional AWS provider is fixed to the supplied `region`.
Use encrypted, separately locked Terraform state in each region. Supply all
required values in an untracked tfvars file or deployment secret store.

Each stack takes its own `s3_bucket`, `request_audit_bucket` and `signer`
configuration. The signer must serve HTTPS at `/v1/sign` and accept that
region's client certificate. Supply the signer identity, key ID, base64
Ed25519 public key and base64 DER CA certificate in `signer`. Supply the
token, client certificate and private key as same-region Secrets Manager
or SSM parameter ARNs. ECS injects those credentials into HTTP and Browser
tasks. Give the execution role permission to read those references and the
task role access to its regional content and audit buckets.

### Approved source rollout

For an approved-source pool, set `approved_source_manifest` with a complete
same-region Secrets Manager `secret_arn`, its `version_id` and the `fingerprint`
calculated from the reviewed manifest with the procedure below.
The secret's
`SecretString` holds the entire reviewed JSON object described in
[approved public sources](../../../docs/crawling-semantics.md#approved-public-sources).
The task definitions inject that version into Admit, HTTP Fetch and Browser
Fetch and set `OXCRAWL_APPROVED_SOURCES_REQUIRED=1` for each role. Use an empty
JSON object to rehearse startup and verify admission is closed to all targets.
Omit the optional object for a general-purpose pool.
Before opening admission, match each manifest review reference to its
[source evidence record](../../CRAWLER_POLICY.md#evidence-for-an-approved-public-source).

Allow the ECS execution role to call `secretsmanager:GetSecretValue` on that
secret. When it uses a customer-managed KMS key, allow that role to decrypt
with the key. Version-specific injection requires ECS agent 1.37.0 or later
on the EC2 worker hosts. See [ECS Secrets Manager injection](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/secrets-envvar-secrets-manager.html).

Keep the previously deployed version available for rollback. To change the
policy, pin the newly reviewed version in the stack input. Drain or cancel
pending affected work, keep admission closed during the switch, and verify
readiness and the policy binding across the three roles before admitting new
work. On the private task interfaces, call `GET /internal/source-policy` with
the task's `X-Internal-Token` and verify that every replica reports mode
`approved_sources` and the same nonempty `fingerprint`. Check each task
directly so the load balancer cannot hide a mismatched replica. The report
contains the loaded policy fingerprint and mode. Check `/ready` separately
for dependency readiness. Use a signing broker and audit anchor that support
private audits for the approved-source binding.

For the release record, supply the reviewed `OXCRAWL_APPROVED_SOURCES` to the
candidate worker binary in an offline environment. Include the deployment's
`OXCRAWL_SITE_POLICIES` and `OXCRAWL_USER_AGENT` settings if configured. The
command prints the canonical fingerprint used for runtime policy binding.

```sh
REVIEWED_POLICY_FINGERPRINT=$(oxcrawl-worker source-policy-fingerprint)
```

From the network namespace of each worker process, check its own loopback
endpoint with the recorded digest and the worker's existing internal token
in its environment.

```sh
oxcrawl-worker probe-source-policy --expected "$REVIEWED_POLICY_FINGERPRINT"
```

The regional templates set `OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT` on the
Gateway and `OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT` on each worker from
`approved_source_manifest.fingerprint`. A worker with a different loaded
policy exits before opening the regional control plane. The regional plan
requires a reviewed fingerprint whenever it pins an approved-source manifest,
including for regions with an independently managed Gateway. Use candidate worker
images that support the startup check and the private source admission
preflight. For a separately managed Gateway, set its expected fingerprint
after deploying those images.

The managed authorized-source Gateway enables
`OXCRAWL_COMPACT_BILLING_SUBMISSIONS=1`. Before enabling this setting, deploy
a version that can read compacted submissions to every Gateway and recovery
process sharing the billing database. For a separately managed Gateway, set
the same option after upgrading those readers. New settlements clear saved
request parameters in the settlement transaction. The background reconciler
handles eligible historical records. A rollback must keep support for
reading compacted submissions after the first records have been compacted.

Before creating recovery or billing records, the gateway checks each exact
URL, purpose, approval expiry and operator site prohibition against the
worker's live policy, and removes options unused by the approved projection.
On admission to an approved-source pool, the worker requires one internal
token and one matching `X-OxCrawl-Source-Policy` header before decoding the
request. Missing, duplicate or mismatched fingerprints fail with HTTP 412.
Upgrade any private clients before enabling the pool. The Rust wire client
can set the reviewed fingerprint with `WorkerClient::with_source_policy`.
The worker repeats the source checks at admission.

Gateway recovery records bind to the fingerprint used at submission. Scoped
Gateways recover and display only history for their current fingerprint.
Reconcile pending records before rotating the fingerprint. Existing unbound
history stays outside the scoped API. Keep history endpoints uncached at the
edge as well as in the Gateway.

Scoped Gateways reject agent, monitor, map, search, document upload and prompt
preview requests before reading their bodies. They keep historical agent and
monitor work idle and stop delivering queued crawl webhooks. Keep tenant and
monitor deletion available. Drain or retire older schedulers that share the
database as part of the switch.

The probe fails if the process reports general mode, replies with a different
fingerprint, or lacks a protected policy report. Set `--address` for a
nondefault loopback port. During a controlled rehearsal the probe can omit
`--expected` to record the active fingerprint.

Identity, quotas, and billing are outside this repository. For the independent
ECS deployment with the `oxcrawl-worker` and `oxcrawl-browser` services, run the read-only check with `AWS_REGION`,
`ECS_CLUSTER` and the reviewed `APPROVED_SOURCE_MANIFEST_REF` set.
Set `APPROVED_SOURCE_POLICY_FINGERPRINT` to the same reviewed digest.

```sh
python3 .github/scripts/roll-ecs.py --verify-approved-source-rollout
```

The check verifies the deployed task definitions and every running replica.
It compares both Core services with the reviewed manifest reference and
fingerprint. It also checks the Gateway fingerprint, region, billing cleanup
flag, and the presence of the worker and database settings. It rejects ECS
environment files and runtime overrides that could change these values.
ECS health verifies the configured container checks. From each Gateway
replica's network namespace, call its loopback `/ready` to verify its live
worker connection and protected policy report. Use the Core per-process probe
above to verify the loaded fingerprint on each Core replica.

The independent Core image workflows use the Core portion of the check before
replacing either service. With both reviewed values unset, each Core image
release checks its peer for a pinned policy and rejects mixed modes.

Validate with a controlled endpoint and a disposable tenant before releasing
real data. With the empty manifest, confirm that admission rejects the test URL
and the endpoint receives no request. With the reviewed test manifest, verify
that only configured fields reach the result API. Test an unapproved redirect,
a field that changes type, and expiry through both the result API and current
storage. Record the region, role task revisions, manifest version, reported
fingerprint and outcomes together. Retest representative approved production
endpoints under their actual permissions before opening customer traffic.

The local lifecycle test uses a synthetic publisher response, the regional
TiKV queue and the authenticated result endpoint. It verifies that the result
endpoint hides expired fields before the periodic cleanup removes them from
current TiKV records. To reproduce it against disposable dependencies, run

```sh
bash scripts/test-regional-tikv.sh cargo test --locked -p oxcrawl-server --lib \
  approved_projection_survives_the_queue_and_expires_at_the_results_api -- --ignored
```

Verify `Cache-Control: no-store` on private result responses at each HTTP hop.
Core emits it on the approved-source internal API. The gateway sets
`Cache-Control: private, no-store` on its private crawl results and event
streams, including authentication failures. Confirm the deployed gateway and
edge rules with authenticated requests, and verify removal of any previously
cached results.

A new fingerprint hides crawls admitted under the previous fingerprint from
result, event, status and listing endpoints in the updated pool. This applies
to every change to the manifest, including changes to unrelated sources.
Keep result ingress closed during a revocation until the old replicas are
drained and all replacement replicas report the new fingerprint. Never
restore a manifest containing a revoked approval during rollback. Existing
data still follows its retention and deletion rules.

For cancelled crawls, verify that cancellation has committed before replacing
the old pool. Updated workers can finish and acknowledge those queued
deliveries without fetching or publishing a page. Live deliveries with a
different fingerprint remain unacknowledged, since they may belong to a
different replica during rollout.

### Content bucket version retention

The regional stack can optionally manage version expiration for the dedicated
versioned `s3_bucket`. Set `content_noncurrent_retention_days` to the reviewed
number of days after an object becomes noncurrent through deletion or
replacement. The rule expires those versions and removes delete markers when
they are the only remaining version. Current content has its own retention
policy. The rule requires a bucket in the region and separate from
`request_audit_bucket`.

Treat this option as a transfer of ownership of the bucket lifecycle
configuration. Inspect `GetBucketVersioning` and
`GetBucketLifecycleConfiguration` before including it in a release plan. For a
bucket with existing rules, manage the version rule alongside those rules in
the configuration that already owns them. Limit lifecycle-management IAM
permissions to the dedicated content bucket and keep encryption and TLS in
place for content access. Core requires HTTPS for S3 endpoints outside
loopback. The cleartext loopback option is reserved for the isolated startup
fixture. Verify encryption on historical versions separately from the bucket's
default encryption setting.

S3 applies a new lifecycle rule to eligible historical versions as well as new
versions. Before rollout, check the version inventory, retention obligations
and tested recovery plan. Verify expiration afterwards with
`ListObjectVersions` or S3 Inventory. Lifecycle deletion is asynchronous.
Account for historical version storage and the storage class's minimum duration
when choosing the retention window. See [S3 expiration behavior](https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html)
and [S3 pricing](https://aws.amazon.com/s3/pricing/).

For a tenant-level check of legacy content, run the read-only inventory from
an operator workstation using AWS CLI v2 and `s3:ListBucketVersions` scoped to
the dedicated content bucket. Get the tenant hash from the first 16 characters
of a trusted artifact reference for that tenant before purging. Run against
each region that held the tenant's data.

```sh
python3 scripts/check-content-versions.py \
  --bucket "$REGIONAL_CONTENT_BUCKET" --region "$AWS_REGION" \
  --expected-owner "$AWS_ACCOUNT_ID" --tenant-hash "$TENANT_HASH"
```

The report counts current versions, noncurrent versions and delete markers
under both the artifact and change-snapshot key formats. This includes
candidate keys absent from the page catalog. It lists metadata only and emits
aggregate counts. Exit code `2` means the page budget was exhausted, and
exit code `1` means the listing could not be verified. A zero count is useful
only after both scans complete and tenant writes have been quiesced. Record
the region, scan time and counts with the cleanup evidence. A legacy 64-bit
hash match alone cannot establish object ownership. Check backups, external
copies and downstream stores separately.

The module creates a cluster, three services, an internal admit ALB, capacity
provider and logs. Supply a **dedicated** ASG, private subnets,
security groups, task/execution roles, a token secret, three regional PD
endpoints, and an independent regional bucket. It deliberately does not invent
or import ownership of the running shared task, existing database volumes,
network, ASG or gateway.

Provision PD and TiKV separately, each with three nodes across three AZs and
independent recovery procedures. The default worker binary excludes SQLite and local blob adapters. They require
the explicit control-plane `local` feature in development/tests. Page caching is
disabled, matching the core fresh-fetch contract.

Worker hosts initially need at least three
`c7i.2xlarge` instances per region; this is a placement starting point. The ASG
must use a pinned, tested Ubuntu 26.04 LTS AMI with a Linux 7.0 kernel
and a preinstalled ECS agent. Require ECS cluster registration matching the
new cluster, instance scale-in protection, and enough ENI/IP capacity. Set its
maximum only after quota, storage and bandwidth tests. Never upgrade and reboot
serving hosts in place as part of a worker release. Replace drained hosts.

Permit only regional gateway -> admit ALB -> worker:8081 ingress, worker ->
regional PD/TiKV, regional S3, DNS and approved Internet destinations. Do not
expose internal core routes publicly. Only admit joins the ALB. EC2 ECS task
networking is `awsvpc`, the target type is `ip`, and workers have no database
containers or persistent task-state mounts. The task definition overrides the
image entrypoint, uses the binary's `health` command and allows 60 seconds for
shutdown. Probe kernel capabilities **inside the exact image and security
configuration** with `oxcrawl-worker probe-io` before scheduling real work.

Grant the supplied task role only its regional S3/metrics access, and the
execution role its image/log/secret access. Review seccomp and memlock limits;
never grant a blanket privileged task to make a failing ring probe pass.

## Routing and request budgets

Regional crawl IDs are `region~UUID`. Authenticated calls to another region's
`/internal/crawls/{id}` return 409 and `x-oxcrawl-region`. Configure each
regional gateway with its local `OXCRAWL_GATEWAY_REGION`, the other region's
private `OXCRAWL_PEER_WORKER_URL`, and that worker's
`OXCRAWL_PEER_WORKER_TOKEN` secret. The separate gateway repository implements
owner-region routing for status, pages, events and cancellation, with Tokyo as
the owner for pre-migration IDs. Verify these paths from both gateways before
authorizing global DNS. Do not retry existing work in a different region.

`../global-routing` creates latency records pointing to healthy **gateway**
ALBs, with a separate `routing_verified=false` guard. It is not a mechanism for
migrating existing task state. Gateways must stop new admission when regional
readiness is unhealthy; existing tasks wait for recovery or an explicitly
approved replay with a new regional ID and an audit link to the original.

Both regions default to 0.5 sustained RPS. HTTP and Browser share the same
TiKV-backed per-origin request budget within each region, and the regional
frontier also limits execution by registrable host. This divides the default
global 1 RPS sustained budget. Each region has its own burst and cooldown state.
Publisher-specific lower limits and exclusive region assignments must be
propagated by the gateway/policy configuration before dual-region traffic.
Core does not yet implement a global publisher-budget configuration service.

The regional origin allocation is immutable after registration in TiKV. Check
the existing allocation before reusing a database. A deployment configured at
500 milli-RPS will fail startup against a database registered at 1000. Schedule
any change to that database as a separate, drained and backed-up migration.
The migration must update both the registered allocation
(`c4/origin-budget-config-v1`) and the rate in the existing per-origin rows
(`c4/origin-budget-v1/`). Changing the allocation alone passes startup after
the migration but leaves previously seen origins failing admission. Preserve
the stored token balances and cooldown deadlines rather than initializing
fresh bursts. Verify both previously seen and new origins before enabling
Singapore admission.

## Scaling and observability

Each region defaults to two replicas per role. Set `replicas.admit`,
`replicas.http` and `replicas.browser` independently. Terraform owns desired
counts. ECS spreads tasks across AZs and container instances and enables AZ
rebalancing for replacements. Confirm the dedicated ASG has healthy container
instances and spare capacity in multiple AZs. Only Admit is behind the
regional internal ALB. The capacity provider manages EC2 hosts.

Before release add alarms for missing metrics, oldest queued item age, failed
lease renewal, ring progress/errors, event-loop lag, memory pressure, egress
saturation, S3 failures and TiKV latency. `/internal/io` on admit and `/health/io` on fetch services currently report fetch
ring capabilities and admitted/queued work; it does not certify other I/O paths.
`/ready` now reads the job store, blob store, cluster contract and frontier,
and checks that configured fetch shards still have receivers.

Recalculate compute placement prices with:

```sh
python3 scripts/estimate-regional-cost.py
```

The script queries current AWS Price List on-demand rates for both regions and
computes with Decimal at 730 hours/month. Its original worker-host scenario is a cost reference; size the configured replica counts and rollouts separately. The data plane assumes three PD nodes and three TiKV nodes per region. Its output is a compute subtotal,
excluding ALBs, disks, NAT, S3, transfer, IPv4, gateways, logs and backups; final
monthly budget approval requires those usage inputs and measured traffic.

## Ordered migration and rollback

### Placement gate for the configured replica counts

The default six steady-state tasks reserve 14 vCPUs and 28 GiB per region.
A 200% rolling deployment can temporarily double these reservations across
all three lanes. A regional plan must account for current vCPU usage, the data
plane, the gateway and the separate signer, as well as registered ECS
resources, task ENIs, subnet IPs and ASG limits. Validate the planned placement
before serving traffic and verify that stopping an AZ's tasks leaves each lane
with working capacity.

### Cutover sequence

1. Pass the strict source/dependency gates and scoped syscall checks. Record
   verification evidence for the exact container and task environment.
   Run protocol, cancellation, backpressure and fencing tests against isolated
   dependencies. The existing fetch syscall check covers literal-address HTTP
   on ring threads only, not the full process.
2. Pin worker/browser/AMI digests and archive Terraform plan, config, protocol
   version, cost inputs and test evidence. Prove regional S3 and TiKV restores
   into an isolated stack before changing production. Obtain approval for the
   concrete plan; these files do not authorize applying it.
3. In Tokyo stop new admission and drain the legacy workers. Back up the shared
   TiKV state, existing object data and required local volumes with checksums.
   Keep the old task stopped while extracting/importing its authoritative data;
   never operate both against divergent snapshots. Verify crawl, page, event
   and outstanding-item counts before/after import.
4. Remove expired legacy heartbeat/claim/lease records only while all old
   workers are stopped. Rebuild eligible outstanding work from the durable
   frontier/job inventory; do not restore old delivery tokens. Cluster protocol
   2 registration requires the legacy live/lease/queue prefixes to be drained.
   Preserve identifiers, idempotency keys and page-completion markers.
5. Register the Tokyo regional contract, start one canary per role, test
   admission -> execution -> S3 -> query/cancel in isolation, then validate the
   configured multi-AZ replica counts before routing traffic. Use separate synthetic canary tenants. Expand traffic
   incrementally, stopping on errors, policy violations, latency regressions
   or incorrect lease results. Record metrics before each increase.
6. Build Singapore with fresh TiKV/S3, never a writable copy of Tokyo's active
   leases. Validate owner-region routes, outage behavior and the static request
   budget split before enabling global DNS. Start regional traffic only after
   both sets of canaries and owner-region tests pass.
7. Roll back image/config only within protocol 2 compatibility. Stop admission
   and drain before a state rollback; restore backups into an isolated stack,
   revalidate counts and regenerate delivery ownership. Do not start protocol 1
   workers on protocol 2 active leases, and do not restore expired leases.

Tokyo's pre-migration Browser `:20` and Worker `:23` omit
`OXCRAWL_CLUSTER_REGION`. Once TiKV registers protocol 2, those revisions
cannot reconnect as-is. Rehearse a protocol-2-compatible rollback task
definition for each service before registering the contract. The rollback
definition must carry the same explicit region, partition count and registered
origin budget. If a rollback needs the pre-registration state, use the
verified backup and the drained state-restore procedure in step 7.

### Remaining production dependencies

Before the native cutover, the 2026-11-21 read-only inventory recorded one
desired and running ECS task each for Tokyo Worker, Browser, Gateway, Web
and Data. Worker hosted Admit and HTTP Fetch in one task. Data ran PD, TiKV
and PostgreSQL together on host-backed volumes. The signer ran one task in
the separate Tokyo signing cluster. The Tokyo account had no ELBv2 load
balancers, and Singapore returned no ECS clusters. See
[Confirmed environment](#confirmed-environment) for the later inventory.

Before routing traffic to the new workers, provision independent TiKV and PD
quorums across AZs. Move the gateway PostgreSQL to an independently
recoverable HA service and verify its own backup, failover and consistency
requirements with the gateway owner. Run redundant gateway and signer
replicas behind their regional endpoints. The gateway checkout still contains
process-local admission counters and a single worker endpoint for legacy job
queries. Verify shared tenant limits and owner-region routing for those
queries before adding gateway replicas or advertising a second region.
Verify the signer instances remain isolated from fetch credentials and share
the regional fencing authority. Exercise the signed directory route against
its intended regional endpoint. Manual cutover requires the inventory,
approved plan, tested restore and rollback in this runbook.

New Map and legacy job payloads require fetch replicas that understand the
operation marker. Upgrade HTTP and Browser fetch fleets and verify both before
upgrading Admit for those operations. Preserve regional routing for all existing
IDs. The target worker keeps legacy result reads compatible with already stored
raw results.

### Tokyo in-place cutover approval

On 2026-11-19 the Tokyo production cluster registered protocol 2 with 256
partitions and retained its existing 1,000 milli-RPS origin allocation. Its
strict revisions are Browser `:23` and Worker `:25`. The protocol-compatible
rollback revisions are Browser `:22` and Worker `:24`. The single-replica
services remain on the existing Tokyo deployment topology. The separately
configured two-region budget split still requires a migration before adding
Singapore traffic.

The current `oxcrawl-data:1` task binds PD and TiKV under
`/mnt/oxcrawl`. The attached volumes tagged `oxcrawl-pd` and
`oxcrawl-tikv` are the PD and TiKV entries in `OXCRAWL_SNAPSHOT_VOLUMES`,
as of 2026-11-19. Recheck the mappings at the window.
PostgreSQL uses a separate volume in the same ECS task, so stopping the
entire data task would also interrupt its clients.

1. Close new admission and wait for active crawls to drain. Record task
   counts, current origin allocation, and the existing task definition ARNs.
   If the drain fails within the approved window, reopen admission and stop.
2. Quiesce PD and TiKV writes and take paired snapshots. Restore both to an
   isolated environment, with production credentials and worker traffic
   excluded. Verify database connectivity and compare crawl and frontier
   inventory before approving registration. Keep the live source volumes
   and the last successful snapshots available.
3. Rehearse the candidate and protocol-compatible rollback definitions
   against the restored state. Before registering on production, verify that
   the legacy heartbeat, lease and frontier prefixes are empty. If they are
   nonempty, stop for review of the remaining records.
   For a service scaled to zero, set the new task definition while keeping
   the desired count at zero. Wait for ECS to finalize that deployment before
   scaling to one. Updating both at once can briefly start the old revision
   and recreate a legacy heartbeat.
4. After registration, keep admission closed while verifying Browser,
   HTTP Fetch and Admit readiness and smoke crawls. On failure, use the
   rehearsed protocol-compatible revisions. If those fail, leave admission
   closed and use the verified recovery procedure before reopening traffic.

### Encrypting the existing Tokyo data volumes and backups

Recheck the PD, TiKV, PostgreSQL and root volume mappings before the change
window. Existing unencrypted volumes and snapshots need encrypted
replacements. The replacement path can use same-region encrypted snapshot
copies and restore those copies to new volumes with the reviewed KMS key.
Check completion and the KMS key on each copy before relying on it. See
[EBS encryption](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-encryption.html#encrypt-resources).

Record the four source volume IDs against the PD, TiKV, PostgreSQL and root
roles. Match the source snapshot IDs to the successful CloudTrail
`CreateSnapshots` response and check that the set covers all four volumes
from the approved change window. A newer PD/TiKV-only set covers the queue
stores. Use a PostgreSQL backup from the same write freeze if the recovery
plan uses a native backup instead of a PostgreSQL volume snapshot. Treat
`CreateSnapshots` as evidence of a crash-consistent EBS set. Record the
application quiesce and restore checks separately. See
[CreateSnapshots](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_CreateSnapshots.html).

Record each encrypted copy alongside its source snapshot. Verify the copy
operation in CloudTrail, then check its owner, region, `completed` state and
expected `KmsKeyId` with `DescribeSnapshots`. For each restored volume, check
its source snapshot and key with `DescribeVolumes` before opening access.

Rehearse a restore of the paired PD/TiKV backup and PostgreSQL in an isolated
environment. Compare regional ownership, pending work, tenant state and
idempotency indexes. Keep ingress closed in any restore until deletions and
policy revocations since the snapshot have been reconciled. Retain source
volumes for the approved rollback window. Record who can restore each backup,
the retention deadline and the verification of deletion for superseded copies.
Production cutover and expiry of original snapshots require approval under
the data migration plan.

The regional Terraform stack and global DNS have not been applied.
Validate multi-region outage behavior before enabling global routing.

## Local verification commands

```sh
python3 scripts/check-production-deps.py
python3 scripts/check-io-contract.py
bash scripts/test-regional-tikv.sh
bash scripts/trace-fetch-io.sh
bash scripts/test-local-postgres.sh cargo test --workspace --locked --lib --bins --tests
terraform -chdir=deploy/aws/regional test
terraform -chdir=deploy/aws/global-routing test
```

The TiKV script uses digest-pinned disposable local containers on dynamically
allocated loopback ports, runs the fencing/contract tests serially and removes
the fixture. It never uses a production PD environment variable.

`python3 scripts/check-io-contract.py --strict` checks the source contract.
The migration regression check rejects increases to the baseline relative to
the PR base. Run the mandatory ring probes in the target container before
release. The production dependency check runs separately from local fixtures.

Request bodies and non-GET methods negotiate HTTP/1.1 on the same io_uring
backend, with a separate connection pool; forced h2 prior-knowledge uploads are
explicitly rejected pending HTTP/2 upload flow-control support. HEAD, 204 and
304 finish without waiting for a body. Request bodies are limited to 8 MiB,
headers to 64 KiB/128 fields, and per-connection output to the payload limit plus
128 KiB. TLS buffering errors are propagated instead of dropping unsent bytes.

The Terraform implementation for the remaining services and data layers is
described in [Regional high-availability rollout](HA.md). The production
inventory above remains the baseline until the separately approved migration.
