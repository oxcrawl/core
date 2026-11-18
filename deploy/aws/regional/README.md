# Regional ECS migration package

Status: migration foundation; **not ready to apply**. `release_verified` defaults
to false. The worker defaults to strict I/O policy and refuses to start while
`scripts/io-contract.json` still contains transport gaps. Tag publishing also
fails its strict gate before changing ECS. `OXCRAWL_IO_POLICY=migration` is an
explicit development/transition mode, not a compliance certificate.

## Confirmed environment

On 2026-11-11, read-only SSM inspection of the Tokyo ECS host
`i-0b3003927d50ebe23` returned `6.18.56-125.164.amzn2023.x86_64`,
`io_uring_disabled=0`, `CONFIG_IO_URING=y`, `CONFIG_TLS=m`, and
`CONFIG_NET_RX_BUSY_POLL=y`. This does not prove container seccomp permissions,
registered-memory limits, NIC NAPI support or an acceleration benefit.
Core pinning is opt-in (`OXCRAWL_PIN_CORES=1`) for measured dedicated cpusets;
shared ECS tasks otherwise keep scheduler placement to avoid pinning every
task onto the same host CPUs.

## Prerequisites and stack boundaries

Run this module as a new, independently state-backed stack in each region:
`ap-northeast-1` and `ap-southeast-1`. Never apply the historical parent
`deploy/aws/main.tf`. The regional AWS provider is fixed to the supplied `region`.
Use encrypted, separately locked Terraform state in each region. Supply all
required values in an untracked tfvars file or deployment secret store.

The module creates a cluster, three services, an internal admit ALB, capacity
provider, logs and scaling policies. Supply a **dedicated** ASG, private subnets,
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
must use a pinned, tested AL2023 6.18 AMI, ECS cluster registration matching the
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
`/internal/crawls/{id}` return 409 and `x-oxcrawl-region`. Update each regional
gateway to route status/pages/events/cancel/retry by the embedded owner region;
use an explicit Tokyo route for pre-migration UUID-only IDs. Do not retry an
existing crawl automatically in a different region. This gateway integration
is not implemented in the core repository.

`../global-routing` creates latency records pointing to healthy **gateway**
ALBs, with a separate `routing_verified=false` guard. It is not a mechanism for
migrating existing task state. Gateways must stop new admission when regional
readiness is unhealthy; existing tasks wait for recovery or an explicitly
approved replay with a new regional ID and an audit link to the original.

Both regions default to 0.5 RPS per registrable host, bounded by the existing
regional shared limiter. This statically divides the default global 1 RPS
budget. Publisher-specific lower limits and exclusive region assignments must
be propagated by the gateway/policy configuration before dual-region traffic.
Core does not yet implement a global publisher-budget configuration service.

## Scaling and observability

Each service starts at two tasks. Admit can scale to 16, HTTP/browser each to
128; that ceiling is configuration, not demonstrated capacity. The two execution
lanes have separate concurrency limits and custom target tracking on
`OxCrawl/BacklogDrainSeconds`, dimensions `Cluster` and `Lane`, target 30 seconds.
A publisher must emit `queued_items / healthy_lane_throughput_per_second`,
including a zero sample when idle. Define unavailable/zero throughput as a
positive saturated backlog signal and alarm; do not divide by zero or omit the
metric. **The publisher is not implemented yet, so enable scaling only after
its synthetic metric test passes.**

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
computes with Decimal at 730 hours/month. It includes three worker hosts,
three PD nodes and three TiKV nodes per region. Its output is a compute subtotal,
excluding ALBs, disks, NAT, S3, transfer, IPv4, gateways, logs and backups; final
monthly budget approval requires those usage inputs and measured traffic.

## Ordered migration and rollback

1. Close every remaining transport gap, replace the migration debt baseline,
   and pass the strict source/dependency and full-process syscall checks.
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
   admission -> execution -> S3 -> query/cancel, then reach two replicas per
   role across AZs. Use separate synthetic canary tenants. Expand traffic
   incrementally, stopping on errors, policy violations, latency regressions
   or incorrect lease results. Record metrics before each increase.
6. Build Singapore with fresh TiKV/S3, never a writable copy of Tokyo's active
   leases. Validate owner-region routes, outage behavior and the static request
   budget split before enabling global DNS. Start both regions with the
   agreed two replicas per role only after their canaries pass.
7. Roll back image/config only within protocol 2 compatibility. Stop admission
   and drain before a state rollback; restore backups into an isolated stack,
   revalidate counts and regenerate delivery ownership. Do not start protocol 1
   workers on protocol 2 active leases, and do not restore expired leases.

No production topology, host configuration, database or DNS has been changed by
this package. Large-scale, multi-AZ failover, multi-region outage, container
capability and optional-acceleration performance tests remain release blockers.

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
