# Core-owned I/O migration scope

See the [Core architecture](architecture.md) for the request, execution, and storage paths.

The io_uring requirement applies to I/O implemented directly by core: socket
listeners and streams, DNS, filesystem payload operations, pipes, and custom
logging sinks. Async syntax and blocking-worker wrappers do not change that
ownership. CPU execution, admission limits, cancellation-safe buffer ownership,
regional state, lease fencing and mandatory container capability probes retain
their existing requirements.

Independently operated Chromium, TiKV/PD, S3 and Redis services are outside this
boundary. Existing upstream client/SDK transport internals are also outside the
migration scope; do not fork those libraries solely to replace their I/O.
Keep timeouts, bounded concurrency/retries, cancellation, authentication and
regional ownership enforcement around those clients.

Process orchestration uses **compio** (`oxcrawl-async`). Owned payload I/O
stays on the custom **io_uring** reactors. Excluded transports are scheduled on
bounded **Tokio islands** (`oxcrawl_async::island::spawn` / `initialize`) so
compio does not host their upstream drivers: TiKV connect, S3 construction and
object I/O, Redis robots-cache commands, CDP/browser pool work, and
wire/webhook Hyper clients. Optional `OXCRAWL_PIN_CORES=1` pins the
orchestration thread after island/CPU/ring pools start, and pins ring shards
for thread-per-core locality; measure before enabling in production.
Orchestration itself may fall back to compio's polling driver when the host
denies io_uring for that ring; owned payload I/O on the regional worker still
requires fetch-uring. `oxcrawl-local` is a separate process: its sockets run on
compio (io_uring on Linux when the kernel allows it, kqueue on macOS, IOCP on
Windows) and are not part of the regional worker's fetch-uring gate. That local
driver does not add a debt allowance and does not relax the worker contract.

## Approved dependency integrations

`scripts/io-contract.json` schema 2 records the `core_owned_io` scope, owned
transport gaps, external services, and each excluded library with a reason.
The current integrations are:

- `tikv-client`: TiKV/PD gRPC transport (island-spawned connect).
- `object_store`: S3 HTTP and credential handling, including library-internal I/O
  (island-entered construction; island-spawned get/put/list/delete).
- `hyper-rustls` / `hyper-util`: library-managed internal RPC and webhook HTTP
  (island-spawned request helpers / deliver).
- `tokio-tungstenite`: library-managed CDP WebSocket transport (island-spawned
  browser pool/session work).
- `tracing-subscriber`: the library's logging internals.
- `redis`: upstream connection and command transport for the optional shared
  robots cache (island-spawned I/O). Its existing call sites and bounds are
  recorded in the contract.

The source guard excludes only the six exact, count-limited client integration
findings recorded in the contract. It does not exempt whole files, crates, or
all uses of Tokio. Direct browser-control sockets, subprocess pipes and profile
files remain owned even though Chromium and its WebSocket client are external.
The same distinction applies to direct DNS and URL safety checks around SDKs.

## Gates and startup

Fetch shards, DNS workers and ingress rings require `IORING_SETUP_NO_SQARRAY` on the
Ubuntu 26.04 baseline. Ring creation checks support directly in the running
process. The submission queue uses its entries in order without an index
array. Owned ingress operations with a linked timeout wait for both
completions before reusing any buffers.

- `python3 scripts/check-io-contract.py`: prevents new source findings or
  increases to the existing debt baseline, including dependency call sites.
- `python3 scripts/check-io-contract.py --strict`: also rejects outstanding
  owned source findings and owned transport gaps. External library internals
  alone do not block this scoped gate.
- `--report`: retains raw findings, including excluded integration call sites.
- `--classified-report`: reports owned findings and excluded dependency findings
  separately, alongside the remaining owned transport gaps.
- `--baseline-ref SHA`: additionally prevents expanding the debt baseline or
  the external call-site exclusions against an existing schema-2 contract.
  The initial schema-1 to schema-2 scope change is reported explicitly for review.
- `python3 scripts/test-io-contract.py`: tests scope validation, direct-I/O
  rejection, count limits and prevention of exclusion expansion; CI runs it.
- `python3 scripts/check-production-deps.py`: independently rejects SQLite,
  local cache and fallback fetcher dependencies in the production worker.

Strict startup validates the same schema and owned gap list embedded in the
binary. Unsupported or malformed contracts fail closed. It cannot scan the
source tree at runtime; release source and dependency gates are still required.
`probe-io` starts a temporary loopback worker ingress, makes an HTTP request
using the fetch ring, and waits for both rings to stop before reporting success.
For a browser role, it checks that PATH contains an executable Chromium file
and that the startup ring supports all required opcodes. Verify actual browser
launch and navigation with the signed Chromium fixture. The report identifies
the policy scope and marks third-party I/O as uncertified.

The source contract records zero remaining owned transport gaps. The raw
regression baseline retains two exact ring startup and shutdown calls that
use a blocking worker solely for lifecycle synchronization.

The control crate exposes PostgreSQL fixture adapters through its `local`
feature. The worker startup path requires regional TiKV and S3 in every I/O
policy mode. The PostgreSQL client manages its fixture transport. Existing local SQLite files
require a separate data import, and application startup leaves those files
untouched.

For a one-time import, stop local writers and use checkpointed backups of
`jobs.sqlite` and `billing.sqlite`. The export rejects a nonempty SQLite WAL.
The SQL stream creates and locks the PostgreSQL tables, checks that they are
empty, and imports both snapshots in one transaction. Use an explicitly
selected local PostgreSQL database and a locally configured libpq service:

```sh
set -o pipefail
python3 scripts/export-local-postgres.py /backups/jobs.sqlite /backups/billing.sqlite \
  | psql -X --dbname='service=local_crawl_import'
```

The import verifies each table's row count before commit and prints the counts
after commit. Keep the backups and existing objects directory available. The retired cache is disposable
and lies outside the import.

Run the control and server tests against a disposable PostgreSQL fixture
with `bash scripts/test-local-postgres.sh`.

## Release evidence

Use the repository images and a deny-default OCI seccomp baseline to
rehearse startup, readiness and shutdown against disposable dependencies:

```sh
podman build -t localhost/core-io-strict:local .
podman build -f Dockerfile.browser -t localhost/core-browser-io-strict:local .
bash scripts/test-strict-worker-startup.sh \
  localhost/core-io-strict:local localhost/core-browser-io-strict:local \
  /path/to/deny-default-seccomp.json
```

The harness uses `scripts/prepare-seccomp.py` to add the three io_uring
syscalls to the supplied profile while preserving the other rules. It starts
a loopback TiKV fixture and an S3 response stub. Its dummy
signer configuration is used only to initialize the fetch roles. It runs no
crawl jobs and terminates each worker with SIGTERM.
Set `OXCRAWL_TEST_APPROVED_SOURCES=1` to rehearse a synthetic manifest and
verify the loaded policy fingerprint on Admit, HTTP Fetch and Browser Fetch.
The admission preflight checks the approved URL, a mixed list with an unlisted
URL, an unapproved purpose and an expired source. These requests never fetch
content. The harness also starts a second process in each container with a
different expected fingerprint and an unreachable PD endpoint. Each process
must exit with the policy mismatch before connecting to the regional plane.

Mandatory capabilities must be checked in the actual deployment container.
Missing capabilities fail startup; no alternative I/O backend is selected.
Retain source/dependency gates, scoped syscall verification, protocol,
cancellation, fencing and failover tests before release. Run
`bash scripts/trace-worker-ingress-io.sh` to check the worker HTTP ingress
thread during the probe. Fetch-ring tracing covers the outbound fetch shards.
External
I/O is excluded from the migration audit, never described as io_uring-certified.
No 128-replica capacity claim follows from compilation or a small benchmark.

Core can enable `OXCRAWL_TIKV_SHARD_PAGE_USAGE=1` on canary writers to spread
page usage updates across 64 crawl-based shards per tenant and UTC day. The
fenced page transaction still commits the usage update, page, and event together.
Before enabling writers, verify that any reporting consumer totals the legacy
daily row and the shard rows from one snapshot. `TikvStore::daily_usage` reads
both layouts regardless of the writer setting. Turning the flag off sends new
writes to the legacy row. Keep reading both layouts for already-sharded days.

For a controlled SQPOLL comparison, run the same release build of
`oxcrawl-biglocal measure 256` with `OXCRAWL_SQPOLL=0` and
`OXCRAWL_SQPOLL=1` in alternating order on an isolated host. The benchmark
checks that its fetch ring actually uses the requested mode. It verifies each
page's Markdown and reports throughput plus fetch and processing percentiles
under the existing origin policy. Record host CPU usage alongside latency to
include the kernel's polling thread.
