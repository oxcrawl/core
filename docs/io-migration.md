# Core-owned I/O migration scope

The io_uring requirement applies to I/O implemented directly by core: socket
listeners and streams, DNS, filesystem payload operations, pipes, and custom
logging sinks. Async syntax and blocking-worker wrappers do not change that
ownership. CPU execution, admission limits, cancellation-safe buffer ownership,
regional state, lease fencing and mandatory container capability probes retain
their existing requirements.

Independently operated Chromium, TiKV/PD and S3 services are outside this
boundary. Existing upstream client/SDK transport internals are also outside the
migration scope; do not fork those libraries solely to replace their I/O.
Keep timeouts, bounded concurrency/retries, cancellation, authentication and
regional ownership enforcement around those clients.

## Approved dependency integrations

`scripts/io-contract.json` schema 2 records the `core_owned_io` scope, owned
transport gaps, external services, and each excluded library with a reason.
The current integrations are:

- `tikv-client`: TiKV/PD gRPC transport.
- `object_store`: S3 HTTP and credential handling, including library-internal I/O.
- `hyper-rustls` / `hyper-util`: library-managed internal RPC and webhook HTTP.
- `tokio-tungstenite`: library-managed CDP WebSocket transport.
- `tracing-subscriber`: the library's logging internals.

The source guard excludes only the six exact, count-limited client integration
findings recorded in the contract. It does not exempt whole files, crates, or
all uses of Tokio. Direct browser-control sockets, subprocess pipes and profile
files remain owned even though Chromium and its WebSocket client are external.
The same distinction applies to direct DNS and URL safety checks around SDKs.

## Gates and startup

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
`probe-io` labels the policy scope and reports third-party I/O as uncertified.
A successful ring capability probe is not proof of whole-process compliance.

The scope change leaves `scripts/io-debt.json` unchanged. At introduction the
raw 66 findings split into 60 owned findings and six excluded integration
findings. These are conservative lexical findings, not 60 individually proven
payload syscalls. Four owned transport gaps still block strict release:
server ingress, DNS/public URL screening, direct browser-control I/O, and
filesystem operations. This change does not migrate those implementations.

## Explicit migration-mode releases

The operator has authorized publishing while recorded owned-I/O debt remains.
Worker and browser release workflows run the regression and production
dependency gates rather than the strict completion audit. Task definitions
explicitly set `OXCRAWL_IO_POLICY=migration`; the binary still defaults to strict
when that setting is absent. `--strict` remains available and continues to fail
until the owned migration is complete. This does not increase the debt baseline,
select an alternative fetch backend or bypass mandatory ring startup probes.

## Release evidence

Mandatory capabilities must be checked in the actual deployment container.
Missing capabilities fail startup; no alternative I/O backend is selected.
Retain source/dependency gates, scoped syscall verification, protocol,
cancellation, fencing and failover tests before release. Existing fetch-ring
tracing covers fetch shard payloads only, not every owned I/O path. External
I/O is excluded from the migration audit, never described as io_uring-certified.
No 128-replica capacity claim follows from compilation or a small benchmark.
