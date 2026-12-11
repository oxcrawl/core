# Same-host Gateway → Admit RPC

The optional native transport handles single-page submissions, page result reads, and
crawl event subscriptions. Gateway and Admit both use `io_uring` for Unix stream
socket payload I/O. Existing Gateway and Admit routes remain available for regional
clients and for operations outside this transport.

## Staging configuration

Set `OXCRAWL_ADMIT_RPC_SOCKET` on each staged Admit to an absolute socket path.
Set `OXCRAWL_ADMIT_RPC_DIRECTORY` on the staged Gateway to the parent directory.
The existing Admit selector maps `blue` and `green` to `admit-blue.sock` and
`admit-green.sock`. The configured worker token must be nonempty on both sides.
A native slot with RPC enabled returns an error when the socket cannot be reached.
The selector's `ecs` value explicitly selects the existing regional endpoint.

Use a service-managed directory accessible to both identities, outside their
private temporary directories. For example, use a directory owned by Admit
with the Gateway group and mode `2750`, and launch Admit with umask `0007`.
Only Admit and trusted administrators should be able to create or replace
socket paths. The launcher owns cleanup of a stopped slot's socket before
restarting it. Use separate paths for concurrently running slots.

For native systemd slots, provision a persistent `oxcrawl-admit-rpc` system
user and group with the same name. A tmpfiles entry gives the directory a
lifetime independent of both slots:

```text
d /run/oxcrawl-admit-rpc 2750 oxcrawl-admit-rpc oxcrawl-admit-rpc -
```

On a same-host installation, add this drop-in to
`oxcrawl-native-admit@.service`. The supported instances are `admit-blue`
and `admit-green`. systemd runs the pre-start command after the prior
instance has stopped. It only removes the stale path for the selected
instance.

```ini
[Service]
DynamicUser=no
User=oxcrawl-admit-rpc
Group=oxcrawl-admit-rpc
UMask=0007
Environment=OXCRAWL_ADMIT_RPC_SOCKET=/run/oxcrawl-admit-rpc/%i.sock
ExecStartPre=/usr/bin/rm -f -- /run/oxcrawl-admit-rpc/%i.sock
```

Add this drop-in to `oxcrawl-native-gateway@.service`:

```ini
[Service]
SupplementaryGroups=oxcrawl-admit-rpc
Environment=OXCRAWL_ADMIT_RPC_DIRECTORY=/run/oxcrawl-admit-rpc
```

Both slots still need the existing worker token and selector configuration.
Verify socket write access and parent directory traversal from the running
Gateway identity. Run the blue and green units together during the rehearsal
and verify that restarting either Admit leaves the other socket usable.

## Protocol

Each connection carries one request and one or more responses. The 10-byte
header contains `OXRP`, one version byte (currently `1`), one opcode or
response kind byte, and a big-endian 32-bit payload length. Payloads use JSON
to preserve existing request, result and diagnostic representations.

Requests carry `token`, optional `source_policy`, and `body`. Operations are
`1` fetch, `2` submit single page, `3` await page, `4` subscribe from a sequence
cursor, `5` read subscription ownership, `6` read the stored single page,
`7` verify approved-source admission, and `8` forward the prefetch hint.
Responses use `1` for data, `2` for an error, and `3` for subscription
renewal. A terminal event batch has `terminal: true`. Subscriptions renew
from the last delivered cursor. Event batches are read from the regional
durable store by Admit.

The Gateway uses separate bounded ring pools for calls and subscriptions.
The socket receiver validates frame lengths before allocating. The current
maximum request and response frame sizes are 256 KiB and 64 MiB respectively.

## Fixture

Compile the Gateway library tests and supply the test binary's absolute path as
`OXCRAWL_TEST_RPC_GATEWAY_BIN` when running Core's
`local_rpc::tests::reads_durable_page_and_replays_events_over_uds` test with a
disposable PostgreSQL fixture. This exercises the actual Gateway client against the
Admit RPC handlers with a stored page and a resumed event cursor, selecting blue, then green, then blue again.

Set `OXCRAWL_TEST_RPC_SAMPLES=500` and `RUST_TEST_NOCAPTURE=1` for an
isolated latency comparison. Each slot leg reports p50, p95 and p99 in
microseconds for the durable page read and the complete resumed event stream.
Run the baseline and candidate in alternating order against the same disposable
PostgreSQL configuration. Add `OXCRAWL_TEST_RPC_LANES=4` to run up to four
page reads and four event replays concurrently. The sample count is the total
per operation and per slot leg. With one lane, reads and replays run sequentially.

The same Gateway test binary can be passed to the Core
`synchronous_page_executes_over_loopback_and_persists_once` fixture with
disposable TiKV. The fixture sends an authenticated TCP request to Gateway's
`/v1/pages` endpoint on a loopback Compio listener. The Gateway goes through
local OXRP to Admit and its direct HTTP worker. The fixture verifies Markdown
from a loopback origin and exactly one persisted page per request.
Set `OXCRAWL_TEST_PAGE_SAMPLES=8`, `OXCRAWL_TEST_PAGE_LANES=4` and
`RUST_TEST_NOCAPTURE=1` to report request throughput and p50, p95 and p99
latency. Client concurrency ranges from 1 to 16. The worker uses up to four
direct fetch slots. Set `OXCRAWL_TEST_PAGE_REUSE=1` to reuse Gateway HTTP
connections. Each sample uses a distinct logical origin mapped to the same
loopback server by the test transport. Set `OXCRAWL_TEST_PAGE_TENANTS` to
spread requests among up to one tenant per client lane. Use a fresh
disposable TiKV cluster for each run so persisted origin budgets and other
test state do not leak between runs.
The eight-request run is a smoke test. Longer runs must complete without
timeouts before their tail percentiles can be used for a capacity comparison.
For 120-request runs in the four-vCPU Ubuntu fixture, set
`CORE_TEST_TIKV_MEMORY=2560m` and `CORE_TEST_TIKV_BLOCK_CACHE=128MiB`
when invoking `scripts/test-regional-tikv.sh`. A lower TiKV container
memory limit produced transport failures during this test.

For an A/B run, use the same fixture and lockfiles in both builds. Save
each test executable immediately after its build and verify that the baseline
and candidate checksums differ before running the trials.
Set `OXCRAWL_TEST_PAGE_WARMUP=8` in both runs to record the slowest of
eight warmup requests separately from the measured sample window. Both
windows must return valid Markdown and persist one page per request.
Set `OXCRAWL_TEST_PAGE_REUSE=1` to allow Gateway HTTP connection reuse.
The fixture counts distinct TCP peers during the measured window and checks
that at least one connection was reused when the sample count exceeds the
concurrency. The default mode checks for one connection per sample.
