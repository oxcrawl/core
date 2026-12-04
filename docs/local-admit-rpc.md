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
Admit RPC handler with a stored page and a resumed event cursor.
