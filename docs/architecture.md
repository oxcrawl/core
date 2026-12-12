# Core Architecture

Personal use, LAN use, and the cloud API stay independent. The name Gateway means only the cloud API.

Personal use is `oxcrawl-local` on one machine: stdio MCP, or `--listen` on a loopback address. The process fetches pages itself. It has no tenant, no ledger, and no queue. It does not open TiKV, S3, Admit, or Fetch.

LAN use is the same binary. `--listen` on a non-loopback address requires `--token` or `OXCRAWL_LOCAL_TOKEN`. That value is a shared secret for the process, not an account. AI tools call MCP `fetch_page`, `fetch_pages`, and `crawl_site` on `/mcp`. The Linux image `Dockerfile.local` installs Chromium so `fetch_mode=browser` works on a LAN host. Start it with `docker run`, [deploy/local/compose.yaml](../deploy/local/compose.yaml), or the Helm chart at `deploy/charts/oxcrawl-local/`. See [LAN deployment](lan.md). That deployment does not run Pingora, a user system, TiKV, Admit, or the public Gateway.

On Unix, `fetch` talks to a resident process: the first command starts it, and later commands reuse it over a compio Unix socket. Windows fetches in the calling process. MCP keeps the fetcher in the MCP process. Sockets run on compio: io_uring on Linux when the kernel allows it, otherwise compio's polling driver, kqueue on macOS, and IOCP on Windows. The regional worker stays on fetch-uring. Personal and LAN fetches do not sign requests, do not apply a per-host rate, and do not fetch robots.txt.

The cloud API stays on the Gateway, in its own repository. A caller sends `POST /api/v1/pages` with a bearer key and does not run TiKV. Pingora, tenants, quotas, and billing stay in that repository. This repository does not add a container or Helm chart for the Gateway. The regional topology below is the execution path behind that API. Release records and probes confirm which of those components are active in production. A cloud agent is outside this process.

See [Local fetch](../README.md#local-fetch) and [Cloud execution](../README.md#cloud-execution).

## Component responsibilities and cross-repository contracts

| Component | Responsibilities | Out of scope |
| --- | --- | --- |
| Admit | Accept internal requests, queue tasks, read results, and wait for completion | Fetching sites and user billing |
| HTTP / Browser Fetch | Claim partitions, renew leases, fetch pages, and process content | Public authentication and quota settlement |
| Regional TiKV | Store tasks, partitions, leases, events, and result metadata | User account ledger |
| Object storage | Store page bodies, artifacts, and archives according to policy | Task scheduling |
| Gateway (separate repository) | Serve the public API, authenticate tenants, enforce quotas, and handle billing. Pingora and the user system stay here | Fetching sites directly, and LAN `oxcrawl-local` |

```mermaid
sequenceDiagram
    participant G as Gateway
    participant A as Admit
    participant T as Regional TiKV
    participant F as HTTP or Browser Fetch
    participant S as Regional S3
    G->>A: Submit to selected region
    alt Queued delivery
        A->>T: Admit task into lane frontier
        opt Configured wake endpoint
            A-->>F: Wake lane
        end
        F->>T: Claim and receive a delivery token
    else Eligible direct single-page dispatch
        A->>F: Offer work to configured lane
        F->>T: Admit task and acquire delivery token
    end
    A-->>G: Return task ID
    opt Synchronous result requested
        G->>A: Wait by task ID
    end
    F->>T: Renew current delivery lease while executing
    F->>F: Fetch and process page
    opt Eligible queued single-page preview
        F-->>A: Early Markdown
        A-->>G: Provisional result
    end
    opt Retention policy stores objects
        F->>S: Write retained artifacts
    end
    F->>T: Publish durable result with current delivery token
    opt Configured post-commit notification
        F-->>A: Notify with task ID
    end
    opt Later result read
        G->>A: Read by task ID
    end
    A->>T: Read committed state, polling if needed
    A-->>G: Return durable result
```

The diagram shows logical interactions. The order of synchronous API responses can vary. The durable state confirms publication, while early results and notifications help callers obtain it. See the [Gateway architecture](https://github.com/oxcrawl/gateway/blob/main/docs/architecture.md) for Gateway billing and public response contracts.

## Request and recovery paths

- **Admission and execution.** Gateway submits scrape, crawl, batch, or map requests. Admit validates the source and request parameters and writes the work to regional TiKV. Fetch sends heartbeats and acquires partitions by lane, then claims work as slots become available. Partition acquisition removes expired heartbeats in batches and retains valid assignments if the scan has yet to cover every member. Pagination and SSE read durable results and events. Browser Fetch can prewarm a resident Chromium process. Sessionless crawls that reuse the process get a disposable browser context that is destroyed when the page finishes.
- **Gateway transport.** Regional clients use private HTTP. Configured Gateway and Admit slots on the same host can use framed Unix socket RPC over io_uring for supported single-page operations and event subscriptions. Subscriptions resume from a sequence cursor backed by regional TiKV. [Same-host Gateway → Admit RPC](local-admit-rpc.md)
- **Direct dispatch.** When a lane has a configured direct peer and reserved capacity, Admit can dispatch an eligible synchronous page request to Fetch. Fetch acquires a durable regional lease before execution. Optional direct offers can also notify Fetch of work already in the durable frontier. [Native canary configuration](../deploy/aws/fast-release/README.md)
- **Synchronous single-page requests.** When private endpoints are configured, Admit can wake HTTP or Browser Fetch directly. Admit can reserve a slot in the bounded notification pool before queueing an eligible request. Once policy, billing, lease, and size checks pass, either lane can return early Markdown while durable publication proceeds. After a successful commit, Fetch sends a notification containing only the task ID. Admit uses it to read the committed page. Admit waits within the caller's deadline and polls by the same task ID if no notification arrives or no slot is available. Streaming callers can receive a preview first. Durable publication produces the final page. [Crawling semantics](crawling-semantics.md#synchronous-page-latency)
- **Commit and redelivery.** Reclaiming a delivery issues a new token. Lease renewal, acknowledgement, result publication, and HTTP-to-Browser handoff require the current lease. Fetch runs the crawl alongside status checks. Each status check and lease renewal has a 10-second timeout. If renewal fails, Fetch stops that execution and lets the queue redeliver it. If a partition assignment refresh fails, the worker clears its local assignment list and waits for a successful refresh before claiming more work. Refresh retries wait five seconds, even if the queue sends a wakeup sooner. TiKV validates the worker heartbeat in the same transaction that writes a partition assignment. Once shutdown removes the heartbeat, a delayed refresh cannot recreate that assignment. TiKV also validates partition ownership in the transaction that issues a delivery lease, so a takeover invalidates conflicting claims by the previous worker. If a batch claim partly fails, deliveries whose commits were confirmed continue to execute. On shutdown, Fetch stops making new claims. Within its 30-second drain deadline, it waits up to one second for the current claim and uses the remaining time to process deliveries it has received. It then cancels unfinished work and stops renewing leases. After draining, Fetch releases partitions and wakes replicas in the same region. Assignments expire if release fails. The existing lease mechanism recovers claims with an unknown commit outcome and unfinished deliveries. Reclaiming invalidates the old token. IDs in the form `region~UUID` fix task ownership, and legacy unprefixed IDs belong to Tokyo. HTTP and Browser Fetch share a publisher request budget within each region, with explicit allocations across regions.
- **Robots policy caching.** Fetch checks its local cache first. An eligible cold lookup checks Redis before fetching the policy from the site on a miss or when Redis is unavailable. Regional TiKV still manages publisher request budgets and cooldowns. [Robots caching semantics](crawling-semantics.md)
- **Output and audit.** Source and retention policies determine how page bodies, artifacts, and projections are stored. TiKV persists state and object references. S3 holds authorized objects, which Admit reads on demand. The S3 adapter and local object backend both cap individual objects at 64 MiB. The S3 adapter reads in chunks, checks the declared length, and returns errors for oversized objects or incomplete responses. When signing is enabled, the isolated signer validates the delivery and calls KMS. It records audit events in TiKV and archives the authorization in S3 before authorizing the request. When audit anchoring is enabled, a TiKV lease selects the worker that submits the RFC 3161 timestamp.
- **Runtime boundaries.** Process orchestration (Admit/Fetch scheduling, timers, join sets, signals) runs on **compio** via `oxcrawl-async`. Core's owned network and filesystem payload I/O stays on the custom **io_uring** reactors, including DNS, HTTP/1.1, HTTP/2, and Chromium startup files and pipes. Documented third-party transports—TiKV, S3, Redis (optional robots cache), CDP WebSocket, and hyper-rustls wire/webhook clients—run on bounded **Tokio islands** (`oxcrawl_async::island`); they are excluded from the io_uring certification scope. Chromium handles site traffic in its own process. Optional document parsing and LLM connections reuse Core's ring HTTP client. Set `OXCRAWL_PIN_CORES=1` to pin the compio orchestration thread after worker pools start, and to pin fetch-uring shard threads (Iggy-style affinity); leave it unset unless the deployment has measured the effect.

The internal RPC client also caps reads of individual artifacts at 64 MiB. It reads up to 16 KiB of an error response body and returns the HTTP status when the body exceeds that limit.

The internal RPC client assembles and decodes successful JSON responses on a bounded CPU pool. Workers use the same kind of executor to encode pages, batch results, and individual NDJSON records.

Legacy synchronous execution and task-read endpoints cap complete JSON responses at 64 MiB of encoded data. NDJSON streams deliver results record by record.

Paginated result endpoints also use a 64 MiB JSON budget. The worker checks declared sizes before reading bodies and encodes one page at a time. If the batch exceeds the budget, the request fails and the caller can retry with the same cursor and a smaller `limit`. The requested limit can be at most 101 records, including the extra record Gateway uses to detect the next page. Each worker allows up to four concurrent pagination requests. The slot is released when the response body is dropped. The internal endpoint returns HTTP 503 when all slots are occupied.

Event polling scans up to 256 stored records per batch. If a batch contains only internal or expired events, the worker continues scanning until it finds eligible events or reaches its scan deadline. A scan timeout returns an error. Each worker allows up to four concurrent event polls, with a 64 MiB limit per encoded response. When the full batch exceeds that budget, the worker returns the contiguous events that fit and the caller resumes after the last received sequence number. If an individual event exceeds the limit, the worker returns an error and the caller retains its cursor.

- **Deployment and readiness.** Admit, HTTP Fetch, Browser Fetch, and the isolated signer are deployed according to their responsibilities. Deployment documentation records that Tokyo application services run in native systemd units. Regional Terraform container templates use the same task contract. Supervisors can replace or roll back local instances while tasks remain in the regional data plane. The target environment must pass the mandatory ring probes and the applicable protocol, cancellation, fencing, and failover checks. [Runtime verification](io-migration.md#release-evidence)

Fetch serves `GET /internal/metrics` with the same `x-internal-token` as other internal Fetch requests. The TiKV-backed `oxcrawl_frontier_partition_pulls_total` metric is a per-process counter labeled by `lane` (`http` or `browser`) and `outcome` (`success` or `error`). A queue scan can increment both outcomes. Success means the partition read completed, including an empty queue. Task completion is determined by the durable result. Scrape each Fetch instance to observe its errors. Counters reset on process restart.

The same endpoint reports active leased deliveries, configured delivery capacity, renewal failures, and lease rejections for renew, acknowledge, and publish by lane. The page commit histogram measures successful new page writes, including fenced retries, after artifact and body preparation. Its count gives the rate of new durable page records, including pages whose fetch failed. TiKV state transaction conflicts are process-local across the operations using that store, including conflicts recovered by retry. Compare active deliveries to each lane's configured capacity and pair these series with host resource metrics during baseline runs.

`oxcrawl_frontier_oldest_pending_age_seconds` reports the regional age per
HTTP or Browser lane since the oldest timestamped delivery entered that queue.
Claimed deliveries and their expired leases are outside the pending queue.
Zero means the age index is empty. A scrape omits the sample during an
unavailable or incomplete read. Queued deliveries written by older binaries
have no recorded enqueue time and become visible as those entries drain and
new deliveries are queued. Scrapes use a bounded index scan and can remove
stale index entries left by older workers during a rolling update or rollback.

Source entry points include the [CLI](../crates/cli/src/main.rs), [Admit and Fetch](../crates/server/src/service.rs), [internal HTTP](../crates/server/src/internal.rs), [io_uring reactor](../crates/fetch-uring/src/engine.rs), [content processing](../crates/core/src/pipeline.rs), and [regional data plane](../crates/control/src/tikv.rs). See the [contributor guide](../CONTRIBUTING.md) for local verification and the [I/O contract](io-migration.md) and [request signing guide](request-signing.md) for runtime boundaries.
