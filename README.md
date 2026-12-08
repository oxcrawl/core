# oxcrawl Core

Rust crawling and task execution engine for oxcrawl. Core uses io_uring for its direct network and filesystem payload I/O.

## Quickstart

Crawl a local HTML page and verify its Markdown output. This walkthrough uses
the Rust crawler on Linux with io_uring and needs no database, cloud credentials,
or Chromium. Install the [build prerequisites](CONTRIBUTING.md#local-setup), then
run these commands from the repository root.

```bash
cargo build --locked -p crawl4rs-cli
OXCRAWL_ROLE=admit ./target/debug/oxcrawl-worker probe-io
OXCRAWL_ROBOTS_REDIS_URL= cargo test --locked -p crawl4rs --test http_crawl -- --exact crawls_a_local_page_over_http
```

The probe should report `worker_ingress_roundtrip: true` and
`strict_process_ready: true`. The test starts its own loopback HTTP server,
checks that robots policy blocks one URL, and verifies that the allowed page
returns HTTP 200 and Markdown containing `Integration`. The empty Redis URL
disables the robots cache backed by Redis for this run. Expect `1 passed`.
When running inside a container, run the probe there to check its access to
the required io_uring operations.

To adapt the [example test](crates/runtime/tests/http_crawl.rs#L1037) for your
own Rust program, initialize a `Crawler` with `Crawler::bootstrap_async` and
set `Options::local_browser` to `false`. Pass a URL and an HTTP
`CrawlerRunConfig` to `arun`, then read `page.markdown.raw` on a successful
result. For the regional Admit and Fetch topology, see the
[architecture guide](docs/architecture.md).

## Contributor checks

```bash
bash scripts/check-core.sh
```

The [contributor guide](CONTRIBUTING.md) covers the database fixtures, runtime
checks, and the pull request workflow.

Use the [local HTTP benchmark](crates/bench/quality/README.md#local-http-performance)
to measure throughput and latency against a fixed loopback corpus.

## Architecture

Core is the regional execution data plane. Admit accepts tasks, Fetch holds execution leases, and TiKV stores authoritative task state. Gateway manages public identity, quotas, and billing. Early Markdown is provisional until durable publication.

See the [architecture guide](docs/architecture.md) for component responsibilities and request flow.

The diagram shows the regional deployment paths supported by the code. Consult release records and probes to determine which components are active.

```mermaid
---
config:
  flowchart:
    nodeSpacing: 32
    rankSpacing: 36
    wrappingWidth: 200
---
flowchart TB
    GW["Gateway<br/>Authentication, quotas, and regional routing"]
    subgraph REGION["Core in the task's home region"]
        ADMIT["Admit<br/>Validation, queueing, and result reads"]
        FETCH["HTTP Fetch / Browser Fetch<br/>Lane-specific execution, shared content pipeline"]
        TIKV[("TiKV / PD<br/>Queues, leases, state, and regional budgets")]
        S3[("S3<br/>Page bodies, artifacts, and signing archives")]
        REDIS[("Redis (optional)<br/>Shared validated robots policies")]
        SIGN["Isolated signer"]
    end
    CHROME["Chromium"]
    SITE["Publisher sites"]
    KMS["AWS KMS"]

    GW <-->|"Regional private HTTP"| ADMIT
    GW <-.->|"Same-host Unix RPC via io_uring"| ADMIT
    ADMIT <-->|"Queue tasks and read state, results, and events"| TIKV
    ADMIT -->|"Read artifacts on demand"| S3
    FETCH <-->|"Claim, hand off transactionally, and publish"| TIKV
    FETCH -->|"Write according to retention policy"| S3
    FETCH <-->|"Read and cache robots policies"| REDIS
    FETCH -->|"HTTP over io_uring"| SITE
    FETCH -->|"Browser over CDP"| CHROME
    CHROME --> SITE
    FETCH -->|"Request signatures according to policy"| SIGN
    SIGN -->|"Ed25519"| KMS
    SIGN -->|"Audit signing authorization"| TIKV
    SIGN -->|"Archive before authorizing"| S3
    ADMIT -.->|"Queue wakeup or direct dispatch"| FETCH
    FETCH -.->|"Early Markdown and post-commit notification"| ADMIT
```

New tasks enter through the Gateway's region. Existing tasks route to their home region by ID. Every region uses exactly 256 partitions and validates the protocol version.

Dashed lines show optional paths. Same-host Gateway and Admit can use Unix RPC for supported single-page and event operations. Admit can wake Fetch after queueing a task or dispatch eligible work to a configured lane. Early Markdown can arrive while durable publication proceeds. A commit notification prompts Admit to read the same task ID, and polling covers requests without a notification. See the [architecture guide](docs/architecture.md).

## License

Core’s original code is licensed under the [GNU Affero General Public License
version 3](LICENSE) (`AGPL-3.0-only`). Third-party components retain their
respective licenses. See the [notices for bundled files](THIRD_PARTY_NOTICES.md).
