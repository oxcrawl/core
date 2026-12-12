# oxcrawl Core

Rust crawling and task execution engine for oxcrawl. Core uses io_uring for its direct network and filesystem payload I/O.

Source and releases for Core are published from [github.com/oxcrawl/core](https://github.com/oxcrawl/core).

## Quickstart

Crawl a local HTML page and verify its Markdown output. This walkthrough uses
the Rust crawler on Linux with io_uring and needs no database, cloud credentials,
or Chromium. Install the [build prerequisites](CONTRIBUTING.md#local-setup), then
run these commands from the repository root.

```bash
cargo build --locked -p oxcrawl-cli
OXCRAWL_ROLE=admit ./target/debug/oxcrawl-worker probe-io
OXCRAWL_ROBOTS_REDIS_URL= cargo test --locked -p oxcrawl --test http_crawl -- --exact crawls_a_local_page_over_http
```

The probe should report `worker_ingress_roundtrip: true` and
`strict_process_ready: true`. The test starts its own loopback HTTP server,
checks that robots policy blocks one URL, and verifies that the allowed page
returns HTTP 200 and Markdown containing `Integration`. The empty Redis URL
disables the robots cache backed by Redis for this run. Expect `1 passed`.
When running inside a container, run the probe there to check its access to
the required io_uring operations.

## Local oxcrawl

One install path puts `oxcrawl-local` on this machine. Pass `--client` to
register exactly one tool: `cursor`, `claude`, `claude-desktop`, `codex`,
`vscode`, `windsurf`, `gemini`, `cline`, or `dsh`. Other tools are left
untouched. Without `--client` the script only installs the binary. No account,
API key, or login is required. The hosted API remains the Gateway: identity,
quotas, and billing stay there. The snippets below are the manual entries when
you would rather edit a config file yourself.

Local fetch, `--listen`, and browser debugging sockets use compio on every
system. Linux uses compio's io_uring driver when the kernel allows a ring, and
compio's polling driver otherwise. macOS uses kqueue. Windows uses IOCP.
`oxcrawl-local status` reports `io: io_uring`, `io: polling`, `io: kqueue`, or
`io: iocp`. The regional worker still requires fetch-uring and does not use
this local driver. `fetch_mode=browser` launches a local Chrome, Edge, or
Chromium and leaves Firefox and Safari unused. The default User-Agent is
`oxcrawl_local`. Local and LAN fetches do not check robots.txt, do not
apply a per-host rate, and are not signed. The regional worker still enforces
robots.txt, a stable crawler identity, and request signing. A Linux LAN host
runs the same image with `docker run`, Docker Compose, or Helm. See
[LAN deployment](docs/lan.md). That image includes Chromium. The hosted API
remains the only Gateway.

```bash
curl -fsSL https://oxcrawl.com/local/install | sh -s -- --client cursor
curl -fsSL https://oxcrawl.com/local/install | sh -s -- https://example.com
```

```powershell
iex "& { $(irm https://oxcrawl.com/local/install.ps1) } --client cursor"
```

The POSIX installer is [scripts/install-local.sh](scripts/install-local.sh).
The Windows installer is [scripts/install-local.ps1](scripts/install-local.ps1).
Archives are built by [scripts/package-oxcrawl-local.sh](scripts/package-oxcrawl-local.sh)
and named `oxcrawl-local-<version>-<os>-<arch>.tar.gz`. The published set is
`linux-x86_64`, `linux-aarch64`, `darwin-x86_64`, `darwin-aarch64`,
`windows-x86_64`, and `windows-aarch64`, for example
`oxcrawl-local-0.1.0-linux-x86_64.tar.gz`,
`oxcrawl-local-0.1.0-darwin-aarch64.tar.gz`, or
`oxcrawl-local-0.1.0-windows-x86_64.tar.gz`. Windows archives contain
`oxcrawl-local.exe`.
`oxcrawl-local fetch URL` prints Markdown. `oxcrawl-local fetch --json URL`
prints a JSON array of one page. Several URLs in one command run at
the same time and print a JSON array of page results. The installer accepts
the same list and passes it to `fetch`. Local fetches are not
signed and are not rate limited: `OXCRAWL_REQUEST_SIGNING_REQUIRED` and
`OXCRAWL_RPS` do not apply. A publisher 429 or 503 still applies its cooldown.
On Unix the first fetch or crawl starts a background crawler and later
commands reuse it until it has been idle for 10 minutes. `oxcrawl-local status`
prints the version, socket, resident pid, I/O backend, and whether Chromium is
on `PATH`. `oxcrawl-local stop` stops that crawler. With no arguments the same
binary speaks MCP on stdio. `fetch_page` fetches one URL. `fetch_pages` fetches
many URLs in parallel and does not follow links. `crawl_site` follows same-host
links and `sitemap.xml` from one URL. `oxcrawl-local --listen 127.0.0.1:8765`
serves Streamable HTTP on `/mcp` with no token. A non-loopback address requires
`--token` or `OXCRAWL_LOCAL_TOKEN`, which is a local shared secret, not an
account.

The installer writes the absolute path it installed. The snippets below use
`~/.local/bin/oxcrawl-local` (`oxcrawl-local.exe` on Windows).

dsh, `~/.dsh/cordis.patch.yml` (only when that file is a list or empty; an
existing `mcp-oxcrawl` entry is left in place):

```yaml
- id: mcp-oxcrawl
  name: '@deepseek-ai/dsh-mcp-client'
  config:
    serverName: oxcrawl
    transport: stdio
    command: '/home/you/.local/bin/oxcrawl-local'
    toolCallTimeoutMs: 120000
```

Claude Code, `~/.claude.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Claude Desktop, `claude_desktop_config.json` under `~/Library/Application Support/Claude` (macOS), `%APPDATA%\Claude` (Windows), or `~/.config/Claude` (Linux):

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Cursor, `~/.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Codex, `~/.codex/config.toml`:

```toml
[mcp_servers.oxcrawl]
command = "/home/you/.local/bin/oxcrawl-local"
args = []
```

Gemini CLI, `~/.gemini/settings.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

VS Code, user `mcp.json` (`~/.config/Code/User/mcp.json` on Linux, `~/Library/Application Support/Code/User/mcp.json` on macOS, `%APPDATA%\Code\User\mcp.json` on Windows):

```json
{
  "servers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

GitHub Copilot CLI, `~/.copilot/mcp-config.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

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
flowchart TB
    GW["Gateway<br/>Public API, billing, and regional routing"]
    subgraph REGION["Core · task home region"]
        ADMIT["Admit<br/>Accept tasks and serve results"]
        TIKV[("TiKV / PD<br/>256 partitions, leases, events, metadata, and publisher budgets")]
        HTTP["HTTP Fetch<br/>HTTP over io_uring"]
        BROWSER["Browser Fetch<br/>Browser sessions over CDP"]
        S3[("Regional S3<br/>Retained bodies and artifacts")]
    end
    CHROME["Chromium · separate process"]
    SITE["Publisher sites"]

    GW <-->|"Private HTTP"| ADMIT
    GW <-.->|"Configured same-host Unix RPC"| ADMIT
    ADMIT <-->|"Enqueue and read"| TIKV
    TIKV <-->|"Claim, renew, publish, or hand off"| HTTP
    TIKV <-->|"Claim, renew, and publish"| BROWSER
    ADMIT -->|"Read retained artifacts"| S3
    HTTP -->|"Store retained artifacts"| S3
    BROWSER -->|"Store retained artifacts"| S3
    HTTP --> SITE
    BROWSER --> CHROME --> SITE
```

New tasks enter through the Gateway's region. Existing tasks route to their home region by ID. Every region uses exactly 256 partitions and validates the protocol version.

The dashed line marks optional same-host Unix RPC for supported single-page and event operations. See the [architecture guide](docs/architecture.md) for direct dispatch, result notification and polling, request signing, and the runtime I/O boundary.

## License

Core’s original code is licensed under the [Apache License 2.0](LICENSE)
(`Apache-2.0`). See [NOTICE](NOTICE). Third-party components retain their respective licenses. See
the [notices for bundled files](THIRD_PARTY_NOTICES.md). The vendored
`third_party/pdftotext-rs` tree keeps its own Apache-2.0 license and upstream
notices.
