# Architecture

`oxcrawl-local` is one process. It fetches public pages and returns Markdown over stdio MCP, a loopback `--listen` address, or a LAN listener. It does not open TiKV, S3, Admit, or Fetch. Page bytes and runtime files stay on the local disk.

Personal use is `oxcrawl-local` on one machine. The process has no tenant, no ledger, and no queue. On Unix, `fetch` talks to a resident process: the first command starts it, and later commands reuse it over a Unix socket. Windows fetches in the calling process. MCP keeps the fetcher in the MCP process.

LAN use is the same binary. `--listen` on a non-loopback address requires `--token` or `OXCRAWL_LOCAL_TOKEN`. That value is a shared secret for the process, not an account. AI tools call `fetch_page`, `fetch_pages`, and `crawl_site` on `/mcp`. `fetch_page` and `fetch_pages` do not follow links. `crawl_site` follows same-host links and `sitemap.xml` from one URL. The Linux image includes Chromium so `fetch_mode=browser` works on a LAN host. Start it with `docker run`, [deploy/local/compose.yaml](../deploy/local/compose.yaml), or the Helm chart at [deploy/charts/oxcrawl-local](../deploy/charts/oxcrawl-local). See [LAN deployment](lan.md).

Sockets run on compio: io_uring on Linux when the kernel allows it, otherwise compio's polling driver, kqueue on macOS, and IOCP on Windows. Personal and LAN fetches do not sign requests, do not apply a per-host rate, and do not fetch robots.txt.

```mermaid
flowchart LR
  tool["AI tool"] --> local["oxcrawl-local"]
  local --> files["Local directory"]
  local --> chromium["Chromium"]
  local --> site["Publisher site"]
  chromium --> site
```

## Local files

The resident socket and pid are files. Unix uses `XDG_RUNTIME_DIR` when it is set, and the temp directory otherwise. A browser profile is a directory under the temp directory and is removed when the page finishes. The LAN image sets `XDG_RUNTIME_DIR` and `TMPDIR` under `/var/lib/oxcrawl` and the published `docker run`, Compose, and Helm installs mount that path. Nothing in this path uploads a page body to object storage.

| Path | What is stored |
| --- | --- |
| `XDG_RUNTIME_DIR` or the temp directory | Resident socket and pid |
| Temp directory | Chromium user-data directory for one page |
| `/var/lib/oxcrawl` in the LAN image | Both of the above, on the mounted volume |

## Hosted execution

A hosted API, accounts, quotas, and billing live in other repositories. This repository does not publish a container or Helm chart for that API. The regional worker in this tree (`oxcrawl-worker`) accepts internal work, stores task state in TiKV, and can retain bodies in object storage. That path is not the local or LAN install.

```mermaid
sequenceDiagram
  participant Caller
  participant Admit
  participant TiKV
  participant Fetch
  participant Objects
  Caller->>Admit: Submit work
  Admit->>TiKV: Record the task
  Fetch->>TiKV: Claim a delivery
  Fetch->>Fetch: Fetch and process the page
  opt Retention stores objects
    Fetch->>Objects: Write retained artifacts
  end
  Fetch->>TiKV: Publish the result
  Admit->>TiKV: Read the result
  Admit-->>Caller: Return the result
```

Identity, quotas, and billing are outside this repository. Local and LAN callers never enter this path.

Source entry points for the local binary are [the CLI](../crates/local/src/main.rs) and [the fetcher](../crates/local/src/lib.rs). See the [contributor guide](../CONTRIBUTING.md) for local verification.
