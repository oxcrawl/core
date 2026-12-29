# oxcrawl

`oxcrawl-local` turns public web pages into Markdown on one machine or on a Linux host on the LAN — no account or API key required.

## Highlights

- **Single-machine or LAN**: run locally as a CLI / stdio MCP server, or on a LAN/Kubernetes host via Streamable HTTP MCP with Chromium.
- **Fast local fetches**: `fetch` prints Markdown; batches run concurrently and reuse one resident crawler process on Unix.
- **Observable**: exposes `/healthz`, `/readyz`, `/stats` (JSON), `/metrics` (Prometheus with latency histograms and error breakdowns), optional unauthenticated `--metrics-listen`, NDJSON logs with `X-Request-Id` correlation, and live `status --json` diagnostics.
- **Cross-platform**: supports macOS, Linux, and Windows.

<details>
<summary>Live homepage benchmark (2026-12-11, Linux x86_64, AMD Ryzen 9 7940HX)</summary>

Five live homepages; one warmup fetch, then two timed fetches (slower of the two). `oxcrawl-local` is the release CLI talking to a resident crawler; `dsh web_fetch` is the local HTTP provider in `dsh 0.2.2-rc.5` (which truncates HTML at 100k chars and caps Markdown at 200k chars).

| Tool | Median latency | Markdown characters | Non-empty pages | Time / oxcrawl-local |
| --- | ---: | ---: | ---: | ---: |
| oxcrawl-local | 73.1 ms | 457,841 | 5/5 | 1.00x |
| dsh web_fetch | 71.3 ms | 92,518 | 5/5 | 0.93x |
| Crawl4AI | 121.7 ms | 218,057 | 4/5 | 1.37x |

| Page | oxcrawl-local | dsh web_fetch | Crawl4AI |
| --- | --- | --- | --- |
| <https://www.baidu.com/> | 73.1 ms, 262,520 chars | 40.5 ms, 120 chars | 20.7 ms, 1 char, no text |
| <https://news.sina.com.cn/> | 45.3 ms, 76,603 chars | 28.6 ms, 12,848 chars | 122.2 ms, 95,750 chars |
| <https://www.163.com/> | 95.1 ms, 58,316 chars | 71.3 ms, 22,257 chars | 120.9 ms, 60,191 chars |
| <https://www.ithome.com/> | 49.1 ms, 60,342 chars | 87.0 ms, 56,132 chars | 126.1 ms, 62,034 chars |
| <https://36kr.com/> | 111.2 ms, 60 chars | 118.4 ms, 1,161 chars | 121.7 ms, 81 chars |

</details>

## Installation

### Local binary (macOS, Linux, Windows)

```bash
# macOS and Linux
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh
```

```powershell
# Windows
irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1 | iex
```

To also register MCP config for one assistant, pass `--client <name>` (`cursor`, `claude`, `claude-desktop`, `codex`, `vscode`, `windsurf`, `gemini`, `cline`, or `dsh`):

```bash
# macOS / Linux example
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client cursor
```

```powershell
# Windows example
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client cursor"
```

### LAN / Kubernetes deployment

Two supported container deployment paths are included (both run `ghcr.io/oxcrawl/oxcrawl-local:0.0.1` with Chromium on port `8765`):

- **Docker Compose**: [deploy/local/compose.yaml](deploy/local/compose.yaml)
  ```bash
  OXCRAWL_LOCAL_TOKEN=local-secret \
  OXCRAWL_LOCAL_ALLOWED_HOSTS=oxcrawl.lan \
  docker compose -f deploy/local/compose.yaml up -d

  # Optional: include Prometheus (127.0.0.1:9091) and Grafana (127.0.0.1:3000)
  OXCRAWL_LOCAL_TOKEN=local-secret \
  OXCRAWL_LOCAL_ALLOWED_HOSTS=oxcrawl.lan \
  docker compose -f deploy/local/compose.yaml --profile observability up -d
  ```
- **Helm**: [deploy/charts/oxcrawl-local](deploy/charts/oxcrawl-local)
  ```bash
  helm install oxcrawl-local deploy/charts/oxcrawl-local \
    --set token=local-secret \
    --set 'allowedHosts={oxcrawl.lan}' \
    --set persistence.enabled=true \
    --set metrics.enabled=true \
    --set metrics.serviceMonitor.enabled=true
  ```

Set `OXCRAWL_LOCAL_TOKEN` (required for non-loopback listeners) and `OXCRAWL_LOCAL_ALLOWED_HOSTS` / `--allow-host` (or `allowedHosts` in Helm) to the hostname clients send in the `Host` header. Loopback hosts (`localhost`, `127.0.0.1`, `::1`) remain allowed by default.

Full documentation is available at [oxcrawl.github.io](https://oxcrawl.github.io/).

## Usage

```console
$ oxcrawl-local fetch https://example.com
$ oxcrawl-local crawl https://example.com
$ oxcrawl-local status
$ oxcrawl-local status --json
```

In HTTP server mode (`--listen`), `oxcrawl-local` serves:

- `POST /mcp` — Streamable HTTP MCP endpoint (authenticated when a token is configured)
- `GET /healthz` — unauthenticated liveness probe (version, I/O driver, browser, uptime)
- `GET /readyz` — unauthenticated readiness probe (returns `503` while draining on shutdown, plus in-flight fetches and active connections)
- `GET /stats` — JSON runtime statistics (in-flight fetches, active crawls/connections, totals by mode/outcome, latency histograms & P50/P95/P99, failure reasons, MCP tool calls, HTTP route/status breakdowns)
- `GET /metrics` — Prometheus text exposition metrics (pass `--metrics-listen` or `OXCRAWL_LOCAL_METRICS_LISTEN` for a dedicated internal unauthenticated `/metrics` + `/healthz` + `/readyz` port)
- Structured logging via `--log-format text|json` (`OXCRAWL_LOCAL_LOG_FORMAT`) with `X-Request-Id` propagation across HTTP, MCP, fetch, and crawl logs

Cumulative `/stats` and `/metrics` counters are persisted to `stats.json` in the data directory (`--data-dir` or `OXCRAWL_LOCAL_DATA_DIR`, defaulting to `/var/lib/oxcrawl` in the container and the platform state directory locally) and restored on startup, while `uptime_secs` and `in_flight_fetches` remain scoped to the current process. Dirty counters are flushed atomically every 1 second and immediately on graceful shutdown (`SIGINT`/`SIGTERM`); an unclean shutdown (such as `SIGKILL` or power loss) can lose at most 1 second of recent counter updates.

## Contributing

```bash
bash scripts/check-core.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md), [GOVERNANCE.md](GOVERNANCE.md), and [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
