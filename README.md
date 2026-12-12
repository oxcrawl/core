# oxcrawl

`oxcrawl-local` turns public web pages into Markdown on one machine, or on a Linux host on the LAN.

<p align="center">
  <i>Five live homepages, 2026-12-12, Linux x86_64, AMD Ryzen 9 7940HX. One warmup fetch, then two timed fetches. The latency is the slower of the two.</i>
</p>

oxcrawl-local is the release CLI talking to a resident crawler. dsh `web_fetch` is the local HTTP provider in dsh 0.2.2-rc.5 plus that tool's HTML-to-Markdown conversion, timed after the provider is already loaded. That call stays on this machine.

| Tool | Median latency | Markdown characters | Non-empty pages | Time / oxcrawl-local |
| --- | ---: | ---: | ---: | ---: |
| oxcrawl-local | 2075.4 ms | 74,733 | 4/5 | 1.00x |
| dsh web_fetch | 411.0 ms | 49,668 | 4/5 | 0.19x |
| Crawl4AI | 509.4 ms | 132,435 | 4/5 | 0.29x |

| Page | oxcrawl-local | dsh web_fetch | Crawl4AI |
| --- | --- | --- | --- |
| <https://news.ycombinator.com/> | 1940.7 ms, 13,105 chars | 330.4 ms, 11,169 chars | 340.1 ms, 15,364 chars |
| <https://github.com/> | 2201.6 ms, 10,714 chars | 441.9 ms, 5,350 chars | 509.4 ms, 18,225 chars |
| <https://en.wikipedia.org/wiki/Main_Page> | 2075.4 ms, 27,798 chars | 411.0 ms, 32,623 chars | 561.8 ms, 75,049 chars |
| <https://stackoverflow.com/> | 2110.4 ms, HTTP 403 | 480.8 ms, 149 chars, HTTP 403 | 1240.5 ms, HTTP 403 |
| <https://www.bbc.com/news> | 1854.5 ms, 23,116 chars | 272.5 ms, 377 chars | 323.2 ms, 23,797 chars |

A page counts as non-empty when the HTTP status is 2xx and the Markdown is not blank. Stack Overflow returned HTTP 403 for all three tools. dsh still wrote 149 characters on that response, and it does not count.

dsh cuts the HTML at 100,000 characters before conversion and caps the Markdown at 200,000 characters. Character totals are the length of that output. The closest pair is Hacker News: 13,105 characters for oxcrawl-local and 11,169 for dsh.

On latency, dsh's total time was 0.19× oxcrawl-local. The oxcrawl-local number includes starting a CLI process that talks to the resident crawler. The dsh number is inside the process that already loaded the provider.

## Highlights

- A public URL goes in, and Markdown comes out, on this machine or on a Linux host on the LAN.
- No account and no API key. Runtime files stay on the local filesystem.
- Installs with `curl` or PowerShell, and can register one assistant.
- `fetch` prints Markdown. Several URLs run together.
- On Unix, the crawler stays running and later fetches reuse it.
- Supports macOS, Linux, and Windows.

## Installation

Install oxcrawl-local with the standalone installers:

```bash
# On macOS and Linux.
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh
```

```powershell
# On Windows.
irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1 | iex
```

These commands install the binary. Pass `--client` to write config for one assistant. See [Install into one tool](#install-into-one-tool).

Or, run the image. It listens on port 8765. Set a shared secret before it is reachable beyond loopback.

```bash
docker run --rm -p 8765:8765 \
  -e OXCRAWL_LOCAL_TOKEN=local-secret \
  -v oxcrawl-local:/var/lib/oxcrawl \
  --shm-size=1g --memory=3g \
  ghcr.io/oxcrawl/oxcrawl-local:0.0.1
```

See the [documentation](https://oxcrawl.github.io/) for LAN Compose, Helm, and other install paths.

## Documentation

Documentation is available at [oxcrawl.github.io](https://oxcrawl.github.io/).

## Features

### Fetch

One URL prints Markdown:

```console
$ oxcrawl-local fetch https://example.com
```

Several URLs run together and print a JSON array. On Unix the crawler stays running and later fetches reuse it.

Follow same-host links and `sitemap.xml` from one URL:

```console
$ oxcrawl-local crawl https://example.com
```

Each finished page is one JSON object on stdout.

### Install into one tool

Each command installs the binary and writes MCP config for that one assistant. Other tools stay unchanged. The entry uses the installed absolute path and a rule that prefers `fetch_page` and `fetch_pages` over the built-in web fetch. For dsh that is `~/.dsh/skills/oxcrawl-local/SKILL.md` and a `cordis.patch.yml` entry.

Cursor and VS Code can also open from a link. Those links use the `oxcrawl-local` command on `PATH`.

- [Open in Cursor](cursor://anysphere.cursor-deeplink/mcp/install?name=oxcrawl&config=eyJjb21tYW5kIjoib3hjcmF3bC1sb2NhbCIsImFyZ3MiOltdfQ==)
- [Open in VS Code](vscode:mcp/install?%7B%22name%22%3A%22oxcrawl%22%2C%22command%22%3A%22oxcrawl-local%22%2C%22args%22%3A%5B%5D%7D)

Linux and macOS:

```bash
# Cursor
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client cursor

# Claude Code
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client claude

# Claude Desktop
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client claude-desktop

# Codex
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client codex

# VS Code
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client vscode

# Windsurf
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client windsurf

# Gemini CLI
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client gemini

# Cline
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client cline

# dsh
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client dsh
```

Windows:

```powershell
# Cursor
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client cursor"

# Claude Code
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client claude"

# Claude Desktop
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client claude-desktop"

# Codex
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client codex"

# VS Code
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client vscode"

# Windsurf
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client windsurf"

# Gemini CLI
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client gemini"

# Cline
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client cline"

# dsh
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client dsh"
```

## Contributing

```bash
bash scripts/check-core.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md), [GOVERNANCE.md](GOVERNANCE.md), and [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
