# oxcrawl

`oxcrawl-local` turns public web pages into Markdown on one machine, or on a Linux host on the LAN.

<p align="center">
  <i>Five live homepages, 2026-12-11, Linux x86_64, AMD Ryzen 9 7940HX. One warmup fetch, then two timed fetches. The latency is the slower of the two.</i>
</p>

oxcrawl-local is the release CLI talking to a resident crawler. dsh `web_fetch` is the local HTTP provider in dsh 0.2.2-rc.5 plus that tool's HTML-to-Markdown conversion, timed after the provider is already loaded. That call stays on this machine.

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

A page counts as non-empty when the HTTP status is 2xx and the Markdown is not blank. On 36kr, oxcrawl-local returned 60 characters and still counts. On Baidu, dsh returned 120 characters and still counts. Crawl4AI's Baidu fetch was blocked and returned one character.

dsh cuts the HTML at 100,000 characters before conversion and caps the Markdown at 200,000 characters. Character totals are the length of that output. The closest pair is IT Home: 60,342 characters for oxcrawl-local and 56,132 for dsh.

On latency, dsh's total time was 0.93× oxcrawl-local. The oxcrawl-local number includes starting a CLI process that talks to the resident crawler. The dsh number is inside the process that already loaded the provider.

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
