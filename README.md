# oxcrawl

Open-source crawler for one machine or a Linux host on the LAN. `oxcrawl-local` fetches public pages and returns Markdown. It does not need an account, an API key, TiKV, or object storage. Runtime files stay on the local disk.

Documentation is published at [oxcrawl.github.io](https://oxcrawl.github.io/). Source and releases are published from [github.com/oxcrawl/core](https://github.com/oxcrawl/core). The hosted site at oxcrawl.com is a separate product and is not these docs.

## Install

The `0.0.1` archives are attached to the [GitHub Release](https://github.com/oxcrawl/core/releases/tag/v0.0.1). The installer downloads the archive for this machine. Pass `--client` to register one tool: `cursor`, `claude`, `claude-desktop`, `codex`, `vscode`, `windsurf`, `gemini`, `cline`, or `dsh`. Without `--client` the script only installs the binary.

```bash
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- --client cursor
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh -s -- https://example.com
```

```powershell
iex "& { $(irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1) } --client cursor"
```

The scripts in the repository are [scripts/install-local.sh](scripts/install-local.sh) and [scripts/install-local.ps1](scripts/install-local.ps1). Archives are built by [scripts/package-oxcrawl-local.sh](scripts/package-oxcrawl-local.sh) and named `oxcrawl-local-<version>-<os>-<arch>.tar.gz`. The `0.0.1` set is `linux-x86_64`, `darwin-x86_64`, `darwin-aarch64`, `windows-x86_64`, and `windows-aarch64`. Windows archives contain `oxcrawl-local.exe`.

`oxcrawl-local fetch URL` prints Markdown. `oxcrawl-local fetch --json URL` prints a JSON array of one page. Several URLs in one command run together and print a JSON array. On Unix the first fetch starts a background crawler and later commands reuse it until it has been idle for 10 minutes. `oxcrawl-local status` prints the version, socket, pid, and I/O backend. `oxcrawl-local stop` stops that crawler. With no arguments the binary speaks MCP on stdio. Client snippets are in [MCP clients](docs/mcp-clients.md).

`oxcrawl-local --listen 127.0.0.1:8765` serves Streamable HTTP on `/mcp` with no token. A non-loopback address requires `--token` or `OXCRAWL_LOCAL_TOKEN`. That value is a shared secret for the process, not an account.

Build from this tree when you want the binary without a release:

```bash
cargo build --locked --release -p oxcrawl-local
./target/release/oxcrawl-local fetch https://example.com
```

Linux uses io_uring when the kernel allows a ring, and the polling driver otherwise. macOS uses kqueue. Windows uses IOCP. `oxcrawl-local status` reports `io: io_uring`, `io: polling`, `io: kqueue`, or `io: iocp`. Local and LAN fetches do not check robots.txt, do not apply a per-host rate, and are not signed. `fetch_mode=browser` launches a local Chrome, Edge, or Chromium.

## LAN

Pull the image and mount a local directory. The container writes its runtime socket and browser profile under `/var/lib/oxcrawl`. It does not use S3.

```bash
docker run --rm -p 8765:8765 \
  -e OXCRAWL_LOCAL_TOKEN=local-secret \
  -v oxcrawl-local:/var/lib/oxcrawl \
  --shm-size=1g --memory=3g \
  ghcr.io/oxcrawl/oxcrawl-local:0.0.1
```

Docker Compose, Helm, and a from-source build are in [LAN deployment](docs/lan.md). Point an MCP client at `http://<host>:8765/mcp` and send the token as `Authorization: Bearer <token>` or `x-oxcrawl-local-token`.

## Architecture

```mermaid
flowchart LR
  tool["AI tool"] --> local["oxcrawl-local"]
  local --> files["Local directory"]
  local --> chromium["Chromium"]
  local --> site["Publisher site"]
  chromium --> site
```

One process fetches the page, writes its socket and browser profile on the local disk, and returns Markdown. A LAN host runs that same binary in the image above. Component boundaries are in the [architecture guide](docs/architecture.md).

## Contributing

```bash
bash scripts/check-core.sh
```

The [contributor guide](CONTRIBUTING.md) covers the local setup and the pull request checks. Governance is in [GOVERNANCE.md](GOVERNANCE.md). Report vulnerabilities as described in [SECURITY.md](SECURITY.md).

## License

oxcrawl is licensed under the [Apache License 2.0](LICENSE) (`Apache-2.0`). See [NOTICE](NOTICE). Third-party components retain their respective licenses. See the [notices for bundled files](THIRD_PARTY_NOTICES.md). The vendored `third_party/pdftotext-rs` tree keeps its own Apache-2.0 license and upstream notices.
