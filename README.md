# oxcrawl

`oxcrawl-local` turns public web pages into Markdown on one machine, or on a Linux host on the LAN. It does not need an account, TiKV, or object storage. Runtime files stay on the local filesystem.

Documentation: <https://oxcrawl.github.io/>

## Install

Linux, macOS, and Windows:

```bash
curl -fsSL https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.sh | sh
```

```powershell
irm https://raw.githubusercontent.com/oxcrawl/core/v0.0.1/scripts/install-local.ps1 | iex
```

The image listens on port 8765. Set a shared secret before it is reachable beyond loopback.

```bash
docker run --rm -p 8765:8765 \
  -e OXCRAWL_LOCAL_TOKEN=local-secret \
  -v oxcrawl-local:/var/lib/oxcrawl \
  --shm-size=1g --memory=3g \
  ghcr.io/oxcrawl/oxcrawl-local:0.0.1
```

LAN Compose, Helm, MCP client setup, and the architecture notes are in the [documentation](https://oxcrawl.github.io/).

## Contributing

```bash
bash scripts/check-core.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md), [GOVERNANCE.md](GOVERNANCE.md), and [SECURITY.md](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
