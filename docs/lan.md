# LAN deployment

LAN oxcrawl is `oxcrawl-local` listening on `/mcp`. The image is `ghcr.io/oxcrawl/oxcrawl-local:0.0.1`. It includes Chromium, so `fetch_mode=browser` works. The process has no account, no object storage, no TiKV, no request signing, no per-host rate, and no robots.txt check.

The container runs `oxcrawl-local --listen 0.0.0.0:8765` and writes its socket, pid, and browser profile under `/var/lib/oxcrawl`. Mount a volume there. A non-loopback listen address requires `OXCRAWL_LOCAL_TOKEN`. That value is a shared secret for the process, not an account. Send it as `Authorization: Bearer <token>` or `x-oxcrawl-local-token: <token>`.

Tools are `fetch_page`, `fetch_pages`, and `crawl_site`. `fetch_page` and `fetch_pages` do not follow links. `crawl_site` follows same-host links and `sitemap.xml` from one URL. Point an MCP client at `http://<host>:8765/mcp`.

## docker run

```bash
docker run --rm -p 8765:8765 \
  -e OXCRAWL_LOCAL_TOKEN=local-secret \
  -v oxcrawl-local:/var/lib/oxcrawl \
  --shm-size=1g --memory=3g \
  ghcr.io/oxcrawl/oxcrawl-local:0.0.1
```

`--shm-size` and `--memory` match the Helm chart: 1Gi of shared memory and a 3Gi memory limit, enough for one Chromium process. The container does not need extra privileges. The named volume holds `/var/lib/oxcrawl`.

## Docker Compose

[deploy/local/compose.yaml](../deploy/local/compose.yaml) pulls the same image, publishes port 8765, and mounts a local volume. Compose refuses to start when `OXCRAWL_LOCAL_TOKEN` is unset.

```bash
OXCRAWL_LOCAL_TOKEN=local-secret docker compose -f deploy/local/compose.yaml up
```

## Helm

The chart is [deploy/charts/oxcrawl-local](../deploy/charts/oxcrawl-local). It runs one replica, a ClusterIP Service, the shared secret, and a volume at `/var/lib/oxcrawl`.

```bash
helm install lan deploy/charts/oxcrawl-local --set token=local-secret
```

Set `existingSecret` instead of `token` when the secret already exists. The chart does not install an ingress authenticator, an autoscaler, or TiKV.

## Build the image

From the repository root, this builds the same binary and Chromium image that the release publishes:

```bash
docker build -f Dockerfile.local -t oxcrawl-local:0.0.1 .
```
