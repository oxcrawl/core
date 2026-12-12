# LAN deployment

LAN oxcrawl is `oxcrawl-local` listening on `/mcp` for AI tools. The same Linux image is used by `docker run`, Docker Compose, and Helm. It includes Chromium, so `fetch_mode=browser` works. The process has no account, no Pingora, no TiKV, no request signing, no per-host rate, and no robots.txt check. Identity, quotas, and billing are outside this repository.

The container runs `oxcrawl-local --listen 0.0.0.0:8765`. A non-loopback listen address requires `OXCRAWL_LOCAL_TOKEN`. That value is a shared secret for the process, not an account. Send it as `Authorization: Bearer <token>` or `x-oxcrawl-local-token: <token>`.

Tools are `fetch_page`, `fetch_pages`, and `crawl_site`. `fetch_page` and `fetch_pages` do not follow links. `crawl_site` follows same-host links and `sitemap.xml` from one URL. Point an MCP client at `http://<host>:8765/mcp`.

Build the image from the repository root:

```bash
docker build -f Dockerfile.local -t oxcrawl-local:0.1.0 .
```

## docker run

```bash
docker run --rm -p 8765:8765 \
  -e OXCRAWL_LOCAL_TOKEN=local-secret \
  --shm-size=1g --memory=3g \
  oxcrawl-local:0.1.0
```

`--shm-size` and `--memory` match the Helm chart: 1Gi of shared memory and a 3Gi memory limit, enough for one Chromium process. The container does not need extra privileges.

## Docker Compose

[deploy/local/compose.yaml](../deploy/local/compose.yaml) builds `Dockerfile.local` and publishes port 8765. Compose refuses to start when `OXCRAWL_LOCAL_TOKEN` is unset.

```bash
OXCRAWL_LOCAL_TOKEN=local-secret docker compose -f deploy/local/compose.yaml up
```

## Helm

The chart is [deploy/charts/oxcrawl-local](../deploy/charts/oxcrawl-local). It runs one replica, a ClusterIP Service, and the shared secret.

```bash
helm install lan deploy/charts/oxcrawl-local --set token=local-secret
```

Set `existingSecret` instead of `token` when the secret already exists. The chart does not install an ingress authenticator, an autoscaler, Pingora, or TiKV.
