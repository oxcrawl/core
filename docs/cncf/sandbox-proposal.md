# CNCF sandbox proposal draft

This draft is for the maintainers. It is not an application, and oxcrawl is
not a CNCF project. Submit it only after the GitHub repository is public and
the maintainers agree. Replace the repository URL below with the public URL.

## Project

- Name: oxcrawl
- Repository: `https://github.com/oxcrawl/core` (placeholder until the public repository exists)
- License: Apache License 2.0
- Code of conduct: [CODE_OF_CONDUCT.md](../../CODE_OF_CONDUCT.md)
- Security: [SECURITY.md](../../SECURITY.md)
- Governance: [GOVERNANCE.md](../../GOVERNANCE.md)
- Maintainers: [MAINTAINERS.md](../../MAINTAINERS.md)
- Contributions: Developer Certificate of Origin 1.1, as described in [CONTRIBUTING.md](../../CONTRIBUTING.md)

## What it does

oxcrawl is a cloud-native crawl data plane. A regional Admit service accepts
work. Fetch workers execute it under leases stored in TiKV. Payload I/O uses
io_uring. Page bodies and artifacts can be retained in regional object storage.
A local `oxcrawl-local` binary exposes the same fetch tools over MCP without
an account.

The hosted Gateway, identity, quotas, and billing stay outside this repository.

## Why it belongs in the CNCF

The execution path is a regional, disposable worker fleet with a shared
control-plane store, explicit leases, and no local disk as distributed task
truth. That is the same shape as other cloud-native data planes: Kubernetes
hosts the workers, TiKV holds the leases, and object storage holds the bytes.

## Adopters

The project operates oxcrawl.com. See [ADOPTERS.md](../../ADOPTERS.md).

## Status

Sandbox only. This document does not request incubation, and it does not
transfer trademarks or infrastructure.
