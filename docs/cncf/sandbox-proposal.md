# CNCF sandbox proposal draft

This draft is for the maintainers. It is not an application, and oxcrawl is
not a CNCF project. Submit it only after the GitHub repository is public and
the maintainers agree.

## Project

- Name: oxcrawl
- Repository: `https://github.com/oxcrawl/core`
- License: Apache License 2.0
- Code of conduct: [CODE_OF_CONDUCT.md](../../CODE_OF_CONDUCT.md)
- Security: [SECURITY.md](../../SECURITY.md)
- Governance: [GOVERNANCE.md](../../GOVERNANCE.md)
- Maintainers: [MAINTAINERS.md](../../MAINTAINERS.md)
- Contributions: Developer Certificate of Origin 1.1, as described in [CONTRIBUTING.md](../../CONTRIBUTING.md)

## What it does

oxcrawl is an open-source crawler for one machine and for a Linux host on a
LAN. The `oxcrawl-local` binary fetches public pages and returns Markdown over
MCP. Runtime files stay on the local disk. The same binary is published as a
container image and a Helm chart. A local or LAN install has no account, no
object storage, and no control-plane database.

A hosted API, identity, quotas, and billing stay outside this repository.

## Why it belongs in the CNCF

The public install is a single process with a local filesystem and an optional
Kubernetes chart for a LAN listener. The project is Apache-2.0, developed in
public, and aimed at sandbox once the repository and the `0.0.1` release are
available to other contributors.

## Adopters

No external production adopters are listed yet. See [ADOPTERS.md](../../ADOPTERS.md).

## Status

Sandbox only. This document does not request incubation, and it does not
transfer trademarks or infrastructure.
