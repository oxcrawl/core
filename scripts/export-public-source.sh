#!/usr/bin/env bash
# Prepare a local tree for review and initialization as a new public repository.
set -euo pipefail

if [[ $# != 2 || ! $1 =~ ^[0-9a-f]{40}$ ]]; then
  printf 'Usage: %s <full Git commit SHA> <new snapshot directory>\n' "$0" >&2
  exit 2
fi
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
revision=$1
[[ $(git -C "$root" rev-parse --verify "$revision^{commit}") == "$revision" ]]
output=$(realpath -m -- "$2")
if [[ -e "$output" ]]; then
  printf 'Public source directory already exists: %s\n' "$output" >&2
  exit 1
fi

staging=$(mktemp -d -- "$(dirname -- "$output")/.core-public-source.XXXXXXXX")
trap 'if [[ -d "$staging" ]]; then rm -r -- "$staging"; fi' EXIT
git -C "$root" archive "$revision" -- \
  .dockerignore .gitignore AGENTS.md CONTRIBUTING.md README.md \
  Cargo.lock Cargo.toml rust-toolchain.toml Dockerfile Dockerfile.browser Dockerfile.local \
  LICENSE NOTICE THIRD_PARTY_NOTICES.md NATIVE_CRYPTO_LICENSES.txt SUPPLEMENTAL_DEPENDENCY_LICENSES.txt \
  GOVERNANCE.md SECURITY.md CODE_OF_CONDUCT.md MAINTAINERS.md ADOPTERS.md ROADMAP.md \
  crates scripts third_party \
  deploy/local deploy/charts/oxcrawl-local \
  docs/architecture.md docs/content-quality.md docs/crawling-semantics.md \
  docs/io-migration.md docs/lan.md docs/local-admit-rpc.md docs/mcp-clients.md \
  docs/native-source.md docs/rendered-text.md docs/request-signing.md \
  docs/cncf/sandbox-proposal.md \
  docs-site \
  .github/dependabot.yml .github/pull_request_template.md .github/public/ci.yml \
  .github/ISSUE_TEMPLATE .github/workflows/ci.yml .github/workflows/dco.yml \
  .github/workflows/release-oxcrawl-local.yml .github/workflows/docs-site.yml |
  tar -xf - -C "$staging"

cp "$staging/.github/public/ci.yml" "$staging/.github/workflows/ci.yml"
printf '%s\n' "$revision" > "$staging/SOURCE_REVISION"
mv -T -- "$staging" "$output"
