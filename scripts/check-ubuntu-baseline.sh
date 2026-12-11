#!/usr/bin/env bash
set -euo pipefail

. /etc/os-release
if [[ "${ID:-}:${VERSION_ID:-}" != ubuntu:26.04 ]]; then
  printf 'Ubuntu 26.04 LTS is required. Found %s.\n' "${PRETTY_NAME:-unknown}" >&2
  exit 1
fi

release=$(uname -r)
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 || ! $release =~ ^7\.0\.[0-9]+- ]]; then
  printf 'Ubuntu 26.04 production hosts require x86_64 Linux 7.0. Found %s.\n' "$release" >&2
  exit 1
fi
