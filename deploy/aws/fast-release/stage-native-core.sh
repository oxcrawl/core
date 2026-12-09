#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 || ! $2 =~ ^[0-9a-f]{40}$ || ! $3 =~ ^[0-9a-f]{64}$ ]]; then
    echo "Usage: $0 BINARY COMMIT_SHA BINARY_SHA256" >&2
    exit 2
fi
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

binary=$1
commit=$2
digest=$3
releases=/opt/oxcrawl/core/releases
install -d -m 0755 "$releases"
stage=$(mktemp -d "$releases/.incoming.XXXXXXXX")
trap 'if [[ -d $stage ]]; then rm -r "$stage"; fi' EXIT
install -m 0755 "$binary" "$stage/oxcrawl-worker"
printf '%s  %s\n' "$digest" "$stage/oxcrawl-worker" | sha256sum -c -
chmod 0755 "$stage"

for probe in probe-io probe-signing-io; do
    result=$(systemd-run --quiet --wait --pipe --collect \
        --working-directory="$stage" \
        --property=DynamicUser=yes --property=PrivateNetwork=yes \
        --property=PrivateTmp=yes --property=ProtectSystem=strict \
        --property=NoNewPrivileges=yes --property=RuntimeMaxSec=30 \
        --property=LimitMEMLOCK=8M --setenv=OXCRAWL_ROLE=admit \
        "$stage/oxcrawl-worker" "$probe")
    printf '%s\n' "$result"
    python3 - "$probe" "$result" <<'PY'
import json
import sys

probe, output = sys.argv[1:]
result = json.loads(output.splitlines()[-1])
if probe == "probe-io":
    required = ("memory_sampler_ready", "worker_ingress_roundtrip", "strict_process_ready")
else:
    required = ("verified",)
if any(result.get(field) is not True for field in required):
    sys.exit(f"{probe} did not verify mandatory Core I/O")
PY
done

exec 9>"$releases/.stage-lock"
flock -w 10 9
destination="$releases/$commit"
if [[ -d $destination ]]; then
    cmp "$stage/oxcrawl-worker" "$destination/oxcrawl-worker"
else
    mv -T "$stage" "$destination"
fi
printf 'Staged Core %s\n' "$commit"
