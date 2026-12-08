#!/usr/bin/env bash
# Run on an isolated native release host. Writes evidence to stdout.
set -euo pipefail

if [[ $# != 2 || ! $2 =~ ^[0-9a-f]{40}$ ]]; then
    echo "Usage: $0 VERIFIED_BUNDLE_DIRECTORY COMMIT_SHA" >&2
    exit 2
fi
bundle=$(realpath -e -- "$1")
commit=$2
binary="$bundle/oxcrawl-worker"
test -x "$binary"
units=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
root=$(cd -- "$units/../../.." && pwd)
profiles=("$units"/oxcrawl-native-{admit,fetch,gateway,browser}@.service)

cd -- "$root"
test "$(git rev-parse HEAD)" = "$commit"
digest=$(python3 scripts/native-bundle.py verify "$bundle" "$commit")
printf 'commit=%s\nworker_sha256=%s\n' "$commit" "$digest"
sha256sum "$bundle/SHA256SUMS"
printf 'kernel=%s\n' "$(uname -r)"
systemd --version
sha256sum "${profiles[@]}"
systemd-analyze verify "${profiles[@]}"
python3 scripts/check-io-contract.py --strict
python3 scripts/check-production-deps.py

# Use the native worker sandbox properties with a private network and no
# deployment credentials. This exercises probe-io inside real transient units.
properties=(
    --property=DynamicUser=yes --property=PrivateNetwork=yes
    --property=PrivateTmp=yes --property=ProtectSystem=strict
    --property=ProtectHome=yes --property=NoNewPrivileges=yes
    --property=LimitMEMLOCK=8M --property=LimitNOFILE=65536
    --property=RuntimeMaxSec=30
)
for role in admit fetch; do
    printf 'probe_role=%s\n' "$role"
    output=$(systemd-run --quiet --wait --pipe --collect "${properties[@]}" \
        --setenv="OXCRAWL_ROLE=$role" --setenv=OXCRAWL_WORKER_ROLE=http \
        --setenv=OXCRAWL_IO_POLICY=strict "$binary" probe-io)
    printf '%s\n' "$output"
    python3 - "$output" <<'PY'
import json
import sys

result = json.loads(sys.argv[1].splitlines()[-1])
required = ("memory_sampler_ready", "worker_ingress_roundtrip", "strict_process_ready")
if any(result.get(field) is not True for field in required):
    sys.exit("native candidate failed mandatory ring checks")
PY
done

bash scripts/trace-worker-ingress-io.sh "$binary"
