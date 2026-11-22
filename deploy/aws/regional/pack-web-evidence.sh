#!/usr/bin/env bash
# Build a local Web release image with public signing metadata on every replica.
set -euo pipefail
if [[ $# != 3 || ! $1 =~ ^[a-zA-Z0-9._/:@-]+@sha256:[a-f0-9]{64}$ ]]; then
    echo "Usage: pack-web-evidence.sh DIGEST_PINNED_LOCAL_WEB_IMAGE PUBLIC_FILES_DIR OUTPUT_TAG" >&2
    exit 2
fi
base=$1
source_dir=$2
target=$3
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
mkdir "$scratch/.well-known"
for name in oxcrawl-signing-keys.json oxcrawl-egress.json; do
    python3 -m json.tool "$source_dir/$name" >/dev/null
    install -m 0644 "$source_dir/$name" "$scratch/.well-known/$name"
done
test -s "$source_dir/crawler-auth.txt"
install -m 0644 "$source_dir/crawler-auth.txt" "$scratch/crawler-auth.txt"
cat > "$scratch/Containerfile" <<EOF
FROM $base
COPY .well-known/ /usr/share/nginx/html/.well-known/
COPY crawler-auth.txt /usr/share/nginx/html/crawler-auth.txt
EOF
podman build --pull=never --network=none --tag "$target" "$scratch"
