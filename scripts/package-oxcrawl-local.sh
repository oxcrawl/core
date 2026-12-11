#!/bin/sh
# Build the public oxcrawl-local archive for this OS and architecture.
# This is not the regional worker bundle.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$root"
version="${1:-0.1.0}"
target="${CARGO_TARGET_DIR:-$root/target}"

case "$(uname -s)" in
    Linux) os_slug=linux ;;
    Darwin) os_slug=darwin ;;
    *) printf '%s\n' "package oxcrawl-local on Linux or macOS" >&2; exit 1 ;;
esac
case "$(uname -m)" in
    x86_64 | amd64) arch_slug=x86_64 ;;
    aarch64 | arm64) arch_slug=aarch64 ;;
    *) printf '%s\n' "unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac
name="oxcrawl-local-${version}-${os_slug}-${arch_slug}"

cargo build --release --locked -p oxcrawl-local --bin oxcrawl-local
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
install -m 0755 "$target/release/oxcrawl-local" "$stage/oxcrawl-local"
mkdir -p "$root/dist"
tar -C "$stage" -czf "$root/dist/$name.tar.gz" oxcrawl-local
(
    cd "$root/dist"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$name.tar.gz" > "$name.tar.gz.sha256"
    else
        shasum -a 256 "$name.tar.gz" > "$name.tar.gz.sha256"
    fi
)
printf '%s\n' "$root/dist/$name.tar.gz"
