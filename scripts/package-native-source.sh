#!/usr/bin/env bash
# Package the committed Core build inputs and Cargo dependencies together.
set -euo pipefail
umask 022

if [[ $# != 2 || ! $1 =~ ^[0-9a-f]{40}$ ]]; then
    printf 'Usage: %s <full Git commit SHA> <source archive path>\n' "$0" >&2
    exit 2
fi
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
revision=$1
output=$(realpath -m -- "$2")
if [[ -e "$output" ]]; then
    printf 'Source archive output already exists: %s\n' "$output" >&2
    exit 1
fi

epoch=$(git -C "$root" show -s --format=%ct "$revision^{commit}")
staging=$(mktemp -d -- "$(dirname -- "$output")/.core-source.XXXXXXXX")
trap 'rm -r -- "$staging"' EXIT
source="$staging/core-source"
mkdir -p "$source/.cargo" "$staging/cargo-home"
git -C "$root" archive "$revision" -- \
    Cargo.toml Cargo.lock rust-toolchain.toml crates third_party \
    LICENSE THIRD_PARTY_NOTICES.md NATIVE_CRYPTO_LICENSES.txt SUPPLEMENTAL_DEPENDENCY_LICENSES.txt \
    .dockerignore Dockerfile Dockerfile.browser \
    scripts/crawl4ai_biglocal.py scripts/install-sccache.sh scripts/io-contract.json \
    scripts/install-ubuntu-toolchain.sh scripts/install-ubuntu-chromium.sh scripts/list-ubuntu-packages.sh \
    docs/native-source.md |
    tar -xf - -C "$source"
printf '%s\n' "$revision" > "$source/commit"

(
    cd -- "$source"
    if ! cargo vendor --locked --versioned-dirs vendor \
        > .cargo/config.toml 2> "$staging/cargo-vendor.log"; then
        cat "$staging/cargo-vendor.log" >&2
        exit 1
    fi
    CARGO_HOME="$staging/cargo-home" cargo metadata --frozen --format-version 1 >/dev/null
)

LC_ALL=C tar --sort=name --format=gnu --mtime="@$epoch" --owner=0 --group=0 \
    --numeric-owner -cf - -C "$staging" core-source |
    gzip -n > "$staging/core-source.tar.gz"
ln -T -- "$staging/core-source.tar.gz" "$output"
