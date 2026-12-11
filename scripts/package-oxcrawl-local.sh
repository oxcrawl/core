#!/bin/sh
# Build one public oxcrawl-local archive for this host, or for a cargo target.
# This is not the regional worker bundle.
#
#   scripts/package-oxcrawl-local.sh [version] [cargo-target]
#
# Linux and macOS hosts package the native binary. Git Bash on Windows packages
# oxcrawl-local.exe. A cargo target such as x86_64-apple-darwin cross-builds
# that archive on the host toolchain.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
cd "$root"
version="${1:-0.1.0}"
cargo_target="${2:-}"
target_dir="${CARGO_TARGET_DIR:-$root/target}"

if [ "$#" -gt 2 ]; then
    printf '%s\n' "usage: package-oxcrawl-local.sh [version] [cargo-target]" >&2
    exit 1
fi

die() {
    printf '%s\n' "$1" >&2
    exit 1
}

set_slug() {
    os_slug=$1
    arch_slug=$2
    bin_name=$3
}

case "$cargo_target" in
    "")
        case "$(uname -s)" in
            Linux) host_os=linux ;;
            Darwin) host_os=darwin ;;
            MINGW* | MSYS* | CYGWIN*) host_os=windows ;;
            *) die "package oxcrawl-local on Linux, macOS, or Windows" ;;
        esac
        case "$(uname -m)" in
            x86_64 | amd64) host_arch=x86_64 ;;
            aarch64 | arm64) host_arch=aarch64 ;;
            *) die "unsupported architecture: $(uname -m)" ;;
        esac
        if [ "$host_os" = "windows" ]; then
            set_slug windows "$host_arch" oxcrawl-local.exe
        else
            set_slug "$host_os" "$host_arch" oxcrawl-local
        fi
        ;;
    x86_64-unknown-linux-gnu) set_slug linux x86_64 oxcrawl-local ;;
    aarch64-unknown-linux-gnu) set_slug linux aarch64 oxcrawl-local ;;
    x86_64-apple-darwin) set_slug darwin x86_64 oxcrawl-local ;;
    aarch64-apple-darwin) set_slug darwin aarch64 oxcrawl-local ;;
    x86_64-pc-windows-msvc) set_slug windows x86_64 oxcrawl-local.exe ;;
    aarch64-pc-windows-msvc) set_slug windows aarch64 oxcrawl-local.exe ;;
    *) die "unsupported cargo target: $cargo_target" ;;
esac

name="oxcrawl-local-${version}-${os_slug}-${arch_slug}"
if [ -n "$cargo_target" ]; then
    cargo build --release --locked --target "$cargo_target" -p oxcrawl-local --bin oxcrawl-local
    built="$target_dir/$cargo_target/release/$bin_name"
else
    cargo build --release --locked -p oxcrawl-local --bin oxcrawl-local
    built="$target_dir/release/$bin_name"
fi
if [ ! -f "$built" ]; then
    die "missing built binary: $built"
fi

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp "$built" "$stage/$bin_name"
chmod 0755 "$stage/$bin_name"
mkdir -p "$root/dist"
tar -C "$stage" -czf "$root/dist/$name.tar.gz" "$bin_name"
archive="$root/dist/$name.tar.gz"
base=$(basename "$archive")
(
    cd "$root/dist"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$base" > "$base.sha256"
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$base" > "$base.sha256"
    elif command -v powershell.exe >/dev/null 2>&1; then
        hash_path=$archive
        if command -v cygpath >/dev/null 2>&1; then
            hash_path=$(cygpath -w "$archive")
        fi
        hash=$(powershell.exe -NoProfile -Command "(Get-FileHash -Algorithm SHA256 -LiteralPath '$hash_path').Hash.ToLower()")
        hash=$(printf '%s' "$hash" | tr -d '[:space:]')
        printf '%s  %s\n' "$hash" "$base" > "$base.sha256"
    else
        die "sha256sum or shasum is required"
    fi
)
printf '%s\n' "$archive"
