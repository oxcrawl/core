#!/bin/sh
set -eu
case "$(uname -m)" in
    x86_64) sha=45f1447fbe231e3037bde351ef70677dd212216c8d62ae7ca409fecc4d6acc89 ;;
    aarch64) sha=2b3284d5da3b46a47dc4229e75bb7b88ac4aa99c8d754fb7d2f84997e5a4354a ;;
    *) printf '%s\n' 'Unsupported sccache architecture' >&2; exit 1 ;;
esac
asset="sccache-v0.18.0-$(uname -m)-unknown-linux-musl"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
curl -fsSL --retry 3 --max-time 60 -o "$asset.tar.gz" \
    "https://github.com/mozilla/sccache/releases/download/v0.18.0/$asset.tar.gz"
printf '%s  %s\n' "$sha" "$asset.tar.gz" | sha256sum -c -
tar -xzf "$asset.tar.gz" "$asset/sccache"
install -m 0755 "$asset/sccache" /usr/local/bin/sccache
