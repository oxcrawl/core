#!/bin/sh
set -eu
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04

channel=$(sed -nE 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"([0-9]+\.[0-9]+\.[0-9]+)"[[:space:]]*$/\1/p' "$1")
test -n "$channel"
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends ca-certificates cmake curl g++ libclang-dev make pkg-config rustup
rustup toolchain install "$channel" --profile minimal --no-self-update
rustup default "$channel"
rm -rf /var/lib/apt/lists/*
